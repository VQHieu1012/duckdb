#include "duckdb/execution/operator/csv_scanner/csv_error.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_file_handle.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/compressed_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_reader_options.hpp"

namespace duckdb {

CSVFileHandle::CSVFileHandle(ClientContext &context_p, unique_ptr<FileHandle> file_handle_p, const OpenFileInfo &file_p,
                             const CSVReaderOptions &options)
    : compression_type(options.compression), context(context_p), file_handle(std::move(file_handle_p)),
      encoder(context_p, options.encoding, options.buffer_size_option.GetValue()), file(file_p) {
	can_seek = file_handle->CanSeek();
	on_disk_file = file_handle->OnDiskFile();
	file_size = file_handle->GetFileSize();
	is_pipe = file_handle->IsPipe();
	compression_type = file_handle->GetFileCompressionType();
	const auto &dialect = options.dialect_options;
	const auto &state = dialect.state_machine_options;
	const bool jsonl = StringUtil::CIEndsWith(file.path, ".jsonl");
	// Only split CSV records before sniffing when the dialect is known. Quoted
	// fields may contain line endings, including across read block boundaries.
	const bool csv = StringUtil::CIEndsWith(file.path, ".csv") && options.store_rejects.GetValue() &&
	                 dialect.header.IsSetByUser() && dialect.header.GetValue() && state.delimiter.IsSetByUser() &&
	                 state.delimiter.GetValue().size() == 1 && state.quote.IsSetByUser() && state.escape.IsSetByUser() &&
	                 state.quote.GetValue() == state.escape.GetValue() && !state.comment.GetValue();
	if (HasKnownBufferRanges() && (jsonl || csv) && file_size > options.maximum_line_size.GetValue() &&
	    !dialect.skip_rows.IsSetByUser() &&
	    (options.ignore_errors.GetValue() || options.store_rejects.GetValue() ||
	     (options.auto_detect && !options.multi_file_reader && !options.ignore_errors.IsSetByUser() &&
	      !options.store_rejects.IsSetByUser()))) {
		IndexOversizedLines(context_p, options.maximum_line_size.GetValue(), csv ? state.delimiter.GetValue()[0] : 0,
		                    csv ? state.quote.GetValue() : 0);
	}
}

unique_ptr<FileHandle> CSVFileHandle::OpenFileHandle(FileSystem &fs, Allocator &allocator, const OpenFileInfo &file,
                                                     FileCompressionType compression) {
	FileOpenFlags flags = FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS | std::move(compression);
	flags.SetCachingMode(CachingMode::CACHE_REMOTE_ONLY);
	auto file_handle = fs.OpenFile(file, flags);
	if (file_handle->CanSeek()) {
		file_handle->Reset();
	}
	return file_handle;
}

unique_ptr<CSVFileHandle> CSVFileHandle::OpenFile(ClientContext &context, const OpenFileInfo &file,
                                                  const CSVReaderOptions &options) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto &allocator = BufferAllocator::Get(context);
	auto file_handle = OpenFileHandle(fs, allocator, file, options.compression);
	return make_uniq<CSVFileHandle>(context, std::move(file_handle), file, options);
}

double CSVFileHandle::GetProgress() const {
	return static_cast<double>(file_handle->GetProgress());
}

bool CSVFileHandle::CanSeek() const {
	return can_seek;
}

void CSVFileHandle::Seek(const idx_t position) const {
	if (!can_seek) {
		if (is_pipe) {
			throw InternalException("Trying to seek a piped CSV File.");
		}
		throw InternalException("Trying to seek a compressed CSV File.");
	}
	file_handle->Seek(position);
}

bool CSVFileHandle::OnDiskFile() const {
	return on_disk_file;
}

void CSVFileHandle::Reset() {
	file_handle->Reset();
	encoder.Reset();
	finished = false;
	requested_bytes = 0;
}

bool CSVFileHandle::IsPipe() const {
	return is_pipe;
}

idx_t CSVFileHandle::FileSize() const {
	return file_size;
}

bool CSVFileHandle::HasKnownBufferRanges() const {
	return compression_type == FileCompressionType::UNCOMPRESSED && can_seek && !is_pipe &&
	       encoder.encoding_name == "utf-8";
}

bool CSVFileHandle::FinishedReading() const {
	return finished;
}

idx_t CSVFileHandle::Read(void *buffer, idx_t nr_bytes) {
	// We avoid reading past the original size of the file for uncompressed files in utf-8 encoding. This avoids reading
	// the data that is written after opening the file. This can be useful, for example when reading a duckdb log file
	// in csv format while logging is enabled
	if (file_handle->GetFileCompressionType() == FileCompressionType::UNCOMPRESSED && file_handle->CanSeek() &&
	    encoder.encoding_name == "utf-8") {
		nr_bytes = MinValue<idx_t>(nr_bytes, file_size - file_handle->SeekPosition());
	}

	requested_bytes += nr_bytes;
	// if this is a plain file source OR we can seek we are not caching anything
	idx_t bytes_read = 0;
	if (encoder.encoding_name == "utf-8") {
		bytes_read = static_cast<idx_t>(file_handle->Read(context, buffer, nr_bytes));
	} else {
		bytes_read = encoder.Encode(*file_handle, static_cast<char *>(buffer), nr_bytes);
	}
	if (!finished) {
		finished = bytes_read == 0;
	}
	uncompressed_bytes_read.fetch_add(static_cast<idx_t>(bytes_read), std::memory_order_relaxed);
	return UnsafeNumericCast<idx_t>(bytes_read);
}

// Index only rejected ranges so parallel
// readers can address a contiguous view without buffering or copying whole rows.
void CSVFileHandle::IndexOversizedLines(ClientContext &client, idx_t limit, char delimiter, char quote) {
	vector<char> block(MinValue<idx_t>(file_size, 1024 * 1024));
	idx_t start = 0, line = 0, removed = 0;
	auto finish = [&](idx_t end) {
		auto length = end - start;
		if (length > limit && (!delimiter || start != 0)) {
			oversized.push_back({start, length, line, start - removed});
			removed += length;
		}
		start = end;
		line++;
	};
	bool cr = false, quoted = false, field_start = true, pending_quote = false;
	for (idx_t base = 0; base < file_size;) {
		client.InterruptCheck();
		auto count = MinValue<idx_t>(block.size(), file_size - base);
		file_handle->Read(context, block.data(), count, base);
		for (idx_t i = 0; i < count; i++) {
			if (cr && block[i] != '\n') {
				finish(base + i);
			}
			const auto ch = block[i];
			cr = false;
			if (quote) {
				if (pending_quote) {
					pending_quote = false;
					if (ch == quote) {
						continue; // doubled quote inside a quoted field
					}
					quoted = false;
				}
				if (quoted) {
					pending_quote = ch == quote;
					continue;
				}
				if (field_start && ch == quote) {
					quoted = true;
					field_start = false;
					continue;
				}
				field_start = ch == delimiter || ch == '\r' || ch == '\n';
			}
			cr = block[i] == '\r';
			if (block[i] == '\n') {
				finish(base + i + 1);
			}
		}
		base += count;
	}
	if (start < file_size) {
		finish(file_size);
	}
	file_size -= removed;
}

void CSVFileHandle::ReportOversizedLines(CSVErrorHandler &handler, const CSVReaderOptions &options) {
	if (!options.store_rejects.GetValue()) {
		return;
	}
	for (auto &row : oversized) {
		auto count = row.length;
		if (options.rejects_line_size_limit && count > options.rejects_line_size_limit) {
			// Read one extra byte to trigger the normal UTF-8 safe truncation.
			count = options.rejects_line_size_limit + 1;
		}
		string sample(count, '\0');
		file_handle->Read(context, &sample[0], count, row.start);
		if (count == row.length) {
			while (!sample.empty() && (sample.back() == '\r' || sample.back() == '\n')) {
				sample.pop_back();
			}
		}
		auto message = "Maximum line size of " + to_string(options.maximum_line_size.GetValue()) +
		               " bytes exceeded. Actual Size:" + to_string(row.length) + " bytes.";
		handler.Error(CSVError(message, MAXIMUM_LINE_SIZE, 0, std::move(sample), LinesPerBoundary(0, row.line),
		                       row.start, row.start, options, "", file.path));
	}
}

void CSVFileHandle::ReadAt(void *buffer, idx_t nr_bytes, idx_t position) {
	D_ASSERT(HasKnownBufferRanges());
	D_ASSERT(position + nr_bytes <= file_size);
	if (oversized.empty()) {
		file_handle->Read(context, buffer, nr_bytes, position);
		return;
	}
	auto next = std::upper_bound(oversized.begin(), oversized.end(), position,
	                             [](idx_t pos, const OversizedLine &row) { return pos < row.logical_start; });
	while (nr_bytes) {
		idx_t physical = position;
		if (next != oversized.begin()) {
			auto &prev = *(next - 1);
			physical += prev.start + prev.length - prev.logical_start;
		}
		auto count = next == oversized.end() ? nr_bytes : MinValue(nr_bytes, next->logical_start - position);
		file_handle->Read(context, buffer, count, physical);
		position += count;
		buffer = static_cast<char *>(buffer) + count;
		nr_bytes -= count;
		while (next != oversized.end() && next->logical_start == position) {
			++next;
		}
	}
}

string CSVFileHandle::ReadLine() {
	bool carriage_return = false;
	string result;
	char buffer[1];
	while (true) {
		idx_t bytes_read = Read(buffer, 1);
		if (bytes_read == 0) {
			return result;
		}
		if (carriage_return) {
			if (buffer[0] != '\n') {
				if (!file_handle->CanSeek()) {
					throw BinderException(
					    "Carriage return newlines not supported when reading CSV files in which we cannot seek");
				}
				file_handle->Seek(file_handle->SeekPosition() - 1);
				return result;
			}
		}
		if (buffer[0] == '\n') {
			return result;
		}
		if (buffer[0] != '\r') {
			result += buffer[0];
		} else {
			carriage_return = true;
		}
	}
}

string CSVFileHandle::GetFilePath() {
	return file.path;
}

} // namespace duckdb
