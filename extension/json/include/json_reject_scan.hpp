#pragma once

#include "json_scan.hpp"
#include "duckdb/common/json_reject_sink.hpp"
#include "utf8proc_wrapper.hpp"

namespace duckdb {

// An opt-in ordered reader. Schema sampling uses JSONReader as usual and
// never opens the sink. Execution owns one byte cursor, including for LIMIT.
class JSONRejectScan {
	struct Row {
		idx_t line, start, size, error_offset = 0;
		string text, type, message;
	};

public:
	JSONRejectScan(ClientContext &client, JSONReader &reader, const JSONScanData &bind)
	    : context(client), options(bind.options), names(bind.key_names), transform(bind.transform_options),
	      input(1024 * 1024), validation_allocator(BufferAllocator::Get(client)) {
		reader.OpenJSONFile();
		file = &reader.GetFileHandle().GetHandle();
		if (!file->CanSeek() || file->IsPipe() || file->GetFileCompressionType() != FileCompressionType::UNCOMPRESSED) {
			throw NotImplementedException("JSON rejects require seekable, uncompressed JSONL input");
		}
		size = file->GetFileSize();
		transform.strict_cast = true;
		transform.error_duplicate_key = true;
		transform.delay_error = true;
		if (!options.sql_type_list.empty()) {
			check.Initialize(client, options.sql_type_list);
		}
		sink = JSONRejectSink::Open(client, reader.GetFileName(), options.rejects_path, options.rejects_limit,
		                            options.rejects_buffer_size, options.rejects_line_size_limit);
	}

	idx_t Read(JSONReaderScanState &state) {
		while (position < size) {
			state.ResetForNextParse();
			vector<Row> rows;
			idx_t bytes = 0;
			while (position < size && rows.size() < STANDARD_VECTOR_SIZE && bytes < input.size()) {
				Row row {};
				ReadLine(row);
				bytes += row.size;
				if (row.size > options.maximum_object_size) {
					row.type = "MAXIMUM_OBJECT_SIZE";
					row.message = StringUtil::Format("maximum_object_size of %llu bytes exceeded. Actual Size:%llu bytes.",
					                                 options.maximum_object_size, row.size);
				} else {
					if (row.start == 0 && StringUtil::StartsWith(row.text, "\xEF\xBB\xBF")) {
						row.text.erase(0, 3);
						row.start += 3;
					}
					if (row.text.find_first_not_of(" \t\r") == string::npos) {
						continue;
					}
				}
				auto &value = state.values[rows.size()];
				value = nullptr;
				if (row.type.empty()) {
					yyjson_read_err error {};
					auto doc = JSONCommon::ReadDocumentUnsafe(&row.text[0], row.text.size(), JSONCommon::READ_FLAG,
					                                          state.allocator.GetYYAlc(), &error);
					if (doc) {
						value = doc->root;
					} else {
						size_t bad = 0;
						const bool invalid = Utf8Proc::Analyze(row.text.data(), row.text.size(), nullptr, &bad) ==
						                     UnicodeType::INVALID;
						row.type = invalid ? "INVALID_ENCODING" : "INVALID_JSON";
						row.error_offset = invalid ? bad : error.pos;
						row.message = invalid ? "Invalid UTF-8" : error.msg;
					}
				}
				rows.push_back(std::move(row));
			}

			if (rows.empty()) {
				continue;
			}
			// Validate all bound columns, even under COUNT(*) or projection pushdown.
			// Most vectors succeed in one call; isolate bad rows only on failure.
			if (!options.sql_type_list.empty() && !Validate(state.values, rows.size())) {
				for (idx_t i = 0; i < rows.size(); i++) {
					if (state.values[i] && !Validate(state.values + i, 1)) {
						rows[i].type = "CAST_ERROR";
						rows[i].message = transform.error_message;
					}
				}
			}

			idx_t valid = 0;
			for (idx_t i = 0; i < rows.size(); i++) {
				auto &row = rows[i];
				if (row.type.empty()) {
					state.values[valid++] = state.values[i];
				} else {
					sink->Append(row.line, row.start, row.start + row.error_offset, row.type, row.message,
					             row.text.data(), row.text.size());
				}
			}
			if (valid) {
				// The consumer may stop after this chunk (LIMIT).
				sink->Flush();
				return valid;
			}
		}
		sink->Flush();
		return 0;
	}

private:
	void ReadLine(Row &row) {
		row.start = position;
		row.line = ++line;
		while (position < size) {
			if (position == end) {
				context.InterruptCheck();
				begin = position;
				end = begin + MinValue<idx_t>(input.size(), size - begin);
				file->Read(context, input.data(), end - begin, begin);
			}
			auto ptr = input.data() + (position - begin);
			auto newline = static_cast<const char *>(memchr(ptr, '\n', end - position));
			const idx_t count = newline ? NumericCast<idx_t>(newline - ptr) : end - position;
			position += count + (newline ? 1 : 0);
			row.size = position - row.start;
			if (row.size <= options.maximum_object_size || !options.rejects_line_size_limit) {
				row.text.append(ptr, count);
			} else {
				auto cap = options.rejects_line_size_limit;
				if (row.text.size() > cap) {
					row.text.resize(cap);
				} else {
					row.text.append(ptr, MinValue<idx_t>(count, cap - row.text.size()));
				}
			}
			if (newline) {
				break;
			}
		}
		if (!row.text.empty() && row.text.back() == '\r' && row.text.size() + 1 >= row.size) {
			row.text.pop_back();
		}
	}

	bool Validate(yyjson_val **values, idx_t count) {
		check.Reset();
		validation_allocator.Reset();
		transform.error_message.clear();
		transform.object_index = DConstants::INVALID_INDEX;
		auto alc = validation_allocator.GetYYAlc();
		if (options.record_type == JSONRecordType::VALUES) {
			return JSONTransform::Transform(values, alc, check.data[0], count, transform, nullptr);
		}
		vector<Vector *> vectors;
		for (auto &col : check.data) {
			vectors.push_back(&col);
		}
		return JSONTransform::TransformObject(values, alc, count, names, vectors, transform, nullptr, false);
	}

	ClientContext &context;
	const JSONReaderOptions &options;
	const vector<string> &names;
	JSONTransformOptions transform;
	optional_ptr<FileHandle> file;
	vector<char> input;
	idx_t size = 0, position = 0, begin = 0, end = 0, line = 0;
	DataChunk check;
	JSONAllocator validation_allocator;
	unique_ptr<JSONRejectSink> sink;
};

} // namespace duckdb
