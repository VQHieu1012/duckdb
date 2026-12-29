#pragma once

#include "duckdb/common/file_system.hpp"
#include "duckdb/main/client_context.hpp"
#include <algorithm>

namespace duckdb {

// Map logical reads to original byte ranges without materializing rejected records.
// Built once before parallel reads. Consecutive rejects share a logical offset.
struct OversizedLineIndex {
	struct OversizedLine {
		idx_t start;
		idx_t length;
		idx_t line;
		idx_t logical_start;
	};
	vector<OversizedLine> oversized;

	idx_t Build(FileHandle &handle, ClientContext &client, idx_t file_size, idx_t limit, char delimiter, char quote) {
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
			handle.Read(client, block.data(), count, base);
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
		return file_size - removed;
	}

	void Read(FileHandle &handle, QueryContext context, void *buffer, idx_t nr_bytes, idx_t position) const {
		if (oversized.empty()) {
			handle.Read(context, buffer, nr_bytes, position);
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
			handle.Read(context, buffer, count, physical);
			position += count;
			buffer = static_cast<char *>(buffer) + count;
			nr_bytes -= count;
			while (next != oversized.end() && next->logical_start == position) {
				++next;
			}
		}
	}

	DUCKDB_API void ReportJSON(ClientContext &context, FileHandle &handle, const string &path, idx_t limit) const;
};

} // namespace duckdb
