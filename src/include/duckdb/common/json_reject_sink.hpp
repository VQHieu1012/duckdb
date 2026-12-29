#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {
class ClientContext;

// One sink per execution. Parsers pass zero-based offsets and retain ownership
// of the input; the sink copies only the configured preview.
class JSONRejectSink {
public:
	virtual ~JSONRejectSink() = default;
	static DUCKDB_API unique_ptr<JSONRejectSink> Open(ClientContext &context, const string &input, const string &path,
	                                                idx_t limit, idx_t buffer_size, idx_t preview_size);
	virtual void Append(idx_t line, idx_t position, idx_t error_position, const string &type, const string &message,
	                    const char *data, idx_t size) = 0;
	virtual void Flush() = 0;
};
} // namespace duckdb
