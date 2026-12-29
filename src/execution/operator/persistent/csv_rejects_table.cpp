#include "duckdb/common/json_reject_sink.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_error.hpp"
#include "duckdb/common/oversized_line_index.hpp"
#include "utf8proc_wrapper.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/function/table/read_csv.hpp"
#include "duckdb/execution/operator/persistent/csv_rejects_table.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"

namespace duckdb {

class JSONRejectSinkImpl final : public JSONRejectSink {
public:
	JSONRejectSinkImpl(ClientContext &context, const string &input, const string &path, idx_t limit_p, idx_t buffer_size,
	                   idx_t preview_size_p)
	    : limit(limit_p), preview_size(preview_size_p) {
		if (!path.empty()) {
			writer = make_uniq<CSVRejectFileWriter>(context, path, buffer_size, limit);
			return;
		}
		auto tables = CSVRejectsTable::GetOrCreate(context, "reject_scans", "reject_errors");
		ReadCSVData data;
		tables->InitializeTable(context, data);
		const lock_guard<mutex> guard(tables->write_lock);
		scan_id = context.transaction.GetActiveQuery();
		file_id = tables->GetFileIndexBase(scan_id, nullptr, 1);
		errors = make_uniq<InternalAppender>(context, tables->GetErrorsTable(context));
		InternalAppender scans(context, tables->GetScansTable(context));
		scans.AppendRow(scan_id, file_id, string_t(input), Value(), Value(), Value(), Value(), Value::UINTEGER(0),
		                Value::BOOLEAN(false), Value(), Value(), Value(), string_t("read_json (newline_delimited)"));
		scans.Close();
	}

	void Append(idx_t line, idx_t start, idx_t position, const string &type, const string &message, const char *data,
	            idx_t size) override {
		if (limit && written >= limit) {
			return;
		}
		string sample(data, preview_size ? MinValue(size, preview_size) : size);
		if (!sample.empty()) {
			Utf8Proc::MakeValid(sample.data(), sample.size(), '.');
		}
		if (writer) {
			writer->Append(start, position, type, sample, message);
		} else {
			errors->AppendRow(scan_id, file_id, line, start + 1, position + 1, Value(), Value(), string_t(type),
			                  string_t(sample), string_t(message));
		}
		written++;
	}

	void Flush() override {
		if (writer) {
			writer->Flush();
		} else {
			errors->Flush();
		}
	}

private:
	unique_ptr<CSVRejectFileWriter> writer;
	unique_ptr<InternalAppender> errors;
	idx_t scan_id = 0, file_id = 0, written = 0;
	const idx_t limit, preview_size;
};

unique_ptr<JSONRejectSink> JSONRejectSink::Open(ClientContext &context, const string &input, const string &path,
                                               idx_t limit, idx_t buffer_size, idx_t preview_size) {
	return make_uniq<JSONRejectSinkImpl>(context, input, path, limit, buffer_size, preview_size);
}
// Report at execution time, never during schema inference. A LIMIT may stop
// the scan before it reaches the physical location of the oversized record.
void OversizedLineIndex::ReportJSON(ClientContext &context, FileHandle &handle, const string &path, idx_t limit) const {
	auto tables = CSVRejectsTable::GetOrCreate(context, "reject_scans", "reject_errors");
	ReadCSVData data;
	tables->InitializeTable(context, data);
	const lock_guard<mutex> guard(tables->write_lock);
	InternalAppender errors(context, tables->GetErrorsTable(context));
	InternalAppender scans(context, tables->GetScansTable(context));
	const idx_t scan_id = context.transaction.GetActiveQuery();
	const auto file_id = tables->GetFileIndexBase(scan_id, nullptr, 1);
	for (const auto &row : oversized) {
		context.InterruptCheck();
		string sample(MinValue<idx_t>(row.length, data.options.rejects_line_size_limit), '\0');
		handle.Read(context, &sample[0], sample.size(), row.start);
		Utf8Proc::MakeValid(sample.data(), sample.size(), '.');
		auto message = StringUtil::Format("maximum_object_size of %llu bytes exceeded. Actual Size:%llu bytes.",
		                                  limit, row.length);
		errors.AppendRow(scan_id, file_id, row.line + 1, row.start + 1, row.start + 1, Value(), Value(),
		                 string_t("LINE SIZE OVER MAXIMUM"), string_t(sample), string_t(message));
	}
	scans.AppendRow(scan_id, file_id, string_t(path), Value(), Value(), Value(), Value(), Value::UINTEGER(0),
	                Value::BOOLEAN(false), Value(), Value(), Value(), string_t("read_json (newline_delimited)"));
	errors.Close();
	scans.Close();
}


TableCatalogEntry &CSVRejectsTable::GetErrorsTable(ClientContext &context) {
	auto &temp_catalog = Catalog::GetCatalog(context, Identifier::TempCatalog());
	auto &table_entry = temp_catalog.GetEntry<TableCatalogEntry>(
	    context, QualifiedName(Identifier::TempCatalog(), Identifier::DefaultSchema(), Identifier(errors_table)));
	return table_entry;
}

TableCatalogEntry &CSVRejectsTable::GetScansTable(ClientContext &context) {
	auto &temp_catalog = Catalog::GetCatalog(context, Identifier::TempCatalog());
	auto &table_entry = temp_catalog.GetEntry<TableCatalogEntry>(
	    context, QualifiedName(Identifier::TempCatalog(), Identifier::DefaultSchema(), Identifier(scan_table)));
	return table_entry;
}

shared_ptr<CSVRejectsTable> CSVRejectsTable::GetOrCreate(ClientContext &context, const string &rejects_scan,
                                                         const string &rejects_error) {
	// Check that these names can't be the same
	if (rejects_scan == rejects_error) {
		throw BinderException("The names of the rejects scan and rejects error tables can't be the same. Use different "
		                      "names for these tables.");
	}
	// length-prefix the scan name so that different name pairs can't produce the same key
	auto upper_scan = StringUtil::Upper(rejects_scan);
	auto key = StringUtil::Format("CSV_REJECTS_TABLE_CACHE_ENTRY_%llu_%s_%s", upper_scan.size(), upper_scan,
	                              StringUtil::Upper(rejects_error));
	auto &cache = ObjectCache::GetObjectCache(context);
	auto &catalog = Catalog::GetCatalog(context, Identifier::TempCatalog());
	auto rejects_scan_exist =
	    catalog.GetEntry<TableCatalogEntry>(
	        context, QualifiedName(catalog.GetName(), Identifier::DefaultSchema(), Identifier(rejects_scan)),
	        OnEntryNotFound::RETURN_NULL) != nullptr;
	auto rejects_error_exist =
	    catalog.GetEntry<TableCatalogEntry>(
	        context, QualifiedName(catalog.GetName(), Identifier::DefaultSchema(), Identifier(rejects_error)),
	        OnEntryNotFound::RETURN_NULL) != nullptr;
	if ((rejects_scan_exist || rejects_error_exist) && !cache.Get<CSVRejectsTable>(key)) {
		std::ostringstream error;
		if (rejects_scan_exist) {
			error << "Reject Scan Table name \"" << rejects_scan << "\" is already in use. ";
		}
		if (rejects_error_exist) {
			error << "Reject Error Table name \"" << rejects_error << "\" is already in use. ";
		}
		error << "Either drop the used name(s), or give other name options in the CSV Reader function.\n";
		throw BinderException(error.str());
	}

	return cache.GetOrCreate<CSVRejectsTable>(key, rejects_scan, rejects_error);
}

idx_t CSVRejectsTable::GetFileIndexBase(idx_t query_id, const void *scan_key, idx_t file_count) {
	const lock_guard<mutex> lock(file_index_lock);
	if (file_index_query_id != query_id) {
		// the file indexes are unique within a query
		file_index_query_id = query_id;
		next_file_index = 0;
		scan_file_index_base.clear();
	}
	if (!scan_key) {
		// we cannot tell which scan this file belongs to - give it an index of its own
		return next_file_index++;
	}
	auto entry = scan_file_index_base.find(scan_key);
	if (entry != scan_file_index_base.end()) {
		return entry->second;
	}
	const idx_t base = next_file_index;
	next_file_index += MaxValue<idx_t>(file_count, 1);
	scan_file_index_base.emplace(scan_key, base);
	return base;
}

void CSVRejectsTable::InitializeTable(ClientContext &context, const ReadCSVData &data) {
	// every file of a scan initializes the table it reports its rejects to, and files are opened in parallel
	const lock_guard<mutex> lock(write_lock);
	// (Re)Create the temporary rejects table
	auto &catalog = Catalog::GetCatalog(context, Identifier::TempCatalog());

	// Create CSV_ERROR_TYPE ENUM
	string enum_name = "CSV_ERROR_TYPE";
	constexpr uint8_t number_of_accepted_errors = 11;
	Vector order_errors(LogicalType::VARCHAR, number_of_accepted_errors);
	order_errors.SetValue(0, "CAST");
	order_errors.SetValue(1, "MISSING COLUMNS");
	order_errors.SetValue(2, "TOO MANY COLUMNS");
	order_errors.SetValue(3, "UNQUOTED VALUE");
	order_errors.SetValue(4, "LINE SIZE OVER MAXIMUM");
	order_errors.SetValue(5, "INVALID ENCODING");
	order_errors.SetValue(6, "INVALID STATE");
	order_errors.SetValue(7, "INVALID_JSON");
	order_errors.SetValue(8, "MAXIMUM_OBJECT_SIZE");
	order_errors.SetValue(9, "CAST_ERROR");
	order_errors.SetValue(10, "INVALID_ENCODING");

	LogicalType enum_type = LogicalType::ENUM(enum_name, order_errors, number_of_accepted_errors);
	auto type_info = make_uniq<CreateTypeInfo>(enum_name, enum_type);
	type_info->temporary = true;
	type_info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateType(context, *type_info);

	// Create Rejects Scans Table
	{
		auto info = make_uniq<CreateTableInfo>(
		    QualifiedName(Identifier::TempCatalog(), Identifier::DefaultSchema(), Identifier(scan_table)));
		info->temporary = true;
		info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
		// 0. Scan ID
		info->columns.AddColumn(ColumnDefinition("scan_id", LogicalType::UBIGINT));
		// 1. File ID (within the scan)
		info->columns.AddColumn(ColumnDefinition("file_id", LogicalType::UBIGINT));
		// 2. File Path
		info->columns.AddColumn(ColumnDefinition("file_path", LogicalType::VARCHAR));
		// 3. Delimiter
		info->columns.AddColumn(ColumnDefinition("delimiter", LogicalType::VARCHAR));
		// 4. Quote
		info->columns.AddColumn(ColumnDefinition("quote", LogicalType::VARCHAR));
		// 5. Escape
		info->columns.AddColumn(ColumnDefinition("escape", LogicalType::VARCHAR));
		// 6. NewLine Delimiter
		info->columns.AddColumn(ColumnDefinition("newline_delimiter", LogicalType::VARCHAR));
		// 7. Skip Rows
		info->columns.AddColumn(ColumnDefinition("skip_rows", LogicalType::UINTEGER));
		// 8. Has Header
		info->columns.AddColumn(ColumnDefinition("has_header", LogicalType::BOOLEAN));
		// 9. List<Struct<Column-Name:Types>>
		info->columns.AddColumn(ColumnDefinition("columns", LogicalType::VARCHAR));
		// 10. Date Format
		info->columns.AddColumn(ColumnDefinition("date_format", LogicalType::VARCHAR));
		// 11. Timestamp Format
		info->columns.AddColumn(ColumnDefinition("timestamp_format", LogicalType::VARCHAR));
		// 12. CSV read function with all the options used
		info->columns.AddColumn(ColumnDefinition("user_arguments", LogicalType::VARCHAR));
		catalog.CreateTable(context, std::move(info));
	}
	{
		// Create Rejects Error Table
		auto info = make_uniq<CreateTableInfo>(
		    QualifiedName(Identifier::TempCatalog(), Identifier::DefaultSchema(), Identifier(errors_table)));
		info->temporary = true;
		info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
		// 0. Scan ID
		info->columns.AddColumn(ColumnDefinition("scan_id", LogicalType::UBIGINT));
		// 1. File ID (within the scan)
		info->columns.AddColumn(ColumnDefinition("file_id", LogicalType::UBIGINT));
		// 2. Row Line
		info->columns.AddColumn(ColumnDefinition("line", LogicalType::UBIGINT));
		// 3. Byte Position of the start of the line
		info->columns.AddColumn(ColumnDefinition("line_byte_position", LogicalType::UBIGINT));
		// 4. Byte Position where error occurred
		info->columns.AddColumn(ColumnDefinition("byte_position", LogicalType::UBIGINT));
		// 5. Column Index (If Applicable)
		info->columns.AddColumn(ColumnDefinition("column_idx", LogicalType::UBIGINT));
		// 6. Column Name (If Applicable)
		info->columns.AddColumn(ColumnDefinition("column_name", LogicalType::VARCHAR));
		// 7. Error Type
		info->columns.AddColumn(ColumnDefinition("error_type", enum_type));
		// 8. Original CSV Line
		info->columns.AddColumn(ColumnDefinition("csv_line", LogicalType::VARCHAR));
		// 9. Full Error Message
		info->columns.AddColumn(ColumnDefinition("error_message", LogicalType::VARCHAR));
		catalog.CreateTable(context, std::move(info));
	}

	count = 0;
}

} // namespace duckdb
