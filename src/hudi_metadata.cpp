#include "hudi_metadata.hpp"

#include "hudi_arrow_reader.hpp"
#include "hudi_file_io.hpp"
#include "hudi_ffi.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/function/table/arrow.hpp"

namespace duckdb {

// A string that crosses the C-ABI FFI is read on the Rust side up to its first
// NUL, so an embedded NUL in a DuckDB string is silently truncated: a time
// parameter could still name a real instant and return the wrong rows, and a
// path could open a different table. Reject NUL at bind, before the table opens
// or a plan starts, naming the parameter.
static void RejectEmbeddedNul(const string &value, const string &fn, const char *param) {
	if (value.find('\0') != string::npos) {
		throw BinderException("%s: `%s` must not contain a NUL character (it is read as a C string)", fn.c_str(), param);
	}
}


//===--------------------------------------------------------------------===//
// hudi_info(uri) / hudi_files(uri)
//===--------------------------------------------------------------------===//

// A failure is returned as the text "Error: ..." rather than thrown, so a
// listing over many tables reports each one.
static string Describe(ClientContext &context, const string &uri_p, int kind) {
	auto uri = HudiResolveUri(context, uri_p);
	RejectEmbeddedNul(uri, "hudi_info", "table path");
	// The metadata functions must obey the same host file-system policy as
	// the scan: route through DuckDB's file system when the scan would, and
	// refuse the native object store when the policy forbids it (C4-F1).
	shared_ptr<HudiTableHandle> handle;
	if (HudiShouldReadThroughDuckDB(context, uri, "")) {
		handle = HudiOpenWithDuckDBFileSystem(context, uri, "");
	} else if (auto denial = HudiNativeIoDenial(context, uri); !denial.empty()) {
		return "Error: " + denial;
	} else {
		HudiTable *table = nullptr;
		if (hudi_table_open(uri.c_str(), nullptr, &table) != 0) {
			return "Error: " + HudiLastError();
		}
		handle = make_shared_ptr<HudiTableHandle>(table);
	}
	char *text = nullptr;
	if (hudi_table_describe(handle->ptr, kind, &text) != 0) {
		return "Error: " + HudiLastError();
	}
	string result(text);
	hudi_string_free(text);
	return result;
}

template <int KIND>
static void HudiDescribeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t uri) {
		return StringVector::AddString(result, Describe(context, uri.GetString(), KIND));
	});
}

vector<ScalarFunction> HudiScalarFunctions() {
	vector<ScalarFunction> result;
	result.emplace_back("hudi_info", vector<LogicalType> {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                    HudiDescribeFunction<0>);
	result.emplace_back("hudi_files", vector<LogicalType> {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                    HudiDescribeFunction<1>);
	// The result is the table's state when the query runs, so a prepared
	// statement binds the call again at each execution instead of keeping a
	// constant folded at PREPARE.
	for (auto &function : result) {
		function.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	}
	return result;
}

//===--------------------------------------------------------------------===//
// hudi_mdt(uri) / hudi_commits(uri) / hudi_stats(uri)
//===--------------------------------------------------------------------===//

struct HudiMetadataBindData : public TableFunctionData {
	string function_name;
	string uri;
	int kind = 0;
	shared_ptr<HudiTableHandle> table;
	ArrowTableSchema arrow_table;
	vector<LogicalType> types;

	// The stream bind opened to learn the schema, handed to the first scan so
	// the rows are not produced twice.
	mutex lock;
	unique_ptr<ArrowArrayStreamWrapper> pending_stream;

	unique_ptr<ArrowArrayStreamWrapper> OpenStream() {
		auto stream = make_uniq<ArrowArrayStreamWrapper>();
		if (hudi_table_metadata_stream(table->ptr, kind, &stream->arrow_array_stream) != 0) {
			ThrowHudiError(function_name);
		}
		return stream;
	}

	// The rows are as of the bind, so a prepared statement binds again at
	// every execution.
	bool SupportStatementCache() const override {
		return false;
	}

	// The data stream of the function, opened on the first scan (never at
	// bind, which takes only the zero-row schema stream above).
	unique_ptr<ArrowArrayStreamWrapper> TakeStream() {
		lock_guard<mutex> guard(lock);
		if (pending_stream) {
			return std::move(pending_stream);
		}
		return OpenStream();
	}
};

struct HudiMetadataGlobalState : public GlobalTableFunctionState {
	unique_ptr<ArrowArrayStreamWrapper> stream;
	idx_t MaxThreads() const override {
		return 1;
	}
};

struct HudiMetadataLocalState : public LocalTableFunctionState {
	HudiMetadataLocalState(ClientContext &context, vector<LogicalType> types) : reader(context, std::move(types)) {
	}
	HudiArrowReader reader;
	DataChunk converted;
};

template <int KIND>
static unique_ptr<FunctionData> HudiMetadataBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<HudiMetadataBindData>();
	result->function_name = input.table_function.GetName().GetIdentifierName();
	result->kind = KIND;
	if (input.inputs.empty() || input.inputs[0].IsNull()) {
		throw BinderException("%s: the table path (uri) is required", result->function_name);
	}
	result->uri = StringValue::Get(input.inputs[0]);
	if (result->uri.empty()) {
		throw BinderException("%s: the table path (uri) is required", result->function_name);
	}
	result->uri = HudiResolveUri(context, result->uri);
	RejectEmbeddedNul(result->uri, result->function_name, "table path");
	// Same host file-system policy as the scan: DuckDB's file system when the
	// scan would use it, a denial when the policy forbids the native object
	// store (C4-F1).
	if (HudiShouldReadThroughDuckDB(context, result->uri, "")) {
		result->table = HudiOpenWithDuckDBFileSystem(context, result->uri, "");
	} else if (auto denial = HudiNativeIoDenial(context, result->uri); !denial.empty()) {
		throw PermissionException("%s: %s", result->function_name, denial);
	} else {
		HudiTable *table = nullptr;
		if (hudi_table_open(result->uri.c_str(), nullptr, &table) != 0) {
			ThrowHudiError(result->function_name);
		}
		result->table = make_shared_ptr<HudiTableHandle>(table);
	}

	// Learn the result columns from the zero-row schema stream: no data of the
	// function is read at bind, so a schema-only query (DESCRIBE, LIMIT 0) does
	// not pay the cost of opening every base file. The rows are produced by the
	// stream TakeStream hands to the first scan.
	auto schema_stream = make_uniq<ArrowArrayStreamWrapper>();
	if (hudi_table_metadata_schema(result->table->ptr, result->kind,
	                               &schema_stream->arrow_array_stream) != 0) {
		ThrowHudiError(result->function_name);
	}
	ArrowSchemaWrapper schema;
	schema_stream->GetSchema(schema);
	ArrowTableFunction::PopulateArrowTableSchema(context, result->arrow_table, schema.arrow_schema);
	for (auto &name : result->arrow_table.GetNames()) {
		names.emplace_back(name);
	}
	return_types = result->arrow_table.GetTypes();
	result->types = return_types;
	return std::move(result);
}

static unique_ptr<GlobalTableFunctionState> HudiMetadataInitGlobal(ClientContext &context,
                                                                   TableFunctionInitInput &input) {
	auto &bind = input.bind_data->CastNoConst<HudiMetadataBindData>();
	auto result = make_uniq<HudiMetadataGlobalState>();
	result->stream = bind.TakeStream();
	return std::move(result);
}

static unique_ptr<LocalTableFunctionState> HudiMetadataInitLocal(ExecutionContext &context,
                                                                 TableFunctionInitInput &input,
                                                                 GlobalTableFunctionState *global_state_p) {
	auto &bind = input.bind_data->Cast<HudiMetadataBindData>();
	auto &global_state = global_state_p->Cast<HudiMetadataGlobalState>();
	auto result = make_uniq<HudiMetadataLocalState>(context.client, bind.types);
	result->converted.Initialize(context.client, bind.types);
	if (global_state.stream) {
		result->reader.Open(std::move(global_state.stream));
	}
	return std::move(result);
}

static void HudiMetadataScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &local_state = data.local_state->Cast<HudiMetadataLocalState>();
	auto count = local_state.reader.Next(local_state.converted);
	if (count == 0) {
		return;
	}
	for (idx_t i = 0; i < output.ColumnCount(); i++) {
		output.data[i].Reference(local_state.converted.data[i]);
	}
	output.CheckCardinality(count);
}

template <int KIND>
static TableFunction MetadataFunction(const string &name) {
	TableFunction function(Identifier(name), {LogicalType::VARCHAR}, HudiMetadataScan, HudiMetadataBind<KIND>,
	                       HudiMetadataInitGlobal, HudiMetadataInitLocal);
	return function;
}

vector<TableFunction> HudiMetadataFunctions() {
	vector<TableFunction> result;
	result.push_back(MetadataFunction<0>("hudi_mdt"));
	result.push_back(MetadataFunction<1>("hudi_commits"));
	result.push_back(MetadataFunction<2>("hudi_stats"));
	return result;
}

} // namespace duckdb
