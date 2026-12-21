#include "hudi_copy.hpp"

#include "hudi_ffi.hpp"
#include "hudi_file_io.hpp"

#include "duckdb/common/arrow/arrow_appender.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_statement.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"

#include <filesystem>

namespace duckdb {
namespace {

constexpr idx_t MAX_APPEND_ROWS = 100000;
constexpr idx_t MAX_APPEND_BYTES = 64 * 1024 * 1024;

struct HudiCopyBindData : public FunctionData {
	HudiCopyBindData(vector<LogicalType> types_p, vector<string> names_p, HudiWriteOperation operation_p = HUDI_APPEND,
	                 string snapshot_p = "", HudiCreateOptions create_p = {})
	    : types(std::move(types_p)), names(std::move(names_p)), operation(operation_p), snapshot(std::move(snapshot_p)),
	      create(std::move(create_p)) {
	}

	vector<LogicalType> types;
	vector<string> names;
	HudiWriteOperation operation;
	string snapshot;
	HudiCreateOptions create;
	vector<column_t> data_columns;
	vector<column_t> metadata_columns;
	bool cow_only = false;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<HudiCopyBindData>(*this);
	}

	bool Equals(const FunctionData &other) const override {
		auto &data = other.Cast<HudiCopyBindData>();
		return types == data.types && names == data.names && operation == data.operation && snapshot == data.snapshot &&
		       create.key == data.create.key && create.merge_on_read == data.create.merge_on_read &&
		       data_columns == data.data_columns && metadata_columns == data.metadata_columns && cow_only == data.cow_only;
	}
};

struct HudiCopyState : public GlobalFunctionData {
	HudiCopyState(const HudiCopyBindData &data, ClientProperties properties_p, string path_p)
	    : properties(std::move(properties_p)), appender(data.types, STANDARD_VECTOR_SIZE, properties, {}),
	      path(std::move(path_p)) {
	}

	ClientProperties properties;
	ArrowAppender appender;
	string path;
};

bool IsS3Target(const string &path) {
	return StringUtil::StartsWith(path, "s3://");
}

} // namespace

void CheckHudiWriteTarget(ClientContext &context, const string &path) {
	if (path.find('\0') != string::npos ||
	    (!IsS3Target(path) && (path.compare(0, 2, "//") == 0 || path.compare(0, 2, "\\\\") == 0 ||
	                           !std::filesystem::u8path(path).is_absolute()))) {
		throw InvalidInputException("Hudi COPY requires an absolute local path or an s3:// table URI");
	}
	auto denial = HudiNativeIoDenial(context, path);
	if (!denial.empty()) {
		throw PermissionException("Hudi COPY: %s", denial);
	}
	if (!context.transaction.IsAutoCommit()) {
		throw TransactionException("Hudi COPY requires autocommit");
	}
}

namespace {

struct HudiWriteSecrets {
	HudiWriteSecrets(ClientContext &context, const string &path) : fields(HudiS3WriteSecretFields(context, path)) {
		for (const auto &field : fields) {
			if (field.second.find('\0') != string::npos) {
				throw InvalidInputException("A Hudi S3 secret field contains a NUL character");
			}
			keys.push_back(field.first.c_str());
			values.push_back(field.second.c_str());
		}
	}

	vector<pair<string, string>> fields;
	vector<const char *> keys;
	vector<const char *> values;
};

unique_ptr<GlobalFunctionData> InitializeCopy(ClientContext &context, FunctionData &bind_data, const string &path) {
	CheckHudiWriteTarget(context, path);
	auto &data = bind_data.Cast<HudiCopyBindData>();
	if (!IsS3Target(path) && data.operation != HUDI_CREATE) {
		auto &fs = FileSystem::GetFileSystem(context);
		if (!fs.DirectoryExists(path) || !fs.FileExists(fs.JoinPath(path, ".hoodie/hoodie.properties"))) {
			throw IOException("Hudi COPY requires an existing Hudi table directory: %s", path);
		}
	}
	return make_uniq<HudiCopyState>(data, context.GetClientProperties(), path);
}

void CopySink(ExecutionContext &, FunctionData &bind_data, GlobalFunctionData &global, LocalFunctionData &,
              DataChunk &chunk) {
	auto &appender = global.Cast<HudiCopyState>().appender;
	if (chunk.size() > MAX_APPEND_ROWS - appender.RowCount()) {
		throw InvalidInputException("Hudi COPY is limited to %llu rows per commit", MAX_APPEND_ROWS);
	}
	auto &data = bind_data.Cast<HudiCopyBindData>();
	if (data.metadata_columns.empty()) {
		appender.Append(chunk, 0, chunk.size(), chunk.size());
	} else {
		for (auto index : data.metadata_columns) {
			if (VectorOperations::HasNotNull(chunk.data[index])) {
				throw InvalidInputException("Hudi metadata columns cannot be supplied by an INSERT");
			}
		}
		DataChunk projection;
		projection.InitializeEmpty(data.types);
		projection.ReferenceColumns(chunk, data.data_columns);
		appender.Append(projection, 0, projection.size(), projection.size());
	}
	if (appender.ByteSize() > MAX_APPEND_BYTES) {
		throw InvalidInputException("Hudi COPY is limited to 64 MiB of Arrow data per commit");
	}
}

void FinalizeCopy(ClientContext &context, FunctionData &bind_data, GlobalFunctionData &global) {
	auto &state = global.Cast<HudiCopyState>();
	auto &data = bind_data.Cast<HudiCopyBindData>();
	if (!state.appender.RowCount() && data.operation != HUDI_CREATE) {
		return;
	}
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	CheckHudiWriteTarget(context, state.path);
	ArrowSchemaWrapper schema;
	ArrowConverter::ToArrowSchema(&schema.arrow_schema, data.types, data.names, state.properties);
	ArrowArrayWrapper array;
	if (state.appender.RowCount()) {
		array.arrow_array = state.appender.Finalize();
	}
	HudiWriteSecrets secret(context, state.path);
	if (data.operation == HUDI_CREATE) {
		auto *rows = array.arrow_array.release ? &array.arrow_array : nullptr;
		if (hudi_table_create(state.path.c_str(), secret.keys.data(), secret.values.data(), secret.fields.size(),
		                      data.create.key.c_str(), data.create.merge_on_read, &schema.arrow_schema, rows)) {
			ThrowHudiError("failed to create Hudi table");
		}
		return;
	}
	if (hudi_table_write(state.path.c_str(), secret.keys.data(), secret.values.data(), secret.fields.size(),
	                     &schema.arrow_schema, &array.arrow_array, data.operation,
	                     data.snapshot.empty() ? nullptr : data.snapshot.c_str(), data.cow_only) != 0) {
		ThrowHudiError(data.operation == HUDI_APPEND ? "failed to append to Hudi table"
		                                             : "failed to mutate Hudi table");
	}
}

class HudiReturningWrite : public PhysicalOperator {
	struct WriteState : GlobalSinkState {
		WriteState(ClientContext &context, const HudiReturningWrite &op)
		    : writer(InitializeCopy(context, *op.bind, op.path)), rows(context, op.GetTypes()) {
		}
		unique_ptr<GlobalFunctionData> writer;
		ColumnDataCollection rows;
	};

	struct ReadState : GlobalSourceState {
		ColumnDataScanState scan;
	};

public:
	HudiReturningWrite(PhysicalPlan &plan, vector<LogicalType> types, unique_ptr<HudiCopyBindData> bind_p,
	                   const string &path_p, vector<column_t> return_columns_p, idx_t cardinality)
	    : PhysicalOperator(plan, PhysicalOperatorType::EXTENSION, std::move(types), cardinality),
	      bind(std::move(bind_p)), path(path_p), return_columns(std::move(return_columns_p)) {
		for (idx_t i = 0; i < bind->types.size(); i++) {
			write_columns.push_back(i);
		}
	}

	bool IsSink() const override {
		return true;
	}
	bool IsSource() const override {
		return true;
	}
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<WriteState>(context, *this);
	}
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &state = input.global_state.Cast<WriteState>();
		DataChunk writes;
		writes.InitializeEmpty(bind->types);
		writes.ReferenceColumns(chunk, write_columns);
		LocalFunctionData local;
		CopySink(context, *bind, *state.writer, local, writes);

		DataChunk result;
		result.InitializeEmpty(GetTypes());
		result.ReferenceColumns(chunk, return_columns);
		state.rows.Append(result);
		return SinkResultType::NEED_MORE_INPUT;
	}
	SinkFinalizeType Finalize(Pipeline &, Event &, ClientContext &context, OperatorSinkFinalizeInput &input) const override {
		FinalizeCopy(context, *bind, *input.global_state.Cast<WriteState>().writer);
		return SinkFinalizeType::READY;
	}
	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &) const override {
		auto state = make_uniq<ReadState>();
		sink_state->Cast<WriteState>().rows.InitializeScan(state->scan);
		return std::move(state);
	}
	SourceResultType GetDataInternal(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &input) const override {
		sink_state->Cast<WriteState>().rows.Scan(input.global_state.Cast<ReadState>().scan, chunk);
		return chunk.size() ? SourceResultType::HAVE_MORE_OUTPUT : SourceResultType::FINISHED;
	}

private:
	unique_ptr<HudiCopyBindData> bind;
	string path;
	vector<column_t> write_columns;
	vector<column_t> return_columns;
};

unique_ptr<FunctionData> BindHudiCopy(ClientContext &context, CopyFunctionBindInput &input,
                                      const vector<Identifier> &names, const vector<LogicalType> &types) {
	CheckHudiWriteTarget(context, input.info.file_path);

	auto &options = input.info.options;
	auto hms_mode = options.find("hms_copy_on_write_only");
	const bool from_hms = hms_mode != options.end();
	auto operation = options.find("hms_operation");
	auto snapshot = options.find("hms_snapshot");
	auto data = make_uniq<HudiCopyBindData>(vector<LogicalType> {}, vector<string> {});
	if (!input.info.parsed_options.empty() || (!from_hms && !options.empty())) {
		throw BinderException("Invalid options for binding a Hudi catalog write");
	}
	if (from_hms) {
		if (hms_mode->second.size() != 1 || hms_mode->second[0].IsNull()) {
			throw BinderException("Expected one boolean for the HMS Hudi write mode");
		}
		data->cow_only = hms_mode->second[0].GetValue<bool>();
		if (options.size() != 1) {
			if (options.size() != 3 || operation == options.end() || snapshot == options.end() ||
			    operation->second.size() != 1 || operation->second[0].IsNull() ||
			    snapshot->second.size() != 1 || snapshot->second[0].IsNull()) {
				throw BinderException("HMS Hudi UPDATE and DELETE require an operation and source snapshot");
			}
			auto action = operation->second[0].GetValue<string>();
			if (action == "update") {
				data->operation = HUDI_UPDATE;
			} else if (action == "delete") {
				data->operation = HUDI_DELETE;
			} else {
				throw BinderException("Invalid Hudi catalog write operation");
			}
			data->snapshot = snapshot->second[0].GetValue<string>();
			// The kernel rejects an unknown snapshot if rows reach the commit path.
			if (data->snapshot.empty()) {
				throw TransactionException("Hudi UPDATE and DELETE require a known source snapshot");
			}
		}
	}
	for (idx_t i = 0; i < names.size(); i++) {
		const auto &name = names[i].GetIdentifierName();
		if (from_hms && StringUtil::StartsWith(StringUtil::Lower(name), "_hoodie_")) {
			data->metadata_columns.push_back(i);
			continue;
		}
		data->data_columns.push_back(i);
		data->names.push_back(name);
		data->types.push_back(types[i]);
	}
	return std::move(data);
}

BoundStatement PlanCopy(Binder &binder, CopyStatement &statement) {
	auto &info = *statement.info;
	if (!info.options.empty() || !info.parsed_options.empty()) {
		throw BinderException("Hudi COPY supports only FORMAT HUDI");
	}
	auto source = binder.Bind(*info.select_statement);
	QueryResult::DeduplicateColumns(source.names);
	CopyFunctionBindInput bind_input(info);
	auto data = BindHudiCopy(binder.context, bind_input, source.names, source.types);

	// Hudi owns the target directory and its files. Use COPY's sink without
	// directory setup, temp-file moves or output partitioning.
	auto path = info.file_path;
	auto copy = make_uniq<LogicalCopyToFile>(HudiCopyFunction(), std::move(data), std::move(statement.info),
	                                         binder.GenerateTableIndex());
	copy->file_path = std::move(path);
	copy->use_tmp_file = false;
	copy->overwrite_mode = CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
	copy->per_thread_output = false;
	copy->batch_size = STANDARD_VECTOR_SIZE;
	copy->rotate = false;
	copy->partition_output = false;
	copy->write_partition_columns = true;
	copy->return_type = CopyFunctionReturnType::CHANGED_ROWS;
	copy->names = std::move(source.names);
	copy->expected_types = std::move(source.types);
	copy->AddChild(std::move(source.plan));

	BoundStatement result;
	result.names = GetCopyFunctionReturnNames(copy->return_type);
	result.types = GetCopyFunctionReturnLogicalTypes(copy->return_type);
	result.plan = std::move(copy);
	return result;
}

struct HudiCompactBindData : public TableFunctionData {
	string path;
};

unique_ptr<FunctionData> CompactBind(ClientContext &context, TableFunctionBindInput &input, vector<LogicalType> &types,
                                     vector<Identifier> &names) {
	auto data = make_uniq<HudiCompactBindData>();
	data->path = input.inputs[0].GetValue<string>();
	CheckHudiWriteTarget(context, data->path);
	names.emplace_back("compacted_file_groups");
	types.push_back(LogicalType::UBIGINT);
	return std::move(data);
}

struct HudiCompactState : public GlobalTableFunctionState {
	bool finished = false;
};

unique_ptr<GlobalTableFunctionState> InitCompact(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<HudiCompactState>();
}

void RunCompact(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<HudiCompactState>();
	if (state.finished) {
		return;
	}
	auto &data = input.bind_data->Cast<HudiCompactBindData>();
	CheckHudiWriteTarget(context, data.path);
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	HudiWriteSecrets secret(context, data.path);
	uint64_t groups = 0;
	if (hudi_table_compact(data.path.c_str(), secret.keys.data(), secret.values.data(), secret.fields.size(),
	                       &groups)) {
		ThrowHudiError("failed to compact Hudi table");
	}
	state.finished = true;
	output.data[0].Append(Value::UBIGINT(groups));
	output.CheckCardinality(1);
}

} // namespace

CopyFunction HudiCopyFunction() {
	CopyFunction function("hudi");
	function.plan = PlanCopy;
	function.copy_to_bind = BindHudiCopy;
	function.copy_to_initialize_global = InitializeCopy;
	function.copy_to_initialize_local = [](ExecutionContext &, FunctionData &) -> unique_ptr<LocalFunctionData> {
		return make_uniq<LocalFunctionData>();
	};
	function.copy_to_sink = CopySink;
	function.copy_to_combine = [](ExecutionContext &, FunctionData &, GlobalFunctionData &, LocalFunctionData &) {
	};
	function.copy_to_finalize = FinalizeCopy;
	return function;
}

TableFunction HudiCompactFunction() {
	return TableFunction("hudi_compact", {LogicalType::VARCHAR}, RunCompact, CompactBind, InitCompact);
}

PhysicalOperator &PlanHudiWrite(PhysicalPlanGenerator &planner, PhysicalOperator &source, const string &path,
                                vector<string> names, HudiWriteOperation operation, string snapshot,
                                HudiCreateOptions create, vector<column_t> returning) {
	auto types = source.GetTypes();
	if (!returning.empty()) {
		vector<LogicalType> result_types;
		for (auto index : returning) {
			result_types.push_back(types.at(index));
		}
		types.resize(names.size());
		auto data = make_uniq<HudiCopyBindData>(std::move(types), std::move(names), operation, std::move(snapshot));
		auto &op = planner.Make<HudiReturningWrite>(std::move(result_types), std::move(data), path, std::move(returning),
		                                            source.estimated_cardinality);
		op.children.push_back(source);
		return op;
	}
	vector<Identifier> identifiers;
	for (const auto &name : names) {
		identifiers.emplace_back(name);
	}
	auto data = make_uniq<HudiCopyBindData>(types, std::move(names), operation, std::move(snapshot), std::move(create));
	auto &op = planner.Make<PhysicalCopyToFile>(vector<LogicalType> {LogicalType::BIGINT}, HudiCopyFunction(),
	                                            std::move(data), source.estimated_cardinality);
	auto &copy = op.Cast<PhysicalCopyToFile>();
	copy.file_path = path;
	copy.use_tmp_file = false;
	copy.overwrite_mode = CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
	copy.per_thread_output = false;
	copy.partition_output = false;
	copy.write_empty_file = true;
	copy.hive_file_pattern = true;
	copy.names = std::move(identifiers);
	copy.expected_types = std::move(types);
	copy.batch_size = STANDARD_VECTOR_SIZE;
	copy.write_partition_columns = true;
	copy.return_type = CopyFunctionReturnType::CHANGED_ROWS;
	copy.children.push_back(source);
	return copy;
}

void CreateHudiTable(ClientContext &context, const string &path, const HudiCreateOptions &create,
                     const vector<LogicalType> &types, const vector<string> &names) {
	CheckHudiWriteTarget(context, path);
	ArrowSchemaWrapper schema;
	auto properties = context.GetClientProperties();
	ArrowConverter::ToArrowSchema(&schema.arrow_schema, types, names, properties);
	HudiWriteSecrets secret(context, path);
	if (hudi_table_create(path.c_str(), secret.keys.data(), secret.values.data(), secret.fields.size(),
	                      create.key.c_str(), create.merge_on_read, &schema.arrow_schema, nullptr)) {
		ThrowHudiError("failed to create Hudi table");
	}
}

void AddHudiColumn(ClientContext &context, const string &path, const string &name,
                   const LogicalType &type, const string &snapshot) {
	ArrowSchemaWrapper schema;
	auto properties = context.GetClientProperties();
	ArrowConverter::ToArrowSchema(&schema.arrow_schema, {type}, {name}, properties);
	HudiWriteSecrets secret(context, path);
	if (hudi_add_column(path.c_str(), secret.keys.data(), secret.values.data(), secret.fields.size(), &schema.arrow_schema,
	                    snapshot.c_str())) {
		ThrowHudiError("Hudi ADD COLUMN");
	}
}

void DropHudiTable(ClientContext &context, const string &path) {
	CheckHudiWriteTarget(context, path);
	HudiWriteSecrets secret(context, path);
	if (hudi_table_drop(path.c_str(), secret.keys.data(), secret.values.data(), secret.fields.size()) != 0) {
		ThrowHudiError("failed to drop Hudi table");
	}
}

bool HudiTableExists(ClientContext &context, const string &path) {
	if (!IsS3Target(path)) {
		auto &fs = FileSystem::GetFileSystem(context);
		return fs.FileExists(fs.JoinPath(path, ".hoodie/hoodie.properties"));
	}
	auto denial = HudiNativeIoDenial(context, path);
	if (!denial.empty()) {
		throw PermissionException("Hudi table lookup: %s", denial);
	}
	HudiWriteSecrets secret(context, path);
	bool exists = false;
	if (hudi_s3_table_exists(path.c_str(), secret.keys.data(), secret.values.data(), secret.fields.size(), &exists)) {
		ThrowHudiError("failed to look up Hudi table");
	}
	return exists;
}

} // namespace duckdb
