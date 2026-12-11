#include "hudi_copy.hpp"

#include "hudi_ffi.hpp"
#include "hudi_file_io.hpp"

#include "duckdb/common/arrow/arrow_appender.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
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
	HudiCopyBindData(vector<LogicalType> types_p, vector<string> names_p)
	    : types(std::move(types_p)), names(std::move(names_p)) {
	}

	vector<LogicalType> types;
	vector<string> names;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<HudiCopyBindData>(types, names);
	}

	bool Equals(const FunctionData &other) const override {
		auto &data = other.Cast<HudiCopyBindData>();
		return types == data.types && names == data.names;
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

void CheckTarget(ClientContext &context, const string &path) {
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

unique_ptr<GlobalFunctionData> InitializeCopy(ClientContext &context, FunctionData &bind_data, const string &path) {
	CheckTarget(context, path);
	if (!IsS3Target(path)) {
		auto &fs = FileSystem::GetFileSystem(context);
		if (!fs.DirectoryExists(path) || !fs.FileExists(fs.JoinPath(path, ".hoodie/hoodie.properties"))) {
			throw IOException("Hudi COPY requires an existing Hudi table directory: %s", path);
		}
	}
	return make_uniq<HudiCopyState>(bind_data.Cast<HudiCopyBindData>(), context.GetClientProperties(), path);
}

void CopySink(ExecutionContext &, FunctionData &, GlobalFunctionData &global, LocalFunctionData &, DataChunk &chunk) {
	auto &appender = global.Cast<HudiCopyState>().appender;
	if (chunk.size() > MAX_APPEND_ROWS - appender.RowCount()) {
		throw InvalidInputException("Hudi COPY is limited to %llu rows per commit", MAX_APPEND_ROWS);
	}
	appender.Append(chunk, 0, chunk.size(), chunk.size());
	if (appender.ByteSize() > MAX_APPEND_BYTES) {
		throw InvalidInputException("Hudi COPY is limited to 64 MiB of Arrow data per commit");
	}
}

void FinalizeCopy(ClientContext &context, FunctionData &bind_data, GlobalFunctionData &global) {
	auto &state = global.Cast<HudiCopyState>();
	if (!state.appender.RowCount()) {
		return;
	}
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	CheckTarget(context, state.path);
	auto &data = bind_data.Cast<HudiCopyBindData>();
	ArrowSchemaWrapper schema;
	ArrowConverter::ToArrowSchema(&schema.arrow_schema, data.types, data.names, state.properties);
	ArrowArrayWrapper array;
	array.arrow_array = state.appender.Finalize();
	auto secret = HudiS3WriteSecretFields(context, state.path);
	vector<const char *> secret_keys;
	vector<const char *> secret_values;
	for (const auto &field : secret) {
		secret_keys.push_back(field.first.c_str());
		secret_values.push_back(field.second.c_str());
	}
	if (hudi_table_append(state.path.c_str(), secret_keys.data(), secret_values.data(), secret.size(),
	                      &schema.arrow_schema, &array.arrow_array) != 0) {
		ThrowHudiError("failed to append to Hudi table");
	}
}

BoundStatement PlanCopy(Binder &binder, CopyStatement &statement) {
	auto &info = *statement.info;
	if (!info.options.empty() || !info.parsed_options.empty()) {
		throw BinderException("Hudi COPY supports only FORMAT HUDI");
	}
	CheckTarget(binder.context, info.file_path);

	auto source = binder.Bind(*info.select_statement);
	QueryResult::DeduplicateColumns(source.names);
	vector<string> names;
	for (const auto &name : source.names) {
		names.push_back(name.GetIdentifierName());
	}
	auto data = make_uniq<HudiCopyBindData>(source.types, std::move(names));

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

} // namespace

CopyFunction HudiCopyFunction() {
	CopyFunction function("hudi");
	function.plan = PlanCopy;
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

} // namespace duckdb
