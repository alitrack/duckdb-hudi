#include "hudi_catalog.hpp"

#include "hudi_copy.hpp"
#include "hudi_scan.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/storage/table_storage_info.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "duckdb/transaction/transaction_manager.hpp"

namespace duckdb {
namespace {

class HudiAttachedTransaction : public Transaction {
public:
	using Transaction::Transaction;
	string snapshot;
};

class HudiTransactionManager : public TransactionManager {
public:
	using TransactionManager::TransactionManager;

	Transaction &StartTransaction(ClientContext &context) override {
		auto transaction = make_uniq<HudiAttachedTransaction>(*this, context);
		auto &result = *transaction;
		lock_guard<mutex> lock(transactions_lock);
		transactions.emplace(&result, std::move(transaction));
		return result;
	}

	ErrorData CommitTransaction(ClientContext &, Transaction &transaction) override {
		RollbackTransaction(transaction);
		return ErrorData();
	}

	void RollbackTransaction(Transaction &transaction) override {
		lock_guard<mutex> lock(transactions_lock);
		transactions.erase(&transaction);
	}

	void Checkpoint(ClientContext &, bool) override {
		throw NotImplementedException("CHECKPOINT is not supported on Hudi attachments");
	}

private:
	mutex transactions_lock;
	unordered_map<Transaction *, unique_ptr<HudiAttachedTransaction>> transactions;
};

class HudiAttachedTable : public TableCatalogEntry {
public:
	HudiAttachedTable(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info, string path_p, string key_p,
	                  vector<string> ordering_p)
	    : TableCatalogEntry(catalog, schema, info), path(std::move(path_p)), key(std::move(key_p)),
	      ordering(std::move(ordering_p)), columns(std::move(info.columns)) {
	}

	const ColumnList &GetColumns() const override {
		return columns;
	}

	unique_ptr<BaseStatistics> GetStatistics(ClientContext &, column_t) override {
		return nullptr;
	}

	TableStorageInfo GetStorageInfo(ClientContext &) override {
		return {};
	}

	virtual_column_map_t GetVirtualColumns() const override {
		return {{COLUMN_IDENTIFIER_ROW_ID, TableColumn("rowid", LogicalType::VARCHAR)}};
	}

	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) override {
		auto bind = BindHudiAttachedScan(context, path);
		if (bind->raw_names != columns.GetColumnNames() || bind->types != columns.GetColumnTypes()) {
			throw BinderException("Hudi table schema changed; detach and reattach the table");
		}
		auto &transaction = Transaction::Get(context, catalog).Cast<HudiAttachedTransaction>();
		if (!transaction.snapshot.empty() && transaction.snapshot != bind->snapshot_id) {
			throw TransactionException("Hudi snapshot changed since it was first read; retry the transaction");
		}
		transaction.snapshot = bind->snapshot_id;
		bind->catalog_entry = this;
		bind_data = std::move(bind);
		auto scan = HudiReadFunction();
		// The attached rowid projects the stored Hudi record key.
		// Keep predicates on virtual columns out of the scan's filter pushdown.
		scan.filter_pushdown = false;
		scan.filter_prune = false;
		return scan;
	}

	void BindUpdateConstraints(Binder &, LogicalGet &get, LogicalProjection &projection, LogicalUpdate &update,
	                           ClientContext &) override {
		for (auto column : update.columns) {
			auto name = columns.GetColumn(column).Name().GetIdentifierName();
			if (name == key || std::find(ordering.begin(), ordering.end(), name) != ordering.end()) {
				throw NotImplementedException("Hudi UPDATE cannot change record key or ordering columns");
			}
		}
		// The kernel needs the complete row for matching and schema validation.
		LogicalUpdate::BindAllColumns(*this, get, projection, update);
	}

	const string path;
	const string key;
	const vector<string> ordering;

private:
	ColumnList columns;
};

[[noreturn]] void RejectDDL() {
	throw NotImplementedException("DDL is not supported on Hudi attachments");
}

class HudiAttachedSchema : public SchemaCatalogEntry {
public:
	HudiAttachedSchema(Catalog &catalog, CreateSchemaInfo &info, string path_p, HudiCreateOptions create_p)
	    : SchemaCatalogEntry(catalog, info), path(std::move(path_p)), create(std::move(create_p)) {
	}

	optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup) override {
		if (lookup.GetCatalogType() == CatalogType::TABLE_ENTRY && lookup.GetEntryName() == "records") {
			lock_guard<mutex> guard(table_lock);
			if (!table && transaction.HasContext() && !create.key.empty()) {
				auto &context = transaction.GetContext();
				auto &fs = FileSystem::GetFileSystem(context);
				if (fs.FileExists(fs.JoinPath(path, ".hoodie/hoodie.properties"))) {
					LoadTable(context);
				}
			}
			return table.get();
		}
		return nullptr;
	}

	void Scan(ClientContext &, CatalogType type, const std::function<void(CatalogEntry &)> &callback) override {
		Scan(type, callback);
	}

	void Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) override {
		lock_guard<mutex> guard(table_lock);
		if (type == CatalogType::TABLE_ENTRY && table) {
			callback(*table);
		}
	}

	optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction, CreateIndexInfo &, TableCatalogEntry &) override {
		RejectDDL();
	}
	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &bound) override {
		lock_guard<mutex> guard(table_lock);
		auto &info = bound.Base();
		if (table && info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			return nullptr;
		}
		auto &context = transaction.GetContext();
		ValidateCreate(context, info);
		CreateHudiLocalTable(context, path, create, info.columns.GetColumnTypes(), info.columns.GetColumnNames());
		LoadTable(context);
		return table.get();
	}

	void ValidateCreate(ClientContext &context, CreateTableInfo &info) {
		CheckHudiWriteTarget(context, path);
		if (create.key.empty() || info.GetTableName() != "records" || path.rfind("s3://", 0) == 0) {
			throw NotImplementedException("CREATE requires a new local Hudi attachment with a RECORD_KEY option");
		}
		if (!info.constraints.empty() || !info.partition_keys.empty() || !info.sort_keys.empty() ||
		    !info.options.empty() || info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
			throw NotImplementedException("Hudi CREATE does not support constraints, table options or OR REPLACE");
		}
		for (auto &column : info.columns.Logical()) {
			if (column.HasDefaultValue() || column.Generated()) {
				throw NotImplementedException("Hudi CREATE does not support default or generated columns");
			}
		}
	}
	optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction, CreateFunctionInfo &) override {
		RejectDDL();
	}
	optional_ptr<CatalogEntry> CreateView(CatalogTransaction, CreateViewInfo &) override {
		RejectDDL();
	}
	optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction, CreateSequenceInfo &) override {
		RejectDDL();
	}
	optional_ptr<CatalogEntry> CreateType(CatalogTransaction, CreateTypeInfo &) override {
		RejectDDL();
	}
	void DropEntry(ClientContext &context, DropInfo &info) override {
		if (info.type != CatalogType::TABLE_ENTRY || path.rfind("s3://", 0) == 0) {
			throw NotImplementedException("DROP is supported only for local tables created by DuckDB");
		}
		CheckHudiWriteTarget(context, path);
		lock_guard<mutex> guard(table_lock);
		if (!table) {
			throw CatalogException("Hudi table does not exist");
		}
		// Reserve before committing the drop so moving the entry cannot fail
		// allocating memory afterward. Already bound plans retain a valid entry.
		retired.reserve(retired.size() + 1);
		if (hudi_table_drop(path.c_str()) != 0) {
			ThrowHudiError("failed to drop Hudi table");
		}
		retired.push_back(std::move(table));
		version++;
	}
	void Alter(CatalogTransaction, AlterInfo &) override {
		RejectDDL();
	}

	void LoadTable(ClientContext &context) {
		auto scan = BindHudiAttachedScan(context, path);
		char *raw_key = nullptr;
		char *raw_ordering = nullptr;
		if (hudi_table_write_layout(scan->table->handle->ptr, &raw_key, &raw_ordering) != 0) {
			ThrowHudiError("Hudi ATTACH");
		}
		unique_ptr<char, decltype(&hudi_string_free)> key(raw_key, hudi_string_free);
		unique_ptr<char, decltype(&hudi_string_free)> ordering(raw_ordering, hudi_string_free);
		CreateTableInfo info(*this, Identifier("records"));
		for (idx_t i = 0; i < scan->raw_names.size(); i++) {
			info.columns.AddColumn(ColumnDefinition(Identifier(scan->raw_names[i]), scan->types[i]));
		}
		info.columns.Finalize();
		table =
		    make_uniq<HudiAttachedTable>(catalog, *this, info, path, key.get(), StringUtil::Split(ordering.get(), ','));
		version++;
	}

	const string path;
	const HudiCreateOptions create;
	atomic<idx_t> version {0};

private:
	mutex table_lock;
	unique_ptr<HudiAttachedTable> table;
	vector<unique_ptr<HudiAttachedTable>> retired;
};

vector<unique_ptr<Expression>> MakeUpdateProjection(const ColumnList &columns, const vector<PhysicalIndex> &targets,
                                                    const vector<unique_ptr<Expression>> &expressions,
                                                    const vector<unique_ptr<Expression>> &defaults) {
	vector<unique_ptr<Expression>> projection(columns.PhysicalColumnCount());
	for (idx_t i = 0; i < targets.size(); i++) {
		auto index = targets[i].index;
		auto &expr = expressions[i];
		projection[index] =
		    expr->GetExpressionType() == ExpressionType::VALUE_DEFAULT ? defaults[index]->Copy() : expr->Copy();
	}
	for (const auto &expr : projection) {
		if (!expr) {
			throw InternalException("Hudi UPDATE did not bind a complete row");
		}
	}
	return projection;
}

class HudiCatalog : public Catalog {
public:
	HudiCatalog(AttachedDatabase &db, ClientContext &context, string path_p, HudiCreateOptions create)
	    : Catalog(db), path(std::move(path_p)) {
		CreateSchemaInfo schema_info;
		schema_info.GetQualifiedNameMutable() = QualifiedName(GetName(), Identifier(DEFAULT_SCHEMA), Identifier());
		schema = make_uniq<HudiAttachedSchema>(*this, schema_info, path, create);
		if (create.key.empty()) {
			schema->LoadTable(context);
		}
	}

	void Initialize(bool) override {
	}
	string GetCatalogType() override {
		return "hudi";
	}
	optional_idx GetCatalogVersion(ClientContext &) override {
		return schema->version.load();
	}
	string GetDBPath() override {
		return path;
	}
	bool InMemory() override {
		return false;
	}
	DatabaseSize GetDatabaseSize(ClientContext &) override {
		return {};
	}
	void ScanSchemas(ClientContext &, std::function<void(SchemaCatalogEntry &)> callback) override {
		callback(*schema);
	}
	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction, const EntryLookupInfo &lookup,
	                                              OnEntryNotFound behavior) override {
		const auto &name = lookup.GetEntryName();
		if (name == DEFAULT_SCHEMA || name == INVALID_SCHEMA) {
			return schema.get();
		}
		if (behavior == OnEntryNotFound::THROW_EXCEPTION) {
			throw CatalogException("Hudi schema %s does not exist", name);
		}
		return nullptr;
	}
	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction, CreateSchemaInfo &) override {
		RejectDDL();
	}
	void DropSchema(ClientContext &, DropInfo &) override {
		RejectDDL();
	}

	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &source) override {
		auto &info = op.info->Base();
		schema->ValidateCreate(context, info);
		return PlanHudiWrite(planner, source, path, info.columns.GetColumnNames(), HUDI_CREATE, "", schema->create);
	}
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> source) override {
		CheckHudiWriteTarget(context, path);
		if (!source || op.return_chunk || op.on_conflict_info.action_type != OnConflictAction::THROW) {
			throw NotImplementedException(
			    "Hudi INSERT requires a source and does not support RETURNING or ON CONFLICT");
		}
		auto &input = op.column_index_map.empty() ? *source : planner.ResolveDefaultsProjection(op, *source);
		return PlanHudiWrite(planner, input, path, op.table.GetColumns().GetColumnNames(), HUDI_APPEND);
	}

	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &source) override {
		CheckHudiWriteTarget(context, path);
		if (op.return_chunk) {
			throw NotImplementedException("Hudi UPDATE does not support RETURNING");
		}
		auto &columns = op.table.GetColumns();
		auto projection = MakeUpdateProjection(columns, op.columns, op.expressions, op.bound_defaults);
		auto &input = planner.Make<PhysicalProjection>(columns.GetColumnTypes(), std::move(projection),
		                                               source.estimated_cardinality);
		input.children.push_back(source);
		return PlanHudiWrite(planner, input, path, columns.GetColumnNames(), HUDI_UPDATE, Snapshot(context));
	}

	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &source) override {
		CheckHudiWriteTarget(context, path);
		if (op.return_chunk) {
			throw NotImplementedException("Hudi DELETE does not support RETURNING");
		}
		vector<unique_ptr<Expression>> projection;
		projection.push_back(op.expressions[0]->Copy());
		auto &input = planner.Make<PhysicalProjection>(vector<LogicalType> {LogicalType::VARCHAR},
		                                               std::move(projection), source.estimated_cardinality);
		input.children.push_back(source);
		return PlanHudiWrite(planner, input, path, {"record_key"}, HUDI_DELETE, Snapshot(context));
	}

	PhysicalOperator &PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner, LogicalMergeInto &op,
	                                PhysicalOperator &source) override {
		CheckHudiWriteTarget(context, path);
		auto matched = op.actions.find(MergeActionCondition::WHEN_MATCHED);
		auto unmatched = op.actions.find(MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET);
		if (op.return_chunk || op.actions.size() != 2 || matched == op.actions.end() || unmatched == op.actions.end() ||
		    matched->second.size() != 1 || unmatched->second.size() != 1) {
			throw NotImplementedException("Hudi MERGE requires one unconditional matched UPDATE and unmatched INSERT");
		}
		auto &update = *matched->second[0];
		auto &insert = *unmatched->second[0];
		if (update.condition || insert.condition || update.action_type != MergeActionType::MERGE_UPDATE ||
		    insert.action_type != MergeActionType::MERGE_INSERT) {
			throw NotImplementedException("Hudi MERGE requires one unconditional matched UPDATE and unmatched INSERT");
		}
		auto &columns = op.table.GetColumns();
		auto updates = MakeUpdateProjection(columns, update.columns, update.expressions, op.bound_defaults);
		vector<unique_ptr<Expression>> projection;
		for (const auto &column : columns.Physical()) {
			auto index = column.Physical().index;
			auto source_index = insert.column_index_map.empty() ? index : insert.column_index_map[column.Physical()];
			auto insert_value = source_index == DConstants::INVALID_INDEX ? op.bound_defaults[index]->Copy()
			                                                              : insert.expressions.at(source_index)->Copy();
			auto is_unmatched =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
			is_unmatched->GetChildrenMutable().push_back(
			    make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, op.row_id_start));
			projection.push_back(make_uniq<BoundCaseExpression>(std::move(is_unmatched), std::move(insert_value),
			                                                    std::move(updates[index])));
		}
		projection.push_back(make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, op.row_id_start));
		auto types = columns.GetColumnTypes();
		types.push_back(LogicalType::VARCHAR);
		auto names = columns.GetColumnNames();
		names.emplace_back("_duckdb_hudi_matched_key");
		auto &input =
		    planner.Make<PhysicalProjection>(std::move(types), std::move(projection), source.estimated_cardinality);
		input.children.push_back(source);
		return PlanHudiWrite(planner, input, path, std::move(names), HUDI_MERGE, Snapshot(context));
	}

private:
	string Snapshot(ClientContext &context) {
		auto &snapshot = Transaction::Get(context, *this).Cast<HudiAttachedTransaction>().snapshot;
		if (snapshot.empty()) {
			throw TransactionException("Hudi UPDATE or DELETE requires a known table snapshot");
		}
		return snapshot;
	}

	string path;
	unique_ptr<HudiAttachedSchema> schema;
};

class HudiStorageExtension : public StorageExtension {
public:
	HudiStorageExtension() {
		attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &context, AttachedDatabase &db, const string &,
		            AttachInfo &info, AttachOptions &options) -> unique_ptr<Catalog> {
			HudiCreateOptions create;
			for (const auto &option : options.options) {
				if (option.first == "record_key") {
					create.key = option.second.GetValue<string>();
				} else if (option.first == "merge_on_read") {
					create.merge_on_read = option.second.GetValue<bool>();
				} else {
					throw InvalidInputException("Unsupported Hudi attach option %s", option.first);
				}
			}
			if (create.key.find('\0') != string::npos) {
				throw InvalidInputException("Hudi RECORD_KEY must not contain a NUL character");
			}
			if (!create.key.empty()) {
				CheckHudiWriteTarget(context, info.path);
				if (info.path.rfind("s3://", 0) == 0) {
					throw NotImplementedException("Creating a Hudi table is supported only on local storage");
				}
			} else if (!options.options.empty()) {
				throw InvalidInputException("Hudi creation requires a nonempty RECORD_KEY");
			}
			return make_uniq<HudiCatalog>(db, context, info.path, create);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<HudiTransactionManager>(db);
		};
	}
};

} // namespace

void RegisterHudiCatalog(DBConfig &config) {
	StorageExtension::Register(config, "hudi", make_shared_ptr<HudiStorageExtension>());
}

} // namespace duckdb
