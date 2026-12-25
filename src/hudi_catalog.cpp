#include "hudi_catalog.hpp"

#include "hudi_copy.hpp"
#include "hudi_scan.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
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
	                  vector<string> ordering_p, HudiBudget budget_p)
	    : TableCatalogEntry(catalog, schema, info), path(std::move(path_p)), key(std::move(key_p)),
	      ordering(std::move(ordering_p)), columns(std::move(info.columns)), budget(budget_p) {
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
		auto bind = BindHudiAttachedScan(context, path, budget);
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
				throw NotImplementedException("Hudi UPDATE cannot change record key, ordering or partition columns");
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
	const HudiBudget budget;
};

[[noreturn]] void RejectDDL() {
	throw NotImplementedException("DDL is not supported on Hudi attachments");
}

class HudiAttachedSchema : public SchemaCatalogEntry {
public:
	HudiAttachedSchema(Catalog &catalog, CreateSchemaInfo &info, string path_p, HudiCreateOptions create_p, HudiBudget budget_p)
	    : SchemaCatalogEntry(catalog, info), path(std::move(path_p)), create(std::move(create_p)), budget(budget_p) {
	}

	optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup) override {
		if (lookup.GetCatalogType() == CatalogType::TABLE_ENTRY && lookup.GetEntryName() == "records") {
			lock_guard<mutex> guard(table_lock);
			if (!table && transaction.HasContext() && !create.key.empty()) {
				auto &context = transaction.GetContext();
				if (HudiTableExists(context, path)) {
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
		auto &context = transaction.GetContext();
		if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT &&
		    (table || (!create.key.empty() && HudiTableExists(context, path)))) {
			return nullptr;
		}
		ValidateCreate(context, info);
		CreateHudiTable(context, path, create, info.columns.GetColumnTypes(), info.columns.GetColumnNames());
		LoadTable(context);
		return table.get();
	}

	void ValidateCreate(ClientContext &context, CreateTableInfo &info) {
		CheckHudiWriteTarget(context, path);
		if (create.key.empty() || info.GetTableName() != "records") {
			throw NotImplementedException("CREATE requires a new Hudi attachment with a RECORD_KEY option");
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
		if (info.type != CatalogType::TABLE_ENTRY) {
			throw NotImplementedException("DROP is supported only for tables created by DuckDB");
		}
		CheckHudiWriteTarget(context, path);
		lock_guard<mutex> guard(table_lock);
		if (!table) {
			throw CatalogException("Hudi table does not exist");
		}
		// Reserve before committing the drop so moving the entry cannot fail
		// allocating memory afterward. Already bound plans retain a valid entry.
		retired.reserve(retired.size() + 1);
		DropHudiTable(context, path);
		retired.push_back(std::move(table));
		version++;
	}
	void Alter(CatalogTransaction transaction, AlterInfo &info) override {
		if (info.type != AlterType::ALTER_TABLE || info.GetQualifiedName().Name() != "records" ||
		    info.Cast<AlterTableInfo>().alter_table_type != AlterTableType::ADD_COLUMN) {
			RejectDDL();
		}
		auto &context = transaction.GetContext();
		CheckHudiWriteTarget(context, path);
		lock_guard<mutex> guard(table_lock);
		if (!table) {
			throw CatalogException("Hudi table does not exist");
		}
		auto &add = info.Cast<AlterTableInfo>().Cast<AddColumnInfo>();
		auto &col = add.new_column;
		auto &columns = table->GetColumns();
		auto scan = BindHudiAttachedScan(context, path, budget);
		if (scan->raw_names != columns.GetColumnNames() || scan->types != columns.GetColumnTypes()) {
			throw BinderException("Hudi table schema changed; detach and reattach the table");
		}
		if (columns.ColumnExists(col.Name())) {
			if (add.if_column_not_exists) {
				return;
			}
			throw CatalogException("Hudi column already exists");
		}
		// DuckDB expands NOT NULL / UNIQUE into a plain ADD followed by a constraint.
		// Reject before the first step can publish an irreversible schema change.
		if (!context.ActiveQueryIsLastStatement() || col.CompressionType() != CompressionType::COMPRESSION_AUTO ||
		    col.HasDefaultValue() || col.Generated() || add.add_column_constraints.add_not_null ||
		    add.add_column_constraints.add_unique || col.Type().HasAlias() ||
		    (col.Type().id() == LogicalTypeId::VARCHAR && !StringType::GetCollation(col.Type()).empty())) {
			throw NotImplementedException("Hudi ADD COLUMN requires a nullable column without constraints or default");
		}
		switch (col.Type().id()) {
		case LogicalTypeId::BOOLEAN:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
		case LogicalTypeId::VARCHAR:
		case LogicalTypeId::BLOB:
			break;
		default:
			throw NotImplementedException("Unsupported Hudi ADD COLUMN type");
		}
		// Allocate the replacement before publishing. Bound plans still reference the old entry.
		CreateTableInfo next(*this, Identifier("records"));
		for (auto &old : columns.Logical()) {
			next.columns.AddColumn(old.Copy());
		}
		next.columns.AddColumn(col.Copy());
		next.columns.Finalize();
		auto replacement = make_uniq<HudiAttachedTable>(catalog, *this, next, path, table->key, table->ordering, budget);
		retired.reserve(retired.size() + 1);
		AddHudiColumn(context, path, col.Name().GetIdentifierName(), col.Type(), scan->snapshot_id);
		retired.push_back(std::move(table));
		table = std::move(replacement);
		version++;
	}

	void LoadTable(ClientContext &context) {
		auto scan = BindHudiAttachedScan(context, path, budget);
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
		    make_uniq<HudiAttachedTable>(catalog, *this, info, path, key.get(), StringUtil::Split(ordering.get(), ','), budget);
		version++;
	}

	const string path;
	const HudiCreateOptions create;
	const HudiBudget budget;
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
	HudiCatalog(AttachedDatabase &db, ClientContext &context, string path_p, HudiCreateOptions create, HudiBudget budget)
	    : Catalog(db), path(std::move(path_p)) {
		CreateSchemaInfo schema_info;
		schema_info.GetQualifiedNameMutable() = QualifiedName(GetName(), Identifier(DEFAULT_SCHEMA), Identifier());
		schema = make_uniq<HudiAttachedSchema>(*this, schema_info, path, create, budget);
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
		// DuckDB binds the virtual rowid to the stored _hoodie_record_key.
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
		using Action = MergeActionType;
		using Match = MergeActionCondition;
		vector<const BoundMergeIntoAction *> actions;
		bool deletes = false, writes = false;
		auto number = [](int32_t value) { return make_uniq<BoundConstantExpression>(Value::INTEGER(value)); };
		auto route = [&](Match match) -> unique_ptr<Expression> {
			auto entry = op.actions.find(match);
			unique_ptr<Expression> skip = make_uniq<BoundConstantExpression>(Value(LogicalType::INTEGER));
			if (entry == op.actions.end()) {
				return skip;
			}
			auto choice = make_uniq<BoundCaseExpression>(LogicalType::INTEGER);
			for (auto &item : entry->second) {
				auto type = item->action_type;
				if (type == Action::MERGE_ERROR) {
					throw NotImplementedException("Hudi MERGE does not support ERROR");
				}
				auto result = skip->Copy();
				if (type != Action::MERGE_DO_NOTHING) {
					deletes |= type == Action::MERGE_DELETE;
					writes |= type != Action::MERGE_DELETE;
					result = number(NumericCast<int32_t>(actions.size()));
					actions.push_back(item.get());
				}
				if (!item->condition) {
					skip = std::move(result);
					break;
				}
				choice->CaseChecksMutable().push_back({item->condition->Copy(), std::move(result)});
			}
			if (choice->CaseChecks().empty()) {
				return skip;
			}
			choice->ElseMutable() = std::move(skip);
			return std::move(choice);
		};
		auto null_test = [&](idx_t index, ExpressionType test) {
			auto expr = make_uniq<BoundOperatorExpression>(test, LogicalType::BOOLEAN);
			expr->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(source.GetTypes().at(index), index));
			return expr;
		};
		// Materialize one action number per joined row so volatile predicates run once.
		// The source marker is independent of nullable columns in the source itself.
		auto matched = route(Match::WHEN_MATCHED);
		if (op.source_marker.IsValid()) {
			matched = make_uniq<BoundCaseExpression>(null_test(op.source_marker.GetIndex(), ExpressionType::OPERATOR_IS_NULL),
			                                         route(Match::WHEN_NOT_MATCHED_BY_SOURCE), std::move(matched));
		}
		auto input_types = source.GetTypes();
		idx_t tag = input_types.size();
		vector<unique_ptr<Expression>> inputs;
		for (idx_t i = 0; i < tag; i++) {
			inputs.push_back(make_uniq<BoundReferenceExpression>(input_types[i], i));
		}
		inputs.push_back(make_uniq<BoundCaseExpression>(null_test(op.row_id_start, ExpressionType::OPERATOR_IS_NULL),
		                                              route(Match::WHEN_NOT_MATCHED_BY_TARGET), std::move(matched)));
		input_types.push_back(LogicalType::INTEGER);
		auto &routed = planner.Make<PhysicalProjection>(input_types, std::move(inputs), source.estimated_cardinality);
		routed.children.push_back(source);
		auto selected = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
		selected->GetChildrenMutable().push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, tag));
		vector<unique_ptr<Expression>> filters;
		filters.push_back(std::move(selected));
		auto &filter = planner.Make<PhysicalFilter>(input_types, std::move(filters), source.estimated_cardinality);
		filter.children.push_back(routed);

		auto &columns = op.table.GetColumns();
		auto row_types = columns.GetColumnTypes();
		auto types = writes ? row_types : vector<LogicalType> {};
		auto names = writes ? columns.GetColumnNames() : vector<string> {};
		vector<unique_ptr<Expression>> projection;
		for (auto &type : types) {
			auto value = make_uniq<BoundCaseExpression>(type);
			value->ElseMutable() = make_uniq<BoundConstantExpression>(Value(type));
			projection.push_back(std::move(value));
		}
		auto deleting = make_uniq<BoundCaseExpression>(LogicalType::BOOLEAN);
		deleting->ElseMutable() = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
		auto old_value = [&](idx_t index) {
			return make_uniq<BoundReferenceExpression>(row_types[index], op.delete_return_columns.at(index));
		};
		for (idx_t i = 0; writes && i < actions.size(); i++) {
			auto &action = *actions[i];
			auto chosen = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, tag), number(NumericCast<int32_t>(i)));
			if (action.action_type == Action::MERGE_DELETE) {
				if (op.return_chunk) {
					for (idx_t j = 0; j < row_types.size(); j++) {
						projection[j]->Cast<BoundCaseExpression>().CaseChecksMutable().push_back(
						    {chosen->Copy(), old_value(j)});
					}
				}
				deleting->CaseChecksMutable().push_back(
				    {std::move(chosen), make_uniq<BoundConstantExpression>(Value::BOOLEAN(true))});
				continue;
			}
			vector<unique_ptr<Expression>> values;
			if (action.action_type == Action::MERGE_UPDATE) {
				values = MakeUpdateProjection(columns, action.columns, action.expressions, op.bound_defaults);
			} else {
				for (auto &column : columns.Physical()) {
					auto index = column.Physical().index;
					auto pos = action.column_index_map.empty() ? index : action.column_index_map[column.Physical()];
					values.push_back(pos == DConstants::INVALID_INDEX ? op.bound_defaults[index]->Copy()
					                                                 : action.expressions.at(pos)->Copy());
				}
			}
			for (idx_t j = 0; j < projection.size(); j++) {
				projection[j]->Cast<BoundCaseExpression>().CaseChecksMutable().push_back(
				    {chosen->Copy(), std::move(values[j])});
			}
		}
		projection.push_back(make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, op.row_id_start));
		types.push_back(LogicalType::VARCHAR);
		names.emplace_back("_duckdb_hudi_matched_key");
		auto operation = writes ? HUDI_MERGE : HUDI_DELETE;
		if (writes && deletes) {
			projection.push_back(std::move(deleting));
			types.push_back(LogicalType::BOOLEAN);
			names.emplace_back("_duckdb_hudi_deleting");
			operation = HUDI_MERGE_MIXED;
		}
		vector<column_t> returning;
		if (op.return_chunk) {
			if (!writes) {
				for (idx_t i = 0; i < row_types.size(); i++) {
					types.push_back(row_types[i]);
					if (deletes) {
						projection.push_back(old_value(i));
					} else {
						projection.push_back(make_uniq<BoundConstantExpression>(Value(row_types[i])));
					}
				}
			}
			for (idx_t i = 0; i < row_types.size(); i++) {
				returning.push_back(writes ? i : names.size() + i);
			}
			returning.push_back(types.size());
			auto action_name = make_uniq<BoundCaseExpression>(LogicalType::VARCHAR);
			action_name->ElseMutable() = make_uniq<BoundConstantExpression>(Value(LogicalType::VARCHAR));
			for (idx_t i = 0; i < actions.size(); i++) {
				auto chosen = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
				    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, tag), number(NumericCast<int32_t>(i)));
				auto kind = actions[i]->action_type;
				auto label = kind == Action::MERGE_DELETE ? "DELETE" : kind == Action::MERGE_UPDATE ? "UPDATE" : "INSERT";
				action_name->CaseChecksMutable().push_back({std::move(chosen), make_uniq<BoundConstantExpression>(Value(label))});
			}
			projection.push_back(std::move(action_name));
			types.push_back(LogicalType::VARCHAR);
		}
		auto &input = planner.Make<PhysicalProjection>(std::move(types), std::move(projection), source.estimated_cardinality);
		input.children.push_back(filter);
		return PlanHudiWrite(planner, input, path, std::move(names), operation, Snapshot(context), {}, std::move(returning));
	}

private:
	string Snapshot(ClientContext &context) {
		auto &snapshot = Transaction::Get(context, *this).Cast<HudiAttachedTransaction>().snapshot;
		if (snapshot.empty()) {
			throw TransactionException("Hudi UPDATE, DELETE or MERGE requires a known table snapshot");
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
			HudiBudget budget;
			bool creation_option = false;
			for (const auto &option : options.options) {
				if (budget.Set(option.first, option.second)) {
					continue;
				}
				creation_option = true;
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
			} else if (creation_option) {
				throw InvalidInputException("Hudi creation requires a nonempty RECORD_KEY");
			}
			return make_uniq<HudiCatalog>(db, context, info.path, create, budget);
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
