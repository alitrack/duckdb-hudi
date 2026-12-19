#pragma once

#include "duckdb.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "hudi_ffi.hpp"
#include "hudi_table_cache.hpp"

namespace duckdb {

// One predicate pushed to the kernel, see HudiFilter in hudi_ffi.h.
struct HudiFilterSpec {
	string column;
	string op;
	vector<string> values;

	string ToString() const;
	bool operator==(const HudiFilterSpec &other) const {
		return column == other.column && op == other.op && values == other.values;
	}
};

struct HudiBudget {
	int64_t files = -1;
	int64_t records = -1;
	int64_t bytes = -1;

	bool Set(const string &name, const Value &value);
	bool Active() const {
		return files >= 0 || records >= 0 || bytes >= 0;
	}
};

struct HudiScanBindData : public TableFunctionData {
	HudiBudget budget;
	string uri;
	// The raw `hudi_option` string, empty when absent.
	string hudi_options;
	// The `as_of` / `start` / `end` parameters and whether each was given.
	bool attached = false;
	optional_ptr<TableCatalogEntry> catalog_entry;
	bool has_as_of = false;
	bool has_start = false;
	bool has_end = false;
	string as_of;
	string start;
	string end;

	shared_ptr<HudiTableEntry> table;
	// The snapshot id and schema fingerprint of the handle this bind data was
	// planned against (C1-10). Serialize carries both: a deserialize into a
	// fresh instance can then tell an evolved table apart — a schema
	// mismatch cannot be planned at all and fails loudly, while a newer
	// snapshot only means the scan replans fresh with valid predicates.
	string snapshot_id;
	string schema_fingerprint;
	ArrowTableSchema arrow_table;
	// The column names as DuckDB deduplicated them: what the query and
// the result schema see. A pair differing only in case is renamed to
// `x_1`, which is not the name the table's schema carries.
	vector<string> names;
	// The original Arrow field names, one per column: what the kernel
// looks a column up by, so a case duplicate still resolves.
	vector<string> raw_names;
	vector<LogicalType> types;

	// The predicates pushdown_complex_filter translated. The plan prunes with
	// them and masks its rows with them; DuckDB also evaluates each one, unless
	// the scan's column bounds show it always holds.
	vector<HudiFilterSpec> filters;
	// The query whose filter pushdown last ran on this scan.
	idx_t plan_query = MAXIMUM_QUERY_ID;

	// Starts planning the current filters in the background, for EnsurePlan to
	// take up later in the same statement (see HudiTableCache::StartPlan).
	void StartPlan(ClientContext &context);
	// Returns the plan for the current filters, planning on first use and
	// again when the filters changed since the last plan.
	shared_ptr<HudiPlanHandle> EnsurePlan();
	// EnsurePlan for a plan whose column bounds DuckDB is given. Every later
	// plan must keep its filters, or its rows could fall outside the bounds.
	shared_ptr<HudiPlanHandle> EnsureBoundedPlan();
	// The slice and partition counts of the unfiltered read, for EXPLAIN.
	HudiPlanInfo Totals();

	// A copy the optimizer makes of the scan reads the same table entry with
	// the same filters, so it plans the same files and keeps to the column
	// bounds this scan gave.
	void Serialize(Serializer &serializer);
	static unique_ptr<HudiScanBindData> Deserialize(Deserializer &deserializer);

	// The table and plan are as of the bind, so a prepared statement binds
	// again at every execution.
	bool SupportStatementCache() const override {
		return false;
	}

private:
	mutex lock;
	shared_ptr<HudiPlanHandle> plan;
	vector<HudiFilterSpec> planned_filters;
	vector<HudiFilterSpec> bounded_filters;
	bool has_totals = false;
	HudiPlanInfo totals {};
};

// Translates the filters DuckDB pushes to a scan into HudiFilterSpecs on the
// bind data (hudi_filter.cpp).
void HudiPushdownComplexFilter(ClientContext &context, LogicalGet &get, FunctionData *bind_data,
                               vector<unique_ptr<Expression>> &filters);

TableFunction HudiReadFunction();
unique_ptr<HudiScanBindData> BindHudiAttachedScan(ClientContext &context, const string &uri, HudiBudget budget);

} // namespace duckdb
