#include "hudi_scan.hpp"

#include "hudi_arrow_reader.hpp"
#include "hudi_catalog_scan_info.hpp"
#include "hudi_table_cache.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/table_column.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/profiler/profiling_node.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/table/column_segment.hpp"

namespace duckdb {

// Rows requested per kernel batch. A batch is handed out one vector at a time,
// so a larger batch amortises the per-batch cost of the parquet reader without
// changing what DuckDB sees.
static constexpr idx_t HUDI_SCAN_BATCH_ROWS = 65536;

string HudiFilterSpec::ToString() const {
	if (values.size() == 1 && op != "IN" && op != "NOT IN") {
		return column + " " + op + " " + values[0];
	}
	return column + " " + op + " (" + StringUtil::Join(values, ", ") + ")";
}

static vector<HudiFilter> ToFfiFilters(const vector<HudiFilterSpec> &filters, vector<vector<const char *>> &values) {
	vector<HudiFilter> result;
	values.clear();
	values.reserve(filters.size());
	for (auto &filter : filters) {
		if (filter.column.find('\0') != string::npos || filter.op.find('\0') != string::npos) {
			throw BinderException("hudi_scan: a filter column or operator must not contain a NUL character (it is read as a C string)");
		}
		values.emplace_back();
		for (auto &value : filter.values) {
			if (value.find('\0') != string::npos) {
				throw BinderException("hudi_scan: a filter value must not contain a NUL character (it is read as a C string)");
			}
			values.back().push_back(value.c_str());
		}
		HudiFilter ffi {};
		ffi.column = filter.column.c_str();
		ffi.op = filter.op.c_str();
		ffi.values = values.back().data();
		ffi.n_values = values.back().size();
		result.push_back(ffi);
	}
	return result;
}

// Everything a plan depends on besides the table, each part length-prefixed so
// that distinct inputs never share a key.
static string PlanKey(const HudiScanBindData &bind, const vector<HudiFilterSpec> &filters) {
	string key;
	auto add = [&](const string &part) {
		key += to_string(part.size()) + ":" + part;
	};
	add(bind.has_as_of ? "+" + bind.as_of : "-");
	add(bind.has_start ? "+" + bind.start : "-");
	add(bind.has_end ? "+" + bind.end : "-");
	for (auto &filter : filters) {
		add(filter.column);
		add(filter.op);
		add(to_string(filter.values.size()));
		for (auto &value : filter.values) {
			add(value);
		}
	}
	return key;
}

// Calls hudi_plan_create or hudi_plan_create_start for the read of `bind`
// with `filters`.
template <class OUT>
static int PlanRead(int (*plan)(const HudiTable *, const HudiReadArgs *, const HudiFilter *, size_t, OUT **),
                    const HudiScanBindData &bind, const vector<HudiFilterSpec> &filters, OUT **out) {
	HudiReadArgs args {};
	args.as_of = bind.has_as_of ? bind.as_of.c_str() : nullptr;
	args.start = bind.has_start ? bind.start.c_str() : nullptr;
	args.end = bind.has_end ? bind.end.c_str() : nullptr;
	vector<vector<const char *>> value_pointers;
	auto ffi_filters = ToFfiFilters(filters, value_pointers);
	return plan(bind.table->handle->ptr, &args, ffi_filters.data(), ffi_filters.size(), out);
}

static shared_ptr<HudiPlanHandle> CreatePlan(const HudiScanBindData &bind, const vector<HudiFilterSpec> &filters) {
	return bind.table->GetPlan(PlanKey(bind, filters), bind.plan_query, [&]() {
		HudiPlan *plan = nullptr;
		if (PlanRead(hudi_plan_create, bind, filters, &plan) != 0) {
			ThrowHudiError("hudi_scan");
		}
		return make_shared_ptr<HudiPlanHandle>(plan);
	});
}

void HudiScanBindData::StartPlan(ClientContext &context) {
	lock_guard<mutex> guard(lock);
	plan_query = HudiTableCache::ActiveQuery(context);
	if (plan && planned_filters == filters) {
		return;
	}
	HudiTableCache::StartPlan(context, table, PlanKey(*this, filters), [&]() {
		HudiPendingPlan *pending = nullptr;
		if (PlanRead(hudi_plan_create_start, *this, filters, &pending) != 0) {
			// Planning in the foreground then reports the error where it would have.
			return HudiPlanFuture();
		}
		shared_ptr<HudiPendingPlanHandle> handle;
		try {
			handle = make_shared_ptr<HudiPendingPlanHandle>(pending);
		} catch (...) {
			hudi_pending_plan_free(pending);
			throw;
		}
		return std::async(std::launch::deferred, [handle]() {
			HudiPlan *plan = nullptr;
			if (hudi_pending_plan_take(handle->Release(), &plan) != 0) {
				ThrowHudiError("hudi_scan");
			}
			return make_shared_ptr<HudiPlanHandle>(plan);
		}).share();
	});
}

shared_ptr<HudiPlanHandle> HudiScanBindData::EnsurePlan() {
	lock_guard<mutex> guard(lock);
	if (!plan || planned_filters != filters) {
		for (auto &filter : bounded_filters) {
			if (std::find(filters.begin(), filters.end(), filter) == filters.end()) {
				throw InternalException("hudi_scan: a plan dropped a filter of the plan its column bounds came from");
			}
		}
		auto candidate = CreatePlan(*this, filters);
		if (budget.Active() && hudi_plan_check_budget(table->handle->ptr, candidate->ptr, budget.files,
		                                              budget.records, budget.bytes) != 0) {
			ThrowHudiError("hudi_scan");
		}
		plan = std::move(candidate);
		planned_filters = filters;
	}
	return plan;
}

shared_ptr<HudiPlanHandle> HudiScanBindData::EnsureBoundedPlan() {
	auto result = EnsurePlan();
	lock_guard<mutex> guard(lock);
	bounded_filters = planned_filters;
	return result;
}

HudiPlanInfo HudiScanBindData::Totals() {
	lock_guard<mutex> guard(lock);
	if (!has_totals) {
		if (plan && planned_filters.empty()) {
			totals = plan->Info();
		} else {
			totals = CreatePlan(*this, vector<HudiFilterSpec>())->Info();
		}
		has_totals = true;
	}
	return totals;
}

//===--------------------------------------------------------------------===//
// Bind
//===--------------------------------------------------------------------===//

bool HudiBudget::Set(const string &name, const Value &value) {
	auto target = name == "max_files" ? &files : name == "max_records" ? &records : name == "max_bytes" ? &bytes : nullptr;
	if (!target) {
		return false;
	}
	auto text = value.ToString();
	if (value.IsNull() || text.empty() || text.find_first_not_of("0123456789") != string::npos ||
	    !TryCast::Operation<string_t, int64_t>(string_t(text), *target)) {
		throw InvalidInputException("hudi_scan: %s must be a non-negative BIGINT", name);
	}
	return true;
}

static bool NamedParameter(const TableFunctionBindInput &input, const string &name, string &value) {
	auto entry = input.named_parameters.find(Identifier(name));
	if (entry == input.named_parameters.end() || entry->second.IsNull()) {
		return false;
	}
	value = StringValue::Get(entry->second);
	return true;
}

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

// FNV-1a over the planned schema: every raw column name and type, each
// length-prefixed so adjacent values cannot splice into one another.
static string SchemaFingerprint(const vector<string> &raw_names, const vector<LogicalType> &types) {
	uint64_t hash = 1469598103934665603ULL;
	auto mix = [&hash](const string &value) {
		hash ^= value.size();
		hash *= 1099511628211ULL;
		for (char c : value) {
			hash ^= static_cast<unsigned char>(c);
			hash *= 1099511628211ULL;
		}
	};
	for (auto &name : raw_names) {
		mix(name);
	}
	for (auto &type : types) {
		mix(type.ToString());
	}
	return to_string(hash);
}

// Opens the table of `bind` and reads its schema.
static void OpenTable(ClientContext &context, HudiScanBindData &bind) {
	// Keep metadata-only planning handles separate from normal scans. Rust
	// strips the private prefix before passing any options to hudi-rs.
	auto options = bind.budget.Active() ? "hoodie.duckdb.metadata.only=true;" + bind.hudi_options : bind.hudi_options;
	bind.table = HudiTableCache::Get(context, bind.uri, options);
	ArrowSchemaWrapper schema;
	if (hudi_table_schema(bind.table->handle->ptr, bind.has_as_of ? bind.as_of.c_str() : nullptr,
	                      &schema.arrow_schema) != 0) {
		ThrowHudiError("hudi_scan");
	}
	if (schema.arrow_schema.n_children < 1) {
		throw InvalidInputException("hudi_scan: the table at %s has no columns", bind.uri);
	}
	ArrowTableFunction::PopulateArrowTableSchema(context, bind.arrow_table, schema.arrow_schema);
	bind.names = bind.arrow_table.GetNames();
	// The original field names, before DeduplicateColumns renamed a case
	// duplicate: the kernel keeps them, so every kernel column lookup
	// (projection, filter, statistics) must use these, not bind.names.
	for (idx_t i = 0; i < (idx_t)schema.arrow_schema.n_children; i++) {
		const char *name = schema.arrow_schema.children[i]->name;
		bind.raw_names.push_back(name ? name : "");
	}
	bind.types = bind.arrow_table.GetTypes();
	// What this plan was built against (C1-10): the schema fingerprint and
	// the snapshot id of the opened timeline, both carried through
	// serialization so a migrated plan can be told apart from its table.
	bind.schema_fingerprint = SchemaFingerprint(bind.raw_names, bind.types);
	char *snapshot = nullptr;
	if (hudi_table_snapshot_id(bind.table->handle->ptr, &snapshot) == 0 && snapshot) {
		bind.snapshot_id = snapshot;
		hudi_string_free(snapshot);
	} else {
		bind.snapshot_id = "unknown";
	}
}

static void SelectAttachedColumns(HudiScanBindData &bind) {
	for (idx_t i = bind.raw_names.size(); i > 0; i--) {
		auto index = i - 1;
		if (StringUtil::StartsWith(bind.raw_names[index], "_hoodie_")) {
			bind.raw_names.erase_at(index);
			bind.names.erase_at(index);
			bind.types.erase_at(index);
		}
	}
	bind.schema_fingerprint = SchemaFingerprint(bind.raw_names, bind.types);
}

unique_ptr<HudiScanBindData> BindHudiAttachedScan(ClientContext &context, const string &uri, HudiBudget budget) {
	auto bind = make_uniq<HudiScanBindData>();
	bind->uri = uri;
	bind->attached = true;
	bind->budget = budget;
	OpenTable(context, *bind);
	SelectAttachedColumns(*bind);
	return bind;
}

static unique_ptr<FunctionData> HudiScanBind(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<HudiScanBindData>();
	if (auto catalog_info = dynamic_cast<HudiCatalogScanInfo *>(input.info.get())) {
		result->catalog_entry = &catalog_info->table;
	}
	if (input.inputs.empty() || input.inputs[0].IsNull()) {
		throw BinderException("hudi_scan: the table path (uri) is required");
	}
	result->uri = StringValue::Get(input.inputs[0]);
	if (result->uri.empty()) {
		throw BinderException("hudi_scan: the table path (uri) is required");
	}
	result->uri = HudiResolveUri(context, result->uri);
	auto fn_name = input.table_function.GetName().GetIdentifierName();
	RejectEmbeddedNul(result->uri, fn_name, "table path");
	result->has_as_of = NamedParameter(input, "as_of", result->as_of);

	result->has_start = NamedParameter(input, "start", result->start);
	result->has_end = NamedParameter(input, "end", result->end);
	NamedParameter(input, "hudi_option", result->hudi_options);
	for (auto name : {"max_files", "max_records", "max_bytes"}) {
		auto it = input.named_parameters.find(Identifier(name));
		if (it != input.named_parameters.end()) {
			result->budget.Set(name, it->second);
		}
	}
	if (result->has_as_of) { RejectEmbeddedNul(result->as_of, fn_name, "as_of"); }
	if (result->has_start) { RejectEmbeddedNul(result->start, fn_name, "start"); }
	if (result->has_end) { RejectEmbeddedNul(result->end, fn_name, "end"); }
	RejectEmbeddedNul(result->hudi_options, fn_name, "hudi_option");

	if (result->has_as_of && (result->has_start || result->has_end)) {
		throw BinderException(
		    "hudi_scan: `as_of` (time-travel snapshot) and `start`/`end` (incremental) are mutually exclusive");
	}

	OpenTable(context, *result);
	for (auto &name : result->names) {
		names.emplace_back(name);
	}
	return_types = result->types;
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Scan
//===--------------------------------------------------------------------===//

// A table filter DuckDB pushed into the scan, static or a join's dynamic filter,
// and the stream column it tests.
struct HudiScanFilter {
	reference<const TableFilter> filter;
	idx_t stream_index;
};

struct HudiScanGlobalState : public GlobalTableFunctionState {
	shared_ptr<HudiPlanHandle> plan;
	idx_t slice_count = 0;
	atomic<idx_t> next_slice {0};
	atomic<idx_t> slices_opened_ahead {0};
	// Whether a thread opens its next slice while it reads the current one.
	bool read_ahead = true;
	// An upper bound on the threads the scan runs on.
	idx_t threads = 1;

	// The columns every slice stream is asked for, in stream order.
	vector<column_t> stream_column_ids;
	vector<string> stream_columns;
	vector<LogicalType> stream_types;
	// For each output column, its index among the stream columns, or
	// DConstants::INVALID_INDEX for a column the stream does not carry.
	vector<idx_t> output_to_stream;
	// DuckDB drops a filter it pushed here from its own plan, so every one is
	// applied to the merged rows before they leave the scan.
	vector<HudiScanFilter> filters;

	idx_t MaxThreads() const override {
		return MaxValue<idx_t>(slice_count, 1);
	}
};

struct HudiScanLocalState : public LocalTableFunctionState {
	HudiScanLocalState(ClientContext &context, vector<LogicalType> types) : reader(context, std::move(types)) {
	}

	HudiArrowReader reader;
	DataChunk converted;
	// One per HudiScanGlobalState::filters entry.
	vector<unique_ptr<TableFilterState>> filter_states;
	idx_t rows_read = 0;
	// The slice this thread reads next, opening while it reads the current one.
	unique_ptr<HudiSliceOpenHandle> pending;
};

static idx_t NarrowestColumn(const vector<LogicalType> &types) {
	idx_t best = 0;
	idx_t best_width = NumericLimits<idx_t>::Maximum();
	for (idx_t i = 0; i < types.size(); i++) {
		auto physical = types[i].InternalType();
		if (!TypeIsConstantSize(physical)) {
			continue;
		}
		auto width = GetTypeIdSize(physical);
		if (width < best_width) {
			best = i;
			best_width = width;
		}
	}
	return best;
}

static unique_ptr<GlobalTableFunctionState> HudiScanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->CastNoConst<HudiScanBindData>();
	auto result = make_uniq<HudiScanGlobalState>();
	result->plan = bind.EnsurePlan();
	result->slice_count = result->plan->Info().slice_count;
	result->threads = MaxValue<idx_t>(
	    MinValue<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads(), result->slice_count), 1);
	Value read_ahead;
	if (context.TryGetCurrentSetting("hudi_slice_readahead", read_ahead)) {
		result->read_ahead = BooleanValue::Get(read_ahead);
	}

	// The scan reads the projected table columns; a virtual column (row id, or
	// the empty column a count(*) projects) is filled in by the scan itself.
	vector<idx_t> output_columns;
	if (input.projection_ids.empty()) {
		for (idx_t i = 0; i < input.column_ids.size(); i++) {
			output_columns.push_back(i);
		}
	} else {
		output_columns = input.projection_ids;
	}
	unordered_map<column_t, idx_t> stream_index;
	auto stream_column = [&](column_t column_id) {
		auto entry = stream_index.find(column_id);
		if (entry == stream_index.end()) {
			entry = stream_index.emplace(column_id, result->stream_columns.size()).first;
			result->stream_column_ids.push_back(column_id);
			if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
				result->stream_columns.push_back("_hoodie_record_key");
				result->stream_types.push_back(LogicalType::VARCHAR);
			} else {
				result->stream_columns.push_back(bind.raw_names[column_id]);
				result->stream_types.push_back(bind.types[column_id]);
			}
		}
		return entry->second;
	};
	for (auto column_position : output_columns) {
		auto column_id = input.column_ids[column_position];
		if (column_id != COLUMN_IDENTIFIER_ROW_ID &&
		    (IsVirtualColumn(column_id) || column_id >= bind.names.size())) {
			result->output_to_stream.push_back(DConstants::INVALID_INDEX);
			continue;
		}
		result->output_to_stream.push_back(stream_column(column_id));
	}
	// A filter column the query does not otherwise need is read but not
	// emitted (filter_prune). DuckDB builds multi-column filters only for its
	// own tables, so a table function never receives one.
	if (input.filters) {
		for (auto &entry : *input.filters) {
			auto column_id = input.column_ids[entry.GetIndex().GetIndex()];
			if (column_id != COLUMN_IDENTIFIER_ROW_ID &&
			    (IsVirtualColumn(column_id) || column_id >= bind.names.size())) {
				throw InternalException("hudi_scan: a filter was pushed on a column the scan does not read");
			}
			result->filters.push_back(HudiScanFilter {entry.Filter(), stream_column(column_id)});
		}
	}
	if (result->stream_columns.empty()) {
		// Nothing but virtual columns: rows still have to be counted, so read
		// the cheapest column, the narrowest fixed-width one.
		auto column_id = NarrowestColumn(bind.types);
		result->stream_column_ids.push_back(column_id);
		result->stream_columns.push_back(bind.raw_names[column_id]);
		result->stream_types.push_back(bind.types[column_id]);
	}
	return std::move(result);
}

static unique_ptr<LocalTableFunctionState> HudiScanInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                             GlobalTableFunctionState *global_state_p) {
	auto &global_state = global_state_p->Cast<HudiScanGlobalState>();
	auto result = make_uniq<HudiScanLocalState>(context.client, global_state.stream_types);
	result->converted.Initialize(context.client, global_state.stream_types);
	for (auto &filter : global_state.filters) {
		result->filter_states.push_back(TableFilterState::Initialize(context.client, filter.filter.get()));
	}
	return std::move(result);
}

// Claims a slice to open ahead only while at least twice as many slices are
// unclaimed as the scan has threads. Past that point the remaining slices go
// to whichever thread is free first; a slice already opened ahead can still
// wait behind its thread's current slice while another thread runs out.
static bool ClaimReadAhead(HudiScanGlobalState &global_state, idx_t &slice) {
	if (!global_state.read_ahead) {
		return false;
	}
	auto next = global_state.next_slice.load();
	while (next < global_state.slice_count && global_state.slice_count - next >= 2 * global_state.threads) {
		if (global_state.next_slice.compare_exchange_weak(next, next + 1)) {
			global_state.slices_opened_ahead++;
			slice = next;
			return true;
		}
	}
	return false;
}

static void StartReadAhead(ClientContext &context, HudiScanGlobalState &global_state,
                           HudiScanLocalState &local_state, const vector<const char *> &columns) {
	// A killed query opens nothing ahead: the open would be started only for
	// its handle to be dropped when this scan unwinds.
	context.InterruptCheck();
	idx_t slice;
	if (!ClaimReadAhead(global_state, slice)) {
		return;
	}
	HudiSliceOpen *open = nullptr;
	if (hudi_plan_slice_open_start(global_state.plan->ptr, slice, columns.data(), columns.size(),
	                               HUDI_SCAN_BATCH_ROWS, &open) != 0) {
		ThrowHudiError("hudi_scan");
	}
	local_state.pending = make_uniq<HudiSliceOpenHandle>(open);
}

// The next slice is opened ahead after a take, so at most one is pending, and
// before a blocking open, so the two overlap.
static bool OpenNextSlice(ClientContext &context, HudiScanGlobalState &global_state,
                          HudiScanLocalState &local_state) {
	// A killed query stops here, before another blocking open, the way the
	// scan loop stops between batches.
	context.InterruptCheck();
	vector<const char *> columns;
	for (auto &column : global_state.stream_columns) {
		columns.push_back(column.c_str());
	}
	auto stream = make_uniq<ArrowArrayStreamWrapper>();
	if (local_state.pending) {
		auto open = std::move(local_state.pending);
		if (hudi_slice_open_take(open->Release(), &stream->arrow_array_stream) != 0) {
			ThrowHudiError("hudi_scan");
		}
		StartReadAhead(context, global_state, local_state, columns);
	} else {
		auto slice = global_state.next_slice.fetch_add(1);
		if (slice >= global_state.slice_count) {
			return false;
		}
		StartReadAhead(context, global_state, local_state, columns);
		if (hudi_plan_slice_stream(global_state.plan->ptr, slice, columns.data(), columns.size(),
		                           HUDI_SCAN_BATCH_ROWS, &stream->arrow_array_stream) != 0) {
			ThrowHudiError("hudi_scan");
		}
	}
	local_state.reader.Open(std::move(stream));
	return true;
}

// Narrows `sel` to the rows of the converted batch that pass every filter and
// returns their count.
static idx_t ApplyFilters(HudiScanGlobalState &global_state, HudiScanLocalState &local_state, idx_t count,
                          SelectionVector &sel) {
	idx_t approved = count;
	for (idx_t i = 0; i < global_state.filters.size() && approved > 0; i++) {
		auto &vector = local_state.converted.data[global_state.filters[i].stream_index];
		ColumnSegment::FilterSelection(sel, vector, *local_state.filter_states[i], count, approved);
	}
	return approved;
}

static void HudiScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global_state = data.global_state->Cast<HudiScanGlobalState>();
	auto &local_state = data.local_state->Cast<HudiScanLocalState>();

	idx_t count = 0;
	idx_t approved = 0;
	SelectionVector sel;
	while (approved == 0) {
		// A killed query must not keep opening slices and doing their I/O
		// while every batch is filtered out; DuckDB's own scan checks the same
		// way, at duckdb/src/function/table/table_scan.cpp.
		context.InterruptCheck();
		if (!local_state.reader.IsOpen() && !OpenNextSlice(context, global_state, local_state)) {
			return;
		}
		count = local_state.reader.Next(local_state.converted);
		if (count == 0) {
			local_state.reader.Close();
			continue;
		}
		local_state.rows_read += count;
		sel.Initialize(nullptr, 0);
		approved = ApplyFilters(global_state, local_state, count, sel);
	}
	// The filters' selection lives in their state and is overwritten by the
	// next batch, so the emitted vectors get a copy.
	SelectionVector kept;
	if (approved < count) {
		kept.Initialize(approved);
		for (idx_t i = 0; i < approved; i++) {
			kept.set_index(i, sel.get_index(i));
		}
	}
	for (idx_t i = 0; i < output.ColumnCount(); i++) {
		auto stream_index = global_state.output_to_stream[i];
		if (stream_index == DConstants::INVALID_INDEX) {
			output.data[i].Reference(Value(output.data[i].GetType()), count_t(approved));
		} else if (approved < count) {
			output.data[i].Slice(local_state.converted.data[stream_index], kept, approved);
		} else {
			output.data[i].Reference(local_state.converted.data[stream_index]);
		}
	}
	output.CheckCardinality(approved);
}

//===--------------------------------------------------------------------===//
// EXPLAIN and statistics
//===--------------------------------------------------------------------===//

static string QueryDescription(const HudiScanBindData &bind) {
	if (bind.has_start || bind.has_end) {
		return "incremental (" + (bind.has_start ? bind.start : string("earliest")) + ", " +
		       (bind.has_end ? bind.end : string("latest")) + "]";
	}
	if (bind.has_as_of) {
		return "snapshot as of " + bind.as_of;
	}
	return "snapshot";
}

static InsertionOrderPreservingMap<string> HudiScanToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<string> result;
	if (!input.bind_data) {
		return result;
	}
	auto &bind = input.bind_data->CastNoConst<HudiScanBindData>();
	result["Table"] = bind.uri;
	result["Query"] = QueryDescription(bind);
	vector<string> filters;
	for (auto &filter : bind.filters) {
		filters.push_back(filter.ToString());
	}
	result["Hudi Filters"] = filters.empty() ? "none" : StringUtil::Join(filters, " AND ");
	auto kept = bind.EnsurePlan()->Info();
	auto totals = bind.Totals();
	result["Partitions"] = to_string(kept.partition_count) + " / " + to_string(totals.partition_count);
	result["File Slices"] = to_string(kept.slice_count) + " / " + to_string(totals.slice_count);
	return result;
}

// Called as each thread finishes the scan, and the profiler keeps the extra
// info of whichever thread flushes last, which need not be the last to
// finish, so it only carries counts that are final once any thread finishes:
// a thread finishes only when it holds no slice opened ahead and finds none
// left to claim, so every slice is claimed by then (and one opened ahead is
// counted as it is claimed), unless the scan ends early. A slice counts as
// read once claimed, including one opened ahead and dropped when the scan
// ends early. Rows are per thread, which the profiler sums.
static void HudiScanGetMetrics(TableFunctionGetMetricsInput &input) {
	if (!input.global_state) {
		return;
	}
	auto &global_state = input.global_state->Cast<HudiScanGlobalState>();
	if (input.local_state) {
		input.operator_metrics.rows_scanned = input.local_state->Cast<HudiScanLocalState>().rows_read;
	}
	auto claimed = MinValue<idx_t>(global_state.next_slice.load(), global_state.slice_count);
	input.operator_metrics.AddExtraInfo("Slices Read", to_string(claimed));
	input.operator_metrics.AddExtraInfo("Slices Opened Ahead", to_string(global_state.slices_opened_ahead.load()));
}

static unique_ptr<NodeStatistics> HudiScanCardinality(ClientContext &context, const FunctionData *bind_data_p) {
	Value setting;
	if (context.TryGetCurrentSetting("hudi_row_estimate", setting) && !BooleanValue::Get(setting)) {
		return nullptr;
	}
	auto &bind = bind_data_p->CastNoConst<HudiScanBindData>();
	// Budgeted plans have no footer estimates. Wait for final pushdown.
	if (bind.budget.Active()) {
		return nullptr;
	}
	auto info = bind.EnsurePlan()->Info();
	if (info.row_estimate < 0) {
		return nullptr;
	}
	auto rows = NumericCast<idx_t>(info.row_estimate);
	// An estimate only: the count is extrapolated from file sizes and omits
	// rows in log files, so it is not an upper bound DuckDB may use to drop a
	// LIMIT.
	return make_uniq<NodeStatistics>(rows);
}

// Bounds the optimizer may rely on, so only the exact ones of a plan that
// reads one base file alone: DuckDB uses them to order joins and to drop
// filters and work they show to be redundant.
static unique_ptr<BaseStatistics> HudiScanStatistics(ClientContext &context, const FunctionData *bind_data_p,
                                                     column_t column_index) {
	auto &bind = bind_data_p->CastNoConst<HudiScanBindData>();
	if (bind.budget.Active() || IsVirtualColumn(column_index) || column_index >= bind.names.size()) {
		return nullptr;
	}
	auto &type = bind.types[column_index];
	if (type.id() != LogicalTypeId::BIGINT && type.id() != LogicalTypeId::INTEGER &&
	    type.id() != LogicalTypeId::DATE) {
		return nullptr;
	}
	auto plan = bind.EnsureBoundedPlan();
	HudiColumnRange range {};
	int found = 0;
	if (hudi_plan_column_range(plan->ptr, bind.raw_names[column_index].c_str(), &range, &found) != 0) {
		ThrowHudiError("read_hudi");
	}
	if (!found) {
		return nullptr;
	}
	auto stats = NumericStats::CreateUnknown(type);
	switch (type.id()) {
	case LogicalTypeId::BIGINT:
		NumericStats::SetMin(stats, Value::BIGINT(range.min));
		NumericStats::SetMax(stats, Value::BIGINT(range.max));
		break;
	case LogicalTypeId::INTEGER:
		NumericStats::SetMin(stats, Value::INTEGER(NumericCast<int32_t>(range.min)));
		NumericStats::SetMax(stats, Value::INTEGER(NumericCast<int32_t>(range.max)));
		break;
	default:
		NumericStats::SetMin(stats, Value::DATE(date_t(NumericCast<int32_t>(range.min))));
		NumericStats::SetMax(stats, Value::DATE(date_t(NumericCast<int32_t>(range.max))));
		break;
	}
	if (range.null_count == 0) {
		stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
	}
	return stats.ToUnique();
}

static void WriteFilters(Serializer &serializer, field_id_t field_id, const char *tag,
                         const vector<HudiFilterSpec> &filters) {
	serializer.WriteList(field_id, tag, filters.size(), [&](Serializer::List &list, idx_t i) {
		list.WriteObject([&](Serializer &object) {
			object.WriteProperty(100, "column", filters[i].column);
			object.WriteProperty(101, "op", filters[i].op);
			object.WriteProperty(102, "values", filters[i].values);
		});
	});
}

static vector<HudiFilterSpec> ReadFilters(Deserializer &deserializer, field_id_t field_id, const char *tag) {
	vector<HudiFilterSpec> filters;
	deserializer.ReadList(field_id, tag, [&](Deserializer::List &list, idx_t) {
		list.ReadObject([&](Deserializer &object) {
			HudiFilterSpec filter;
			object.ReadProperty(100, "column", filter.column);
			object.ReadProperty(101, "op", filter.op);
			object.ReadProperty(102, "values", filter.values);
			filters.push_back(std::move(filter));
		});
	});
	return filters;
}

void HudiScanBindData::Serialize(Serializer &serializer) {
	lock_guard<mutex> guard(lock);
	serializer.WriteProperty(100, "uri", uri);
	serializer.WriteProperty(101, "hudi_options", hudi_options);
	serializer.WriteProperty(102, "has_as_of", has_as_of);
	serializer.WriteProperty(103, "as_of", as_of);
	serializer.WriteProperty(104, "has_start", has_start);
	serializer.WriteProperty(105, "start", start);
	serializer.WriteProperty(106, "has_end", has_end);
	serializer.WriteProperty(107, "end", end);
	serializer.WriteProperty(108, "plan_query", plan_query);
	WriteFilters(serializer, 109, "filters", filters);
	WriteFilters(serializer, 110, "bounded_filters", bounded_filters);
	serializer.WriteProperty(111, "snapshot_id", snapshot_id);
	serializer.WriteProperty(112, "schema_fingerprint", schema_fingerprint);
	serializer.WriteProperty(113, "attached", attached);
	serializer.WriteProperty(114, "max_files", budget.files);
	serializer.WriteProperty(115, "max_records", budget.records);
	serializer.WriteProperty(116, "max_bytes", budget.bytes);
}

unique_ptr<HudiScanBindData> HudiScanBindData::Deserialize(Deserializer &deserializer) {
	auto &context = deserializer.Get<ClientContext &>();
	auto result = make_uniq<HudiScanBindData>();
	deserializer.ReadProperty(100, "uri", result->uri);
	deserializer.ReadProperty(101, "hudi_options", result->hudi_options);
	deserializer.ReadProperty(102, "has_as_of", result->has_as_of);
	deserializer.ReadProperty(103, "as_of", result->as_of);
	deserializer.ReadProperty(104, "has_start", result->has_start);
	deserializer.ReadProperty(105, "start", result->start);
	deserializer.ReadProperty(106, "has_end", result->has_end);
	deserializer.ReadProperty(107, "end", result->end);
	deserializer.ReadProperty(108, "plan_query", result->plan_query);
	result->filters = ReadFilters(deserializer, 109, "filters");
	result->bounded_filters = ReadFilters(deserializer, 110, "bounded_filters");
	string planned_snapshot;
	string planned_schema;
	deserializer.ReadProperty(111, "snapshot_id", planned_snapshot);
	deserializer.ReadProperty(112, "schema_fingerprint", planned_schema);
	deserializer.ReadPropertyWithDefault(113, "attached", result->attached);
	deserializer.ReadPropertyWithExplicitDefault(114, "max_files", result->budget.files, int64_t(-1));
	deserializer.ReadPropertyWithExplicitDefault(115, "max_records", result->budget.records, int64_t(-1));
	deserializer.ReadPropertyWithExplicitDefault(116, "max_bytes", result->budget.bytes, int64_t(-1));
	// Within a statement this is the entry the scan read, so the copy sees the
	// same snapshot.
	OpenTable(context, *result);
	if (result->attached) {
		SelectAttachedColumns(*result);
		if (planned_snapshot != result->snapshot_id) {
			throw InvalidInputException("Hudi snapshot changed while copying the plan; retry the statement");
		}
	}
	// The fingerprints are what the serialized plan was built against; the
	// fields now carry the reopened table's. A schema difference cannot be
	// planned at all (column positions and types are baked into the plan), so
	// it fails loudly instead of silently reading different columns (C1-10).
	// A snapshot difference is fine on its own: the scan replans fresh on the
	// reopened handle, and the serialized predicates stay valid row filters.
	if (planned_schema != result->schema_fingerprint) {
		throw InvalidInputException(
		    "hudi_scan: the table at %s changed since this statement was planned (schema %s -> %s, snapshot %s) — "
		    "re-run the query to bind the new schema",
		    result->uri, planned_schema, result->schema_fingerprint, planned_snapshot);
	}
	return result;
}

static void HudiScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                              const BoundTableFunction &) {
	bind_data->CastNoConst<HudiScanBindData>().Serialize(serializer);
}

static unique_ptr<FunctionData> HudiScanDeserialize(Deserializer &deserializer, BoundTableFunction &) {
	return HudiScanBindData::Deserialize(deserializer);
}

// The empty column lets a count(*) project nothing, so the scan reads only
// the narrowest column to count rows instead of whatever column comes first.
static virtual_column_map_t HudiVirtualColumns(ClientContext &context, optional_ptr<FunctionData> bind_data) {
	virtual_column_map_t result;
	result.insert(make_pair(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN)));
	auto bind = bind_data ? &bind_data->Cast<HudiScanBindData>() : nullptr;
	if (bind && (bind->attached || bind->catalog_entry)) {
		result.insert(make_pair(COLUMN_IDENTIFIER_ROW_ID, TableColumn("rowid", LogicalType::VARCHAR)));
	}
	return result;
}

// Catalogs composing this scan with a writer need the snapshot of the bound handle, rather than a second lookup.
static BindInfo HudiBindInfo(TableFunctionGetBindInfoInput &input) {
	BindInfo info(ScanType::EXTERNAL);
	if (!input.bind_data) {
		return info;
	}
	auto &bind = input.bind_data->Cast<HudiScanBindData>();
	info.InsertOption("hudi_snapshot", Value(bind.snapshot_id));

	char *raw_key = nullptr;
	char *raw_ordering = nullptr;
	if (hudi_table_write_layout(bind.table->handle->ptr, &raw_key, &raw_ordering) == 0) {
		unique_ptr<char, decltype(&hudi_string_free)> key(raw_key, hudi_string_free);
		unique_ptr<char, decltype(&hudi_string_free)> ordering(raw_ordering, hudi_string_free);
		vector<Value> protected_columns {Value(key.get())};
		for (const auto &column : StringUtil::Split(ordering.get(), ',')) {
			if (!column.empty()) {
				protected_columns.emplace_back(column);
			}
		}
		info.InsertOption("hudi_write_protected_columns", Value::LIST(LogicalType::VARCHAR, std::move(protected_columns)));
	}
	return info;
}

TableFunction HudiReadFunction() {
	TableFunction function("hudi_scan", {LogicalType::VARCHAR}, HudiScan, HudiScanBind, HudiScanInitGlobal,
	                       HudiScanInitLocal);
	// Options, unlike keyword parameters, cast their values, so an instant may
	// be passed unquoted.
	function.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("as_of", LogicalType::VARCHAR)
		    .Add("start", LogicalType::VARCHAR)
		    .Add("end", LogicalType::VARCHAR)
		    .Add("hudi_option", LogicalType::VARCHAR)
		    .Add("max_files", LogicalType::VARCHAR)
		    .Add("max_records", LogicalType::VARCHAR)
		    .Add("max_bytes", LogicalType::VARCHAR);
	});
	function.projection_pushdown = true;
	function.filter_pushdown = true;
	function.filter_prune = true;
	function.pushdown_complex_filter = HudiPushdownComplexFilter;
	function.to_string = HudiScanToString;
	function.get_metrics = HudiScanGetMetrics;
	function.cardinality = HudiScanCardinality;
	function.statistics = HudiScanStatistics;
	function.get_virtual_columns = HudiVirtualColumns;
	function.get_bind_info = HudiBindInfo;
	function.get_table_entry = [](optional_ptr<const FunctionData> bind_data) -> optional_ptr<TableCatalogEntry> {
		return bind_data ? bind_data->Cast<HudiScanBindData>().catalog_entry : nullptr;
	};
	function.SetSerializeCallback(HudiScanSerialize);
	function.SetDeserializeCallback(HudiScanDeserialize);
	return function;
}

} // namespace duckdb
