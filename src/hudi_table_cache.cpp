#include "hudi_table_cache.hpp"

#include "hudi_file_io.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"

#include <algorithm>
#include <cstdlib>

namespace duckdb {

static constexpr const char *HUDI_TABLE_CACHE_STATE = "hudi_table_cache";
static constexpr idx_t HUDI_CACHED_TABLES = 32;
static constexpr idx_t HUDI_CACHED_PLANS_PER_TABLE = 8;
static constexpr idx_t HUDI_CACHED_SLICES_PER_TABLE = 100000;

HudiTableEntry::KeptPlan *HudiTableEntry::FindPlan(const string &key) {
	for (auto it = plans.begin(); it != plans.end(); ++it) {
		if (it->key == key) {
			plans.splice(plans.begin(), plans, it);
			return &plans.front();
		}
	}
	return nullptr;
}

void HudiTableEntry::EvictPlans() {
	while (!plans.empty() &&
	       (plans.size() > HUDI_CACHED_PLANS_PER_TABLE || kept_slices > HUDI_CACHED_SLICES_PER_TABLE)) {
		kept_slices -= plans.back().slices;
		plans.pop_back();
	}
}

// Called with the lock held; `kept` may be evicted.
void HudiTableEntry::Fill(KeptPlan &kept, shared_ptr<HudiPlanHandle> plan, idx_t slices) {
	kept.plan = std::move(plan);
	kept.pending = HudiPlanFuture();
	kept.slices = slices;
	kept_slices += slices;
	EvictPlans();
}

shared_ptr<HudiPlanHandle> HudiTableEntry::Keep(const string &key, shared_ptr<HudiPlanHandle> plan) {
	auto slices = plan->Info().slice_count;
	lock_guard<mutex> guard(lock);
	auto kept = FindPlan(key);
	if (kept && kept->plan) {
		return kept->plan;
	}
	if (!kept) {
		plans.push_front(KeptPlan {key, nullptr, HudiPlanFuture(), 0, MAXIMUM_QUERY_ID});
		kept = &plans.front();
	}
	Fill(*kept, plan, slices);
	return plan;
}

void HudiTableEntry::DropPending(const string &key) {
	lock_guard<mutex> guard(lock);
	plans.remove_if([&](const KeptPlan &kept) { return kept.key == key && !kept.plan; });
}

shared_ptr<HudiPlanHandle> HudiTableEntry::GetPlan(const string &key, idx_t query,
                                                   const std::function<shared_ptr<HudiPlanHandle>()> &create) {
	HudiPlanFuture pending;
	bool started_by_query = false;
	{
		lock_guard<mutex> guard(lock);
		auto kept = FindPlan(key);
		if (kept && kept->plan) {
			plan_hits++;
			return kept->plan;
		}
		if (kept) {
			pending = kept->pending;
			started_by_query = kept->query == query;
		}
	}
	if (pending.valid()) {
		shared_ptr<HudiPlanHandle> plan;
		try {
			plan = pending.get();
		} catch (...) {
			DropPending(key);
			// This query's own failure is final. One from an earlier statement
			// (DuckDB expands some queries into several) may have been
			// transient, so this read plans again.
			if (started_by_query) {
				throw;
			}
		}
		if (plan) {
			{
				lock_guard<mutex> guard(lock);
				plan_hits++;
			}
			return Keep(key, std::move(plan));
		}
	}
	{
		lock_guard<mutex> guard(lock);
		foreground_plans++;
	}
	return Keep(key, create());
}

HudiPlanFuture HudiTableEntry::StartPlan(const string &key, idx_t query,
                                         const std::function<HudiPlanFuture()> &start) {
	lock_guard<mutex> guard(lock);
	if (FindPlan(key)) {
		return HudiPlanFuture();
	}
	auto pending = start();
	if (!pending.valid()) {
		return pending;
	}
	plans.push_front(KeptPlan {key, nullptr, pending, 0, query});
	EvictPlans();
	return pending;
}

void HudiTableEntry::FinishPlan(const string &key, const HudiPlanFuture &pending) {
	shared_ptr<HudiPlanHandle> plan;
	try {
		plan = pending.get();
	} catch (...) {
		DropPending(key);
		return;
	}
	auto slices = plan->Info().slice_count;
	lock_guard<mutex> guard(lock);
	// Taken plans are kept already, and an evicted one stays evicted.
	for (auto &kept : plans) {
		if (kept.key == key && !kept.plan) {
			Fill(kept, std::move(plan), slices);
			return;
		}
	}
}

idx_t HudiTableEntry::PlanCount() {
	lock_guard<mutex> guard(lock);
	return plans.size();
}

idx_t HudiTableEntry::RunningPlanCount() {
	lock_guard<mutex> guard(lock);
	idx_t count = 0;
	for (auto &kept : plans) {
		if (!kept.plan) {
			count++;
		}
	}
	return count;
}

idx_t HudiTableEntry::PlanHits() {
	lock_guard<mutex> guard(lock);
	return plan_hits;
}

static shared_ptr<HudiTableHandle> OpenTable(ClientContext &context, const string &uri, const string &hudi_options,
                                             bool duckdb_file_system) {
	if (duckdb_file_system) {
		return HudiOpenWithDuckDBFileSystem(context, uri, hudi_options);
	}
	// The native path bypasses the host file system, so the host policy has
	// to be re-checked here or a disabled file system stays readable through
	// the kernel's object store.
	auto denial = HudiNativeIoDenial(context, uri);
	if (!denial.empty()) {
		throw PermissionException("hudi_scan: %s", denial);
	}
	return HudiTableHandle::Open(uri, hudi_options);
}

idx_t HudiTableEntry::ForegroundPlans() {
	lock_guard<mutex> guard(lock);
	return foreground_plans;
}

idx_t HudiTableCache::ActiveQuery(ClientContext &context) {
	return context.transaction.HasActiveTransaction() ? context.transaction.GetActiveQuery() : MAXIMUM_QUERY_ID;
}

shared_ptr<HudiTableEntry> HudiTableCache::Get(ClientContext &context, const string &uri,
                                               const string &hudi_options) {
	auto duckdb_file_system = HudiShouldReadThroughDuckDB(context, uri, hudi_options);
	Value enabled;
	auto keep = !context.TryGetCurrentSetting("hudi_table_cache", enabled) || BooleanValue::Get(enabled);
	// Outside a statement nothing is pinned.
	auto query = ActiveQuery(context);
	auto cache = context.registered_state->GetOrCreate<HudiTableCache>(HUDI_TABLE_CACHE_STATE);
	return cache->GetEntry(context, uri, hudi_options, duckdb_file_system, keep, query);
}

void HudiTableCache::StartPlan(ClientContext &context, const shared_ptr<HudiTableEntry> &entry, const string &key,
                               const std::function<HudiPlanFuture()> &start) {
	// Outside a statement no QueryEnd would wait for the plan.
	auto query = ActiveQuery(context);
	if (query == MAXIMUM_QUERY_ID) {
		return;
	}
	// A cancelled statement starts nothing: QueryEnd would only drop it, and
	// its kernel task would run reads that no reader waits for.
	if (context.IsInterrupted()) {
		return;
	}
	// A foreground (ephemeral-secret) table reads through the connection, so a
	// background plan task for it would run those reads from a tokio worker that
	// could outlive the statement and race the query thread's non-atomic logger
	// swap. It plans synchronously on the caller (the executor thread, which
	// CancelTasks drains before the logger swap) instead — EnsurePlan falls
	// through to a foreground plan.
	if (entry->handle->foreground) {
		return;
	}
	auto pending = entry->StartPlan(key, query, start);
	if (!pending.valid()) {
		return;
	}
	auto cache = context.registered_state->GetOrCreate<HudiTableCache>(HUDI_TABLE_CACHE_STATE);
	lock_guard<mutex> guard(cache->lock);
	cache->started.push_back(StartedPlan {entry, key, std::move(pending)});
}

void HudiTableCache::QueryEnd(ClientContext &context) {
	vector<StartedPlan> to_finish;
	auto interrupted = context.IsInterrupted();
	{
		lock_guard<mutex> guard(lock);
		pinned.clear();
		pinned_query = MAXIMUM_QUERY_ID;
		to_finish = std::move(started);
		started.clear();
	}
	if (interrupted) {
		// A cancelled statement does not wait for its background plans.
		// Dropping the future releases the kernel's plan handle, which stops
		// the plan at its next await point; a read already past its await
		// points runs on the context-free I/O snapshot (hudi_file_io) and
		// harms nothing, so no drain is needed. The next read of the table
		// plans afresh.
		for (auto &plan : to_finish) {
			auto &entry = plan.entry;
			// Flip the per-table cancel flag so the table's in-flight reads
			// fail fast: the read checks it before opening each file (see
			// HudiDuckDBRead) and stops with an error instead of running the
			// whole remaining plan.
			if (entry && entry->handle && entry->handle->io_cancel) {
				entry->handle->io_cancel->store(true, std::memory_order_release);
			}
			entry->DropPending(plan.key);
		}
		return;
	}
	// A plan nobody took (a statement that failed before its scan started, a
	// pushdown pass whose filters a later pass extended) still reads storage,
	// so the end of its query waits for it.
	for (auto &plan : to_finish) {
		try {
			plan.entry->FinishPlan(plan.key, plan.pending);
		} catch (...) {
		}
	}
}

// Spellings of one location that hudi-rs opens as the same table share a key:
// with or without a trailing `/`, and `file://` before an absolute local path.
// A `file://` URI's path is percent-decoded so the key names the path the
// kernel actually opens: it resolves the URI to real bytes before opening, so
// the key must use the same spelling. Without this, a directory named
// literally `a%20b` (read by its local path) and one named `a b` (whose URI
// spells it `a%20b`) collide on one key and share a snapshot; the key then
// returned another table's rows.
static bool IsHexDigit(char c) {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

string HudiDecodeUriPath(const string &path) {
	string out;
	out.reserve(path.size());
	for (size_t i = 0; i < path.size(); i++) {
		if (path[i] == '%' && i + 2 < path.size() && IsHexDigit(path[i + 1]) && IsHexDigit(path[i + 2])) {
			char hex[3] = {path[i + 1], path[i + 2], 0};
			out += static_cast<char>(strtol(hex, nullptr, 16));
			i += 2;
		} else {
			out += path[i];
		}
	}
	return out;
}

static string KeyUri(const string &uri) {
	auto result = StringUtil::StartsWith(uri, "file:///") ? uri.substr(7) : uri;
	if (StringUtil::StartsWith(uri, "file:///")) {
		// The kernel parses file URIs as URLs: only the path component is
		// percent-decoded, the fragment is ignored, a query is kept. Mirror
		// that here — decoding the whole remainder once merged `t#blue` and
		// `t%23blue` into one key while the kernel opens two different
		// directories, so one table's rows could be served for another.
		auto frag = result.find('#');
		auto path_end = frag == string::npos ? result.size() : frag;
		auto query = string();
		auto quest = result.find('?');
		if (quest != string::npos && (frag == string::npos || quest < frag)) {
			query = result.substr(quest, path_end - quest);
			path_end = quest;
		}
		auto decoded = HudiDecodeUriPath(result.substr(0, path_end));
		// Length-prefix the path so a decoded `?`/`#` inside a directory
		// name can never splice into the same key as a real query — the
		// kernel opens different directories for `t%3Fblue` (literal
		// `t?blue`) and `t?blue` (query on `t`), and `(len, path, query)`
		// keeps the pair injective.
		result = std::to_string(decoded.size()) + ":" + decoded + query;
	} else {
		// Same prefix for bare paths: a path and the file:// URI that spells
		// it identically must keep sharing one cache entry (one location,
		// one snapshot), while a literal `?`/`#` in a bare path can no more
		// splice into a query than the reverse.
		result = std::to_string(result.size()) + ":" + result;
	}
	while (result.size() > 1 && result.back() == '/') {
		result.pop_back();
	}
	return result;
}

shared_ptr<HudiTableEntry> HudiTableCache::GetEntry(ClientContext &context, const string &uri,
                                                    const string &hudi_options, bool duckdb_file_system, bool keep,
                                                    idx_t query) {
	auto key_uri = KeyUri(uri);
	// A table routed through DuckDB's file system is kept apart from one read
	// through hudi-rs's, so switching the setting reopens it.
	auto key = to_string(key_uri.size()) + ":" + key_uri + (duckdb_file_system ? "D" : "H") + hudi_options;
	{
		lock_guard<mutex> guard(lock);
		if (!keep) {
			slots.clear();
		}
		// The query number changes per statement, also between the statements
		// one statement expands into.
		if (query != pinned_query) {
			pinned.clear();
			pinned_query = query;
		}
		auto pin = pinned.find(key);
		if (pin != pinned.end()) {
			return pin->second;
		}
	}
	auto entry = keep ? GetKept(context, key, uri, hudi_options, duckdb_file_system)
	                  : make_shared_ptr<HudiTableEntry>(OpenTable(context, uri, hudi_options, duckdb_file_system));
	// A statement cancelled while the table was open leaves its per-table
	// cancel flag set (QueryEnd flips it). The next statement that uses this
	// table must clear it before any read, or every read of the table would
	// keep failing "the query was interrupted" for the life of the cache
	// entry. Reached once per statement per table: a later use in the same
	// statement hits the pin above and returns before getting here, so a
	// cancel within the statement still fails its in-flight reads; only a
	// new statement re-arms the table.
	// No race with the flip: this cache is per-ClientContext (it is created
	// via context.registered_state, a per-connection member) and one
	// ClientContext runs one statement at a time, so this clear and the
	// QueryEnd flip both run on the statement's own query thread, strictly
	// serialized. The only other threads that touch the flag are the pool
	// threads that do the table's reads, and they only read it (an atomic
	// load, to fail fast); a read that loses the race simply completes the
	// one file open it started, on the context-free snapshot, and its result
	// is discarded. No write-vs-write ordering is possible.
	if (entry && entry->handle && entry->handle->io_cancel) {
		entry->handle->io_cancel->store(false, std::memory_order_release);
	}
	if (query != MAXIMUM_QUERY_ID) {
		lock_guard<mutex> guard(lock);
		if (query == pinned_query) {
			pinned.emplace(key, entry);
		}
	}
	return entry;
}

shared_ptr<HudiTableEntry> HudiTableCache::GetKept(ClientContext &context, const string &key, const string &uri,
                                                   const string &hudi_options, bool duckdb_file_system) {
	shared_ptr<HudiTableEntry> cached;
	{
		lock_guard<mutex> guard(lock);
		auto slot = slots.find(key);
		if (slot != slots.end()) {
			cached = slot->second.entry;
		}
	}
	// Storage is reached outside the lock, so a bind of another table does not
	// wait on it.
	if (cached && cached->handle->IsCurrent()) {
		lock_guard<mutex> guard(lock);
		auto slot = slots.find(key);
		if (slot != slots.end() && slot->second.entry == cached) {
			slot->second.hits++;
			slot->second.last_used = ++clock;
		}
		return cached;
	}

	shared_ptr<HudiTableEntry> opened;
	try {
		opened = make_shared_ptr<HudiTableEntry>(OpenTable(context, uri, hudi_options, duckdb_file_system));
	} catch (...) {
		lock_guard<mutex> guard(lock);
		auto slot = slots.find(key);
		if (slot != slots.end() && slot->second.entry == cached) {
			slots.erase(slot);
		}
		throw;
	}

	lock_guard<mutex> guard(lock);
	auto &slot = slots[key];
	slot.uri = uri;
	slot.entry = opened;
	slot.opens++;
	slot.last_used = ++clock;
	if (slots.size() > HUDI_CACHED_TABLES) {
		auto oldest = slots.begin();
		for (auto it = slots.begin(); it != slots.end(); ++it) {
			if (it->second.last_used < oldest->second.last_used) {
				oldest = it;
			}
		}
		slots.erase(oldest);
	}
	return opened;
}

vector<HudiTableCache::EntryInfo> HudiTableCache::Entries() {
	vector<shared_ptr<HudiTableEntry>> entries;
	vector<EntryInfo> result;
	{
		lock_guard<mutex> guard(lock);
		for (auto &slot : slots) {
			result.push_back(EntryInfo {slot.second.uri, slot.second.entry->handle->duckdb_file_system,
			                            slot.second.opens, slot.second.hits, 0, 0, 0, 0});			entries.push_back(slot.second.entry);
		}
	}
	for (idx_t i = 0; i < result.size(); i++) {
		result[i].plans = entries[i]->PlanCount();
		result[i].plan_hits = entries[i]->PlanHits();
		result[i].running_plans = entries[i]->RunningPlanCount();
		result[i].foreground_plans = entries[i]->ForegroundPlans();
	}
	std::sort(result.begin(), result.end(), [](const EntryInfo &a, const EntryInfo &b) {
		return a.uri < b.uri || (a.uri == b.uri && a.duckdb_file_system < b.duckdb_file_system);
	});
	return result;
}

//===--------------------------------------------------------------------===//
// hudi_table_cache()
//===--------------------------------------------------------------------===//

struct HudiTableCacheScanState : public GlobalTableFunctionState {
	vector<HudiTableCache::EntryInfo> entries;
	idx_t offset = 0;
};

static unique_ptr<FunctionData> HudiTableCacheBind(ClientContext &context, TableFunctionBindInput &input,
                                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("uri");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("duckdb_file_system");
	return_types.emplace_back(LogicalType::BOOLEAN);
	for (auto name : {"opens", "hits", "plans", "plan_hits", "running_plans", "foreground_plans"}) {
		names.emplace_back(name);
		return_types.emplace_back(LogicalType::BIGINT);
	}
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> HudiTableCacheInit(ClientContext &context,
                                                               TableFunctionInitInput &input) {
	auto result = make_uniq<HudiTableCacheScanState>();
	auto cache = context.registered_state->Get<HudiTableCache>(HUDI_TABLE_CACHE_STATE);
	if (cache) {
		result->entries = cache->Entries();
	}
	return std::move(result);
}

static void HudiTableCacheScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<HudiTableCacheScanState>();
	idx_t count = 0;
	while (state.offset < state.entries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = state.entries[state.offset++];
		output.data[0].Append(Value(entry.uri));
		output.data[1].Append(Value::BOOLEAN(entry.duckdb_file_system));
		output.data[2].Append(Value::BIGINT(NumericCast<int64_t>(entry.opens)));
		output.data[3].Append(Value::BIGINT(NumericCast<int64_t>(entry.hits)));
		output.data[4].Append(Value::BIGINT(NumericCast<int64_t>(entry.plans)));
		output.data[5].Append(Value::BIGINT(NumericCast<int64_t>(entry.plan_hits)));
		output.data[6].Append(Value::BIGINT(NumericCast<int64_t>(entry.running_plans)));
		output.data[7].Append(Value::BIGINT(NumericCast<int64_t>(entry.foreground_plans)));
		count++;
	}
}

TableFunction HudiTableCacheFunction() {
	return TableFunction("hudi_table_cache", {}, HudiTableCacheScan, HudiTableCacheBind, HudiTableCacheInit);
}

} // namespace duckdb
