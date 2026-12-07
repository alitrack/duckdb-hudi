// RAII wrappers around the C ABI of the Rust library (hudi_ffi.h).
#pragma once

#include "duckdb.hpp"
#include "hudi_ffi.h"

namespace duckdb {

// The message of the last failed call into the Rust library on this thread.
string HudiLastError();

// Throws the exception DuckDB reports for a failed call, prefixed with `what`.
[[noreturn]] void ThrowHudiError(const string &what);

// The table location the kernel is given: a URL as is, a local path made
// absolute against the working directory with `.` and `..` segments resolved.
string HudiResolveUri(ClientContext &context, const string &uri);

// Single-stage percent-decode of a URI path (`%XY` -> byte). The kernel
// decodes exactly once, so helpers must too — decoding twice turns an
// encoded `%2520` into a literal space.
string HudiDecodeUriPath(const string &path);

struct HudiTableHandle {
	explicit HudiTableHandle(HudiTable *ptr_p) : ptr(ptr_p) {
	}
	~HudiTableHandle() {
		hudi_table_free(ptr);
	}
	HudiTableHandle(const HudiTableHandle &) = delete;
	HudiTableHandle &operator=(const HudiTableHandle &) = delete;

	// Opens the table at `uri`; `hudi_options` is the raw `hudi_option` string
	// or empty.
	static shared_ptr<HudiTableHandle> Open(const string &uri, const string &hudi_options);
	// Whether the table still matches its timeline in storage. A timeline that
	// cannot be listed counts as changed, so a lasting failure is reported by
	// the open that follows.
	bool IsCurrent() const;

	HudiTable *ptr;
	// Whether the table reads its files through DuckDB's file system.
	bool duckdb_file_system = false;
};

struct HudiPlanHandle {
	explicit HudiPlanHandle(HudiPlan *ptr_p) : ptr(ptr_p) {
	}
	~HudiPlanHandle() {
		hudi_plan_free(ptr);
	}
	HudiPlanHandle(const HudiPlanHandle &) = delete;
	HudiPlanHandle &operator=(const HudiPlanHandle &) = delete;

	HudiPlanInfo Info() const;

	HudiPlan *ptr;
};

// A slice opening in the background; destroying the handle aborts the open.
struct HudiSliceOpenHandle {
	explicit HudiSliceOpenHandle(HudiSliceOpen *ptr_p) : ptr(ptr_p) {
	}
	~HudiSliceOpenHandle() {
		hudi_slice_open_free(ptr);
	}
	HudiSliceOpenHandle(const HudiSliceOpenHandle &) = delete;
	HudiSliceOpenHandle &operator=(const HudiSliceOpenHandle &) = delete;

	// Gives up ownership, for hudi_slice_open_take.
	HudiSliceOpen *Release() {
		auto result = ptr;
		ptr = nullptr;
		return result;
	}

	HudiSliceOpen *ptr;
};

// A plan being made in the background. Destroying the handle stops a plan that
// is still waiting for its turn; one already planning finishes and is dropped.
struct HudiPendingPlanHandle {
	explicit HudiPendingPlanHandle(HudiPendingPlan *ptr_p) : ptr(ptr_p) {
	}
	~HudiPendingPlanHandle() {
		hudi_pending_plan_free(ptr);
	}
	HudiPendingPlanHandle(const HudiPendingPlanHandle &) = delete;
	HudiPendingPlanHandle &operator=(const HudiPendingPlanHandle &) = delete;

	// Gives up ownership, for hudi_pending_plan_take.
	HudiPendingPlan *Release() {
		auto result = ptr;
		ptr = nullptr;
		return result;
	}

	HudiPendingPlan *ptr;
};

} // namespace duckdb
