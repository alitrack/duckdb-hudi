// C ABI of the Rust library (rust/src/ffi.rs). Every function that can fail
// returns 0 on success and non-zero on failure; the message is available from
// hudi_last_error() on the same thread until the next call into the library.
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

struct ArrowSchema;
struct ArrowArray;
struct ArrowArrayStream;

typedef struct HudiTable HudiTable;
typedef struct HudiPlan HudiPlan;
typedef struct HudiSliceOpen HudiSliceOpen;
typedef struct HudiPendingPlan HudiPendingPlan;

// The read_hudi named parameters, each NULL when absent.
typedef struct HudiReadArgs {
	const char *as_of;
	const char *start;
	const char *end;
} HudiReadArgs;

// One pushed-down predicate: column op values, every value rendered as text.
// op is one of "=", "!=", "<", "<=", ">", ">=", "IN", "NOT IN".
typedef struct HudiFilter {
	const char *column;
	const char *op;
	const char *const *values;
	size_t n_values;
} HudiFilter;

// What a plan kept after pruning.
typedef struct HudiPlanInfo {
	size_t slice_count;
	size_t partition_count;
	// Rows in the kept base files, or -1 when a slice does not report a count.
	int64_t row_estimate;
} HudiPlanInfo;

// File I/O the table reads its files through, supplied by the engine.
// `read` reads the file at `uri`: it reports the size and modification time
// with hudi_read_sink_set_info, which says which bytes to copy and where, and
// returns HUDI_IO_OK, or HUDI_IO_NOT_FOUND, HUDI_IO_DENIED (an authorization
// failure), HUDI_IO_CHANGED (the file is not the version hudi_read_sink_hint
// offered) or HUDI_IO_ERROR after hudi_read_sink_set_error. It runs on threads
// the engine does not own, concurrently. `release` frees `ctx` once nothing
// uses it, from any thread.
typedef struct HudiReadSink HudiReadSink;

#define HUDI_IO_OK 0
#define HUDI_IO_NOT_FOUND 1
#define HUDI_IO_ERROR 2
#define HUDI_IO_DENIED 3
#define HUDI_IO_CHANGED 4
// The engine's *host* (a DuckDB file system) denied the read under its own
// policy (e.g. `disabled_filesystems`); the message is in the sink. Unlike
// `HUDI_IO_DENIED` this is a local authorization, not a remote credential
// failure, so it must never be routed to the hudi-rs native I/O fallback.
#define HUDI_IO_HOST_DENIED 5

typedef struct HudiFileIo {
	void *ctx;
	int (*read)(void *ctx, const char *uri, HudiReadSink *sink);
	void (*release)(void *ctx);
	// When true, `read` runs on the thread that is driving the read (the
	// statement's own executor thread) instead of on a pool: a table whose S3
	// secret is ephemeral reads through the connection, and that read must not
	// run on a pool thread that could outlive the statement's teardown (and so
	// race the non-atomic logger swap). 1 = foreground (inline on the driver).
	bool foreground;
} HudiFileIo;

// Returns 1 and sets `offset`, `len` and `buf` when `len` bytes of the file
// starting at `offset` must be copied into `buf`; 0 when no bytes are wanted,
// or when an out-pointer is null, and then a read that wanted bytes fails.
// `buf` is uninitialized: `read` returns HUDI_IO_OK only after writing all of it.
int hudi_read_sink_set_info(HudiReadSink *sink, uint64_t size, int64_t last_modified_us, uint64_t *offset,
                            size_t *len, uint8_t **buf);
void hudi_read_sink_set_version(HudiReadSink *sink, const char *tag, size_t len);
// Returns 1 and sets the size, modification time and version tag a listing
// reported for the file, which `read` may open it with instead of asking the
// store; 0 when there is none. The tag is empty, and the time 0, when only the
// size is known. `tag` stays valid until `read` returns.
int hudi_read_sink_hint(const HudiReadSink *sink, uint64_t *size, int64_t *last_modified_us, const char **tag,
                        size_t *tag_len);
void hudi_read_sink_set_error(HudiReadSink *sink, const char *message, size_t len);

const char *hudi_last_error(void);

// Append one batch as one commit. Borrows the schema and takes ownership of the array
// if it imports it. The caller releases the array if its release callback is still set.
typedef enum HudiWriteOperation {
	HUDI_APPEND = 0,
	HUDI_UPDATE = 1,
	HUDI_DELETE = 2,
	HUDI_CREATE = 3,
	HUDI_MERGE = 4,
	HUDI_MERGE_MIXED = 5
} HudiWriteOperation;

int hudi_table_write(const char *path, const char *const *secret_keys, const char *const *secret_values,
                     size_t secret_count, const struct ArrowSchema *schema, struct ArrowArray *array, int operation,
                     const char *expected_snapshot, bool cow_only);
int hudi_table_drop(const char *path, const char *const *secret_keys, const char *const *secret_values,
                    size_t secret_count);
int hudi_add_column(const char *path, const char *const *secret_keys, const char *const *secret_values,
                    size_t secret_count, const struct ArrowSchema *column, const char *snapshot);
int hudi_table_create(const char *path, const char *const *secret_keys, const char *const *secret_values,
                      size_t secret_count, const char *key, bool merge_on_read, const struct ArrowSchema *schema,
                      struct ArrowArray *array);
int hudi_s3_table_exists(const char *path, const char *const *secret_keys, const char *const *secret_values,
                         size_t secret_count, bool *exists);
int hudi_table_compact(const char *path, const char *const *secret_keys, const char *const *secret_values,
                       size_t secret_count, uint64_t *file_groups);
int hudi_table_write_layout(const HudiTable *table, char **record_key, char **immutable_fields);

int hudi_table_open(const char *uri, const char *hudi_options, HudiTable **out);
// Takes ownership of `io->ctx` whether or not the open succeeds. When `io`
// reports HUDI_IO_DENIED for a read of the table, the table is opened with the
// library's own I/O; `through_io` says which one it reads with.
// `secret_keys` and `secret_values` hold the `secret_count` fields (key_id,
// secret, session_token, region, endpoint, url_style, use_ssl) of the S3
// secret `io` reads an s3 or s3a table with; the table is listed with them.
// With none, listing uses the storage options and environment alone.
int hudi_table_open_with_io(const char *uri, const char *hudi_options, const HudiFileIo *io,
                            const char *const *secret_keys, const char *const *secret_values, size_t secret_count,
                            HudiTable **out, int *through_io);
void hudi_table_free(HudiTable *table);
// Writes 1 into out when the table still matches its timeline in storage, 0
// when the timeline changed and the table has to be opened again.
int hudi_table_is_current(const HudiTable *table, int *out);
// The latest completed commit timestamp, "no_commit" before the first
// commit, or "unknown" on lookup failure. Free with hudi_string_free.
int hudi_table_snapshot_id(const HudiTable *table, char **out);
// Exports the table's read schema into out.
int hudi_table_schema(const HudiTable *table, const char *as_of, struct ArrowSchema *out);
// kind 0: the hudi_info summary line; 1: the hudi_files listing. Free the
// result with hudi_string_free.
int hudi_table_describe(const HudiTable *table, int kind, char **out);
void hudi_string_free(char *s);
// kind 0: hudi_mdt; 1: hudi_commits; 2: hudi_stats. Writes a stream whose
// schema is the function's result schema even when there are no rows.
int hudi_table_metadata_stream(const HudiTable *table, int kind, struct ArrowArrayStream *out);
// The result schema of a metadata function as a zero-row stream: the columns
// are the function's result columns and no data is read. `kind` is the same
// 0/1/2 as hudi_table_metadata_stream.
int hudi_table_metadata_schema(const HudiTable *table, int kind, struct ArrowArrayStream *out);

int hudi_plan_create(const HudiTable *table, const HudiReadArgs *args, const HudiFilter *filters, size_t n_filters,
                     HudiPlan **out);
void hudi_plan_free(HudiPlan *plan);
// Starts hudi_plan_create in the background, where a few plans run at once
// and later ones wait for their turn. The handle does not depend on the table
// staying alive. Pass it to hudi_pending_plan_take, or to
// hudi_pending_plan_free if the plan is not needed.
int hudi_plan_create_start(const HudiTable *table, const HudiReadArgs *args, const HudiFilter *filters,
                           size_t n_filters, HudiPendingPlan **out);
// Waits for the plan, or makes it here if it is still waiting for its turn,
// and writes it into out, or fails with the error hudi_plan_create would have
// reported. Consumes pending either way.
int hudi_pending_plan_take(HudiPendingPlan *pending, HudiPlan **out);
// Frees a handle that is not going to be taken.
void hudi_pending_plan_free(HudiPendingPlan *pending);
int hudi_plan_info(const HudiPlan *plan, HudiPlanInfo *out);
// -1 means unlimited. Check before opening any slice.
int hudi_plan_check_budget(const HudiTable *table, const HudiPlan *plan, int64_t files, int64_t records, int64_t bytes);

// A column's values across every row a plan can return.
typedef struct HudiColumnRange {
	int64_t min;
	int64_t max;
	// Nulls among the rows, or -1 when unknown.
	int64_t null_count;
} HudiColumnRange;

// Sets *found to 1 and fills out when the plan reads one parquet base file
// alone whose footer bounds `column` exactly (integer and date columns stored
// as declared), else sets *found to 0.
int hudi_plan_column_range(const HudiPlan *plan, const char *column, HudiColumnRange *out, int *found);
// Streams slice slice_index projected to columns (in that order) and masked by
// the plan's filters, in batches of about batch_size rows.
int hudi_plan_slice_stream(const HudiPlan *plan, size_t slice_index, const char *const *columns, size_t n_columns,
                           size_t batch_size, struct ArrowArrayStream *out);
// Starts opening a slice as hudi_plan_slice_stream does, in the background. The
// handle does not depend on the plan staying alive. Pass it to
// hudi_slice_open_take, or to hudi_slice_open_free if it is not read.
int hudi_plan_slice_open_start(const HudiPlan *plan, size_t slice_index, const char *const *columns,
                               size_t n_columns, size_t batch_size, HudiSliceOpen **out);
// Waits for the open to finish and writes its stream, or fails with the open's
// error. Consumes open either way.
int hudi_slice_open_take(HudiSliceOpen *open, struct ArrowArrayStream *out);
// Aborts and frees a handle that is not going to be taken.
void hudi_slice_open_free(HudiSliceOpen *open);

#ifdef __cplusplus
}
#endif
