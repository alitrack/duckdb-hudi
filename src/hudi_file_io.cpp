#include "hudi_file_io.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_opener.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/opener_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/http/http_util.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/setting_info.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"

#include <atomic>
#include <cerrno>

namespace duckdb {

// A FileOpener answering from a bind-time settings snapshot and from
// database-level state only. `TryGetClientContext` is deliberately null and
// `GetLogger` deliberately serves the database's logger: a background read
// must not reach the connection that opened its table, whose logger DuckDB
// replaces (non-atomically) before the statement's work is re-joined.
class HudiSnapshotOpener : public FileOpener {
public:
	HudiSnapshotOpener(ClientContext &context, shared_ptr<DatabaseInstance> db_p) : db(std::move(db_p)) {
		// The bind-time merged view of every registered setting, client
		// overrides included. A `SET` after the table was opened is not seen
		// by its reads, which run on what the open captured; secrets are
		// deliberately not captured here — the file systems resolve them live
		// through TryGetSecretManager, which reaches the database's secret
		// manager and keeps the path-scoped matching a foreground read gets.
		// The snapshot now also covers extension-registered settings (httpfs's
		// s3_endpoint, s3_use_ssl, s3_url_style, http_timeout, http_proxy, ...):
		// they live in the database config's extension settings, not in the
		// built-in options that DBConfig::GetOptionNames() returns.
		auto &config = DBConfig::GetConfig(*db);
		auto capture = [this, &context](const Identifier &name) {
			Value value;
			auto lookup = context.TryGetCurrentSetting(name, value);
			if (lookup && !value.IsNull()) {
				settings.emplace(name.GetIdentifierName(), SnapshotSetting {std::move(value), lookup.GetScope()});
			}
		};
		for (auto &name : DBConfig::GetOptionNames()) {
			capture(name);
		}
		for (auto &kv : config.GetExtensionSettings()) {
			capture(kv.first);
		}
	}

	SettingLookupResult TryGetCurrentSetting(const Identifier &key, Value &result) override {
		auto entry = settings.find(key.GetIdentifierName());
		if (entry == settings.end()) {
			// Unset here is what an unset setting is to a foreground read:
			// the file system applies its default.
			return SettingLookupResult();
		}
		result = entry->second.value;
		return SettingLookupResult(entry->second.scope);
	}

	SettingLookupResult TryGetCurrentSetting(const Identifier &key, Value &result, FileOpenerInfo &info) override {
		return TryGetCurrentSetting(key, result);
	}

	optional_ptr<ClientContext> TryGetClientContext() override {
		return nullptr;
	}

	optional_ptr<DatabaseInstance> TryGetDatabase() override {
		return db.get();
	}

	HTTPUtil &GetHTTPUtil() override {
		return HTTPUtil::Get(*db);
	}

	Logger &GetLogger() const override {
		return Logger::Get(*db);
	}

private:
	struct SnapshotSetting {
		Value value;
		SettingScope scope;
	};

	shared_ptr<DatabaseInstance> db;
	case_insensitive_map_t<SnapshotSetting> settings;
};

// The snapshot's file system: the database's raw file system (the same one
// DatabaseFileSystem wraps) with the snapshot's opener pushed into every
// call, exactly the way the connection's ClientFileSystem pushes the
// connection's opener. An OpenerFileSystem takes no explicit opener — its
// own is pushed automatically — so background reads open files without
// passing one down.
class HudiSnapshotFileSystem : public OpenerFileSystem {
public:
	HudiSnapshotFileSystem(FileSystem &fs_p, shared_ptr<HudiSnapshotOpener> opener_p)
	    : fs(fs_p), opener(std::move(opener_p)) {
	}

	FileSystem &GetFileSystem() const override {
		return fs;
	}

	optional_ptr<FileOpener> GetOpener() const override {
		return opener.get();
	}

private:
	FileSystem &fs;
	shared_ptr<HudiSnapshotOpener> opener;
};

// The I/O capability a background read uses, built once on the thread that
// opened the table and immutable afterwards. Nothing here reaches a
// ClientContext: DuckDB tears a statement's client state down (logger swap
// included) before `QueryEnd` re-joins its work, so a read that touched the
// context there would race that teardown. Reads instead hold the database
// itself: 8d78114 has no separate database shutdown — destroying
// DatabaseInstance is the shutdown — so the shared reference below postpones
// it until the last read is done, and every database-level thing a read
// touches (secret manager, HTTP util, file system registry, external file
// cache, global settings) lives that long with it.
struct HudiIoSnapshot {
	explicit HudiIoSnapshot(ClientContext &context)
	    : db(context.db), opener(make_shared_ptr<HudiSnapshotOpener>(context, db)),
	      snapshot_fs(make_shared_ptr<HudiSnapshotFileSystem>(*DBConfig::GetConfig(*db).file_system, opener)),
	      caching_fs(*snapshot_fs, *db) {
	}

	shared_ptr<DatabaseInstance> db;
	shared_ptr<HudiSnapshotOpener> opener;
	shared_ptr<HudiSnapshotFileSystem> snapshot_fs;
	CachingFileSystem caching_fs;
};

struct HudiDuckDBFileIo {
	// When the table's S3 secret is ephemeral (TEMPORARY/TRANSACTION/DEFAULT,
	// i.e. stored in the opening connection's transaction), the read must go
	// through that connection — its transaction secret storage is the only
	// place the secret is visible. Weak, so a table outliving its connection
	// falls through to the snapshot read instead of reaching a destroyed
	// context. Null for persistent / no-secret tables.
	weak_ptr<ClientContext> context;
	// The per-table cancel flag, shared with the handle that opened the table.
	// Set when the statement that opened the table is cancelled (QueryEnd),
	// checked before every read so a cancelled statement's in-flight reads fail
	// fast instead of running to the end of the whole plan.
	shared_ptr<std::atomic<bool>> io_cancel;
	// When the read goes through the connection (ephemeral secret), it runs on
	// the thread driving the read (the statement's own executor thread) instead
	// of on the engine's blocking pool: a pool-thread read of the connection
	// would race the query thread's non-atomic logger swap (the v1 race this
	// batch exists to eliminate) and a background plan task could outlive the
	// statement. Persistent / no-secret tables stay false (engine pool).
	bool foreground;
	// The table owns the snapshot for as long as it owns this io, and the
	// kernel's tasks using them outlive neither: a read running past its
	// statement (a cancelled query's trailing engine read, say) holds the
	// snapshot, not the connection, and needs no drain to be safe.
	shared_ptr<HudiIoSnapshot> snapshot;
};

static void SetError(HudiReadSink *sink, const string &message) {
	hudi_read_sink_set_error(sink, message.c_str(), message.size());
}

// NOT_FOUND for a missing file: an HTTP 404 (an HTTPException carries the
// status in its extra info) or a local ENOENT. DENIED for an HTTP 401 or 403,
// or a PermissionException (a file system disabled by DuckDB's configuration,
// say). CHANGED when the file is not the version the read was opened with: a
// 412 for its If-Match, a 416 past its size, or httpfs's own version checks,
// which report no status of their own. Server errors and timeouts stay errors.
static int FailureStatus(const ErrorData &error) {
	// A DuckDB file system disabled by the embedding application raises a
	// PermissionException with no HTTP status code: a *host* denial (a local
	// file-system policy), not a remote credential failure. Mapped to
	// HUDI_IO_HOST_DENIED so it never triggers the hudi-rs native I/O fallback,
	// which would bypass the host's policy. A remote 401/403 carries a
	// status_code and is handled by the status-code branch below.
	if (error.Type() == ExceptionType::PERMISSION &&
	    error.ExtraInfo().find("status_code") == error.ExtraInfo().end()) {
		return HUDI_IO_HOST_DENIED;
	}
	auto &message = error.RawMessage();
	if (StringUtil::Contains(message, "the remote file has changed") ||
	    StringUtil::Contains(message, "do not match the version captured when it was opened")) {
		return HUDI_IO_CHANGED;
	}
	auto &info = error.ExtraInfo();
	auto status = info.find("status_code");
	if (status != info.end()) {
		if (status->second == "404") {
			return HUDI_IO_NOT_FOUND;
		}
		if (status->second == "412" || status->second == "416") {
			return HUDI_IO_CHANGED;
		}
		return status->second == "401" || status->second == "403" ? HUDI_IO_DENIED : HUDI_IO_ERROR;
	}
	auto error_number = info.find("errno");
	if (error_number != info.end() && error_number->second == std::to_string(ENOENT)) {
		return HUDI_IO_NOT_FOUND;
	}
	return HUDI_IO_ERROR;
}

static int HudiDuckDBRead(void *ctx, const char *uri_p, HudiReadSink *sink) {
	try {
		// The read is context-free when the table's secret is persistent: the
		// snapshot alone answers for it, and a read of a cancelled query fails
		// fast on the io_cancel flag checked below instead of touching the
		// connection at all. When the secret is ephemeral the read goes through
		// the connection that opened the table — its transaction secret storage
		// is the only place the secret is visible — and checks whether that
		// query was interrupted, as a foreground read does.
		auto &io = *static_cast<HudiDuckDBFileIo *>(ctx);
		if (io.io_cancel && io.io_cancel->load(std::memory_order_acquire)) {
			SetError(sink, "the query was interrupted");
			return HUDI_IO_ERROR;
		}
		OpenFileInfo info(uri_p);
		// Overrides validate_external_file_cache. Base files are written once,
		// so their cached blocks are served without asking the store again. The
		// timeline and table config under .hoodie/ change in place, and a data
		// file's log is appended to as new instants complete, so those are always
		// validated: a cached copy of a grown log would otherwise serve its old
		// size and miss the appended blocks.
		info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		auto in_hoodie = info.path.find("/.hoodie/") != string::npos;
		auto slash = info.path.find_last_of('/');
		auto name = (slash == string::npos ? info.path : info.path.substr(slash + 1));
		auto is_data_log = !in_hoodie && name.find(".log.") != string::npos;
		info.extended_info->options["validate_external_file_cache"] =
		    Value::BOOLEAN(in_hoodie || is_data_log);
		uint64_t hinted_size = 0;
		int64_t hinted_modified_us = 0;
		const char *hinted_tag = nullptr;
		size_t hinted_tag_len = 0;
		if (hudi_read_sink_hint(sink, &hinted_size, &hinted_modified_us, &hinted_tag, &hinted_tag_len) == 1) {
			// With all three, httpfs opens the file without a HEAD request. An
			// empty tag, sent when only the size is known, skips its version check.
			auto &options = info.extended_info->options;
			options["file_size"] = Value::UBIGINT(hinted_size);
			options["last_modified"] = Value::TIMESTAMP(Timestamp::FromEpochMicroSeconds(hinted_modified_us));
			options["etag"] = Value(string(hinted_tag, hinted_tag_len));
		}
		auto flags = FileFlags::FILE_FLAGS_READ;
		flags.SetRequestSizing(RequestSizing::BY_READER);
		auto context = io.context.lock();
		if (context && context->IsInterrupted()) {
			SetError(sink, "the query was interrupted");
			return HUDI_IO_ERROR;
		}
		// A table opened under an ephemeral (transaction-scoped) S3 secret reads
		// through its opening connection, whose transaction secret storage is the
		// only place the secret is visible. If that connection is gone, the secret
		// is gone with it: the snapshot read below would fall through to a
		// database-level credential and silently change the table's identity (or
		// hit a 403 with the wrong one). Fail closed instead of degrading.
		// The weak ref expiring is exactly the connection closing: a
		// ClientContext is deterministically owned by a shared_ptr (no GC),
		// so lock() returning null means it was destroyed, which only happens
		// when the connection that owned it goes away — there is no
		// half-dead state to distinguish.
		if (io.foreground && !context) {
			SetError(sink, "the connection that opened this table with its ephemeral secret is gone; reopen the table");
			return HUDI_IO_ERROR;
		}
		// No opener passed on the snapshot path: the snapshot's OpenerFileSystem
		// pushes it.
		auto handle = context ? CachingFileSystem::Get(*context).OpenFile(QueryContext(*context), info, flags)
		                      : io.snapshot->caching_fs.OpenFile(info, flags);
		auto size = handle->GetFileSize();
		auto last_modified = handle->GetLastModifiedTime();
		auto version = handle->GetVersionTag();
		hudi_read_sink_set_version(sink, version.c_str(), version.size());
		auto last_modified_us = last_modified.IsFinite() ? Timestamp::GetEpochMicroSeconds(last_modified) : 0;
		uint64_t offset = 0;
		size_t len = 0;
		uint8_t *buf = nullptr;
		if (hudi_read_sink_set_info(sink, size, last_modified_us, &offset, &len, &buf) == 1) {
			// One read for the whole range, so DuckDB fetches its blocks
			// concurrently. Nothing bounds its size: a whole-file get or a set of
			// coalesced ranges arrives as one read.
			handle->Read(len, offset).CopyTo(buf, len);
		}
		return HUDI_IO_OK;
	} catch (std::exception &ex) {
		ErrorData error(ex);
		SetError(sink, error.Message());
		return FailureStatus(error);
	} catch (...) {
		SetError(sink, "unknown error");
		return HUDI_IO_ERROR;
	}
}

static void HudiDuckDBRelease(void *ctx) {
	delete static_cast<HudiDuckDBFileIo *>(ctx);
}

static bool BooleanSetting(ClientContext &context, const char *name, bool default_value) {
	Value value;
	if (!context.TryGetCurrentSetting(name, value) || value.IsNull()) {
		return default_value;
	}
	return BooleanValue::Get(value);
}

// The DuckDB secret type that authenticates `uri`, or null for a scheme that
// is not routed through DuckDB. These are the schemes both DuckDB and the
// kernel's object_store read. http(s):// is left out: DuckDB reads it without
// a secret, so routing it would change whose credentials a read uses without
// the user saying so, and an https:// URI can name an Azure container that the
// kernel and DuckDB map to object paths differently.
static const char *SecretTypeOf(const string &uri) {
	static const char *const SCHEMES[][2] = {
	    {"s3://", "s3"}, {"s3a://", "s3"}, {"gs://", "gcs"}, {"az://", "azure"}, {"abfss://", "azure"}};
	for (auto &scheme : SCHEMES) {
		if (StringUtil::StartsWith(uri, scheme[0])) {
			return scheme[1];
		}
	}
	return nullptr;
}

// Whether `hudi_options` (`k=v; k2=v2`) sets a storage option: any key that is
// not a `hoodie.` config, as the kernel splits them.
static bool HasStorageOptions(const string &hudi_options) {
	for (auto &entry : StringUtil::Split(hudi_options, ';')) {
		auto key = entry.substr(0, entry.find('='));
		StringUtil::Trim(key);
		if (!key.empty() && !StringUtil::StartsWith(key, "hoodie.")) {
			return true;
		}
	}
	return false;
}

// Native I/O bypasses the host file system entirely, so the host policy must
// be re-checked before falling back to it: `enable_external_access=false`
// forbids file access that read_parquet would also refuse, and a file system
// named in `disabled_filesystems` must not be reached through the kernel's
// object store instead. A non-empty result names the policy; empty means the
// native fallback may proceed.
string HudiNativeIoDenial(ClientContext &context, const string &uri) {
	if (!BooleanSetting(context, "enable_external_access", true)) {
		return "file system operations are disabled by enable_external_access=false";
	}
	// `SET disabled_filesystems` lands on the database's file system (no
	// setting value backs it), so the disabled list is read from there: the
	// native path must not reach a file system the host has switched off.
	auto &fs = FileSystem::GetFileSystem(context);
	string extension;
	// The kernel parses schemes case-insensitively (`S3://` opens s3), while
	// IsRemoteFile's prefix match is case-sensitive — lower the uri first or
	// a capitalized scheme is policed as a local file and dials out anyway.
	// DuckDB's prefix table misses the legacy `abfs://`/`wasb(s)://` azure
	// spellings, so they are added here.
	auto lowered = StringUtil::Lower(uri);
	auto remote = FileSystem::IsRemoteFile(lowered, extension) || StringUtil::StartsWith(lowered, "abfs://") ||
	              StringUtil::StartsWith(lowered, "wasb://") || StringUtil::StartsWith(lowered, "wasbs://");
	if (remote) {
		if (fs.SubSystemIsDisabled("S3FileSystem") || fs.SubSystemIsDisabled("HTTPFileSystem") ||
		    fs.SubSystemIsDisabled("AzureFileSystem")) {
			return "native object-store access would bypass a remote file system disabled by configuration";
		}
	} else if (fs.SubSystemIsDisabled("LocalFileSystem")) {
		return "native object-store access would bypass LocalFileSystem disabled by configuration";
	}
	return "";
}

bool HudiShouldReadThroughDuckDB(ClientContext &context, const string &uri, const string &hudi_options) {
	if (!BooleanSetting(context, "hudi_duckdb_file_system", true) || HasStorageOptions(hudi_options)) {
		return false;
	}
	string extension;
	if (!FileSystem::IsRemoteFile(uri, extension)) {
		return BooleanSetting(context, "hudi_duckdb_file_system_local", false);
	}
	auto secret_type = SecretTypeOf(uri);
	if (!secret_type || !context.db->ExtensionIsLoaded(extension)) {
		return false;
	}
	try {
		auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
		return SecretManager::Get(context).LookupSecret(transaction, uri, secret_type).HasMatch();
	} catch (...) {
		return false;
	}
}

// The fields of the S3 secret DuckDB reads the files under `uri` with, each
// read as httpfs reads it (the secret's value, else the matching s3_*
// setting), empty when unset. Empty for a scheme other than s3 and s3a.
static vector<pair<string, string>> S3SecretFields(ClientContext &context, const string &uri,
	                                                 SecretPersistType *persist_type, bool use_settings) {
	vector<pair<string, string>> fields;
	auto secret_type = SecretTypeOf(uri);
	if (!secret_type || string(secret_type) != "s3") {
		return fields;
	}
	static const char *const FIELDS[][2] = {{"key_id", "s3_access_key_id"},
	                                        {"secret", "s3_secret_access_key"},
	                                        {"session_token", "s3_session_token"},
	                                        {"region", "s3_region"},
	                                        {"endpoint", "s3_endpoint"},
	                                        {"url_style", "s3_url_style"},
	                                        {"use_ssl", "s3_use_ssl"}};
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	// A file path, so a secret scoped to the table's directory matches as it
	// does for the table's reads.
	auto under_table = StringUtil::EndsWith(uri, "/") ? uri : uri + "/";
	auto match = SecretManager::Get(context).LookupSecret(transaction, under_table, secret_type);
	if (!match.HasMatch()) {
		return fields;
	}
	if (persist_type) {
		*persist_type = match.secret_entry->persist_type;
	}
	auto secret = dynamic_cast<const KeyValueSecret *>(&match.GetSecret());
	if (!secret) {
		return fields;
	}
	KeyValueSecretReader reader(*secret, *context.client_data->file_opener);
	for (auto &field : FIELDS) {
		Value value;
		string text;
		auto found = use_settings ? bool(reader.TryGetSecretKeyOrSetting(field[0], field[1], value))
		                          : secret->TryGetValue(field[0], value);
		if (found && !value.IsNull()) {
			text = value.ToString();
		}
		fields.emplace_back(field[0], std::move(text));
	}
	return fields;
}

vector<pair<string, string>> HudiS3WriteSecretFields(ClientContext &context, const string &uri) {
	return S3SecretFields(context, uri, nullptr, false);
}

shared_ptr<HudiTableHandle> HudiOpenWithDuckDBFileSystem(ClientContext &context, const string &uri,
                                                         const string &hudi_options) {
	SecretPersistType persist_type = SecretPersistType::PERSISTENT;
	auto secret = S3SecretFields(context, uri, &persist_type, true);
	bool ephemeral = persist_type != SecretPersistType::PERSISTENT;
	vector<const char *> secret_keys;
	vector<const char *> secret_values;
	for (auto &field : secret) {
		secret_keys.push_back(field.first.c_str());
		secret_values.push_back(field.second.c_str());
	}
	auto *file_io = new HudiDuckDBFileIo {
		/* context */    (ephemeral ? weak_ptr<ClientContext>(context.shared_from_this()) : weak_ptr<ClientContext>()),
		/* io_cancel */  make_shared_ptr<std::atomic<bool>>(false),
		/* foreground */ ephemeral,
		/* snapshot */   make_shared_ptr<HudiIoSnapshot>(context)};
	HudiFileIo io {file_io, HudiDuckDBRead, HudiDuckDBRelease, ephemeral};
	HudiTable *table = nullptr;
	int through_io = 0;
	// The table owns `io.ctx` from here on, whether or not the open succeeds.
	if (hudi_table_open_with_io(uri.c_str(), hudi_options.empty() ? nullptr : hudi_options.c_str(), &io,
	                            secret_keys.data(), secret_values.data(), secret.size(), &table, &through_io) != 0) {
		ThrowHudiError("read_hudi");
	}
	auto handle = make_shared_ptr<HudiTableHandle>(table);
	handle->duckdb_file_system = through_io != 0;
	if (handle->duckdb_file_system) {
		handle->io_cancel = file_io->io_cancel;
		// An ephemeral-secret table read through the connection must also plan
		// synchronously (no background tokio plan task), so every read it does
		// runs on the statement's executor thread, which CancelTasks drains
		// before the query thread swaps its logger.
		handle->foreground = ephemeral;
	}
	if (!handle->duckdb_file_system) {
		// The open fell back to hudi-rs's own I/O. That fallback is the
		// documented escape hatch for a refused DuckDB file system, but the
		// host policy may forbid native access too — fail closed then,
		// instead of leaking through the object store.
		auto denial = HudiNativeIoDenial(context, uri);
		if (!denial.empty()) {
			throw PermissionException("read_hudi: %s", denial);
		}
	}
	return handle;
}

} // namespace duckdb
