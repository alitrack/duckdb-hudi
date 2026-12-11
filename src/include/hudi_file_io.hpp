#pragma once

#include "duckdb.hpp"
#include "hudi_ffi.hpp"

namespace duckdb {

// Whether read_hudi reads the table at `uri` through DuckDB's file system:
// `hudi_duckdb_file_system` is on, `hudi_options` sets no storage option, the
// scheme is s3, s3a, gs, az or abfss with its extension loaded, and a DuckDB
// secret matches `uri`. The undocumented `hudi_duckdb_file_system_local` also
// routes local paths, for tests.
bool HudiShouldReadThroughDuckDB(ClientContext &context, const string &uri, const string &hudi_options);

// A non-empty result names the host policy that forbids reading `uri` through
// the kernel's native object store (`enable_external_access=false`, or a file
// system in `disabled_filesystems` that the native path would bypass); empty
// means the native fallback may proceed.
string HudiNativeIoDenial(ClientContext &context, const string &uri);

// Resolve the matching DuckDB S3 secret without falling back to settings.
vector<pair<string, string>> HudiS3WriteSecretFields(ClientContext &context, const string &uri);

// Opens the table at `uri`, reading its files through DuckDB's caching file
// system on `context`'s connection. Listing stays with hudi-rs, which lists an
// s3 or s3a table with the credentials, region and endpoint of the DuckDB
// secret the reads use. When DuckDB is refused access to the table's files,
// the table is opened with hudi-rs's own I/O, and the handle says so.
shared_ptr<HudiTableHandle> HudiOpenWithDuckDBFileSystem(ClientContext &context, const string &uri,
                                                         const string &hudi_options);

} // namespace duckdb
