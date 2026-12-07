#include "hudi_arrow_reader.hpp"
#include "hudi_ffi.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"

#include <cstdlib>

namespace duckdb {

string HudiLastError() {
	auto message = hudi_last_error();
	return message ? string(message) : string("unknown error");
}

void ThrowHudiError(const string &what) {
	auto message = HudiLastError();
	if (message.find("failed to open") != string::npos || message.find("read failed") != string::npos) {
		throw IOException("%s: %s", what, message);
	}
	throw InvalidInputException("%s: %s", what, message);
}

// Resolve an absolute local path: the longest prefix that exists on disk is
// canonicalized through the OS (which follows symlinks), so `/d/link/../t`
// lands next to link's target and not in `/d`; the not-yet-existing tail is
// handled lexically. The kernel rejects literal `..`, so nothing with a dot
// segment may reach it.
static string ResolveAbsolutePath(FileSystem &fs, const string &path) {
	auto separator = fs.PathSeparator(path);
	string prefix;
	string tail;
	{
		auto probe = path;
		while (true) {
			if (fs.DirectoryExists(probe) || fs.FileExists(probe)) {
				break;
			}
			auto last = probe.rfind(separator);
			if (last == string::npos || last == 0) {
				probe.clear();
				break;
			}
			probe = probe.substr(0, last);
		}
#if !defined(_WIN32)
		// POSIX: realpath follows the symlinks of the existing prefix, so a
		// `..` hop is applied to link's real target. MSVC has no realpath;
		// Windows (whose registry builds are excluded) falls through to the
		// lexical handling below until hudi-rs #825 lands.
		if (!probe.empty()) {
			char *real = ::realpath(probe.c_str(), nullptr);
			if (real) {
				prefix = real;
				free(real);
				if (path.size() > probe.size()) {
					tail = path.substr(probe.size());
				}
			}
		}
#endif
	}
	if (prefix.empty()) {
		// Nothing along the path exists yet: lexical handling is all we can
		// do (and the kernel will report the missing table on open).
		prefix = path;
	}
	vector<string> resolved;
	for (auto &segment : StringUtil::Split(prefix, separator)) {
		// The real prefix's symlinks are already resolved by realpath; just
		// drop empty and "." segments (Split keeps the leading empty of an
		// absolute path).
		if (!segment.empty() && segment != ".") {
			resolved.push_back(segment);
		}
	}
	if (!tail.empty()) {
		for (auto &segment : StringUtil::Split(tail, separator)) {
			if (segment.empty() || segment == ".") {
				continue;
			}
			if (segment == "..") {
				if (!resolved.empty()) {
					resolved.pop_back();
				}
				continue;
			}
			resolved.push_back(segment);
		}
	}
	string out = StringUtil::StartsWith(prefix, separator) ? separator : string();
	return out + StringUtil::Join(resolved, separator);
}

string HudiResolveUri(ClientContext &context, const string &uri) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto path = uri;
	if (uri.find("://") != string::npos) {
		// A `file:///` URI holding dot segments reaches the kernel's own
		// path normalization, which collapses `..` lexically and can escape
		// a symlinked directory the wrong way. Resolve the decoded path on
		// disk and hand back a canonical file URI. Other schemes are untouched.
		if (!StringUtil::StartsWith(uri, "file:///")) {
			return uri;
		}
		auto path_part = uri.substr(7);
		// Every file:// URI is resolved through the OS the same way the
		// bare-path branch is, so the two spellings of one location land on
		// one cache key even when the working directory is a symlink: a
		// dot-free file URI left raw while the bare path is realpath'd would
		// split them apart, and the kernel's own lexical `..` fold can escape
		// a symlinked directory the wrong way when a dot segment is present.
		// The kernel reads the decoded path; strip query/fragment (they are
		// not part of what gets opened) and decode exactly once.
		auto frag = path_part.find('#');
		if (frag != string::npos) {
			path_part = path_part.substr(0, frag);
		}
		auto quest = path_part.find('?');
		if (quest != string::npos) {
			path_part = path_part.substr(0, quest);
		}
		auto resolved = ResolveAbsolutePath(fs, HudiDecodeUriPath(path_part));
		// Re-encode only the three structural characters so the kernel's
		// single decode lands on the resolved path. Space and non-ASCII
		// bytes stay raw, matching how unencoded file URIs behave today.
		string encoded;
		encoded.reserve(resolved.size());
		for (char c : resolved) {
			switch (c) {
			case '%':
				encoded += "%25";
				break;
			case '#':
				encoded += "%23";
				break;
			case '?':
				encoded += "%3F";
				break;
			default:
				encoded += c;
			}
		}
		return "file://" + encoded;
	}
	path = fs.ExpandPath(uri);
	if (!fs.IsPathAbsolute(path)) {
		path = fs.JoinPath(fs.GetWorkingDirectory(), path);
	}
	return ResolveAbsolutePath(fs, path);
}

shared_ptr<HudiTableHandle> HudiTableHandle::Open(const string &uri, const string &hudi_options) {
	HudiTable *table = nullptr;
	if (hudi_table_open(uri.c_str(), hudi_options.empty() ? nullptr : hudi_options.c_str(), &table) != 0) {
		ThrowHudiError("hudi_scan");
	}
	return make_shared_ptr<HudiTableHandle>(table);
}

bool HudiTableHandle::IsCurrent() const {
	int current = 0;
	return hudi_table_is_current(ptr, &current) == 0 && current != 0;
}

HudiPlanInfo HudiPlanHandle::Info() const {
	HudiPlanInfo info {};
	if (hudi_plan_info(ptr, &info) != 0) {
		ThrowHudiError("hudi_scan");
	}
	return info;
}

HudiArrowReader::HudiArrowReader(ClientContext &context, vector<LogicalType> types_p)
    : types(std::move(types_p)), state(make_uniq<ArrowArrayWrapper>(), context) {
	for (idx_t i = 0; i < types.size(); i++) {
		state.column_ids.push_back(i);
	}
}

void HudiArrowReader::Open(unique_ptr<ArrowArrayStreamWrapper> stream_p) {
	Close();
	// A cached dictionary belongs to the stream that produced it.
	state.array_states.clear();
	ArrowSchemaWrapper schema;
	stream_p->GetSchema(schema);
	stream_schema = ArrowTableSchema();
	ArrowTableFunction::PopulateArrowTableSchema(state.context, stream_schema, schema.arrow_schema);
	if (stream_schema.GetTypes() != types) {
		throw InternalException("hudi: a stream's schema does not match the declared columns");
	}
	stream = std::move(stream_p);
}

void HudiArrowReader::Close() {
	stream.reset();
	state.Reset();
	state.chunk = make_shared_ptr<ArrowArrayWrapper>();
}

idx_t HudiArrowReader::Next(DataChunk &converted) {
	if (!stream) {
		return 0;
	}
	while (state.chunk_offset >= NumericCast<idx_t>(state.chunk->arrow_array.length)) {
		state.Reset();
		state.chunk = stream->GetNextChunk();
		if (!state.chunk->arrow_array.release) {
			return 0;
		}
	}
	auto remaining = NumericCast<idx_t>(state.chunk->arrow_array.length) - state.chunk_offset;
	auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, remaining);
	converted.Reset();
	converted.SetChildCardinality(count);
	ArrowTableFunction::ArrowToDuckDB(state, stream_schema.GetColumns(), converted);
	state.chunk_offset += count;
	return count;
}

} // namespace duckdb
