#define DUCKDB_EXTENSION_MAIN

#include "hudi_extension.hpp"

#include "hudi_metadata.hpp"
#include "hudi_scan.hpp"
#include "hudi_table_cache.hpp"

#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

static void LoadInternal(ExtensionLoader &loader) {
		auto scan = HudiReadFunction();
	loader.RegisterFunction(scan);
	scan.SetName("read_hudi");
	loader.RegisterFunction(scan);
	loader.RegisterFunction(HudiTableCacheFunction());
	for (auto &function : HudiMetadataFunctions()) {
		loader.RegisterFunction(function);
	}
	for (auto &function : HudiScalarFunctions()) {
		loader.RegisterFunction(function);
	}
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.AddExtensionOption("hudi_row_estimate",
	                          "Report the kernel's row count of the planned file slices as the estimated "
	                          "cardinality of a hudi_scan (the count is size-based unless the metadata "
	                          "table records it)",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption("hudi_table_cache",
	                          "Keep the Hudi tables read_hudi opens, and their read plans, for the session, "
	                          "reopening a table when its timeline changes",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true));
	config.AddExtensionOption("hudi_slice_readahead",
	                          "Have each read_hudi scan thread open its next file slice in the background "
	                          "while it reads the current one",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true));
}

void HudiExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string HudiExtension::Name() {
	return "hudi";
}

std::string HudiExtension::Version() const {
#ifdef EXT_VERSION_HUDI
	return EXT_VERSION_HUDI;
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(hudi, loader) {
	duckdb::LoadInternal(loader);
}
}
