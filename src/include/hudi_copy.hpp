#pragma once

#include "duckdb/function/copy_function.hpp"
#include "hudi_ffi.h"

namespace duckdb {

class PhysicalOperator;
class PhysicalPlanGenerator;

struct HudiCreateOptions {
	string key;
	bool merge_on_read = false;
};

CopyFunction HudiCopyFunction();
TableFunction HudiCompactFunction();
void CheckHudiWriteTarget(ClientContext &context, const string &path);
PhysicalOperator &PlanHudiWrite(PhysicalPlanGenerator &planner, PhysicalOperator &source, const string &path,
                                vector<string> names, HudiWriteOperation operation, string snapshot = "",
                                HudiCreateOptions create = {});
void CreateHudiTable(ClientContext &context, const string &path, const HudiCreateOptions &create,
                     const vector<LogicalType> &types, const vector<string> &names);
void DropHudiTable(ClientContext &context, const string &path);
bool HudiTableExists(ClientContext &context, const string &path);

} // namespace duckdb
