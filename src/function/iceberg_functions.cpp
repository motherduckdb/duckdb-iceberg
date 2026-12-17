#include "function/iceberg_functions.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/cast/default_casts.hpp"
#include "duckdb/parser/expression/function_expression.hpp"

class ExtensionLoader;

namespace duckdb {
struct RefreshMetadataData : TableFunctionData {
	Identifier catalog;
};

static unique_ptr<FunctionData> BindRefresh(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &types, vector<Identifier> &names) {
	auto data = make_uniq<RefreshMetadataData>();
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("Provide the name of an attached Iceberg catalog");
	}
	data->catalog = Identifier(StringValue::Get(input.inputs[0]));
	types.push_back(LogicalType::BOOLEAN);
	names.emplace_back("success");
	return std::move(data);
}

struct RefreshState : GlobalTableFunctionState {
	bool finished = false;
};

static void ForceRefresh(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<RefreshState>();
	if (state.finished) {
		return;
	}
	state.finished = true;
	auto &data = input.bind_data->Cast<RefreshMetadataData>();
	auto &catalog = Catalog::GetCatalog(context, data.catalog);
	if (catalog.GetCatalogType() != "iceberg") {
		throw InvalidInputException("Provide the name of an attached Iceberg catalog");
	}
	auto &ic = catalog.Cast<IcebergCatalog>();
	IcebergTransaction::Get(context, catalog);
	auto success = ic.schemas.RefreshCatalogMetadataIfNeeded(context, true);
	output.data[0].Append(Value::BOOLEAN(success));
	output.SetCardinalityUnsafe(1);
}

vector<TableFunctionSet> IcebergFunctions::GetTableFunctions(ExtensionLoader &loader) {
	vector<TableFunctionSet> functions;

	TableFunction refresh("iceberg_force_refresh_metadata", {LogicalType::VARCHAR}, ForceRefresh, BindRefresh,
	                      [](ClientContext &, TableFunctionInitInput &) -> unique_ptr<GlobalTableFunctionState> {
		                      return make_uniq<RefreshState>();
	                      });
	functions.emplace_back(std::move(refresh));
	functions.push_back(GetIcebergSnapshotsFunction());
	functions.push_back(GetIcebergHistoryFunction());
	functions.push_back(GetIcebergRefsFunction());
	functions.push_back(GetIcebergPartitionSpecsFunction());
	functions.push_back(GetIcebergSchemasFunction());
	functions.push_back(GetIcebergPartitionsFunction());
	functions.push_back(GetIcebergScanFunction(loader));
	functions.push_back(GetIcebergScanPlanFunction());
	functions.push_back(GetIcebergScanTasksFunction());
	functions.push_back(GetIcebergMetadataFunction());
	functions.push_back(GetIcebergColumnStatsFunction());
	functions.push_back(GetIcebergPartitionStatsFunction());
	functions.push_back(GetIcebergManifestsFunction());
	functions.push_back(GetIcebergFilesFunction());
	functions.push_back(GetIcebergTablePropertiesFunctions());
	functions.push_back(SetIcebergTablePropertiesFunctions());
	functions.push_back(RemoveIcebergTablePropertiesFunctions());
	functions.push_back(GetIcebergSchemaPropertiesFunctions());
	functions.push_back(SetIcebergSchemaPropertiesFunctions());
	functions.push_back(RemoveIcebergSchemaPropertiesFunctions());
	functions.push_back(GetIcebergToDuckLakeFunction());
	functions.push_back(GetIcebergLoadTableResponseFunction());
	functions.push_back(GetIcebergExpireSnapshotsFunction());
	functions.push_back(GetIcebergRewriteDataFilesFunction());
	functions.push_back(GetIcebergRollbackToSnapshotFunction());
	functions.push_back(GetIcebergViewMetadataFunction());

	return functions;
}

vector<ScalarFunctionSet> IcebergFunctions::GetScalarFunctions() {
	vector<ScalarFunctionSet> functions;

	functions.push_back(GetIcebergBucketFunction());
	functions.push_back(GetIcebergTruncateFunction());

	return functions;
}

} // namespace duckdb
