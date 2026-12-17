#pragma once

#include "duckdb.hpp"

namespace duckdb {

class IcebergExtension : public Extension {
public:
	void Load(ExtensionLoader &db) override;
	string Name() override;
	static idx_t RefreshMetadataIfNeeded(ClientContext &context, Catalog &catalog);
	static bool MetadataChanged(ClientContext &context, Catalog &catalog);
};

} // namespace duckdb
