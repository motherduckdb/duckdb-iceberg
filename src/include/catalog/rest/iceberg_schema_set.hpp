

#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/thread_annotation.hpp"
#include "duckdb/common/vector.hpp"

#include "catalog/rest/api/catalog_api.hpp"
#include "catalog_entry/schema/iceberg_schema_entry.hpp"

namespace duckdb {
struct CreateSchemaInfo;

class IcebergSchemaSet {
public:
	explicit IcebergSchemaSet(Catalog &catalog);

public:
	void LoadEntries(ClientContext &context);
	bool RefreshCatalogMetadataIfNeeded(ClientContext &context, bool force);
	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const string &name, OnEntryNotFound if_not_found);
	void Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback);
	vector<shared_ptr<IcebergSchemaEntry>> GetEntries(ClientContext &context);
	void AddEntry(const string &name, shared_ptr<IcebergSchemaEntry> entry);
	void RemoveEntry(const string &name);

protected:
	const shared_ptr<IcebergSchemaEntry> &CreateEntryInternal(const string &name) DUCKDB_REQUIRES(entry_lock);

public:
	Catalog &catalog;

private:
	bool ApplyList(const vector<IRCAPISchema> &schemas, bool prune) DUCKDB_REQUIRES(entry_lock);
	mutex refresh_lock;
	std::chrono::steady_clock::time_point refreshed_at {};
	idx_t namespace_changes DUCKDB_GUARDED_BY(entry_lock) = 0;
	annotated_mutex entry_lock;
	unordered_map<string, shared_ptr<IcebergSchemaEntry>> entries DUCKDB_GUARDED_BY(entry_lock);
};

} // namespace duckdb
