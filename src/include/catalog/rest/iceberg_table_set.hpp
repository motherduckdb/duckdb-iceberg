
#pragma once

#include "catalog/iceberg_load_cache.hpp"

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/thread_annotation.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"

namespace duckdb {
struct CreateTableInfo;
struct DropInfo;
class IcebergSchemaEntry;
class IcebergTransaction;

class IcebergTableSet {
public:
	explicit IcebergTableSet(IcebergSchemaEntry &schema);

public:
	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const EntryLookupInfo &lookup);
	void Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback);
	void ScanTables(ClientContext &context, const std::function<void(IcebergTable &)> &callback);
	void DropEntry(ClientContext &context, DropInfo &info, bool delete_entry);
	void RenameEntry(const string &name, const string &new_name, IcebergTable &&new_table);
	void PublishCommitted(const IcebergTable &table);
	bool Refresh(ClientContext &context, bool &changed, bool explicit_lookup = false);
	void Invalidate();
	void SetView(const string &name, shared_ptr<ViewCatalogEntry> view);
	static IcebergTable &CreateNewEntry(ClientContext &context, IcebergCatalog &catalog, IcebergSchemaEntry &schema,
	                                    CreateTableInfo &info);

private:
	bool ApplyLoadResult(ClientContext &context, const shared_ptr<IcebergTable> &table, IcebergLoadTableResult result,
	                     LoadTableCachePublication &publication, bool &changed);
	shared_ptr<CatalogEntry> TableEntry(const shared_ptr<IcebergTable> &table) const DUCKDB_REQUIRES(entry_lock);
	bool UpdateEntry(const string &name, CatalogType type, shared_ptr<CatalogEntry> entry) DUCKDB_REQUIRES(entry_lock);
	void InvalidateEntry(CatalogEntry &entry) DUCKDB_REQUIRES(entry_lock);
	CatalogEntry &GetScanEntry(IcebergTable &table_info) const DUCKDB_REQUIRES(entry_lock);
	IcebergTableSchemaVersion &GetOrCreateDummy(IcebergTable &table_info) const DUCKDB_REQUIRES(entry_lock);
	bool LoadEntriesInternal(ClientContext &context, CatalogType type, bool views_only = false)
	    DUCKDB_REQUIRES(entry_lock);
	bool ApplyListResult(CatalogType type, const IcebergListTablesResult &listing) DUCKDB_REQUIRES(entry_lock);

public:
	//! return true if request to LoadTableInformation was successful and entry has been filled
	//! or if entry is already filled. Returns False otherwise
	bool FillEntry(ClientContext &context, const shared_ptr<IcebergTable> &table, bool force = false);

	//! View operations
	optional_ptr<CatalogEntry> GetViewEntry(ClientContext &context, const string &view_name);

public:
	IcebergSchemaEntry &schema;
	Catalog &catalog;

private:
	//! True when transaction-local state decides the lookup, including a deleted view with a null entry.
	bool TryGetLocalViewEntry(ClientContext &context, const string &view_name, optional_ptr<CatalogEntry> &entry);
	unique_ptr<ViewCatalogEntry> LoadViewEntry(ClientContext &context, const string &name,
	                                           const IcebergLoadViewResult &result);

	annotated_mutex entry_lock;
	idx_t entry_changes DUCKDB_GUARDED_BY(entry_lock) = 0;
	enum class ListingState : uint8_t { UNLISTED, LISTED, INTERRUPTED };
	ListingState listing_state DUCKDB_GUARDED_BY(entry_lock) = ListingState::UNLISTED;
	unordered_map<string, shared_ptr<CatalogEntry>> entries DUCKDB_GUARDED_BY(entry_lock);
};

} // namespace duckdb
