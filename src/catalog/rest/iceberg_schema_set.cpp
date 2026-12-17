#include "catalog/rest/iceberg_schema_set.hpp"

#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/catalog/catalog.hpp"

#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_request_executor.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"

namespace duckdb {

IcebergSchemaSet::IcebergSchemaSet(Catalog &catalog) : catalog(catalog) {
}

optional_ptr<CatalogEntry> IcebergSchemaSet::GetEntry(ClientContext &context, const string &name,
                                                      OnEntryNotFound if_not_found) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);

	// If the schema was deleted in this transaction, treat it as non-existent
	if (name.empty() || !ic_catalog.NamespaceAllowed(name) || iceberg_transaction.deleted_schemas.count(name)) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		throw CatalogException("Schema '%s' does not exist", name);
	}

	// Transaction-local creations take precedence over catalog entries with the same name.
	auto created_schema = iceberg_transaction.created_schemas.GetEntry(name);
	if (created_schema) {
		return created_schema.get();
	}

	// Track explicit lookups even when a discovery scan already pinned the schema.
	auto verify_existence = iceberg_transaction.looked_up_entries.insert(name).second;
	// Return an entry already referenced by this transaction directly.
	auto transaction_entry = iceberg_transaction.schemas.find(name);
	if (transaction_entry != iceberg_transaction.schemas.end()) {
		if (transaction_entry->second->DoesExist()) {
			return transaction_entry->second.get();
		}
		return nullptr;
	}

	auto entry = entries.find(name);
	if (entry != entries.end()) {
		iceberg_transaction.schemas.emplace(name, entry->second);
		if (entry->second->DoesExist()) {
			return entry->second.get();
		}
		return nullptr;
	}
	if (!verify_existence) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		throw CatalogException("Iceberg namespace by the name of '%s' does not exist", name);
	}
	// Verify the default schema does exist. For other schemas assume existence to avoid an extra roundtrip.
	if (Identifier(name) == ic_catalog.GetDefaultSchema() &&
	    !IRCAPI::VerifySchemaExistence(context, ic_catalog, name)) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		throw CatalogException("default namespace '%s' does not exist in this Iceberg catalog - create it, or attach "
		                       "with DEFAULT_SCHEMA '<namespace>'",
		                       name);
	}
	auto &created = CreateEntryInternal(name);
	iceberg_transaction.schemas.emplace(name, created);
	return created.get();
}

void IcebergSchemaSet::Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback) {
	auto schema_entries = GetEntries(context);
	for (auto &entry : schema_entries) {
		callback(*entry);
	}
}

vector<shared_ptr<IcebergSchemaEntry>> IcebergSchemaSet::GetEntries(ClientContext &context) {
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	LoadEntries(context);
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	vector<shared_ptr<IcebergSchemaEntry>> result;
	result.reserve(entries.size() + iceberg_transaction.created_schemas.Size());
	for (auto &entry : entries) {
		if (iceberg_transaction.deleted_schemas.count(entry.first) ||
		    iceberg_transaction.created_schemas.Contains(entry.first)) {
			continue;
		}
		auto transaction_entry = iceberg_transaction.schemas.find(entry.first);
		if (transaction_entry == iceberg_transaction.schemas.end()) {
			transaction_entry = iceberg_transaction.schemas.emplace(entry.first, entry.second).first;
		}
		if (transaction_entry->second->DoesExist()) {
			result.push_back(transaction_entry->second);
		}
	}
	for (auto &created_schema : iceberg_transaction.created_schemas) {
		result.push_back(created_schema.second.entry);
	}
	return result;
}

void IcebergSchemaSet::AddEntry(const string &name, shared_ptr<IcebergSchemaEntry> entry) {
	D_ASSERT(entry);
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	entries[name] = std::move(entry);
	++namespace_changes;
}

void IcebergSchemaSet::RemoveEntry(const string &name) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	namespace_changes += entries.erase(name);
}

static string GetSchemaName(const vector<string> &items) {
	return StringUtil::Join(items, ".");
}

void IcebergSchemaSet::LoadEntries(ClientContext &context) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	if (ic.attach_options.table_resolution == IcebergTableResolution::EAGER) {
		RefreshCatalogMetadataIfNeeded(context, false);
		return;
	}
	auto &tx = IcebergTransaction::Get(context, catalog);
	if (!tx.called_list_schemas) {
		auto listing = IRCAPI::GetSchemas(context, ic, {});
		annotated_lock_guard<annotated_mutex> guard(entry_lock);
		// An explicit lookup can reach a namespace omitted from the listing. Keep it for the permission check.
		ApplyList(listing, false);
		tx.called_list_schemas = true;
	}
}

bool IcebergSchemaSet::ApplyList(const vector<IRCAPISchema> &schemas, bool prune) {
	bool changed = false;
	unordered_set<string> listed;
	for (auto &schema : schemas) {
		if (schema.items.empty() ||
		    std::any_of(schema.items.begin(), schema.items.end(), [](const string &item) { return item.empty(); })) {
			throw InvalidConfigurationException("Iceberg catalog returned an empty namespace name");
		}
		auto name = GetSchemaName(schema.items);
		if (prune) {
			listed.insert(name);
		}
		auto it = entries.find(name);
		if (it != entries.end() && it->second->DoesExist()) {
			continue;
		}
		CreateEntryInternal(name)->namespace_items = schema.items;
		changed = true;
	}
	if (prune) {
		for (auto it = entries.begin(); it != entries.end();) {
			if (!listed.count(it->first)) {
				it->second->tables.Invalidate();
				it = entries.erase(it);
				changed = true;
			} else {
				++it;
			}
		}
	}
	return changed;
}

bool IcebergSchemaSet::RefreshCatalogMetadataIfNeeded(ClientContext &context, bool force) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	// Metadata queries can use the entries already loaded while another refresh is in progress.
	// An explicit refresh must wait and fetch a new listing of its own.
	unique_lock<mutex> refresh(refresh_lock, std::defer_lock);
	if (force) {
		refresh.lock();
		// A forced refresh can start before the previous listing expires. If it stops halfway
		// through, the next scan should retry instead of reusing a partially updated catalog.
		refreshed_at = {};
	} else if (ic.attach_options.table_resolution == IcebergTableResolution::LAZY || !refresh.try_lock()) {
		return true;
	}
	auto now = std::chrono::steady_clock::now();
	auto interval = std::chrono::microseconds(ic.attach_options.max_table_metadata_staleness_micros);
	if (refreshed_at != std::chrono::steady_clock::time_point() && now - refreshed_at < interval) {
		return true;
	}
	idx_t generation;
	{
		annotated_lock_guard<annotated_mutex> guard(entry_lock);
		generation = namespace_changes;
	}
	auto listed = IRCAPI::GetSchemas(context, ic, {});
	// A later request can be interrupted after readers have already seen some replacements.
	struct RefreshChanges {
		IcebergCatalog &catalog;
		bool changed = false;
		~RefreshChanges() {
			if (changed) {
				catalog.IncrementCatalogVersion();
			}
		}
	} changes {ic};
	vector<shared_ptr<IcebergSchemaEntry>> schemas;
	{
		annotated_lock_guard<annotated_mutex> guard(entry_lock);
		if (generation != namespace_changes) {
			return false;
		}
		changes.changed = ApplyList(listed, true);
		for (auto &item : listed) {
			schemas.push_back(entries.at(GetSchemaName(item.items)));
		}
	}

	bool success = true;
	for (auto &schema : schemas) {
		context.InterruptCheck();
		success &= schema->tables.Refresh(context, changes.changed);
	}
	context.InterruptCheck();
	refreshed_at = now;
	return success;
}

const shared_ptr<IcebergSchemaEntry> &IcebergSchemaSet::CreateEntryInternal(const string &name) {
	CreateSchemaInfo info;
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), Identifier(name), info.GetQualifiedName().Name()));
	info.internal = false;
	return entries.insert_or_assign(name, make_shared_ptr<IcebergSchemaEntry>(catalog, info)).first->second;
}

} // namespace duckdb
