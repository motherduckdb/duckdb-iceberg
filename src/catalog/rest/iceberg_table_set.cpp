#include "catalog/rest/iceberg_table_set.hpp"
#include "catalog/rest/iceberg_view_entry.hpp"

#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/common/enums/http_status_code.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/planner/expression_binder/table_function_binder.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/common/deque.hpp"

#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "common/iceberg_constants.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_request_executor.hpp"
#include "catalog/rest/iceberg_table_prefetch.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/storage/authorization/sigv4.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/storage/authorization/oauth2.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "core/metadata/partition/iceberg_partition_spec.hpp"
#include "catalog/rest/transaction/iceberg_transaction_update.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

IcebergTableSet::IcebergTableSet(IcebergSchemaEntry &schema) : schema(schema), catalog(schema.ParentCatalog()) {
}

static bool SameColumns(const IcebergTable &a, const IcebergTable &b) {
	if (a.schema_versions.empty() || b.schema_versions.empty()) {
		return a.schema_versions.empty() && b.schema_versions.empty();
	}
	auto &left = a.GetMetadata();
	auto &right = b.GetMetadata();
	return left.table_uuid == right.table_uuid && left.iceberg_version == right.iceberg_version &&
	       left.GetLatestSchema().Equals(right.GetLatestSchema());
}

bool IcebergTableSet::FillEntry(ClientContext &context, const shared_ptr<IcebergTable> &table, bool force) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	if (!force) {
		if (auto cached = ic.table_request_cache.Lookup(context, table->GetTableKey())) {
			table->InitializeFromCatalogResponse(context, std::move(cached));
			return true;
		}
	}
	auto prefetch = IcebergTransaction::Get(context, catalog).TryGetTablePrefetch();
	IcebergLoadTableResult result;
	unique_ptr<LoadTableCachePublication> publication;
	if (force || !prefetch || !prefetch->TryTakeResult(table->GetTableKey(), result, publication)) {
		publication = ic.table_request_cache.BeginLoad(table->GetTableKey());
		result = IRCAPI::GetTable(context, ic, schema, table->name, publication.get());
	}
	bool changed = false;
	auto found = ApplyLoadResult(context, table, std::move(result), *publication, changed);
	if (changed) {
		ic.IncrementCatalogVersion();
	}
	return found;
}

bool IcebergTableSet::ApplyLoadResult(ClientContext &context, const shared_ptr<IcebergTable> &table,
                                      IcebergLoadTableResult get_table_result, LoadTableCachePublication &publication,
                                      bool &changed) {
	if (get_table_result.error_) {
		if (get_table_result.status_ == HTTPStatusCode::NotFound_404) {
			// Glue returns 404 when a table is not an Iceberg Table with the error message
			// "input table is not an iceberg table" of type "NoSuchIcebergTableException"
			// Otherwise the error is a standard 404, we return false and duckdb will return
			// that the table does not exist.
			// see test/sql/cloud/test_glue_catalog_with_other_tables.test for testing
			if (get_table_result.error_->_error.type != "NoSuchIcebergTableException") {
				annotated_lock_guard<annotated_mutex> guard(entry_lock);
				if (publication.TryPublish(nullptr, {})) {
					changed |= UpdateEntry(table->name, CatalogType::TABLE_ENTRY, nullptr);
				}
				return false;
			}
		}
		// surface all other errror messages. Not found will be returned as a catalog exception
		// User should not if they do not have permission or if they are not authorized (or 500)
		throw HTTPException(
		    StringUtil::Format("GetTableInformation endpoint returned response code %s with message \"%s\"",
		                       EnumUtil::ToString(get_table_result.status_), get_table_result.error_->_error.message));
	}
	table->InitializeFromCatalogResponse(context, get_table_result.result_);
	annotated_lock_guard<annotated_mutex> guard(entry_lock);
	if (publication.TryPublish(std::move(get_table_result.result_), std::move(get_table_result.etag))) {
		changed |= UpdateEntry(table->name, CatalogType::TABLE_ENTRY, TableEntry(table));
	} else {
		// A rejected result must not become the local table's cache identity.
		table->initialization_source = nullptr;
	}
	return true;
}

namespace {

class ListedIcebergView : public ViewCatalogEntry {
public:
	using ViewCatalogEntry::ViewCatalogEntry;
};

// COPY and EXPORT request GetInfo() on the entry returned by a scan. Only transaction-local
// placeholders can keep the context needed to resolve the definition at that point.
class LazyIcebergViewEntry : public ViewCatalogEntry {
public:
	LazyIcebergViewEntry(ClientContext &context, IcebergSchemaEntry &schema, CreateViewInfo &info)
	    : ViewCatalogEntry(schema.ParentCatalog(), schema, info), context(context) {
	}

	unique_ptr<CreateInfo> GetInfo() const override {
		return Resolve().GetInfo();
	}

	const SelectStatement &GetQuery() override {
		return Resolve().GetQuery();
	}

	string ToSQL() const override {
		return {};
	}

private:
	ViewCatalogEntry &Resolve() const {
		auto entry = schema.Cast<IcebergSchemaEntry>().tables.GetViewEntry(context, name.GetIdentifierName());
		if (!entry) {
			throw CatalogException("Iceberg view '%s' does not exist", name);
		}
		return entry->Cast<ViewCatalogEntry>();
	}

	ClientContext &context;
};

shared_ptr<ViewCatalogEntry> MakeLazyView(ClientContext &context, IcebergSchemaEntry &schema, const string &name) {
	CreateViewInfo info(schema, Identifier(name));
	info.names.emplace_back("__");
	info.types.push_back(LogicalType::UNKNOWN);
	return make_shared_ptr<LazyIcebergViewEntry>(context, schema, info);
}

IcebergListTablesResult ListEntries(ClientContext &context, IcebergRequestExecutor &executor,
                                    IcebergSchemaEntry &schema, CatalogType type, bool explicit_lookup) {
	if (type == CatalogType::TABLE_ENTRY) {
		auto result = executor.Schedule(IcebergListTablesRequest(schema.namespace_items, !explicit_lookup));
		return executor.WaitAndTakeResult(*result);
	}
	auto result = executor.Schedule(IcebergListViewsRequest(schema.namespace_items));
	try {
		return executor.WaitAndTakeResult(*result);
	} catch (std::exception &ex) {
		context.InterruptCheck();
		ErrorData error(ex);
		if (explicit_lookup || (error.Type() != ExceptionType::HTTP && error.Type() != ExceptionType::IO)) {
			throw;
		}
		DUCKDB_LOG_WARNING(context, "Could not list Iceberg views in '%s': %s", schema.name, error.RawMessage());
		return nullopt;
	}
}

template <class SCHEDULE>
bool LoadEntries(ClientContext &context, IcebergRequestExecutor &executor,
                 const vector<rest_api_objects::TableIdentifier> &listing, SCHEDULE schedule) {
	auto &scheduler = TaskScheduler::GetScheduler(context);
	// Regular workers can also execute async tasks. NumberOfThreads includes the calling thread.
	const auto window = MinValue<idx_t>(8, scheduler.NumberOfThreads() + scheduler.NumberOfAsyncThreads());
	auto it = listing.begin();
	deque<decltype(schedule(executor, it->name))> pending;
	bool complete = true;
	for (auto &item : listing) {
		while (it != listing.end() && pending.size() < window) {
			context.InterruptCheck();
			pending.push_back(schedule(executor, it++->name));
		}
		// The task owns its result holder even if this window slot is released before task cleanup finishes.
		auto load = std::move(pending.front());
		pending.pop_front();
		try {
			load(item.name);
		} catch (std::exception &ex) {
			context.InterruptCheck();
			if (executor.HasError() || ErrorData(ex).Type() == ExceptionType::INTERRUPT) {
				throw;
			}
			complete = false;
			DUCKDB_LOG_WARNING(context, "Could not resolve Iceberg object '%s': %s", item.name, ex.what());
		}
	}
	// Wait for all requests so the refresh reports any worker errors. On failure the destructor cancels the rest.
	executor.Drain();
	return complete;
}

} // namespace

bool IcebergTableSet::Refresh(ClientContext &context, bool &changed, bool explicit_lookup) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	idx_t generation;
	{
		annotated_lock_guard<annotated_mutex> guard(entry_lock);
		generation = entry_changes;
	}
	auto refresh = [&](CatalogType type, auto schedule) {
		// The local executor drains on scope exit. Each task retains its result storage until it finishes.
		IcebergRequestExecutor executor(context, ic);
		auto listing =
		    ListEntries(context, executor, schema, type, explicit_lookup && type == CatalogType::TABLE_ENTRY);
		context.InterruptCheck();
		if (!listing) {
			return false;
		}
		{
			annotated_lock_guard<annotated_mutex> guard(entry_lock);
			if (generation != entry_changes) {
				return false;
			}
			changed |= ApplyListResult(type, listing);
			if (type == CatalogType::TABLE_ENTRY) {
				listing_state = ListingState::LISTED;
			}
		}
		return LoadEntries(context, executor, *listing, schedule);
	};
	auto schedule = [&](IcebergRequestExecutor &executor, const string &name) {
		auto key = IcebergTable::GetTableKey(ic, schema.namespace_items, name);
		auto publication = ic.table_request_cache.BeginLoad(key);
		auto result = executor.Schedule(IcebergLoadTableRequest(schema.namespace_items, name, publication.get()));
		return [&, result, publication = std::move(publication)](const string &table_name) {
			auto table = IcebergTable::CreatePlaceholder(ic, schema, table_name);
			ApplyLoadResult(context, table, executor.WaitAndTakeResult(*result), *publication, changed);
		};
	};
	bool complete = refresh(CatalogType::TABLE_ENTRY, schedule);
	if (!ic.supported_urls.count("GET /v1/{prefix}/namespaces/{namespace}/views") ||
	    !ic.supported_urls.count("GET /v1/{prefix}/namespaces/{namespace}/views/{view}")) {
		return complete;
	}
	auto schedule_view = [&](IcebergRequestExecutor &executor, const string &name) {
		auto key = IcebergTable::GetTableKey(ic, schema.namespace_items, name);
		auto publication = ic.view_request_cache.BeginLoad(key);
		auto result = executor.Schedule(IcebergLoadViewRequest(schema.namespace_items, name));
		return [&, result, publication = std::move(publication)](const string &name) {
			auto response = executor.WaitAndTakeResult(*result);
			auto view = LoadViewEntry(context, name, response);
			annotated_lock_guard<annotated_mutex> guard(entry_lock);
			if (generation != entry_changes) {
				complete = false;
			} else if (publication->TryPublish(response.result_)) {
				changed |= UpdateEntry(name, CatalogType::VIEW_ENTRY, std::move(view));
			}
		};
	};
	bool views_loaded = refresh(CatalogType::VIEW_ENTRY, schedule_view);
	return complete && views_loaded;
}

void IcebergTableSet::InvalidateEntry(CatalogEntry &entry) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	auto key = IcebergTable::GetTableKey(ic, schema.namespace_items, entry.name.GetIdentifierName());
	if (entry.type == CatalogType::TABLE_ENTRY) {
		ic.table_request_cache.Invalidate(key);
	} else {
		ic.view_request_cache.Invalidate(key);
	}
}

void IcebergTableSet::Invalidate() {
	annotated_lock_guard<annotated_mutex> guard(entry_lock);
	for (auto &entry : entries) {
		InvalidateEntry(*entry.second);
	}
	++entry_changes;
}

void IcebergTableSet::SetView(const string &name, shared_ptr<ViewCatalogEntry> view) {
	annotated_lock_guard<annotated_mutex> guard(entry_lock);
	auto &ic = catalog.Cast<IcebergCatalog>();
	ic.view_request_cache.Invalidate(IcebergTable::GetTableKey(ic, schema.namespace_items, name));
	UpdateEntry(name, CatalogType::VIEW_ENTRY, std::move(view));
	++entry_changes;
}

bool IcebergTableSet::UpdateEntry(const string &name, CatalogType type, shared_ptr<CatalogEntry> entry) {
	auto it = entries.find(name);
	if (!entry) {
		// A table lookup can return 404 for a name that belongs to a view.
		if (it == entries.end() || it->second->type != type) {
			return false;
		}
		entries.erase(it);
		return true;
	}
	D_ASSERT(entry->type == type);
	bool changed = true;
	if (it != entries.end()) {
		auto &previous = *it->second;
		if (previous.type != type) {
			InvalidateEntry(previous);
		} else if (type == CatalogType::TABLE_ENTRY) {
			changed = !SameColumns(previous.Cast<IcebergTableSchemaVersion>().table_info,
			                       entry->Cast<IcebergTableSchemaVersion>().table_info);
		} else {
			auto left = previous.Cast<ViewCatalogEntry>().GetColumnInfo();
			auto right = entry->Cast<ViewCatalogEntry>().GetColumnInfo();
			changed = !left || !right || left->names != right->names || left->types != right->types;
		}
	}
	entries[name] = std::move(entry);
	return changed;
}

shared_ptr<CatalogEntry> IcebergTableSet::TableEntry(const shared_ptr<IcebergTable> &table) const {
	// The schema version belongs to the table. Keep its owner alive for as long as a scan references it.
	return shared_ptr<CatalogEntry>(table, &GetScanEntry(*table));
}

CatalogEntry &IcebergTableSet::GetScanEntry(IcebergTable &table_info) const {
	if (!table_info.schema_versions.empty()) {
		// Surface resolved columns, including comments, instead of a listing placeholder.
		auto resolved = table_info.GetLatestSchema();
		if (resolved) {
			D_ASSERT(&resolved->Cast<IcebergTableSchemaVersion>().table_info == &table_info);
			return *resolved;
		}
	}
	return GetOrCreateDummy(table_info);
}

IcebergTableSchemaVersion &IcebergTableSet::GetOrCreateDummy(IcebergTable &table_info) const {
	if (table_info.dummy_entry) {
		return *table_info.dummy_entry;
	}
	// create a table entry with fake schema data to avoid calling the LoadTableInformation endpoint for every
	// table while listing schemas
	CreateTableInfo info(schema, Identifier(table_info.name));
	vector<ColumnDefinition> columns;
	auto col = ColumnDefinition(Identifier("__"), LogicalType::UNKNOWN);
	columns.push_back(std::move(col));
	info.columns = ColumnList(std::move(columns));
	auto table_entry = make_uniq<IcebergTableSchemaVersion>(table_info, catalog, schema, info, optional_idx());
	if (!table_entry->internal) {
		table_entry->internal = schema.internal;
	}
	auto result = table_entry.get();
	if (result->name.empty()) {
		throw InternalException("IcebergTableSet::CreateEntry called with empty name");
	}
	table_info.dummy_entry = std::move(table_entry);
	return *table_info.dummy_entry;
}

void IcebergTableSet::Scan(ClientContext &context, CatalogType type,
                           const std::function<void(CatalogEntry &)> &callback) {
	auto &transaction = IcebergTransaction::Get(context, catalog);
	auto &ic = catalog.Cast<IcebergCatalog>();
	const bool eager = ic.attach_options.table_resolution == IcebergTableResolution::EAGER;
	// duckdb_columns() requests TABLE_ENTRY for both tables and views. Lazy listings avoid loading view definitions.
	const bool views_only = type == CatalogType::VIEW_ENTRY;
	if (eager) {
		bool explicit_lookup = transaction.looked_up_entries.count(schema.name.GetIdentifierName()) != 0;
		bool needs_listing;
		{
			annotated_lock_guard<annotated_mutex> guard(entry_lock);
			needs_listing = listing_state == ListingState::INTERRUPTED ||
			                (explicit_lookup && listing_state == ListingState::UNLISTED);
		}
		if (needs_listing) {
			try {
				bool changed = false;
				Refresh(context, changed, explicit_lookup);
				if (changed) {
					ic.IncrementCatalogVersion();
				}
			} catch (...) {
				annotated_lock_guard<annotated_mutex> guard(entry_lock);
				listing_state = context.IsInterrupted() ? ListingState::INTERRUPTED : ListingState::UNLISTED;
				throw;
			}
		}
	}
	vector<reference<CatalogEntry>> visible;
	{
		annotated_lock_guard<annotated_mutex> guard(entry_lock);
		if (!eager && !views_only) {
			LoadEntriesInternal(context, CatalogType::TABLE_ENTRY);
		}
		const bool include_views = eager || LoadEntriesInternal(context, CatalogType::VIEW_ENTRY, views_only);
		for (auto &item : entries) {
			auto &entry = *item.second;
			auto id = IcebergTable::GetTableKey(ic, schema.namespace_items, item.first);
			auto table = transaction.GetLatestTableState(id);
			if (transaction.views.count(id)) {
				continue;
			}
			if (entry.type == CatalogType::VIEW_ENTRY) {
				if (!include_views || transaction.deleted_views.count(id) || (table && table->IsAlive())) {
					continue;
				}
			} else if (views_only || table) {
				continue;
			}
			auto &pinned = transaction.scanned_entries[id];
			if (!pinned) {
				pinned = item.second;
				if (entry.type == CatalogType::VIEW_ENTRY) {
					if (dynamic_cast<ListedIcebergView *>(&entry) ||
					    (!eager && !ic.view_request_cache.Lookup(context, id))) {
						pinned = MakeLazyView(context, schema, item.first);
					}
				}
			}
			if (!views_only || pinned->type == CatalogType::VIEW_ENTRY) {
				visible.emplace_back(*pinned);
			}
		}
		// Local ALTERs and transaction-pinned schemas take precedence over the listing.
		// Tables created (or renamed to) within this transaction are only known to the transaction state.
		// A rename target is a fresh copy without transaction_data, so HasTransactionUpdates() would skip it.
		if (!views_only) {
			for (auto &item : transaction.current_table_data) {
				if (item.second.IsAlive() && &item.second.GetInfo().schema == &schema) {
					visible.emplace_back(GetScanEntry(item.second.GetInfo()));
				}
			}
		}
	}
	for (auto &view : transaction.views) {
		if (&view.second->ParentSchema() == &schema &&
		    (!transaction.deleted_views.count(view.first) || transaction.created_views.count(view.first))) {
			visible.emplace_back(*view.second);
		}
	}
	// Binding a view can look up other catalog entries. Invoke callbacks without holding entry_lock.
	for (auto &entry : visible) {
		callback(entry.get());
	}
}

void IcebergTableSet::ScanTables(ClientContext &context, const std::function<void(IcebergTable &)> &callback) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	auto listing = IRCAPI::GetTables(context, ic, schema);
	if (listing) {
		for (auto &item : *listing) {
			auto table = IcebergTable::CreatePlaceholder(ic, schema, item.name);
			if (FillEntry(context, table)) {
				callback(*table);
			}
		}
	}
}

void IcebergTableSet::DropEntry(ClientContext &context, DropInfo &info, bool delete_entry) {
	auto table_name = info.GetQualifiedName().Name();
	if (delete_entry) {
		annotated_lock_guard<annotated_mutex> lock(entry_lock);
		++entry_changes;
		UpdateEntry(table_name.GetIdentifierName(), CatalogType::TABLE_ENTRY, nullptr);
		return;
	}

	// A transaction can see a table even if a newer request prevented it from updating the catalog metadata cache.
	auto &transaction = IcebergTransaction::Get(context, catalog);
	auto state = transaction.GetLatestTableState(IcebergTable::GetTableKey(
	    catalog.Cast<IcebergCatalog>(), schema.namespace_items, table_name.GetIdentifierName()));
	if (!state || !state->IsAlive()) {
		if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
			return;
		}
		throw CatalogException("Table %s does not exist", table_name);
	}
	if (info.cascade) {
		throw NotImplementedException("DROP TABLE <table_name> CASCADE is not supported for Iceberg tables currently");
	}

	// Add the table to the transaction's deleted tables.
	auto &table = transaction.DeleteTable(state->GetInfo());
	//! FIXME: Schema versions point back to their IcebergTable and must be reinitialized after the copy.
	table.InitSchemaVersions();
}

void IcebergTableSet::RenameEntry(const string &name, const string &new_name, IcebergTable &&new_table) {
	annotated_lock_guard<annotated_mutex> lock(entry_lock);
	++entry_changes;
	UpdateEntry(name, CatalogType::TABLE_ENTRY, nullptr);
	auto table = make_shared_ptr<IcebergTable>(std::move(new_table));
	// The moved schema versions still point at the moved-from table, which the committing transaction frees.
	table->InitSchemaVersions();
	UpdateEntry(new_name, CatalogType::TABLE_ENTRY, TableEntry(table));
}

void IcebergTableSet::PublishCommitted(const IcebergTable &table) {
	auto copy = make_shared_ptr<IcebergTable>(table.Copy());
	copy->CreateSchemaVersion(copy->GetMetadata().GetLatestSchema());
	annotated_lock_guard<annotated_mutex> guard(entry_lock);
	catalog.Cast<IcebergCatalog>().table_request_cache.Invalidate(table.GetTableKey());
	if (!entries.count(table.name)) {
		++entry_changes;
	}
	UpdateEntry(table.name, CatalogType::TABLE_ENTRY, TableEntry(copy));
}

bool IcebergTableSet::LoadEntriesInternal(ClientContext &context, CatalogType type, bool views_only) {
	auto &transaction = IcebergTransaction::Get(context, catalog);
	const bool views = type == CatalogType::VIEW_ENTRY;
	auto &listed = views ? transaction.listed_view_schemas : transaction.listed_table_schemas;
	const auto &key = schema.name.GetIdentifierName();
	auto previous = listed.find(key);
	if (previous != listed.end()) {
		return previous->second;
	}
	auto &ic = catalog.Cast<IcebergCatalog>();
	if (views && !ic.supported_urls.count("GET /v1/{prefix}/namespaces/{namespace}/views")) {
		return false;
	}
	IcebergRequestExecutor executor(context, ic);
	auto listing = ListEntries(context, executor, schema, type,
	                           views ? views_only : transaction.looked_up_entries.count(key) != 0);
	context.InterruptCheck();
	if (!listing) {
		// Explicit table scans must retry and report permission errors. A refused view listing
		// hides the shared entries only in this transaction.
		if (views) {
			listed.emplace(key, false);
		}
		return false;
	}
	ApplyListResult(type, listing);
	listed.emplace(key, true);
	return true;
}

bool IcebergTableSet::ApplyListResult(CatalogType type, const IcebergListTablesResult &listing) {
	auto &ic = catalog.Cast<IcebergCatalog>();
	bool changed = false;
	unordered_set<string> listed;
	for (auto &item : *listing) {
		if (item.name.empty()) {
			throw InvalidConfigurationException("Iceberg catalog returned an empty %s name",
			                                    type == CatalogType::TABLE_ENTRY ? "table" : "view");
		}
		listed.insert(item.name);
		auto existing = entries.find(item.name);
		if (existing != entries.end() && existing->second->type == type) {
			continue;
		}
		if (type == CatalogType::TABLE_ENTRY) {
			UpdateEntry(item.name, type, TableEntry(IcebergTable::CreatePlaceholder(ic, schema, item.name)));
		} else {
			CreateViewInfo info(schema, Identifier(item.name));
			UpdateEntry(item.name, type, make_shared_ptr<ListedIcebergView>(catalog, schema, info));
		}
		changed = true;
	}
	// 'entries' outlives the transaction, so drop the names the listing no longer reports.
	// Tables created in this transaction live on the transaction, not here, so they are safe.
	for (auto it = entries.begin(); it != entries.end();) {
		if (it->second->type == type && !listed.count(it->first)) {
			if (type == CatalogType::TABLE_ENTRY) {
				ic.table_request_cache.RemoveFromListing(
				    IcebergTable::GetTableKey(ic, schema.namespace_items, it->first));
			} else {
				InvalidateEntry(*it->second);
			}
			it = entries.erase(it);
			changed = true;
		} else {
			++it;
		}
	}
	return changed;
}

static Value ParseTableProperty(TableFunctionBinder &binder, ClientContext &context, const ParsedExpression &expr_ref,
                                const string &property_name, const LogicalType &type) {
	auto expr = expr_ref.Copy();
	auto bound_expr = binder.Bind(expr);
	if (bound_expr->HasParameter()) {
		throw ParameterNotResolvedException();
	}

	auto val = ExpressionExecutor::EvaluateScalar(context, *bound_expr, true);
	if (val.IsNull()) {
		throw BinderException("NULL is not supported as a valid option for '%s'", property_name);
	}
	auto casted_val = val.DefaultTryCastAs(type, nullptr, true);
	if (!casted_val) {
		throw InvalidInputException("Can't cast '%s' property (%s) to %s", property_name, val.ToString(),
		                            type.ToString());
	}
	return std::move(*casted_val);
}

IcebergTable &IcebergTableSet::CreateNewEntry(ClientContext &context, IcebergCatalog &catalog,
                                              IcebergSchemaEntry &schema, CreateTableInfo &info) {
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);

	auto binder = Binder::CreateBinder(context);
	TableFunctionBinder property_binder(*binder, context, "format-version");

	optional_idx iceberg_version;
	case_insensitive_map_t<Value> table_properties;
	// format version must be verified
	auto format_version_it = info.options.find("format-version");
	if (format_version_it != info.options.end()) {
		iceberg_version = ParseTableProperty(property_binder, context, *format_version_it->second, "format-version",
		                                     LogicalType::INTEGER)
		                      .GetValue<int32_t>();
		if (iceberg_version.GetIndex() < 1) {
			throw InvalidInputException("The lowest supported iceberg version is 1!");
		}
		if (iceberg_version.GetIndex() > MAX_ICEBERG_FORMAT_VERSION) {
			throw InvalidInputException("The highest supported iceberg version is %d!", MAX_ICEBERG_FORMAT_VERSION);
		}
	} else {
		Value default_version_value;
		if (context.TryGetCurrentSetting(DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE, default_version_value)) {
			iceberg_version = default_version_value.GetValue<uint64_t>();
		} else {
			iceberg_version = DEFAULT_ICEBERG_FORMAT_VERSION;
		}
	}

	string location;
	auto location_it = info.options.find("location");
	if (location_it != info.options.end()) {
		location = ParseTableProperty(property_binder, context, *location_it->second, "location", LogicalType::VARCHAR)
		               .GetValue<string>();
	}
	if (location.empty() && catalog.attach_options.default_table_location_from_namespace) {
		schema.LoadProperties(context);
		auto ns_location_it = schema.schema_info.properties.find("location");
		if (ns_location_it != schema.schema_info.properties.end() && !ns_location_it->second.empty()) {
			location = ns_location_it->second;
			StringUtil::RTrim(location, "/");
			location += "/" + info.GetTableName().GetIdentifierName();
		}
	}

	IcebergTableMetadata bootstrap_metadata(IcebergTableMetadataSchemas {});
	bootstrap_metadata.iceberg_version = iceberg_version.GetIndex();
	int32_t last_column_id;

	auto new_schema = IcebergCreateTableRequest::CreateIcebergSchema(context, bootstrap_metadata, info.columns,
	                                                                 &info.constraints, last_column_id);
	new_schema->schema_id = 0;
	bootstrap_metadata.last_column_id = last_column_id;
	bootstrap_metadata.SetCurrentSchemaId(0);

	// Get Location
	if (!location.empty()) {
		bootstrap_metadata.location = location;
	}
	for (auto &option : info.options) {
		if (StringUtil::CIEquals(option.first, "format-version") || StringUtil::CIEquals(option.first, "location")) {
			continue;
		}
		IcebergTableMetadata::VerifyNotReservedProperty(option.first, "CREATE TABLE ... WITH");
		auto option_val =
		    ParseTableProperty(property_binder, context, *option.second, option.first, LogicalType::VARCHAR)
		        .GetValue<string>();
		bootstrap_metadata.table_properties.emplace(option.first, option_val);
	}
	// Explicitly enable shredding for new DuckDB tables, while preserving an explicit override.
	bootstrap_metadata.table_properties.emplace("write.parquet.shred-variants", "true");

	auto initial_partition_spec = IcebergTable::BuildPartitionSpec(info.partition_keys, *new_schema, 0, 1000);
	//! Sort order id 0 is reserved for the unsorted order, so a table created with SORTED BY starts at 1
	auto initial_sort_order_id = info.sort_keys.empty() ? UNSORTED_SORT_ORDER_ID : INITIAL_SORT_ORDER_ID;
	auto initial_sort_order = IcebergTable::BuildSortOrder(context, info.sort_keys, *new_schema, initial_sort_order_id);
	IcebergCreateTableRequest create_table_request(info.GetTableName().GetIdentifierName(), new_schema,
	                                               std::move(initial_partition_spec), std::move(initial_sort_order),
	                                               iceberg_version.GetIndex(), bootstrap_metadata.table_properties,
	                                               bootstrap_metadata.location);

	// Immediately create the table with stage_create = true to get metadata & data location(s)
	// transaction commit will either commit with data (OR) create the table with stage_create = false
	auto new_table_result = make_shared_ptr<const IcebergLoadTableResponse>(
	    IRCAPI::CommitNewTable(context, catalog, schema.namespace_items, create_table_request));

	auto key = IcebergTable::GetTableKey(catalog, schema.namespace_items, info.GetTableName().GetIdentifierName());
	if (!catalog.attach_options.stage_create_tables) {
		iceberg_transaction.TableCreatedInCatalog(key, schema.namespace_items, info.GetTableName().GetIdentifierName(),
		                                          new_table_result);
	}
	auto &alter_update = iceberg_transaction.GetOrCreateAlter();
	auto &table_info = alter_update.CreateTable(
	    key, IcebergTable(catalog, schema, info.GetTableName().GetIdentifierName(), std::move(new_table_result)));

	// if we stage created the table, we add an assert create
	auto &transaction_data = table_info.GetOrCreateTransactionData(iceberg_transaction);
	if (catalog.attach_options.stage_create_tables) {
		transaction_data.TableAddAssertCreate();
	}
	if (!catalog.attach_options.stage_create_tables && catalog.attach_options.skip_create_table_metadata_updates) {
		// The table was already created remotely (CommitNewTable above) and stages no per-table metadata
		// updates, so the TableAdd*/SetLatestTableState calls below are skipped. Creating a table still
		// changes the catalog, so mark it: otherwise local_catalog_version stays 0, the commit skips the
		// catalog-version bump, and the new table is never propagated to clients (the next statement
		// fails to resolve it).
		iceberg_transaction.MarkCatalogChanged();
		return table_info;
	}

	// other required updates to the table
	transaction_data.TableAssignUUID();
	transaction_data.TableAddUpradeFormatVersion();
	transaction_data.TableAddSchema(0);
	transaction_data.TableAddPartitionSpec();
	transaction_data.TableSetDefaultSpec();
	transaction_data.TableAddSortOrder();
	transaction_data.TableSetDefaultSortOrder();
	transaction_data.TableSetLocation();
	transaction_data.TableSetProperties(table_info.GetMetadata().table_properties);

	iceberg_transaction.SetLatestTableState(key, IcebergTableStatus::ALIVE);
	return table_info;
}

static bool EntryMissingFromListing(const optional<vector<rest_api_objects::TableIdentifier>> &listing,
                                    const string &name) {
	// A refused listing is not evidence that an entry is absent: retain the direct lookup.
	if (!listing) {
		return false;
	}
	for (auto &entry : *listing) {
		if (entry.name == name) {
			return false;
		}
	}
	return true;
}

optional_ptr<CatalogEntry> IcebergTableSet::GetEntry(ClientContext &context, const EntryLookupInfo &lookup) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	const auto &table_name = lookup.GetEntryName();
	// first check transaction entries
	const auto table_key = IcebergTable::GetTableKey(ic_catalog, schema.namespace_items, table_name);
	auto latest_state = iceberg_transaction.GetLatestTableState(table_key);

	auto at = lookup.GetAtClause();
	if (latest_state) {
		if (!latest_state->IsAlive()) {
			// If table has been deleted or is missing within the transaction, return null
			return nullptr;
		}
		auto &table_info = latest_state->GetInfo();
		if (table_info.schema_versions.empty()) {
			table_info.InitSchemaVersions();
		}
		return table_info.GetSchemaVersion(at);
	}

	// File replacement scans first probe the catalog. Some REST servers reject encoded
	// path separators before routing, so use the listing to rule out absent path names.
	// Listed entries and transaction-local tables still take precedence over files.
	if (table_name.find_first_of("/\\") != string::npos &&
	    EntryMissingFromListing(IRCAPI::GetTables(context, ic_catalog, schema), table_name)) {
		return nullptr;
	}
	auto new_version = IcebergTable::CreatePlaceholder(ic_catalog, schema, table_name);
	auto &table_info = *new_version;
	if (!FillEntry(context, new_version)) {
		//! The table doesn't exist in the catalog
		iceberg_transaction.SetLatestTableState(table_key, IcebergTableStatus::MISSING);
		return nullptr;
	}

	auto &state = iceberg_transaction.SetCatalogTableState(new_version);
	if (iceberg_transaction.StartedBefore(table_info.GetMetadata().last_updated_ms)) {
		state.GetOrCreateTransactionInfo(iceberg_transaction);
	}
	return state.GetInfo().GetSchemaVersion(at);
}

// ─── View operations ─────────────────────────────────────────────────────────

bool IcebergTableSet::TryGetLocalViewEntry(ClientContext &context, const string &view_name,
                                           optional_ptr<CatalogEntry> &entry) {
	entry = nullptr;
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	auto view_key = IcebergTable::GetTableKey(ic_catalog, schema.namespace_items, view_name);
	auto created_it = iceberg_transaction.created_views.find(view_key);
	// A staged replacement is visible after DROP/CREATE in the same transaction.
	if (created_it == iceberg_transaction.created_views.end() && iceberg_transaction.deleted_views.count(view_key)) {
		return true;
	}

	auto cached_it = iceberg_transaction.views.find(view_key);
	if (cached_it != iceberg_transaction.views.end()) {
		entry = cached_it->second.get();
		return true;
	}

	if (created_it != iceberg_transaction.created_views.end()) {
		auto view_entry = make_uniq<ViewCatalogEntry>(catalog, schema, *created_it->second);
		auto result = view_entry.get();
		iceberg_transaction.views.emplace(view_key, std::move(view_entry));
		entry = result;
		return true;
	}

	return false;
}

optional_ptr<CatalogEntry> IcebergTableSet::GetViewEntry(ClientContext &context, const string &view_name) {
	optional_ptr<CatalogEntry> entry;
	if (TryGetLocalViewEntry(context, view_name, entry)) {
		return entry;
	}
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	// Check if the view endpoint is supported
	if (ic_catalog.supported_urls.find("GET /v1/{prefix}/namespaces/{namespace}/views/{view}") ==
	    ic_catalog.supported_urls.end()) {
		return nullptr;
	}

	// Apply the same file-path probe handling as table lookup, after local view resolution.
	if (view_name.find_first_of("/\\") != string::npos &&
	    ic_catalog.supported_urls.count("GET /v1/{prefix}/namespaces/{namespace}/views") &&
	    EntryMissingFromListing(IRCAPI::GetViews(context, ic_catalog, schema), view_name)) {
		return nullptr;
	}

	auto key = IcebergTable::GetTableKey(ic_catalog, schema.namespace_items, view_name);
	auto &cache = ic_catalog.view_request_cache;
	IcebergLoadViewResult result;
	result.result_ = cache.Lookup(context, key);
	unique_ptr<LoadViewCachePublication> publication;
	if (!result.result_) {
		publication = cache.BeginLoad(key);
		result = IRCAPI::GetView(context, ic_catalog, schema, view_name);
	}
	auto view = LoadViewEntry(context, view_name, result);
	if (publication) {
		// Binding updates a view's column types. Keep that state local to the transaction.
		auto copy = view ? unique_ptr_cast<CatalogEntry, ViewCatalogEntry>(view->Copy(context)) : nullptr;
		annotated_lock_guard<annotated_mutex> guard(entry_lock);
		if (publication->TryPublish(std::move(result.result_))) {
			if (UpdateEntry(view_name, CatalogType::VIEW_ENTRY, std::move(view))) {
				ic_catalog.IncrementCatalogVersion();
			}
			view = std::move(copy);
		}
	}
	if (!view) {
		return nullptr;
	}
	auto &transaction = IcebergTransaction::Get(context, catalog);
	return transaction.views.emplace(key, std::move(view)).first->second.get();
}

unique_ptr<ViewCatalogEntry> IcebergTableSet::LoadViewEntry(ClientContext &context, const string &view_name,
                                                            const IcebergLoadViewResult &get_view_result) {
	if (get_view_result.error_) {
		if (get_view_result.status_ == HTTPStatusCode::NotFound_404) {
			// View legitimately does not exist in the catalog — let DuckDB report "View ... does not exist".
			return nullptr;
		}
		// 401 / 403 / 500 / etc. — surface the real error rather than silently masking it as "not found".
		throw HTTPException(StringUtil::Format("GetView endpoint returned response code %s with message \"%s\"",
		                                       EnumUtil::ToString(get_view_result.status_),
		                                       get_view_result.error_->_error.message));
	}
	auto &load_result = *get_view_result.result_;

	// Only DuckDB SQL representations are executable.
	string view_sql;
	optional_ptr<const rest_api_objects::ViewVersion> current_version;
	auto &metadata = load_result.metadata;
	// Find the current version
	for (auto &version : metadata.versions) {
		if (version.version_id != metadata.current_version_id) {
			continue;
		}
		current_version = &version;
		// Select the DuckDB representation from the current version.
		for (auto &repr : version.representations) {
			if (!repr.sqlview_representation) {
				continue;
			}
			if (repr.sqlview_representation->dialect == IcebergConstants::ViewDuckDBDialect) {
				view_sql = repr.sqlview_representation->sql;
				break;
			}
		}
		break;
	}

	unique_ptr<SelectStatement> view_query;
	string unsupported_reason;
	if (view_sql.empty()) {
		unsupported_reason = "no SQL representation with dialect 'duckdb'";
	} else if (current_version->default_catalog && Identifier(*current_version->default_catalog) != catalog.GetName()) {
		unsupported_reason = "a different default catalog is not supported";
	} else if (current_version->default_namespace.value != schema.namespace_items) {
		unsupported_reason = "a different default namespace is not supported";
	} else {
		Parser parser(context);
		try {
			parser.ParseQuery(view_sql);
		} catch (const ParserException &ex) {
			unsupported_reason = "its SQL dialect cannot be parsed by DuckDB";
			DUCKDB_LOG_WARNING(context, "View '%s' SQL could not be parsed by DuckDB: %s", view_name, ex.what());
		}
		if (unsupported_reason.empty()) {
			if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
				unsupported_reason = "its SQL representation must contain a single SELECT statement";
			} else {
				view_query = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
			}
		}
	}

	auto view_info = make_uniq<CreateViewInfo>(schema, Identifier(view_name));
	view_info->query = std::move(view_query);
	view_info->sql = view_sql;
	// The persisted schema owns the output names, including explicit CREATE VIEW aliases.
	if (current_version) {
		for (auto &view_schema : metadata.schemas) {
			if (!view_schema.object_1.schema_id || *view_schema.object_1.schema_id != current_version->schema_id) {
				continue;
			}
			try {
				for (auto &field : view_schema.struct_type.fields) {
					view_info->aliases.emplace_back(field->name);
					view_info->types.push_back(IcebergColumnDefinition::ParseStructField(*field)->type);
				}
			} catch (std::exception &ex) {
				ErrorData error(ex);
				if (error.Type() != ExceptionType::NOT_IMPLEMENTED &&
				    error.Type() != ExceptionType::INVALID_CONFIGURATION) {
					throw;
				}
				if (unsupported_reason.empty()) {
					unsupported_reason = error.RawMessage();
				}
				view_info->aliases.clear();
				view_info->types.clear();
			}
			break;
		}
	}

	if (!unsupported_reason.empty()) {
		return make_uniq<UnsupportedIcebergViewEntry>(catalog, schema, *view_info, unsupported_reason);
	}
	return make_uniq<IcebergViewEntry>(catalog, schema, *view_info);
}

} // namespace duckdb
