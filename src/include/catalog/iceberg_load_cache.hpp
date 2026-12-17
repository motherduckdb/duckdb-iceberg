#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/thread_annotation.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "rest_catalog/objects/load_view_result.hpp"

namespace duckdb {

class ClientContext;
class IcebergLoadTableResponse;

//! A catalog caches table and view responses separately. A table lookup can return 404 for a valid view.
template <class RESPONSE>
class IcebergLoadCache {
	using Key = string;
	using Response = shared_ptr<const RESPONSE>;

	struct Entry {
		//! The timestamp until when this entry is valid
		timestamp_ms_t expires_at;
		//! The payload of the cache entry
		Response result;
		string etag;
	};

public:
	//! Caller-owned state controlling whether a fetched result can enter the cache.
	//! The cache must outlive this state, which is kept separate from worker requests.
	class Publication {
	public:
		~Publication() {
			annotated_lock_guard<annotated_mutex> guard(cache.lock);
			if (IsCurrent()) {
				cache.pending.erase(key);
			}
		}

		bool TryPublish(Response result, string etag = {}) {
			annotated_lock_guard<annotated_mutex> guard(cache.lock);
			if (!IsCurrent()) {
				return false;
			}
			cache.Store(key, std::move(result), std::move(etag));
			return true;
		}

		//! An expired response may still be revalidated with its ETag.
		Response cached_result;
		string etag;

	private:
		friend class IcebergLoadCache;
		Publication(IcebergLoadCache &cache, const Key &key) : cache(cache), key(key) {
		}
		Publication(const Publication &) = delete;
		Publication &operator=(const Publication &) = delete;

		bool IsCurrent() const DUCKDB_REQUIRES(cache.lock) {
			auto it = cache.pending.find(key);
			return it != cache.pending.end() && it->second.get() == this;
		}

		IcebergLoadCache &cache;
		Key key;
	};

	explicit IcebergLoadCache(optional_idx &max_staleness) : max_staleness(max_staleness) {
	}

	//! Metadata parsing (including authoritative file I/O) never holds the catalog-wide lock.
	Response Lookup(ClientContext &context, const Key &key);

	//! Create publication state before fetching. A later fetch supersedes earlier loads for the same key.
	unique_ptr<Publication> BeginLoad(const Key &key) {
		auto load = unique_ptr<Publication>(new Publication(*this, key));
		annotated_lock_guard<annotated_mutex> guard(lock);
		auto it = entries.find(key);
		if (it != entries.end()) {
			load->cached_result = it->second.result;
			load->etag = it->second.etag;
		}
		pending[key] = load.get();
		return load;
	}

	//! Authoritative publication (e.g. staged creation) also invalidates outstanding fetches.
	void SetOrOverwrite(const Key &key, Response result) {
		annotated_lock_guard<annotated_mutex> guard(lock);
		Store(key, std::move(result), {});
	}

	void Invalidate(const Key &key) {
		SetOrOverwrite(key, nullptr);
	}

protected:
	annotated_mutex lock;
	unordered_map<Key, Entry> entries DUCKDB_GUARDED_BY(lock);
	unordered_map<Key, optional_ptr<Publication>> pending DUCKDB_GUARDED_BY(lock);

private:
	void Store(const Key &key, Response result, string etag) DUCKDB_REQUIRES(lock);
	const optional_idx &max_staleness;
};

using LoadTableCachePublication = IcebergLoadCache<IcebergLoadTableResponse>::Publication;
using LoadViewResultCache = IcebergLoadCache<rest_api_objects::LoadViewResult>;
using LoadViewCachePublication = LoadViewResultCache::Publication;

} // namespace duckdb
