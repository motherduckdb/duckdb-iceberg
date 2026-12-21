#pragma once

#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

//! The secret selected for one read, independent of immutable metadata and its cache lifetime.
struct IcebergFileSecret {
	IcebergFileSecret() = default;
	explicit IcebergFileSecret(string name, string cache_scope = "", string catalog = "")
	    : cache_scope(std::move(cache_scope)), catalog(std::move(catalog)),
	      value(name.empty() ? Value() : Value(std::move(name))) {
	}

	//! Non-secret attachment identity. Never includes credentials or their transaction-local names.
	string cache_scope;
	//! The catalog each read presents (OpenFileInfo::catalog), so the secrets scoped to it apply: the
	//! IcebergAttachOptions::secret_catalog of the table's catalog, empty when its secrets are global
	string catalog;

	void Apply(OpenFileInfo &file) const {
		if (!catalog.empty()) {
			file.catalog = Identifier(catalog);
		}
		if (value.IsNull()) {
			return;
		}
		if (!file.extended_info) {
			file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		}
		file.extended_info->options[ExtendedOpenFileInfo::SECRET_OPTION] = value;
	}

private:
	Value value;
};

} // namespace duckdb
