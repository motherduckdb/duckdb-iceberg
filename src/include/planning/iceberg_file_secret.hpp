#pragma once

#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

class ClientContext;
struct IcebergTable;

//! The secret selected for one read, independent of immutable metadata and its cache lifetime.
struct IcebergFileSecret {
	IcebergFileSecret() = default;
	explicit IcebergFileSecret(string name, string cache_scope = "", Identifier catalog = Identifier())
	    : cache_scope(std::move(cache_scope)), catalog(std::move(catalog)),
	      value(name.empty() ? Value() : Value(std::move(name))) {
	}

	//! A read of a table of an attached catalog: the files are opened for that catalog
	static IcebergFileSecret ForTable(ClientContext &context, const IcebergTable &table);

	//! Non-secret attachment identity. Never includes credentials or their transaction-local names.
	string cache_scope;
	//! The catalog the files are read for (see OpenFileInfo::catalog); empty for a read by path
	Identifier catalog;

	void Apply(OpenFileInfo &file) const {
		if (!catalog.empty()) {
			file.catalog = catalog;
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
