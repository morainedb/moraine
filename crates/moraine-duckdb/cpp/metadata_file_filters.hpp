#pragma once

#include "storage/ducklake_metadata_manager.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace moraine_duckdb {

//! One column's inclusive range, each side the text DuckLake writes its
//! statistics with. An unset side is unbounded.
struct MetadataColumnRange {
	uint64_t column_id = 0;
	bool has_lower = false;
	bool has_upper = false;
	//! The type the scan reads the column as, which the bounds are ordered in
	std::string column_type;
	std::string lower;
	std::string upper;
};

//! Converts file statistics to DuckDB's filter and runtime-bound types.
class MetadataFileFilters {
public:
	using Row = std::vector<duckdb::Value>;
	explicit MetadataFileFilters(const duckdb::FilterPushdownInfo *filters);
	std::vector<uint64_t> NeededColumns() const;
	//! An interval per column holding every value its filters can match, for
	//! the catalog to exclude files by. A filter this cannot read yields no
	//! range, so the column prunes nothing.
	std::vector<MetadataColumnRange> ColumnRanges() const;
	bool Matches(duckdb::ClientContext &context, const duckdb::unordered_map<duckdb::idx_t, Row> &statistics) const;
	duckdb::unordered_map<duckdb::idx_t, duckdb::DuckLakeFileColumnStats>
	RuntimeBounds(const duckdb::unordered_map<duckdb::idx_t, Row> &statistics) const;
	void Order(duckdb::vector<duckdb::DuckLakeFileListEntry> &files) const;

private:
	const duckdb::FilterPushdownInfo *filters;
	duckdb::set<duckdb::idx_t> columns;
	duckdb::vector<duckdb::DuckLakeFileListOrder> ordering;
};

} // namespace moraine_duckdb
