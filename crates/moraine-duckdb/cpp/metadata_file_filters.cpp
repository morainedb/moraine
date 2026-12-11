#include "metadata_file_filters.hpp"

#include "common/ducklake_types.hpp"
#include "storage/ducklake_stats.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

#include <algorithm>
#include <limits>

namespace moraine_duckdb {
namespace {

using Row = MetadataFileFilters::Row;
using Statistics = duckdb::unordered_map<duckdb::idx_t, Row>;

template <class T>
bool Read(const Row &row, size_t index, T &value) {
	if (index >= row.size() || row[index].IsNull()) {
		return false;
	}
	value = row[index].GetValue<T>();
	return true;
}

void CollectColumns(const duckdb::DuckLakeFilterNode &node, duckdb::set<duckdb::idx_t> &columns) {
	if (node.column_filter) {
		columns.insert(node.column_filter->column_field_index);
	}
	for (const auto &child : node.children) {
		CollectColumns(*child, columns);
	}
}

bool MatchesColumn(duckdb::ClientContext &context, const duckdb::ColumnFilterInfo &filter,
                   const Statistics &statistics) {
	auto entry = statistics.find(filter.column_field_index);
	if (entry == statistics.end() || (!duckdb::DuckLakeColumnStats::StatsFromBounds(filter.column_type) &&
	                                  filter.column_type.id() != duckdb::LogicalTypeId::VARCHAR &&
	                                  filter.column_type.id() != duckdb::LogicalTypeId::SQLNULL)) {
		return true;
	}
	const auto &row = entry->second;
	duckdb::DuckLakeColumnStats column(filter.column_type);
	column.has_num_values = Read(row, 4, column.num_values);
	column.has_null_count = Read(row, 5, column.null_count);
	// Old writers used zero counts when no counts were available.
	if (column.num_values == 0 && column.null_count == 0) {
		column.has_num_values = false;
		column.has_null_count = false;
	}
	// Stored value_count excludes nulls; DuckDB's num_values includes them.
	if (column.has_num_values && column.has_null_count &&
	    column.num_values <= std::numeric_limits<duckdb::idx_t>::max() - column.null_count) {
		column.num_values += column.null_count;
	} else {
		column.has_num_values = false;
	}
	column.has_min = Read(row, 6, column.min);
	column.has_max = Read(row, 7, column.max);
	column.has_contains_nan = Read(row, 8, column.contains_nan);
	Read(row, 10, column.min_is_exact);
	Read(row, 11, column.max_is_exact);
	auto stats = column.ToStats();
	if (!stats) {
		return true;
	}
	auto result = filter.table_filter->CheckStatistics(context, *stats);
	return result != duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE &&
	       result != duckdb::FilterPropagateResult::FILTER_FALSE_OR_NULL;
}

bool MatchesNode(duckdb::ClientContext &context, const duckdb::DuckLakeFilterNode &node, const Statistics &statistics) {
	switch (node.type) {
	case duckdb::DuckLakeFilterNodeType::COLUMN_FILTER:
		return MatchesColumn(context, *node.column_filter, statistics);
	case duckdb::DuckLakeFilterNodeType::MATCH_NONE:
		return false;
	case duckdb::DuckLakeFilterNodeType::CONJUNCTION_AND:
		return std::all_of(node.children.begin(), node.children.end(),
		                   [&](const auto &child) { return MatchesNode(context, *child, statistics); });
	case duckdb::DuckLakeFilterNodeType::CONJUNCTION_OR:
		return std::any_of(node.children.begin(), node.children.end(),
		                   [&](const auto &child) { return MatchesNode(context, *child, statistics); });
	default:
		return true;
	}
}

//! The interval holding every value a filter can match. `matches` false is
//! the empty interval, which an OR starts from; an unset side is unbounded.
struct ValueRange {
	bool matches = true;
	bool has_lower = false;
	bool has_upper = false;
	duckdb::Value lower;
	duckdb::Value upper;

	static ValueRange None() {
		ValueRange range;
		range.matches = false;
		return range;
	}
};

//! Every value both intervals hold.
ValueRange Intersect(const ValueRange &left, const ValueRange &right) {
	if (!left.matches || !right.matches) {
		return ValueRange::None();
	}
	auto result = left;
	if (right.has_lower && (!result.has_lower || result.lower < right.lower)) {
		result.has_lower = true;
		result.lower = right.lower;
	}
	if (right.has_upper && (!result.has_upper || right.upper < result.upper)) {
		result.has_upper = true;
		result.upper = right.upper;
	}
	return result;
}

//! The smallest interval holding both, which is wider than their union
//! where they do not meet - a range only has to hold what may match.
ValueRange Union(const ValueRange &left, const ValueRange &right) {
	if (!left.matches) {
		return right;
	}
	if (!right.matches) {
		return left;
	}
	ValueRange result;
	if (left.has_lower && right.has_lower) {
		result.has_lower = true;
		result.lower = left.lower < right.lower ? left.lower : right.lower;
	}
	if (left.has_upper && right.has_upper) {
		result.has_upper = true;
		result.upper = left.upper < right.upper ? right.upper : left.upper;
	}
	return result;
}

//! The values one comparison against `constant` can match. A comparison
//! the bounds cannot express holds every value.
ValueRange RangeFromComparison(duckdb::ExpressionType comparison, const duckdb::Value &constant,
                               const duckdb::LogicalType &type) {
	ValueRange range;
	if (constant.IsNull()) {
		return range;
	}
	// NaN orders above every float, and a file's recorded bounds do not show
	// it, so a floating comparison bounds nothing.
	if (type.IsFloating()) {
		return range;
	}
	auto cast = constant.DefaultTryCastAs(type);
	if (!cast || cast->IsNull()) {
		return range;
	}
	switch (comparison) {
	case duckdb::ExpressionType::COMPARE_EQUAL:
		range.has_lower = range.has_upper = true;
		range.lower = range.upper = *cast;
		return range;
	case duckdb::ExpressionType::COMPARE_GREATERTHAN:
	case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		range.has_lower = true;
		range.lower = *cast;
		return range;
	case duckdb::ExpressionType::COMPARE_LESSTHAN:
	case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
		range.has_upper = true;
		range.upper = *cast;
		return range;
	default:
		return range;
	}
}

ValueRange RangeFromExpression(const duckdb::Expression &expr, const duckdb::LogicalType &type);

//! `x IN (...)` matches one of its constants, so its range spans them. A
//! child that is not a constant leaves the column unbounded.
ValueRange RangeFromIn(const duckdb::BoundOperatorExpression &expr, const duckdb::LogicalType &type) {
	const auto &children = expr.GetChildren();
	if (children.size() < 2 || !duckdb::ExpressionFilter::IsSimpleFilterColumnRef(*children[0])) {
		return ValueRange();
	}
	auto range = ValueRange::None();
	for (duckdb::idx_t i = 1; i < children.size(); i++) {
		const auto &child = *children[i];
		if (child.GetExpressionClass() != duckdb::ExpressionClass::BOUND_CONSTANT) {
			return ValueRange();
		}
		range = Union(range, RangeFromComparison(duckdb::ExpressionType::COMPARE_EQUAL,
		                                         child.Cast<duckdb::BoundConstantExpression>().GetValue(), type));
	}
	return range;
}

ValueRange RangeFromExpression(const duckdb::Expression &expr, const duckdb::LogicalType &type) {
	if (duckdb::BoundComparisonExpression::IsComparison(expr)) {
		auto &comparison = expr.Cast<duckdb::BoundFunctionExpression>();
		duckdb::ExpressionType comparison_type;
		auto constant = duckdb::ExpressionFilter::TryGetColumnConstantComparison(comparison, comparison_type);
		return constant ? RangeFromComparison(comparison_type, constant->GetValue(), type) : ValueRange();
	}
	switch (expr.GetExpressionClass()) {
	case duckdb::ExpressionClass::BOUND_OPERATOR: {
		// A null check matches rows no bound stands for, so only IN bounds.
		auto &op_expr = expr.Cast<duckdb::BoundOperatorExpression>();
		return expr.GetExpressionType() == duckdb::ExpressionType::COMPARE_IN ? RangeFromIn(op_expr, type)
		                                                                      : ValueRange();
	}
	case duckdb::ExpressionClass::BOUND_CONJUNCTION: {
		auto &conjunction = expr.Cast<duckdb::BoundConjunctionExpression>();
		const bool all = expr.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_AND;
		auto range = all ? ValueRange() : ValueRange::None();
		for (const auto &child : conjunction.GetChildren()) {
			auto child_range = RangeFromExpression(*child, type);
			range = all ? Intersect(range, child_range) : Union(range, child_range);
		}
		return range;
	}
	case duckdb::ExpressionClass::BOUND_FUNCTION: {
		auto optional_child = duckdb::ExpressionFilter::GetOptionalFilterChild(expr);
		return optional_child ? RangeFromExpression(*optional_child, type) : ValueRange();
	}
	default:
		return ValueRange();
	}
}

} // namespace

MetadataFileFilters::MetadataFileFilters(const duckdb::FilterPushdownInfo *filters_p) : filters(filters_p) {
	if (!filters) {
		return;
	}
	for (const auto &entry : filters->column_filters) {
		const auto &column = entry.second;
		columns.insert(column.column_field_index);
		auto dynamic = duckdb::ExpressionFilter::GetOptionalDynamicFilterData(*column.table_filter);
		if (dynamic && ordering.empty()) {
			duckdb::annotated_shared_lock<duckdb::annotated_shared_mutex> lock(dynamic->lock);
			auto comparison = dynamic->comparison_type;
			bool high = comparison == duckdb::ExpressionType::COMPARE_GREATERTHAN ||
			            comparison == duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
			bool low = comparison == duckdb::ExpressionType::COMPARE_LESSTHAN ||
			           comparison == duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO;
			if (high || low) {
				ordering.push_back({column.column_field_index, high, high, column.column_type});
			}
		}
	}
	for (const auto &tree : filters->filter_trees) {
		CollectColumns(*tree.root, columns);
	}
	for (auto column : filters->runtime_filter_columns) {
		columns.insert(column);
	}
	for (const auto &order : filters->file_order) {
		columns.insert(order.column_field_index);
		ordering.push_back(order);
	}
}

std::vector<uint64_t> MetadataFileFilters::NeededColumns() const {
	return {columns.begin(), columns.end()};
}

std::vector<MetadataColumnRange> MetadataFileFilters::ColumnRanges() const {
	std::vector<MetadataColumnRange> ranges;
	if (!filters) {
		return ranges;
	}
	// The filter trees hold alongside these, so leaving them out only
	// widens what a column bounds. Ordered by field index so the ranges a
	// scan pushes down do not depend on hash iteration order.
	for (auto column : columns) {
		auto entry = filters->column_filters.find(column);
		if (entry == filters->column_filters.end() || !entry->second.table_filter ||
		    !entry->second.table_filter->expr) {
			continue;
		}
		const auto &filter = entry->second;
		auto range = RangeFromExpression(*filter.table_filter->expr, filter.column_type);
		// An empty interval is one no row satisfies, which the per-file
		// check already resolves; the bounds carry no way to say it.
		if (!range.matches || (!range.has_lower && !range.has_upper)) {
			continue;
		}
		MetadataColumnRange pushed;
		pushed.column_id = filter.column_field_index;
		pushed.has_lower = range.has_lower;
		pushed.has_upper = range.has_upper;
		// The catalog records a column's type under DuckLake's own name for
		// it, which is what the bound entries are keyed under.
		pushed.column_type = duckdb::DuckLakeTypes::ToString(filter.column_type);
		if (range.has_lower) {
			pushed.lower = range.lower.ToString();
		}
		if (range.has_upper) {
			pushed.upper = range.upper.ToString();
		}
		ranges.push_back(std::move(pushed));
	}
	return ranges;
}

bool MetadataFileFilters::Matches(duckdb::ClientContext &context, const Statistics &statistics) const {
	if (!filters) {
		return true;
	}
	for (const auto &entry : filters->column_filters) {
		if (!MatchesColumn(context, entry.second, statistics)) {
			return false;
		}
	}
	for (const auto &tree : filters->filter_trees) {
		if (!MatchesNode(context, *tree.root, statistics)) {
			return false;
		}
	}
	return true;
}

duckdb::unordered_map<duckdb::idx_t, duckdb::DuckLakeFileColumnStats>
MetadataFileFilters::RuntimeBounds(const Statistics &statistics) const {
	duckdb::unordered_map<duckdb::idx_t, duckdb::DuckLakeFileColumnStats> result;
	for (const auto &entry : statistics) {
		duckdb::DuckLakeFileColumnStats column;
		column.has_min = Read(entry.second, 6, column.min);
		column.has_max = Read(entry.second, 7, column.max);
		column.has_contains_nan = Read(entry.second, 8, column.contains_nan);
		result.emplace(entry.first, std::move(column));
	}
	return result;
}

void MetadataFileFilters::Order(duckdb::vector<duckdb::DuckLakeFileListEntry> &files) const {
	for (auto order = ordering.rbegin(); order != ordering.rend(); ++order) {
		duckdb::unordered_map<duckdb::idx_t, duckdb::Value> values;
		for (const auto &file : files) {
			auto stats = file.column_min_max.find(order->column_field_index);
			if (stats == file.column_min_max.end()) {
				continue;
			}
			const auto &column = stats->second;
			if (order->use_max ? column.has_max : column.has_min) {
				auto value = duckdb::TryCastStatsBound(order->use_max ? column.max : column.min, order->column_type);
				if (value) {
					values.emplace(file.file_id.index, *value);
				}
			}
		}
		std::stable_sort(files.begin(), files.end(), [&](const auto &left, const auto &right) {
			auto lhs = values.find(left.file_id.index);
			auto rhs = values.find(right.file_id.index);
			if (lhs == values.end() || rhs == values.end()) {
				return lhs != values.end() && rhs == values.end();
			}
			return order->descending ? lhs->second > rhs->second : lhs->second < rhs->second;
		});
	}
}

} // namespace moraine_duckdb
