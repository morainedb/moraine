#include "metadata_manager.hpp"

#include "catalog.hpp"
#include "inline_tables.hpp"
#include "owned_array.hpp"
#include "transaction_manager.hpp"

#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/column_data_ref.hpp"

namespace moraine_duckdb {

namespace {

// The unqualified columns an expression reads, in order of first use.
void CollectColumnRefs(const duckdb::ParsedExpression &expression, duckdb::vector<duckdb::Identifier> &names) {
	if (expression.GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
		auto &ref = expression.Cast<duckdb::ColumnRefExpression>();
		if (!ref.IsQualified()) {
			for (const auto &name : names) {
				if (name == ref.GetColumnName()) {
					return;
				}
			}
			names.push_back(ref.GetColumnName());
		}
		return;
	}
	duckdb::ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const duckdb::ParsedExpression &child) { CollectColumnRefs(child, names); });
}

} // namespace

duckdb::unique_ptr<duckdb::QueryResult>
MoraineMetadataManager::ReadInlineRows(int32_t scan_kind, uint64_t start, uint64_t snapshot,
                                       const duckdb::Identifier &table_name,
                                       const duckdb::vector<duckdb::string> &columns) {
	RecordDrivingContext();
	auto &context = *transaction.GetConnection().context;
	duckdb::unique_ptr<duckdb::QueryResult> result;
	// Parallel change-feed readers share the metadata connection and its catalog caches.
	context.RunFunctionInTransaction([&]() {
		auto &lake = transaction.GetCatalog();
		auto &catalog = ResolveMoraineCatalog(context, lake.MetadataDatabaseName());
		auto &metadata_transaction = catalog.GetCatalogTransaction(context).transaction->Cast<MoraineTransaction>();
		auto &entry = duckdb::Catalog::GetEntry<duckdb::TableCatalogEntry>(
		    context, duckdb::QualifiedName(duckdb::Identifier(lake.MetadataDatabaseName()),
		                                   duckdb::Identifier(lake.MetadataSchemaName()), table_name));
		auto *inline_table = dynamic_cast<MoraineInlineDataTableEntry *>(&entry);
		if (!inline_table) {
			throw duckdb::InvalidInputException("moraine: %s is not an inline data table", table_name);
		}
		duckdb::vector<duckdb::column_t> column_ids;
		duckdb::vector<duckdb::LogicalType> types;
		duckdb::vector<duckdb::Identifier> names;
		duckdb::vector<duckdb::unique_ptr<duckdb::ParsedExpression>> parsed;
		bool projections_only = true;
		for (const auto &column : columns) {
			auto expressions = duckdb::Parser::GetBuiltinParser().ParseExpressionList(column);
			if (expressions.size() != 1) {
				throw duckdb::InvalidInputException("moraine: invalid inline projection %s", column);
			}
			parsed.push_back(std::move(expressions[0]));
			const auto *expression = parsed.back().get();
			if (expression->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
				expression = &expression->Cast<duckdb::CastExpression>().Child();
			}
			if (expression->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF ||
			    expression->Cast<duckdb::ColumnRefExpression>().IsQualified()) {
				projections_only = false;
			}
		}
		if (!projections_only) {
			// The DuckLake REST service evolves the rows of an older schema version in the projection:
			// CAST(NULL AS t) or the initial default for a column added since, nested casts for a changed
			// type, struct_extract / list_transform / CASE for nested fields. Read the stored columns those
			// expressions name, then evaluate the expressions over them on a connection of their own.
			result = EvaluateInlineExpressions(context, *inline_table, metadata_transaction, scan_kind, snapshot, start,
			                                   std::move(parsed));
			return;
		}
		for (idx_t i = 0; i < columns.size(); i++) {
			const auto &column = columns[i];
			const auto *expression = parsed[i].get();
			duckdb::optional<duckdb::LogicalType> cast_type;
			if (expression->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
				auto &cast = expression->Cast<duckdb::CastExpression>();
				cast_type = duckdb::TransformStringToLogicalType(cast.TargetType().ToString(), context);
				expression = &cast.Child();
			}
			if (expression->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF ||
			    expression->Cast<duckdb::ColumnRefExpression>().IsQualified()) {
				throw duckdb::InvalidInputException("moraine: invalid inline column %s", column);
			}
			auto name = expression->Cast<duckdb::ColumnRefExpression>().GetColumnName();
			auto index = inline_table->GetColumns().GetColumnIndex(name);
			column_ids.push_back(index.index);
			types.push_back(cast_type ? *cast_type : inline_table->GetColumns().GetColumn(index).Type());
			names.emplace_back("col" + std::to_string(names.size() + 1));
		}
		auto rows = inline_table->ReadProjectedRows(context, metadata_transaction.ReadHandle(), scan_kind, snapshot,
		                                            start, column_ids, types);
		result = duckdb::make_uniq<duckdb::QueryResult>(duckdb::StatementType::SELECT_STATEMENT,
		                                                duckdb::StatementProperties(), std::move(names),
		                                                std::move(rows), context.GetClientProperties());
	});
	return result;
}

duckdb::unique_ptr<duckdb::QueryResult> MoraineMetadataManager::EvaluateInlineExpressions(
    duckdb::ClientContext &context, MoraineInlineDataTableEntry &inline_table, MoraineTransaction &metadata_transaction,
    int32_t scan_kind, uint64_t snapshot, uint64_t start,
    duckdb::vector<duckdb::unique_ptr<duckdb::ParsedExpression>> expressions) {
	duckdb::vector<duckdb::Identifier> referenced;
	for (const auto &expression : expressions) {
		CollectColumnRefs(*expression, referenced);
	}
	// A lambda parameter is a column reference too; keep only the names the table stores.
	duckdb::vector<duckdb::Identifier> stored;
	duckdb::vector<duckdb::column_t> column_ids;
	duckdb::vector<duckdb::LogicalType> types;
	for (auto &name : referenced) {
		if (!inline_table.GetColumns().ColumnExists(name)) {
			continue;
		}
		auto index = inline_table.GetColumns().GetColumnIndex(name);
		stored.push_back(name);
		column_ids.push_back(index.index);
		types.push_back(inline_table.GetColumns().GetColumn(index).Type());
	}
	if (column_ids.empty()) {
		// Only constants: read the row ids so that there is one row per stored row.
		auto row_id = duckdb::Identifier(InlinedColNames().row_id.GetIdentifierName());
		auto index = inline_table.GetColumns().GetColumnIndex(row_id);
		stored.push_back(row_id);
		column_ids.push_back(index.index);
		types.push_back(inline_table.GetColumns().GetColumn(index).Type());
	}
	auto rows = inline_table.ReadProjectedRows(context, metadata_transaction.ReadHandle(), scan_kind, snapshot, start,
	                                           column_ids, types);

	auto select = duckdb::make_uniq<duckdb::SelectNode>();
	duckdb::vector<duckdb::Identifier> names;
	for (auto &expression : expressions) {
		names.emplace_back("col" + std::to_string(names.size() + 1));
		expression->SetAlias(names.back());
		select->select_list.push_back(std::move(expression));
	}
	auto from = duckdb::make_uniq<duckdb::ColumnDataRef>(
	    duckdb::optionally_owned_ptr<duckdb::ColumnDataCollection>(std::move(rows)), stored);
	from->alias = duckdb::Identifier("inlined_rows");
	select->from_table = std::move(from);
	auto statement = duckdb::make_uniq<duckdb::SelectStatement>();
	statement->node = std::move(select);

	duckdb::Connection connection(*context.db);
	// The REST service reads with TimeZone set to UTC; casts to TIMESTAMPTZ must agree.
	duckdb::Value time_zone;
	if (context.TryGetCurrentSetting("TimeZone", time_zone)) {
		connection.Query("SET TimeZone = " + duckdb::KeywordHelper::WriteQuoted(time_zone.ToString(), '\''))
		    ->ThrowIfError();
	}
	auto evaluated = connection.Query(std::move(statement));
	evaluated->ThrowIfError("moraine: failed to evaluate the inline projection: ");
	auto collection =
	    duckdb::make_uniq<duckdb::ColumnDataCollection>(duckdb::Allocator::DefaultAllocator(), evaluated->GetTypes());
	while (auto chunk = evaluated->FetchRaw()) {
		if (chunk->size() == 0) {
			break;
		}
		collection->Append(*chunk);
	}
	return duckdb::make_uniq<duckdb::QueryResult>(duckdb::StatementType::SELECT_STATEMENT,
	                                              duckdb::StatementProperties(), std::move(names),
	                                              std::move(collection), context.GetClientProperties());
}

duckdb::unique_ptr<duckdb::QueryResult>
MoraineMetadataManager::ReadInlinedData(duckdb::DuckLakeSnapshot snapshot, const duckdb::Identifier &table_name,
                                        const duckdb::vector<duckdb::string> &columns) {
	return ReadInlineRows(0, 0, snapshot.snapshot_id, table_name, columns);
}

duckdb::unique_ptr<duckdb::QueryResult>
MoraineMetadataManager::ReadInlinedDataInsertions(duckdb::DuckLakeSnapshot start, duckdb::DuckLakeSnapshot snapshot,
                                                  const duckdb::Identifier &table_name,
                                                  const duckdb::vector<duckdb::string> &columns) {
	return ReadInlineRows(1, start.snapshot_id, snapshot.snapshot_id, table_name, columns);
}

duckdb::unique_ptr<duckdb::QueryResult>
MoraineMetadataManager::ReadInlinedDataDeletions(duckdb::DuckLakeSnapshot start, duckdb::DuckLakeSnapshot snapshot,
                                                 const duckdb::Identifier &table_name,
                                                 const duckdb::vector<duckdb::string> &columns) {
	return ReadInlineRows(2, start.snapshot_id, snapshot.snapshot_id, table_name, columns);
}

duckdb::map<duckdb::idx_t, duckdb::map<duckdb::idx_t, duckdb::idx_t>>
MoraineMetadataManager::FileDeletionRows(duckdb::TableIndex table_id, duckdb::idx_t start, duckdb::idx_t end,
                                         bool include_local_changes) {
	duckdb::map<duckdb::idx_t, duckdb::map<duckdb::idx_t, duckdb::idx_t>> result;
	if (include_local_changes && transaction.InlinedFileDeletionsFlushed(table_id)) {
		return result;
	}
	RecordDrivingContext();
	auto &context = *transaction.GetConnection().context;
	auto &catalog = ResolveMoraineCatalog(context, transaction.GetCatalog().MetadataDatabaseName());
	auto &metadata_transaction = catalog.GetCatalogTransaction(context).transaction->Cast<MoraineTransaction>();
	OwnedArray<MoraineInlineFileDeleteRow> rows(moraine_inline_file_deletes_free);
	MoraineError error {};
	if (moraine_inline_file_deletes_in_range(metadata_transaction.ReadHandle(), table_id.index, start, end,
	                                         rows.OutItems(), rows.OutLen(), moraine_shim_is_interrupted, &context,
	                                         &error) != MORAINE_OK) {
		ThrowMoraineError(error);
	}
	for (const auto &row : rows) {
		result[row.file_id].emplace(row.row_id, row.begin_snapshot);
	}
	return result;
}

} // namespace moraine_duckdb
