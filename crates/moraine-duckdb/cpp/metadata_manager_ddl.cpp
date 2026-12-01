#include "metadata_manager.hpp"

#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_view_entry.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"

namespace moraine_duckdb {
namespace {

using Kind = CapturedChange::Kind;

// The field id of a table's root column named `name`, if it exists.
duckdb::optional_idx RootFieldId(const duckdb::DuckLakeTableEntry &table, const duckdb::Identifier &name) {
	if (!table.GetColumns().ColumnExists(name)) {
		return duckdb::optional_idx();
	}
	auto &column = table.GetColumns().GetColumn(name);
	return table.GetFieldData().GetByRootIndex(column.Physical()).GetFieldIndex().index;
}

} // namespace

void MoraineMetadataManager::OnCreateSchema(duckdb::DuckLakeSchemaEntry &schema) {
	if (schema.ParentDuckLakeSchema()) {
		unsupported_ddl = true;
		return;
	}
	auto &lake = transaction.GetCatalog();
	CapturedChange change;
	change.kind = Kind::CreateSchema;
	change.id = schema.GetSchemaId().index;
	change.oid = schema.oid;
	change.name = schema.name.GetIdentifierName();
	change.uuid = schema.GetSchemaUUID();
	change.path =
	    duckdb::DuckLakeMetadataManager::GetRelativePath(schema.DataPath(), lake.DataPath(), lake.Separator());
	created_schemas.insert(change.id);
	captured_changes.push_back(std::move(change));
}

void MoraineMetadataManager::OnCreateTable(duckdb::DuckLakeSchemaEntry &schema, const duckdb::CreateTableInfo &info,
                                           const duckdb::DuckLakeTableEntry &table) {
	if (!info.partition_keys.empty() || !info.sort_keys.empty() || !info.options.empty() || !table.comment.IsNull()) {
		unsupported_ddl = true;
		return;
	}
	auto &lake = transaction.GetCatalog();
	CapturedChange change;
	change.kind = Kind::CreateTable;
	change.id = table.GetTableId().index;
	change.oid = table.oid;
	change.schema_id = schema.GetSchemaId().index;
	change.name = info.GetTableName().GetIdentifierName();
	change.uuid = table.GetTableUUID();
	change.path =
	    duckdb::DuckLakeMetadataManager::GetRelativePath(table.DataPath(), schema.DataPath(), lake.Separator());
	auto not_null = table.GetNotNullFields();
	for (auto &column : table.GetColumns().Logical()) {
		auto &field = table.GetFieldData().GetByRootIndex(column.Physical());
		auto converted = duckdb::DuckLakeTableEntry::ConvertColumn(column.Name(), column.Type(), field);
		converted.nulls_allowed = not_null.count(column.Name()) == 0;
		change.columns.push_back(std::move(converted));
	}
	created_tables.insert(change.id);
	local_tables[change.id] = &table;
	captured_changes.push_back(std::move(change));
}

void MoraineMetadataManager::OnCreateView(duckdb::DuckLakeViewEntry &) {
	unsupported_ddl = true;
}

void MoraineMetadataManager::OnCreateMacro(duckdb::MacroCatalogEntry &) {
	unsupported_ddl = true;
}

void MoraineMetadataManager::OnAlterEntry(duckdb::CatalogEntry &entry, const duckdb::AlterInfo &info) {
	if (entry.type != duckdb::CatalogType::TABLE_ENTRY || info.type != duckdb::AlterType::ALTER_TABLE) {
		unsupported_ddl = true;
		return;
	}
	auto &table = entry.Cast<duckdb::DuckLakeTableEntry>();
	auto &alter = info.Cast<duckdb::AlterTableInfo>();
	CapturedChange change;
	change.id = table.GetTableId().index;
	switch (alter.alter_table_type) {
	case duckdb::AlterTableType::RENAME_TABLE:
		change.kind = Kind::RenameTable;
		change.name = alter.Cast<duckdb::RenameTableInfo>().new_table_name.GetIdentifierName();
		break;
	case duckdb::AlterTableType::RENAME_COLUMN: {
		auto &rename = alter.Cast<duckdb::RenameColumnInfo>();
		auto field = RootFieldId(table, rename.old_name);
		if (!field.IsValid()) {
			unsupported_ddl = true;
			return;
		}
		change.kind = Kind::RenameColumn;
		change.column_id = field.GetIndex();
		change.name = rename.new_name.GetIdentifierName();
		break;
	}
	case duckdb::AlterTableType::ADD_COLUMN: {
		auto &add = alter.Cast<duckdb::AddColumnInfo>();
		if (add.if_column_not_exists && table.ColumnExists(add.new_column.Name())) {
			return;
		}
		// The column's field id and defaults arrive with the altered entry.
		change.kind = Kind::AddColumn;
		change.awaiting_column = true;
		break;
	}
	case duckdb::AlterTableType::REMOVE_COLUMN: {
		auto &remove = alter.Cast<duckdb::RemoveColumnInfo>();
		auto field = RootFieldId(table, remove.removed_column);
		if (!field.IsValid()) {
			if (remove.if_column_exists) {
				return;
			}
			unsupported_ddl = true;
			return;
		}
		change.kind = Kind::DropColumn;
		change.column_id = field.GetIndex();
		break;
	}
	default:
		unsupported_ddl = true;
		return;
	}
	captured_changes.push_back(std::move(change));
}

void MoraineMetadataManager::OnDropEntry(duckdb::CatalogEntry &entry) {
	CapturedChange change;
	switch (entry.type) {
	case duckdb::CatalogType::SCHEMA_ENTRY:
		change.kind = Kind::DropSchema;
		change.id = entry.Cast<duckdb::DuckLakeSchemaEntry>().GetSchemaId().index;
		break;
	case duckdb::CatalogType::TABLE_ENTRY:
		change.kind = Kind::DropTable;
		change.id = entry.Cast<duckdb::DuckLakeTableEntry>().GetTableId().index;
		break;
	default:
		unsupported_ddl = true;
		return;
	}
	// Dropping what this transaction created leaves nothing to publish; the
	// request has no operation for it.
	if (duckdb::DuckLakeTransaction::IsTransactionLocal(change.id)) {
		unsupported_ddl = true;
		return;
	}
	captured_changes.push_back(std::move(change));
}

void MoraineMetadataManager::OnEntryChanged(duckdb::CatalogEntry &entry) {
	if (entry.type != duckdb::CatalogType::TABLE_ENTRY) {
		return;
	}
	auto &table = entry.Cast<duckdb::DuckLakeTableEntry>();
	auto table_id = table.GetTableId().index;
	if (created_tables.count(table_id)) {
		local_tables[table_id] = &table;
	}
	if (captured_changes.empty()) {
		return;
	}
	auto &last = captured_changes.back();
	if (last.kind == Kind::AddColumn && last.awaiting_column && last.id == table_id) {
		last.columns.push_back(table.GetAddColumnInfo());
		last.awaiting_column = false;
	}
}

void MoraineMetadataManager::OnDropFile(duckdb::TableIndex, duckdb::DataFileIndex, const duckdb::string &,
                                        duckdb::idx_t, duckdb::idx_t) {
	// A dropped file belongs to a compaction or rewrite, which the typed
	// route does not publish yet.
	unsupported_ddl = true;
}

} // namespace moraine_duckdb
