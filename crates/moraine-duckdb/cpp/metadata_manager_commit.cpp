#include "metadata_manager.hpp"

#include "catalog.hpp"
#include "inline_tables.hpp"
#include "settings.hpp"
#include "transaction_manager.hpp"

#include "common/ducklake_util.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_catalog_set.hpp"
#include "storage/ducklake_inlined_data.hpp"
#include "storage/ducklake_stats.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"

#include <memory>

namespace moraine_duckdb {
namespace {

// One cell record under construction; owns the strings its cells borrow.
class CellRecord {
public:
	void U64(uint64_t value) {
		MoraineCell cell {};
		cell.kind = 1;
		cell.u64_value = value;
		cells_.push_back(cell);
	}
	void Bool(bool value) {
		MoraineCell cell {};
		cell.kind = 3;
		cell.bool_value = value;
		cells_.push_back(cell);
	}
	void Null() {
		MoraineCell cell {};
		cells_.push_back(cell);
	}
	void Str(std::string value) {
		strings_.push_back(std::make_unique<std::string>(std::move(value)));
		MoraineCell cell {};
		cell.kind = 4;
		cell.str_value = strings_.back()->c_str();
		cells_.push_back(cell);
	}
	void OptStr(bool present, const std::string &value) {
		if (present) {
			Str(value);
		} else {
			Null();
		}
	}
	void OptBool(bool present, bool value) {
		if (present) {
			Bool(value);
		} else {
			Null();
		}
	}
	void OptU64(bool present, uint64_t value) {
		if (present) {
			U64(value);
		} else {
			Null();
		}
	}
	// An existing object or column reference.
	void Existing(uint64_t id) {
		U64(0);
		U64(id);
	}
	// A reference to an object this request creates.
	void Created(uint64_t placeholder) {
		U64(1);
		U64(placeholder);
	}
	void ExistingColumn(uint64_t id) {
		U64(0);
		U64(id);
		U64(0);
	}
	const MoraineCell *Data() const {
		return cells_.data();
	}
	size_t Size() const {
		return cells_.size();
	}

private:
	std::vector<MoraineCell> cells_;
	std::vector<std::unique_ptr<std::string>> strings_;
};

struct RequestHandle {
	MoraineCommitRequestHandle *request = nullptr;
	RequestHandle() {
		MoraineError error {};
		if (moraine_commit_request_new(&request, &error) != MORAINE_OK) {
			ThrowMoraineError(error);
		}
	}
	~RequestHandle() {
		moraine_commit_request_free(request);
	}
	RequestHandle(const RequestHandle &) = delete;
	RequestHandle &operator=(const RequestHandle &) = delete;

	void Add(int32_t kind, const CellRecord &record) {
		MoraineError error {};
		if (moraine_commit_request_add(request, kind, record.Data(), record.Size(), &error) != MORAINE_OK) {
			ThrowMoraineError(error);
		}
	}
	void AddDetail(int32_t kind, const CellRecord &record) {
		MoraineError error {};
		if (moraine_commit_request_add_detail(request, kind, record.Data(), record.Size(), &error) != MORAINE_OK) {
			ThrowMoraineError(error);
		}
	}
};

struct ArrowBytes {
	MoraineArrowBytes bytes {};
	explicit ArrowBytes(MoraineArrowBytes bytes_p) : bytes(bytes_p) {
	}
	~ArrowBytes() {
		moraine_arrow_bytes_free(bytes);
	}
	ArrowBytes(const ArrowBytes &) = delete;
	ArrowBytes &operator=(const ArrowBytes &) = delete;
};

constexpr int32_t kRegisterDataFile = 19;
constexpr int32_t kExpireDataFile = 20;
constexpr int32_t kRegisterDeleteFile = 21;
constexpr int32_t kInlineDelete = 29;
constexpr int32_t kInlineFileDelete = 32;
constexpr int32_t kUpdateTableStats = 23;
constexpr int32_t kUpdateColumnStats = 24;
constexpr int32_t kSetCommitInfo = 31;
constexpr int32_t kCreateSchema = 0;
constexpr int32_t kDropSchema = 1;
constexpr int32_t kCreateTable = 2;
constexpr int32_t kRenameTable = 3;
constexpr int32_t kDropTable = 5;
constexpr int32_t kAddColumn = 6;
constexpr int32_t kRenameColumn = 7;
constexpr int32_t kAlterColumn = 8;
constexpr int32_t kDropColumn = 9;
constexpr int32_t kSetPartitioning = 10;
constexpr int32_t kClearPartitioning = 11;
constexpr int32_t kSetSorting = 12;
constexpr int32_t kClearSorting = 13;
constexpr int32_t kCreateView = 14;
constexpr int32_t kDropView = 16;
constexpr int32_t kCreateMacro = 17;
constexpr int32_t kDropMacro = 18;
constexpr int32_t kSetTag = 25;
constexpr int32_t kRemoveTag = 26;
constexpr int32_t kSetColumnTag = 35;
constexpr int32_t kRemoveColumnTag = 36;
constexpr int32_t kPartitionColumnDetail = 1;
constexpr int32_t kSortKeyDetail = 2;
constexpr int32_t kMacroImplementationDetail = 3;
constexpr int32_t kMacroParameterDetail = 4;
constexpr int32_t kColumnDetail = 0;
constexpr int32_t kPartitionValueDetail = 5;
constexpr int32_t kColumnStatsDetail = 6;
constexpr int32_t kColumnRefDetail = 8;
constexpr int32_t kFlushInlinedData = 30;
constexpr int32_t kFlushedFileDetail = 7;
constexpr int32_t kMergeDataFiles = 33;
constexpr int32_t kMergedSourceDetail = 9;
constexpr int32_t kRewriteDataFiles = 34;
constexpr int32_t kRewrittenFileDetail = 10;

void OptValue(CellRecord &record, const duckdb::Value &value) {
	record.OptStr(!value.IsNull(), value.IsNull() ? std::string() : value.ToString());
}

// The seven statistics cells of one column, as the request decodes them.
void ColumnStatsCells(CellRecord &record, const duckdb::DuckLakeGlobalColumnStatsInfo &column) {
	record.OptBool(column.has_contains_null, column.contains_null);
	record.OptBool(column.has_contains_nan, column.contains_nan);
	record.OptStr(column.has_min, column.min_val);
	record.OptStr(column.has_max, column.max_val);
	record.OptStr(column.has_extra_stats, column.extra_stats);
	record.OptBool(column.has_min, column.min_is_exact);
	record.OptBool(column.has_max, column.max_is_exact);
}

// One column and, in pre-order, its children as column details.
void AddColumnDetails(RequestHandle &request, const duckdb::DuckLakeColumnInfo &column, uint64_t depth) {
	CellRecord record;
	record.Str(column.name.GetIdentifierName());
	record.Str(column.type);
	record.Bool(column.nulls_allowed);
	OptValue(record, column.default_value);
	record.U64(depth);
	record.OptStr(!column.default_value_type.empty(), column.default_value_type);
	record.Str("duckdb");
	OptValue(record, column.initial_default);
	request.AddDetail(kColumnDetail, record);
	for (auto &child : column.children) {
		AddColumnDetails(request, child, depth + 1);
	}
}

// A schema or table the transaction created is a placeholder; else existing.
void ObjectRef(CellRecord &record, uint64_t id) {
	if (duckdb::DuckLakeTransaction::IsTransactionLocal(id)) {
		record.Created(id);
	} else {
		record.Existing(id);
	}
}

// The captured catalog changes, in statement order.
void AddCapturedChanges(const duckdb::vector<CapturedChange> &changes, RequestHandle &request) {
	using Kind = CapturedChange::Kind;
	uint64_t column_placeholder = 1ULL << 62;
	for (auto &change : changes) {
		CellRecord record;
		switch (change.kind) {
		case Kind::CreateSchema:
			record.U64(change.id);
			record.Str(change.name);
			record.Str(change.uuid);
			record.Str(change.path.path);
			record.Bool(change.path.path_is_relative);
			request.Add(kCreateSchema, record);
			break;
		case Kind::DropSchema:
			record.U64(change.id);
			request.Add(kDropSchema, record);
			break;
		case Kind::CreateTable:
			record.U64(change.id);
			ObjectRef(record, change.schema_id);
			record.Str(change.name);
			record.Str(change.uuid);
			record.Str(change.path.path);
			record.Bool(change.path.path_is_relative);
			request.Add(kCreateTable, record);
			for (auto &column : change.columns) {
				AddColumnDetails(request, column, 0);
			}
			break;
		case Kind::DropTable:
			record.U64(change.id);
			request.Add(kDropTable, record);
			break;
		case Kind::RenameTable:
			record.U64(change.id);
			record.Str(change.name);
			request.Add(kRenameTable, record);
			break;
		case Kind::AddColumn:
			record.U64(column_placeholder++);
			ObjectRef(record, change.id);
			request.Add(kAddColumn, record);
			for (auto &column : change.columns) {
				AddColumnDetails(request, column, 0);
			}
			break;
		case Kind::RenameColumn:
			ObjectRef(record, change.id);
			record.ExistingColumn(change.column_id);
			record.Str(change.name);
			request.Add(kRenameColumn, record);
			break;
		case Kind::DropColumn:
			ObjectRef(record, change.id);
			record.ExistingColumn(change.column_id);
			request.Add(kDropColumn, record);
			break;
		case Kind::AlterColumn: {
			// Nullability and the default as the altered entry carries them;
			// the type stays.
			auto &column = change.columns[0];
			ObjectRef(record, change.id);
			record.ExistingColumn(change.column_id);
			record.Null();
			record.Bool(column.nulls_allowed);
			record.Bool(true);
			OptValue(record, column.default_value);
			record.OptStr(!column.default_value_type.empty(), column.default_value_type);
			record.Str("duckdb");
			request.Add(kAlterColumn, record);
			break;
		}
		case Kind::SetPartitioning:
			ObjectRef(record, change.id);
			request.Add(kSetPartitioning, record);
			for (auto &field : change.partition_fields) {
				CellRecord detail;
				detail.ExistingColumn(field.first);
				detail.Str(field.second);
				request.AddDetail(kPartitionColumnDetail, detail);
			}
			break;
		case Kind::ClearPartitioning:
			ObjectRef(record, change.id);
			request.Add(kClearPartitioning, record);
			break;
		case Kind::SetSorting:
			ObjectRef(record, change.id);
			request.Add(kSetSorting, record);
			for (auto &field : change.sort_fields) {
				CellRecord detail;
				detail.Str(field.expression);
				detail.Str(field.dialect);
				detail.Str(field.sort_direction == duckdb::OrderType::DESCENDING ? "DESC" : "ASC");
				detail.Str(field.null_order == duckdb::OrderByNullType::NULLS_FIRST ? "NULLS_FIRST" : "NULLS_LAST");
				request.AddDetail(kSortKeyDetail, detail);
			}
			break;
		case Kind::ClearSorting:
			ObjectRef(record, change.id);
			request.Add(kClearSorting, record);
			break;
		case Kind::CreateView:
			record.U64(change.id);
			ObjectRef(record, change.schema_id);
			record.Str(change.name);
			record.Str("duckdb");
			record.Str(change.sql);
			record.Str(change.uuid);
			record.OptStr(change.has_aliases, change.aliases);
			request.Add(kCreateView, record);
			break;
		case Kind::DropView:
			record.U64(change.id);
			request.Add(kDropView, record);
			break;
		case Kind::CreateMacro:
			record.U64(change.id);
			ObjectRef(record, change.schema_id);
			record.Str(change.name);
			request.Add(kCreateMacro, record);
			for (auto &implementation : change.macro_info.implementations) {
				CellRecord detail;
				detail.Str(implementation.dialect);
				detail.Str(implementation.sql);
				detail.Str(implementation.type);
				request.AddDetail(kMacroImplementationDetail, detail);
				for (auto &parameter : implementation.parameters) {
					CellRecord parameter_detail;
					parameter_detail.Str(parameter.parameter_name.GetIdentifierName());
					parameter_detail.Str(parameter.parameter_type);
					OptValue(parameter_detail, parameter.default_value);
					parameter_detail.Str(parameter.default_value_type);
					request.AddDetail(kMacroParameterDetail, parameter_detail);
				}
			}
			break;
		case Kind::DropMacro:
			record.U64(change.id);
			request.Add(kDropMacro, record);
			break;
		case Kind::SetTag:
			record.U64(change.tag_kind);
			record.U64(change.id);
			record.Str(change.key);
			record.Str(change.value);
			request.Add(kSetTag, record);
			break;
		case Kind::RemoveTag:
			record.U64(change.tag_kind);
			record.U64(change.id);
			record.Str(change.key);
			request.Add(kRemoveTag, record);
			break;
		case Kind::SetColumnTag:
			ObjectRef(record, change.id);
			record.ExistingColumn(change.column_id);
			record.Str(change.key);
			record.Str(change.value);
			request.Add(kSetColumnTag, record);
			break;
		case Kind::RemoveColumnTag:
			ObjectRef(record, change.id);
			record.ExistingColumn(change.column_id);
			record.Str(change.key);
			request.Add(kRemoveColumnTag, record);
			break;
		}
	}
}

// One flushed data file as a detail of the flush added last.
void AddFlushedFile(RequestHandle &request, const duckdb::DuckLakeDataFile &file, const duckdb::DuckLakeFileInfo &info,
                    const duckdb::DuckLakePath &path) {
	CellRecord record;
	record.U64(file.flush_row_id_start.GetIndex());
	record.U64(file.begin_snapshot.GetIndex());
	record.OptU64(file.max_partial_file_snapshot.IsValid(),
	              file.max_partial_file_snapshot.IsValid() ? file.max_partial_file_snapshot.GetIndex() : 0);
	record.Str(path.path);
	record.Bool(path.path_is_relative);
	record.Str("parquet");
	record.U64(info.row_count);
	record.U64(info.file_size_bytes);
	record.U64(info.footer_size.IsValid() ? info.footer_size.GetIndex() : 0);
	record.OptStr(!info.encryption_key.empty(), info.encryption_key);
	request.AddDetail(kFlushedFileDetail, record);
}

// The per-column statistics details of one registered or flushed file.
void AddFileColumnStats(RequestHandle &request, const duckdb::DuckLakeFileInfo &info) {
	for (auto &partition : info.partition_values) {
		CellRecord value;
		value.Str(partition.partition_value.IsNull() ? std::string() : partition.partition_value.ToString());
		request.AddDetail(kPartitionValueDetail, value);
	}
	for (auto &column : info.column_stats) {
		auto &stats = column.second;
		CellRecord detail;
		detail.U64(column.first.index);
		detail.U64(stats.column_size_bytes);
		bool counts = stats.has_null_count && stats.has_num_values && stats.null_count <= stats.num_values;
		detail.OptU64(counts, stats.num_values - stats.null_count);
		detail.OptU64(counts, stats.null_count);
		detail.OptStr(stats.has_min, stats.min);
		detail.OptStr(stats.has_max, stats.max);
		detail.OptBool(stats.has_contains_nan, stats.contains_nan);
		std::string extra;
		bool has_extra = stats.extra_stats && !stats.ExtraStatsUnknown() && stats.extra_stats->TrySerialize(extra);
		detail.OptStr(has_extra, extra);
		request.AddDetail(kColumnStatsDetail, detail);
	}
}

const duckdb::DuckLakeGlobalColumnStatsInfo *FindColumn(const duckdb::DuckLakeGlobalStatsInfo &stats,
                                                        duckdb::FieldIndex column_id) {
	for (auto &column : stats.column_stats) {
		if (column.column_id == column_id) {
			return &column;
		}
	}
	return nullptr;
}

// The inline table version the rows belong to: the latest registration not
// predating the table's last schema change, else the snapshot's version.
uint64_t InlineSchemaVersion(const duckdb::DuckLakeTableEntry &table, duckdb::idx_t last_change,
                             duckdb::DuckLakeSnapshot snapshot) {
	std::optional<uint64_t> best;
	for (auto &registration : table.GetInlinedDataTables()) {
		if (registration.schema_version >= last_change && (!best || registration.schema_version > *best)) {
			best = registration.schema_version;
		}
	}
	return best ? *best : snapshot.schema_version;
}

} // namespace

void MoraineMetadataManager::AddFlushes(duckdb::DuckLakeTransaction &flush_transaction,
                                        duckdb::DuckLakeSnapshot transaction_snapshot, void *request_handle) {
	auto &request = *static_cast<RequestHandle *>(request_handle);
	auto &lake = transaction.GetCatalog();
	for (auto &flushed : flush_transaction.GetFlushedInlinedTables()) {
		auto parsed = ParseInlinedDataTableName(flushed.inlined_table.table_name.GetIdentifierName());
		if (!parsed) {
			throw duckdb::InternalException("moraine: typed commit cannot place flushed table %s",
			                                flushed.inlined_table.table_name.GetIdentifierName());
		}
		duckdb::TableIndex table_id(parsed->table_id);
		CellRecord record;
		record.U64(table_id.index);
		record.U64(parsed->schema_version);
		record.U64(flushed.flush_snapshot_id);
		request.Add(kFlushInlinedData, record);
		if (!flushed.wrote_files) {
			continue;
		}
		auto table_entry = lake.GetEntryById(flush_transaction, transaction_snapshot, table_id);
		if (!table_entry) {
			throw duckdb::InternalException("moraine: typed commit lost table %llu", table_id.index);
		}
		auto &table = table_entry->Cast<duckdb::DuckLakeTableEntry>();
		for (auto &entry : flush_transaction.GetLocalChanges().Changes()) {
			if (entry.first != table_id) {
				continue;
			}
			for (auto &file : entry.second.new_data_files) {
				if (!file.flush_row_id_start.IsValid()) {
					continue;
				}
				auto snapshot = transaction_snapshot;
				auto info =
				    duckdb::DuckLakeTransaction::BuildDataFileInfo(file, snapshot, table_id, duckdb::optional_idx());
				auto path = duckdb::DuckLakeMetadataManager::GetRelativePath(info.file_name, table.DataPath(),
				                                                             lake.Separator());
				AddFlushedFile(request, file, info, path);
				AddFileColumnStats(request, info);
			}
		}
	}
}

void MoraineMetadataManager::AddMerges(duckdb::DuckLakeTransaction &flush_transaction,
                                       duckdb::DuckLakeSnapshot transaction_snapshot, void *request_handle) {
	auto &request = *static_cast<RequestHandle *>(request_handle);
	auto &lake = transaction.GetCatalog();
	for (auto &entry : flush_transaction.GetLocalChanges().Changes()) {
		auto table_id = entry.first;
		if (entry.second.compactions.empty()) {
			continue;
		}
		auto table_entry = lake.GetEntryById(flush_transaction, transaction_snapshot, table_id);
		if (!table_entry) {
			throw duckdb::InternalException("moraine: typed commit lost table %llu", table_id.index);
		}
		auto &table = table_entry->Cast<duckdb::DuckLakeTableEntry>();
		for (auto &compaction : entry.second.compactions) {
			if (compaction.type != duckdb::CompactionType::MERGE_ADJACENT_TABLES) {
				continue;
			}
			// The output spans the sources' snapshots: it begins where the
			// first did and, for several sources, is partial up to the latest.
			auto begin_snapshot = compaction.source_files[0].file.begin_snapshot;
			duckdb::optional_idx partial_max;
			if (compaction.source_files.size() > 1) {
				for (auto &source : compaction.source_files) {
					auto source_max = source.max_partial_file_snapshot.IsValid()
					                      ? source.max_partial_file_snapshot.GetIndex()
					                      : source.file.begin_snapshot;
					if (!partial_max.IsValid() || source_max > partial_max.GetIndex()) {
						partial_max = source_max;
					}
				}
			}
			CellRecord record;
			record.U64(table_id.index);
			request.Add(kMergeDataFiles, record);
			for (auto &source : compaction.source_files) {
				auto removed = duckdb::DuckLakeMetadataManager::GetRelativePath(source.file.data.path, lake.DataPath(),
				                                                                lake.Separator());
				CellRecord detail;
				detail.U64(source.file.id.index);
				detail.Str(removed.path);
				detail.Bool(removed.path_is_relative);
				request.AddDetail(kMergedSourceDetail, detail);
			}
			duckdb::idx_t output_rows = 0;
			for (auto &written : compaction.written_files) {
				auto snapshot = transaction_snapshot;
				auto info =
				    duckdb::DuckLakeTransaction::BuildDataFileInfo(written, snapshot, table_id, duckdb::optional_idx());
				auto path = duckdb::DuckLakeMetadataManager::GetRelativePath(info.file_name, table.DataPath(),
				                                                             lake.Separator());
				auto row_id_start =
				    compaction.row_id_start.IsValid() ? compaction.row_id_start.GetIndex() + output_rows : 0;
				output_rows += info.row_count;
				CellRecord output;
				output.U64(row_id_start);
				output.U64(begin_snapshot);
				output.OptU64(partial_max.IsValid(), partial_max.IsValid() ? partial_max.GetIndex() : 0);
				output.Str(path.path);
				output.Bool(path.path_is_relative);
				output.Str("parquet");
				output.U64(info.row_count);
				output.U64(info.file_size_bytes);
				output.U64(info.footer_size.IsValid() ? info.footer_size.GetIndex() : 0);
				output.OptStr(!info.encryption_key.empty(), info.encryption_key);
				request.AddDetail(kFlushedFileDetail, output);
				AddFileColumnStats(request, info);
			}
		}
	}
}

void MoraineMetadataManager::AddRewrites(duckdb::DuckLakeTransaction &flush_transaction,
                                         duckdb::DuckLakeSnapshot transaction_snapshot, void *request_handle) {
	auto &request = *static_cast<RequestHandle *>(request_handle);
	auto &lake = transaction.GetCatalog();
	for (auto &entry : flush_transaction.GetLocalChanges().Changes()) {
		auto table_id = entry.first;
		if (entry.second.compactions.empty()) {
			continue;
		}
		auto table_entry = lake.GetEntryById(flush_transaction, transaction_snapshot, table_id);
		if (!table_entry) {
			throw duckdb::InternalException("moraine: typed commit lost table %llu", table_id.index);
		}
		auto &table = table_entry->Cast<duckdb::DuckLakeTableEntry>();
		for (auto &compaction : entry.second.compactions) {
			if (compaction.type != duckdb::CompactionType::REWRITE_DELETES) {
				continue;
			}
			CellRecord record;
			record.U64(table_id.index);
			for (auto &source : compaction.source_files) {
				record.U64(source.file.id.index);
			}
			request.Add(kRewriteDataFiles, record);
			duckdb::idx_t output_rows = 0;
			for (auto &written : compaction.written_files) {
				auto snapshot = transaction_snapshot;
				auto info =
				    duckdb::DuckLakeTransaction::BuildDataFileInfo(written, snapshot, table_id, duckdb::optional_idx());
				auto path = duckdb::DuckLakeMetadataManager::GetRelativePath(info.file_name, table.DataPath(),
				                                                             lake.Separator());
				CellRecord output;
				output.OptU64(compaction.row_id_start.IsValid(),
				              compaction.row_id_start.IsValid() ? compaction.row_id_start.GetIndex() + output_rows : 0);
				output_rows += info.row_count;
				output.Str(path.path);
				output.Bool(path.path_is_relative);
				output.Str("parquet");
				output.U64(info.row_count);
				output.U64(info.file_size_bytes);
				output.U64(info.footer_size.IsValid() ? info.footer_size.GetIndex() : 0);
				output.OptStr(!info.encryption_key.empty(), info.encryption_key);
				request.AddDetail(kRewrittenFileDetail, output);
				AddFileColumnStats(request, info);
			}
		}
	}
}

void MoraineMetadataManager::ReconcileCreatedEntries(const MoraineCommitReceipt &receipt) {
	duckdb::ducklake_entry_oids_t oids;
	for (size_t index = 0; index < receipt.created_len; index++) {
		auto &created = receipt.created[index];
		for (auto &change : captured_changes) {
			if (change.id != created.placeholder || change.oid == 0) {
				continue;
			}
			if (change.kind == CapturedChange::Kind::CreateSchema && created.kind == 0) {
				oids[{duckdb::CatalogType::SCHEMA_ENTRY, created.id}] = change.oid;
			} else if (change.kind == CapturedChange::Kind::CreateTable && created.kind == 1) {
				oids[{duckdb::CatalogType::TABLE_ENTRY, created.id}] = change.oid;
			} else if (change.kind == CapturedChange::Kind::CreateView && created.kind == 3) {
				oids[{duckdb::CatalogType::VIEW_ENTRY, created.id}] = change.oid;
			} else if (change.kind == CapturedChange::Kind::CreateMacro && created.kind == 4) {
				oids[{change.entry_type, created.id}] = change.oid;
			}
		}
	}
	if (!oids.empty()) {
		transaction.GetCatalog().SetEntryOids(oids);
	}
}

bool MoraineMetadataManager::TypedCommitsEnabled() const {
	auto context = transaction.context.lock();
	return context && SettingEnabled(*context, "moraine_typed_commits");
}

bool MoraineMetadataManager::CanSkipSnapshotFetch(const duckdb::TransactionChangeInformation &changes) const {
	if (TypedCommitsEnabled()) {
		return false;
	}
	return duckdb::DuckLakeMetadataManager::CanSkipSnapshotFetch(changes);
}

duckdb::idx_t MoraineMetadataManager::SetConfigOption(const duckdb::DuckLakeConfigOption &option) {
	options_changed = true;
	return duckdb::DuckLakeMetadataManager::SetConfigOption(option);
}

bool MoraineMetadataManager::ResetConfigOption(const duckdb::DuckLakeConfigOption &option) {
	options_changed = true;
	return duckdb::DuckLakeMetadataManager::ResetConfigOption(option);
}

bool MoraineMetadataManager::TypedRouteSupports(duckdb::DuckLakeTransaction &flush_transaction,
                                                const duckdb::TransactionChangeInformation &changes) const {
	if (unsupported_ddl || changes.HasRefChanges() || !changes.expired_snapshots.empty()) {
		return false;
	}
	for (auto &change : captured_changes) {
		if (change.awaiting_column) {
			return false;
		}
	}
	// A delete that matched no rows still conflicts with a concurrent insert,
	// which only DuckLake's own check expresses.
	for (auto &table_id : changes.tables_delete_attempted) {
		if (!changes.tables_deleted_from.count(table_id) && !changes.tables_deleted_inlined.count(table_id)) {
			return false;
		}
	}
	if (flush_transaction.ExpiresSnapshotsOnCommit() || !flush_transaction.GetNewNameMaps().name_maps.empty() ||
	    options_changed || !flush_transaction.GetFlushedInlinedFileDeletions().empty()) {
		return false;
	}
	// One flushed inline table per table: the flushed files of a table all
	// belong to it, and the request cannot split them further.
	duckdb::unordered_set<uint64_t> flushed_tables;
	for (auto &flushed : flush_transaction.GetFlushedInlinedTables()) {
		auto parsed = ParseInlinedDataTableName(flushed.inlined_table.table_name.GetIdentifierName());
		if (!parsed || !flushed_tables.insert(parsed->table_id).second) {
			return false;
		}
	}
	bool publishes = !captured_changes.empty() || !dropped_files.empty();
	for (auto &entry : flush_transaction.GetLocalChanges().Changes()) {
		auto &table_changes = entry.second;
		bool created_here = created_tables.count(entry.first.index) > 0;
		if (duckdb::DuckLakeTransaction::IsTransactionLocal(entry.first.index) && !created_here) {
			return false;
		}
		for (auto &compaction : table_changes.compactions) {
			bool compacts = compaction.type == duckdb::CompactionType::MERGE_ADJACENT_TABLES ||
			                compaction.type == duckdb::CompactionType::REWRITE_DELETES;
			if (!compacts || compaction.source_files.empty()) {
				return false;
			}
		}
		if (!table_changes.compactions.empty()) {
			publishes = true;
		}
		for (auto &file_entry : table_changes.new_delete_files) {
			for (auto &file : file_entry.second) {
				// A replacing file dates its deletions; any other dated file is a flush.
				bool replacing = file.overwritten_delete_file.delete_file_id.IsValid();
				if (file.source != duckdb::DeleteFileSource::REGULAR ||
				    (!replacing && (file.begin_snapshot.IsValid() || file.max_snapshot.IsValid())) ||
				    (replacing && !file.begin_snapshot.IsValid()) || file.format != duckdb::DeleteFileFormat::PARQUET ||
				    duckdb::DuckLakeTransaction::IsTransactionLocal(file.data_file_id.index)) {
					return false;
				}
			}
		}
		if (!table_changes.new_delete_files.empty() || !table_changes.new_inlined_data_deletes.empty() ||
		    (table_changes.new_inlined_file_deletes && !table_changes.new_inlined_file_deletes->file_deletes.empty())) {
			publishes = true;
		}
		if (table_changes.new_inlined_data && table_changes.new_inlined_data->HasPreservedRowIds()) {
			return false;
		}
		for (auto &file : table_changes.new_data_files) {
			bool flushed = file.flush_row_id_start.IsValid();
			if (!file.delete_files.empty() || file.mapping_id.IsValid() || !file.created_by_ducklake ||
			    (flushed && !flushed_tables.count(entry.first.index)) ||
			    (!flushed && file.max_partial_file_snapshot.IsValid())) {
				return false;
			}
		}
		if (!table_changes.new_data_files.empty() ||
		    (table_changes.new_inlined_data && table_changes.new_inlined_data->data)) {
			if (!created_here) {
				auto current = flush_transaction.GetCatalog().GetTableStats(flush_transaction, entry.first);
				if (!current || current->record_count_unknown) {
					return false;
				}
			}
			publishes = true;
		}
	}
	return publishes;
}

void MoraineMetadataManager::FlushChangesTyped(duckdb::DuckLakeTransaction &flush_transaction,
                                               duckdb::DuckLakeSnapshot transaction_snapshot,
                                               const duckdb::TransactionChangeInformation &transaction_changes) {
	RecordDrivingContext();
	auto &lake = transaction.GetCatalog();
	auto &context = *transaction.GetConnection().context;
	auto &catalog = ResolveMoraineCatalog(context, lake.MetadataDatabaseName());

	RequestHandle request;
	{
		auto &commit_info = flush_transaction.GetCommitInfo();
		CellRecord record;
		OptValue(record, commit_info.author);
		OptValue(record, commit_info.commit_message);
		OptValue(record, commit_info.commit_extra_info);
		request.Add(kSetCommitInfo, record);
	}

	for (auto &dropped : dropped_files) {
		CellRecord record;
		record.U64(dropped.first);
		record.U64(dropped.second);
		request.Add(kExpireDataFile, record);
	}
	uint64_t placeholder = 1;
	for (auto &entry : flush_transaction.GetLocalChanges().Changes()) {
		auto table_id = entry.first;
		auto &table_changes = entry.second;
		for (auto &delete_entry : table_changes.new_inlined_data_deletes) {
			for (auto row_id : delete_entry.second->rows) {
				CellRecord record;
				record.Existing(table_id.index);
				record.U64(row_id);
				request.Add(kInlineDelete, record);
			}
		}
		if (table_changes.new_inlined_file_deletes) {
			for (auto &file_entry : table_changes.new_inlined_file_deletes->file_deletes) {
				if (file_entry.second.empty()) {
					continue;
				}
				CellRecord record;
				record.Existing(table_id.index);
				record.Existing(file_entry.first);
				for (auto row_id : file_entry.second) {
					record.U64(row_id);
				}
				request.Add(kInlineFileDelete, record);
			}
		}
		if (table_changes.new_delete_files.empty()) {
			continue;
		}
		auto table_entry = lake.GetEntryById(flush_transaction, transaction_snapshot, table_id);
		if (!table_entry) {
			throw duckdb::InternalException("moraine: typed commit lost table %llu", table_id.index);
		}
		auto &table = table_entry->Cast<duckdb::DuckLakeTableEntry>();
		for (auto &file_entry : table_changes.new_delete_files) {
			for (auto &file : file_entry.second) {
				auto path = duckdb::DuckLakeMetadataManager::GetRelativePath(file.file_name, table.DataPath(),
				                                                             lake.Separator());
				CellRecord record;
				record.U64(placeholder++);
				record.Existing(table_id.index);
				record.Existing(file.data_file_id.index);
				record.Str(path.path);
				record.Bool(path.path_is_relative);
				record.Str(duckdb::DeleteFileFormatToString(file.format));
				record.U64(file.delete_count);
				record.U64(file.file_size_bytes);
				record.U64(file.footer_size);
				record.OptStr(!file.encryption_key.empty(), file.encryption_key);
				if (file.overwritten_delete_file.delete_file_id.IsValid()) {
					// The superseded delete file's record goes, and its file is
					// scheduled for removal by its data-path-relative path.
					auto removed = duckdb::DuckLakeMetadataManager::GetRelativePath(file.overwritten_delete_file.path,
					                                                                lake.DataPath(), lake.Separator());
					record.U64(file.overwritten_delete_file.delete_file_id.index);
					record.Str(removed.path);
					record.Bool(removed.path_is_relative);
					record.U64(file.begin_snapshot.GetIndex());
				}
				request.Add(kRegisterDeleteFile, record);
			}
		}
	}
	AddCapturedChanges(captured_changes, request);
	bool schema_changed = flush_transaction.SchemaChangesMade();
	AddFlushes(flush_transaction, transaction_snapshot, &request);
	AddMerges(flush_transaction, transaction_snapshot, &request);
	AddRewrites(flush_transaction, transaction_snapshot, &request);
	for (auto &entry : flush_transaction.GetLocalChanges().Changes()) {
		auto table_id = entry.first;
		auto &table_changes = entry.second;
		bool has_inline = table_changes.new_inlined_data && table_changes.new_inlined_data->data;
		if (table_changes.new_data_files.empty() && !has_inline) {
			continue;
		}
		bool created_here = created_tables.count(table_id.index) > 0;
		auto table_ref = [&](CellRecord &record) {
			if (created_here) {
				record.Created(table_id.index);
			} else {
				record.Existing(table_id.index);
			}
		};
		duckdb::DuckLakeNewGlobalStats before;
		if (!created_here) {
			auto current = lake.GetTableStats(flush_transaction, table_id);
			if (!current) {
				throw duckdb::InternalException("moraine: typed commit lost the statistics of table %llu",
				                                table_id.index);
			}
			before.stats = *current;
			before.initialized = true;
		}
		auto after = before;

		duckdb::optional_ptr<const duckdb::DuckLakeTableEntry> table_entry;
		if (created_here) {
			table_entry = local_tables[table_id.index];
		} else if (auto committed = lake.GetEntryById(flush_transaction, transaction_snapshot, table_id)) {
			table_entry = &committed->Cast<duckdb::DuckLakeTableEntry>();
		}
		if (!table_entry) {
			throw duckdb::InternalException("moraine: typed commit lost table %llu", table_id.index);
		}
		auto &table = *table_entry;

		for (auto &file : table_changes.new_data_files) {
			auto snapshot = transaction_snapshot;
			auto info =
			    duckdb::DuckLakeTransaction::BuildDataFileInfo(file, snapshot, table_id, duckdb::optional_idx());
			after.stats.MergeFileStats(file, info.column_stats);
			if (file.flush_row_id_start.IsValid()) {
				// Registered with its flush above; only its statistics fold in here.
				continue;
			}
			auto path =
			    duckdb::DuckLakeMetadataManager::GetRelativePath(info.file_name, table.DataPath(), lake.Separator());

			CellRecord record;
			record.U64(placeholder++);
			table_ref(record);
			record.Str(path.path);
			record.Bool(path.path_is_relative);
			record.Str("parquet");
			record.U64(info.row_count);
			record.U64(info.file_size_bytes);
			record.U64(info.footer_size.IsValid() ? info.footer_size.GetIndex() : 0);
			record.OptStr(!info.encryption_key.empty(), info.encryption_key);
			request.Add(kRegisterDataFile, record);
			if (created_here) {
				// The file names the table's columns by DuckLake's pre-order field
				// ids, which the commit allocates afresh in the same order.
				for (auto &column : info.column_stats) {
					CellRecord reference;
					reference.U64(column.first.index);
					reference.U64(2);
					reference.U64(table_id.index);
					reference.U64(column.first.index - 1);
					request.AddDetail(kColumnRefDetail, reference);
				}
			}

			for (auto &partition : info.partition_values) {
				CellRecord value;
				value.Str(partition.partition_value.IsNull() ? std::string() : partition.partition_value.ToString());
				request.AddDetail(kPartitionValueDetail, value);
			}
			for (auto &column : info.column_stats) {
				auto &stats = column.second;
				CellRecord detail;
				detail.U64(column.first.index);
				detail.U64(stats.column_size_bytes);
				bool counts = stats.has_null_count && stats.has_num_values && stats.null_count <= stats.num_values;
				detail.OptU64(counts, stats.num_values - stats.null_count);
				detail.OptU64(counts, stats.null_count);
				detail.OptStr(stats.has_min, stats.min);
				detail.OptStr(stats.has_max, stats.max);
				detail.OptBool(stats.has_contains_nan, stats.contains_nan);
				std::string extra;
				bool has_extra =
				    stats.extra_stats && !stats.ExtraStatsUnknown() && stats.extra_stats->TrySerialize(extra);
				detail.OptStr(has_extra, extra);
				request.AddDetail(kColumnStatsDetail, detail);
			}
		}

		if (has_inline) {
			auto &inlined = *table_changes.new_inlined_data;
			for (auto &column : inlined.column_stats) {
				after.stats.MergeStats(column.first, column.second);
			}
			auto count = inlined.Count();
			after.stats.record_count += count;
			after.stats.next_row_id += count;

			uint64_t schema_version;
			if (created_here || transaction_changes.altered_tables_with_schema_version_changes.count(table_id)) {
				// The commit mints the version the table's new shape carries.
				schema_version = transaction_snapshot.schema_version + 1;
			} else {
				auto versions = GetTableSchemaVersions(table_id, transaction_snapshot);
				schema_version = InlineSchemaVersion(
				    table, versions.last_change.IsValid() ? versions.last_change.GetIndex() : 0, transaction_snapshot);
			}
			std::vector<DecodedInlineColumn> user_columns;
			for (auto &column : table.GetColumns().Logical()) {
				user_columns.push_back(DecodedInlineColumn {column.Name().GetIdentifierName(), column.Type()});
			}
			ArrowBytes schema(EncodeInlineSchema(context, user_columns));
			for (auto &chunk : inlined.data->Chunks()) {
				ArrowBytes body(EncodeInlineChunkRows(context, chunk, 0, 0, chunk.size()));
				MoraineError error {};
				if (moraine_commit_request_inline_insert(request.request, created_here ? 1 : 0, table_id.index,
				                                         schema_version, schema.bytes.data, schema.bytes.len,
				                                         body.bytes.data, body.bytes.len, chunk.size(), false, 0,
				                                         &error) != MORAINE_OK) {
					ThrowMoraineError(error);
				}
			}
		}

		auto before_info = duckdb::DuckLakeTransaction::ConvertNewGlobalStats(table_id, before);
		auto after_info = duckdb::DuckLakeTransaction::ConvertNewGlobalStats(table_id, after);
		if (!created_here) {
			// A created table's counts come from the files the commit registers.
			CellRecord record;
			record.Existing(table_id.index);
			record.U64(after_info.record_count);
			record.U64(after_info.table_size_bytes);
			record.U64(before_info.record_count);
			record.U64(before_info.table_size_bytes);
			request.Add(kUpdateTableStats, record);
		}
		// The core drops a table's column bounds with a dropped file; DuckLake's
		// merged bounds would put the dropped rows' bounds back.
		bool dropped_from = false;
		for (auto &dropped : dropped_files) {
			dropped_from |= dropped.first == table_id.index;
		}
		for (auto &column : after_info.column_stats) {
			if (dropped_from) {
				break;
			}
			CellRecord record;
			table_ref(record);
			if (created_here) {
				record.U64(2);
				record.U64(table_id.index);
				record.U64(column.column_id.index - 1);
			} else {
				record.ExistingColumn(column.column_id.index);
			}
			ColumnStatsCells(record, column);
			if (auto *baseline = FindColumn(before_info, column.column_id)) {
				ColumnStatsCells(record, *baseline);
			}
			request.Add(kUpdateColumnStats, record);
		}
	}

	MoraineCommitReceipt receipt {};
	MoraineError error {};
	auto code = moraine_commit_request_submit(catalog.Handle(), request.request, transaction_snapshot.snapshot_id,
	                                          &receipt, moraine_shim_is_interrupted, &context, &error);
	if (code == MORAINE_COMMIT_OUTCOME_UNKNOWN) {
		// The write may have landed: the files it names must survive rollback.
		flush_transaction.SetFilesOwnedByClient();
		ThrowMoraineError(error);
	}
	if (code != MORAINE_OK) {
		ThrowMoraineError(error);
	}
	if (receipt.has_snapshot) {
		lake.SetCommittedSnapshotId(receipt.snapshot_id);
	}
	ReconcileCreatedEntries(receipt);
	moraine_commit_receipt_free(&receipt);
	flush_transaction.ApplyServerSideCommit(transaction_snapshot.schema_version + (schema_changed ? 1 : 0));
}

} // namespace moraine_duckdb
