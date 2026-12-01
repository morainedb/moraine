#include "metadata_manager.hpp"

#include "catalog.hpp"
#include "inline_tables.hpp"
#include "settings.hpp"
#include "transaction_manager.hpp"

#include "common/ducklake_util.hpp"
#include "storage/ducklake_catalog.hpp"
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
constexpr int32_t kRegisterDeleteFile = 21;
constexpr int32_t kInlineDelete = 29;
constexpr int32_t kInlineFileDelete = 32;
constexpr int32_t kUpdateTableStats = 23;
constexpr int32_t kUpdateColumnStats = 24;
constexpr int32_t kSetCommitInfo = 31;
constexpr int32_t kPartitionValueDetail = 5;
constexpr int32_t kColumnStatsDetail = 6;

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
	bool catalog_changes = !changes.created_schemas.empty() || !changes.dropped_schemas.empty() ||
	                       !changes.created_tables.empty() || !changes.created_scalar_macros.empty() ||
	                       !changes.created_table_macros.empty() || !changes.altered_tables.empty() ||
	                       !changes.altered_views.empty() || !changes.dropped_tables.empty() ||
	                       !changes.dropped_views.empty() || !changes.dropped_scalar_macros.empty() ||
	                       !changes.dropped_table_macros.empty();
	bool maintenance = !changes.tables_flushed_inlined.empty() || !changes.tables_compacted.empty() ||
	                   !changes.tables_merge_adjacent.empty() || !changes.tables_rewrite_delete.empty();
	if (catalog_changes || maintenance || changes.HasRefChanges() || !changes.expired_snapshots.empty()) {
		return false;
	}
	// A delete that matched no rows still conflicts with a concurrent insert,
	// which only DuckLake's own check expresses.
	for (auto &table_id : changes.tables_delete_attempted) {
		if (!changes.tables_deleted_from.count(table_id) && !changes.tables_deleted_inlined.count(table_id)) {
			return false;
		}
	}
	if (flush_transaction.ExpiresSnapshotsOnCommit() || !flush_transaction.GetNewNameMaps().name_maps.empty() ||
	    options_changed) {
		return false;
	}
	bool publishes = false;
	for (auto &entry : flush_transaction.GetLocalChanges().Changes()) {
		auto &table_changes = entry.second;
		if (duckdb::DuckLakeTransaction::IsTransactionLocal(entry.first.index) || !table_changes.compactions.empty() ||
		    !table_changes.compacted_files.empty()) {
			return false;
		}
		for (auto &file_entry : table_changes.new_delete_files) {
			for (auto &file : file_entry.second) {
				// A second delete file on one data file replaces the first and
				// schedules it for removal, which the request cannot express yet.
				if (file.overwrites_existing_delete || file.overwritten_delete_file.delete_file_id.IsValid() ||
				    file.source != duckdb::DeleteFileSource::REGULAR || file.begin_snapshot.IsValid() ||
				    file.max_snapshot.IsValid() || file.format != duckdb::DeleteFileFormat::PARQUET ||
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
			if (!file.delete_files.empty() || file.max_partial_file_snapshot.IsValid() ||
			    file.flush_row_id_start.IsValid() || file.mapping_id.IsValid() || !file.created_by_ducklake) {
				return false;
			}
		}
		if (!table_changes.new_data_files.empty() ||
		    (table_changes.new_inlined_data && table_changes.new_inlined_data->data)) {
			auto current = flush_transaction.GetCatalog().GetTableStats(flush_transaction, entry.first);
			if (!current || current->record_count_unknown) {
				return false;
			}
			publishes = true;
		}
	}
	return publishes;
}

void MoraineMetadataManager::FlushChangesTyped(duckdb::DuckLakeTransaction &flush_transaction,
                                               duckdb::DuckLakeSnapshot transaction_snapshot,
                                               const duckdb::TransactionChangeInformation &) {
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
				request.Add(kRegisterDeleteFile, record);
			}
		}
	}
	for (auto &entry : flush_transaction.GetLocalChanges().Changes()) {
		auto table_id = entry.first;
		auto &table_changes = entry.second;
		bool has_inline = table_changes.new_inlined_data && table_changes.new_inlined_data->data;
		if (table_changes.new_data_files.empty() && !has_inline) {
			continue;
		}
		auto current = lake.GetTableStats(flush_transaction, table_id);
		if (!current) {
			throw duckdb::InternalException("moraine: typed commit lost the statistics of table %llu", table_id.index);
		}
		duckdb::DuckLakeNewGlobalStats before;
		before.stats = *current;
		before.initialized = true;
		auto after = before;

		auto table_entry = lake.GetEntryById(flush_transaction, transaction_snapshot, table_id);
		if (!table_entry) {
			throw duckdb::InternalException("moraine: typed commit lost table %llu", table_id.index);
		}
		auto &table = table_entry->Cast<duckdb::DuckLakeTableEntry>();

		for (auto &file : table_changes.new_data_files) {
			auto snapshot = transaction_snapshot;
			auto info =
			    duckdb::DuckLakeTransaction::BuildDataFileInfo(file, snapshot, table_id, duckdb::optional_idx());
			after.stats.MergeFileStats(file, info.column_stats);
			auto path =
			    duckdb::DuckLakeMetadataManager::GetRelativePath(info.file_name, table.DataPath(), lake.Separator());

			CellRecord record;
			record.U64(placeholder++);
			record.Existing(table_id.index);
			record.Str(path.path);
			record.Bool(path.path_is_relative);
			record.Str("parquet");
			record.U64(info.row_count);
			record.U64(info.file_size_bytes);
			record.U64(info.footer_size.IsValid() ? info.footer_size.GetIndex() : 0);
			record.OptStr(!info.encryption_key.empty(), info.encryption_key);
			request.Add(kRegisterDataFile, record);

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

			auto versions = GetTableSchemaVersions(table_id, transaction_snapshot);
			auto schema_version = InlineSchemaVersion(
			    table, versions.last_change.IsValid() ? versions.last_change.GetIndex() : 0, transaction_snapshot);
			std::vector<DecodedInlineColumn> user_columns;
			for (auto &column : table.GetColumns().Logical()) {
				user_columns.push_back(DecodedInlineColumn {column.Name().GetIdentifierName(), column.Type()});
			}
			ArrowBytes schema(EncodeInlineSchema(context, user_columns));
			for (auto &chunk : inlined.data->Chunks()) {
				ArrowBytes body(EncodeInlineChunkRows(context, chunk, 0, 0, chunk.size()));
				MoraineError error {};
				if (moraine_commit_request_inline_insert(
				        request.request, 0, table_id.index, schema_version, schema.bytes.data, schema.bytes.len,
				        body.bytes.data, body.bytes.len, chunk.size(), false, 0, &error) != MORAINE_OK) {
					ThrowMoraineError(error);
				}
			}
		}

		auto before_info = duckdb::DuckLakeTransaction::ConvertNewGlobalStats(table_id, before);
		auto after_info = duckdb::DuckLakeTransaction::ConvertNewGlobalStats(table_id, after);
		{
			CellRecord record;
			record.Existing(table_id.index);
			record.U64(after_info.record_count);
			record.U64(after_info.table_size_bytes);
			record.U64(before_info.record_count);
			record.U64(before_info.table_size_bytes);
			request.Add(kUpdateTableStats, record);
		}
		for (auto &column : after_info.column_stats) {
			CellRecord record;
			record.Existing(table_id.index);
			record.ExistingColumn(column.column_id.index);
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
	moraine_commit_receipt_free(&receipt);
	flush_transaction.ApplyServerSideCommit(transaction_snapshot.schema_version);
}

} // namespace moraine_duckdb
