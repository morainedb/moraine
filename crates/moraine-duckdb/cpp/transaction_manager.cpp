#include "transaction_manager.hpp"

#include "duckdb/common/allocator.hpp"

#include "applied_reads.hpp"
#include "catalog.hpp"
#include "fault.hpp"
#include "metadata_manager.hpp"

#include <mutex>
#include <unordered_map>
#include <vector>

namespace moraine_duckdb {

MoraineTransaction::MoraineTransaction(duckdb::TransactionManager &manager, duckdb::ClientContext &context,
                                       MoraineSnapshotHandle *snapshot, MoraineCatalogHandle *catalog_handle)
    : duckdb::Transaction(manager, context), snapshot_(snapshot), catalog_handle_(catalog_handle) {
}

bool MoraineTransaction::SnapshotStamp(uint64_t &snapshot_id, uint64_t &batch_seq) {
	if (!stamp_resolved_) {
		stamp_resolved_ = true;
		if (snapshot_ != nullptr) {
			MoraineError err {};
			stamp_present_ =
			    moraine_snapshot_stamp(snapshot_, &stamp_snapshot_id_, &stamp_batch_seq_, &err) == MORAINE_OK;
			if (!stamp_present_ && err.message != nullptr) {
				moraine_error_free(err.message);
			}
		}
	}
	snapshot_id = stamp_snapshot_id_;
	batch_seq = stamp_batch_seq_;
	return stamp_present_;
}

MoraineTransaction::~MoraineTransaction() {
	// Release resources if normal transaction teardown did not.
	ReleaseSnapshot();
	if (maintenance_.request != nullptr) {
		moraine_commit_request_free(maintenance_.request);
		maintenance_.request = nullptr;
	}
}

MoraineCommitRequestHandle *MoraineTransaction::MaintenanceRequest() {
	std::lock_guard<std::mutex> guard(maintenance_lock_);
	if (maintenance_.request == nullptr) {
		MoraineError err {};
		if (moraine_commit_request_new(&maintenance_.request, &err) != MORAINE_OK) {
			ThrowMoraineError(err);
		}
	}
	return maintenance_.request;
}

void MoraineTransaction::OnReclaimedMapping(std::function<void(uint64_t)> receiver) {
	std::lock_guard<std::mutex> guard(maintenance_lock_);
	maintenance_.on_reclaimed_mapping = std::move(receiver);
}

MoraineTransaction::PendingMaintenance MoraineTransaction::TakeMaintenance() {
	std::lock_guard<std::mutex> guard(maintenance_lock_);
	PendingMaintenance taken = std::move(maintenance_);
	maintenance_ = PendingMaintenance();
	return taken;
}

duckdb::optional_ptr<duckdb::SchemaCatalogEntry> MoraineTransaction::GetCachedSchema(uint64_t schema_id) const {
	auto it = schema_cache_.find(schema_id);
	if (it == schema_cache_.end()) {
		return nullptr;
	}
	return it->second.get();
}

void MoraineTransaction::PutSchema(uint64_t schema_id, duckdb::unique_ptr<duckdb::SchemaCatalogEntry> entry) {
	schema_cache_[schema_id] = std::move(entry);
}

void MoraineTransaction::ForEachSchema(const std::function<void(duckdb::SchemaCatalogEntry &)> &callback) const {
	for (auto &entry : schema_cache_) {
		callback(*entry.second);
	}
}

void MoraineTransaction::DrivenBy(duckdb::shared_ptr<AppliedReads> session, bool applied, bool writing) {
	applied_ = applied;
	began_writing_ = writing;
	session->Add(*this);
	session_ = std::move(session);
}

void MoraineTransaction::SettleCommit(duckdb::ClientContext &context) {
	// A statement only prepared reports no data.
	if (executed_) {
		Settle(context);
	}
}

void MoraineTransaction::Settle(duckdb::ClientContext &context) {
	if (!Unsettled() || snapshot_ == nullptr) {
		return;
	}
	MoraineError err {};
	if (moraine_snapshot_settle(snapshot_, false, moraine_shim_is_interrupted, &context, &err) != MORAINE_OK) {
		ThrowMoraineError(err);
	}
	applied_ = false;
}

void MoraineTransaction::SettleRollback() {
	if (Unsettled() && snapshot_ != nullptr) {
		moraine_snapshot_settle(snapshot_, true, nullptr, nullptr, nullptr);
	}
}

void MoraineTransaction::ReleaseSnapshot() {
	if (session_) {
		session_->Remove(*this);
		session_ = nullptr;
	}
	if (snapshot_ != nullptr) {
		moraine_snapshot_free(snapshot_);
		snapshot_ = nullptr;
	}
}

MoraineTransactionManager::MoraineTransactionManager(duckdb::AttachedDatabase &db, MoraineCatalog &catalog)
    : duckdb::TransactionManager(db), catalog_(catalog) {
}

duckdb::unique_ptr<duckdb::TransactionManager>
MoraineTransactionManager::Create(duckdb::optional_ptr<duckdb::StorageExtensionInfo>, duckdb::AttachedDatabase &db,
                                  duckdb::Catalog &catalog) {
	return duckdb::make_uniq<MoraineTransactionManager>(db, catalog.Cast<MoraineCatalog>());
}

duckdb::Transaction &MoraineTransactionManager::StartTransaction(duckdb::ClientContext &context) {
	MoraineSnapshotHandle *snapshot = nullptr;
	MoraineError err {};
	auto parent_state = context.registered_state->Get<ParentContextState>(ParentContextState::KEY);
	auto parent = parent_state ? parent_state->parent.lock() : nullptr;
	bool applied = parent && moraine_commit_pending(catalog_.Handle()) && AppliedReads::Allowed(*parent);
	auto open = applied ? moraine_snapshot_scoped_applied : moraine_snapshot_scoped;
	auto code = open(catalog_.Handle(), &snapshot, moraine_shim_is_interrupted, &context, &err);
	// Drain diagnostics for read-only workloads too.
	DrainMoraineLogs(context);
	if (code != MORAINE_OK) {
		ThrowMoraineError(err);
	}

	auto transaction = duckdb::make_uniq<MoraineTransaction>(*this, context, snapshot, catalog_.Handle());
	auto &transaction_ref = *transaction;
	if (parent) {
		transaction->DrivenBy(parent->registered_state->GetOrCreate<AppliedReads>(AppliedReads::KEY), applied,
		                      AppliedReads::BeginsWriting(*parent));
	}
	std::lock_guard<std::mutex> guard(lock_);
	active_transactions_.push_back(std::move(transaction));
	return transaction_ref;
}

duckdb::ErrorData MoraineTransactionManager::CommitTransaction(duckdb::ClientContext &context,
                                                               duckdb::Transaction &transaction) {
	// Drain diagnostics even when the commit fails.
	auto drain = [&context]() noexcept {
		DrainMoraineLogs(context);
	};
	try {
		transaction.Cast<MoraineTransaction>().SettleCommit(context);
	} catch (std::exception &ex) {
		RollbackTransaction(transaction);
		return duckdb::ErrorData(ex);
	}
	// Release the catalog lock before blocking on commit I/O.
	MoraineTransaction::PendingMaintenance maintenance;
	uint64_t baseline = 0;
	{
		std::lock_guard<std::mutex> guard(lock_);
		for (auto it = active_transactions_.begin(); it != active_transactions_.end(); ++it) {
			if (it->get() == &transaction) {
				auto &moraine_tx = it->get()->Cast<MoraineTransaction>();
				maintenance = moraine_tx.TakeMaintenance();
				uint64_t batch_seq = 0;
				moraine_tx.SnapshotStamp(baseline, batch_seq);
				moraine_tx.ReleaseSnapshot();
				active_transactions_.erase(it);
				break;
			}
		}
	}
	if (maintenance.request == nullptr) {
		drain();
		return duckdb::ErrorData();
	}
	std::unique_ptr<MoraineCommitRequestHandle, decltype(&moraine_commit_request_free)> owned_request(
	    maintenance.request, moraine_commit_request_free);
	MoraineCommitReceipt receipt {};
	MoraineError err {};
	// The commit runs on the metadata connection DuckLake holds; a fault the
	// driving session armed is read from that session.
	auto parent_state = context.registered_state->Get<ParentContextState>(ParentContextState::KEY);
	auto parent = parent_state ? parent_state->parent.lock() : nullptr;
	auto &faults = parent ? *parent : context;
	if (auto stall = TakeMoraineCommitStall(faults)) {
		moraine_fault_stall_next_commit(stall);
	}
	if (TakeMoraineDroppedCommitAck(faults)) {
		moraine_fault_drop_next_commit_ack();
	}
	// Cancellation before polling submits nothing. Once the call starts,
	// cancellation reports COMMIT_OUTCOME_UNKNOWN and the write may still land.
	// A maintenance request plans against the head it commits at, so the
	// pinned snapshot serves as its baseline.
	auto code = moraine_commit_request_submit(catalog_.Handle(), maintenance.request, baseline, &receipt,
	                                          moraine_shim_is_interrupted, &context, &err);
	if (code == MORAINE_OK && maintenance.on_reclaimed_mapping) {
		for (size_t index = 0; index < receipt.reclaimed_mappings_len; index++) {
			maintenance.on_reclaimed_mapping(receipt.reclaimed_mappings[index]);
		}
	}
	moraine_commit_receipt_free(&receipt);
	MoraineMemoryTally memory {};
	auto measured = code == MORAINE_OK && moraine_catalog_memory_tally(catalog_.Handle(), &memory) == MORAINE_OK;
	constexpr uint64_t ALLOCATOR_FLUSH_INDEX_ENTRIES = 100'000;
	constexpr uint64_t ALLOCATOR_FLUSH_STAGED_BYTES = 64ULL * 1024ULL * 1024ULL;
	if (code != MORAINE_OK || (measured && (memory.last_commit_index_entries >= ALLOCATOR_FLUSH_INDEX_ENTRIES ||
	                                        memory.last_commit_staged_bytes >= ALLOCATOR_FLUSH_STAGED_BYTES))) {
		duckdb::Allocator::FlushAll();
	}
	drain();
	if (code != MORAINE_OK) {
		try {
			ThrowMoraineError(err);
		} catch (std::exception &ex) {
			return duckdb::ErrorData(ex);
		}
	}
	return duckdb::ErrorData();
}

void MoraineTransactionManager::RollbackTransaction(duckdb::Transaction &transaction) {
	transaction.Cast<MoraineTransaction>().SettleRollback();
	MoraineTransaction::PendingMaintenance maintenance;
	{
		std::lock_guard<std::mutex> guard(lock_);
		for (auto it = active_transactions_.begin(); it != active_transactions_.end(); ++it) {
			if (it->get() == &transaction) {
				auto &moraine_tx = it->get()->Cast<MoraineTransaction>();
				maintenance = moraine_tx.TakeMaintenance();
				moraine_tx.ReleaseSnapshot();
				active_transactions_.erase(it);
				break;
			}
		}
	}
	if (maintenance.request != nullptr) {
		moraine_commit_request_free(maintenance.request);
	}
}

void MoraineTransactionManager::Checkpoint(duckdb::ClientContext &, bool) {
	// Commits publish durable checkpoints through the core.
}

} // namespace moraine_duckdb
