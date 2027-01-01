// One pinned Moraine read scope, and the maintenance request it collects, per
// DuckDB transaction.
#pragma once

#include "duckdb.hpp"

#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/transaction_manager.hpp"

#include "metadata_tables.hpp"
#include "moraine_abi.h"

#include <functional>
#include <mutex>
#include <map>
#include <optional>
#include <tuple>
#include <unordered_map>
#include <vector>

namespace moraine_duckdb {

class AppliedReads;
class MoraineCatalog;

// Schema catalog entries must outlive every reference returned within the transaction.
class MoraineTransaction : public duckdb::Transaction {
public:
	MoraineTransaction(duckdb::TransactionManager &manager, duckdb::ClientContext &context,
	                   MoraineSnapshotHandle *snapshot, MoraineCatalogHandle *catalog_handle);
	~MoraineTransaction() override;

	MoraineSnapshotHandle *Snapshot() const {
		return snapshot_;
	}

	MoraineCatalogHandle *ReadHandle() const {
		auto scoped = moraine_snapshot_read_handle(snapshot_);
		return scoped ? scoped : catalog_handle_;
	}

	bool SchemasLoaded() const {
		return schemas_loaded_;
	}
	void SetSchemasLoaded() {
		schemas_loaded_ = true;
	}
	duckdb::optional_ptr<duckdb::SchemaCatalogEntry> GetCachedSchema(uint64_t schema_id) const;
	void PutSchema(uint64_t schema_id, duckdb::unique_ptr<duckdb::SchemaCatalogEntry> entry);
	void ForEachSchema(const std::function<void(duckdb::SchemaCatalogEntry &)> &callback) const;

	// Releases the snapshot once, including during destructor cleanup.
	void ReleaseSnapshot();

	// Registers the transaction with the session driving it. `applied` says
	// the snapshot reads commits that may not be durable yet, `writing` that
	// the transaction began with a write.
	void DrivenBy(duckdb::shared_ptr<AppliedReads> session, bool applied, bool writing);

	// Waits, before a commit that submits nothing for it, until what the
	// transaction reported is durable.
	void SettleCommit(duckdb::ClientContext &context);

	// A statement that may have read from the snapshot is about to run.
	void Executes() {
		executed_ = true;
	}

	// Whether the transaction began with a write, so that a retry of it reads
	// applied state.
	bool BeganWriting() const {
		return began_writing_;
	}

	// Records the answer to a submitted commit: a refusal, or one that minted
	// a snapshot, which is durable and with it everything the transaction
	// read.
	void Answered(bool vouched) {
		vouched_ = vouched;
	}

	bool Unsettled() const {
		return applied_ && !vouched_;
	}

	// Waits until what the snapshot read is durable. Throws if interrupted.
	void Settle(duckdb::ClientContext &context);

	// As `Settle`, for a rollback: it reports a failure anyway, has no
	// context to be interrupted through, and waits only briefly.
	void SettleRollback();

	// Resolves the pinned store stamp once; false if absent or released.
	bool SnapshotStamp(uint64_t &snapshot_id, uint64_t &batch_seq);

	// The request the transaction's snapshot expiry and file cleanup collect
	// into, opened on first use and submitted when the transaction commits.
	MoraineCommitRequestHandle *MaintenanceRequest();

	// Receives each name-mapping id the maintenance commit reclaims; the
	// receiver must outlive the commit.
	void OnReclaimedMapping(std::function<void(uint64_t)> receiver);

	// The collected request and its receiver, ownership transferred to the
	// caller; the request is null when none was opened.
	struct PendingMaintenance {
		MoraineCommitRequestHandle *request = nullptr;
		std::function<void(uint64_t)> on_reclaimed_mapping;
	};
	PendingMaintenance TakeMaintenance();

private:
	MoraineSnapshotHandle *snapshot_;
	MoraineCatalogHandle *catalog_handle_;
	duckdb::shared_ptr<AppliedReads> session_;
	bool applied_ = false;
	bool executed_ = false;
	bool began_writing_ = false;
	bool vouched_ = false;
	bool schemas_loaded_ = false;
	bool stamp_resolved_ = false;
	bool stamp_present_ = false;
	uint64_t stamp_snapshot_id_ = 0;
	uint64_t stamp_batch_seq_ = 0;
	std::unordered_map<uint64_t, duckdb::unique_ptr<duckdb::SchemaCatalogEntry>> schema_cache_;
	PendingMaintenance maintenance_;
	// Serializes opening and taking the maintenance request.
	std::mutex maintenance_lock_;
};

class MoraineTransactionManager : public duckdb::TransactionManager {
public:
	MoraineTransactionManager(duckdb::AttachedDatabase &db, MoraineCatalog &catalog);

	// The create_transaction_manager_t the storage extension registers.
	static duckdb::unique_ptr<duckdb::TransactionManager>
	Create(duckdb::optional_ptr<duckdb::StorageExtensionInfo> storage_info, duckdb::AttachedDatabase &db,
	       duckdb::Catalog &catalog);

	duckdb::Transaction &StartTransaction(duckdb::ClientContext &context) override;
	duckdb::ErrorData CommitTransaction(duckdb::ClientContext &context, duckdb::Transaction &transaction) override;
	void RollbackTransaction(duckdb::Transaction &transaction) override;
	void Checkpoint(duckdb::ClientContext &context, bool force = false) override;

private:
	MoraineCatalog &catalog_;
	std::mutex lock_;
	std::vector<duckdb::unique_ptr<duckdb::Transaction>> active_transactions_;
};

} // namespace moraine_duckdb
