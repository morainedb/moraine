// Reads of commits that are applied and not yet durable.
//
// A read is served durable state, so that nothing a session saw is gone after
// a crash. A transaction that writes needs the newest state instead: planned
// against an older one it loses to every commit still on its way to storage,
// and two sessions writing one table starve each other. Its own commit is
// acknowledged only once durable, and everything it read is durable then too.
// Until then nothing it read may leave the session, which is what this tracks.
#pragma once

#include "duckdb.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <mutex>
#include <vector>

namespace moraine_duckdb {

class MoraineTransaction;

// The open transactions of one session, registered on the context whose
// statements drive them.
class AppliedReads : public duckdb::ClientContextState {
public:
	static constexpr const char *KEY = "moraine_applied_reads";

	// Whether the transaction the running statement opens may read applied
	// state: an INSERT, UPDATE, DELETE or MERGE that returns no rows. Judged
	// by its text, since it opens the transaction to be bound;
	// `BeforeExecution` judges the plan.
	static bool Allowed(duckdb::ClientContext &context);

	// Whether the running statement looks like one of those, by its first
	// word alone: it decides only how soon a refusal is answered.
	static bool BeginsWriting(duckdb::ClientContext &context);

	// Called with a bound plan. Waits until what the session's transactions
	// read is durable, unless the plan only writes to the lake they read.
	static void BeforeExecution(duckdb::ClientContext &context, const duckdb::LogicalOperator &plan);

	// Judges each later statement of an explicit transaction: one prepared
	// before may run without being planned again.
	void StatementBegin(duckdb::ClientContext &context) override;

	void Add(MoraineTransaction &transaction);
	void Remove(MoraineTransaction &transaction);

private:
	std::mutex lock_;
	std::vector<MoraineTransaction *> open_;
};

} // namespace moraine_duckdb
