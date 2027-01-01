#include "applied_reads.hpp"

#include "duckdb/common/enums/optimizer_type.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/statement/execute_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/transaction/transaction_manager.hpp"

#include "storage/ducklake_catalog.hpp"

#include "transaction_manager.hpp"

#include <algorithm>

namespace moraine_duckdb {

namespace {

// Whether `context` is running a query, whose text can be judged. The
// catalog can also be reached between queries.
bool RunsQuery(duckdb::ClientContext &context) {
	return context.transaction.HasActiveTransaction() &&
	       context.transaction.GetActiveQuery() != duckdb::MAXIMUM_QUERY_ID;
}

// The statement `context` is running, or null if its plan will not be seen.
duckdb::unique_ptr<duckdb::SQLStatement> RunningStatement(duckdb::ClientContext &context) {
	if (!RunsQuery(context) || !duckdb::Settings::Get<duckdb::EnableOptimizerSetting>(context) ||
	    duckdb::Optimizer::OptimizerDisabled(context, duckdb::OptimizerType::EXTENSION)) {
		return nullptr;
	}
	try {
		duckdb::Parser parser(context);
		parser.ParseQuery(context.GetCurrentQuery());
		return parser.statements.size() == 1 ? std::move(parser.statements[0]) : nullptr;
	} catch (std::exception &) {
		return nullptr;
	}
}

bool WritesWithoutReturning(duckdb::ClientContext &context, const duckdb::SQLStatement &statement) {
	if (statement.type == duckdb::StatementType::EXECUTE_STATEMENT) {
		auto &prepared = duckdb::ClientData::Get(context).prepared_statements;
		auto entry = prepared.find(statement.Cast<duckdb::ExecuteStatement>().name);
		return entry != prepared.end() && entry->second->unbound_statement &&
		       entry->second->unbound_statement->type != duckdb::StatementType::EXECUTE_STATEMENT &&
		       WritesWithoutReturning(context, *entry->second->unbound_statement);
	}
	switch (statement.type) {
	case duckdb::StatementType::INSERT_STATEMENT:
		return statement.Cast<duckdb::InsertStatement>().node->returning_list.empty();
	case duckdb::StatementType::UPDATE_STATEMENT:
		return statement.Cast<duckdb::UpdateStatement>().node->returning_list.empty();
	case duckdb::StatementType::DELETE_STATEMENT:
		return statement.Cast<duckdb::DeleteStatement>().node->returning_list.empty();
	case duckdb::StatementType::MERGE_INTO_STATEMENT:
		return statement.Cast<duckdb::MergeIntoStatement>().node->returning_list.empty();
	default:
		return false;
	}
}

// The table a plan writes without returning rows, or null.
duckdb::optional_ptr<duckdb::TableCatalogEntry> WrittenTable(const duckdb::LogicalOperator &plan) {
	switch (plan.type) {
	case duckdb::LogicalOperatorType::LOGICAL_INSERT: {
		auto &insert = plan.Cast<duckdb::LogicalInsert>();
		return insert.return_chunk ? nullptr : &insert.table;
	}
	case duckdb::LogicalOperatorType::LOGICAL_UPDATE: {
		auto &update = plan.Cast<duckdb::LogicalUpdate>();
		return update.return_chunk ? nullptr : &update.table;
	}
	case duckdb::LogicalOperatorType::LOGICAL_DELETE: {
		auto &remove = plan.Cast<duckdb::LogicalDelete>();
		return remove.return_chunk ? nullptr : &remove.table;
	}
	case duckdb::LogicalOperatorType::LOGICAL_MERGE_INTO: {
		auto &merge = plan.Cast<duckdb::LogicalMergeInto>();
		return merge.return_chunk ? nullptr : &merge.table;
	}
	default:
		return nullptr;
	}
}

} // namespace

bool AppliedReads::BeginsWriting(duckdb::ClientContext &context) {
	if (!RunsQuery(context)) {
		return false;
	}
	auto &query = context.GetCurrentQuery();
	auto start = query.find_first_not_of(" \t\r\n");
	if (start == std::string::npos) {
		return false;
	}
	auto word = duckdb::StringUtil::Lower(query.substr(start, 6));
	if (word == "execut") {
		return Allowed(context);
	}
	return word == "insert" || word == "update" || word == "delete" || word.substr(0, 5) == "merge";
}

bool AppliedReads::Allowed(duckdb::ClientContext &context) {
	auto statement = RunningStatement(context);
	return statement && WritesWithoutReturning(context, *statement);
}

void AppliedReads::BeforeExecution(duckdb::ClientContext &context, const duckdb::LogicalOperator &plan) {
	auto state = context.registered_state->Get<AppliedReads>(KEY);
	if (!state) {
		return;
	}
	// Preparing a statement runs nothing. Executing one plans it again, under
	// the EXECUTE, if it reads anything.
	if (plan.type == duckdb::LogicalOperatorType::LOGICAL_PREPARE) {
		return;
	}
	bool executes = plan.type == duckdb::LogicalOperatorType::LOGICAL_EXECUTE && plan.children.size() == 1;
	auto table = WrittenTable(executes ? *plan.children[0] : plan);
	duckdb::optional_ptr<const duckdb::Identifier> written;
	if (table && table->catalog.GetCatalogType() == "ducklake") {
		written = &table->catalog.Cast<duckdb::DuckLakeCatalog>().MetadataDatabaseName();
	}
	std::lock_guard<std::mutex> guard(state->lock_);
	for (auto transaction : state->open_) {
		bool writes = written && transaction->manager.GetDB().GetName() == *written;
		transaction->Executes();
		if (!writes) {
			transaction->Settle(context);
		}
	}
}

void AppliedReads::StatementBegin(duckdb::ClientContext &context) {
	std::lock_guard<std::mutex> guard(lock_);
	bool unsettled = false;
	for (auto transaction : open_) {
		unsettled = unsettled || transaction->Unsettled();
	}
	if (!unsettled) {
		return;
	}
	// The end of the transaction settles by itself.
	auto statement = RunningStatement(context);
	if (statement && (WritesWithoutReturning(context, *statement) ||
	                  statement->type == duckdb::StatementType::TRANSACTION_STATEMENT)) {
		return;
	}
	for (auto transaction : open_) {
		transaction->Settle(context);
	}
}

void AppliedReads::Add(MoraineTransaction &transaction) {
	std::lock_guard<std::mutex> guard(lock_);
	open_.push_back(&transaction);
}

void AppliedReads::Remove(MoraineTransaction &transaction) {
	std::lock_guard<std::mutex> guard(lock_);
	open_.erase(std::remove(open_.begin(), open_.end(), &transaction), open_.end());
}

} // namespace moraine_duckdb
