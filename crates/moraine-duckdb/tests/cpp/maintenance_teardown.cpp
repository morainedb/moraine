#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"

#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <thread>

using namespace duckdb;

static void Require(bool condition, const std::string &message) {
	if (!condition) {
		throw std::runtime_error(message);
	}
}

static unique_ptr<QueryResult> Query(Connection &connection, const std::string &sql) {
	auto result = connection.Query(sql);
	Require(!result->HasError(), sql + ": " + result->GetError());
	return result;
}

static std::mutex hold_lock;
static std::condition_variable hold_signal;
static bool pass_held = false;
static bool pass_released = false;

// Holds the first pass inside a step until the host has gone.
static void Hold(DataChunk &input, ExpressionState &, Vector &result) {
	{
		std::unique_lock<std::mutex> guard(hold_lock);
		if (!pass_held) {
			pass_held = true;
			hold_signal.notify_all();
			hold_signal.wait(guard, []() { return pass_released; });
		}
	}
	for (idx_t row = 0; row < input.size(); ++row) {
		result.SetValue(row, Value::UBIGINT(1));
	}
}

// A pass outlives every host reference to the database, so the database —
// and the scheduler with it — is torn down on the scheduler's own thread.
// The process survives it and the lake is intact.
static void CheckTeardownOnOwnThread(const std::string &extension, const std::filesystem::path &directory) {
	const auto store = SQLString::ToString("ducklake:moraine:" + (directory / "store").string());
	const auto data = SQLString::ToString((directory / "data").string());

	DBConfig config;
	config.SetOptionByName("allow_unsigned_extensions", Value(true));
	auto database = make_uniq<DuckDB>(nullptr, &config);
	auto host = make_uniq<Connection>(*database);

	host->BeginTransaction();
	ScalarFunction hold("maintenance_hold", {LogicalType::VARCHAR}, LogicalType::UBIGINT, Hold);
	hold.SetVolatile();
	hold.SetFallible();
	CreateScalarFunctionInfo info(hold);
	Catalog::GetSystemCatalog(*host->context).CreateFunction(*host->context, info);
	host->Commit();

	Query(*host, "LOAD " + SQLString::ToString(extension) + "; ATTACH " + store + " AS lake (DATA_PATH " + data +
	                 ", META_MAINTENANCE_FLUSH_INLINED_DATA true, META_MAINTENANCE_INTERVAL 1)");
	Query(*host, "CREATE TABLE lake.held(value BIGINT); INSERT INTO lake.held VALUES (42)");
	Query(*host,
	      "CREATE MACRO ducklake_flush_inlined_data(lake_name, table_name := NULL, schema_name := NULL) AS TABLE "
	      "SELECT *, maintenance_hold(table_name) AS held "
	      "FROM system.main.ducklake_flush_inlined_data(lake_name, table_name => table_name, schema_name => "
	      "schema_name)");

	// Registered with the connection manager, released without reporting
	// its close: the host count never learns the host has gone, as
	// DuckLake's own connection arranges in the field.
	auto decoy = make_uniq<Connection>(*database);
	auto decoy_context = std::move(decoy->context);
	decoy.reset();

	{
		std::unique_lock<std::mutex> guard(hold_lock);
		Require(hold_signal.wait_for(guard, std::chrono::seconds(60), []() { return pass_held; }),
		        "no maintenance pass reached the hold");
	}

	host.reset();
	database.reset();
	decoy_context.reset();
	{
		std::lock_guard<std::mutex> guard(hold_lock);
		pass_released = true;
	}
	hold_signal.notify_all();

	// A scheduler that joined its own thread here aborts the process.
	std::this_thread::sleep_for(std::chrono::seconds(5));

	DuckDB reopened(nullptr, &config);
	Connection connection(reopened);
	Query(connection,
	      "LOAD " + SQLString::ToString(extension) + "; ATTACH " + store + " AS lake (DATA_PATH " + data + ")");
	auto rows = Query(connection, "SELECT value FROM lake.held");
	auto chunk = rows->Fetch();
	Require(chunk && chunk->size() == 1 && chunk->GetValue(0, 0).GetValue<int64_t>() == 42,
	        "the lake lost its rows to the teardown");
	auto passes = Query(connection, "SELECT count(*) FROM moraine_maintenance_status('lake')");
	Require(passes->Fetch()->GetValue(0, 0).GetValue<int64_t>() > 0, "the held pass recorded no status");
	Query(connection, "DETACH lake");
}

int main(int argc, char **argv) {
	const auto directory =
	    std::filesystem::temp_directory_path() /
	    ("moraine-maintenance-teardown-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
	try {
		Require(argc == 2, "usage: maintenance-teardown-test <extension>");
		CheckTeardownOnOwnThread(argv[1], directory);
		std::filesystem::remove_all(directory);
		std::cout << "Maintenance teardown checks passed\n";
		return 0;
	} catch (const std::exception &error) {
		std::cerr << error.what() << '\n';
		std::error_code ignored;
		std::filesystem::remove_all(directory, ignored);
		return 1;
	}
}
