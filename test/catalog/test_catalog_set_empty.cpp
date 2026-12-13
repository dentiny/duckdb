#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/sequence_catalog_entry.hpp"
#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/catalog/default/default_generator.hpp"
#include "duckdb/parser/parsed_data/create_sequence_info.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

CatalogSet &GetSequenceCatalogSet(Catalog &catalog, CatalogTransaction txn) {
	auto &schema = catalog.GetSchema(txn, Identifier::DefaultSchema()).Cast<DuckSchemaEntry>();
	return schema.GetCatalogSet(CatalogType::SEQUENCE_ENTRY);
}

void VerifyEmptyReads(CatalogSet &set, CatalogTransaction txn) {
	auto lookup = set.GetEntryDetailed(txn, Identifier("s1"));
	REQUIRE(!lookup.result);
	REQUIRE(lookup.reason == CatalogSet::EntryLookup::FailureReason::NOT_PRESENT);
	REQUIRE(!set.GetEntry(txn, Identifier("s1")));
	REQUIRE(!set.GetHeadEntry(Identifier("s1")));
	REQUIRE(!set.SimilarEntry(txn, Identifier("s1")).Found());

	idx_t count = 0;
	set.Scan(txn, [&](CatalogEntry &) { count++; });
	set.ScanWithReturn(txn, [&](CatalogEntry &) {
		count++;
		return true;
	});
	set.ScanWithPrefix(
	    txn, [&](CatalogEntry &) { count++; }, Identifier("s"));
	set.ScanWithConflictDetection(
	    txn, [&](CatalogEntry &) { count++; }, [&](CatalogEntry &) { count++; });
	set.Scan(VisibilityBound::AllCommitted(), [&](CatalogEntry &) { count++; });
	REQUIRE(count == 0);
}

class EmptyGenerator : public DefaultGenerator {
public:
	explicit EmptyGenerator(Catalog &catalog) : DefaultGenerator(catalog) {
	}

	unique_ptr<CatalogEntry> CreateDefaultEntry(CatalogTransaction, const Identifier &) override {
		return nullptr;
	}

	vector<Identifier> GetDefaultEntries() override {
		return {};
	}
};

class SingleSequenceGenerator : public DefaultGenerator {
public:
	SingleSequenceGenerator(Catalog &catalog, SchemaCatalogEntry &schema) : DefaultGenerator(catalog), schema(schema) {
	}

	unique_ptr<CatalogEntry> CreateDefaultEntry(CatalogTransaction, const Identifier &entry_name) override {
		if (entry_name != Identifier("default_seq")) {
			return nullptr;
		}
		CreateSequenceInfo info;
		info.SetSequenceName(Identifier("default_seq"));
		return make_uniq<SequenceCatalogEntry>(catalog, schema, info);
	}

	vector<Identifier> GetDefaultEntries() override {
		return {Identifier("default_seq")};
	}

private:
	SchemaCatalogEntry &schema;
};

} // namespace

TEST_CASE("CatalogSet empty fast path across create, rollback, drop, and cleanup", "[catalog]") {
	DuckDB db(nullptr);
	Connection con1(db);
	Connection con2(db);

	// Initial empty state
	con1.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con1.context, "");
		auto txn = catalog.GetCatalogTransaction(*con1.context);
		auto &set = GetSequenceCatalogSet(catalog, txn);
		VerifyEmptyReads(set, txn);
	});

	// Uncommitted create: visible to creator, invisible with conflict to concurrent txn
	REQUIRE_NOTHROW(con1.BeginTransaction());
	REQUIRE_NO_FAIL(con1.Query("CREATE SEQUENCE s1"));

	con1.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con1.context, "");
		auto txn = catalog.GetCatalogTransaction(*con1.context);
		auto &set = GetSequenceCatalogSet(catalog, txn);
		auto lookup = set.GetEntryDetailed(txn, Identifier("s1"));
		REQUIRE(lookup.result);
		REQUIRE(lookup.reason == CatalogSet::EntryLookup::FailureReason::SUCCESS);
		REQUIRE(set.GetHeadEntry(Identifier("s1")));
	});

	con2.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con2.context, "");
		auto txn = catalog.GetCatalogTransaction(*con2.context);
		auto &set = GetSequenceCatalogSet(catalog, txn);
		auto lookup = set.GetEntryDetailed(txn, Identifier("s1"));
		REQUIRE(!lookup.result);
		REQUIRE(lookup.reason == CatalogSet::EntryLookup::FailureReason::INVISIBLE);

		idx_t visible_count = 0;
		idx_t conflict_count = 0;
		set.ScanWithConflictDetection(
		    txn, [&](CatalogEntry &) { visible_count++; }, [&](CatalogEntry &) { conflict_count++; });
		REQUIRE(visible_count == 0);
		REQUIRE(conflict_count == 1);
	});

	// Rollback removes the entry chain via Undo and restores empty state
	REQUIRE_NOTHROW(con1.Rollback());
	con2.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con2.context, "");
		auto txn = catalog.GetCatalogTransaction(*con2.context);
		auto &set = GetSequenceCatalogSet(catalog, txn);
		VerifyEmptyReads(set, txn);
	});

	// Commit create, then drop while con2 holds an older snapshot
	REQUIRE_NO_FAIL(con1.Query("CREATE SEQUENCE s1"));
	REQUIRE_NOTHROW(con2.BeginTransaction());
	con2.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con2.context, "");
		auto txn = catalog.GetCatalogTransaction(*con2.context);
		auto &set = GetSequenceCatalogSet(catalog, txn);
		REQUIRE(set.GetEntry(txn, Identifier("s1")));
	});

	REQUIRE_NO_FAIL(con1.Query("DROP SEQUENCE s1"));

	// Older snapshot still sees s1; new transaction sees DELETED tombstone
	con2.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con2.context, "");
		auto txn = catalog.GetCatalogTransaction(*con2.context);
		auto &set = GetSequenceCatalogSet(catalog, txn);
		auto lookup = set.GetEntryDetailed(txn, Identifier("s1"));
		REQUIRE(lookup.result);
		REQUIRE(lookup.reason == CatalogSet::EntryLookup::FailureReason::SUCCESS);
	});

	con1.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con1.context, "");
		auto txn = catalog.GetCatalogTransaction(*con1.context);
		auto &set = GetSequenceCatalogSet(catalog, txn);
		auto lookup = set.GetEntryDetailed(txn, Identifier("s1"));
		REQUIRE(!lookup.result);
		REQUIRE(lookup.reason == CatalogSet::EntryLookup::FailureReason::DELETED);
	});

	// Releasing con2's snapshot triggers CleanupEntry and restores empty state
	REQUIRE_NOTHROW(con2.Commit());
	con1.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con1.context, "");
		auto txn = catalog.GetCatalogTransaction(*con1.context);
		auto &set = GetSequenceCatalogSet(catalog, txn);
		VerifyEmptyReads(set, txn);
	});

	// Recreate after returning to empty state
	REQUIRE_NO_FAIL(con1.Query("CREATE SEQUENCE s1"));
	con2.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con2.context, "");
		auto txn = catalog.GetCatalogTransaction(*con2.context);
		auto &set = GetSequenceCatalogSet(catalog, txn);
		REQUIRE(set.GetEntry(txn, Identifier("s1")));
	});
}

TEST_CASE("CatalogSet empty fast path updates on SetDefaultGenerator", "[catalog]") {
	DuckDB db(nullptr);
	Connection con(db);

	con.context->RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetCatalog(*con.context, "");
		auto txn = catalog.GetCatalogTransaction(*con.context);
		auto &schema = catalog.GetSchema(txn, Identifier::DefaultSchema()).Cast<DuckSchemaEntry>();
		auto &set = schema.GetCatalogSet(CatalogType::SEQUENCE_ENTRY);
		VerifyEmptyReads(set, txn);

		// Installing and clearing an empty generator restores the empty fast path
		set.SetDefaultGenerator(make_uniq<EmptyGenerator>(catalog));
		set.SetDefaultGenerator(nullptr);
		VerifyEmptyReads(set, txn);

		// Installing a default generator clears the empty fast path even while map is still empty
		set.SetDefaultGenerator(make_uniq<SingleSequenceGenerator>(catalog, schema));
		auto similar = set.SimilarEntry(txn, Identifier("default_se"));
		REQUIRE(similar.Found());
		REQUIRE(similar.name == Identifier("default_seq"));

		auto entry = set.GetEntry(txn, Identifier("default_seq"));
		REQUIRE(entry);

		// Replacing with nullptr keeps materialized entries visible
		set.SetDefaultGenerator(nullptr);
		idx_t count = 0;
		set.Scan(txn, [&](CatalogEntry &) { count++; });
		REQUIRE(count == 1);
	});
}

TEST_CASE("Table triggers across empty, rollback, alter, and drop", "[catalog]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE audit(x INTEGER)"));

	// DML with 0 triggers
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (1)"));
	auto result = con.Query("SELECT count(*) FROM audit");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));

	// Rolled-back trigger leaves trigger set empty
	REQUIRE_NOTHROW(con.BeginTransaction());
	REQUIRE_NO_FAIL(con.Query("CREATE TRIGGER tr AFTER INSERT ON t INSERT INTO audit VALUES (1)"));
	REQUIRE_NOTHROW(con.Rollback());

	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (2)"));
	result = con.Query("SELECT count(*) FROM audit");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));

	// Committed trigger survives ALTER TABLE (shared trigger CatalogSet)
	REQUIRE_NO_FAIL(con.Query("CREATE TRIGGER tr AFTER INSERT ON t INSERT INTO audit VALUES (1)"));
	REQUIRE_NO_FAIL(con.Query("ALTER TABLE t ADD COLUMN j INTEGER"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (3, 30)"));
	result = con.Query("SELECT count(*) FROM audit");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));

	// Drop trigger and recreate
	REQUIRE_NO_FAIL(con.Query("DROP TRIGGER tr ON t"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (4, 40)"));
	result = con.Query("SELECT count(*) FROM audit");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));

	REQUIRE_NO_FAIL(con.Query("CREATE TRIGGER tr AFTER INSERT ON t INSERT INTO audit VALUES (1)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (5, 50)"));
	result = con.Query("SELECT count(*) FROM audit");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
}
