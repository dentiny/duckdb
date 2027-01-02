#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/table/column_segment.hpp"

using namespace duckdb;

namespace {

struct FilterEvaluationCount : public FunctionData {
	explicit FilterEvaluationCount(idx_t &count_p) : count(count_p) {
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FilterEvaluationCount>(count);
	}
	bool Equals(const FunctionData &other) const override {
		return &count == &other.Cast<FilterEvaluationCount>().count;
	}
	idx_t &count;
};

void CountGeneralFilter(DataChunk &args, ExpressionState &state, Vector &result) {
	state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<FilterEvaluationCount>().count += args.size();
	BinaryExecutor::Execute<int32_t, int32_t, bool>(args.data[0], args.data[1], result, args.size(),
	                                                [](int32_t a, int32_t b) { return a > 0 && b > 0; });
}

void CountUnaryFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<FilterEvaluationCount>().count += args.size();
	UnaryExecutor::Execute<int32_t, int32_t>(args.data[0], result, args.size(), [](int32_t a) { return a + 10; });
}

buffer_ptr<DictionaryEntry> MakeFilterDictionary(idx_t count, bool reverse = false) {
	auto dictionary = DictionaryVector::CreateReusableDictionary(LogicalType::INTEGER, count);
	auto writer = FlatVector::Writer<int32_t>(dictionary->data, count);
	for (idx_t i = 0; i < count; i++) {
		if (i % 3 == 2) {
			writer.WriteNull();
		} else {
			writer.WriteValue((i % 3 == 0) == reverse ? 1 : -1);
		}
	}
	return dictionary;
}

Vector MakeFilterInput(buffer_ptr<DictionaryEntry> dictionary, idx_t count) {
	SelectionVector indices(count);
	for (idx_t i = 0; i < count; i++) {
		indices.set_index(i, i % dictionary->data.size());
	}
	Vector result(LogicalType::INTEGER);
	result.Dictionary(std::move(dictionary), indices, count);
	return result;
}

} // namespace

TEST_CASE("Storage dictionary filters support the general expression executor", "[storage][dictionary_filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	idx_t evaluated = 0;
	ScalarFunction function("count_general_filter", {}, LogicalType::BOOLEAN, CountGeneralFilter);
	function.GetSignature().AddParameter("left", LogicalType::INTEGER);
	function.GetSignature().AddParameter("right", LogicalType::INTEGER);
	// Two nonconstant arguments prevent scalar-function dictionary caching from masking a dispatch regression.
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
	arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
	ExpressionFilter filter(make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments),
	                                                           make_uniq<FilterEvaluationCount>(evaluated)));
	auto state = TableFilterState::Initialize(*con.context, filter);
	REQUIRE_FALSE(state->Cast<ExpressionFilterState>().fast_executor);
	REQUIRE(state->can_cache);
	auto dictionary = MakeFilterDictionary(3);
	auto input = MakeFilterInput(dictionary, 12);

	{
		SelectionVector retained;
		idx_t count = 12;
		ColumnSegment::FilterSelection(retained, input, *state, input.size(), count);
		REQUIRE(evaluated == 3);
		REQUIRE(count == 4);

		SelectionVector indices(12);
		for (idx_t i = 0; i < 12; i++) {
			indices.set_index(i, (i + 1) % 3);
		}
		Vector next(LogicalType::INTEGER);
		next.Dictionary(dictionary, indices, 12);
		SelectionVector selected;
		count = 12;
		ColumnSegment::FilterSelection(selected, next, *state, next.size(), count);
		REQUIRE(evaluated == 3);
		REQUIRE(count == 4);
		for (idx_t i = 0; i < count; i++) {
			REQUIRE(selected.get_index(i) == 3 * i);
			REQUIRE(retained.get_index(i) == 3 * i + 1);
		}
	}

	{
		auto replacement = MakeFilterInput(MakeFilterDictionary(3, true), 12);
		SelectionVector selected;
		idx_t count = 12;
		ColumnSegment::FilterSelection(selected, replacement, *state, replacement.size(), count);
		REQUIRE(evaluated == 6);
		REQUIRE(count == 4);
		REQUIRE(selected.get_index(0) == 0);
	}

	// Verify only selected logical rows, as the dictionary also contains unused NULLs.
	auto stats = BaseStatistics::CreateUnknown(LogicalType::INTEGER);
	stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
	filter.expr->Cast<BoundFunctionExpression>().GetChildrenMutable()[0]->SetVerificationStats(stats.ToUnique());
	state = TableFilterState::Initialize(*con.context, filter);
	REQUIRE_FALSE(state->can_cache);
	SelectionVector selected(4);
	for (idx_t i = 0; i < 4; i++) {
		selected.set_index(i, 3 * i + 1);
	}
	idx_t count = 4;
	ColumnSegment::FilterSelection(selected, input, *state, input.size(), count);
	REQUIRE(count == 4);
	REQUIRE(evaluated == 10);
}

TEST_CASE("Dictionary filter cache defers materialization until enough rows reference it",
          "[storage][dictionary_filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	idx_t evaluated = 0;
	ScalarFunction function("count_general_filter", {}, LogicalType::BOOLEAN, CountGeneralFilter);
	function.GetSignature().AddParameter("left", LogicalType::INTEGER);
	function.GetSignature().AddParameter("right", LogicalType::INTEGER);
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
	arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
	ExpressionFilter filter(make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments),
	                                                           make_uniq<FilterEvaluationCount>(evaluated)));
	auto state = TableFilterState::Initialize(*con.context, filter);

	constexpr idx_t dict_size = 100;
	auto dictionary = MakeFilterDictionary(dict_size, true);
	auto single_row = MakeFilterInput(dictionary, 1);

	for (idx_t i = 0; i < dict_size / 2 - 1; i++) {
		SelectionVector selected;
		idx_t count = 1;
		ColumnSegment::FilterSelection(selected, single_row, *state, single_row.size(), count);
		REQUIRE(count == 1);
		REQUIRE(evaluated == i + 1);
	}

	{
		SelectionVector selected;
		idx_t count = 1;
		ColumnSegment::FilterSelection(selected, single_row, *state, single_row.size(), count);
		REQUIRE(count == 1);
		REQUIRE(evaluated == dict_size / 2 - 1 + dict_size);
	}

	{
		SelectionVector selected;
		idx_t count = 1;
		ColumnSegment::FilterSelection(selected, single_row, *state, single_row.size(), count);
		REQUIRE(count == 1);
		REQUIRE(evaluated == dict_size / 2 - 1 + dict_size);
	}

	// A small batch from a different dictionary skips caching without evicting the active cache.
	{
		auto other_row = MakeFilterInput(MakeFilterDictionary(dict_size, false), 1);
		SelectionVector selected;
		idx_t count = 1;
		ColumnSegment::FilterSelection(selected, other_row, *state, other_row.size(), count);
		REQUIRE(count == 0);
		REQUIRE(evaluated == dict_size / 2 + dict_size);
	}
	{
		SelectionVector selected;
		idx_t count = 1;
		ColumnSegment::FilterSelection(selected, single_row, *state, single_row.size(), count);
		REQUIRE(count == 1);
		REQUIRE(evaluated == dict_size / 2 + dict_size);
	}

	// Switching pending dictionaries resets the accumulated row count rather than carrying it over.
	{
		auto pending_a = MakeFilterInput(MakeFilterDictionary(dict_size, false), 1);
		auto pending_b = MakeFilterInput(MakeFilterDictionary(dict_size, false), 1);
		idx_t expected_evals = evaluated;
		for (idx_t i = 0; i < dict_size / 2 - 1; i++) {
			SelectionVector selected;
			idx_t count = 1;
			ColumnSegment::FilterSelection(selected, pending_a, *state, pending_a.size(), count);
			REQUIRE(count == 0);
			expected_evals += 1;
			REQUIRE(evaluated == expected_evals);
		}
		SelectionVector selected;
		idx_t count = 1;
		ColumnSegment::FilterSelection(selected, pending_b, *state, pending_b.size(), count);
		REQUIRE(count == 0);
		REQUIRE(evaluated == expected_evals + 1);
	}

	// Sustained selective batches over a large dictionary activate caching once cumulative rows reach dict_size / 2.
	const idx_t large_size = STANDARD_VECTOR_SIZE + 100;
	const idx_t batch_size = MaxValue<idx_t>(1, STANDARD_VECTOR_SIZE / 4);
	const idx_t expected_matches = (batch_size + 2) / 3;
	auto large_input = MakeFilterInput(MakeFilterDictionary(large_size, true), batch_size);
	idx_t seen = 0;
	idx_t expected_evals = evaluated;
	while (seen * 2 < large_size) {
		seen += batch_size;
		expected_evals += (seen * 2 < large_size) ? batch_size : large_size;
		SelectionVector selected;
		idx_t count = batch_size;
		ColumnSegment::FilterSelection(selected, large_input, *state, large_input.size(), count);
		REQUIRE(count == expected_matches);
		REQUIRE(evaluated == expected_evals);
	}
	{
		SelectionVector selected;
		idx_t count = batch_size;
		ColumnSegment::FilterSelection(selected, large_input, *state, large_input.size(), count);
		REQUIRE(count == expected_matches);
		REQUIRE(evaluated == expected_evals);
	}

	// A dense (> 50% full) chunk over a large dictionary still materializes the cache on the first batch.
	{
		auto dense_input = MakeFilterInput(MakeFilterDictionary(large_size, true), STANDARD_VECTOR_SIZE);
		const idx_t expected_dense_matches = (STANDARD_VECTOR_SIZE + 2) / 3;
		expected_evals += large_size;
		for (idx_t rep = 0; rep < 2; rep++) {
			SelectionVector selected;
			idx_t count = STANDARD_VECTOR_SIZE;
			ColumnSegment::FilterSelection(selected, dense_input, *state, dense_input.size(), count);
			REQUIRE(count == expected_dense_matches);
			REQUIRE(evaluated == expected_evals);
		}
	}
}

TEST_CASE("Dictionary scalar expression defers materialization until enough rows reference it",
          "[execution][dictionary_expression]") {
	DuckDB db(nullptr);
	Connection con(db);
	idx_t evaluated = 0;
	ScalarFunction function("count_unary_function", {}, LogicalType::INTEGER, CountUnaryFunction);
	function.GetSignature().AddParameter("input", LogicalType::INTEGER);
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0));
	BoundFunctionExpression expr(BoundScalarFunction(function), std::move(arguments),
	                             make_uniq<FilterEvaluationCount>(evaluated));
	ExpressionExecutor executor(*con.context, expr);

	auto run_batch = [&](buffer_ptr<DictionaryEntry> dict, idx_t count, int32_t expected_first,
	                     VectorType expected_type) {
		DataChunk chunk;
		chunk.data.push_back(MakeFilterInput(std::move(dict), count));
		chunk.CheckCardinality(count);
		Vector result(LogicalType::INTEGER);
		executor.ExecuteExpression(chunk, result);
		REQUIRE(result.GetVectorType() == expected_type);
		REQUIRE(result.GetValue(0) == Value::INTEGER(expected_first));
	};

	constexpr idx_t dict_size = 100;
	auto dictionary = MakeFilterDictionary(dict_size, true);

	for (idx_t i = 0; i < dict_size / 2 - 1; i++) {
		run_batch(dictionary, 1, 11, VectorType::FLAT_VECTOR);
		REQUIRE(evaluated == i + 1);
	}

	run_batch(dictionary, 1, 11, VectorType::DICTIONARY_VECTOR);
	REQUIRE(evaluated == dict_size / 2 - 1 + dict_size);

	run_batch(dictionary, 1, 11, VectorType::DICTIONARY_VECTOR);
	REQUIRE(evaluated == dict_size / 2 - 1 + dict_size);

	// A small batch from a different dictionary skips caching without evicting the active cache.
	run_batch(MakeFilterDictionary(dict_size, false), 1, 9, VectorType::FLAT_VECTOR);
	REQUIRE(evaluated == dict_size / 2 + dict_size);

	run_batch(dictionary, 1, 11, VectorType::DICTIONARY_VECTOR);
	REQUIRE(evaluated == dict_size / 2 + dict_size);

	// Switching pending dictionaries resets the accumulated row count rather than carrying it over.
	{
		auto pending_a = MakeFilterDictionary(dict_size, false);
		auto pending_b = MakeFilterDictionary(dict_size, false);
		idx_t expected_evals = evaluated;
		for (idx_t i = 0; i < dict_size / 2 - 1; i++) {
			run_batch(pending_a, 1, 9, VectorType::FLAT_VECTOR);
			expected_evals += 1;
			REQUIRE(evaluated == expected_evals);
		}
		run_batch(pending_b, 1, 9, VectorType::FLAT_VECTOR);
		REQUIRE(evaluated == expected_evals + 1);
	}

	// Sustained selective batches over a large dictionary activate caching once cumulative rows reach dict_size / 2.
	const idx_t large_size = STANDARD_VECTOR_SIZE + 100;
	const idx_t batch_size = MaxValue<idx_t>(1, STANDARD_VECTOR_SIZE / 4);
	auto large_dictionary = MakeFilterDictionary(large_size, true);
	idx_t seen = 0;
	idx_t expected_evals = evaluated;
	while (seen * 2 < large_size) {
		seen += batch_size;
		const bool deferred = seen * 2 < large_size;
		expected_evals += deferred ? batch_size : large_size;
		run_batch(large_dictionary, batch_size, 11,
		          deferred ? VectorType::FLAT_VECTOR : VectorType::DICTIONARY_VECTOR);
		REQUIRE(evaluated == expected_evals);
	}
	run_batch(large_dictionary, batch_size, 11, VectorType::DICTIONARY_VECTOR);
	REQUIRE(evaluated == expected_evals);

	// A dense (> 50% full) chunk over a large dictionary still materializes the cache on the first batch.
	auto dense_dictionary = MakeFilterDictionary(large_size, true);
	expected_evals += large_size;
	run_batch(dense_dictionary, STANDARD_VECTOR_SIZE, 11, VectorType::DICTIONARY_VECTOR);
	REQUIRE(evaluated == expected_evals);
	run_batch(dense_dictionary, STANDARD_VECTOR_SIZE, 11, VectorType::DICTIONARY_VECTOR);
	REQUIRE(evaluated == expected_evals);
}
