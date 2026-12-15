//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/like_optimizations.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/optimizer/rule.hpp"
#include "duckdb/function/scalar/string_functions.hpp"

namespace duckdb {

enum class PatternMatchType : uint8_t { LIKE, GLOB };

// Extracts the leading literal prefix of a constant LIKE/ILIKE pattern with optional escape.
// Returns false if the escape string is invalid (> 1 byte), the pattern ends with a dangling escape,
// or the pattern begins with an unescaped wildcard.
bool TryExtractLikePrefix(const string &pattern, const string &escape, bool case_insensitive, string &prefix,
                          bool &is_equality);

// The Like Optimization rule rewrites LIKE to optimized scalar functions (e.g.: prefix, suffix, and contains)
class LikeOptimizationRule : public Rule {
public:
	explicit LikeOptimizationRule(ExpressionRewriter &rewriter);

	unique_ptr<Expression> Apply(LogicalOperator &op, vector<reference<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;

	unique_ptr<Expression> ApplyRule(BoundFunctionExpression &expr, const Identifier &function_name, string pattern,
	                                 bool is_not_like, PatternMatchType match_type) const;
};

// Rewrites 3-argument LIKE / ILIKE ... ESCAPE with constant pattern and escape
class LikeEscapeOptimizationRule : public Rule {
public:
	explicit LikeEscapeOptimizationRule(ExpressionRewriter &rewriter);

	unique_ptr<Expression> Apply(LogicalOperator &op, vector<reference<Expression>> &bindings, bool &changes_made,
	                             bool is_root) override;
};

} // namespace duckdb
