#include "duckdb/optimizer/rule/like_optimizations.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar/string_functions.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"

namespace duckdb {

LikeOptimizationRule::LikeOptimizationRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	// match on a FunctionExpression that has a foldable ConstantExpression
	auto func = make_uniq<FunctionExpressionMatcher>();
	func->matchers.push_back(make_uniq<ExpressionMatcher>());
	func->matchers.push_back(make_uniq<ConstantExpressionMatcher>());
	func->policy = SetMatcher::Policy::ORDERED;
	// we match on LIKE ("~~"), NOT LIKE ("!~~"), GLOB ("~~~"), NOT GLOB ("!~~~"), ILIKE ("~~*"), and NOT ILIKE ("!~~*")
	func->function =
	    make_uniq<ManyFunctionMatcher>(identifier_set_t {Identifier("!~~"), Identifier("~~"), Identifier("!~~~"),
	                                                     Identifier("~~~"), Identifier("~~*"), Identifier("!~~*")});
	root = std::move(func);
}

static bool PatternIsConstant(const string &pattern, PatternMatchType match_type) {
	for (idx_t i = 0; i < pattern.size(); i++) {
		if (match_type == PatternMatchType::GLOB) {
			if (pattern[i] == '*' || pattern[i] == '?' || pattern[i] == '[' || pattern[i] == '\\') {
				return false;
			}
		} else {
			if (pattern[i] == '%' || pattern[i] == '_') {
				return false;
			}
		}
	}
	return true;
}

static bool PatternIsPrefix(const string &pattern, PatternMatchType match_type) {
	char wildcard_any = match_type == PatternMatchType::GLOB ? '*' : '%';
	idx_t i;
	for (i = pattern.size(); i > 0; i--) {
		if (pattern[i - 1] != wildcard_any) {
			break;
		}
	}
	if (i == pattern.size()) {
		// no trailing wildcard
		// cannot be a prefix
		return false;
	}
	// continue to look in the string
	// if there is a wildcard in the string (besides at the very end) this is not a prefix match
	for (; i > 0; i--) {
		if (match_type == PatternMatchType::GLOB) {
			if (pattern[i - 1] == '*' || pattern[i - 1] == '?' || pattern[i - 1] == '[' || pattern[i - 1] == '\\') {
				return false;
			}
		} else {
			if (pattern[i - 1] == '%' || pattern[i - 1] == '_') {
				return false;
			}
		}
	}
	return true;
}

static bool PatternIsSuffix(const string &pattern, PatternMatchType match_type) {
	char wildcard_any = match_type == PatternMatchType::GLOB ? '*' : '%';
	idx_t i;
	for (i = 0; i < pattern.size(); i++) {
		if (pattern[i] != wildcard_any) {
			break;
		}
	}
	if (i == 0) {
		// no leading wildcard
		// cannot be a suffix
		return false;
	}
	// continue to look in the string
	// if there is a wildcard in the string (besides at the beginning) this is not a suffix match
	for (; i < pattern.size(); i++) {
		if (match_type == PatternMatchType::GLOB) {
			if (pattern[i] == '*' || pattern[i] == '?' || pattern[i] == '[' || pattern[i] == '\\') {
				return false;
			}
		} else {
			if (pattern[i] == '%' || pattern[i] == '_') {
				return false;
			}
		}
	}
	return true;
}

static bool PatternIsContains(const string &pattern, PatternMatchType match_type) {
	char wildcard_any = match_type == PatternMatchType::GLOB ? '*' : '%';
	idx_t start;
	idx_t end;
	for (start = 0; start < pattern.size(); start++) {
		if (pattern[start] != wildcard_any) {
			break;
		}
	}
	for (end = pattern.size(); end > 0; end--) {
		if (pattern[end - 1] != wildcard_any) {
			break;
		}
	}
	if (start == 0 || end == pattern.size()) {
		// contains requires both a leading AND a trailing wildcard
		return false;
	}
	// check if there are any other special characters in the string
	for (idx_t i = start; i < end; i++) {
		if (match_type == PatternMatchType::GLOB) {
			if (pattern[i] == '*' || pattern[i] == '?' || pattern[i] == '[' || pattern[i] == '\\') {
				return false;
			}
		} else {
			if (pattern[i] == '%' || pattern[i] == '_') {
				return false;
			}
		}
	}
	return true;
}

unique_ptr<Expression> LikeOptimizationRule::Apply(LogicalOperator &op, vector<reference<Expression>> &bindings,
                                                   bool &changes_made, bool is_root) {
	auto &root = bindings[0].get().Cast<BoundFunctionExpression>();
	auto &constant_expr = bindings[2].get().Cast<BoundConstantExpression>();
	D_ASSERT(root.GetChildren().size() == 2);

	if (constant_expr.GetValue().IsNull()) {
		return make_uniq<BoundConstantExpression>(Value(root.GetReturnType()));
	}

	bool is_ilike = root.Function().GetName() == "~~*" || root.Function().GetName() == "!~~*";
	if (is_ilike) {
		return nullptr;
	}

	// the constant_expr is a scalar expression that we have to fold
	if (!constant_expr.IsFoldable()) {
		return nullptr;
	}

	Value constant_value;
	if (!ExpressionExecutor::TryEvaluateScalar(GetContext(), constant_expr, constant_value)) {
		return nullptr;
	}
	D_ASSERT(constant_value.type() == constant_expr.GetReturnType());
	auto &patt_str = StringValue::Get(constant_value);

	bool is_not_like = root.Function().GetName() == "!~~" || root.Function().GetName() == "!~~~";
	PatternMatchType match_type = (root.Function().GetName() == "~~~" || root.Function().GetName() == "!~~~")
	                                  ? PatternMatchType::GLOB
	                                  : PatternMatchType::LIKE;
	if (PatternIsConstant(patt_str, match_type)) {
		// Pattern is constant
		return BoundComparisonExpression::Create(
		    is_not_like ? ExpressionType::COMPARE_NOTEQUAL : ExpressionType::COMPARE_EQUAL,
		    std::move(root.GetChildrenMutable()[0]), std::move(root.GetChildrenMutable()[1]));
	} else if (PatternIsPrefix(patt_str, match_type)) {
		// Prefix LIKE pattern : [^%_]*[%]+, ignoring underscore
		return ApplyRule(root, "prefix", patt_str, is_not_like, match_type);
	} else if (PatternIsSuffix(patt_str, match_type)) {
		// Suffix LIKE pattern: [%]+[^%_]*, ignoring underscore
		return ApplyRule(root, "suffix", patt_str, is_not_like, match_type);
	} else if (PatternIsContains(patt_str, match_type)) {
		// Contains LIKE pattern: [%]+[^%_]*[%]+, ignoring underscore
		return ApplyRule(root, "contains", patt_str, is_not_like, match_type);
	}
	return nullptr;
}

unique_ptr<Expression> LikeOptimizationRule::ApplyRule(BoundFunctionExpression &expr, const Identifier &function_name,
                                                       string pattern, bool is_not_like,
                                                       PatternMatchType match_type) const {
	// replace LIKE by an optimized function
	auto result = BindBuiltinScalarFunction(GetContext(), function_name, std::move(expr.GetChildrenMutable()));

	// removing wildcard from the pattern
	char wildcard_any = match_type == PatternMatchType::GLOB ? '*' : '%';
	pattern.erase(std::remove(pattern.begin(), pattern.end(), wildcard_any), pattern.end());

	result->GetChildrenMutable()[1] = make_uniq<BoundConstantExpression>(Value(std::move(pattern)));

	if (!is_not_like) {
		return std::move(result);
	}

	auto negation =
	    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN, std::move(result));
	return std::move(negation);
}

enum class LikeTokenType : uint8_t { LITERAL, PERCENT, UNDERSCORE };

// Scans a constant LIKE/ILIKE pattern with optional escape.
// Returns false on an invalid escape (> 1 byte) or a dangling trailing escape.
template <class CALLBACK>
static bool ScanLikePattern(const string &pattern, const string &escape, bool case_insensitive, CALLBACK &&callback) {
	if (escape.size() > 1) {
		return false;
	}
	const bool has_escape = !escape.empty();
	char escape_char = has_escape ? escape[0] : '\0';

	// ILikeEscapeOperator lowercases both the pattern and the escape character before matching
	string lowered_pattern;
	if (case_insensitive) {
		if (has_escape) {
			escape_char = StringUtil::CharacterToLower(escape_char);
		}
		auto pat_llength = LowerLength(pattern.data(), pattern.size());
		lowered_pattern.resize(pat_llength);
		if (pat_llength > 0) {
			LowerCase(pattern.data(), pattern.size(), &lowered_pattern[0]);
		}
	}
	const string &scan = case_insensitive ? lowered_pattern : pattern;

	for (idx_t i = 0; i < scan.size();) {
		char ch = scan[i];
		if (has_escape && ch == escape_char) {
			if (i + 1 == scan.size()) {
				return false;
			}
			callback(LikeTokenType::LITERAL, scan[i + 1]);
			i += 2;
		} else if (ch == '%') {
			callback(LikeTokenType::PERCENT, '%');
			i++;
		} else if (ch == '_') {
			callback(LikeTokenType::UNDERSCORE, '_');
			i++;
		} else {
			callback(LikeTokenType::LITERAL, ch);
			i++;
		}
	}
	return true;
}

bool TryExtractLikePrefix(const string &pattern, const string &escape, bool case_insensitive, string &prefix,
                          bool &is_equality) {
	// An unescaped leading wildcard has no fixed prefix and is not an equality filter
	if (!pattern.empty() && (escape.empty() || pattern[0] != escape[0]) && (pattern[0] == '%' || pattern[0] == '_')) {
		return false;
	}
	prefix.clear();
	is_equality = true;
	return ScanLikePattern(pattern, escape, case_insensitive, [&](LikeTokenType type, char ch) {
		if (type == LikeTokenType::LITERAL) {
			if (is_equality) {
				prefix.push_back(ch);
			}
		} else {
			is_equality = false;
		}
	});
}

static unique_ptr<Expression> CreateLikeConstant(string value, const LogicalType &return_type) {
	return make_uniq<BoundConstantExpression>(Value(std::move(value)).WithType(return_type));
}

static unique_ptr<Expression> BindLikeTargetFunction(ClientContext &context, const Identifier &function_name,
                                                     unique_ptr<Expression> input, string pattern,
                                                     const LogicalType &pattern_type, bool negate,
                                                     bool is_operator = false) {
	vector<unique_ptr<Expression>> children;
	children.reserve(2);
	children.push_back(std::move(input));
	children.push_back(CreateLikeConstant(std::move(pattern), pattern_type));
	auto scalar_func = GetBuiltinScalarFunction(context, function_name, {LogicalType::VARCHAR, LogicalType::VARCHAR});
	// Combinable collations were already pushed when binding the original LIKE ... ESCAPE call
	FunctionBinder function_binder(context);
	function_binder.arguments_collated = true;
	auto result = function_binder.BindScalarFunction(scalar_func, std::move(children), is_operator);
	if (!negate) {
		return result;
	}
	return make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN, std::move(result));
}

LikeEscapeOptimizationRule::LikeEscapeOptimizationRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	auto func = make_uniq<FunctionExpressionMatcher>();
	func->matchers.push_back(make_uniq<ExpressionMatcher>());
	func->matchers.push_back(make_uniq<ConstantExpressionMatcher>());
	func->matchers.push_back(make_uniq<ConstantExpressionMatcher>());
	func->policy = SetMatcher::Policy::ORDERED;
	func->function = make_uniq<ManyFunctionMatcher>(
	    identifier_set_t {Identifier(LikeEscapeFun::Name), Identifier(NotLikeEscapeFun::Name),
	                      Identifier(IlikeEscapeFun::Name), Identifier(NotIlikeEscapeFun::Name)});
	root = std::move(func);
}

enum class LikePatternShape : uint8_t {
	CONSTANT,        // literal only (including "")
	LEADING_PERCENT, // %+ only -> prefix(col, '')
	PREFIX,          // literal + %+
	SUFFIX,          // %+ + literal
	CONTAINS,        // %+ + literal + %+
	GENERAL          // contains _ or internal %
};

unique_ptr<Expression> LikeEscapeOptimizationRule::Apply(LogicalOperator &op, vector<reference<Expression>> &bindings,
                                                         bool &changes_made, bool is_root) {
	auto &root = bindings[0].get().Cast<BoundFunctionExpression>();
	auto &pattern_expr = bindings[2].get().Cast<BoundConstantExpression>();
	auto &escape_expr = bindings[3].get().Cast<BoundConstantExpression>();
	D_ASSERT(root.GetChildren().size() == 3);

	if (root.GetReturnType().id() != LogicalTypeId::BOOLEAN ||
	    root.GetChildren()[0]->GetReturnType().id() != LogicalTypeId::VARCHAR) {
		return nullptr;
	}
	if (pattern_expr.GetValue().IsNull() || escape_expr.GetValue().IsNull()) {
		if (root.GetChildren()[0]->CanThrow() || root.GetChildren()[0]->IsVolatile()) {
			return nullptr;
		}
		return make_uniq<BoundConstantExpression>(Value(root.GetReturnType()));
	}
	if (pattern_expr.GetValue().type().id() != LogicalTypeId::VARCHAR ||
	    escape_expr.GetValue().type().id() != LogicalTypeId::VARCHAR) {
		return nullptr;
	}

	const auto &func_name = root.Function().GetName();
	const bool is_ilike = func_name == IlikeEscapeFun::Name || func_name == NotIlikeEscapeFun::Name;
	const bool is_not_like = func_name == NotLikeEscapeFun::Name || func_name == NotIlikeEscapeFun::Name;
	const auto &pattern = StringValue::Get(pattern_expr.GetValue());
	const auto &escape = StringValue::Get(escape_expr.GetValue());
	auto pattern_type = pattern_expr.GetReturnType();
	auto &children = root.GetChildrenMutable();

	if (is_ilike) {
		string unescaped;
		bool has_escaped_wildcard = false;
		bool valid = ScanLikePattern(pattern, escape, true, [&](LikeTokenType type, char ch) {
			if (type == LikeTokenType::LITERAL && (ch == '%' || ch == '_')) {
				has_escaped_wildcard = true;
			}
			if (!has_escaped_wildcard) {
				unescaped.push_back(ch);
			}
		});
		if (!valid || has_escaped_wildcard) {
			return nullptr;
		}
		return BindLikeTargetFunction(GetContext(), is_not_like ? NotILikeFun::Name : ILikeFun::Name,
		                              std::move(children[0]), std::move(unescaped), pattern_type, false, true);
	}

	auto shape = LikePatternShape::CONSTANT;
	bool has_escaped_wildcard = false;
	string literal;
	string unescaped;
	bool valid = ScanLikePattern(pattern, escape, false, [&](LikeTokenType type, char ch) {
		switch (type) {
		case LikeTokenType::LITERAL:
			if (ch == '%' || ch == '_') {
				has_escaped_wildcard = true;
			}
			if (shape == LikePatternShape::LEADING_PERCENT) {
				shape = LikePatternShape::SUFFIX;
			} else if (shape == LikePatternShape::PREFIX || shape == LikePatternShape::CONTAINS) {
				shape = LikePatternShape::GENERAL;
			}
			if (shape != LikePatternShape::GENERAL) {
				literal.push_back(ch);
			}
			break;
		case LikeTokenType::PERCENT:
			if (shape == LikePatternShape::CONSTANT) {
				shape = literal.empty() ? LikePatternShape::LEADING_PERCENT : LikePatternShape::PREFIX;
			} else if (shape == LikePatternShape::SUFFIX) {
				shape = LikePatternShape::CONTAINS;
			}
			break;
		case LikeTokenType::UNDERSCORE:
			shape = LikePatternShape::GENERAL;
			break;
		}
		if (!has_escaped_wildcard) {
			unescaped.push_back(ch);
		}
	});
	if (!valid) {
		return nullptr;
	}
	switch (shape) {
	case LikePatternShape::CONSTANT:
		return BoundComparisonExpression::Create(
		    is_not_like ? ExpressionType::COMPARE_NOTEQUAL : ExpressionType::COMPARE_EQUAL, std::move(children[0]),
		    CreateLikeConstant(std::move(literal), pattern_type));
	case LikePatternShape::LEADING_PERCENT:
	case LikePatternShape::PREFIX:
		return BindLikeTargetFunction(GetContext(), PrefixFun::Name, std::move(children[0]), std::move(literal),
		                              pattern_type, is_not_like);
	case LikePatternShape::SUFFIX:
		return BindLikeTargetFunction(GetContext(), SuffixFun::Name, std::move(children[0]), std::move(literal),
		                              pattern_type, is_not_like);
	case LikePatternShape::CONTAINS:
		return BindLikeTargetFunction(GetContext(), ContainsFun::Name, std::move(children[0]), std::move(literal),
		                              pattern_type, is_not_like);
	case LikePatternShape::GENERAL:
		if (has_escaped_wildcard) {
			return nullptr;
		}
		return BindLikeTargetFunction(GetContext(), is_not_like ? NotLikeFun::Name : LikeFun::Name,
		                              std::move(children[0]), std::move(unescaped), pattern_type, false, true);
	}
	throw InternalException("Unhandled LikePatternShape");
}

} // namespace duckdb
