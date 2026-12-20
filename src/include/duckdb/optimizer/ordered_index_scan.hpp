//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/ordered_index_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

class ClientContext;

//! Eliminates LogicalOrder (and downgrades TopN to Limit) when a table scan can be answered
//! directly in key order by a prefix-matched order-preserving ART index.
class OrderedIndexScanOptimizer {
public:
	explicit OrderedIndexScanOptimizer(ClientContext &context);

	unique_ptr<LogicalOperator> Optimize(unique_ptr<LogicalOperator> op);

private:
	bool TryOptimizeOrder(unique_ptr<LogicalOperator> &order_op, optional_idx row_limit, bool has_limit);

private:
	ClientContext &context;
};

} // namespace duckdb
