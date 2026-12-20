//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/index_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/column_index.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/execution/index/index_type.hpp"

namespace duckdb {

class BoundIndex;
class ColumnList;
class IndexEntry;
class TableFilterSet;

//! Summary of required scan predicates on a single simple-column index key.
struct OrderedKeyPredicate {
	bool has_equality = false;
	bool equality_is_param = false;
	Value equality_value;

	bool has_lower = false;
	bool lower_inclusive = true;
	bool lower_is_param = false;
	Value lower_value;

	bool has_upper = false;
	bool upper_inclusive = true;
	bool upper_is_param = false;
	Value upper_value;

	//! True if a required filter guarantees this key column cannot be NULL.
	bool rejects_null = false;
	//! True if runtime predicates prove no row can match (e.g. `col = NULL` or conflicting equalities).
	bool contradiction = false;
};

//! The table scan an index scan answers
struct IndexScanTableInput {
	ClientContext &context;
	const ColumnList &columns;
	//! The columns the table scan reads; the filters refer to them by position
	const vector<ColumnIndex> &scan_columns;
	const TableFilterSet &filters;
	//! The number of rows in the table
	idx_t table_rows;
	//! What the scanning transaction sees
	VisibilityBound visibility_bound;
};

//! Scans an index of any type through the scan callbacks of its index type
class IndexScan {
public:
	//! Whether the index type can be scanned
	static bool HasScanCallbacks(const IndexType &index_type);
	//! Matches the filters against the filter strategies of the index type and collects the sorted, distinct row ids
	//! of the scan for the matching ones. The rows are a superset of the visible rows satisfying the filters.
	//! Returns false if the index is not used: it declines, or produces more row ids than the limit it sets.
	static bool TryScan(const IndexScanTableInput &input, const IndexType &index_type, IndexEntry &entry,
	                    unsafe_vector<row_t> &row_ids);

	//! Populates logical and physical column IDs if index is an ART whose every key expression is a direct
	//! reference to an order-preserving column. Returns false otherwise.
	static bool TryGetOrderPreservingARTKeys(const BoundIndex &index, const ColumnList &columns,
	                                         vector<LogicalIndex> &key_logical_ids,
	                                         vector<PhysicalIndex> &key_physical_ids);

	//! Extracts required equality/range predicates and NULL-rejection flags per key column from filters.
	//! When resolve_parameters is true (execution), BoundParameterExpression values are resolved from ParameterData();
	//! when false (optimizer), parameters are matched structurally without reading runtime values.
	static vector<OrderedKeyPredicate> ExtractOrderedKeyPredicates(ClientContext &context, const ColumnList &columns,
	                                                               const vector<ColumnIndex> &scan_columns,
	                                                               optional_ptr<const TableFilterSet> filters,
	                                                               const vector<LogicalIndex> &key_logical_ids,
	                                                               bool resolve_parameters);
};

} // namespace duckdb
