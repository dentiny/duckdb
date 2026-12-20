//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table/table_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/table_function.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/enums/order_type.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/function/built_in_functions.hpp"

#include "duckdb/storage/table/row_group_order_options.hpp"

namespace duckdb {
class BoundIndex;
struct CreateIndexInfo;
class DuckTableEntry;
class TableCatalogEntry;

struct OrderedIndexScanOptions {
	//! OID of the ART index chosen by the optimizer.
	idx_t index_oid = DConstants::INVALID_INDEX;
	//! Number of leading index key columns fixed by equality predicates.
	idx_t prefix_count = 0;
	//! Scan direction (ASCENDING or DESCENDING).
	OrderType direction = OrderType::ASCENDING;
	//! Optional early-stop target row count (limit + offset) when no filter sits above the scan.
	optional_idx row_limit;
	//! Logical column indexes of the ORDER BY columns, used if execution falls back to sorting.
	vector<LogicalIndex> order_column_ids;
	//! NULL ordering for each ORDER BY column, used if execution falls back to sorting.
	vector<OrderByNullType> null_orders;
	//! Saved constant equality values for prefix columns 0..prefix_count-1 (NULL for runtime parameters),
	//! preserving fast-path bounds if StatisticsPropagator later prunes an always-true constant filter.
	vector<Value> prefix_constants;

	bool Equals(const OrderedIndexScanOptions &other) const {
		if (index_oid != other.index_oid || prefix_count != other.prefix_count || direction != other.direction ||
		    row_limit != other.row_limit || order_column_ids != other.order_column_ids ||
		    null_orders != other.null_orders || prefix_constants.size() != other.prefix_constants.size()) {
			return false;
		}
		for (idx_t i = 0; i < prefix_constants.size(); i++) {
			if (prefix_constants[i].type() != other.prefix_constants[i].type() ||
			    !Value::NotDistinctFrom(prefix_constants[i], other.prefix_constants[i])) {
				return false;
			}
		}
		return true;
	}

	void Serialize(Serializer &serializer) const;
	static unique_ptr<OrderedIndexScanOptions> Deserialize(Deserializer &deserializer);
};

struct TableScanBindData : public TableFunctionData {
	explicit TableScanBindData(TableCatalogEntry &table) : table(table), is_index_scan(false), is_create_index(false) {
	}

	//! The table to scan.
	TableCatalogEntry &table;
	//! The old purpose of this field has been deprecated.
	//! We now use it to express an index scan in the ANALYZE call.
	//! I.e., we const-cast the bind data and set this to true, if we opt for an index scan.
	bool is_index_scan;
	//! Whether or not the table scan is for index creation.
	bool is_create_index;
	//! An empty copy of the index to build in place (only for indexes with delta support).
	//! Set during physical planning, after the logical plan is (de)serialized: not serialized or compared.
	shared_ptr<const BoundIndex> index_template;
	//! The index to build in place when its type has no delta support: its changes are buffered and replayed.
	//! Set like index_template.
	shared_ptr<const CreateIndexInfo> index_build_info;
	//! In what order to scan the row groups
	unique_ptr<RowGroupOrderOptions> order_options;
	//! Subset of partition indices to scan, if null, scan all
	unique_ptr<unordered_set<idx_t>> partitions_to_scan;
	//! Ordered ART index scan specification when an ORDER BY was absorbed into this scan.
	unique_ptr<OrderedIndexScanOptions> ordered_index_scan;

public:
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<TableScanBindData>();
		if (&other.table != &table) {
			return false;
		}
		if (bool(ordered_index_scan) != bool(other.ordered_index_scan)) {
			return false;
		}
		if (ordered_index_scan && !ordered_index_scan->Equals(*other.ordered_index_scan)) {
			return false;
		}
		return true;
	}
	unique_ptr<FunctionData> Copy() const override {
		auto bind_data = make_uniq<TableScanBindData>(table);
		bind_data->is_index_scan = is_index_scan;
		bind_data->is_create_index = is_create_index;
		bind_data->index_template = index_template;
		bind_data->index_build_info = index_build_info;
		bind_data->column_ids = column_ids;
		bind_data->order_options = order_options ? make_uniq<RowGroupOrderOptions>(*order_options) : nullptr;
		bind_data->partitions_to_scan =
		    partitions_to_scan ? make_uniq<unordered_set<idx_t>>(*partitions_to_scan) : nullptr;
		bind_data->ordered_index_scan =
		    ordered_index_scan ? make_uniq<OrderedIndexScanOptions>(*ordered_index_scan) : nullptr;
		return std::move(bind_data);
	}
};

//! The table scan function represents a sequential or index scan over one of DuckDB's base tables.
struct TableScanFunction {
	static void RegisterFunction(BuiltinFunctions &set);
	static TableFunction GetFunction();
};

} // namespace duckdb
