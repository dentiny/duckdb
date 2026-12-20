#include "duckdb/optimizer/ordered_index_scan.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/execution/index/index_scan.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {

OrderedIndexScanOptimizer::OrderedIndexScanOptimizer(ClientContext &context) : context(context) {
}

static optional_idx ExtractConstantLimitTotal(const LogicalLimit &limit) {
	if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
		return optional_idx();
	}
	const idx_t lim = limit.limit_val.GetConstantValue();
	idx_t off = 0;
	if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
		off = limit.offset_val.GetConstantValue();
	} else if (limit.offset_val.Type() != LimitNodeType::UNSET) {
		return optional_idx();
	}
	if (lim > NumericLimits<idx_t>::Maximum() - off) {
		return optional_idx();
	}
	return lim + off;
}

unique_ptr<LogicalOperator> OrderedIndexScanOptimizer::Optimize(unique_ptr<LogicalOperator> op) {
	if (!op) {
		return op;
	}

	if (op->type == LogicalOperatorType::LOGICAL_LIMIT) {
		auto &limit = op->Cast<LogicalLimit>();
		// Walk down through any 1-to-1 projections between LIMIT and ORDER BY.
		reference<unique_ptr<LogicalOperator>> slot(limit.children[0]);
		while (slot.get() && slot.get()->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			slot = slot.get()->children[0];
		}
		if (slot.get() && slot.get()->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
			const auto row_limit = ExtractConstantLimitTotal(limit);
			TryOptimizeOrder(slot.get(), row_limit, /*has_limit=*/true);
			// Recurse below the (possibly replaced) order node without re-testing it as unbounded.
			for (auto &child : slot.get()->children) {
				child = Optimize(std::move(child));
			}
			return op;
		}
	} else if (op->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		TryOptimizeOrder(op, optional_idx(), /*has_limit=*/false);
	}

	for (auto &child : op->children) {
		child = Optimize(std::move(child));
	}
	return op;
}

bool OrderedIndexScanOptimizer::TryOptimizeOrder(unique_ptr<LogicalOperator> &order_op, optional_idx row_limit,
                                                 bool has_limit) {
	if (context.transaction.IsInSharedTransaction()) {
		return false;
	}

	auto &order = order_op->Cast<LogicalOrder>();
	if (order.orders.empty()) {
		return false;
	}

	// ART traversal yields either all-ASC or all-DESC across its key columns.
	const auto direction = order.orders[0].type;
	if (direction != OrderType::ASCENDING && direction != OrderType::DESCENDING) {
		return false;
	}
	for (idx_t i = 1; i < order.orders.size(); i++) {
		if (order.orders[i].type != direction) {
			return false;
		}
	}

	// Resolve ORDER BY expressions through zero or more projections down to a single seq_scan LogicalGet.
	vector<optional_ptr<const Expression>> order_exprs;
	order_exprs.reserve(order.orders.size());
	for (const auto &node : order.orders) {
		order_exprs.push_back(node.expression.get());
	}

	optional_ptr<LogicalOperator> cur = order.children[0].get();
	while (cur && cur->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &proj = cur->Cast<LogicalProjection>();
		for (auto &expr : order_exprs) {
			if (!expr || expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				return false;
			}
			const auto binding = expr->Cast<BoundColumnRefExpression>().Binding();
			const auto col_idx = binding.column_index.GetIndex();
			if (binding.table_index != proj.table_index || col_idx >= proj.expressions.size()) {
				return false;
			}
			expr = proj.expressions[col_idx].get();
		}
		cur = proj.children[0].get();
	}

	if (!cur || cur->type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &get = cur->Cast<LogicalGet>();
	if (get.function.GetName() != "seq_scan" || !get.bind_data || !get.children.empty() || get.sample_options ||
	    get.ordinality_idx.IsValid()) {
		return false;
	}
	auto &bind_data = get.bind_data->Cast<TableScanBindData>();
	if (bind_data.is_create_index || bind_data.order_options || bind_data.partitions_to_scan ||
	    bind_data.ordered_index_scan || !bind_data.table.IsDuckTable()) {
		return false;
	}
	for (const auto &col_idx : get.GetColumnIds()) {
		if (col_idx.IsVirtualColumn() && !col_idx.IsRowIdColumn()) {
			return false;
		}
	}

	auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
	const auto &columns = duck_table.GetColumns();

	vector<LogicalIndex> order_logical_ids;
	order_logical_ids.reserve(order_exprs.size());
	for (const auto &expr : order_exprs) {
		if (!expr || expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return false;
		}
		const auto binding = expr->Cast<BoundColumnRefExpression>().Binding();
		if (binding.table_index != get.table_index) {
			return false;
		}
		const auto &col_idx = get.GetColumnIndex(binding);
		if (col_idx.IsVirtualColumn() || col_idx.HasChildren()) {
			return false;
		}
		const auto logical = col_idx.ToLogical();
		if (columns.GetColumn(logical).Type() != expr->GetReturnType()) {
			return false;
		}
		order_logical_ids.push_back(logical);
	}

	auto &storage = duck_table.GetStorage();
	auto &info = storage.GetDataTableInfo();
	auto &indexes = info->GetIndexes();
	if (indexes.Empty()) {
		return false;
	}
	if (indexes.HasUnbound()) {
		info->BindIndexes(context, ART::TYPE_NAME, true);
	}

	// Collect columns guaranteed non-NULL by table constraints.
	unordered_set<idx_t> not_null_cols;
	for (const auto &constraint : duck_table.GetConstraints()) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			not_null_cols.insert(constraint->Cast<NotNullConstraint>().index.index);
		} else if (constraint->type == ConstraintType::UNIQUE) {
			auto &unique = constraint->Cast<UniqueConstraint>();
			if (unique.IsPrimaryKey()) {
				if (unique.HasIndex()) {
					not_null_cols.insert(unique.GetIndex().index);
				} else {
					for (const auto &col_name : unique.GetColumnNames()) {
						not_null_cols.insert(columns.GetColumn(col_name).Logical().index);
					}
				}
			}
		}
	}

	const auto scan_percentage = Settings::Get<IndexScanPercentageSetting>(context);
	const auto scan_max_count = Settings::Get<IndexScanMaxCountSetting>(context);
	const auto rows_from_percentage = LossyNumericCast<idx_t>(double(storage.GetTotalRows()) * scan_percentage);
	const auto small_limit_threshold = MaxValue<idx_t>(scan_max_count, rows_from_percentage);
	const bool small_constant_limit = has_limit && row_limit.IsValid() && row_limit.GetIndex() <= small_limit_threshold;

	auto &tx = DuckTransaction::Get(context, storage.GetAttached());
	bool found_best = false;
	idx_t best_oid = DConstants::INVALID_INDEX;
	idx_t best_prefix_count = 0;
	bool best_has_order_range = false;
	idx_t best_key_count = NumericLimits<idx_t>::Maximum();
	vector<Value> best_prefix_constants;

	for (auto entry : indexes.BuiltIndexEntries()) {
		if (entry->GetBindState() != IndexBindState::BOUND || !entry->AddedBefore(tx.view.visibility_bound) ||
		    entry->GetIndexType() != ART::TYPE_NAME) {
			continue;
		}
		auto handle = entry->GetReadHandle<BoundIndex>();
		const auto &art = handle->Cast<ART>();

		vector<LogicalIndex> key_logical_ids;
		vector<PhysicalIndex> key_physical_ids;
		if (!IndexScan::TryGetOrderPreservingARTKeys(art, columns, key_logical_ids, key_physical_ids)) {
			continue;
		}

		const auto preds = IndexScan::ExtractOrderedKeyPredicates(context, columns, get.GetColumnIds(),
		                                                          &get.table_filters, key_logical_ids,
		                                                          /*resolve_parameters=*/false);

		// ART omits rows where any key column is NULL; every key column must be guaranteed non-NULL.
		bool all_keys_non_null = true;
		for (idx_t k = 0; k < key_logical_ids.size(); k++) {
			if (not_null_cols.find(key_logical_ids[k].index) == not_null_cols.end() && !preds[k].rejects_null) {
				all_keys_non_null = false;
				break;
			}
		}
		if (!all_keys_non_null) {
			continue;
		}

		// Find prefix_count where leading columns 0..p-1 are fixed by equality and p..p+r-1 match ORDER BY.
		for (idx_t p = 0; p + order_logical_ids.size() <= key_logical_ids.size(); p++) {
			if (p > 0 && !preds[p - 1].has_equality) {
				break;
			}
			bool matches_order = true;
			for (idx_t j = 0; j < order_logical_ids.size(); j++) {
				if (key_logical_ids[p + j] != order_logical_ids[j]) {
					matches_order = false;
					break;
				}
			}
			if (!matches_order) {
				continue;
			}

			const bool has_order_range = preds[p].has_equality || preds[p].has_lower || preds[p].has_upper;
			const bool is_selective = p > 0 || has_order_range;
			// Without a small constant LIMIT (early-stop), only use ordered index scan when selective predicates exist.
			if (!small_constant_limit && !is_selective) {
				continue;
			}

			const idx_t key_count = key_logical_ids.size();
			const bool better =
			    !found_best || p > best_prefix_count ||
			    (p == best_prefix_count && has_order_range && !best_has_order_range) ||
			    (p == best_prefix_count && has_order_range == best_has_order_range && key_count < best_key_count);
			if (better) {
				found_best = true;
				best_oid = entry->GetIndexOid();
				best_prefix_count = p;
				best_has_order_range = has_order_range;
				best_key_count = key_count;
				best_prefix_constants.clear();
				best_prefix_constants.reserve(p);
				for (idx_t i = 0; i < p; i++) {
					if (!preds[i].equality_is_param && !preds[i].equality_value.IsNull()) {
						best_prefix_constants.push_back(preds[i].equality_value);
					} else {
						best_prefix_constants.emplace_back();
					}
				}
			}
		}
	}

	if (!found_best) {
		return false;
	}

	auto opts = make_uniq<OrderedIndexScanOptions>();
	opts->index_oid = best_oid;
	opts->prefix_count = best_prefix_count;
	opts->direction = direction;
	opts->row_limit = row_limit;
	opts->order_column_ids = std::move(order_logical_ids);
	opts->null_orders.reserve(order.orders.size());
	for (const auto &node : order.orders) {
		opts->null_orders.push_back(node.null_order);
	}
	opts->prefix_constants = std::move(best_prefix_constants);

	get.bind_data.write().Cast<TableScanBindData>().ordered_index_scan = std::move(opts);
	get.function.order_preservation_type = OrderPreservationType::FIXED_ORDER;
	get.function.late_materialization = false;
	get.function.sampling_pushdown = false;
	get.function.set_partitions_to_scan = nullptr;
	get.virtual_columns.erase(COLUMN_IDENTIFIER_ROW_NUMBER);

	auto child = std::move(order.children[0]);
	if (order.HasProjectionMap()) {
		child = LogicalJoin::PromoteJoinSide(std::move(child), std::move(order.projection_map));
	}
	order_op = std::move(child);
	return true;
}

} // namespace duckdb
