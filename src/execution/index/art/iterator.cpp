#include "duckdb/execution/index/art/iterator.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/array.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/execution/index/art/const_prefix_handle.hpp"
#include "duckdb/execution/index/art/node.hpp"
#include "duckdb/execution/index/art/node256_leaf.hpp"
#include "duckdb/execution/index/art/node_handle.hpp"
#include "duckdb/execution/index/art/prefix_handle.hpp"
#include "duckdb/execution/index/index_lock.hpp"

namespace duckdb {

RowIdVectorOutput::RowIdVectorOutput(const idx_t capacity_p) : capacity(capacity_p) {
}

bool RowIdVectorOutput::TryAdd(const row_t row_id) {
	D_ASSERT(row_ids.size() <= capacity);
	if (row_ids.size() >= capacity) {
		if (!may_have_duplicates || strictly_increasing) {
			return false;
		}
		Normalize();
		if (row_ids.size() >= capacity) {
			return false;
		}
	}
	if (strictly_increasing && !row_ids.empty() && row_id <= row_ids.back()) {
		strictly_increasing = false;
	}
	row_ids.push_back(row_id);
	return true;
}

void RowIdVectorOutput::Normalize() {
	if (strictly_increasing) {
		return;
	}
	if (row_ids.size() > 1) {
		std::sort(row_ids.begin(), row_ids.end());
		if (may_have_duplicates) {
			row_ids.erase(std::unique(row_ids.begin(), row_ids.end()), row_ids.end());
		} else {
			D_ASSERT(std::adjacent_find(row_ids.begin(), row_ids.end()) == row_ids.end());
		}
	}
	strictly_increasing = true;
}

//===--------------------------------------------------------------------===//
// IteratorKey
//===--------------------------------------------------------------------===//

bool IteratorKey::Contains(const ARTKey &key) const {
	if (Size() < key.len) {
		return false;
	}
	for (idx_t i = 0; i < key.len; i++) {
		if (key_bytes[i] != key.data[i]) {
			return false;
		}
	}
	return true;
}

int IteratorKey::ComparePrefix(const ARTKey &key, const uint8_t nested_depth) const {
	D_ASSERT(Size() >= nested_depth);
	const auto this_len = Size() - nested_depth;
	const auto min_len = MinValue<idx_t>(this_len, key.len);
	for (idx_t i = 0; i < min_len; i++) {
		if (key_bytes[i] < key.data[i]) {
			return -1;
		}
		if (key_bytes[i] > key.data[i]) {
			return 1;
		}
	}
	if (this_len < key.len) {
		return -1;
	}
	return 0;
}

bool IteratorKey::GreaterThan(const ARTKey &key, const bool equal, const uint8_t nested_depth) const {
	for (idx_t i = 0; i < MinValue<idx_t>(Size(), key.len); i++) {
		if (key_bytes[i] > key.data[i]) {
			return true;
		} else if (key_bytes[i] < key.data[i]) {
			return false;
		}
	}

	// Returns true, if current_key is greater than (or equal to) key.
	D_ASSERT(Size() >= nested_depth);
	auto this_len = Size() - nested_depth;
	return equal ? this_len > key.len : this_len >= key.len;
}

bool IteratorKey::IsPastUpperBound(const ARTKey &upper_bound, const bool equal, const uint8_t nested_depth) const {
	const auto cmp = ComparePrefix(upper_bound, nested_depth);
	return equal ? cmp > 0 : cmp >= 0;
}

bool IteratorKey::IsPastLowerBound(const ARTKey &lower_bound, const bool equal, const uint8_t nested_depth) const {
	const auto cmp = ComparePrefix(lower_bound, nested_depth);
	return equal ? cmp < 0 : cmp <= 0;
}

//===--------------------------------------------------------------------===//
// Iterator
//===--------------------------------------------------------------------===//

template <typename Output, bool REVERSE>
ARTScanProgress Iterator::ScanInternal(const ARTKey &bound, Output &output, bool equal) {
	bool has_next;
	do {
		// An empty bound indicates that no bound exists.
		if (!bound.Empty()) {
			if (status == GateStatus::GATE_NOT_SET || entered_nested_leaf) {
				const bool past_bound = REVERSE ? current_key.IsPastLowerBound(bound, equal, nested_depth)
				                                : current_key.IsPastUpperBound(bound, equal, nested_depth);
				if (past_bound) {
					return ARTScanProgress::COMPLETED;
				}
			}
		}

		// Set the current key in the output policy.
		D_ASSERT(current_key.Size() >= nested_depth);
		auto key_len = current_key.Size() - nested_depth;
		output.SetKey(current_key, key_len);

		switch (last_leaf_ptr.GetType()) {
		case NType::LEAF_INLINED: {
			if (!output.TryAdd(last_leaf_ptr.GetRowId())) {
				return ARTScanProgress::PAUSED;
			}
			break;
		}
		case NType::LEAF: {
			D_ASSERT(nested_depth == 0);
			if (!resume_state.has_cached_row_ids) {
				resume_state.cached_row_ids.clear();
				Leaf::DeprecatedGetRowIds(art, last_leaf_ptr, resume_state.cached_row_ids,
				                          NumericLimits<idx_t>::Maximum());
				resume_state.cached_row_ids_it = resume_state.cached_row_ids.begin();
				resume_state.has_cached_row_ids = true;
			}
			// Try to output the next entry in the deprecated leaf chain.
			while (resume_state.cached_row_ids_it != resume_state.cached_row_ids.end()) {
				if (!output.TryAdd(*resume_state.cached_row_ids_it)) {
					// If we pause here, then scanning will resume at cached_row_ids_it.
					return ARTScanProgress::PAUSED;
				}
				++resume_state.cached_row_ids_it;
			}
			resume_state.has_cached_row_ids = false;
			break;
		}
		case NType::NODE_7_LEAF:
		case NType::NODE_15_LEAF:
		case NType::NODE_256_LEAF: {
			// If we haven't traversed this leaf yet, set nested_started to true (allows us to pick up iteration again
			// in case we fill the output with capacity).
			if (!resume_state.nested_started) {
				resume_state.nested_byte = 0;
				resume_state.nested_started = true;
			}
			// Try to output the next inlined leaf.
			array<uint8_t, Node256Leaf::CAPACITY> bytes;
			auto byte_count = last_leaf_ptr.GetBytes(art, array_ptr<uint8_t>(bytes.data(), bytes.size()));
			for (idx_t i = 0; i < byte_count; i++) {
				if (bytes[i] < resume_state.nested_byte) {
					continue;
				}
				resume_state.nested_byte = bytes[i];
				row_id[ROW_ID_SIZE - 1] = resume_state.nested_byte;
				ARTKey rid_key(&row_id[0], ROW_ID_SIZE);
				if (!output.TryAdd(rid_key.GetRowId())) {
					// If we pause here, then scanning will resume at nested_byte in the current leaf.
					return ARTScanProgress::PAUSED;
				}
			}
			resume_state.nested_started = false;
			break;
		}
		default:
			throw InternalException("Invalid leaf type for index scan.");
		}

		entered_nested_leaf = false;
		has_next = REVERSE ? Prev() : Next();
	} while (has_next);
	return ARTScanProgress::COMPLETED;
}

template <typename Output>
ARTScanProgress Iterator::Scan(const ARTKey &upper_bound, Output &output, bool equal) {
	return ScanInternal<Output, false>(upper_bound, output, equal);
}

template <typename Output>
ARTScanProgress Iterator::ScanReverse(const ARTKey &lower_bound, Output &output, bool equal) {
	return ScanInternal<Output, true>(lower_bound, output, equal);
}

// Explicit template instantiations for the output policies.
template ARTScanProgress Iterator::Scan<RowIdSetOutput>(const ARTKey &, RowIdSetOutput &, bool);
template ARTScanProgress Iterator::Scan<RowIdVectorOutput>(const ARTKey &, RowIdVectorOutput &, bool);
template ARTScanProgress Iterator::Scan<KeyRowIdOutput>(const ARTKey &, KeyRowIdOutput &, bool);
template ARTScanProgress Iterator::Scan<OrderedRowIdOutput>(const ARTKey &, OrderedRowIdOutput &, bool);
template ARTScanProgress Iterator::Scan<OrderedKeyRowIdOutput>(const ARTKey &, OrderedKeyRowIdOutput &, bool);
template ARTScanProgress Iterator::ScanReverse<OrderedRowIdOutput>(const ARTKey &, OrderedRowIdOutput &, bool);
template ARTScanProgress Iterator::ScanReverse<OrderedKeyRowIdOutput>(const ARTKey &, OrderedKeyRowIdOutput &, bool);

void Iterator::FindMinimum(NodePtr current_ptr) {
	while (current_ptr.HasMetadata()) {
		// Found the minimum.
		if (current_ptr.IsAnyLeaf()) {
			last_leaf_ptr = current_ptr;
			return;
		}

		// We are passing a gate node.
		if (current_ptr.GetGateStatus() == GateStatus::GATE_SET) {
			D_ASSERT(status == GateStatus::GATE_NOT_SET);
			status = GateStatus::GATE_SET;
			entered_nested_leaf = true;
			nested_depth = 0;
		}

		// Traverse the prefix.
		if (current_ptr.GetType() == NType::PREFIX) {
			NodePtr child_ptr;
			{
				ConstNodeHandle handle(art, current_ptr);
				auto data = handle.GetPtr();
				auto count = data[art.PrefixCount()];

				for (idx_t i = 0; i < count; i++) {
					current_key.Push(data[i]);
					if (status == GateStatus::GATE_SET) {
						row_id[nested_depth] = data[i];
						nested_depth++;
						D_ASSERT(nested_depth < PrefixHandle::ROW_ID_SIZE);
					}
				}
				// Copy the child locator before releasing the prefix handle.
				child_ptr = ConstPrefixHandle::ChildRef(art, handle);
			}
			nodes.emplace(current_ptr, 0);
			current_ptr = child_ptr;
			continue;
		}

		// Go to the leftmost entry in the current node.
		uint8_t byte = 0;
		auto child_ptr = current_ptr.GetNextChildNode(art, byte);
		D_ASSERT(child_ptr);

		// Move to the leftmost node.
		current_key.Push(byte);
		if (status == GateStatus::GATE_SET) {
			row_id[nested_depth] = byte;
			nested_depth++;
			D_ASSERT(nested_depth < PrefixHandle::ROW_ID_SIZE);
		}
		nodes.emplace(current_ptr, byte);
		current_ptr = child_ptr.Get();
	}
	// Should always have a node with metadata.
	throw InternalException("ART Iterator::FindMinimum: Reached node without metadata");
}

void Iterator::FindMaximum(NodePtr current_ptr) {
	while (current_ptr.HasMetadata()) {
		// Found the maximum.
		if (current_ptr.IsAnyLeaf()) {
			last_leaf_ptr = current_ptr;
			return;
		}

		// We are passing a gate node.
		if (current_ptr.GetGateStatus() == GateStatus::GATE_SET) {
			D_ASSERT(status == GateStatus::GATE_NOT_SET);
			status = GateStatus::GATE_SET;
			entered_nested_leaf = true;
			nested_depth = 0;
		}

		// Traverse the prefix.
		if (current_ptr.GetType() == NType::PREFIX) {
			NodePtr child_ptr;
			{
				ConstNodeHandle handle(art, current_ptr);
				auto data = handle.GetPtr();
				auto count = data[art.PrefixCount()];

				for (idx_t i = 0; i < count; i++) {
					current_key.Push(data[i]);
					if (status == GateStatus::GATE_SET) {
						row_id[nested_depth] = data[i];
						nested_depth++;
						D_ASSERT(nested_depth < PrefixHandle::ROW_ID_SIZE);
					}
				}
				child_ptr = ConstPrefixHandle::ChildRef(art, handle);
			}
			nodes.emplace(current_ptr, 0);
			current_ptr = child_ptr;
			continue;
		}

		// Go to the rightmost entry in the current node.
		uint8_t byte = NumericLimits<uint8_t>::Maximum();
		auto child_ptr = current_ptr.GetPrevChildNode(art, byte);
		D_ASSERT(child_ptr);

		// Move to the rightmost node.
		current_key.Push(byte);
		if (status == GateStatus::GATE_SET) {
			row_id[nested_depth] = byte;
			nested_depth++;
			D_ASSERT(nested_depth < PrefixHandle::ROW_ID_SIZE);
		}
		nodes.emplace(current_ptr, byte);
		current_ptr = child_ptr.Get();
	}
	throw InternalException("ART Iterator::FindMaximum: Reached node without metadata");
}

bool Iterator::LowerBound(NodePtr current_ptr, const ARTKey &key, const bool equal) {
	idx_t depth = 0;

	while (current_ptr.HasMetadata()) {
		if (depth == key.len) {
			D_ASSERT(status == GateStatus::GATE_NOT_SET);
			if (!equal) {
				return Next();
			}
			FindMinimum(current_ptr);
			return true;
		}

		// We found any leaf node, or a gate before consuming all bytes of key.
		if (current_ptr.IsAnyLeaf() || current_ptr.GetGateStatus() == GateStatus::GATE_SET) {
			D_ASSERT(status == GateStatus::GATE_NOT_SET);
			return Next();
		}

		D_ASSERT(current_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET);
		if (current_ptr.GetType() != NType::PREFIX) {
			auto next_byte = key[depth];
			auto child_ptr = current_ptr.GetNextChildNode(art, next_byte);

			// The key is greater than any key in this subtree.
			if (!child_ptr) {
				return Next();
			}

			current_key.Push(next_byte);
			nodes.emplace(current_ptr, next_byte);

			// We return the minimum because all keys are greater than the lower bound.
			if (next_byte > key[depth]) {
				FindMinimum(child_ptr.Get());
				return true;
			}

			// Move to the child and increment depth.
			current_ptr = child_ptr.Get();
			depth++;
			continue;
		}

		// Copy the prefix bytes and child while the prefix is pinned.
		uint8_t prefix_count;
		NodePtr prefix_child_ptr;
		const auto prefix_offset = current_key.Size();
		{
			ConstNodeHandle handle(art, current_ptr);
			auto data = handle.GetPtr();
			prefix_count = data[art.PrefixCount()];
			prefix_child_ptr = ConstPrefixHandle::ChildRef(art, handle);

			for (idx_t i = 0; i < prefix_count; i++) {
				current_key.Push(data[i]);
			}
			nodes.emplace(current_ptr, 0);
		}

		// Compare the copied prefix bytes with the remaining key bytes.
		const auto compare_len = MinValue<idx_t>(prefix_count, key.len - depth);
		for (idx_t i = 0; i < compare_len; i++) {
			if (current_key[prefix_offset + i] < key[depth + i]) {
				return Next();
			}
			if (current_key[prefix_offset + i] > key[depth + i]) {
				FindMinimum(prefix_child_ptr);
				return true;
			}
		}

		depth += compare_len;
		if (depth == key.len) {
			if (!equal) {
				return Next();
			}
			FindMinimum(prefix_child_ptr);
			return true;
		}
		current_ptr = prefix_child_ptr;
	}
	throw InternalException("ART Iterator::LowerBound: Reached node without metadata");
}

bool Iterator::UpperBound(NodePtr current_ptr, const ARTKey &key, const bool equal) {
	idx_t depth = 0;

	while (current_ptr.HasMetadata()) {
		if (depth == key.len) {
			D_ASSERT(status == GateStatus::GATE_NOT_SET);
			if (!equal) {
				return Prev();
			}
			FindMaximum(current_ptr);
			return true;
		}

		// Stored key ended before key: stored key < key.
		if (current_ptr.IsAnyLeaf() || current_ptr.GetGateStatus() == GateStatus::GATE_SET) {
			D_ASSERT(status == GateStatus::GATE_NOT_SET);
			FindMaximum(current_ptr);
			return true;
		}

		D_ASSERT(current_ptr.GetGateStatus() == GateStatus::GATE_NOT_SET);
		if (current_ptr.GetType() != NType::PREFIX) {
			auto prev_byte = key[depth];
			auto child_ptr = current_ptr.GetPrevChildNode(art, prev_byte);

			// All keys in this subtree are greater than key.
			if (!child_ptr) {
				return Prev();
			}

			current_key.Push(prev_byte);
			nodes.emplace(current_ptr, prev_byte);

			if (prev_byte < key[depth]) {
				FindMaximum(child_ptr.Get());
				return true;
			}

			current_ptr = child_ptr.Get();
			depth++;
			continue;
		}

		uint8_t prefix_count;
		NodePtr prefix_child_ptr;
		const auto prefix_offset = current_key.Size();
		{
			ConstNodeHandle handle(art, current_ptr);
			auto data = handle.GetPtr();
			prefix_count = data[art.PrefixCount()];
			prefix_child_ptr = ConstPrefixHandle::ChildRef(art, handle);

			for (idx_t i = 0; i < prefix_count; i++) {
				current_key.Push(data[i]);
			}
			nodes.emplace(current_ptr, 0);
		}

		const auto compare_len = MinValue<idx_t>(prefix_count, key.len - depth);
		for (idx_t i = 0; i < compare_len; i++) {
			if (current_key[prefix_offset + i] > key[depth + i]) {
				return Prev();
			}
			if (current_key[prefix_offset + i] < key[depth + i]) {
				FindMaximum(prefix_child_ptr);
				return true;
			}
		}

		depth += compare_len;
		if (depth == key.len) {
			if (!equal) {
				return Prev();
			}
			FindMaximum(prefix_child_ptr);
			return true;
		}
		current_ptr = prefix_child_ptr;
	}
	throw InternalException("ART Iterator::UpperBound: Reached node without metadata");
}

bool Iterator::Next() {
	while (!nodes.empty()) {
		auto &top = nodes.top();
		D_ASSERT(!top.node_ptr.IsAnyLeaf());

		if (top.node_ptr.GetType() == NType::PREFIX) {
			PopNode();
			continue;
		}

		if (top.byte == NumericLimits<uint8_t>::Maximum()) {
			// No more children of this node.
			// Move up the tree by popping the key byte of the current node.
			PopNode();
			continue;
		}

		top.byte++;
		auto child_ptr = top.node_ptr.GetNextChildNode(art, top.byte);
		if (!child_ptr) {
			// No more children of this node.
			// Move up the tree by popping the key byte of the current node.
			PopNode();
			continue;
		}

		current_key.Pop(1);
		current_key.Push(top.byte);
		if (status == GateStatus::GATE_SET) {
			row_id[nested_depth - 1] = top.byte;
		}

		FindMinimum(child_ptr.Get());
		return true;
	}
	return false;
}

bool Iterator::Prev() {
	while (!nodes.empty()) {
		auto &top = nodes.top();
		D_ASSERT(!top.node_ptr.IsAnyLeaf());

		if (top.node_ptr.GetType() == NType::PREFIX) {
			PopNode();
			continue;
		}

		if (top.byte == 0) {
			PopNode();
			continue;
		}

		top.byte--;
		auto child_ptr = top.node_ptr.GetPrevChildNode(art, top.byte);
		if (!child_ptr) {
			PopNode();
			continue;
		}

		current_key.Pop(1);
		current_key.Push(top.byte);
		if (status == GateStatus::GATE_SET) {
			row_id[nested_depth - 1] = top.byte;
		}

		FindMaximum(child_ptr.Get());
		return true;
	}
	return false;
}

void Iterator::PopNode() {
	auto gate_status = nodes.top().node_ptr.GetGateStatus();

	// Pop the byte and the node.
	if (nodes.top().node_ptr.GetType() != NType::PREFIX) {
		current_key.Pop(1);
		if (status == GateStatus::GATE_SET) {
			nested_depth--;
			D_ASSERT(nested_depth < PrefixHandle::ROW_ID_SIZE);
		}

	} else {
		// Pop all prefix bytes and the node.
		ConstNodeHandle handle(art, nodes.top().node_ptr);
		auto data = handle.GetPtr();
		auto prefix_byte_count = data[art.PrefixCount()];
		current_key.Pop(prefix_byte_count);

		if (status == GateStatus::GATE_SET) {
			nested_depth -= prefix_byte_count;
			D_ASSERT(nested_depth < PrefixHandle::ROW_ID_SIZE);
		}
	}
	nodes.pop();

	// We are popping a gate node.
	if (gate_status == GateStatus::GATE_SET) {
		D_ASSERT(status == GateStatus::GATE_SET);
		status = GateStatus::GATE_NOT_SET;
	}
}

//===--------------------------------------------------------------------===//
// ARTOrderedScanCursor
//===--------------------------------------------------------------------===//

ARTOrderedScanCursor::ARTOrderedScanCursor(const ART &art_p, const ARTOrderedScanBounds &bounds)
    : art(art_p), it(art_p), reverse(bounds.reverse) {
	IndexLock lock(art);
	if (!art.root_ptr.HasMetadata()) {
		exhausted = true;
		return;
	}
	if (!reverse) {
		stop_bound = bounds.upper_bound;
		stop_inclusive = bounds.upper_inclusive;
		if (bounds.lower_bound.Empty()) {
			it.FindMinimum(art.root_ptr);
		} else if (!it.LowerBound(art.root_ptr, bounds.lower_bound, bounds.lower_inclusive)) {
			exhausted = true;
		}
	} else {
		stop_bound = bounds.lower_bound;
		stop_inclusive = bounds.lower_inclusive;
		if (bounds.upper_bound.Empty()) {
			it.FindMaximum(art.root_ptr);
		} else if (!it.UpperBound(art.root_ptr, bounds.upper_bound, bounds.upper_inclusive)) {
			exhausted = true;
		}
	}
}

void ARTOrderedScanCursor::NextBatch(unsafe_vector<row_t> &row_ids, idx_t max_count) {
	if (exhausted || max_count == 0) {
		return;
	}
	IndexLock lock(art);
	OrderedRowIdOutput output(row_ids, row_ids.size() + max_count);
	const auto progress = reverse ? it.ScanReverse(stop_bound, output, stop_inclusive)
	                              : it.Scan(stop_bound, output, stop_inclusive);
	if (progress == ARTScanProgress::COMPLETED) {
		exhausted = true;
	}
}

void ARTOrderedScanCursor::NextBatchWithKeys(ArenaAllocator &arena, unsafe_vector<ARTKey> &keys,
                                             unsafe_vector<row_t> &row_ids, idx_t max_count) {
	if (exhausted || max_count == 0) {
		return;
	}
	IndexLock lock(art);
	OrderedKeyRowIdOutput output(arena, keys, row_ids, row_ids.size() + max_count);
	const auto progress = reverse ? it.ScanReverse(stop_bound, output, stop_inclusive)
	                              : it.Scan(stop_bound, output, stop_inclusive);
	if (progress == ARTScanProgress::COMPLETED) {
		exhausted = true;
	}
}

} // namespace duckdb
