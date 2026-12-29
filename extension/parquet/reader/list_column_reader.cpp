#include <stdint.h>
#include <algorithm>
#include <utility>

#include "duckdb/common/vector/list_vector.hpp"
#include "reader/list_column_reader.hpp"
#include "parquet_reader.hpp"
#include "column_reader.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_size.hpp"
#include "resizable_buffer.hpp"

namespace duckdb {
struct ParquetColumnSchema;

void ListColumnReader::ConsumeOverflow(idx_t consumed_count) {
	if (consumed_count < overflow_child_count) {
		read_vector.Slice(read_vector, consumed_count, overflow_child_count);
		overflow_child_count -= consumed_count;
		read_vector.Verify();
		for (idx_t i = 0; i < overflow_child_count; i++) {
			child_defines_ptr[i] = child_defines_ptr[consumed_count + i];
			child_repeats_ptr[i] = child_repeats_ptr[consumed_count + i];
		}
	} else {
		overflow_child_count = 0;
	}
}

idx_t ListColumnReader::Read(ColumnReaderInput &input, Vector &result) {
	ApplyPendingSkips(input.define_out, input.repeat_out);

	D_ASSERT(ListVector::GetListSize(result) == 0);
	auto result_ptr = FlatVector::GetDataMutable<list_entry_t>(result);
	auto &result_mask = FlatVector::ValidityMutable(result);

	idx_t result_offset = 0;
	auto &num_values = input.num_values;
	auto &define_out = input.define_out;
	auto &repeat_out = input.repeat_out;

	// if an individual list is longer than STANDARD_VECTOR_SIZE we actually have to loop the child read to fill it
	bool finished = false;
	while (!finished) {
		idx_t child_actual_num_values = 0;

		// check if we have any overflow from a previous read
		if (overflow_child_count == 0) {
			child_defines.Zero();
			child_repeats.Zero();
			auto child_req_num_values =
			    MinValue<idx_t>(STANDARD_VECTOR_SIZE, child_column_reader->GroupRowsAvailable());
			read_vector.ResetFromCache(read_cache);

			ColumnReaderInput child_input(child_req_num_values, child_defines_ptr, child_repeats_ptr);
			child_actual_num_values = child_column_reader->Read(child_input, read_vector);
		} else {
			child_actual_num_values = overflow_child_count;
			overflow_child_count = 0;
		}

		if (child_actual_num_values == 0) {
			break;
		}
		read_vector.Verify();
		idx_t current_chunk_offset = ListVector::GetListSize(result);

		idx_t child_idx;
		for (child_idx = 0; child_idx < child_actual_num_values; child_idx++) {
			if (child_repeats_ptr[child_idx] == MaxRepeat()) {
				// value repeats on this level, append
				if (result_offset == 0) {
					throw DataCorruptionException(
					    "Corrupt Parquet file: a value in list column \"%s\" repeats a list before any list started",
					    Schema().name);
				}
				result_ptr[result_offset - 1].length++;
				continue;
			}

			if (result_offset >= num_values) {
				// we ran out of output space
				finished = true;
				break;
			}
			if (child_defines_ptr[child_idx] >= MaxDefine()) {
				// value has been defined down the stack, hence it is NOT NULL
				result_ptr[result_offset].offset = child_idx + current_chunk_offset;
				result_ptr[result_offset].length = 1;
			} else if (child_defines_ptr[child_idx] == MaxDefine() - 1) {
				// empty list
				result_ptr[result_offset].offset = child_idx + current_chunk_offset;
				result_ptr[result_offset].length = 0;
			} else {
				// value is NULL somewhere up the stack
				result_mask.SetInvalid(result_offset);
				result_ptr[result_offset].offset = 0;
				result_ptr[result_offset].length = 0;
			}

			if (repeat_out) {
				repeat_out[result_offset] = child_repeats_ptr[child_idx];
			}
			if (define_out) {
				define_out[result_offset] = child_defines_ptr[child_idx];
			}

			result_offset++;
		}
		ListVector::Append(result, read_vector, child_idx);

		// keep any unhandled elements in the overflow vector for the next call
		if (child_idx < child_actual_num_values && result_offset == num_values) {
			overflow_child_count = child_actual_num_values;
			ConsumeOverflow(child_idx);
		}
	}
	FlatVector::SetSize(result, count_t(result_offset));
	return result_offset;
}

void ListColumnReader::Select(ColumnReaderInput &input, Vector &result, const SelectionVector &sel,
                              idx_t approved_tuple_count) {
	auto &num_values = input.num_values;
	if (approved_tuple_count == 0) {
		Skip(num_values);
		ConstantVector::SetNull(result, count_t(num_values));
		return;
	}
	if (approved_tuple_count * 2 >= num_values) {
		ColumnReader::Select(input, result, sel, approved_tuple_count);
		return;
	}
	ApplyPendingSkips(input.define_out, input.repeat_out);

	D_ASSERT(ListVector::GetListSize(result) == 0);
	auto result_ptr = FlatVector::GetDataMutable<list_entry_t>(result);
	auto &result_mask = FlatVector::ValidityMutable(result);

	if (!child_sel.data()) {
		child_sel.Initialize(STANDARD_VECTOR_SIZE);
		append_sel.Initialize(STANDARD_VECTOR_SIZE);
	}

	auto &define_out = input.define_out;
	auto &repeat_out = input.repeat_out;

	idx_t result_offset = 0;
	idx_t sel_idx = 0;
	bool current_row_selected = false;
	bool finished = false;

	while (!finished) {
		const bool from_overflow = overflow_child_count > 0;
		const idx_t count = from_overflow
		                        ? overflow_child_count
		                        : child_column_reader->PeekRepeatLevels(child_repeats_ptr, STANDARD_VECTOR_SIZE);
		if (count == 0) {
			break;
		}

		idx_t batch_sel_idx = sel_idx;
		idx_t active_row = result_offset > 0 ? result_offset - 1 : 0;
		idx_t child_sel_count = 0;
		idx_t child_idx;

		for (child_idx = 0; child_idx < count; child_idx++) {
			if (child_repeats_ptr[child_idx] == MaxRepeat()) {
				if (result_offset == 0) {
					throw DataCorruptionException(
					    "Corrupt Parquet file: a value in list column \"%s\" repeats a list before any list started",
					    Schema().name);
				}
				if (current_row_selected) {
					child_sel.set_index(child_sel_count++, child_idx);
				}
				continue;
			}
			if (result_offset >= num_values || sel_idx == approved_tuple_count) {
				finished = true;
				break;
			}
			current_row_selected = sel.get_index(sel_idx) == result_offset;
			if (current_row_selected) {
				child_sel.set_index(child_sel_count++, child_idx);
				sel_idx++;
			} else {
				result_ptr[result_offset].offset = 0;
				result_ptr[result_offset].length = 0;
			}
			result_offset++;
		}

		if (child_idx == 0) {
			D_ASSERT(finished);
			break;
		}

		if (child_sel_count == 0) {
			if (from_overflow) {
				ConsumeOverflow(child_idx);
			} else {
				child_column_reader->Skip(child_idx);
			}
			continue;
		}

		if (!from_overflow) {
			child_defines.Zero();
			read_vector.ResetFromCache(read_cache);
			ColumnReaderInput child_input(child_idx, child_defines_ptr, child_repeats_ptr);
			child_column_reader->Select(child_input, read_vector, child_sel, child_sel_count);
		}

		const idx_t current_list_size = ListVector::GetListSize(result);
		idx_t append_count = 0;
		for (idx_t k = 0; k < child_sel_count; k++) {
			const auto s = child_sel.get_index(k);
			if (child_repeats_ptr[s] == MaxRepeat()) {
				result_ptr[active_row].length++;
				append_sel.set_index(append_count++, s);
				continue;
			}
			active_row = sel.get_index(batch_sel_idx++);
			if (child_defines_ptr[s] >= MaxDefine()) {
				result_ptr[active_row].offset = current_list_size + append_count;
				result_ptr[active_row].length = 1;
				append_sel.set_index(append_count++, s);
			} else if (child_defines_ptr[s] == MaxDefine() - 1) {
				result_ptr[active_row].offset = current_list_size + append_count;
				result_ptr[active_row].length = 0;
			} else {
				result_mask.SetInvalid(active_row);
				result_ptr[active_row].offset = 0;
				result_ptr[active_row].length = 0;
			}
			if (repeat_out) {
				repeat_out[active_row] = child_repeats_ptr[s];
			}
			if (define_out) {
				define_out[active_row] = child_defines_ptr[s];
			}
		}
		D_ASSERT(batch_sel_idx == sel_idx);

		if (append_count == child_idx) {
			ListVector::Append(result, read_vector, child_idx);
		} else if (append_count > 0) {
			ListVector::Append(result, read_vector, append_sel, append_count);
		}

		if (from_overflow) {
			ConsumeOverflow(child_idx);
		}
	}

	if (sel_idx == approved_tuple_count && result_offset < num_values) {
		std::fill_n(result_ptr + result_offset, num_values - result_offset, list_entry_t(0, 0));
		Skip(num_values - result_offset);
		result_offset = num_values;
	}
	if (result_offset != num_values) {
		throw DataCorruptionException("Mismatch in parquet read for column \"%s\", expected %llu rows, got %llu",
		                              Schema().name, num_values, result_offset);
	}
	FlatVector::SetSize(result, count_t(num_values));
}

idx_t ListColumnReader::PeekRepeatLevels(uint8_t *repeat_out, idx_t max_count) {
	ApplyPendingSkips(nullptr, nullptr);
	if (max_count == 0) {
		return 0;
	}
	const idx_t peek_count = overflow_child_count > 0
	                             ? overflow_child_count
	                             : child_column_reader->PeekRepeatLevels(child_repeats_ptr, STANDARD_VECTOR_SIZE);
	if (peek_count == 0) {
		return 0;
	}
	if (child_repeats_ptr[0] == MaxRepeat()) {
		throw DataCorruptionException(
		    "Corrupt Parquet file: a value in list column \"%s\" repeats a list before any list started",
		    Schema().name);
	}
	idx_t out_count = 0;
	for (idx_t i = 0; i < peek_count && out_count < max_count; i++) {
		if (child_repeats_ptr[i] != MaxRepeat()) {
			repeat_out[out_count++] = child_repeats_ptr[i];
		}
	}
	return out_count;
}

ListColumnReader::ListColumnReader(const ParquetReader &reader, const ParquetColumnSchema &schema,
                                   unique_ptr<ColumnReader> child_column_reader_p)
    : ColumnReader(reader, schema), child_column_reader(std::move(child_column_reader_p)),
      read_cache(reader.allocator, ListType::GetChildType(Type())), read_vector(read_cache), overflow_child_count(0) {
	child_defines.Resize(reader.allocator, STANDARD_VECTOR_SIZE);
	child_repeats.Resize(reader.allocator, STANDARD_VECTOR_SIZE);
	child_defines_ptr = (uint8_t *)child_defines.GetCurrentLoc();
	child_repeats_ptr = (uint8_t *)child_repeats.GetCurrentLoc();
	if (child_column_reader) {
		child_column_reader->SetParent(*this);
	}
}

ColumnReader &ListColumnReader::GetChildReader() {
	return *child_column_reader;
}

void ListColumnReader::ApplyPendingSkips(data_ptr_t define_out, data_ptr_t repeat_out) {
	if (pending_skips == 0) {
		return;
	}
	idx_t num_values = pending_skips;
	pending_skips = 0;

	idx_t result_offset = 0;
	bool finished = false;
	while (!finished) {
		const bool from_overflow = overflow_child_count > 0;
		const idx_t count = from_overflow
		                        ? overflow_child_count
		                        : child_column_reader->PeekRepeatLevels(child_repeats_ptr, STANDARD_VECTOR_SIZE);
		if (count == 0) {
			break;
		}
		idx_t child_idx;
		for (child_idx = 0; child_idx < count; child_idx++) {
			if (child_repeats_ptr[child_idx] == MaxRepeat()) {
				if (result_offset == 0) {
					throw DataCorruptionException(
					    "Corrupt Parquet file: a value in list column \"%s\" repeats a list before any list started",
					    Schema().name);
				}
				continue;
			}
			if (result_offset >= num_values) {
				finished = true;
				break;
			}
			result_offset++;
		}
		if (child_idx == 0) {
			D_ASSERT(finished);
			break;
		}
		if (from_overflow) {
			ConsumeOverflow(child_idx);
		} else {
			child_column_reader->Skip(child_idx);
		}
	}
}

} // namespace duckdb
