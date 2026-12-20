#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/function/table/native_scan_job.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/dependency_list.hpp"
#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/sorting/sort.hpp"
#include "duckdb/common/storage_compatibility.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/execution/adaptive_filter.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/iterator.hpp"
#include "duckdb/execution/index/index_scan.hpp"
#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/function/function_set.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/scan_read_ahead.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_index.hpp"
#include "duckdb/storage/table_io_manager.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "duckdb/main/profiler/profiling_node.hpp"

namespace duckdb {

//! A pre-claimed scan assignment whose I/O is scheduled on the async pool ahead of decoding
struct TableScanJobState {
	//! Rows of the assignment, counted as scanned by the progress once a thread decodes the job
	idx_t rows = 0;
	//! The scan state the job's I/O and decoding operate on
	unique_ptr<TableScanState> scan_state;
};
using TableScanJob = ScanReadAheadJobWrapper<TableScanJobState>;

//! Tracks how many rows of a scan assignment have been consumed, for reporting progress
struct ScanAssignmentProgress {
	//! Rows of the current assignment
	idx_t assignment_rows = 0;
	//! Rows of the current assignment that were counted as scanned
	idx_t reported_rows = 0;

	void Start(idx_t rows) {
		assignment_rows = rows;
		reported_rows = 0;
	}
	//! Returns the rows consumed since the last update
	idx_t Update(const TableScanState &scan_state) {
		idx_t remaining = 0;
		if (scan_state.table_state.GetRowGroup()) {
			remaining = scan_state.table_state.RemainingAssignmentRows();
		} else if (scan_state.local_state.GetRowGroup()) {
			remaining = scan_state.local_state.RemainingAssignmentRows();
		}
		auto consumed = assignment_rows - MinValue<idx_t>(remaining, assignment_rows);
		return Report(consumed);
	}
	//! Returns the rows of the assignment that were not yet counted
	idx_t Finish() {
		return Report(assignment_rows);
	}

private:
	idx_t Report(idx_t consumed) {
		if (consumed <= reported_rows) {
			return 0;
		}
		auto delta = consumed - reported_rows;
		reported_rows = consumed;
		return delta;
	}
};

enum class TableScanScheduling { UNINITIALIZED, DIRECT, ORDERED, AFFINITY };

struct TableScanLocalState : public LocalTableFunctionState {
	explicit TableScanLocalState(idx_t progress_index_p) : progress_index(progress_index_p) {
	}
	//! The current position in the scan.
	TableScanState scan_state;
	//! Reusable decode scratch when the caller projects away filter columns.
	unique_ptr<ProjectedScanColumns> projection;
	//! The read-ahead job currently being decoded
	unique_ptr<TableScanJob> job;
	//! Rows scanned by finished read-ahead jobs, folded in when their scan state is recycled
	idx_t job_rows_scanned = 0;
	//! Consumed rows of the assignment (or read-ahead job) currently being scanned
	ScanAssignmentProgress assignment_progress;

	idx_t row_groups_scanned = 0;
	//! Producer scratch, separate from the assignment currently being decoded.
	unique_ptr<TableScanState> prepare_state;
	vector<unique_ptr<NativeScanJob>> reusable_jobs;

	//! Slot in the global scan state's progress counters
	const idx_t progress_index;
};

struct IndexScanLocalState : public LocalTableFunctionState {
	explicit IndexScanLocalState(ClientContext &context) : fetch_state(context) {
	}

	//! The batch index, which determines the offset in the row ID vector.
	idx_t batch_index = 0;
	//! The DataChunk containing all read columns.
	//! This includes filter columns, which are immediately removed.
	DataChunk all_columns;
	//! The row fetch state.
	ColumnFetchState fetch_state;
	//! The current position in the local storage scan.
	TableScanState scan_state;
	bool in_charge_of_final_stretch {false};
	idx_t rows_scanned = 0;
};

class TableScanGlobalState : public GlobalTableFunctionState {
public:
	TableScanGlobalState(ClientContext &context, const FunctionData *bind_data_p) {
		D_ASSERT(bind_data_p);
		auto &bind_data = bind_data_p->Cast<TableScanBindData>();
		auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
		auto &storage = duck_table.GetStorage();
		max_threads = storage.MaxThreads(context);
		total_row_groups_to_scan = storage.GetRowGroupCountWithLocalStorage(context);
	}

	//! The maximum number of threads for this table scan.
	idx_t max_threads;
	//! The total number of row groups available to this table scan.
	idx_t total_row_groups_to_scan;
	//! The projected columns of this table scan.
	vector<idx_t> projection_ids;
	//! The types of all scanned columns.
	vector<LogicalType> scanned_types;

public:
	virtual unique_ptr<LocalTableFunctionState> InitLocalState(ExecutionContext &context,
	                                                           TableFunctionInitInput &input) = 0;
	virtual void TableScanFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) = 0;
	virtual double TableScanProgress(ClientContext &context, const FunctionData *bind_data_p) const = 0;
	virtual OperatorPartitionData TableScanGetPartitionData(ClientContext &context,
	                                                        TableFunctionGetPartitionInput &input) = 0;
	virtual idx_t TableScanRowsScanned(LocalTableFunctionState &state) = 0;
	virtual idx_t TableScanRowGroupsScanned(LocalTableFunctionState &state) = 0;

	idx_t MaxThreads() const override {
		return max_threads;
	}
	bool CanRemoveFilterColumns() const {
		return !projection_ids.empty();
	}
};

class DuckIndexScanState : public TableScanGlobalState {
public:
	DuckIndexScanState(ClientContext &context, const FunctionData *bind_data_p, unsafe_vector<row_t> &&row_ids_p)
	    : TableScanGlobalState(context, bind_data_p), next_batch_index(0), row_ids(std::move(row_ids_p)),
	      finished_first_phase(row_ids.empty()), started_last_phase(false), has_local_storage(false) {
		// Tasks claim STANDARD_VECTOR_SIZE row IDs at a time, and one more task can scan the transaction-local rows.
		auto &duck_table = bind_data_p->Cast<TableScanBindData>().table.Cast<DuckTableEntry>();
		auto local_table = LocalStorage::Get(context, duck_table.catalog).GetStorage(duck_table.GetStorage());
		has_local_storage = local_table && local_table->GetCollection().GetTotalRows() > 0;
		started_last_phase = !has_local_storage;
		idx_t useful_threads = (row_ids.size() + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
		if (has_local_storage) {
			useful_threads++;
		}
		max_threads = MinValue<idx_t>(max_threads, MaxValue<idx_t>(useful_threads, 1));
	}

	//! The batch index of the next Sink.
	//! Also determines the offset of the next chunk. I.e., offset = next_batch_index * STANDARD_VECTOR_SIZE.
	atomic<idx_t> next_batch_index;
	//! Finalized before construction and only read by Fetch tasks.
	unsafe_vector<row_t> row_ids;
	//! One prepared filter bundle shared by fetched-row and transaction-local readers.
	TableScanInput scan_input;
	//! True, if no more row IDs must be scanned.
	bool finished_first_phase;
	bool started_last_phase;
	bool has_local_storage;
	//! Synchronize changes to the global index scan state.
	mutex index_scan_lock;
	//! Keep index rowids and row-group trees paired while rowid-shifting index vacuum can run.
	StorageLockKey vacuum_lock;

public:
	unique_ptr<LocalTableFunctionState> InitLocalState(ExecutionContext &context,
	                                                   TableFunctionInitInput &input) override {
		auto l_state = make_uniq<IndexScanLocalState>(context.client);
		if (row_ids.empty() && !has_local_storage) {
			return std::move(l_state);
		}
		if (input.CanRemoveFilterColumns()) {
			const idx_t capacity =
			    has_local_storage ? STANDARD_VECTOR_SIZE : MinValue<idx_t>(STANDARD_VECTOR_SIZE, row_ids.size());
			l_state->all_columns.Initialize(context.client, scanned_types, capacity);
		}
		l_state->scan_state.Initialize(scan_input, context.client);

		if (has_local_storage) {
			l_state->scan_state.options.force_fetch_row = Settings::Get<DebugForceFetchRowSetting>(context.client);
			auto &bind_data = input.bind_data->Cast<TableScanBindData>();
			auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
			auto &storage = duck_table.GetStorage();
			auto &local_storage = LocalStorage::Get(context.client, duck_table.catalog);
			local_storage.InitializeScan(context.client, storage, l_state->scan_state.local_state, input.filters);
		}
		return std::move(l_state);
	}

	//! The index scan can return a superset of the matching rows, so apply all table filters to the fetched rows.
	static void FilterFetchedRows(ScanFilterInfo &filter_info, DataChunk &chunk) {
		if (chunk.size() == 0) {
			return;
		}
		const auto count = chunk.size();
		SelectionVector sel;
		idx_t approved_tuple_count = count;
		auto adaptive_filter = filter_info.GetAdaptiveFilter();
		if (adaptive_filter) {
			auto &filter_list = filter_info.GetFilterList();
			const auto &permutation = adaptive_filter->GetPermutation();
			for (idx_t i = 0; i < filter_list.size(); i++) {
				auto &filter = filter_list[permutation[i]];
				ColumnSegment::FilterSelection(sel, chunk.data[filter.scan_column_index], *filter.filter_state, count,
				                               approved_tuple_count);
				if (approved_tuple_count == 0) {
					break;
				}
			}
		}
		if (approved_tuple_count > 0 && filter_info.HasMultiColumnRowFilters()) {
			approved_tuple_count = filter_info.SelectRows(chunk, sel, approved_tuple_count);
		}
		if (approved_tuple_count == 0) {
			chunk.Reset();
		} else if (approved_tuple_count != count) {
			chunk.Slice(sel, approved_tuple_count);
		}
	}

	void TableScanFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) override {
		auto &bind_data = data_p.bind_data->Cast<TableScanBindData>();
		auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
		auto &tx = DuckTransaction::Get(context, duck_table.catalog);
		auto &storage = duck_table.GetStorage();
		auto &l_state = data_p.local_state->Cast<IndexScanLocalState>();
		const auto &column_ids = scan_input.GetColumnIds();

		enum class ExecutionPhase { NONE = 0, STORAGE = 1, LOCAL_STORAGE = 2 };

		// We might need to loop back, so while (true)
		while (true) {
			idx_t scan_count = 0;
			idx_t offset = 0;

			// Phase selection
			auto phase_to_be_performed = ExecutionPhase::NONE;
			{
				// Synchronize changes to the shared global state.
				lock_guard<mutex> l(index_scan_lock);
				if (!finished_first_phase) {
					l_state.batch_index = next_batch_index;
					next_batch_index++;

					offset = l_state.batch_index * STANDARD_VECTOR_SIZE;
					auto remaining = row_ids.size() - offset;
					scan_count = remaining <= STANDARD_VECTOR_SIZE ? remaining : STANDARD_VECTOR_SIZE;
					finished_first_phase = remaining <= STANDARD_VECTOR_SIZE ? true : false;
					phase_to_be_performed = ExecutionPhase::STORAGE;
				} else if (!started_last_phase) {
					// First thread to get last phase, great, set l_state's in_charge_of_final_stretch, so same thread
					// will be on again
					started_last_phase = true;
					l_state.in_charge_of_final_stretch = true;
					// The local rows form their own batch after all row ID batches.
					l_state.batch_index = next_batch_index;
					phase_to_be_performed = ExecutionPhase::LOCAL_STORAGE;
				} else if (l_state.in_charge_of_final_stretch) {
					phase_to_be_performed = ExecutionPhase::LOCAL_STORAGE;
				}
			}

			switch (phase_to_be_performed) {
			case ExecutionPhase::NONE: {
				// No work to be picked up
				return;
			}
			case ExecutionPhase::STORAGE: {
				// Scan (in parallel) storage
				auto row_id_data = reinterpret_cast<data_ptr_t>(row_ids.data() + offset);
				Vector local_vector(LogicalType::ROW_TYPE, row_id_data, scan_count);

				if (CanRemoveFilterColumns()) {
					l_state.all_columns.Reset();
					storage.Fetch(tx, l_state.all_columns, column_ids, local_vector, scan_count, l_state.fetch_state);
					FilterFetchedRows(l_state.scan_state.GetFilterInfo(), l_state.all_columns);
					output.ReferenceColumns(l_state.all_columns, projection_ids);
				} else {
					storage.Fetch(tx, output, column_ids, local_vector, scan_count, l_state.fetch_state);
					FilterFetchedRows(l_state.scan_state.GetFilterInfo(), output);
				}

				l_state.rows_scanned += scan_count;

				if (output.size() == 0) {
					if (data_p.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR) {
						// We can avoid looping, and just return as appropriate
						data_p.async_result = AsyncResultType::HAVE_MORE_OUTPUT;
						return;
					}

					// output is empty, loop back, since there might be results to be picked up from LOCAL_STORAGE phase
					output.Reset();
					continue;
				}
				return;
			}
			case ExecutionPhase::LOCAL_STORAGE: {
				// Scan (sequentially, always same logical thread) local_storage
				auto &local_storage = LocalStorage::Get(tx);
				{
					if (CanRemoveFilterColumns()) {
						l_state.all_columns.Reset();
						local_storage.Scan(l_state.scan_state.local_state, column_ids, l_state.all_columns);
						output.ReferenceColumns(l_state.all_columns, projection_ids);
					} else {
						local_storage.Scan(l_state.scan_state.local_state, column_ids, output);
					}
					l_state.rows_scanned += output.size();
				}
				return;
			}
			}
		}
	}

	double TableScanProgress(ClientContext &context, const FunctionData *bind_data_p) const override {
		if (row_ids.empty()) {
			return 100;
		}
		auto scanned_rows = next_batch_index * STANDARD_VECTOR_SIZE;
		auto percentage = 100 * (static_cast<double>(scanned_rows) / static_cast<double>(row_ids.size()));
		return percentage > 100 ? 100 : percentage;
	}

	OperatorPartitionData TableScanGetPartitionData(ClientContext &context,
	                                                TableFunctionGetPartitionInput &input) override {
		auto &l_state = input.local_state->Cast<IndexScanLocalState>();
		return OperatorPartitionData(l_state.batch_index);
	}

	idx_t TableScanRowsScanned(LocalTableFunctionState &state) override {
		auto &l_state = state.Cast<IndexScanLocalState>();
		return l_state.rows_scanned;
	}

	idx_t TableScanRowGroupsScanned(LocalTableFunctionState &) override {
		return 0;
	}
};

class DuckTableScanState : public TableScanGlobalState {
public:
	DuckTableScanState(ClientContext &context, const FunctionData *bind_data_p)
	    : TableScanGlobalState(context, bind_data_p), bind_data(bind_data_p->Cast<TableScanBindData>()),
	      duck_table(bind_data.table.Cast<DuckTableEntry>()), tx(DuckTransaction::Get(context, duck_table.catalog)),
	      storage(duck_table.GetStorage()), total_rows(storage.GetTotalRows()),
	      progress(MaxValue<idx_t>(1, context.db->NumberOfThreads())) {
		// Persisted row groups can be smaller than the configured target size.
		max_threads = MaxValue(max_threads, total_row_groups_to_scan);
		for (auto &counter : progress) {
			counter.store(0, std::memory_order_relaxed);
		}
		// add the entry first: commits up to its commit are scanned, later ones reach its deltas,
		// and the scan range fixed after this covers every row of those commits
		if (bind_data.index_template) {
			index_build = storage.AddBuildingIndex(context, tx, *bind_data.index_template);
		} else if (bind_data.index_build_info) {
			index_build = storage.AddBuildingIndex(context, tx, *bind_data.index_build_info);
		}
	}

	~DuckTableScanState() override {
		if (index_build) {
			storage.GetDataTableInfo()->GetIndexes().RemoveBuildingIndex(*index_build);
		}
	}

public:
	ParallelTableScanState state;
	unique_ptr<ScanReadAhead> read_ahead;

private:
	const TableScanBindData &bind_data;
	DuckTableEntry &duck_table;
	DuckTransaction &tx;
	DataTable &storage;
	const idx_t total_rows;
	//! Prepared after dynamic-filter merging and shared with worker and read-ahead scan states
	TableScanInput scan_input;
	optional_ptr<SampleOptions> sample_options;
	//! Guards scheduling setup and ordered batch index assignment
	mutex read_ahead_lock;
	//! Batch index assigned to the next produced job
	idx_t next_job_index = 0;
	ScanStatePool<TableScanState> state_pool;
	//! Preallocated counters spread progress updates without registering local states
	vector<PaddedAtomic<idx_t>> progress;
	TableScanScheduling scheduling = TableScanScheduling::UNINITIALIZED;
	//! The entry of the index that this CREATE INDEX scan builds in place
	shared_ptr<IndexEntry> index_build;

private:
	void InitializeScheduling(ExecutionContext &context, TableFunctionInitInput &input) {
		lock_guard<mutex> guard(read_ahead_lock);
		if (scheduling != TableScanScheduling::UNINITIALIZED) {
			return;
		}
		auto &blocks = storage.GetTableIOManager().GetBlockManagerForRowData();
		idx_t affinity_shards = 0;
		if (input.execution_order == PipelineExecutionOrder::UNORDERED) {
			const bool supported_scan = input.max_threads > 1 && !blocks.InMemory() && !bind_data.is_create_index &&
			                            !bind_data.order_options && !sample_options;
			if (supported_scan &&
			    CollectionScanState::SupportsAssignmentBlockDiscovery(scan_input.GetColumnIds(), storage.GetTypes())) {
				const auto shard_count = BlockAllocator::Get(storage.GetAttached()).GetPoolShardCount();
				if (shard_count > 1 || ClientConfig::GetConfig(context.client).verify_parallelism) {
					affinity_shards = shard_count;
				}
			}
		}
		const bool repeatable_percentage_sample =
		    sample_options && sample_options->repeatable && sample_options->is_percentage;
		const bool prefetch = !bind_data.is_create_index && !repeatable_percentage_sample && blocks.Prefetch();
		const auto policy = affinity_shards ? ScanReadAheadPolicy::AFFINITY : ScanReadAheadPolicy::ORDERED;
		read_ahead = ScanReadAhead::Create(context.client, policy, prefetch, MaxValue<idx_t>(affinity_shards, 1),
		                                   input.max_threads);
		scheduling = affinity_shards ? TableScanScheduling::AFFINITY
		             : read_ahead    ? TableScanScheduling::ORDERED
		                             : TableScanScheduling::DIRECT;
	}

public:
	//! Retains the scan initialization info shared by all scan states of this scan
	void InitializeScanInfo(TableFunctionInitInput &input) {
		vector<StorageIndex> storage_ids;
		storage_ids.reserve(input.column_indexes.size());
		for (auto &col : input.column_indexes) {
			storage_ids.push_back(bind_data.table.GetStorageIndex(col));
		}
		scan_input = TableScanInput(std::move(storage_ids), input.filters);
		sample_options = input.sample_options;
	}

	//! Shared scan-state setup for this table scan
	void InitializeScanState(ClientContext &context, TableScanState &scan_state) const {
		if (bind_data.order_options) {
			scan_state.table_state.reorderer =
			    make_uniq<RowGroupReorderer>(*bind_data.order_options, TransactionData(tx));
			scan_state.local_state.reorderer =
			    make_uniq<RowGroupReorderer>(*bind_data.order_options, TransactionData(tx));
		}
		scan_state.Initialize(scan_input, context, sample_options, total_rows);
		scan_state.options.force_fetch_row = Settings::Get<DebugForceFetchRowSetting>(context);
	}

	unique_ptr<LocalTableFunctionState> InitLocalState(ExecutionContext &context,
	                                                   TableFunctionInitInput &input) override {
		const auto counter_index = TaskScheduler::GetEstimatedCPUId() % progress.size();
		auto l_state = make_uniq<TableScanLocalState>(counter_index);
		InitializeScanState(context.client, l_state->scan_state);

		InitializeScheduling(context, input);
		if (scheduling == TableScanScheduling::DIRECT) {
			ClaimAssignment(context.client, *l_state);
		}
		if (input.CanRemoveFilterColumns()) {
			l_state->projection = make_uniq<ProjectedScanColumns>(context.client, scanned_types, projection_ids);
		}
		return std::move(l_state);
	}

	unique_ptr<ScanReadAheadJob> ProduceAffinityJob(ClientContext &context, TableScanLocalState &l_state,
	                                                AsyncResult &io) {
		context.InterruptCheck();
		if (!l_state.prepare_state) {
			l_state.prepare_state = make_uniq<TableScanState>();
			InitializeScanState(context, *l_state.prepare_state);
		}
		unique_ptr<NativeScanJob> job;
		if (!l_state.reusable_jobs.empty()) {
			job = std::move(l_state.reusable_jobs.back());
			l_state.reusable_jobs.pop_back();
		} else {
			job = make_uniq<NativeScanJob>(BlockAllocator::Get(storage.GetAttached()));
		}
		auto &prepare = *l_state.prepare_state;
		if (!storage.NextParallelScanAssignment(context, state, prepare, job->assignment)) {
			return nullptr;
		}
		vector<unique_ptr<AsyncTask>> io_tasks;
		if (job->assignment.source == TableScanSource::PERSISTENT) {
			prepare.table_state.PrepareAssignmentBlocks(job->blocks, io_tasks, read_ahead->PrefetchEnabled());
		}
		io = AsyncResult::FromTasks(std::move(io_tasks), TaskSchedulerType::ASYNC);
		prepare.ReleasePins();
		return std::move(job);
	}

	ScanReadAheadAcquire ClaimAffinityAssignment(ClientContext &context, TableFunctionInput &input,
	                                             TableScanLocalState &l_state) {
		AddProgress(l_state, l_state.assignment_progress.Finish());
		unique_ptr<ScanReadAheadJob> claimed;
		const auto shard = BlockAllocator::Get(storage.GetAttached()).GetLocalPoolShard();
		auto produce = [&](AsyncResult &io) {
			return ProduceAffinityJob(context, l_state, io);
		};
		const auto result = read_ahead->AcquireReadyJob(context, input, std::ref(produce), claimed, shard);
		if (result != ScanReadAheadAcquire::ACQUIRED) {
			D_ASSERT(!claimed);
			return result;
		}
		auto job = unique_ptr_cast<ScanReadAheadJob, NativeScanJob>(std::move(claimed));
		l_state.assignment_progress.Start(job->assignment.row_group.RowCount());
		if (l_state.scan_state.StartAssignment(job->assignment, read_ahead->PrefetchEnabled())) {
			l_state.row_groups_scanned++;
		}
		job->assignment = TableScanAssignment();
		static constexpr idx_t MAX_REUSABLE_JOBS = 8;
		if (l_state.reusable_jobs.size() < MAX_REUSABLE_JOBS) {
			l_state.reusable_jobs.push_back(std::move(job));
		}
		return ScanReadAheadAcquire::ACQUIRED;
	}

	//! Claims the next assignment into the thread's own scan state, returns false when none are left
	bool ClaimAssignment(ClientContext &context, TableScanLocalState &l_state) {
		AddProgress(l_state, l_state.assignment_progress.Finish());
		auto rows = storage.NextParallelScan(context, state, l_state.scan_state);
		if (!rows.IsValid()) {
			return false;
		}
		l_state.assignment_progress.Start(rows.GetIndex());
		l_state.row_groups_scanned++;
		return true;
	}

	void AddProgress(const TableScanLocalState &l_state, idx_t rows) {
		if (rows) {
			progress[l_state.progress_index].fetch_add(rows, std::memory_order_relaxed);
		}
	}

	//! Counts the rows of the current assignment that were consumed by the scan
	void UpdateScanProgress(TableScanLocalState &l_state, const TableScanState &scan_state) {
		AddProgress(l_state, l_state.assignment_progress.Update(scan_state));
	}

	//! How TableScanFunc's loop proceeds after a persistent scan iteration
	enum class PersistentScanResult { YIELD, NEXT_VECTOR, EXHAUSTED };

	void ScanLocalStorage(TableScanLocalState &l_state, TableScanState &scan_state, DataChunk &output) {
		if (!l_state.projection) {
			storage.Scan(tx, output, scan_state);
			return;
		}
		auto &scratch = l_state.projection->scratch;
		scratch.Reset();
		storage.Scan(tx, scratch, scan_state);
		output.ReferenceColumns(scratch, projection_ids);
	}

	//! Prepares the next vector, schedules its I/O and decodes it, draining local storage when exhausted
	PersistentScanResult ScanPersistentStorage(ClientContext &context, TableFunctionInput &data_p,
	                                           TableScanLocalState &l_state, TableScanState &scan_state,
	                                           DataChunk &output) {
		// persistent storage phase, prepare the next vector and schedule its I/O before decoding
		auto &table_state = scan_state.table_state;
		vector<unique_ptr<AsyncTask>> io_tasks;
		if (!table_state.PrepareScanIO(tx, io_tasks)) {
			// we are done, scan drains any claimed local storage rows
			ScanLocalStorage(l_state, scan_state, output);
			return PersistentScanResult::EXHAUSTED;
		}
		auto io_result = AsyncResult::FromTasks(std::move(io_tasks), TaskSchedulerType::ASYNC);
		// on resume the prepared vector is decoded without registering I/O again
		if (io_result.GetResultType() == AsyncResultType::BLOCKED && data_p.HandleBlocked(context, io_result)) {
			return PersistentScanResult::YIELD;
		}
		table_state.ProcessPreparedScan(tx, output, l_state.projection.get());
		if (output.size() > 0) {
			return PersistentScanResult::YIELD;
		}
		// the prepared vector was filtered out entirely, go the next vector
		context.FastInterruptCheck();
		return PersistentScanResult::NEXT_VECTOR;
	}

	//! Claims the next assignment as a job and registers its I/O, returns null when there are no more assignments
	unique_ptr<TableScanJob> ProduceJob(ClientContext &context, AsyncResult &io) {
		auto job = make_uniq<TableScanJob>();
		// jobs recycle finished scan states, create a fresh one when none was available
		job->scan_state = state_pool.TryPop();
		if (!job->scan_state) {
			job->scan_state = make_uniq<TableScanState>();
			InitializeScanState(context, *job->scan_state);
		}
		{
			// only the claim and its index need the lock, the per-column setup runs outside it
			lock_guard<mutex> guard(read_ahead_lock);
			const auto rows = storage.NextParallelScan(context, state, *job->scan_state, false);
			if (!rows.IsValid()) {
				return nullptr;
			}
			job->rows = rows.GetIndex();
			job->batch_index = next_job_index++;
		}
		job->scan_state->InitializeColumnScans();
		// preparing the first vector skips the leading vectors the zonemaps or sampling reject before registering I/O
		vector<unique_ptr<AsyncTask>> io_tasks;
		job->scan_state->table_state.PrepareScanIO(tx, io_tasks, true);
		io = AsyncResult::FromTasks(std::move(io_tasks), TaskSchedulerType::ASYNC);
		return job;
	}

	//! Drops a settled job's row group when a filter set since it was produced prunes it
	static void RecheckJob(TableScanLocalState &l_state) {
		if (!l_state.job->scan_state->table_state.RecheckPreparedRowGroup()) {
			// the row group is dropped without being scanned
			l_state.row_groups_scanned--;
		}
	}

	// Try to return control to the executor instead of looping back within the scan.
	static bool TryYieldControl(TableFunctionInput &data_p) {
		if (data_p.results_execution_mode != AsyncResultsExecutionMode::TASK_EXECUTOR) {
			return false;
		}
		data_p.async_result = AsyncResultType::HAVE_MORE_OUTPUT;
		return true;
	}

	//! Decodes read-ahead jobs, returns true when the caller must yield, false once every assignment is consumed
	bool ScanWithReadAhead(ClientContext &context, TableFunctionInput &data_p, TableScanLocalState &l_state,
	                       DataChunk &output) {
		while (true) {
			if (l_state.job && l_state.job->io_completion) {
				// resuming after parking, the job's I/O has completed
				read_ahead->WaitForJob(*l_state.job);
				RecheckJob(l_state);
			}
			if (!l_state.job) {
				unique_ptr<ScanReadAheadJob> claimed;
				auto acquired = read_ahead->AcquireJob(
				    context, data_p, [&](AsyncResult &io) { return ProduceJob(context, io); }, claimed);
				if (acquired == ScanReadAheadAcquire::EXHAUSTED) {
					return false;
				}
				l_state.job = unique_ptr_cast<ScanReadAheadJob, TableScanJob>(std::move(claimed));
				l_state.row_groups_scanned++;
				l_state.assignment_progress.Start(l_state.job->rows);
				if (acquired == ScanReadAheadAcquire::PARKED) {
					return true;
				}
				RecheckJob(l_state);
			}
			auto &job_scan = *l_state.job->scan_state;
			// the job's I/O was registered when it was produced, so no I/O is scheduled here
			auto scan_result = ScanPersistentStorage(context, data_p, l_state, job_scan, output);
			UpdateScanProgress(l_state, job_scan);
			switch (scan_result) {
			case PersistentScanResult::YIELD:
				return true;
			case PersistentScanResult::NEXT_VECTOR:
				// the prepared vector was filtered out, we got to return control before scanning the next one
				if (TryYieldControl(data_p)) {
					return true;
				}
				continue;
			case PersistentScanResult::EXHAUSTED:
				break;
			}
			if (output.size() > 0) {
				return true;
			}
			// the job is exhausted, fold its scan counters into this thread and recycle its state
			AddProgress(l_state, l_state.assignment_progress.Finish());
			l_state.job_rows_scanned += job_scan.RowsScanned();
			job_scan.table_state.rows_scanned = 0;
			job_scan.local_state.rows_scanned = 0;
			// a pooled state outlives the pipeline, it must not keep blocks pinned that a sink may still convert
			job_scan.ReleasePins();
			state_pool.Push(std::move(l_state.job->scan_state));
			l_state.job.reset();
			if (TryYieldControl(data_p)) {
				return true;
			}
		}
	}

	void TableScanFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) override {
		auto &l_state = data_p.local_state->Cast<TableScanLocalState>();

#ifdef DUCKDB_DEBUG_ASYNC_SINK_SOURCE
		{
			AsyncResult test_result;
			if (AsyncResult::TryGenerateTestResult(test_result) && data_p.HandleBlocked(context, test_result)) {
				return;
			}
		}
#endif

		do {
			if (bind_data.is_create_index) {
				storage.CreateIndexScan(l_state.scan_state, output, index_build.get());
				UpdateScanProgress(l_state, l_state.scan_state);
			} else if (scheduling == TableScanScheduling::ORDERED) {
				if (!ScanWithReadAhead(context, data_p, l_state, output) &&
				    data_p.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR) {
					// every assignment went to a read-ahead job, the thread's own scan state never claims one
					data_p.async_result = AsyncResultType::FINISHED;
				}
				return;
			} else {
				auto scan_result = ScanPersistentStorage(context, data_p, l_state, l_state.scan_state, output);
				UpdateScanProgress(l_state, l_state.scan_state);
				switch (scan_result) {
				case PersistentScanResult::YIELD:
					return;
				case PersistentScanResult::NEXT_VECTOR:
					continue;
				case PersistentScanResult::EXHAUSTED:
					break;
				}
			}
			if (output.size() > 0) {
				return;
			}

			bool claimed;
			if (scheduling == TableScanScheduling::AFFINITY) {
				const auto acquired = ClaimAffinityAssignment(context, data_p, l_state);
				if (acquired == ScanReadAheadAcquire::PARKED) {
					return;
				}
				claimed = acquired == ScanReadAheadAcquire::ACQUIRED;
			} else {
				claimed = ClaimAssignment(context, l_state);
			}
			if (data_p.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR) {
				// We can avoid looping, and just return as appropriate
				data_p.async_result = claimed ? AsyncResultType::HAVE_MORE_OUTPUT : AsyncResultType::FINISHED;
				return;
			}
			if (!claimed) {
				return;
			}

			// Before looping back, check if we are interrupted
			context.FastInterruptCheck();
		} while (true);
	}

	double TableScanProgress(ClientContext &context, const FunctionData *bind_data_p) const override {
		// The table is empty or smaller than the standard vector size.
		if (total_rows == 0) {
			return 100;
		}

		// rows count once they are consumed by a scan, or when their assignment is skipped entirely
		idx_t done_rows = 0;
		for (auto &counter : progress) {
			done_rows += counter.load(std::memory_order_relaxed);
		}
		done_rows += state.scan_state.skipped_rows.load();
		done_rows += state.local_state.skipped_rows.load();
		auto percentage = 100 * (static_cast<double>(done_rows) / static_cast<double>(total_rows));
		if (percentage > 100) {
			// If the last chunk has fewer elements than STANDARD_VECTOR_SIZE, and if our percentage is over 100,
			// then we finished this table.
			return 100;
		}
		return percentage;
	}

	OperatorPartitionData TableScanGetPartitionData(ClientContext &context,
	                                                TableFunctionGetPartitionInput &input) override {
		auto &l_state = input.local_state->Cast<TableScanLocalState>();
		D_ASSERT(scheduling != TableScanScheduling::AFFINITY);
		// with read-ahead the assignment being decoded lives in the claimed job's scan state
		auto &scan_state = l_state.job ? *l_state.job->scan_state : l_state.scan_state;
		if (scan_state.table_state.GetRowGroup()) {
			return OperatorPartitionData(scan_state.table_state.batch_index);
		}
		if (scan_state.local_state.GetRowGroup()) {
			return OperatorPartitionData(scan_state.table_state.batch_index + scan_state.local_state.batch_index);
		}
		return OperatorPartitionData(0);
	}

	idx_t TableScanRowsScanned(LocalTableFunctionState &state) override {
		const auto &l_state = state.Cast<TableScanLocalState>();
		auto result = l_state.scan_state.RowsScanned() + l_state.job_rows_scanned;
		if (l_state.job) {
			result += l_state.job->scan_state->RowsScanned();
		}
		return result;
	}

	idx_t TableScanRowGroupsScanned(LocalTableFunctionState &state) override {
		auto &l_state = state.Cast<TableScanLocalState>();
		return l_state.row_groups_scanned;
	}
};

static unique_ptr<LocalTableFunctionState> TableScanInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                              GlobalTableFunctionState *g_state) {
	auto &cast_g_state = g_state->Cast<TableScanGlobalState>();
	return cast_g_state.InitLocalState(context, input);
}

unique_ptr<GlobalTableFunctionState> DuckTableScanInitGlobal(ClientContext &context, TableFunctionInitInput &input,
                                                             DataTable &storage, const TableScanBindData &bind_data) {
	auto g_state = make_uniq<DuckTableScanState>(context, input.bind_data.get());
	if (bind_data.order_options) {
		auto transaction = TransactionData(DuckTransaction::Get(context, storage.GetAttached()));
		g_state->state.scan_state.reorderer = make_uniq<RowGroupReorderer>(*bind_data.order_options, transaction);
		g_state->state.local_state.reorderer = make_uniq<RowGroupReorderer>(*bind_data.order_options, transaction);
	}
	if (bind_data.partitions_to_scan) {
		g_state->state.scan_state.partitions_to_scan = bind_data.partitions_to_scan.get();
	}
	auto claim_mode = ParallelScanClaimMode::ATOMIC;
	if (bind_data.order_options || bind_data.partitions_to_scan ||
	    ClientConfig::GetConfig(context).verify_parallelism) {
		claim_mode = ParallelScanClaimMode::LOCKED;
	}

	// Check if row_number column is requested and initialize row_number_base
	for (idx_t i = 0; i < input.column_ids.size(); i++) {
		if (input.column_ids[i] == COLUMN_IDENTIFIER_ROW_NUMBER) {
			g_state->state.scan_state.row_number_base = 0;
			claim_mode = ParallelScanClaimMode::LOCKED;
			break;
		}
	}
	g_state->state.scan_state.claim_mode = claim_mode;
	g_state->state.local_state.claim_mode = claim_mode;
	storage.InitializeParallelScan(context, g_state->state, input.column_indexes);
	g_state->InitializeScanInfo(input);
	if (!input.CanRemoveFilterColumns()) {
		return std::move(g_state);
	}

	g_state->projection_ids = input.projection_ids;
	auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
	const auto &columns = duck_table.GetColumns();
	for (const auto &col_idx : input.column_indexes) {
		if (col_idx.IsRowIdColumn() || col_idx.IsRowNumberColumn()) {
			g_state->scanned_types.emplace_back(LogicalType::ROW_TYPE);
		} else if (col_idx.HasType()) {
			g_state->scanned_types.push_back(col_idx.GetScanType());
		} else {
			g_state->scanned_types.push_back(columns.GetColumn(col_idx.ToLogical()).Type());
		}
	}
	return std::move(g_state);
}

unique_ptr<GlobalTableFunctionState> DuckIndexScanInitGlobal(ClientContext &context, TableFunctionInitInput &input,
                                                             const TableScanBindData &bind_data,
                                                             unsafe_vector<row_t> &&row_ids,
                                                             StorageLockKey vacuum_lock) {
	auto g_state = make_uniq<DuckIndexScanState>(context, input.bind_data.get(), std::move(row_ids));
	g_state->vacuum_lock = std::move(vacuum_lock);

	auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
	if (input.CanRemoveFilterColumns()) {
		g_state->projection_ids = input.projection_ids;
	}

	vector<StorageIndex> storage_ids;
	const auto &columns = duck_table.GetColumns();
	for (const auto &col_idx : input.column_indexes) {
		storage_ids.push_back(bind_data.table.GetStorageIndex(col_idx));
		if (col_idx.IsRowIdColumn()) {
			g_state->scanned_types.emplace_back(LogicalType::ROW_TYPE);
		} else if (col_idx.HasType()) {
			g_state->scanned_types.emplace_back(col_idx.GetScanType());
		} else {
			g_state->scanned_types.push_back(columns.GetColumn(col_idx.ToLogical()).Type());
		}
	}

	// Const-cast to indicate an index scan.
	// We need this information in the bind data so that we can access it during ANALYZE.
	auto &no_const_bind_data = bind_data.CastNoConst<TableScanBindData>();
	no_const_bind_data.is_index_scan = true;

	g_state->scan_input = TableScanInput(std::move(storage_ids), input.filters);

	return std::move(g_state);
}

namespace {

LogicalType GetScanColumnType(const ColumnList &columns, const ColumnIndex &col_idx) {
	if (col_idx.IsRowIdColumn() || col_idx.IsRowNumberColumn()) {
		return LogicalType::ROW_TYPE;
	}
	if (col_idx.IsEmptyColumn()) {
		return LogicalType::BOOLEAN;
	}
	if (col_idx.HasType()) {
		return col_idx.GetScanType();
	}
	return columns.GetColumn(col_idx.ToLogical()).Type();
}

bool KeyInBounds(const ARTKey &key, const ARTOrderedScanBounds &bounds) {
	if (!bounds.lower_bound.Empty()) {
		const int cmp = ARTKey::ComparePrefix(key, bounds.lower_bound);
		if (bounds.lower_inclusive ? cmp < 0 : cmp <= 0) {
			return false;
		}
	}
	if (!bounds.upper_bound.Empty()) {
		const int cmp = ARTKey::ComparePrefix(key, bounds.upper_bound);
		if (bounds.upper_inclusive ? cmp > 0 : cmp >= 0) {
			return false;
		}
	}
	return true;
}

bool BuildOrderedScanBounds(const ART &art, const vector<OrderedKeyPredicate> &preds,
                            const OrderedIndexScanOptions &opts, ArenaAllocator &arena, ARTOrderedScanBounds &bounds,
                            bool &empty_result) {
	empty_result = false;
	if (opts.prefix_count >= preds.size()) {
		return false;
	}
	for (const auto &pred : preds) {
		if (pred.contradiction) {
			empty_result = true;
			return true;
		}
	}

	ARTKey prefix_key;
	for (idx_t i = 0; i < opts.prefix_count; i++) {
		Value eq_val;
		if (preds[i].has_equality && !preds[i].equality_is_param && !preds[i].equality_value.IsNull()) {
			eq_val = preds[i].equality_value;
		} else if (i < opts.prefix_constants.size() && !opts.prefix_constants[i].IsNull()) {
			// Restore constant prefix equality if StatisticsPropagator pruned it as always-true.
			eq_val = opts.prefix_constants[i];
		} else {
			return false;
		}
		if (eq_val.type() != art.logical_types[i]) {
			return false;
		}
		auto col_key = ARTKey::CreateARTKeyFromValue(arena, eq_val, art.storage_version);
		if (prefix_key.Empty()) {
			prefix_key = col_key;
		} else {
			prefix_key.Concat(arena, col_key);
		}
	}

	const auto &order_pred = preds[opts.prefix_count];
	ARTKey lower_key = prefix_key;
	bool lower_inc = true;
	ARTKey upper_key = prefix_key;
	bool upper_inc = true;

	auto concat_with_prefix = [&](const Value &val) -> ARTKey {
		auto col_key = ARTKey::CreateARTKeyFromValue(arena, val, art.storage_version);
		if (prefix_key.Empty()) {
			return col_key;
		}
		ARTKey combined = ARTKey::CreateARTKeyFromBytes(arena, prefix_key.data, prefix_key.len);
		combined.Concat(arena, col_key);
		return combined;
	};

	if (order_pred.has_equality && !order_pred.equality_is_param && !order_pred.equality_value.IsNull()) {
		auto eq_key = concat_with_prefix(order_pred.equality_value);
		lower_key = eq_key;
		lower_inc = true;
		upper_key = eq_key;
		upper_inc = true;
	} else {
		if (order_pred.has_lower && !order_pred.lower_is_param && !order_pred.lower_value.IsNull()) {
			lower_key = concat_with_prefix(order_pred.lower_value);
			lower_inc = order_pred.lower_inclusive;
		}
		if (order_pred.has_upper && !order_pred.upper_is_param && !order_pred.upper_value.IsNull()) {
			upper_key = concat_with_prefix(order_pred.upper_value);
			upper_inc = order_pred.upper_inclusive;
		}
	}

	if (!lower_key.Empty() && !upper_key.Empty()) {
		const int cmp = ARTKey::ComparePrefix(lower_key, upper_key);
		if (cmp > 0 || (lower_key.len == upper_key.len && cmp == 0 && (!lower_inc || !upper_inc))) {
			empty_result = true;
			return true;
		}
	}

	bounds.lower_bound = lower_key;
	bounds.lower_inclusive = lower_inc;
	bounds.upper_bound = upper_key;
	bounds.upper_inclusive = upper_inc;
	bounds.reverse = opts.direction == OrderType::DESCENDING;
	return true;
}

//! Streaming ordered row-ID producer over a main ART, optional delta ARTs, and optional LocalTableStorage.
class OrderedRowIdStream {
	static constexpr idx_t MERGE_REFILL_BATCH = 64;

	struct ARTMergeSource {
		ARTOrderedScanCursor cursor;
		ArenaAllocator arena;
		unsafe_vector<ARTKey> keys;
		unsafe_vector<row_t> row_ids;
		idx_t pos = 0;

		ARTMergeSource(Allocator &allocator, const ART &art, const ARTOrderedScanBounds &bounds)
		    : cursor(art, bounds), arena(allocator) {
		}

		bool EnsureAvailable() {
			if (pos < row_ids.size()) {
				return true;
			}
			if (cursor.Exhausted()) {
				return false;
			}
			keys.clear();
			row_ids.clear();
			pos = 0;
			arena.Reset();
			cursor.NextBatchWithKeys(arena, keys, row_ids, MERGE_REFILL_BATCH);
			return pos < row_ids.size();
		}
	};

public:
	OrderedRowIdStream(ClientContext &context, DuckTransaction &tx, DataTable &storage, const ART &main_art,
	                   optional_ptr<const ART> deleted_delta, optional_ptr<const ART> added_delta,
	                   const vector<PhysicalIndex> &key_physical_ids, shared_ptr<LocalTableStorage> local_table,
	                   const ARTOrderedScanBounds &bounds)
	    : local_arena(Allocator::Get(context)), reverse(bounds.reverse) {
		const bool has_local = local_table && local_table->GetCollection().GetTotalRows() > 0;
		if (!deleted_delta && !added_delta && !has_local) {
			fast_cursor = make_uniq<ARTOrderedScanCursor>(main_art, bounds);
			return;
		}

		auto &allocator = Allocator::Get(context);
		art_sources.push_back(make_uniq<ARTMergeSource>(allocator, main_art, bounds));
		if (deleted_delta) {
			art_sources.push_back(make_uniq<ARTMergeSource>(allocator, *deleted_delta, bounds));
		}
		if (added_delta) {
			art_sources.push_back(make_uniq<ARTMergeSource>(allocator, *added_delta, bounds));
		}
		if (has_local) {
			LoadLocalEntries(context, tx, storage, main_art, key_physical_ids, *local_table, bounds);
		}
	}

	bool Exhausted() {
		if (fast_cursor) {
			return fast_cursor->Exhausted();
		}
		if (local_pos < local_entries.size()) {
			return false;
		}
		for (auto &source : art_sources) {
			if (source->EnsureAvailable()) {
				return false;
			}
		}
		return true;
	}

	//! Appends up to max_count row IDs in key order, stopping before mixing committed and local row IDs
	//! so that DataTable::Fetch preserves exact input order even when some rows are invisible.
	void NextBatch(unsafe_vector<row_t> &out, idx_t max_count) {
		if (max_count == 0) {
			return;
		}
		if (fast_cursor) {
			fast_cursor->NextBatch(out, max_count);
			return;
		}

		const idx_t start_size = out.size();
		bool batch_is_local = false;
		while (out.size() - start_size < max_count) {
			// Pick the best source (smallest key for ASC, largest key for DESC).
			idx_t best_art = DConstants::INVALID_INDEX;
			bool best_is_local = false;
			ARTKey best_key;

			for (idx_t i = 0; i < art_sources.size(); i++) {
				auto &src = *art_sources[i];
				if (!src.EnsureAvailable()) {
					continue;
				}
				const auto &candidate = src.keys[src.pos];
				if (best_art == DConstants::INVALID_INDEX) {
					best_art = i;
					best_key = candidate;
				} else {
					const int cmp = ARTKey::Compare(candidate, best_key);
					if (reverse ? (cmp > 0) : (cmp < 0)) {
						best_art = i;
						best_key = candidate;
					}
				}
			}

			if (local_pos < local_entries.size()) {
				const auto &candidate = local_entries[local_pos].first;
				if (best_art == DConstants::INVALID_INDEX) {
					best_is_local = true;
				} else {
					const int cmp = ARTKey::Compare(candidate, best_key);
					if (reverse ? (cmp > 0) : (cmp < 0)) {
						best_is_local = true;
					}
				}
			}

			if (best_art == DConstants::INVALID_INDEX && !best_is_local) {
				break;
			}

			const row_t rid = best_is_local ? local_entries[local_pos].second : art_sources[best_art]->row_ids[art_sources[best_art]->pos];
			const bool rid_is_local = rid >= MAX_ROW_ID;
			if (out.size() > start_size && rid_is_local != batch_is_local) {
				break;
			}

			if (best_is_local) {
				local_pos++;
			} else {
				art_sources[best_art]->pos++;
			}

			if (seen_row_ids.insert(rid).second) {
				if (out.size() == start_size) {
					batch_is_local = rid_is_local;
				}
				out.push_back(rid);
			}
		}
	}

private:
	void LoadLocalEntries(ClientContext &context, DuckTransaction &tx, DataTable &storage, const ART &art,
	                      const vector<PhysicalIndex> &key_physical_ids, LocalTableStorage &local_table,
	                      const ARTOrderedScanBounds &bounds) {
		auto flush_key = local_table.LockShared();
		auto &collection = local_table.GetCollection();
		if (collection.GetTotalRows() == 0) {
			return;
		}
		vector<StorageIndex> scan_ids;
		vector<LogicalType> scan_types;
		scan_ids.reserve(key_physical_ids.size() + 1);
		scan_types.reserve(key_physical_ids.size() + 1);
		const auto &table_types = storage.GetTypes();
		for (const auto &phys : key_physical_ids) {
			scan_ids.emplace_back(phys.index);
			scan_types.push_back(table_types[phys.index]);
		}
		scan_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
		scan_types.push_back(LogicalType::ROW_TYPE);

		TableScanState scan_state;
		scan_state.Initialize(scan_ids);
		collection.InitializeScan(context.GetContext(), scan_state.table_state, scan_ids, nullptr);

		DataChunk scan_chunk;
		scan_chunk.Initialize(Allocator::Get(context), scan_types);
		vector<LogicalType> key_types(scan_types.begin(), scan_types.end() - 1);
		DataChunk key_chunk;
		key_chunk.InitializeEmpty(key_types);

		unsafe_vector<ARTKey> chunk_keys;
		while (scan_state.table_state.Scan(tx, scan_chunk)) {
			const auto count = scan_chunk.size();
			if (count == 0) {
				scan_chunk.Reset();
				continue;
			}
			for (idx_t c = 0; c < key_physical_ids.size(); c++) {
				key_chunk.data[c].Reference(scan_chunk.data[c]);
			}
			key_chunk.CheckCardinality(count);
			chunk_keys.resize(count);
			art.GenerateKeys<>(local_arena, key_chunk, chunk_keys);
			auto row_ids = scan_chunk.data.back().Values<row_t>();
			for (idx_t i = 0; i < count; i++) {
				if (chunk_keys[i].Empty() || !KeyInBounds(chunk_keys[i], bounds)) {
					continue;
				}
				local_entries.emplace_back(chunk_keys[i], row_ids[i].GetValueUnsafe());
			}
			scan_chunk.Reset();
		}

		std::sort(local_entries.begin(), local_entries.end(),
		          [rev = bounds.reverse](const pair<ARTKey, row_t> &a, const pair<ARTKey, row_t> &b) {
			          const int cmp = ARTKey::Compare(a.first, b.first);
			          return rev ? (cmp > 0) : (cmp < 0);
		          });
	}

private:
	unique_ptr<ARTOrderedScanCursor> fast_cursor;
	vector<unique_ptr<ARTMergeSource>> art_sources;
	ArenaAllocator local_arena;
	vector<pair<ARTKey, row_t>> local_entries;
	idx_t local_pos = 0;
	unordered_set<row_t> seen_row_ids;
	bool reverse = false;
};

struct OrderedIndexScanLocalState : public LocalTableFunctionState {
	explicit OrderedIndexScanLocalState(ClientContext &context) : fetch_state(context) {
	}

	ColumnFetchState fetch_state;
	TableScanState scan_state;
	DataChunk all_columns;
	ColumnDataScanState prefetched_scan_state;
	idx_t batch_index = 0;
	idx_t rows_scanned = 0;
};

//! Single-threaded table scan state that emits rows in strict ART key order, either from
//! pre-fetched LIMIT chunks or from an ordered vector of row IDs.
class DuckOrderedIndexScanState : public TableScanGlobalState {
public:
	DuckOrderedIndexScanState(ClientContext &context, const FunctionData *bind_data_p,
	                          unique_ptr<ColumnDataCollection> prefetched_p, idx_t scanned_candidates_p)
	    : TableScanGlobalState(context, bind_data_p), prefetched(std::move(prefetched_p)),
	      scanned_candidates(scanned_candidates_p) {
		max_threads = 1;
	}

	DuckOrderedIndexScanState(ClientContext &context, const FunctionData *bind_data_p, unsafe_vector<row_t> &&row_ids_p,
	                          StorageLockKey vacuum_lock_p)
	    : TableScanGlobalState(context, bind_data_p), row_ids(std::move(row_ids_p)),
	      vacuum_lock(std::move(vacuum_lock_p)) {
		max_threads = 1;
	}

	unique_ptr<ColumnDataCollection> prefetched;
	idx_t scanned_candidates = 0;
	unsafe_vector<row_t> row_ids;
	idx_t next_offset = 0;
	idx_t next_batch_index = 0;
	TableScanInput scan_input;
	StorageLockKey vacuum_lock;

public:
	unique_ptr<LocalTableFunctionState> InitLocalState(ExecutionContext &context,
	                                                   TableFunctionInitInput &input) override {
		auto l_state = make_uniq<OrderedIndexScanLocalState>(context.client);
		if (prefetched) {
			prefetched->InitializeScan(l_state->prefetched_scan_state);
			l_state->rows_scanned = scanned_candidates;
			return std::move(l_state);
		}
		if (!row_ids.empty()) {
			if (input.CanRemoveFilterColumns()) {
				const idx_t capacity = MinValue<idx_t>(STANDARD_VECTOR_SIZE, row_ids.size());
				l_state->all_columns.Initialize(context.client, scanned_types, capacity);
			}
			l_state->scan_state.Initialize(scan_input, context.client);
		}
		return std::move(l_state);
	}

	void TableScanFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) override {
		auto &l_state = data_p.local_state->Cast<OrderedIndexScanLocalState>();
		if (prefetched) {
			if (prefetched->Scan(l_state.prefetched_scan_state, output)) {
				l_state.batch_index = next_batch_index++;
			}
			return;
		}

		auto &bind_data = data_p.bind_data->Cast<TableScanBindData>();
		auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
		auto &tx = DuckTransaction::Get(context, duck_table.catalog);
		auto &storage = duck_table.GetStorage();
		const auto &column_ids = scan_input.GetColumnIds();

		while (next_offset < row_ids.size()) {
			// Keep committed and local row IDs in separate Fetch calls so DataTable::Fetch preserves key order.
			const bool is_local = row_ids[next_offset] >= MAX_ROW_ID;
			const idx_t max_end = MinValue<idx_t>(row_ids.size(), next_offset + STANDARD_VECTOR_SIZE);
			idx_t end = next_offset + 1;
			while (end < max_end && (row_ids[end] >= MAX_ROW_ID) == is_local) {
				end++;
			}
			const idx_t scan_count = end - next_offset;
			auto row_id_data = reinterpret_cast<data_ptr_t>(row_ids.data() + next_offset);
			Vector local_vector(LogicalType::ROW_TYPE, row_id_data, scan_count);
			next_offset = end;
			l_state.batch_index = next_batch_index++;

			if (CanRemoveFilterColumns()) {
				l_state.all_columns.Reset();
				storage.Fetch(tx, l_state.all_columns, column_ids, local_vector, scan_count, l_state.fetch_state);
				if (scan_input.GetTableFilters()) {
					DuckIndexScanState::FilterFetchedRows(l_state.scan_state.GetFilterInfo(), l_state.all_columns);
				}
				output.ReferenceColumns(l_state.all_columns, projection_ids);
			} else {
				storage.Fetch(tx, output, column_ids, local_vector, scan_count, l_state.fetch_state);
				if (scan_input.GetTableFilters()) {
					DuckIndexScanState::FilterFetchedRows(l_state.scan_state.GetFilterInfo(), output);
				}
			}

			l_state.rows_scanned += scan_count;
			if (output.size() > 0) {
				return;
			}
			if (data_p.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR) {
				data_p.async_result = AsyncResultType::HAVE_MORE_OUTPUT;
				return;
			}
			output.Reset();
		}
	}

	double TableScanProgress(ClientContext &, const FunctionData *) const override {
		if (prefetched || row_ids.empty()) {
			return 100;
		}
		return 100.0 * static_cast<double>(next_offset) / static_cast<double>(row_ids.size());
	}

	OperatorPartitionData TableScanGetPartitionData(ClientContext &, TableFunctionGetPartitionInput &input) override {
		auto &l_state = input.local_state->Cast<OrderedIndexScanLocalState>();
		return OperatorPartitionData(l_state.batch_index);
	}

	idx_t TableScanRowsScanned(LocalTableFunctionState &state) override {
		return state.Cast<OrderedIndexScanLocalState>().rows_scanned;
	}

	idx_t TableScanRowGroupsScanned(LocalTableFunctionState &) override {
		return 0;
	}
};

struct FallbackOrderedScanLocalState : public LocalTableFunctionState {
	unique_ptr<LocalSourceState> sort_local_state;
	idx_t batch_index = 0;
	idx_t rows_scanned = 0;
};

//! Fallback scan state used when an ordered index scan cannot execute at runtime (e.g. concurrent DROP INDEX
//! or row threshold exceeded). Scans the table sequentially and sorts using the saved ORDER BY columns so
//! the scan's FIXED_ORDER contract always holds.
class DuckFallbackOrderedScanState : public TableScanGlobalState {
public:
	DuckFallbackOrderedScanState(ClientContext &context, TableFunctionInitInput &input, DataTable &storage,
	                             const TableScanBindData &bind_data)
	    : TableScanGlobalState(context, input.bind_data.get()), row_limit(bind_data.ordered_index_scan->row_limit) {
		max_threads = 1;
		auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
		const auto &columns = duck_table.GetColumns();
		const auto &opts = *bind_data.ordered_index_scan;

		vector<StorageIndex> scan_storage_ids;
		vector<LogicalType> scan_types;
		vector<idx_t> empty_col_positions;
		bool has_row_number = false;
		scan_storage_ids.reserve(input.column_indexes.size() + opts.order_column_ids.size());
		scan_types.reserve(input.column_indexes.size() + opts.order_column_ids.size());

		for (idx_t i = 0; i < input.column_indexes.size(); i++) {
			const auto &col_idx = input.column_indexes[i];
			scan_storage_ids.push_back(bind_data.table.GetStorageIndex(col_idx));
			scan_types.push_back(GetScanColumnType(columns, col_idx));
			if (col_idx.IsEmptyColumn()) {
				empty_col_positions.push_back(i);
			}
			if (col_idx.IsRowNumberColumn()) {
				has_row_number = true;
			}
		}

		// Locate each ORDER BY column in scan_storage_ids, appending any that were pruned from output.
		vector<BoundOrderByNode> orders;
		orders.reserve(opts.order_column_ids.size());
		for (idx_t i = 0; i < opts.order_column_ids.size(); i++) {
			const auto order_logical = opts.order_column_ids[i];
			idx_t pos = DConstants::INVALID_INDEX;
			for (idx_t c = 0; c < input.column_indexes.size(); c++) {
				const auto &col_idx = input.column_indexes[c];
				if (!col_idx.IsVirtualColumn() && !col_idx.HasChildren() && col_idx.ToLogical() == order_logical) {
					pos = c;
					break;
				}
			}
			if (pos == DConstants::INVALID_INDEX) {
				pos = scan_storage_ids.size();
				ColumnIndex order_col_idx(order_logical.index);
				scan_storage_ids.push_back(bind_data.table.GetStorageIndex(order_col_idx));
				scan_types.push_back(columns.GetColumn(order_logical).Type());
			}
			const auto null_order = i < opts.null_orders.size() ? opts.null_orders[i] : OrderByNullType::NULLS_LAST;
			orders.emplace_back(opts.direction, null_order, make_uniq<BoundReferenceExpression>(scan_types[pos], pos));
		}

		vector<idx_t> sort_projection_map;
		if (input.CanRemoveFilterColumns()) {
			sort_projection_map = input.projection_ids;
		} else {
			sort_projection_map.reserve(input.column_indexes.size());
			for (idx_t i = 0; i < input.column_indexes.size(); i++) {
				sort_projection_map.push_back(i);
			}
		}

		sort = make_uniq<Sort>(context, orders, scan_types, std::move(sort_projection_map));
		sort_global_sink = sort->GetGlobalSinkState(context);

		ThreadContext thread_ctx(context);
		ExecutionContext exec_ctx(context, thread_ctx, nullptr);
		InterruptState interrupt_state;
		auto sort_local_sink = sort->GetLocalSinkState(exec_ctx);

		auto &tx = DuckTransaction::Get(context, duck_table.catalog);
		TableScanState scan_state;
		if (has_row_number) {
			scan_state.table_state.row_number_base = 0;
		}
		storage.InitializeScan(context, tx, scan_state, scan_storage_ids, input.filters);
		if (input.sample_options) {
			TableScanInput sampled_input(scan_storage_ids, input.filters);
			scan_state.Initialize(sampled_input, context, input.sample_options, storage.GetTotalRows());
		}

		DataChunk scan_chunk;
		scan_chunk.Initialize(Allocator::Get(context), scan_types);
		OperatorSinkInput sink_input {*sort_global_sink, *sort_local_sink, interrupt_state};
		while (true) {
			context.InterruptCheck();
			scan_chunk.Reset();
			storage.Scan(tx, scan_chunk, scan_state);
			if (scan_chunk.size() == 0) {
				break;
			}
			for (const auto empty_pos : empty_col_positions) {
				scan_chunk.data[empty_pos].Reference(Value::BOOLEAN(false), count_t(scan_chunk.size()));
			}
			total_rows_scanned += scan_chunk.size();
			sort->Sink(exec_ctx, scan_chunk, sink_input);
		}

		OperatorSinkCombineInput combine_input {*sort_global_sink, *sort_local_sink, interrupt_state};
		sort->Combine(exec_ctx, combine_input);
		OperatorSinkFinalizeInput finalize_input {*sort_global_sink, interrupt_state};
		sort->Finalize(context, finalize_input);
		sort_global_source = sort->GetGlobalSourceState(context, *sort_global_sink);
	}

	unique_ptr<Sort> sort;
	unique_ptr<GlobalSinkState> sort_global_sink;
	unique_ptr<GlobalSourceState> sort_global_source;
	optional_idx row_limit;
	idx_t emitted_rows = 0;
	idx_t next_batch_index = 0;
	idx_t total_rows_scanned = 0;
	bool finished = false;

public:
	unique_ptr<LocalTableFunctionState> InitLocalState(ExecutionContext &context, TableFunctionInitInput &) override {
		auto l_state = make_uniq<FallbackOrderedScanLocalState>();
		l_state->sort_local_state = sort->GetLocalSourceState(context, *sort_global_source);
		l_state->rows_scanned = total_rows_scanned;
		return std::move(l_state);
	}

	void TableScanFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) override {
		if (finished) {
			return;
		}
		auto &l_state = data_p.local_state->Cast<FallbackOrderedScanLocalState>();
		ThreadContext thread_ctx(context);
		ExecutionContext exec_ctx(context, thread_ctx, nullptr);
		InterruptState interrupt_state;
		OperatorSourceInput source_input {*sort_global_source, *l_state.sort_local_state, interrupt_state};

		auto res = sort->GetData(exec_ctx, output, source_input);
		if (res == SourceResultType::BLOCKED) {
			throw InternalException("Fallback ordered table scan unexpectedly blocked while reading sorted output");
		}
		if (output.size() > 0) {
			if (row_limit.IsValid()) {
				const auto remaining = row_limit.GetIndex() - emitted_rows;
				if (output.size() >= remaining) {
					if (output.size() > remaining) {
						output.Slice(0, remaining);
					}
					finished = true;
				}
			}
			emitted_rows += output.size();
			l_state.batch_index = next_batch_index++;
		}
		if (res == SourceResultType::FINISHED) {
			finished = true;
		}
	}

	double TableScanProgress(ClientContext &, const FunctionData *) const override {
		return finished ? 100.0 : 50.0;
	}

	OperatorPartitionData TableScanGetPartitionData(ClientContext &, TableFunctionGetPartitionInput &input) override {
		return OperatorPartitionData(input.local_state->Cast<FallbackOrderedScanLocalState>().batch_index);
	}

	idx_t TableScanRowsScanned(LocalTableFunctionState &state) override {
		return state.Cast<FallbackOrderedScanLocalState>().rows_scanned;
	}

	idx_t TableScanRowGroupsScanned(LocalTableFunctionState &) override {
		return 0;
	}
};

unique_ptr<GlobalTableFunctionState> TryOrderedIndexScanInitGlobal(ClientContext &context,
                                                                   TableFunctionInitInput &input, DataTable &storage,
                                                                   const TableScanBindData &bind_data) {
	const auto &opts = *bind_data.ordered_index_scan;
	if (bind_data.partitions_to_scan || input.sample_options) {
		return nullptr;
	}
	for (const auto &column : input.column_indexes) {
		if (column.IsVirtualColumn() && !column.IsRowIdColumn()) {
			return nullptr;
		}
	}

	auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
	auto &info = storage.GetDataTableInfo();
	auto &indexes = info->GetIndexes();
	if (indexes.Empty()) {
		return nullptr;
	}

	if (indexes.HasUnbound()) {
		info->BindIndexes(context, ART::TYPE_NAME, true);
	}

	StorageLockKey vacuum_lock;
	auto &attached = storage.GetAttached();
	const bool indexed_vacuum_may_move_rowids = attached.GetVacuumRebuildIndexThreshold() > 0 ||
	                                            StorageCompatibility::FromDatabase(attached).CanPersistRowIdGaps();
	if (indexed_vacuum_may_move_rowids) {
		vacuum_lock = DuckTransactionManager::Get(attached).SharedVacuumLock();
	}

	auto &tx = DuckTransaction::Get(context, storage.GetAttached());
	auto entry = indexes.FindEntry(opts.index_oid);
	if (!entry || entry->GetBindState() != IndexBindState::BOUND || !entry->AddedBefore(tx.view.visibility_bound) ||
	    entry->GetIndexType() != ART::TYPE_NAME) {
		return nullptr;
	}

	const auto &columns = duck_table.GetColumns();
	vector<StorageIndex> storage_ids;
	vector<LogicalType> scanned_types;
	storage_ids.reserve(input.column_indexes.size());
	scanned_types.reserve(input.column_indexes.size());
	for (const auto &col_idx : input.column_indexes) {
		storage_ids.push_back(bind_data.table.GetStorageIndex(col_idx));
		scanned_types.push_back(GetScanColumnType(columns, col_idx));
	}

	auto &no_const_bind_data = bind_data.CastNoConst<TableScanBindData>();

	// Hold IndexReadHandle only while probing the ART; returning nullptr releases all locks before fallback.
	auto handle = entry->GetReadHandle<BoundIndex>();
	const auto &art = handle->Cast<ART>();
	vector<LogicalIndex> key_logical_ids;
	vector<PhysicalIndex> key_physical_ids;
	if (!IndexScan::TryGetOrderPreservingARTKeys(art, columns, key_logical_ids, key_physical_ids)) {
		return nullptr;
	}

	const auto preds = IndexScan::ExtractOrderedKeyPredicates(context, columns, input.column_indexes, input.filters,
	                                                          key_logical_ids, /*resolve_parameters=*/true);
	ArenaAllocator bounds_arena(Allocator::Get(context));
	ARTOrderedScanBounds bounds;
	bool empty_result = false;
	if (!BuildOrderedScanBounds(art, preds, opts, bounds_arena, bounds, empty_result)) {
		return nullptr;
	}

	if (empty_result || (opts.row_limit.IsValid() && opts.row_limit.GetIndex() == 0)) {
		no_const_bind_data.is_index_scan = true;
		return make_uniq<DuckOrderedIndexScanState>(context, input.bind_data.get(), unsafe_vector<row_t>(),
		                                            StorageLockKey());
	}

	optional_ptr<const ART> deleted_delta;
	optional_ptr<const ART> added_delta;
	if (auto delta = handle.FindDelta(IndexDeltaType::DELETED_ROWS_IN_USE)) {
		deleted_delta = &delta->Cast<ART>();
	}
	if (auto delta = handle.FindDelta(IndexDeltaType::ADDED_DATA)) {
		added_delta = &delta->Cast<ART>();
	}
	auto local_table = LocalStorage::Get(context, duck_table.catalog).GetStorage(storage);

	const auto scan_percentage = Settings::Get<IndexScanPercentageSetting>(context);
	const auto scan_max_count = Settings::Get<IndexScanMaxCountSetting>(context);
	const auto rows_from_percentage = LossyNumericCast<idx_t>(double(storage.GetTotalRows()) * scan_percentage);
	const auto candidate_limit = MaxValue<idx_t>(scan_max_count, rows_from_percentage);

	OrderedRowIdStream stream(context, tx, storage, art, deleted_delta, added_delta, key_physical_ids,
	                          std::move(local_table), bounds);

	// Mode 1: Early-stop LIMIT scan. Fetch small geometric batches in key order until target visible rows pass.
	if (opts.row_limit.IsValid()) {
		const idx_t target = opts.row_limit.GetIndex();
		vector<LogicalType> output_types;
		if (input.CanRemoveFilterColumns()) {
			output_types.reserve(input.projection_ids.size());
			for (const auto proj_id : input.projection_ids) {
				output_types.push_back(scanned_types[proj_id]);
			}
		} else {
			output_types = scanned_types;
		}

		auto prefetched = make_uniq<ColumnDataCollection>(context, output_types);
		ColumnDataAppendState append_state;
		prefetched->InitializeAppend(append_state);

		TableScanInput scan_input(storage_ids, input.filters);
		TableScanState filter_scan_state;
		const bool has_filters = input.filters && input.filters->HasFilters();
		if (has_filters) {
			filter_scan_state.Initialize(scan_input, context);
		}
		ColumnFetchState fetch_state(context);

		idx_t batch_size = MinValue<idx_t>(MaxValue<idx_t>(target, 1), STANDARD_VECTOR_SIZE);
		idx_t fetch_capacity = 0;
		DataChunk fetch_chunk;
		DataChunk projected_chunk;
		if (input.CanRemoveFilterColumns()) {
			projected_chunk.InitializeEmpty(output_types);
		}

		unsafe_vector<row_t> batch_row_ids;
		idx_t collected = 0;
		idx_t inspected = 0;
		while (collected < target && !stream.Exhausted()) {
			if (inspected >= candidate_limit) {
				return nullptr;
			}
			const idx_t to_pull = MinValue<idx_t>(batch_size, candidate_limit - inspected);
			batch_row_ids.clear();
			stream.NextBatch(batch_row_ids, to_pull);
			if (batch_row_ids.empty()) {
				break;
			}
			inspected += batch_row_ids.size();

			if (batch_row_ids.size() > fetch_capacity) {
				fetch_capacity =
				    MinValue<idx_t>(MaxValue<idx_t>(batch_row_ids.size(), batch_size), STANDARD_VECTOR_SIZE);
				fetch_chunk.Destroy();
				fetch_chunk.Initialize(Allocator::Get(context), scanned_types, fetch_capacity);
			} else {
				fetch_chunk.Reset();
			}

			auto row_id_data = reinterpret_cast<data_ptr_t>(batch_row_ids.data());
			Vector row_id_vec(LogicalType::ROW_TYPE, row_id_data, batch_row_ids.size());
			storage.Fetch(tx, fetch_chunk, storage_ids, row_id_vec, batch_row_ids.size(), fetch_state);
			if (has_filters) {
				DuckIndexScanState::FilterFetchedRows(filter_scan_state.GetFilterInfo(), fetch_chunk);
			}

			const idx_t surviving = fetch_chunk.size();
			if (surviving > 0) {
				const idx_t remaining = target - collected;
				if (surviving > remaining) {
					fetch_chunk.Slice(0, remaining);
				}
				if (input.CanRemoveFilterColumns()) {
					projected_chunk.ReferenceColumns(fetch_chunk, input.projection_ids);
					prefetched->Append(append_state, projected_chunk);
				} else {
					prefetched->Append(append_state, fetch_chunk);
				}
				collected += fetch_chunk.size();
				batch_size = MinValue<idx_t>(MaxValue<idx_t>(target - collected, 1), STANDARD_VECTOR_SIZE);
			} else {
				batch_size = MinValue<idx_t>(MaxValue<idx_t>(batch_size * 4, 16), STANDARD_VECTOR_SIZE);
			}
		}

		no_const_bind_data.is_index_scan = true;
		return make_uniq<DuckOrderedIndexScanState>(context, input.bind_data.get(), std::move(prefetched), inspected);
	}

	// Mode 2: Unbounded ordered scan (no LIMIT). Bail out to sequential scan + Sort if candidate count is large.
	unsafe_vector<row_t> row_ids;
	while (!stream.Exhausted()) {
		const idx_t remaining_allowance = candidate_limit + 1 - row_ids.size();
		const idx_t prev_size = row_ids.size();
		stream.NextBatch(row_ids, MinValue<idx_t>(remaining_allowance, STANDARD_VECTOR_SIZE));
		if (row_ids.size() > candidate_limit) {
			return nullptr;
		}
		if (row_ids.size() == prev_size) {
			break;
		}
	}

	auto g_state =
	    make_uniq<DuckOrderedIndexScanState>(context, input.bind_data.get(), std::move(row_ids), std::move(vacuum_lock));
	if (input.CanRemoveFilterColumns()) {
		g_state->projection_ids = input.projection_ids;
	}
	g_state->scanned_types = std::move(scanned_types);
	g_state->scan_input = TableScanInput(std::move(storage_ids), input.filters);
	no_const_bind_data.is_index_scan = true;
	return std::move(g_state);
}

unique_ptr<GlobalTableFunctionState> OrderedIndexScanInitGlobal(ClientContext &context, TableFunctionInitInput &input,
                                                                DataTable &storage,
                                                                const TableScanBindData &bind_data) {
	if (auto state = TryOrderedIndexScanInitGlobal(context, input, storage, bind_data)) {
		return state;
	}
	return make_uniq<DuckFallbackOrderedScanState>(context, input, storage, bind_data);
}

} // namespace

unique_ptr<GlobalTableFunctionState> TableScanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	D_ASSERT(input.bind_data);

	auto &bind_data = input.bind_data->Cast<TableScanBindData>();
	auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
	auto &storage = duck_table.GetStorage();

	if (bind_data.ordered_index_scan) {
		return OrderedIndexScanInitGlobal(context, input, storage, bind_data);
	}

	// Can't index scan without filters.
	if (!input.filters) {
		return DuckTableScanInitGlobal(context, input, storage, bind_data);
	}

	// Only scan specific partitions
	if (bind_data.partitions_to_scan) {
		return DuckTableScanInitGlobal(context, input, storage, bind_data);
	}

	// The index scan does not apply the sample.
	if (input.sample_options) {
		return DuckTableScanInitGlobal(context, input, storage, bind_data);
	}

	auto &filter_set = *input.filters;

	// Scan one index that matches the filters. The index scan applies all filters to the fetched rows.
	// FIXME: We use the first index within the thresholds, not the most selective one. Each failed probe can scan up
	// to the row limit of its index before falling back to a table scan.
	if (!filter_set.HasFilters()) {
		return DuckTableScanInitGlobal(context, input, storage, bind_data);
	}

	auto &info = storage.GetDataTableInfo();
	auto &indexes = info->GetIndexes();
	if (indexes.Empty()) {
		return DuckTableScanInitGlobal(context, input, storage, bind_data);
	}

	// Row fetch can produce row IDs, but not other virtual columns such as row_number.
	for (const auto &column : input.column_indexes) {
		if (column.IsVirtualColumn() && !column.IsRowIdColumn()) {
			return DuckTableScanInitGlobal(context, input, storage, bind_data);
		}
	}

	// a read does not need an index whose stored keys do not match: it is left unbound and the scan does without it
	auto &index_types = DBConfig::GetConfig(context).GetIndexTypes();
	if (indexes.HasUnbound()) {
		for (auto &registered_type : index_types.GetIndexTypes()) {
			auto index_type = index_types.FindByName(registered_type.name);
			if (index_type && IndexScan::HasScanCallbacks(*index_type)) {
				info->BindIndexes(context, registered_type.name, true);
			}
		}
	}

	// Exclude rowid-shifting vacuum from the index probe until the index scan finishes: collected rowids must be
	// fetched against the matching row-group tree. Falling back to a table scan releases the lock on return.
	StorageLockKey vacuum_lock;
	auto &attached = storage.GetAttached();
	const bool indexed_vacuum_may_move_rowids = attached.GetVacuumRebuildIndexThreshold() > 0 ||
	                                            StorageCompatibility::FromDatabase(attached).CanPersistRowIdGaps();
	if (indexed_vacuum_may_move_rowids) {
		vacuum_lock = DuckTransactionManager::Get(attached).SharedVacuumLock();
	}

	auto &transaction = DuckTransaction::Get(context, storage.GetAttached());
	const IndexScanTableInput scan_input {context,    duck_table.GetColumns(), input.column_indexes,
	                                      filter_set, storage.GetTotalRows(),  transaction.view.visibility_bound};
	bool index_scan = false;
	unsafe_vector<row_t> row_ids;
	for (auto entry : indexes.BuiltIndexEntries()) {
		if (entry->GetBindState() != IndexBindState::BOUND) {
			continue;
		}
		if (!entry->AddedBefore(transaction.view.visibility_bound)) {
			continue;
		}
		auto index_type = index_types.FindByName(entry->GetIndexType());
		if (!index_type || !IndexScan::HasScanCallbacks(*index_type)) {
			continue;
		}
		index_scan = IndexScan::TryScan(scan_input, *index_type, *entry, row_ids);
		if (index_scan) {
			// found an index - break
			break;
		}
	}

	if (!index_scan) {
		return DuckTableScanInitGlobal(context, input, storage, bind_data);
	}
	return DuckIndexScanInitGlobal(context, input, bind_data, std::move(row_ids), std::move(vacuum_lock));
}

static unique_ptr<BaseStatistics> TableScanStatistics(ClientContext &context, TableFunctionGetStatisticsInput &input) {
	auto &column_id = input.column_index;
	if (column_id.IsRowIdColumn() || column_id.IsRowNumberColumn()) {
		return nullptr;
	}

	auto &bind_data = input.bind_data->Cast<TableScanBindData>();
	auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
	auto &column = duck_table.GetColumn(LogicalIndex(column_id.GetPrimaryIndex()));
	if (column.Generated()) {
		return nullptr;
	}

	auto storage_index = duck_table.GetStorageIndex(column_id);
	return duck_table.GetStatistics(context, storage_index);
}

static void TableScanFunc(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &g_state = data_p.global_state->Cast<TableScanGlobalState>();
	g_state.TableScanFunc(context, data_p, output);
}

double TableScanProgress(ClientContext &context, const FunctionData *bind_data_p,
                         const GlobalTableFunctionState *g_state_p) {
	auto &g_state = g_state_p->Cast<TableScanGlobalState>();
	return g_state.TableScanProgress(context, bind_data_p);
}

OperatorPartitionData TableScanGetPartitionData(ClientContext &context, TableFunctionGetPartitionInput &input) {
	if (input.partition_info.RequiresPartitionColumns()) {
		throw InternalException("TableScan::GetPartitionData: partition columns not supported");
	}

	auto &g_state = input.global_state->Cast<TableScanGlobalState>();
	return g_state.TableScanGetPartitionData(context, input);
}

vector<PartitionStatistics> TableScanGetPartitionStats(ClientContext &context, GetPartitionStatsInput &input) {
	if (context.transaction.IsInSharedTransaction()) {
		// connections sharing the transaction can write rows before the query reads them
		return {};
	}
	auto &bind_data = input.bind_data->Cast<TableScanBindData>();
	auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
	auto &storage = duck_table.GetStorage();
	return storage.GetPartitionStats(context);
}

optional_ptr<TableCatalogEntry> TableScanGetTableEntry(optional_ptr<const FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<TableScanBindData>();
	return &bind_data.table;
}

void TableScanDependency(LogicalDependencyList &entries, const FunctionData *bind_data_p) {
	auto &bind_data = bind_data_p->Cast<TableScanBindData>();
	entries.AddDependency(bind_data.table);
}

unique_ptr<NodeStatistics> TableScanCardinality(ClientContext &context, const FunctionData *bind_data_p) {
	auto &bind_data = bind_data_p->Cast<TableScanBindData>();
	auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
	auto &local_storage = LocalStorage::Get(context, duck_table.catalog);
	auto &storage = duck_table.GetStorage();
	idx_t table_rows = storage.GetTotalRows();
	idx_t estimated_cardinality = table_rows + local_storage.AddedRows(duck_table.GetStorage());
	if (context.transaction.IsInSharedTransaction()) {
		// connections sharing the transaction can append rows before the query reads them
		return make_uniq<NodeStatistics>(estimated_cardinality);
	}
	return make_uniq<NodeStatistics>(estimated_cardinality, estimated_cardinality);
}

void TableScanGetMetrics(TableFunctionGetMetricsInput &input) {
	auto &gstate = input.global_state->Cast<TableScanGlobalState>();
	auto &local_state = *input.local_state;
	input.operator_metrics.rows_scanned = gstate.TableScanRowsScanned(local_state);
	input.operator_metrics.row_groups_scanned = gstate.TableScanRowGroupsScanned(local_state);
	input.operator_metrics.total_row_groups_to_scan = gstate.total_row_groups_to_scan;
}

void OrderedIndexScanOptions::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "index_oid", index_oid);
	serializer.WriteProperty<idx_t>(101, "prefix_count", prefix_count);
	serializer.WriteProperty<OrderType>(102, "direction", direction);
	serializer.WritePropertyWithDefault<optional_idx>(103, "row_limit", row_limit, optional_idx());
	serializer.WriteProperty<vector<LogicalIndex>>(104, "order_column_ids", order_column_ids);
	serializer.WriteProperty<vector<OrderByNullType>>(105, "null_orders", null_orders);
	serializer.WritePropertyWithDefault<vector<Value>>(106, "prefix_constants", prefix_constants, vector<Value>());
}

unique_ptr<OrderedIndexScanOptions> OrderedIndexScanOptions::Deserialize(Deserializer &deserializer) {
	auto result = make_uniq<OrderedIndexScanOptions>();
	result->index_oid = deserializer.ReadProperty<idx_t>(100, "index_oid");
	result->prefix_count = deserializer.ReadProperty<idx_t>(101, "prefix_count");
	result->direction = deserializer.ReadProperty<OrderType>(102, "direction");
	result->row_limit = deserializer.ReadPropertyWithExplicitDefault<optional_idx>(103, "row_limit", optional_idx());
	result->order_column_ids = deserializer.ReadProperty<vector<LogicalIndex>>(104, "order_column_ids");
	result->null_orders = deserializer.ReadProperty<vector<OrderByNullType>>(105, "null_orders");
	result->prefix_constants =
	    deserializer.ReadPropertyWithExplicitDefault<vector<Value>>(106, "prefix_constants", vector<Value>());
	return result;
}

InsertionOrderPreservingMap<string> TableScanToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<string> result;
	auto &bind_data = input.bind_data->Cast<TableScanBindData>();
	result["Table"] = bind_data.table.schema.GetQualifiedName(bind_data.table.name)
	                      .ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	result["Type"] = bind_data.is_index_scan ? "Index Scan" : "Sequential Scan";
	if (bind_data.ordered_index_scan) {
		result["Order"] = bind_data.ordered_index_scan->direction == OrderType::DESCENDING ? "DESC" : "ASC";
	}
	return result;
}

static void TableScanSerialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data_p,
                               const BoundTableFunction &function) {
	auto &bind_data = bind_data_p->Cast<TableScanBindData>();
	// the catalog/schema/name are only the innermost qualification - "qualified_name" carries the full (possibly
	// nested) schema path
	serializer.WriteProperty(100, "catalog", bind_data.table.schema.catalog.GetName());
	serializer.WriteProperty(101, "schema", bind_data.table.schema.name);
	serializer.WriteProperty(102, "table", bind_data.table.name);
	serializer.WriteProperty(103, "is_index_scan", bind_data.is_index_scan);
	serializer.WriteProperty(104, "is_create_index", bind_data.is_create_index);
	serializer.WritePropertyWithDefault(105, "result_ids", unsafe_vector<row_t>());
	serializer.WritePropertyWithDefault<QualifiedName>(
	    106, "qualified_name", bind_data.table.schema.GetQualifiedName(bind_data.table.name), QualifiedName());
	serializer.WritePropertyWithDefault<unique_ptr<OrderedIndexScanOptions>>(107, "ordered_index_scan",
	                                                                         bind_data.ordered_index_scan, nullptr);
}

static unique_ptr<FunctionData> TableScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	auto catalog = deserializer.ReadProperty<Identifier>(100, "catalog");
	auto schema = deserializer.ReadProperty<Identifier>(101, "schema");
	auto table = deserializer.ReadProperty<Identifier>(102, "table");
	auto is_index_scan = deserializer.ReadProperty<bool>(103, "is_index_scan");
	auto is_create_index = deserializer.ReadProperty<bool>(104, "is_create_index");
	deserializer.ReadDeletedProperty<unsafe_vector<row_t>>(105, "result_ids");
	// plans written before nested schema support only have the innermost qualification
	auto qualified_name =
	    deserializer.ReadPropertyWithExplicitDefault<QualifiedName>(106, "qualified_name", QualifiedName());
	if (qualified_name.Path().empty()) {
		qualified_name = QualifiedName(catalog, schema, table);
	}
	auto ordered_index_scan =
	    deserializer.ReadPropertyWithDefault<unique_ptr<OrderedIndexScanOptions>>(107, "ordered_index_scan");
	auto &catalog_entry = Catalog::GetEntry<TableCatalogEntry>(deserializer.Get<ClientContext &>(), qualified_name);
	if (catalog_entry.type != CatalogType::TABLE_ENTRY) {
		throw SerializationException("Cant find table for %s.%s", schema, table);
	}
	auto result = make_uniq<TableScanBindData>(catalog_entry.Cast<DuckTableEntry>());
	result->is_index_scan = is_index_scan;
	result->is_create_index = is_create_index;
	if (ordered_index_scan) {
		result->ordered_index_scan = std::move(ordered_index_scan);
		function.order_preservation_type = OrderPreservationType::FIXED_ORDER;
		function.late_materialization = false;
		function.sampling_pushdown = false;
		function.set_partitions_to_scan = nullptr;
	}
	return std::move(result);
}

static bool TableSupportsPushdownExtract(const FunctionData &bind_data_ref, const LogicalIndex &column_idx) {
	auto &bind_data = bind_data_ref.Cast<TableScanBindData>();
	auto &column = bind_data.table.GetColumn(column_idx);
	if (column.Generated()) {
		return false;
	}
	auto column_type = column.GetType();
	return column_type.id() == LogicalTypeId::STRUCT || column_type.id() == LogicalTypeId::VARIANT;
}

bool TableScanPushdownExpression(ClientContext &context, const LogicalGet &get, Expression &expression) {
	bool supported = true;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expression, [&](const BoundColumnRefExpression &ref) {
		const auto &column = get.GetColumnIndex(ref.Binding());
		// Exact predicates must work for sequential scans and ART fetches. Only rowid supports both.
		if (column.IsVirtualColumn() && column.GetPrimaryIndex() != COLUMN_IDENTIFIER_ROW_ID) {
			supported = false;
		}
	});
	return supported;
}

virtual_column_map_t TableScanGetVirtualColumns(ClientContext &context, optional_ptr<FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<TableScanBindData>();
	return bind_data.table.GetVirtualColumns();
}

vector<column_t> TableScanGetRowIdColumns(ClientContext &context, optional_ptr<const FunctionData> bind_data) {
	vector<column_t> result;
	result.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	return result;
}

void SetScanOrder(unique_ptr<RowGroupOrderOptions> order_options, cow_ptr<FunctionData> &bind_data_p) {
	auto &bind_data = bind_data_p.write().Cast<TableScanBindData>();
	bind_data.order_options = std::move(order_options);
}

void SetPartitionsToScan(vector<idx_t> partition_indices, cow_ptr<FunctionData> &bind_data_p) {
	auto &bind_data = bind_data_p.write().Cast<TableScanBindData>();
	bind_data.partitions_to_scan = make_uniq<unordered_set<idx_t>>(partition_indices.begin(), partition_indices.end());
}

static string TableScanToSQLGuard(const LogicalGet &get, bool has_input) {
	auto &data = get.bind_data->Cast<TableScanBindData>();
	if (has_input) {
		return "input_child";
	}
	if (get.ordinality_idx.IsValid()) {
		return "ordinality";
	}
	if (!get.scan_partition_indices.empty()) {
		return "scan_partitions";
	}
	if (data.is_create_index) {
		return "create_index";
	}
	if (data.partitions_to_scan) {
		return "bound_scan_partitions";
	}
	if (data.ordered_index_scan) {
		return "ordered_index_scan";
	}
	const bool has_filters = get.table_filters.HasFilters() || get.dynamic_filters;
	for (auto &index : get.GetColumnIds()) {
		if (index.IsRowNumberColumn() && has_filters) {
			return "row_number_with_filters";
		}
		if (index.IsVirtualColumn() && !index.IsRowIdColumn() && !index.IsRowNumberColumn()) {
			return "virtual_column";
		}
		if (!index.IsVirtualColumn()) {
			auto &definition = data.table.GetColumn(index.ToLogical());
			if (!index.IsPushdownExtract() && definition.Type() != get.GetColumnType(index)) {
				return "column_type";
			}
		}
	}
	return string();
}

static TableFunctionToSQLResult TableScanToSQL(ClientContext &, const LogicalGet &get) {
	auto guard = TableScanToSQLGuard(get, !get.children.empty());
	if (!guard.empty()) {
		return {nullptr, std::move(guard)};
	}
	auto table = make_uniq<BaseTableRef>();
	auto entry = get.GetTable();
	table->SetQualifiedName(entry->schema.GetQualifiedName(entry->name));
	return {std::move(table), {}};
}

TableFunction TableScanFunction::GetFunction() {
	TableFunction scan_function("seq_scan", {}, TableScanFunc);
	scan_function.init_local = TableScanInitLocal;
	scan_function.init_global = TableScanInitGlobal;
	scan_function.statistics_extended = TableScanStatistics;
	scan_function.dependency = TableScanDependency;
	scan_function.cardinality = TableScanCardinality;
	scan_function.get_metrics = TableScanGetMetrics;
	scan_function.pushdown_complex_filter = nullptr;
	scan_function.to_string = TableScanToString;
	scan_function.to_sql = TableScanToSQL;
	scan_function.table_scan_progress = TableScanProgress;
	scan_function.get_partition_data = TableScanGetPartitionData;
	scan_function.get_partition_stats = TableScanGetPartitionStats;
	scan_function.get_table_entry = TableScanGetTableEntry;
	scan_function.projection_pushdown = true;
	scan_function.filter_pushdown = true;
	scan_function.filter_prune = true;
	scan_function.sampling_pushdown = true;
	scan_function.late_materialization = true;
	scan_function.serialize = TableScanSerialize;
	scan_function.deserialize = TableScanDeserialize;
	scan_function.pushdown_expression = TableScanPushdownExpression;
	scan_function.get_virtual_columns = TableScanGetVirtualColumns;
	scan_function.get_row_id_columns = TableScanGetRowIdColumns;
	scan_function.set_scan_order = SetScanOrder;
	scan_function.set_partitions_to_scan = SetPartitionsToScan;
	scan_function.supports_pushdown_extract = TableSupportsPushdownExtract;
	return scan_function;
}

void TableScanFunction::RegisterFunction(BuiltinFunctions &set) {
	TableFunctionSet table_scan_set("seq_scan");
	table_scan_set.AddFunction(GetFunction());
	set.AddFunction(std::move(table_scan_set));
}

void BuiltinFunctions::RegisterTableScanFunctions() {
	TableScanFunction::RegisterFunction(*this);
}

} // namespace duckdb
