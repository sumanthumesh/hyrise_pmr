#include "sql_pipeline_statement.hpp"

#include <chrono>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>
#include <functional>

#include "nlohmann/json.hpp"

#include "memory/mem_manager.hpp"
#include "operators/pqp_utils.hpp"

#include "SQLParser.h"
#include "SQLParserResult.h"

#include "concurrency/transaction_context.hpp"
#include "create_sql_parser_error_message.hpp"
#include "hyrise.hpp"
#include "logical_query_plan/lqp_translator.hpp"
#include "logical_query_plan/lqp_utils.hpp"
// #include "memory/new_delete.hpp"
#include "operators/abstract_operator.hpp"
#include "operators/column_use_tracker.hpp"
#include "operators/table_scan.hpp"
#include "expression/abstract_predicate_expression.hpp"
#include "operators/import.hpp"
#include "operators/maintenance/create_prepared_plan.hpp"
#include "operators/maintenance/create_table.hpp"
#include "operators/maintenance/create_view.hpp"
#include "operators/maintenance/drop_table.hpp"
#include "operators/maintenance/drop_view.hpp"
#include "optimizer/optimization_context.hpp"
#include "optimizer/optimizer.hpp"
#include "optimizer/strategy/abstract_rule.hpp"
#include "scheduler/abstract_task.hpp"
#include "scheduler/job_task.hpp"
#include "sql/sql_plan_cache.hpp"
#include "sql/sql_translator.hpp"
#include "types.hpp"
#include "utils/assert.hpp"
#include "utils/segment_access_summary.hpp"

namespace hyrise
{

SQLPipelineStatement::SQLPipelineStatement(const std::string &sql, std::shared_ptr<hsql::SQLParserResult> parsed_sql,
                                           const UseMvcc use_mvcc, const std::shared_ptr<Optimizer> &optimizer,
                                           const std::shared_ptr<SQLPhysicalPlanCache> &init_pqp_cache,
                                           const std::shared_ptr<SQLLogicalPlanCache> &init_lqp_cache,
                                           std::optional<QueryRunInfo> run_info)
    : pqp_cache(init_pqp_cache),
      lqp_cache(init_lqp_cache),
      _sql_string(sql),
      _use_mvcc(use_mvcc),
      _optimizer(optimizer),
      _parsed_sql_statement(std::move(parsed_sql)),
      _metrics(std::make_shared<SQLPipelineStatementMetrics>()),
      _run_info(std::move(run_info))
{
    Assert(!_parsed_sql_statement || _parsed_sql_statement->size() == 1,
           "SQLPipelineStatement must hold exactly one SQL statement");
    DebugAssert(!_sql_string.empty(),
                "An SQLPipelineStatement should always contain a SQL statement string for caching.");

    // Batch statements are constructed on the console thread in queue order. Taking the ID here (rather than when the
    // statement finishes) keeps query_exec_info_<id>.json numbered in queue order regardless of completion order.
    if (_run_info && _run_info->batch)
    {
        _metrics->query_id = Hyrise::get().next_query_id();
    }
}

void SQLPipelineStatement::set_transaction_context(const std::shared_ptr<TransactionContext> &transaction_context)
{
    Assert(!_transaction_context, "SQLPipelineStatement already has a transaction context");
    Assert(!transaction_context || !transaction_context->is_auto_commit(),
           "Auto-commit transaction contexts should be created by the SQLPipelineStatement itself");
    Assert(_use_mvcc == UseMvcc::Yes || !transaction_context,
           "Can only set transaction context for MVCC-enabled statements");
    _transaction_context = transaction_context;
}

const std::string &SQLPipelineStatement::get_sql_string()
{
    return _sql_string;
}

const std::shared_ptr<hsql::SQLParserResult> &SQLPipelineStatement::get_parsed_sql_statement()
{
    if (_parsed_sql_statement)
    {
        return _parsed_sql_statement;
    }

    DebugAssert(!_sql_string.empty(), "Cannot parse empty SQL string");

    _parsed_sql_statement = std::make_shared<hsql::SQLParserResult>();

    hsql::SQLParser::parse(_sql_string, _parsed_sql_statement.get());

    AssertInput(_parsed_sql_statement->isValid(), create_sql_parser_error_message(_sql_string, *_parsed_sql_statement));

    Assert(_parsed_sql_statement->size() == 1,
           "SQLPipelineStatement must hold exactly one statement. "
           "Use SQLPipeline when you have multiple statements.");

    return _parsed_sql_statement;
}

const std::shared_ptr<AbstractLQPNode> &SQLPipelineStatement::get_unoptimized_logical_plan()
{
    if (_unoptimized_logical_plan)
    {
        return _unoptimized_logical_plan;
    }

    auto parsed_sql = get_parsed_sql_statement();

    const auto started = std::chrono::steady_clock::now();

    SQLTranslator sql_translator{_use_mvcc};

    auto translation_result = sql_translator.translate_parser_result(*parsed_sql);
    const auto lqp_roots = translation_result.lqp_nodes;
    _translation_info = translation_result.translation_info;

    DebugAssert(lqp_roots.size() == 1, "LQP translation returned no or more than one LQP root for a single statement.");

    _unoptimized_logical_plan = lqp_roots.front();

    const auto done = std::chrono::steady_clock::now();
    _metrics->sql_translation_duration = done - started;

    return _unoptimized_logical_plan;
}

const SQLTranslationInfo &SQLPipelineStatement::get_sql_translation_info()
{
    // Make sure that the SQLTranslator was invoked
    (void)get_unoptimized_logical_plan();

    return _translation_info;
}

const std::shared_ptr<AbstractLQPNode> &SQLPipelineStatement::get_optimized_logical_plan()
{
    if (_optimized_logical_plan)
    {
        return _optimized_logical_plan;
    }

    // Handle logical query plan if statement has been cached
    if (lqp_cache)
    {
        if (const auto cached_plan = lqp_cache->try_get(_sql_string))
        {
            const auto &plan = *cached_plan;
            DebugAssert(plan, "Optimized logical query plan retrieved from cache is empty.");
            // MVCC-enabled and MVCC-disabled LQPs will evict each other
            if (lqp_is_validated(plan) == (_use_mvcc == UseMvcc::Yes))
            {
                // Copy the LQP for reuse as the LQPTranslator might modify mutable fields (e.g., cached output_expressions)
                // and concurrent translations might conflict.
                // Note that the plan we have received here was cached, so it is obviously cacheable. This is why a missing
                // optimization context leads to a cacheable PQP.
                _optimized_logical_plan = plan->deep_copy();
                _optimization_context = nullptr;
                return _optimized_logical_plan;
            }
        }
    }

    auto unoptimized_lqp = get_unoptimized_logical_plan();

    const auto started = std::chrono::steady_clock::now();

    // The optimizer works on the original unoptimized LQP nodes. After optimizing, the unoptimized version is also
    // optimized, which could lead to subtle bugs. optimized_logical_plan holds the original values now.
    // As the unoptimized LQP is only used for visualization, we can afford to recreate it if necessary.
    _unoptimized_logical_plan = nullptr;

    auto optimizer_rule_durations = std::make_shared<std::vector<OptimizerRuleMetrics>>();

    std::tie(_optimized_logical_plan, _optimization_context) =
        _optimizer->optimize_with_context(std::move(unoptimized_lqp), optimizer_rule_durations);

    const auto done = std::chrono::steady_clock::now();
    _metrics->optimization_duration = done - started;
    _metrics->optimizer_rule_durations = *optimizer_rule_durations;

    // Cache newly created plan for the according sql statement
    if (lqp_cache && _translation_info.cacheable && _optimization_context->is_cacheable())
    {
        lqp_cache->set(_sql_string, _optimized_logical_plan);
    }

    return _optimized_logical_plan;
}

const std::shared_ptr<AbstractOperator> &SQLPipelineStatement::get_physical_plan()
{
    if (_physical_plan)
    {
        return _physical_plan;
    }

    // If we need a transaction context but have not passed one in, this is the last point where we can create it.
    if (!_transaction_context && _use_mvcc == UseMvcc::Yes)
    {
        _transaction_context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::Yes);
    }

    // Stores when the actual compilation started/ended.
    auto started = std::chrono::steady_clock::now();
    auto done = started; // dummy value needed for initialization

    // Try to retrieve the PQP from cache.
    if (pqp_cache)
    {
        if (const auto cached_physical_plan = pqp_cache->try_get(_sql_string))
        {
            if ((*cached_physical_plan)->transaction_context_is_set())
            {
                Assert(_use_mvcc == UseMvcc::Yes, "Trying to use MVCC cached query without a transaction context.");
            }
            else
            {
                Assert(_use_mvcc == UseMvcc::No, "Trying to use non-MVCC cached query with a transaction context.");
            }

            _physical_plan = (*cached_physical_plan)->deep_copy();
            _metrics->query_plan_cache_hit = true;
        }
    }

    if (!_physical_plan)
    {
        // "Normal" path in which the query plan is created instead of begin retrieved from cache.
        const auto &lqp = get_optimized_logical_plan();
        // Reset time to exclude the previous pipeline steps.
        started = std::chrono::steady_clock::now();
        _physical_plan = LQPTranslator{}.translate_node(lqp);
    }

    done = std::chrono::steady_clock::now();

    if (_use_mvcc == UseMvcc::Yes)
    {
        _physical_plan->set_transaction_context_recursively(_transaction_context);
    }

    // Cache the newly created PQP for the according SQL statement (only if not already cached). If the LQP was cached
    // (`_optimization_context` is set to `nullptr`), we can also safely cache the PQP.
    if (pqp_cache && !_metrics->query_plan_cache_hit && _translation_info.cacheable &&
        (!_optimization_context || _optimization_context->is_cacheable()))
    {
        pqp_cache->set(_sql_string, _physical_plan);
    }

    _metrics->lqp_translation_duration = done - started;

    return _physical_plan;
}

const std::vector<std::shared_ptr<AbstractTask>> &SQLPipelineStatement::get_tasks()
{
    if (!_tasks.empty())
    {
        return _tasks;
    }

    if (_is_transaction_statement())
    {
        _tasks = _get_transaction_tasks();
    }
    else
    {
        _precheck_ddl_operators(get_physical_plan());
        std::tie(_tasks, _root_operator_task) = OperatorTask::make_tasks_from_operator(get_physical_plan());
        // Batches are not supported yet: the console refuses to run one while tracking is on.
        if (ColumnUseTracker::enabled && !(_run_info && _run_info->batch))
        {
            _column_use_tracker = ColumnUseTracker::attach(get_physical_plan());
        }
    }
    return _tasks;
}

std::vector<std::shared_ptr<AbstractTask>> SQLPipelineStatement::_get_transaction_tasks()
{
    const auto &sql_statement = get_parsed_sql_statement();
    const auto &transaction_statement =
        static_cast<const hsql::TransactionStatement &>(*sql_statement->getStatements().front());

    switch (transaction_statement.command)
    {
    case hsql::kBeginTransaction:
        AssertInput(!_transaction_context || _transaction_context->is_auto_commit(),
                    "Cannot begin transaction inside an active transaction.");
        return {std::make_shared<JobTask>([this]
                                          { _transaction_context = Hyrise::get().transaction_manager.new_transaction_context(AutoCommit::No); })};
    case hsql::kCommitTransaction:
        AssertInput(_transaction_context && !_transaction_context->is_auto_commit(),
                    "Cannot commit since there is no active transaction.");
        return {std::make_shared<JobTask>([this]
                                          { _transaction_context->commit(); })};
    case hsql::kRollbackTransaction:
        AssertInput(_transaction_context && !_transaction_context->is_auto_commit(),
                    "Cannot rollback since there is no active transaction.");
        return {std::make_shared<JobTask>([this]
                                          { _transaction_context->rollback(RollbackReason::User); })};
    default:
        Fail("Unexpected transaction command!");
    }
}

std::pair<SQLPipelineStatus, const std::shared_ptr<const Table> &> SQLPipelineStatement::get_result_table()
{
    // Returns true if a transaction was set and that transaction was rolled back.
    const auto has_failed = [&]()
    {
        if (_transaction_context)
        {
            DebugAssert(_transaction_context->phase() == TransactionPhase::Active ||
                            _transaction_context->phase() == TransactionPhase::RolledBackByUser ||
                            _transaction_context->phase() == TransactionPhase::RolledBackAfterConflict ||
                            _transaction_context->phase() == TransactionPhase::Committed,
                        "Transaction found in unexpected state");
            return _transaction_context->phase() == TransactionPhase::RolledBackAfterConflict;
        }
        return false;
    };

    if (has_failed() && !_is_transaction_statement())
    {
        return {SQLPipelineStatus::Failure, _result_table};
    }

    if (_result_table || !_query_has_output)
    {
        return {SQLPipelineStatus::Success, _result_table};
    }

    const auto &tasks = get_tasks();

    auto f = []()
    {
        std::ifstream in("/proc/self/status");
        std::string line;
        while (std::getline(in, line))
        {
            if (line.rfind("VmRSS:", 0) == 0)
            {
                return std::stoul(line.substr(line.find_first_of("0123456789")));
            }
        }
        return (size_t)0;
    };

    // In batch mode, several queries execute concurrently on the same pools, so per-query memory, VmRSS, and column
    // access deltas would include the other queries' activity, and a query-scope reset_peak() would clobber the peaks
    // of queries that are already running. All of these are skipped here and measured per batch by the console.
    const auto batch_mode = _run_info && _run_info->batch;

    size_t vmrss_before = batch_mode ? size_t{0} : f();

    // Snapshot per-resource counters before execution so we can compute deltas.
    // - total_allocated_before: baseline for the cumulative-churn delta.
    // - allocated_before: baseline for the peak-above-baseline delta; must be captured at the
    //   same instant reset_peak() is called, since reset_peak() seeds peak = allocated_bytes.
    auto total_allocated_before = std::unordered_map<size_t, size_t>{};
    auto allocated_before = std::unordered_map<size_t, size_t>{};
    // Query-scope peak tracking is mutually exclusive with per-operator peak tracking: they
    // share the pool's single _peak_allocated_bytes counter, and per-op reset_peak() calls
    // would clobber the query-scope high-water mark. When track_per_operator_memory is on,
    // skip the query-scope reset AND emit peak_mem_usage as a -1 sentinel below.
    const auto query_peak_tracking = !AbstractOperator::track_per_operator_memory;
    if (!batch_mode)
    {
        const auto pool_status_before = MemManager::get().all_pool_status();
        total_allocated_before.reserve(pool_status_before.size());
        allocated_before.reserve(pool_status_before.size());
        for (const auto &status : pool_status_before)
        {
            total_allocated_before[status.resource_id] = status.total_allocated_bytes;
            allocated_before[status.resource_id] = status.allocated_bytes;
            if (query_peak_tracking)
            {
                MemManager::get().get_pool(status.resource_id)->reset_peak();
            }
        }
    }

    // If access_delta_tracking is enabled, collect the pre-execution access counters for all columns
    std::vector<hyrise::ColumnAccessSummary> pre_execution_access_counters, post_execution_access_counters;
    if (Hyrise::get().track_access_delta() && !batch_mode) {
        pre_execution_access_counters = collect_column_access_summary();
    }

    // start_tracking_allocations();
    const auto started = std::chrono::steady_clock::now();

    Hyrise::get().scheduler()->schedule_and_wait_for_tasks(tasks);

    if (has_failed())
    {
        if (_column_use_tracker && ColumnUseTracker::release_early)
        {
            // Operators that finished before the failure may have queued page moves (see the wait below).
            Hyrise::get().migration_engine->wait_for_page_moves();
        }
        return {SQLPipelineStatus::Failure, _result_table};
    }

    if (_use_mvcc == UseMvcc::Yes && _transaction_context->is_auto_commit())
    {
        _transaction_context->commit();
    }

    if (_transaction_context)
    {
        Assert(_transaction_context->phase() == TransactionPhase::Active ||
                   _transaction_context->phase() == TransactionPhase::Committed ||
                   _transaction_context->phase() == TransactionPhase::RolledBackByUser,
               "Transaction should either be still active or have been auto-committed by now");
    }

    const auto done = std::chrono::steady_clock::now();
    auto page_move_wait = std::chrono::nanoseconds{0};
    if (_column_use_tracker)
    {
        // All operators have finished and released their inputs; only the result is still held.
        _column_use_tracker->check_pins();
        if (ColumnUseTracker::release_early)
        {
            // Early release moves pages in the background while the query runs. Wait for the moves that are still
            // running, so that none overlaps with the next console command (e.g., a mapping script that migrates the
            // same columns again). Not part of the query's duration.
            const auto wait_start = std::chrono::steady_clock::now();
            Hyrise::get().migration_engine->wait_for_page_moves();
            page_move_wait = std::chrono::steady_clock::now() - wait_start;
        }
    }
    _metrics->plan_execution_duration = done - started;
    _metrics->execution_start = started;
    _metrics->execution_end = done;

    auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(done - started);

    // stop_tracking_allocations();

    if (!batch_mode)
    {
        size_t vmrss_after = f();

        // auto delta_memory = tracked_bytes();
        // std::cout<< "Memory usage for this query: " << delta_memory << " bytes\n";
        std::cout<< "VmRSS Change: " << vmrss_after - vmrss_before << " KB\n";
        // OperatorMemoryUsage::get().reset();
    }

    // Compute per-resource total_allocated_bytes delta. Resources present after but not
    // before are reported with a "before" value of 0.
    auto memory_deltas = nlohmann::json::array();
    for (const auto &status_after : MemManager::get().all_pool_status())
    {
        if (batch_mode)
        {
            // Same keys as in single-query mode so existing parsers keep working; -1 marks "not measured per query".
            memory_deltas.push_back({
                {"resource_id", status_after.resource_id},
                {"numa_node", status_after.numa_node},
                {"total_allocated_bytes_delta", int64_t{-1}},
                {"allocated_bytes", int64_t{-1}},
                {"peak_mem_usage", int64_t{-1}},
            });
            continue;
        }
        const auto tot_it = total_allocated_before.find(status_after.resource_id);
        const auto tot_before = tot_it == total_allocated_before.end() ? size_t{0} : tot_it->second;
        const auto liv_it = allocated_before.find(status_after.resource_id);
        const auto liv_before = liv_it == allocated_before.end() ? size_t{0} : liv_it->second;
        memory_deltas.push_back({
            {"resource_id", status_after.resource_id},
            {"numa_node", status_after.numa_node},
            {"total_allocated_bytes_delta", static_cast<int64_t>(status_after.total_allocated_bytes) -
                                                static_cast<int64_t>(tot_before)},
            {"allocated_bytes", status_after.allocated_bytes},
            // Max simultaneous live bytes this query added on top of the pre-query baseline.
            // Signed because a query that frees more than it allocates can legitimately go
            // negative (though with a monotonic bump allocator the physical footprint doesn't
            // actually shrink — see total_allocated_bytes_delta for that).
            {"peak_mem_usage", query_peak_tracking
                                   ? static_cast<int64_t>(status_after.peak_allocated_bytes) -
                                         static_cast<int64_t>(liv_before)
                                   : int64_t{-1}},
        });
    }

    auto query_exec_info = nlohmann::json{
        {"label", _run_info ? _run_info->label : Hyrise::get().label},
        {"script_file", _run_info ? _run_info->script_file : Hyrise::get().recently_parsed_script_file},
        {"sql", get_sql_string()},
        {"duration", duration.count()},
        {"memory_deltas", memory_deltas},
    };

    if (batch_mode)
    {
        const auto &batch = *_run_info->batch;
        query_exec_info["batch_id"] = batch.batch_id;
        query_exec_info["exec_start_offset_ns"] =
            std::chrono::duration_cast<std::chrono::nanoseconds>(started - batch.start).count();
        query_exec_info["exec_end_offset_ns"] =
            std::chrono::duration_cast<std::chrono::nanoseconds>(done - batch.start).count();
    }

    // Per query segment access deltas
    if (Hyrise::get().track_access_delta() && !batch_mode) {
        post_execution_access_counters = collect_column_access_summary();

        // Build a map of pre-execution totals keyed by (table_name, column_name), then diff against
        // post-execution values. Columns present only after execution are treated as having a "before" total of 0.
        auto pre_totals =
            std::unordered_map<std::string, uint64_t>{};
        pre_totals.reserve(pre_execution_access_counters.size());
        for (const auto &entry : pre_execution_access_counters)
        {
            pre_totals[entry.table_name + "." + entry.column_name] = entry.total_accesses;
        }

        auto column_access_deltas = nlohmann::json::array();
        for (const auto &entry : post_execution_access_counters)
        {
            const auto key = entry.table_name + "." + entry.column_name;
            const auto before_it = pre_totals.find(key);
            const auto before_value = before_it == pre_totals.end() ? uint64_t{0} : before_it->second;
            const auto delta = static_cast<int64_t>(entry.total_accesses) - static_cast<int64_t>(before_value);
            column_access_deltas.push_back({
                {"table_name", entry.table_name},
                {"column_name", entry.column_name},
                {"access_delta", delta},
            });
        }
        query_exec_info["column_access_deltas"] = column_access_deltas;
    }

    // Per-operator deltas: only emitted when the corresponding console flag is on. Walks
    // the PQP and pulls the snapshot stashed on each operator's performance_data by
    // AbstractOperator::execute().
    if (AbstractOperator::track_per_operator_memory && _root_operator_task)
    {
        auto operator_memory_deltas = nlohmann::json::array();
        visit_pqp(_root_operator_task->get_operator(), [&](const auto &op)
                  {
            auto resources = nlohmann::json::array();
            for (const auto &[resource_id, delta] : op->performance_data->per_resource_allocation_delta)
            {
                resources.push_back({
                    {"resource_id", resource_id},
                    {"numa_node", delta.numa_node},
                    {"total_allocated_bytes_delta", delta.total_allocated_bytes_delta},
                    {"allocated_bytes", delta.allocated_bytes},
                    {"peak_mem_usage", delta.peak_mem_usage_delta},
                });
            }
            auto op_entry = nlohmann::json{
                {"operator_id", op->operator_id},
                {"name", std::string{op->name()}},
                {"walltime_ns", op->performance_data->walltime.count()},
                {"resources", resources},
            };
            // TableScan-only footprint hints: columns actually read + input/output row counts.
            // Sourced from data already stashed on performance_data during execute() (columns
            // snapshotted by collect_read_columns; input rows = left input's output_row_count),
            // so no extra tracking is needed. Emission is guarded by the outer
            // track_per_operator_memory branch, matching operator_memory_deltas itself.
            if (op->name() == "TableScan")
            {
                op_entry["columns"] = op->performance_data->left_read_columns;
                op_entry["input_row_count"] =
                    op->left_input() && op->left_input()->performance_data->has_output
                        ? op->left_input()->performance_data->output_row_count
                        : uint64_t{0};
                op_entry["output_row_count"] = op->performance_data->output_row_count;
                // Reference-vs-value nature of the input: flips the TableScan allocation regime
                // (base scan builds only `matches`; reference scan additionally builds
                // filtered_pos_lists + chunk_offsets_by_chunk_id).
                op_entry["is_reference_input"] =
                    static_cast<int>(op->performance_data->left_input_is_reference);
                // Predicate condition (Equals / Between* / Like / IsNull / ...): different impls
                // pick different allocation paths (dictionary fast path vs LIKE regex vs
                // expression evaluator that materializes O(input_rows) buffers).
                auto predicate_kind = std::string{"unknown"};
                if (const auto table_scan = std::dynamic_pointer_cast<const TableScan>(op))
                {
                    if (const auto predicate =
                            std::dynamic_pointer_cast<const AbstractPredicateExpression>(table_scan->predicate()))
                    {
                        auto oss = std::ostringstream{};
                        oss << predicate->predicate_condition;
                        predicate_kind = oss.str();
                    }
                }
                op_entry["predicate_kind"] = predicate_kind;
            }
            operator_memory_deltas.push_back(std::move(op_entry));
            return PQPVisitation::VisitInputs; });
        query_exec_info["operator_memory_deltas"] = operator_memory_deltas;
    }
    if (_column_use_tracker)
    {
        query_exec_info["column_use"] = _column_use_tracker->report(started, done);
        if (ColumnUseTracker::release_early)
        {
            query_exec_info["column_use"]["page_move_wait_after_execution_ns"] = page_move_wait.count();
        }
    }
    if (!_metrics->query_id)
    {
        _metrics->query_id = Hyrise::get().next_query_id();
    }
    std::ofstream query_exec_info_file("query_exec_info_" + std::to_string(*_metrics->query_id) + ".json");
    query_exec_info_file << query_exec_info.dump(2) << "\n";
    query_exec_info_file.close();

    // Get result table, if it was not a transaction statement
    if (!_is_transaction_statement())
    {
        // After execution, the root operator should be the only operator in OperatorState::ExecutedAndAvailable. All
        // other operators should be in OperatorState::ExecutedAndCleared.
        Assert(_root_operator_task && _root_operator_task->get_operator()->state() == OperatorState::ExecutedAndAvailable,
               "Expected root operator to be in OperatorState::ExecutedAndAvailable.");
        if constexpr (HYRISE_DEBUG)
        {
            for (const auto &task : tasks)
            {
                const auto operator_task = std::static_pointer_cast<OperatorTask>(task);
                if (operator_task == _root_operator_task)
                {
                    continue;
                }
                Assert(operator_task->get_operator()->state() == OperatorState::ExecutedAndCleared,
                       "Expected non-root operator to be in OperatorState::ExecutedAndCleared.");
            }
        }
        _result_table = _root_operator_task->get_operator()->get_output();
        _root_operator_task->get_operator()->clear_output();
    }

    if (!_result_table)
    {
        _query_has_output = false;
    }

    return {SQLPipelineStatus::Success, _result_table};
}

const std::shared_ptr<TransactionContext> &SQLPipelineStatement::transaction_context() const
{
    return _transaction_context;
}

const std::shared_ptr<SQLPipelineStatementMetrics> &SQLPipelineStatement::metrics() const
{
    return _metrics;
}

void SQLPipelineStatement::_precheck_ddl_operators(const std::shared_ptr<AbstractOperator> &pqp)
{
    const auto &storage_manager = Hyrise::get().storage_manager;

    /**
     * Only look at the root operator, because as of now DDL operators are always at the root.
     */

    switch (pqp->type())
    {
    case OperatorType::CreatePreparedPlan:
    {
        const auto create_prepared_plan = std::dynamic_pointer_cast<CreatePreparedPlan>(pqp);
        AssertInput(!storage_manager.has_prepared_plan(create_prepared_plan->prepared_plan_name()),
                    "Prepared Plan '" + create_prepared_plan->prepared_plan_name() + "' already exists.");
        break;
    }
    case OperatorType::CreateTable:
    {
        const auto create_table = std::dynamic_pointer_cast<CreateTable>(pqp);
        AssertInput(create_table->if_not_exists || !storage_manager.has_table(create_table->table_name),
                    "Table '" + create_table->table_name + "' already exists.");
        break;
    }
    case OperatorType::CreateView:
    {
        const auto create_view = std::dynamic_pointer_cast<CreateView>(pqp);
        AssertInput(create_view->if_not_exists() || !storage_manager.has_view(create_view->view_name()),
                    "View '" + create_view->view_name() + "' already exists.");
        break;
    }
    case OperatorType::DropTable:
    {
        const auto drop_table = std::dynamic_pointer_cast<DropTable>(pqp);
        AssertInput(drop_table->if_exists || storage_manager.has_table(drop_table->table_name),
                    "There is no table '" + drop_table->table_name + "'.");
        break;
    }
    case OperatorType::DropView:
    {
        const auto drop_view = std::dynamic_pointer_cast<DropView>(pqp);
        AssertInput(drop_view->if_exists || storage_manager.has_view(drop_view->view_name),
                    "There is no view '" + drop_view->view_name + "'.");
        break;
    }
    case OperatorType::Import:
    {
        const auto import = std::dynamic_pointer_cast<Import>(pqp);
        const auto file = std::ifstream{import->filename};
        AssertInput(file.good(), "There is no file '" + import->filename + "'.");
        break;
    }
    default:
        break;
    }
}

bool SQLPipelineStatement::_is_transaction_statement()
{
    return get_parsed_sql_statement()->getStatements().front()->isType(hsql::kStmtTransaction);
}

} // namespace hyrise
