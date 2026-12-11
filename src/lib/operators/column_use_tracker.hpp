#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "nlohmann/json_fwd.hpp"
#include "types.hpp"

namespace hyrise
{

class AbstractOperator;
class AbstractSegment;

/**
 * Tracks, for one query, two moments per base-table column:
 *   1. last read:  the last operator that reads the column's data has finished. From here on, no operator of this
 *                  query needs the column.
 *   2. unpinned:   the query no longer holds any of the column's segments. Operators hold base segments longer than
 *                  they read them: GetTable copies segment pointers into its output when it prunes columns, reference
 *                  segments downstream keep that output alive, and AggregateHash outputs its GROUP BY columns as
 *                  references. A copy of the column that was migrated away could only be freed from here on.
 *
 * The tracker reports both in query_exec_info ("column_use"). With release_early (stage 2 of the "free local memory
 * early" experiment), moment 1 also starts moving the column's pages to CXL memory. Moving pages keeps their
 * addresses, so moment 2 does not have to be waited for.
 *
 * attach() analyzes the PQP once before execution. It works out, for every operator output column, which base columns
 * it comes from (passed through by scans, joins, sorts, plain Projection columns, and GROUP BY columns; newly computed
 * otherwise), and from that the base columns each operator reads. Operators of correlated subqueries are never executed
 * themselves (they are copied per row), so their reads are charged to the operator that evaluates the subquery.
 * Operator types the analysis does not know are treated as reading all their input columns and passing all of them
 * through, so that a column is never reported as done while it is still read.
 *
 * Every executed operator calls on_operator_finished() and, after releasing its inputs, check_pins(). Counters are
 * atomic, so operators may finish concurrently. Single-query mode only; query batches are stage 3.
 */
class ColumnUseTracker : public std::enable_shared_from_this<ColumnUseTracker>
{
  public:
    // Turned on by the console's `setting track_column_use on`.
    inline static bool enabled{false};

    // Stage 2, `setting early_release on` (requires `enabled`): once a column's last reader has finished, the physical
    // pages of the column's pools move from node 0 (local DRAM) to node 1 (CXL) in the background, without changing
    // addresses (MigrationEngine::move_column_pages()). Only columns placed by the migration engine have pools.
    inline static bool release_early{false};

    // Analyzes the PQP rooted at `root` and attaches the tracker to every operator that executes as part of it.
    static std::shared_ptr<ColumnUseTracker> attach(const std::shared_ptr<AbstractOperator> &root);

    // Called by AbstractOperator::execute() right after the operator switched to ExecutedAndAvailable.
    void on_operator_finished(const AbstractOperator &op);

    // Called by AbstractOperator::execute() after the operator released its inputs, and once more when the query has
    // finished. Records the first moment at which a column whose readers are all done is no longer held by the query.
    void check_pins();

    // The "column_use" section of query_exec_info. Times are nanoseconds since `execution_start`.
    nlohmann::json report(std::chrono::steady_clock::time_point execution_start,
                          std::chrono::steady_clock::time_point execution_end) const;

  private:
    class Builder;

    struct OperatorEntry
    {
        const AbstractOperator *op{nullptr};
        size_t operator_id{0};
        std::string name;
        // Indices into _columns. `forwards` are plain Projection columns, which pass segments through without reading
        // them; they are reported only to compare against the reads observed at runtime.
        std::vector<uint32_t> reads;
        std::vector<uint32_t> forwards;
        bool has_correlated_subquery{false};
        std::atomic<int64_t> finished_ns{-1};
    };

    struct BaseColumn
    {
        std::string table_name;
        std::string column_name;
        ColumnID column_id{INVALID_COLUMN_ID};
        // Size of the column's segments when the query was planned.
        size_t bytes{0};
        // One entry per chunk of the stored table, with the segment's use count before the query started. The query
        // holds the column while any segment has more owners than that.
        std::vector<std::weak_ptr<const AbstractSegment>> segments;
        std::vector<long> baseline_use_counts;
        bool pinned_before_query{false};
        bool in_result{false};
        uint32_t readers{0};
        std::atomic<uint32_t> remaining_readers{0};
        std::atomic<int64_t> last_read_end_ns{-1};
        std::atomic<const OperatorEntry *> last_reader{nullptr};
        std::atomic<int64_t> unpinned_ns{-1};
        // Early release. Written by the background mover; read after SQLPipelineStatement waited for all moves.
        int64_t move_queued_ns{-1};
        int move_status{-1}; // MigrationEngine::PageMoveStatus, -1 if no move was queued
        size_t moved_bytes{0};
        int64_t move_start_ns{-1};
        int64_t move_end_ns{-1};
        size_t greedy_local_limit_after_move{0};
    };

    ColumnUseTracker() = default;

    bool _is_pinned(const BaseColumn &column) const;
    void _queue_move(uint32_t column_index);

    std::vector<std::unique_ptr<BaseColumn>> _columns;
    // Built before execution and only read afterwards, so concurrent lookups need no lock.
    std::unordered_map<const AbstractOperator *, std::unique_ptr<OperatorEntry>> _operators;
    std::vector<const OperatorEntry *> _operator_order;
};

} // namespace hyrise
