#include "column_use_tracker.hpp"

#include <algorithm>
#include <chrono>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "nlohmann/json.hpp"

#include "expression/abstract_expression.hpp"
#include "expression/expression_utils.hpp"
#include "expression/pqp_column_expression.hpp"
#include "expression/pqp_subquery_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "hyrise.hpp"
#include "operators/abstract_aggregate_operator.hpp"
#include "operators/abstract_join_operator.hpp"
#include "operators/abstract_operator.hpp"
#include "operators/alias_operator.hpp"
#include "operators/get_table.hpp"
#include "operators/limit.hpp"
#include "operators/operator_join_predicate.hpp"
#include "operators/projection.hpp"
#include "operators/sort.hpp"
#include "operators/table_scan.hpp"
#include "storage/abstract_segment.hpp"
#include "storage/chunk.hpp"
#include "storage/migration.hpp"
#include "storage/table.hpp"

namespace hyrise
{

namespace
{

int64_t now_ns()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

} // namespace

/**
 * Walks the PQP once before execution. For every operator it works out where its output columns come from (Origins)
 * and which base columns it reads, then turns the result into the tracker's counters.
 */
class ColumnUseTracker::Builder
{
  public:
    explicit Builder(const std::shared_ptr<ColumnUseTracker> &tracker) : _tracker{tracker} {}

    // Records the reads of `op` and everything below it, including subqueries. With `charge_to` == nullptr, `op` gets
    // its own entry and the tracker is attached to it. Otherwise `op` is part of a correlated subquery and its reads are
    // added to `charge_to`, the operator that evaluates the subquery.
    void track(const std::shared_ptr<const AbstractOperator> &op, OperatorEntry *charge_to);

    // Fills the tracker's per-operator read lists and per-column counters.
    void finish(const std::shared_ptr<const AbstractOperator> &root);

  private:
    // Base columns (indices into _tracker->_columns) that one output column comes from. Empty for computed columns.
    using ColumnOrigin = std::vector<uint32_t>;

    struct Origins
    {
        std::vector<ColumnOrigin> columns;
        // Set for operators whose output layout the analysis does not know. Every column then maps to `all`.
        bool opaque{false};
        // Union of all columns' origins.
        ColumnOrigin all;
    };

    const Origins &_origins(const std::shared_ptr<const AbstractOperator> &op);
    Origins _compute_origins(const AbstractOperator &op);
    static const ColumnOrigin &_column_origin(const Origins &origins, ColumnID column_id);
    static void _merge(ColumnOrigin &target, const ColumnOrigin &source);
    uint32_t _base_column(const Table &table, const std::string &table_name, ColumnID column_id);

    void _add_read(OperatorEntry *target, const std::shared_ptr<const AbstractOperator> &input, ColumnID column_id);
    void _add_reads_in_expression(OperatorEntry *target, const std::shared_ptr<const AbstractOperator> &input,
                                  const std::shared_ptr<AbstractExpression> &expression);
    void _add_all_reads(OperatorEntry *target, const std::shared_ptr<const AbstractOperator> &input);
    void _track_subqueries(const AbstractOperator &op, OperatorEntry *target, OperatorEntry *charge_to);

    std::shared_ptr<ColumnUseTracker> _tracker;
    std::unordered_map<const AbstractOperator *, Origins> _origins_by_operator;
    std::set<std::pair<const AbstractOperator *, const OperatorEntry *>> _visited;
    std::map<std::pair<std::string, ColumnID>, uint32_t> _base_column_ids;
    std::map<OperatorEntry *, std::set<uint32_t>> _reads;
    std::map<OperatorEntry *, std::set<uint32_t>> _forwards;
};

void ColumnUseTracker::Builder::track(const std::shared_ptr<const AbstractOperator> &op, OperatorEntry *charge_to)
{
    if (!op || !_visited.emplace(op.get(), charge_to).second)
    {
        return;
    }

    auto *target = charge_to;
    if (!target)
    {
        auto entry = std::make_unique<OperatorEntry>();
        entry->op = op.get();
        entry->operator_id = op->operator_id;
        entry->name = op->name();
        target = entry.get();
        _tracker->_operator_order.push_back(target);
        _tracker->_operators.emplace(op.get(), std::move(entry));
        // Operators are only handed out as const by their consumers; the plan itself is mutable.
        std::const_pointer_cast<AbstractOperator>(op)->column_use_tracker = _tracker;
    }

    const auto left = op->left_input();
    const auto right = op->right_input();

    switch (op->type())
    {
    case OperatorType::TableScan:
        _add_reads_in_expression(target, left, static_cast<const TableScan &>(*op).predicate());
        break;
    case OperatorType::JoinHash:
    case OperatorType::JoinSortMerge:
    case OperatorType::JoinNestedLoop:
    case OperatorType::JoinIndex:
    case OperatorType::JoinVerification:
    {
        const auto &join = static_cast<const AbstractJoinOperator &>(*op);
        const auto add_predicate = [&](const OperatorJoinPredicate &predicate)
        {
            _add_read(target, left, predicate.column_ids.first);
            _add_read(target, right, predicate.column_ids.second);
        };
        add_predicate(join.primary_predicate());
        for (const auto &secondary_predicate : join.secondary_predicates())
        {
            add_predicate(secondary_predicate);
        }
        break;
    }
    case OperatorType::Aggregate:
    {
        const auto &aggregate = static_cast<const AbstractAggregateOperator &>(*op);
        for (const auto column_id : aggregate.groupby_column_ids())
        {
            _add_read(target, left, column_id);
        }
        for (const auto &aggregate_expression : aggregate.aggregates())
        {
            if (aggregate_expression->argument())
            {
                _add_reads_in_expression(target, left, aggregate_expression->argument());
            }
        }
        break;
    }
    case OperatorType::Projection:
        for (const auto &expression : static_cast<const Projection &>(*op).expressions)
        {
            if (const auto column = std::dynamic_pointer_cast<PQPColumnExpression>(expression))
            {
                // A plain column is passed through without reading its data (see Projection::_on_execute).
                if (left && column->column_id != INVALID_COLUMN_ID)
                {
                    const auto &origin = _column_origin(_origins(left), column->column_id);
                    _forwards[target].insert(origin.begin(), origin.end());
                }
            }
            else
            {
                _add_reads_in_expression(target, left, expression);
            }
        }
        break;
    case OperatorType::Sort:
        for (const auto &sort_definition : static_cast<const Sort &>(*op).sort_definitions())
        {
            _add_read(target, left, sort_definition.column);
        }
        break;
    case OperatorType::GetTable:
    case OperatorType::Validate:
    case OperatorType::Limit:
    case OperatorType::Alias:
    case OperatorType::UnionAll:
    case OperatorType::UnionPositions:
    case OperatorType::Product:
    case OperatorType::TableWrapper:
        // These hold, filter by MVCC, or rearrange segments and positions without reading column data. A Limit whose
        // row count comes from a subquery is handled in _track_subqueries().
        break;
    default:
        // Unknown to the analysis (e.g., IndexScan, Difference): assume every input column is read.
        _add_all_reads(target, left);
        _add_all_reads(target, right);
        break;
    }

    _track_subqueries(*op, target, charge_to);

    track(left, charge_to);
    track(right, charge_to);
}

void ColumnUseTracker::Builder::_track_subqueries(const AbstractOperator &op, OperatorEntry *target,
                                                  OperatorEntry *charge_to)
{
    // Operators that can evaluate subqueries in their expressions (see AbstractOperator's class comment).
    auto expressions = std::vector<std::shared_ptr<AbstractExpression>>{};
    switch (op.type())
    {
    case OperatorType::TableScan:
        expressions.push_back(static_cast<const TableScan &>(op).predicate());
        break;
    case OperatorType::Projection:
        expressions = static_cast<const Projection &>(op).expressions;
        break;
    case OperatorType::Limit:
        expressions.push_back(static_cast<const Limit &>(op).row_count_expression());
        break;
    default:
        break;
    }

    const auto left = op.left_input();
    const auto add_subquery_result_reads = [&](const std::shared_ptr<const AbstractOperator> &subquery)
    {
        // The operator reads the subquery's result.
        const auto &result = _origins(subquery).all;
        _reads[target].insert(result.begin(), result.end());
    };

    for (auto &expression : expressions)
    {
        if (!expression)
        {
            continue;
        }
        visit_expression(expression, [&](const auto &sub_expression)
                         {
            const auto subquery = std::dynamic_pointer_cast<PQPSubqueryExpression>(sub_expression);
            if (!subquery)
            {
                return ExpressionVisitation::VisitArguments;
            }
            // Correlation parameters are read from this operator's input.
            for (const auto &[parameter_id, column_id] : subquery->parameters)
            {
                _add_read(target, left, column_id);
            }
            if (subquery->is_correlated())
            {
                // The ExpressionEvaluator runs a fresh copy of the subquery plan for each row and never this plan
                // itself, so the subquery's reads happen while this operator runs.
                target->has_correlated_subquery = true;
                track(subquery->pqp, target);
            }
            else
            {
                // Uncorrelated subqueries are scheduled as tasks of their own (OperatorTask::make_tasks_from_operator).
                track(subquery->pqp, charge_to);
            }
            add_subquery_result_reads(subquery->pqp);
            return ExpressionVisitation::DoNotVisitArguments; });
    }

    // Any other operator type with uncorrelated subqueries. Already visited ones are skipped by track().
    for (const auto &subquery : op.uncorrelated_subqueries())
    {
        track(subquery, charge_to);
        add_subquery_result_reads(subquery);
    }
}

void ColumnUseTracker::Builder::finish(const std::shared_ptr<const AbstractOperator> &root)
{
    for (const auto &[entry, column_indices] : _reads)
    {
        entry->reads.assign(column_indices.begin(), column_indices.end());
        for (const auto column_index : column_indices)
        {
            auto &column = *_tracker->_columns[column_index];
            ++column.readers;
            column.remaining_readers.fetch_add(1, std::memory_order_relaxed);
        }
    }
    for (const auto &[entry, column_indices] : _forwards)
    {
        entry->forwards.assign(column_indices.begin(), column_indices.end());
    }
    // Columns the result table still refers to (and that whoever consumes the result reads).
    for (const auto column_index : _origins(root).all)
    {
        _tracker->_columns[column_index]->in_result = true;
    }
}

void ColumnUseTracker::Builder::_add_read(OperatorEntry *target, const std::shared_ptr<const AbstractOperator> &input,
                                          const ColumnID column_id)
{
    // COUNT(*) is a column expression with INVALID_COLUMN_ID; it addresses no column.
    if (!input || column_id == INVALID_COLUMN_ID)
    {
        return;
    }
    const auto &origin = _column_origin(_origins(input), column_id);
    _reads[target].insert(origin.begin(), origin.end());
}

void ColumnUseTracker::Builder::_add_reads_in_expression(OperatorEntry *target,
                                                         const std::shared_ptr<const AbstractOperator> &input,
                                                         const std::shared_ptr<AbstractExpression> &expression)
{
    if (!expression)
    {
        return;
    }
    // visit_expression() takes a mutable reference to the root.
    auto root = expression;
    visit_expression(root, [&](const auto &sub_expression)
                     {
        if (const auto column = std::dynamic_pointer_cast<PQPColumnExpression>(sub_expression))
        {
            _add_read(target, input, column->column_id);
        }
        // Columns inside a subquery belong to the subquery's own plan (see _track_subqueries()).
        return std::dynamic_pointer_cast<PQPSubqueryExpression>(sub_expression) ? ExpressionVisitation::DoNotVisitArguments
                                                                                : ExpressionVisitation::VisitArguments; });
}

void ColumnUseTracker::Builder::_add_all_reads(OperatorEntry *target,
                                               const std::shared_ptr<const AbstractOperator> &input)
{
    if (!input)
    {
        return;
    }
    const auto &all = _origins(input).all;
    _reads[target].insert(all.begin(), all.end());
}

const ColumnUseTracker::Builder::Origins &ColumnUseTracker::Builder::_origins(
    const std::shared_ptr<const AbstractOperator> &op)
{
    static const auto no_origins = Origins{};
    if (!op)
    {
        return no_origins;
    }
    if (const auto iter = _origins_by_operator.find(op.get()); iter != _origins_by_operator.end())
    {
        return iter->second;
    }

    auto origins = _compute_origins(*op);
    if (!origins.opaque)
    {
        for (const auto &column_origin : origins.columns)
        {
            _merge(origins.all, column_origin);
        }
    }
    // unordered_map is node-based: references to other entries stay valid while this one is inserted.
    return _origins_by_operator.emplace(op.get(), std::move(origins)).first->second;
}

ColumnUseTracker::Builder::Origins ColumnUseTracker::Builder::_compute_origins(const AbstractOperator &op)
{
    auto origins = Origins{};

    const auto make_opaque = [&](const Origins &left, const Origins &right)
    {
        origins.columns.clear();
        origins.opaque = true;
        _merge(origins.all, left.all);
        _merge(origins.all, right.all);
    };

    // Joins and products output the left input's columns followed by the right input's.
    const auto concatenate = [&](const Origins &left, const Origins &right)
    {
        if (left.opaque || right.opaque)
        {
            make_opaque(left, right);
            return;
        }
        origins.columns = left.columns;
        origins.columns.insert(origins.columns.end(), right.columns.begin(), right.columns.end());
    };

    switch (op.type())
    {
    case OperatorType::GetTable:
    {
        const auto &get_table = static_cast<const GetTable &>(op);
        const auto &table_name = get_table.table_name();
        if (!Hyrise::get().storage_manager.has_table(table_name))
        {
            // E.g., meta tables. Not base data that could be migrated.
            origins.opaque = true;
            break;
        }
        const auto table = Hyrise::get().storage_manager.get_table(table_name);
        const auto &pruned_column_ids = get_table.pruned_column_ids();
        const auto column_count = table->column_count();
        for (auto column_id = ColumnID{0}; column_id < column_count; ++column_id)
        {
            if (std::find(pruned_column_ids.begin(), pruned_column_ids.end(), column_id) != pruned_column_ids.end())
            {
                continue;
            }
            origins.columns.push_back({_base_column(*table, table_name, column_id)});
        }
        break;
    }
    case OperatorType::TableScan:
    case OperatorType::IndexScan:
    case OperatorType::Validate:
    case OperatorType::Limit:
    case OperatorType::Sort:
    case OperatorType::Difference:
        // Same columns as the (left) input. Sort only copies the data if forced to; assuming pass-through is safe.
        origins = _origins(op.left_input());
        break;
    case OperatorType::Alias:
    {
        const auto &input = _origins(op.left_input());
        for (const auto column_id : static_cast<const AliasOperator &>(op).column_ids())
        {
            origins.columns.push_back(_column_origin(input, column_id));
        }
        break;
    }
    case OperatorType::Projection:
    {
        const auto &input = _origins(op.left_input());
        for (const auto &expression : static_cast<const Projection &>(op).expressions)
        {
            const auto column = std::dynamic_pointer_cast<PQPColumnExpression>(expression);
            origins.columns.push_back(column && column->column_id != INVALID_COLUMN_ID
                                          ? _column_origin(input, column->column_id)
                                          : ColumnOrigin{});
        }
        break;
    }
    case OperatorType::Aggregate:
    {
        // GROUP BY columns come first and are output as references to the input (see AggregateHash and AggregateSort),
        // followed by the aggregates. Aggregates are newly computed, except ANY(column): the optimizer uses it for
        // columns that it removed from the GROUP BY because they depend on the remaining ones (e.g., TPC-H Q10, Q18),
        // and AggregateHash outputs those as references to the input as well.
        const auto &aggregate = static_cast<const AbstractAggregateOperator &>(op);
        const auto &input = _origins(op.left_input());
        for (const auto column_id : aggregate.groupby_column_ids())
        {
            origins.columns.push_back(_column_origin(input, column_id));
        }
        for (const auto &aggregate_expression : aggregate.aggregates())
        {
            const auto column = std::dynamic_pointer_cast<PQPColumnExpression>(aggregate_expression->argument());
            const auto passes_through = aggregate_expression->window_function == WindowFunction::Any && column &&
                                        column->column_id != INVALID_COLUMN_ID;
            origins.columns.push_back(passes_through ? _column_origin(input, column->column_id) : ColumnOrigin{});
        }
        break;
    }
    case OperatorType::JoinHash:
    case OperatorType::JoinSortMerge:
    case OperatorType::JoinNestedLoop:
    case OperatorType::JoinIndex:
    case OperatorType::JoinVerification:
        if (is_semi_or_anti_join(static_cast<const AbstractJoinOperator &>(op).mode()))
        {
            origins = _origins(op.left_input());
        }
        else
        {
            concatenate(_origins(op.left_input()), _origins(op.right_input()));
        }
        break;
    case OperatorType::Product:
        concatenate(_origins(op.left_input()), _origins(op.right_input()));
        break;
    case OperatorType::UnionAll:
    case OperatorType::UnionPositions:
    {
        // Column i of the output holds rows of column i of either input.
        const auto &left = _origins(op.left_input());
        const auto &right = _origins(op.right_input());
        if (left.opaque || right.opaque || left.columns.size() != right.columns.size())
        {
            make_opaque(left, right);
            break;
        }
        origins.columns = left.columns;
        for (auto column_index = size_t{0}; column_index < right.columns.size(); ++column_index)
        {
            _merge(origins.columns[column_index], right.columns[column_index]);
        }
        break;
    }
    case OperatorType::TableWrapper:
        // Wraps a table that is not one of the stored tables.
        origins.opaque = true;
        break;
    default:
        // Unknown output layout: every output column might come from any input column.
        make_opaque(_origins(op.left_input()), _origins(op.right_input()));
        break;
    }

    return origins;
}

const ColumnUseTracker::Builder::ColumnOrigin &ColumnUseTracker::Builder::_column_origin(const Origins &origins,
                                                                                        const ColumnID column_id)
{
    if (origins.opaque || column_id >= origins.columns.size())
    {
        return origins.all;
    }
    return origins.columns[column_id];
}

void ColumnUseTracker::Builder::_merge(ColumnOrigin &target, const ColumnOrigin &source)
{
    target.insert(target.end(), source.begin(), source.end());
    std::sort(target.begin(), target.end());
    target.erase(std::unique(target.begin(), target.end()), target.end());
}

uint32_t ColumnUseTracker::Builder::_base_column(const Table &table, const std::string &table_name,
                                                 const ColumnID column_id)
{
    const auto key = std::make_pair(table_name, column_id);
    if (const auto iter = _base_column_ids.find(key); iter != _base_column_ids.end())
    {
        return iter->second;
    }

    auto column = std::make_unique<BaseColumn>();
    column->table_name = table_name;
    column->column_name = table.column_name(column_id);
    column->column_id = column_id;

    const auto chunk_count = table.chunk_count();
    column->segments.resize(chunk_count);
    column->baseline_use_counts.resize(chunk_count, 0);
    for (auto chunk_id = ChunkID{0}; chunk_id < chunk_count; ++chunk_id)
    {
        const auto chunk = table.get_chunk(chunk_id);
        if (!chunk)
        {
            continue;
        }
        {
            const auto segment = chunk->get_segment(column_id);
            // Full, like the migration engine when it sizes a column's pool. Computed before execution starts, so it
            // does not count towards the query's duration.
            column->bytes += segment->memory_usage(MemoryUsageCalculationMode::Full);
            column->segments[chunk_id] = segment;
        }
        // Take the segment's use count only after our own temporary reference is gone.
        const auto use_count = column->segments[chunk_id].use_count();
        column->baseline_use_counts[chunk_id] = use_count;
        // Normally only the stored chunk owns the segment. More owners mean something outside this query (e.g., a
        // previous query's result or a cached plan) still holds it.
        column->pinned_before_query = column->pinned_before_query || use_count > 1;
    }

    const auto column_index = static_cast<uint32_t>(_tracker->_columns.size());
    _tracker->_columns.push_back(std::move(column));
    _base_column_ids.emplace(key, column_index);
    return column_index;
}

std::shared_ptr<ColumnUseTracker> ColumnUseTracker::attach(const std::shared_ptr<AbstractOperator> &root)
{
    auto tracker = std::shared_ptr<ColumnUseTracker>(new ColumnUseTracker{});
    auto builder = Builder{tracker};
    builder.track(root, nullptr);
    builder.finish(root);
    return tracker;
}

void ColumnUseTracker::on_operator_finished(const AbstractOperator &op)
{
    const auto entry_iter = _operators.find(&op);
    if (entry_iter == _operators.end())
    {
        return;
    }
    auto &entry = *entry_iter->second;
    const auto now = now_ns();
    entry.finished_ns.store(now, std::memory_order_relaxed);
    for (const auto column_index : entry.reads)
    {
        auto &column = *_columns[column_index];
        if (column.remaining_readers.fetch_sub(1, std::memory_order_acq_rel) == 1)
        {
            column.last_reader.store(&entry, std::memory_order_relaxed);
            column.last_read_end_ns.store(now, std::memory_order_release);
            if (release_early)
            {
                _queue_move(column_index);
            }
        }
    }
}

void ColumnUseTracker::_queue_move(const uint32_t column_index)
{
    auto &column = *_columns[column_index];
    // Only the thread that brought the counter to zero gets here, so the column is queued at most once.
    column.move_queued_ns = now_ns();
    // Node 0 is local DRAM and node 1 CXL memory throughout the code base (see MemManager). The migration engine knows
    // columns by name only, which is unique in TPC-H and TPC-DS. Columns already on node 1 are reported as AlreadyThere.
    Hyrise::get().migration_engine->enqueue_page_move(
        column.column_name, 1,
        [tracker = shared_from_this(), column_index](const MigrationEngine::PageMoveResult &result)
        {
            auto &moved_column = *tracker->_columns[column_index];
            moved_column.move_status = static_cast<int>(result.status);
            moved_column.moved_bytes = result.bytes;
            moved_column.move_start_ns = result.start_ns;
            moved_column.move_end_ns = result.end_ns;
            moved_column.greedy_local_limit_after_move = result.greedy_local_limit_after;
        });
}

bool ColumnUseTracker::_is_pinned(const BaseColumn &column) const
{
    const auto chunk_count = column.segments.size();
    for (auto chunk_index = size_t{0}; chunk_index < chunk_count; ++chunk_index)
    {
        if (column.segments[chunk_index].use_count() > column.baseline_use_counts[chunk_index])
        {
            return true;
        }
    }
    return false;
}

void ColumnUseTracker::check_pins()
{
    for (const auto &column : _columns)
    {
        if (column->remaining_readers.load(std::memory_order_acquire) != 0 ||
            column->unpinned_ns.load(std::memory_order_relaxed) >= 0)
        {
            continue;
        }
        // The last reader decrements the counter before it stores the time; wait until both are visible.
        if (column->readers > 0 && column->last_read_end_ns.load(std::memory_order_acquire) < 0)
        {
            continue;
        }
        if (_is_pinned(*column))
        {
            continue;
        }
        auto expected = int64_t{-1};
        column->unpinned_ns.compare_exchange_strong(expected, now_ns(), std::memory_order_relaxed);
    }
}

nlohmann::json ColumnUseTracker::report(const std::chrono::steady_clock::time_point execution_start,
                                        const std::chrono::steady_clock::time_point execution_end) const
{
    const auto start_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(execution_start.time_since_epoch()).count();
    const auto offset = [&](const int64_t time_ns)
    {
        return time_ns < 0 ? nlohmann::json(nullptr) : nlohmann::json(time_ns - start_ns);
    };
    const auto names = [&](const std::vector<uint32_t> &column_indices)
    {
        auto result = std::vector<std::string>{};
        for (const auto column_index : column_indices)
        {
            result.push_back(_columns[column_index]->table_name + "." + _columns[column_index]->column_name);
        }
        return result;
    };

    auto columns = nlohmann::json::array();
    for (const auto &column : _columns)
    {
        const auto *last_reader = column->last_reader.load(std::memory_order_relaxed);
        const auto last_read_end = column->last_read_end_ns.load(std::memory_order_relaxed);
        const auto unpinned = column->unpinned_ns.load(std::memory_order_relaxed);
        auto column_json = nlohmann::json{
            {"table", column->table_name},
            {"column", column->column_name},
            {"bytes", column->bytes},
            {"readers", column->readers},
            {"last_reader", last_reader ? nlohmann::json(last_reader->name + "#" +
                                                         std::to_string(last_reader->operator_id))
                                        : nlohmann::json(nullptr)},
            {"last_read_end_ns", offset(last_read_end)},
            {"unpinned_ns", offset(unpinned)},
            // How long the query kept holding the column's segments after its last read. null if it still holds
            // them at the end of execution (see pinned_at_end) or if no operator read the column.
            {"held_after_last_read_ns",
             last_read_end >= 0 && unpinned >= 0 ? nlohmann::json(unpinned - last_read_end) : nlohmann::json(nullptr)},
            {"pinned_at_end", unpinned < 0},
            {"in_result", column->in_result},
            {"pinned_before_query", column->pinned_before_query},
        };
        if (column->move_queued_ns >= 0)
        {
            static const auto status_names =
                std::map<int, std::string>{{static_cast<int>(MigrationEngine::PageMoveStatus::Moved), "moved"},
                                           {static_cast<int>(MigrationEngine::PageMoveStatus::NotMigrated), "not_migrated"},
                                           {static_cast<int>(MigrationEngine::PageMoveStatus::AlreadyThere), "already_there"},
                                           {static_cast<int>(MigrationEngine::PageMoveStatus::Failed), "failed"}};
            const auto status = status_names.find(column->move_status);
            column_json["move"] = {
                {"status", status != status_names.end() ? status->second : "unfinished"},
                {"bytes", column->moved_bytes},
                {"queued_ns", offset(column->move_queued_ns)},
                {"start_ns", offset(column->move_start_ns)},
                {"end_ns", offset(column->move_end_ns)},
                {"greedy_local_limit_after", column->greedy_local_limit_after_move},
            };
        }
        columns.push_back(std::move(column_json));
    }

    auto operators = nlohmann::json::array();
    for (const auto *entry : _operator_order)
    {
        auto operator_json = nlohmann::json{
            {"operator_id", entry->operator_id},
            {"name", entry->name},
            {"finished_ns", offset(entry->finished_ns.load(std::memory_order_relaxed))},
            {"reads", names(entry->reads)},
        };
        if (!entry->forwards.empty())
        {
            operator_json["forwards"] = names(entry->forwards);
        }
        if (entry->has_correlated_subquery)
        {
            operator_json["has_correlated_subquery"] = true;
        }
        if (AbstractOperator::track_per_operator_memory && entry->op->performance_data)
        {
            // Column names collect_read_columns() resolved at runtime, to check this analysis against. Only valid
            // while the plan is alive, which is the case when SQLPipelineStatement writes the report.
            auto observed = std::set<std::string>{entry->op->performance_data->left_read_columns.begin(),
                                                  entry->op->performance_data->left_read_columns.end()};
            observed.insert(entry->op->performance_data->right_read_columns.begin(),
                            entry->op->performance_data->right_read_columns.end());
            operator_json["observed_reads"] = observed;
        }
        operators.push_back(std::move(operator_json));
    }

    return {
        {"execution_end_ns", std::chrono::duration_cast<std::chrono::nanoseconds>(execution_end - execution_start).count()},
        {"columns", columns},
        {"operators", operators},
    };
}

} // namespace hyrise
