#include "storage/migration.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <deque>
#include <map>
#include <mutex>
#include <thread>
#include <vector>

namespace hyrise
{

bool MigrationEngine::print_migration_stats = false;
size_t MigrationEngine::migration_threads = 0;
MigrationEngine::MigrationMethod MigrationEngine::migration_method = MigrationEngine::MigrationMethod::Copy;
// The standalone benchmark of HANDOFF §18.3 (node 0 -> 1, dev machine) reached ~13 GB/s with 8 threads, the most it
// tried.
size_t MigrationEngine::page_move_threads = 8;

namespace
{
// Empirically, 16 threads already saturates the CXL copy bandwidth (~18 GB/s practical peak).
constexpr size_t DEFAULT_MAX_MIGRATION_THREADS = 16;

// Marks the current thread as one that handles a full pool itself (see NumaMonotonicResource::expect_exhaustion)
// for as long as the guard lives.
class ExpectPoolExhaustion
{
  public:
    ExpectPoolExhaustion() : _previous(NumaMonotonicResource::expect_exhaustion)
    {
        NumaMonotonicResource::expect_exhaustion = true;
    }
    ~ExpectPoolExhaustion()
    {
        NumaMonotonicResource::expect_exhaustion = _previous;
    }
    ExpectPoolExhaustion(const ExpectPoolExhaustion &) = delete;
    ExpectPoolExhaustion &operator=(const ExpectPoolExhaustion &) = delete;

  private:
    bool _previous;
};

size_t resolve_thread_count(size_t work_items, size_t configured)
{
    if (work_items == 0)
    {
        return 0;
    }
    auto thread_count = configured;
    if (thread_count == 0)
    {
        thread_count = std::min(static_cast<size_t>(std::max(1u, std::thread::hardware_concurrency())),
                                DEFAULT_MAX_MIGRATION_THREADS);
    }
    return std::min(thread_count, work_items);
}
} // namespace

void MigrationEngine::migrate_segment(std::shared_ptr<Chunk> &chunk_ptr, std::shared_ptr<AbstractSegment> &segment_ptr, ColumnID column_id, std::shared_ptr<NumaMonotonicResource> &memory_resource)
{
    if (std::dynamic_pointer_cast<AbstractEncodedSegment>(segment_ptr))
    {
        // Dictionary Segment
        switch (segment_ptr->data_type())
        {
        case DataType::Int:
            migrate_numerical_dictionary_segment<int32_t>(chunk_ptr, segment_ptr, column_id, memory_resource);
            break;
        case DataType::Long:
            migrate_numerical_dictionary_segment<int64_t>(chunk_ptr, segment_ptr, column_id, memory_resource);
            break;
        case DataType::Float:
            migrate_numerical_dictionary_segment<float>(chunk_ptr, segment_ptr, column_id, memory_resource);
            break;
        case DataType::Double:
            migrate_numerical_dictionary_segment<double>(chunk_ptr, segment_ptr, column_id, memory_resource);
            break;
        case DataType::String:
            migrate_string_dictionary_segment(chunk_ptr, segment_ptr, column_id, memory_resource);
            break;
        default:
            Fail("Unsupported data type for dictionary segment migration");
        }
    }
    else if (std::dynamic_pointer_cast<BaseValueSegment>(segment_ptr))
    {
        // Value Segment
        switch (segment_ptr->data_type())
        {
        case DataType::Int:
            migrate_numerical_value_segment<int32_t>(chunk_ptr, segment_ptr, column_id, memory_resource);
            break;
        case DataType::Long:
            migrate_numerical_value_segment<int64_t>(chunk_ptr, segment_ptr, column_id, memory_resource);
            break;
        case DataType::Float:
            migrate_numerical_value_segment<float>(chunk_ptr, segment_ptr, column_id, memory_resource);
            break;
        case DataType::Double:
            migrate_numerical_value_segment<double>(chunk_ptr, segment_ptr, column_id, memory_resource);
            break;
        default:
            Fail("Unsupported data type for value segment migration");
        }
    }
    else
    {
        Fail("Unsupported segment type for migration");
    }
}

std::vector<ChunkID> MigrationEngine::migrate_chunks(std::shared_ptr<Table> &table, ColumnID column_id,
                                                    const std::vector<ChunkID> &chunk_ids,
                                                    std::shared_ptr<NumaMonotonicResource> &memory_resource)
{
    auto failed_chunk_ids = std::vector<ChunkID>{};
    const auto thread_count = resolve_thread_count(chunk_ids.size(), migration_threads);
    if (thread_count == 0)
    {
        return failed_chunk_ids;
    }

    // Chunks are handed out dynamically because segments differ wildly in size (a string dictionary
    // costs far more to copy than a fixed-width one), so a static split would leave threads idle.
    auto next_index = std::atomic<size_t>{0};
    auto failed_mutex = std::mutex{};

    const auto worker = [&] {
        // A full pool is handled below (the caller retries the segment in another pool), so skip the failure report.
        const auto expect_exhaustion = ExpectPoolExhaustion{};
        for (;;)
        {
            const auto index = next_index.fetch_add(1, std::memory_order_relaxed);
            if (index >= chunk_ids.size())
            {
                return;
            }
            const auto chunk_id = chunk_ids[index];

            auto chunk_ptr = table->get_chunk(chunk_id);
            auto segment_ptr = chunk_ptr->get_segment(column_id);
            try
            {
                migrate_segment(chunk_ptr, segment_ptr, column_id, memory_resource);
            }
            catch (const std::bad_alloc &)
            {
                // The pool ran out. The segment is untouched (Chunk::replace_segment is the last
                // step and is atomic), so the caller can retry it against a fresh pool. Whatever
                // this thread already bumped off the exhausted pool is lost, exactly as in the
                // former serial implementation.
                auto lock = std::lock_guard<std::mutex>{failed_mutex};
                failed_chunk_ids.push_back(chunk_id);
            }
        }
    };

    auto threads = std::vector<std::thread>{};
    threads.reserve(thread_count - 1);
    for (auto thread_id = size_t{1}; thread_id < thread_count; ++thread_id)
    {
        threads.emplace_back(worker);
    }
    worker(); // The calling thread pulls its share too.
    for (auto &thread : threads)
    {
        thread.join();
    }

    // Threads finish out of order; keep retries in chunk order so behaviour stays reproducible.
    std::sort(failed_chunk_ids.begin(), failed_chunk_ids.end());
    return failed_chunk_ids;
}

std::deque<size_t> MigrationEngine::migrate_chunks_to_new_pools(std::shared_ptr<Table> &table, ColumnID column_id,
                                                                std::vector<ChunkID> chunk_ids,
                                                                const std::vector<size_t> &segment_sizes,
                                                                int numa_node_id)
{
    auto pending_bytes = size_t{0};
    for (const auto chunk_id : chunk_ids)
    {
        pending_bytes += segment_sizes[chunk_id];
    }

    // Size the pool to the segments, without headroom: a migrated segment takes the space memory_usage reported
    // (within 0.1% for columns over 50 MiB), and allocate_on_numa_node rounds the pool up to a whole page. A pool that
    // still runs out is followed by another one for the segments that did not fit.
    auto pool_size = pending_bytes;
    auto pools = std::deque<size_t>{};

    std::sort(chunk_ids.begin(), chunk_ids.end()); // migrate_chunks returns sorted failures; binary_search below
    while (!chunk_ids.empty())
    {
        // prefault=true: this pool is sized to the segments that are about to fill it, so faulting it
        // in up front (in parallel) is strictly better than paying per-page faults inside the copy.
        const auto pool_id = _pool_manager.create_pool(pool_size, numa_node_id, false, true);
        auto memory_resource = _pool_manager.get_pool(pool_id);

        const auto failed_chunk_ids = migrate_chunks(table, column_id, chunk_ids, memory_resource);

        const auto segments_migrated_to_pool = chunk_ids.size() - failed_chunk_ids.size();
        for (const auto chunk_id : chunk_ids)
        {
            if (!std::binary_search(failed_chunk_ids.begin(), failed_chunk_ids.end(), chunk_id))
            {
                pending_bytes -= segment_sizes[chunk_id];
            }
        }

        if (segments_migrated_to_pool > 0)
        {
            pools.push_back(pool_id);
            // Some segments were migrated. Size the next pool (if any) to the remaining segments.
            pool_size = pending_bytes;
        }
        else
        {
            memory_resource.reset();
            _pool_manager.delete_pool(pool_id);
            // Not one segment fit, so a pool of the same size would just fail again.
            pool_size = std::max(pool_size * 2, size_t{4096});
        }

        chunk_ids = failed_chunk_ids;
    }

    return pools;
}

void MigrationEngine::migrate_column(std::shared_ptr<Table> &table_name, const std::string &column_name, int numa_node_id)
{
    // Skip if the column already lives in a dedicated pool on the requested node.
    // Every pool for a column is allocated with the same numa_node_id in this function,
    // so checking the front pool is sufficient. First-time migrations are not covered
    // here (unmigrated columns aren't in _columns_to_pools_mapping) and must proceed.
    if (const auto it = _columns_to_pools_mapping.find(column_name);
        it != _columns_to_pools_mapping.end() && !it->second.empty())
    {
        const auto current_node = _pool_manager.get_pool(it->second.front())->status().numa_node;
        if (current_node == numa_node_id)
        {
            std::cout<<"Skipped migration of column " << column_name << " to NUMA node " << numa_node_id << "\n";
            return;
        }
    }

    ColumnID column_id = table_name->column_id_by_name(column_name);

    // Size every segment once, up front. memory_usage(Full) walks each string of a string
    // dictionary, so calling it per segment inside the migration loop (as this used to) doubled
    // that scan and charged it to the migration timer.
    const auto chunk_count = table_name->chunk_count();
    auto segment_sizes = std::vector<size_t>(chunk_count, 0); // indexed by ChunkID
    auto pending_chunk_ids = std::vector<ChunkID>{};
    pending_chunk_ids.reserve(chunk_count);

    size_t column_size = 0;
    for (ChunkID chunk_id{0}; chunk_id < chunk_count; ++chunk_id)
    {
        const auto segment_size =
            table_name->get_chunk(chunk_id)->get_segment(column_id)->memory_usage(MemoryUsageCalculationMode::Full);
        segment_sizes[chunk_id] = segment_size;
        column_size += segment_size;
        pending_chunk_ids.push_back(chunk_id);
    }
    // std::cout << "Migrating column " << column_name << " of size " << column_size << "B to NUMA node " << numa_node_id << "\n";

    auto start_time = std::chrono::high_resolution_clock::now();

    const auto pools_used_for_column =
        migrate_chunks_to_new_pools(table_name, column_id, std::move(pending_chunk_ids), segment_sizes, numa_node_id);

    // // Verify total migrated size
    // size_t total_migrated_size = 0;
    // for (const auto &pool_id : pools_used_for_column)
    // {
    //     total_migrated_size += _pool_manager.get_pool(pool_id)->allocated_bytes();
    // }

    // Delete the original column to pool mapping
    if (_columns_to_pools_mapping.find(column_name) != _columns_to_pools_mapping.end())
    {
        delete_column_pool(column_name);
    }
    // Update the mapping
    _columns_to_pools_mapping[column_name] = pools_used_for_column;

    // Log migration summary
    // std::printf("Columns %s of size %luB migrated to %d with total migrated size %luB across %lu pools\n",
    //             column_name.c_str(), column_size, numa_node_id, total_migrated_size,
    //             _columns_to_pools_mapping[column_name].size());
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end_time - start_time).count();
    if (print_migration_stats)
    {
        double bandwidth = (static_cast<double>(column_size) / (1ULL << 30)) / (static_cast<double>(duration) / 1000000000.0);
        std::printf("##Migration: column %s of size %luB to NUMA node %d in %ld ns (Bandwidth: %.2f GB/s), method copy\n", column_name.c_str(), column_size, numa_node_id, duration, bandwidth);
    }

}

void MigrationEngine::delete_column_pool(const std::string &column_name)
{
    auto it = _columns_to_pools_mapping.find(column_name);
    Assertf(it != _columns_to_pools_mapping.end(), "Trying to delete non-existing pools for column %s\n", column_name.c_str());

    for (auto &pool_id : it->second)
    {
        _pool_manager.delete_pool(pool_id);
    }

    _columns_to_pools_mapping.erase(it);
}

void MigrationEngine::run_parallel_migrations(const std::vector<MigrationRequest>& requests, const std::string& label)
{
    if (requests.empty()) return;

    // ---- Phase 1 (serial): size columns, provision destination pools ----
    // All writes to _columns_to_pools_mapping happen here and nowhere else.
    struct ColInfo {
        std::shared_ptr<Table>                 table;
        std::string                            column_name;
        int                                    numa_node;
        ColumnID                               column_id;
        size_t                                 pool_id;
        std::shared_ptr<NumaMonotonicResource> pool;
        std::vector<size_t>                    segment_sizes;
        size_t                                 column_size{0};
        std::deque<size_t>                     old_pool_ids;  // freed in Phase 3, after replace_segment
    };

    auto col_infos = std::vector<ColInfo>{};
    col_infos.reserve(requests.size());

    for (const auto& req : requests) {
        auto& ci    = col_infos.emplace_back();
        ci.table       = req.table;
        ci.column_name = req.column_name;
        ci.numa_node   = req.numa_node;
        ci.column_id   = req.table->column_id_by_name(req.column_name);

        const auto chunk_count = req.table->chunk_count();
        ci.segment_sizes.resize(chunk_count, 0);
        for (ChunkID cid{0}; cid < chunk_count; ++cid) {
            const auto sz = req.table->get_chunk(cid)->get_segment(ci.column_id)
                                ->memory_usage(MemoryUsageCalculationMode::Full);
            ci.segment_sizes[cid] = sz;
            ci.column_size += sz;
        }

        // Sized to the column without headroom, as in migrate_chunks_to_new_pools; segments that do not fit are
        // migrated into further pools in Phase 3.
        // prefault=true: pages are faulted into the destination NUMA node before any copy starts
        ci.pool_id = _pool_manager.create_pool(ci.column_size, ci.numa_node, false, true);
        ci.pool    = _pool_manager.get_pool(ci.pool_id);

        // Save old pool ids but do NOT free them yet — the chunks still hold shared_ptrs to
        // segments in those pools. Freeing now would make Phase 2 workers segfault on get_segment.
        // The old pools are released in Phase 3 after all replace_segment calls are done.
        const auto old_it = _columns_to_pools_mapping.find(ci.column_name);
        if (old_it != _columns_to_pools_mapping.end()) {
            ci.old_pool_ids = old_it->second;
            _columns_to_pools_mapping.erase(old_it);
        }
        _columns_to_pools_mapping[ci.column_name].push_back(ci.pool_id);
    }

    // ---- Build round-robin task list (serial) ----
    // Round-robin interleaving ensures threads from different columns hit CXL simultaneously,
    // maximising aggregate CXL read bandwidth instead of serialising column-by-column.
    struct MigrationTask {
        std::shared_ptr<Table>                 table;
        ColumnID                               column_id;
        ChunkID                                chunk_id;
        std::shared_ptr<NumaMonotonicResource> pool;
        size_t                                 col_idx;
    };

    size_t max_chunks = 0;
    for (const auto& ci : col_infos) {
        max_chunks = std::max(max_chunks, static_cast<size_t>(ci.table->chunk_count()));
    }

    auto tasks = std::vector<MigrationTask>{};
    tasks.reserve(max_chunks * col_infos.size());
    for (size_t round = 0; round < max_chunks; ++round) {
        for (size_t i = 0; i < col_infos.size(); ++i) {
            const auto& ci = col_infos[i];
            if (round < static_cast<size_t>(ci.table->chunk_count())) {
                tasks.push_back({ci.table, ci.column_id,
                                 ChunkID{static_cast<ChunkID::base_type>(round)},
                                 ci.pool, i});
            }
        }
    }

    // ---- Phase 2 (parallel): drain task queue with a fixed thread pool ----
    // Only shared mutable state in the hot path is next_task (one relaxed fetch_add).
    // Each (table, column_id, chunk_id) triple appears exactly once so replace_segment
    // is never called concurrently for the same segment.
    const auto thread_count = std::min(
        tasks.size(),
        static_cast<size_t>(std::max(1u, std::thread::hardware_concurrency())));

    auto next_task    = std::atomic<size_t>{0};
    auto failed_mutex = std::mutex{};
    // (column index, chunk) of every segment that did not fit into its column's pool.
    auto failed_tasks = std::vector<std::pair<size_t, ChunkID>>{};

    const auto wall_start = std::chrono::high_resolution_clock::now();

    const auto worker = [&] {
        // Pools are sized without headroom, so running out is expected; Phase 3 migrates the segments that did not fit.
        const auto expect_exhaustion = ExpectPoolExhaustion{};
        for (;;) {
            const auto idx = next_task.fetch_add(1, std::memory_order_relaxed);
            if (idx >= tasks.size()) return;
            const auto& t = tasks[idx];
            auto chunk_ptr = t.table->get_chunk(t.chunk_id);
            auto seg_ptr   = chunk_ptr->get_segment(t.column_id);
            auto pool      = t.pool;
            try {
                migrate_segment(chunk_ptr, seg_ptr, t.column_id, pool);
            } catch (const std::bad_alloc&) {
                auto lock = std::lock_guard{failed_mutex};
                failed_tasks.emplace_back(t.col_idx, t.chunk_id);
            }
        }
    };

    auto threads = std::vector<std::thread>{};
    threads.reserve(thread_count - 1);
    for (size_t i = 1; i < thread_count; ++i) threads.emplace_back(worker);
    worker();
    for (auto& thr : threads) thr.join();

    // ---- Phase 3 (serial): migrate the segments that did not fit, then release the old pools ----
    // Segments that did not fit still live in their old pools, so those pools may only be freed once these segments
    // have been moved as well. The tasks hold references to the Phase 1 pools; drop them so that delete_pool (which
    // requires the manager to hold the only reference) can remove a Phase 1 pool that ended up empty.
    tasks.clear();
    auto failed_chunks_per_column = std::map<size_t, std::vector<ChunkID>>{};
    for (const auto& [col_idx, chunk_id] : failed_tasks) {
        failed_chunks_per_column[col_idx].push_back(chunk_id);
    }
    for (auto& [col_idx, chunk_ids] : failed_chunks_per_column) {
        auto& ci = col_infos[col_idx];
        auto& column_pools = _columns_to_pools_mapping[ci.column_name];
        if (chunk_ids.size() == static_cast<size_t>(ci.table->chunk_count())) {
            // Not one segment fit into the Phase 1 pool: drop it rather than keep an empty pool.
            column_pools.erase(std::find(column_pools.begin(), column_pools.end(), ci.pool_id));
            ci.pool.reset();
            _pool_manager.delete_pool(ci.pool_id);
        }
        const auto extra_pools =
            migrate_chunks_to_new_pools(ci.table, ci.column_id, std::move(chunk_ids), ci.segment_sizes, ci.numa_node);
        column_pools.insert(column_pools.end(), extra_pools.begin(), extra_pools.end());
    }

    // The reported time covers every segment copy (Phase 2 and the retries above), but not the release of the old
    // pools below, nor the provisioning of the Phase 1 pools.
    const auto wall_end = std::chrono::high_resolution_clock::now();

    // Every segment has now been swapped out by replace_segment; it is safe to free the old pools.
    for (const auto& ci : col_infos) {
        for (const auto old_id : ci.old_pool_ids) {
            _pool_manager.delete_pool(old_id);
        }
    }

    if (print_migration_stats) {
        size_t total_bytes = 0;
        for (const auto& ci : col_infos) total_bytes += ci.column_size;
        const auto duration_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            wall_end - wall_start).count();
        const double bw = (static_cast<double>(total_bytes) / static_cast<double>(1ULL << 30))
                          / (static_cast<double>(duration_ns) / 1e9);
        std::printf("##ParallelMigration(%s): %zu columns, %zu bytes in %ld ns (%.2f GB/s aggregate), method copy",
                    label.c_str(), col_infos.size(), total_bytes, duration_ns, bw);
        if (!failed_tasks.empty()) {
            std::printf(", %zu segments of %zu columns did not fit and were moved into further pools",
                        failed_tasks.size(), failed_chunks_per_column.size());
        }
        std::printf("\n");
    }
}

const char *MigrationEngine::migration_method_name(const MigrationMethod method)
{
    return method == MigrationMethod::Copy ? "copy" : "move";
}

std::optional<std::string> MigrationEngine::_page_move_error(const std::shared_ptr<Table> &table,
                                                             const std::string &column_name) const
{
    const auto column_names = table->column_names();
    if (std::find(column_names.begin(), column_names.end(), column_name) == column_names.end())
    {
        return "the table has no column " + column_name;
    }
    const auto mapping = _columns_to_pools_mapping.find(column_name);
    if (mapping == _columns_to_pools_mapping.end() || mapping->second.empty())
    {
        return "column " + column_name + " is not in pools (still on the heap); place it with method copy first";
    }
    return std::nullopt;
}

void MigrationEngine::_report_small_pages_after_move(
    const std::string &column_name, const int numa_node_id,
    const std::vector<std::shared_ptr<NumaMonotonicResource>> &pools) const
{
    auto used = std::size_t{0};
    auto on_huge_pages = std::size_t{0};
    for (const auto &pool : pools)
    {
        const auto huge = pool->used_bytes_on_huge_pages();
        if (!huge)
        {
            continue; // a pool on 4 KiB pages, or no PAGEMAP_SCAN
        }
        used += pool->used_bytes();
        on_huge_pages += *huge;
    }
    if (on_huge_pages < used)
    {
        std::fprintf(stderr,
                     "Warning: column %s: %.1f of %.1f MiB of its huge-page pools are on 4 KiB pages after the move "
                     "to node %d\n",
                     column_name.c_str(), static_cast<double>(used - on_huge_pages) / (1 << 20),
                     static_cast<double>(used) / (1 << 20), numa_node_id);
    }
}

bool MigrationEngine::move_column(const std::shared_ptr<Table> &table, const std::string &column_name,
                                  const int numa_node_id)
{
    if (const auto error = _page_move_error(table, column_name))
    {
        std::fprintf(stderr, "move2cxl (method move): %s\n", error->c_str());
        return false;
    }

    auto pools = std::vector<std::shared_ptr<NumaMonotonicResource>>{};
    auto moves = std::vector<std::pair<NumaMonotonicResource *, int>>{};
    auto column_bytes = size_t{0};
    auto already_there = true;
    for (const auto pool_id : _columns_to_pools_mapping.at(column_name))
    {
        auto pool = _pool_manager.get_pool(pool_id);
        already_there &= static_cast<int>(pool->numa_node()) == numa_node_id;
        column_bytes += pool->allocated_bytes();
        moves.emplace_back(pool.get(), numa_node_id);
        pools.push_back(std::move(pool));
    }
    if (already_there)
    {
        std::cout << "Skipped migration of column " << column_name << " to NUMA node " << numa_node_id << "\n";
        return true;
    }

    const auto start_time = std::chrono::high_resolution_clock::now();
    const auto result = NumaMonotonicResource::move_pages_to_nodes(moves, page_move_threads);
    const auto end_time = std::chrono::high_resolution_clock::now();

    if (print_migration_stats)
    {
        const auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end_time - start_time).count();
        const auto bandwidth = duration > 0 ? (static_cast<double>(column_bytes) / (1ULL << 30)) /
                                                  (static_cast<double>(duration) / 1e9)
                                            : 0.0;
        // Same format as the copy, so that the same scripts parse both. The size is the column's bytes in its pools
        // (as `hsh col_sizes` reports them); the copy reports memory_usage(), which agrees within 0.1 % for columns
        // over 50 MiB.
        std::printf("##Migration: column %s of size %luB to NUMA node %d in %ld ns (Bandwidth: %.2f GB/s), method move\n",
                    column_name.c_str(), column_bytes, numa_node_id, duration, bandwidth);
    }
    _report_small_pages_after_move(column_name, numa_node_id, pools);
    if (result.pages_not_moved > 0)
    {
        std::fprintf(stderr, "move2cxl (method move): %zu pages of column %s could not be moved to node %d\n",
                     result.pages_not_moved, column_name.c_str(), numa_node_id);
        return false;
    }
    return true;
}

bool MigrationEngine::run_parallel_page_moves(const std::vector<MigrationRequest> &requests, const std::string &label)
{
    // Last request per column counts; keep the order of first appearance.
    auto columns = std::vector<std::string>{};
    auto target_of = std::unordered_map<std::string, int>{};
    auto ok = true;
    for (const auto &request : requests)
    {
        if (const auto error = _page_move_error(request.table, request.column_name))
        {
            std::fprintf(stderr, "hsh queue end (method move): %s\n", error->c_str());
            ok = false;
            continue;
        }
        if (target_of.emplace(request.column_name, request.numa_node).second)
        {
            columns.push_back(request.column_name);
        }
        else
        {
            target_of[request.column_name] = request.numa_node;
        }
    }
    if (!ok)
    {
        std::fprintf(stderr, "hsh queue end (method move): nothing was moved\n");
        return false;
    }

    auto pools_of_column = std::vector<std::vector<std::shared_ptr<NumaMonotonicResource>>>(columns.size());
    auto moves = std::vector<std::pair<NumaMonotonicResource *, int>>{};
    auto column_moves = std::vector<bool>(columns.size(), false);
    auto columns_moved = size_t{0};
    auto bytes_moved = size_t{0};
    for (auto index = size_t{0}; index < columns.size(); ++index)
    {
        const auto node = target_of.at(columns[index]);
        auto already_there = true;
        auto column_bytes = size_t{0};
        for (const auto pool_id : _columns_to_pools_mapping.at(columns[index]))
        {
            auto pool = _pool_manager.get_pool(pool_id);
            already_there &= static_cast<int>(pool->numa_node()) == node;
            column_bytes += pool->allocated_bytes();
            pools_of_column[index].push_back(std::move(pool));
        }
        if (already_there)
        {
            continue;
        }
        column_moves[index] = true;
        ++columns_moved;
        bytes_moved += column_bytes;
        for (const auto &pool : pools_of_column[index])
        {
            moves.emplace_back(pool.get(), node);
        }
    }

    const auto start_time = std::chrono::high_resolution_clock::now();
    const auto result = NumaMonotonicResource::move_pages_to_nodes(moves, page_move_threads);
    const auto end_time = std::chrono::high_resolution_clock::now();

    if (print_migration_stats)
    {
        const auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end_time - start_time).count();
        const auto bandwidth = duration > 0 ? (static_cast<double>(bytes_moved) / (1ULL << 30)) /
                                                  (static_cast<double>(duration) / 1e9)
                                            : 0.0;
        std::printf("##ParallelMigration(%s): %zu columns, %zu bytes in %ld ns (%.2f GB/s aggregate), method move",
                    label.c_str(), columns_moved, bytes_moved, duration, bandwidth);
        if (columns_moved < columns.size())
        {
            std::printf(", %zu columns already on their node", columns.size() - columns_moved);
        }
        std::printf("\n");
    }
    for (auto index = size_t{0}; index < columns.size(); ++index)
    {
        if (column_moves[index])
        {
            _report_small_pages_after_move(columns[index], target_of.at(columns[index]), pools_of_column[index]);
        }
    }
    if (result.pages_not_moved > 0)
    {
        std::fprintf(stderr, "hsh queue end (method move): %zu pages could not be moved\n", result.pages_not_moved);
        return false;
    }
    return true;
}

std::unordered_map<int, MemResourceStatus> &MigrationEngine::aggregate_migrated_status()
{
    _migrated_status.clear();

    for (const auto &[column_name, pool_ids] : _columns_to_pools_mapping)
    {
        for (const auto &pool_id : pool_ids)
        {
            auto pool_ptr = _pool_manager.get_pool(pool_id);
            auto status = pool_ptr->status();

            if (_migrated_status.find(status.numa_node) == _migrated_status.end())
            {
                _migrated_status[status.numa_node] = MemResourceStatus{};
                _migrated_status[status.numa_node].description = "MigratedColumnsAggregate";
                _migrated_status[status.numa_node].numa_node = status.numa_node;
            }

            _migrated_status[status.numa_node].capacity_bytes += status.capacity_bytes;
            _migrated_status[status.numa_node].allocated_bytes += status.allocated_bytes;
            _migrated_status[status.numa_node].peak_allocated_bytes += status.peak_allocated_bytes;
        }
    }
    return _migrated_status;
}

std::vector<MemResourceStatus> MigrationEngine::all_pool_status() const
{
    std::vector<MemResourceStatus> statuses;
    for (const auto &[column_name, pool_ids] : _columns_to_pools_mapping)
    {
        for (const auto &pool_id : pool_ids)
        {
            auto pool_ptr = _pool_manager.get_pool(pool_id);
            auto s = pool_ptr->status();
            s.resource_id = pool_id;
            statuses.push_back(s);
        }
    }

    return statuses;
}

std::pair<size_t, size_t> MigrationEngine::quick_size_check() const
{
    return std::make_pair(_migrated_status.find(0)->second.allocated_bytes, _migrated_status.find(1)->second.allocated_bytes);
}
} // namespace hyrise