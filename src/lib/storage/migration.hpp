#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <condition_variable>
#include <cstdlib>
#include <ctime>
#include <deque>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <inttypes.h>
#include <iomanip>
#include <iostream>
#include <malloc.h>
#include <memory>
#include <mutex>
#include <regex>
#include <sstream>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "memory/make_on.hpp"
#include "operators/print.hpp"
#include "storage/dictionary_segment.hpp"
#include "storage/encoding_type.hpp"
#include "storage/mem_pool.hpp"
#include "storage/value_segment.hpp"
#include "storage/vector_compression/fixed_width_integer/fixed_width_integer_vector.hpp"
#include "types.hpp"
#include "utils/assert.hpp"
#include "utils/debug_util.hpp"
#include "utils/print_utils.hpp"

namespace hyrise
{

class MigrationEngine
{
  public:
    MigrationEngine(MemPoolManager& pool_manager) : _pool_manager{pool_manager} {}
    // Finishes the queued page moves and stops the background mover thread.
    ~MigrationEngine();

    /**
     * Early release: moving a column's memory to another node in place, in the background.
     *
     * move_column_pages() moves the physical pages of all pools that back a migrated column to `numa_node` (see
     * NumaMonotonicResource::move_to_node()). Addresses do not change, so segments stay valid wherever they are still
     * referenced, e.g., by intermediate results of the running query. Afterwards, MemManager's view of the migrated
     * bytes per node, and with it the Greedy limits, is refreshed.
     *
     * Moves read and change the same state as migrate_column(), run_parallel_migrations() and
     * aggregate_migrated_status() without a lock. They are only queued while a query executes, and
     * SQLPipelineStatement waits for them (wait_for_page_moves()) before it returns, so they never overlap with
     * console commands such as `move2cxl` or `hsh mem_usage`.
     */
    enum class PageMoveStatus
    {
        Moved,
        NotMigrated,   // The column has no pools (it is still in its original allocation), so it cannot be moved.
        AlreadyThere,  // All of the column's pools already are on the target node.
        Failed
    };

    struct PageMoveResult
    {
        PageMoveStatus status{PageMoveStatus::Failed};
        size_t bytes{0};
        // steady_clock, nanoseconds since its epoch.
        int64_t start_ns{-1};
        int64_t end_ns{-1};
        // GreedyResource's limit for the local execution pool after the move (only changes with mem_strategy Greedy).
        size_t greedy_local_limit_after{0};
    };

    PageMoveResult move_column_pages(const std::string &column_name, int numa_node);

    // Queues move_column_pages() for the background mover thread, which calls `on_done` with the result.
    void enqueue_page_move(const std::string &column_name, int numa_node,
                           std::function<void(const PageMoveResult &)> on_done);

    // Blocks until every queued page move has finished.
    void wait_for_page_moves();

    // Threads that move the pages of one pool (`setting early_release_threads`).
    static size_t page_move_threads;

    void migrate_column(std::shared_ptr<Table> &table_name, const std::string &column_name, int numa_node_id);
    void delete_column_pool(const std::string &column_name);

    struct MigrationRequest {
        std::shared_ptr<Table> table;
        std::string            column_name;
        int                    numa_node;
    };

    // Run migrations for all requests with a shared thread pool and round-robin task interleaving.
    void run_parallel_migrations(const std::vector<MigrationRequest>& requests, const std::string& label = "");
    /**
     * Copy the given chunks' segments of one column into `memory_resource`, in parallel.
     * Returns the (sorted) chunk IDs whose segment did not fit and still need a pool.
     */
    std::vector<ChunkID> migrate_chunks(std::shared_ptr<Table> &table, ColumnID column_id,
                                        const std::vector<ChunkID> &chunk_ids,
                                        std::shared_ptr<NumaMonotonicResource> &memory_resource);
    /**
     * Migrate a dictionary or value segment
     */
    void migrate_segment(std::shared_ptr<Chunk> &chunk_ptr, std::shared_ptr<AbstractSegment> &segment_ptr, ColumnID column_id, std::shared_ptr<NumaMonotonicResource> &memory_resource);
    /**
     * Migrate Int,Long,Float,Double DictionarySegments
     */
    template <typename T>
    void migrate_numerical_dictionary_segment(std::shared_ptr<Chunk> &chunk_ptr, std::shared_ptr<AbstractSegment> &segment_ptr, ColumnID column_id, std::shared_ptr<NumaMonotonicResource> &memory_resource)
    {
        // Implementation for migrating numerical dictionary segments
        auto abs_encoded_segment_ptr = std::dynamic_pointer_cast<AbstractEncodedSegment>(segment_ptr);
        Assertf(abs_encoded_segment_ptr != nullptr, "AbstractSegment to AbstractEncodedSegment conversion failed\n");
        auto base_dict_segment_ptr = std::dynamic_pointer_cast<BaseDictionarySegment>(abs_encoded_segment_ptr);
        Assertf(base_dict_segment_ptr != nullptr, "AbstractEncodedSegment to BaseDictionarySegment conversion failed\n");
        auto dict_segment_ptr = std::dynamic_pointer_cast<const DictionarySegment<T>>(base_dict_segment_ptr);
        Assertf(dict_segment_ptr != nullptr, "BaseDictionarySegment to DictionarySegment conversion failed\n");

        // Copy to new dict segment ptr using the built in API
        auto new_dict_segment_ptr = dict_segment_ptr->copy_using_memory_resource(*memory_resource);

        // Replace segment pointer
        chunk_ptr->replace_segment(column_id, new_dict_segment_ptr);

        // Delete original segment
        dict_segment_ptr.reset();
        base_dict_segment_ptr.reset();
        abs_encoded_segment_ptr.reset();
        Assertf(segment_ptr.use_count() == 1, "Original segment pointer %s is still shared %lu times\n", segment_ptr->type_description().c_str(), segment_ptr.use_count() - 1);
        segment_ptr.reset();
    }
    /**
     * Migrate String DictionarySegments
     */
    void migrate_string_dictionary_segment(std::shared_ptr<Chunk> &chunk_ptr, std::shared_ptr<AbstractSegment> &segment_ptr, ColumnID column_id, std::shared_ptr<NumaMonotonicResource> &memory_resource)
    {
        // Implementation for migrating string dictionary segments
        auto abs_encoded_segment_ptr = std::dynamic_pointer_cast<AbstractEncodedSegment>(segment_ptr);
        Assertf(abs_encoded_segment_ptr != nullptr, "AbstractSegment to AbstractEncodedSegment conversion failed\n");
        auto base_dict_segment_ptr = std::dynamic_pointer_cast<BaseDictionarySegment>(abs_encoded_segment_ptr);
        Assertf(base_dict_segment_ptr != nullptr, "AbstractEncodedSegment to BaseDictionarySegment conversion failed\n");
        auto dict_segment_ptr = std::dynamic_pointer_cast<const DictionarySegment<pmr_string>>(base_dict_segment_ptr);
        Assertf(dict_segment_ptr != nullptr, "BaseDictionarySegment to DictionarySegment conversion failed\n");

        // Get the attribute vector
        const auto attribute_vector_ptr = dict_segment_ptr->attribute_vector();
        Assertf(attribute_vector_ptr != nullptr, "Could not fetch attribute vector\n");
        // Copy the attribute vector
        auto unique_attr_ptr = attribute_vector_ptr->copy_using_memory_resource(*memory_resource);
        // Turn it into shared_ptr<const BaseCompressedVector>
        std::shared_ptr<const BaseCompressedVector> new_attribute_vector_ptr{std::move(unique_attr_ptr)};

        // Handle dictionary
        std::pmr::memory_resource *mr = memory_resource.get();
        // allocate_shared injects the allocator via uses-allocator construction; no need to
        // pass PolymorphicAllocator as a ctor arg as well (that would request a 2-allocator
        // vector ctor, which doesn't exist).
        auto new_dict_ptr = make_on<pmr_vector<pmr_string>>(mr);
        new_dict_ptr->reserve(dict_segment_ptr->dictionary()->size());
        // For each string in the original dictionary, create a new pmr_string and place in new dictionary instead of original
        for (auto &original_str : *dict_segment_ptr->dictionary())
        {
            pmr_string new_str{original_str, mr};
            new_dict_ptr->push_back(std::move(new_str));
        }

        // Now that we have both new attribute vector and dictionary, create a new segment
        auto new_dict_segment_ptr = make_on<DictionarySegment<pmr_string>>(mr, new_dict_ptr, new_attribute_vector_ptr);

        // Replace segment pointer
        chunk_ptr->replace_segment(column_id, new_dict_segment_ptr);

        // Delete original segment
        dict_segment_ptr.reset();
        base_dict_segment_ptr.reset();
        abs_encoded_segment_ptr.reset();
        Assertf(segment_ptr.use_count() == 1, "Original segment pointer %s is still shared %lu times\n", segment_ptr->type_description().c_str(), segment_ptr.use_count() - 1);
        segment_ptr.reset();
    }
    /**
     * Migrate Int,Long,Float,Double ValueSegments
     */
    template <typename T>
    void migrate_numerical_value_segment(std::shared_ptr<Chunk> &chunk_ptr, std::shared_ptr<AbstractSegment> &segment_ptr, ColumnID column_id, std::shared_ptr<NumaMonotonicResource> &memory_resource)
    {
        auto base_value_segment_ptr = std::dynamic_pointer_cast<BaseValueSegment>(segment_ptr);
        Assertf(base_value_segment_ptr != nullptr, "BaseValueSegment to ValueSegment conversion failed\n");
        auto value_segment_ptr = std::dynamic_pointer_cast<const ValueSegment<int32_t>>(base_value_segment_ptr);
        Assertf(value_segment_ptr != nullptr, "BaseValueSegment to ValueSegment conversion failed\n");

        // Copy to new value segment ptr using the built in API
        auto new_value_segment_ptr = value_segment_ptr->copy_using_memory_resource(*memory_resource);

        // Replace segment pointer
        chunk_ptr->replace_segment(column_id, new_value_segment_ptr);

        // Delete original segment
        base_value_segment_ptr.reset();
        value_segment_ptr.reset();
        Assertf(segment_ptr.use_count() == 1, "Original segment pointer %s is still shared %lu times\n", segment_ptr->type_description().c_str(), segment_ptr.use_count() - 1);
        segment_ptr.reset();
    }

    size_t get_column_size(std::shared_ptr<Table>& table, ColumnID& column_id)
    {
        size_t total_size = 0;
        auto chunk_count = table->chunk_count();
        for (ChunkID chunk_id{0}; chunk_id < chunk_count; ++chunk_id)
        {
            auto chunk_ptr = table->get_chunk(chunk_id);
            auto segment_ptr = chunk_ptr->get_segment(column_id);
            total_size += segment_ptr->memory_usage(MemoryUsageCalculationMode::Full);
        }
        return total_size;
    }

    std::vector<MemResourceStatus> all_pool_status() const;
    std::unordered_map<int, MemResourceStatus>& aggregate_migrated_status();
    std::pair<size_t,size_t> quick_size_check() const;

    // For every migrated column, sum the currently-live bytes across the bump-allocator pools that back it.
    // Returns pairs of (column_name, bytes_used). Bytes reflect NumaMonotonicResource::allocated_bytes()
    // (alloc minus dealloc — the actual current bump-pointer footprint), NOT the pool's provisioned capacity.
    std::vector<std::pair<std::string, size_t>> column_sizes()
    {
        auto result = std::vector<std::pair<std::string, size_t>>{};
        result.reserve(_columns_to_pools_mapping.size());
        for (const auto &[column_name, pool_ids] : _columns_to_pools_mapping)
        {
            size_t total_bytes = 0;
            for (const auto pool_id : pool_ids)
            {
                total_bytes += _pool_manager.get_pool(pool_id)->allocated_bytes();
            }
            result.emplace_back(column_name, total_bytes);
        }
        return result;
    }
    
    static bool print_migration_stats;
    // Threads used to copy a column's segments. 0 = auto (min(hardware_concurrency, 16)).
    static size_t migration_threads;

    private:
    void _page_mover_loop();

    MemPoolManager& _pool_manager;
    std::unordered_map<std::string, std::deque<size_t>> _columns_to_pools_mapping;
    std::unordered_map<int, MemResourceStatus> _migrated_status;

    struct PageMoveRequest
    {
        std::string column_name;
        int numa_node;
        std::function<void(const PageMoveResult &)> on_done;
    };

    // The background mover thread and its queue. The thread is started with the first request.
    std::mutex _page_move_mutex;
    std::condition_variable _page_move_requested;
    std::condition_variable _page_moves_finished;
    std::deque<PageMoveRequest> _page_move_queue;
    bool _page_move_running{false};
    bool _stop_page_mover{false};
    std::thread _page_mover;
};
} // namespace hyrise