#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstdio>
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
#include <optional>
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
    // ~MigrationEngine() = default;

    void migrate_column(std::shared_ptr<Table> &table_name, const std::string &column_name, int numa_node_id);
    void delete_column_pool(const std::string &column_name);

    struct MigrationRequest {
        std::shared_ptr<Table> table;
        std::string            column_name;
        int                    numa_node;
    };

    // Run migrations for all requests with a shared thread pool and round-robin task interleaving.
    void run_parallel_migrations(const std::vector<MigrationRequest>& requests, const std::string& label = "");

    // How move2cxl and `hsh queue end` place a column (`setting migration_method copy|move`).
    //  - Copy: copy the column's segments into new pools on the target node and free the old storage (heap or pools).
    //  - Move: move the pages of the pools that already hold the column to the target node in place
    //    (NumaMonotonicResource::move_pages_to_nodes). Only for columns that are in pools, i.e. were copied once.
    enum class MigrationMethod
    {
        Copy,
        Move
    };
    static const char *migration_method_name(MigrationMethod method);

    /**
     * MigrationMethod::Move for one column: moves the pages of all pools that hold `column_name` to `numa_node_id`,
     * with page_move_threads threads. Returns false, and moves nothing, if the column is not in `table` or not in
     * pools; also returns false if some pages could not be moved. Skips a column whose pools are all on the node.
     */
    bool move_column(const std::shared_ptr<Table> &table, const std::string &column_name, int numa_node_id);
    /**
     * MigrationMethod::Move for a queue (`hsh queue end`): moves the pools of all requested columns together, with
     * page_move_threads threads in total. Checks every request first and moves nothing if one fails the checks of
     * move_column. If a column is requested more than once, the last request counts.
     */
    bool run_parallel_page_moves(const std::vector<MigrationRequest> &requests, const std::string &label = "");
    /**
     * Copy the given chunks' segments of one column into `memory_resource`, in parallel.
     * Returns the (sorted) chunk IDs whose segment did not fit and still need a pool.
     */
    std::vector<ChunkID> migrate_chunks(std::shared_ptr<Table> &table, ColumnID column_id,
                                        const std::vector<ChunkID> &chunk_ids,
                                        std::shared_ptr<NumaMonotonicResource> &memory_resource);
    /**
     * Copy the given chunks' segments of one column into new pools on `numa_node_id`. The first pool is sized to the
     * segments (`segment_sizes`, indexed by ChunkID) without headroom; whatever does not fit goes into another pool
     * sized to the rest, or twice as large if not one segment fit. Returns the IDs of the pools that hold segments.
     */
    std::deque<size_t> migrate_chunks_to_new_pools(std::shared_ptr<Table> &table, ColumnID column_id,
                                                   std::vector<ChunkID> chunk_ids,
                                                   const std::vector<size_t> &segment_sizes, int numa_node_id);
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
    // Method used by move2cxl and the migration queue. Copy by default.
    static MigrationMethod migration_method;
    // Threads used to move pages (MigrationMethod::Move), per move2cxl or per queue.
    static size_t page_move_threads;

    private:
    // Why `column_name` cannot be moved by page moves, or nullopt if it can.
    std::optional<std::string> _page_move_error(const std::shared_ptr<Table> &table,
                                                const std::string &column_name) const;
    // Warns on stderr about pools of `column_name` that are not on huge pages after a page move.
    void _report_small_pages_after_move(const std::string &column_name, int numa_node_id,
                                        const std::vector<std::shared_ptr<NumaMonotonicResource>> &pools) const;

    MemPoolManager& _pool_manager;
    std::unordered_map<std::string, std::deque<size_t>> _columns_to_pools_mapping;
    std::unordered_map<int, MemResourceStatus> _migrated_status;
};
} // namespace hyrise