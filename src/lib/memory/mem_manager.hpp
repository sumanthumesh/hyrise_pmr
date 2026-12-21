#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "memory/greedy_resource.hpp"
#include "memory/make_on.hpp"
#include "storage/mem_pool.hpp"
#include "types.hpp"
#include "utils/singleton.hpp"

namespace hyrise
{

class InvalidMemResource : public MemoryResource
{
  public:
  protected:
    void *do_allocate(std::size_t bytes, std::size_t alignment) override
    {
        std::cerr << "Tried to allocate on InvalidMemoryResouce\n";
        exit(EXIT_FAILURE);
    }

    void do_deallocate(void *p, std::size_t bytes, std::size_t alignment) override
    {
        std::cerr << "Tried to deallocate on InvalidMemoryResouce\n";
        exit(EXIT_FAILURE);
    }

    bool do_is_equal(const std::pmr::memory_resource &other) const noexcept override
    {
        std::cerr << "Tried to do equality check InvalidMemoryResouce\n";
        exit(EXIT_FAILURE);
    }
};
/**
 * MemManager is a polymorphic memory resource that manages multiple NUMA-backed memory pools.
 * It allows allocation to be distributed across multiple NUMA nodes and can be set as the
 * default std::pmr::memory_resource to automatically use NUMA-aware allocation for PMR containers.
 *
 * Usage:
 *   auto &mem_mgr = MemManager::get();
 *   mem_mgr.add_pool(pool_size_bytes, numa_node_id);  // Create pools for multiple nodes
 *   mem_mgr.add_pool(pool_size_bytes, another_node);
 *   std::pmr::set_default_resource(&mem_mgr);
 *   // Now all pmr containers will use the MemManager for allocation
 */
class MemManager : public MemoryResource, public Singleton<MemManager>
{
  public:
    // Allocation strategy enum to control how allocations are distributed
    enum class AllocationStrategy
    {
        Heap,     // Fallback to heap allocation
        PartialTableGen, // Use this to allocate table data on Heap but other misc data during generation on NUMA pools
        TableGen, // Use this only while generating tables
        Local,    // Allocate on local node
        Remote,   // Allocate on remote node
        Greedy,   // Try local first, then remote
    };

    MemManager(AllocationStrategy strategy = AllocationStrategy::Heap);

    /**
     * Add a NUMA pool to this MemManager.
     * Pools are managed internally and kept alive as long as MemManager exists.
     * @param size_bytes The size of the pool buffer
     * @param numa_node The NUMA node ID to allocate on
     * @return pool_id that can be used to reference this pool later
     */
    size_t add_pool(std::size_t size_bytes, int numa_node, size_t pool_id, bool serialize = false, bool prefault = false);

    /**
     * Get a reference to a specific pool by its ID (for introspection)
     */
    std::shared_ptr<NumaMonotonicResource> get_pool(size_t pool_id) const;

    /**
     * Returns total number of pools managed
     */
    size_t pool_count() const;

    /**
     * Set the allocation strategy for how allocations are distributed
     */
    void set_strategy(AllocationStrategy strategy);

    /**
     * Destroy a pool by its ID. This releases all NUMA memory back to the OS via numa_free.
     * The pool is removed from the manager, triggering the NumaMonotonicResource destructor.
     * @param pool_id The ID of the pool to destroy
     * @throws std::out_of_range if pool_id does not exist
     */
    void destroy_pool(size_t pool_id);

    /**
     * Returns true if a pool with this id exists
     */
    bool exists(size_t pool_id);

    void print_status() const;
    std::vector<MemResourceStatus> all_pool_status() const;
    std::unordered_map<int, MemResourceStatus>& aggregate_manager_status();

    /**
     * A very quick total of local and remote node allocated bytes based on the manager's view of its pools and the migrated status from the MigrationEngine. This is not perfectly accurate since there is no locking, but should be good enough for a quick check to see if we're in the right ballpark before doing more expensive calls to get detailed status.
     */
    std::pair<size_t,size_t> quick_size_check() const;

    void update_migrated_status(std::unordered_map<int, MemResourceStatus>& migrated_status);

    /**
     * PMR interface implementation
     */
    void *do_allocate(std::size_t bytes, std::size_t alignment) override;
    void do_deallocate(void *pointer, std::size_t bytes, std::size_t alignment) override;
    [[nodiscard]] bool do_is_equal(const MemoryResource &other) const noexcept override;

    /**
     * Memory resources used during hyrise execution
     * These are placeholders. We will need to assign NUMA pools or default resources to these as needed.
     * There will be other resources maintained by the MigrationEngine for migrating data between NUMA nodes.
     */
    struct AvailableMemoryResources
    {
        std::pmr::memory_resource *TableSegmentGen = nullptr; // For allocating table segments during generation
        std::pmr::memory_resource *MiscGen = nullptr;         // For all table generation misc. allocations (chunk objects, metadata, etc.)
        std::pmr::memory_resource *MiscExecution = nullptr;   // For all misc allocations
    } memory_resources;

    /**
     * Interface to set memory capacities for local and remote NUMA nodes. This is used by the MigrationEngine to inform the MemManager of the total capacities of local and remote memory based on the pools it has created for migration.
     */
    void set_numa_node_capacities(size_t local_capacity_bytes, size_t remote_capacity_bytes);

    // `setting exec_memory_reuse`: switches the execution pools 2 and 3 (those that exist, and those added later)
    // between bump allocation and reusing freed memory (NumaMonotonicResource::enable_reuse). Returns an error message,
    // empty on success; a pool that still has live bytes cannot be switched, and then nothing is switched.
    std::string set_exec_memory_reuse(bool reuse);
    bool exec_memory_reuse() const
    {
        return _exec_memory_reuse;
    }

    /**
     * Pick the memory_resource that should back "large, footprint-tracked" runtime execution
     * allocations — pos lists, reference segments, hash tables, sort buffers, etc. The choice
     * is driven by the current allocation strategy:
     *   - Local   : pool 2 (local execution pool, NUMA node 0)
     *   - Remote  : pool 3 (remote execution pool, NUMA node 1)
     *   - Greedy  : the GreedyResource, which places every allocation individually: pool 2 if the
     *               allocation fits in the local capacity, else pool 3 (see greedy_resource.hpp)
     *   - Heap    : the default resource (heap)
     *   - TableGen: invalid — runtime execution allocations are not expected in this strategy
     *
     * This is the function call sites should use when constructing structures we want to
     * track and potentially migrate (see ReferenceSegment::make_on, RowIDPosList::make_on,
     * and similar factories).
     */
    std::pmr::memory_resource *pick_runtime_exec_resource() const;

    // Live-byte limits the Greedy strategy currently enforces on pools 2 and 3 (capacity minus other data on the
    // node). Only meaningful while the Greedy strategy is active.
    std::pair<size_t, size_t> greedy_limits() const
    {
        return {_greedy_resource->local_live_limit(), _greedy_resource->remote_live_limit()};
    }

    AllocationStrategy strategy() const
    {
        return _strategy;
    }

    // What the Greedy strategy counts as occupied on one node: the data outside the execution pools that was taken off
    // the capacity when the limits were last computed (other_bytes; live_limit_bytes = capacity - other_bytes, or 0),
    // plus the live bytes of the node's execution pool, which every allocation checks against the limit. Only
    // meaningful while the Greedy strategy is active.
    struct GreedyNodeOccupancy
    {
        size_t capacity_bytes{0};
        size_t other_bytes{0};
        size_t execution_live_bytes{0};
        size_t live_limit_bytes{0};
    };
    // Nodes 0 and 1.
    std::pair<GreedyNodeOccupancy, GreedyNodeOccupancy> greedy_occupancy() const;

  private:
    // Helper to find which pool owns a pointer
    int _find_pool_for_pointer(void *p) const;

    // Pool storage and metadata - use maps to keep pool IDs stable even after deletion
    std::unordered_map<size_t, std::shared_ptr<NumaMonotonicResource>> _pools; // pool_id -> pool
    std::unordered_map<size_t, int> _pool_numa_nodes;                          // pool_id -> NUMA node
    mutable std::mutex _pools_mutex;                                           // protect access to maps

    AllocationStrategy _strategy;

    std::shared_ptr<InvalidMemResource> _invalid_resource_ptr;
    std::unordered_map<int, MemResourceStatus> _aggregate_manager_status;
    std::unordered_map<int, MemResourceStatus> _migrated_status;

    // Sizes of local and remote memories
    size_t _local_mem_capacity_bytes{1ull*1024*1024*1024}; //1GB default local memory capacity
    size_t _remote_mem_capacity_bytes{1ull*1024*1024*1024}; //1GB default remote memory capacity

    // Whether pools 2 and 3 reuse freed memory (set_exec_memory_reuse).
    bool _exec_memory_reuse{false};

    // Resource handed out under the Greedy strategy. Allocated once and never replaced, so pointers to it held by
    // operators and containers stay valid.
    std::unique_ptr<GreedyResource> _greedy_resource;
    // Bytes on nodes 0 and 1 outside the execution pools, as of the last _update_greedy_limits (for greedy_occupancy).
    std::pair<size_t, size_t> _greedy_other_bytes{0, 0};

    // Recomputes the Greedy limits: each node's capacity minus what already occupies that node outside the execution
    // pools (other MemManager pools, migrated columns as of the last update_migrated_status). Called when the
    // strategy, the capacities, or the migrated-column sizes change.
    void _update_greedy_limits();
};

// make_on<T>(resource, args...) is declared in memory/make_on.hpp (included above).
// It used to live here, but was extracted to a thin header so storage headers can
// pick it up without pulling in the full MemManager declaration. Anyone including
// mem_manager.hpp still gets make_on transitively.

} // namespace hyrise