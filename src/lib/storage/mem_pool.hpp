#pragma once

#include "numaif.h"
#include <atomic>
#include <cassert>
#include <cerrno>
#include <iostream>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <numa.h>
#include <optional>
#include <stdexcept>
#include <unordered_map>
#include <vector>

#include "memory/mem_common.hpp"
#include "utils/debug_util.hpp"

// A raw mapping owned by a NumaMonotonicResource. `size` is the requested size rounded up to a
// whole page (a 2 MiB huge page, or a 4 KiB page for requests below 2 MiB), and is what must be
// handed back to free_numa_allocation.
struct NumaAllocation
{
    void *ptr{nullptr};
    std::size_t size{0};
};

// `prefault` eagerly faults the whole mapping in (in parallel) so that whoever fills the pool does
// not pay the fault cost. Only pass true for a pool that is going to be filled anyway -- it commits
// the physical memory up front.
NumaAllocation allocate_on_numa_node(std::size_t bytes, int node, bool prefault = false);
void free_numa_allocation(const NumaAllocation &allocation);
// Whether allocate_on_numa_node backs a request of `bytes` with 2 MiB pages (otherwise 4 KiB pages).
bool numa_allocation_uses_huge_pages(std::size_t bytes);

class NumaMonotonicResource;

// Outcome of NumaMonotonicResource::move_pages_to_nodes.
struct PageMoveResult
{
    // Used part of the moved pools, rounded up to whole pages: what was handed to the kernel to move.
    std::size_t bytes{0};
    // Pages still not on their target node after one retry. A pool with such pages keeps its old node.
    std::size_t pages_not_moved{0};
    // 2 MiB blocks of huge-page pools that were not one huge page before the move and were moved 4 KiB page by page.
    std::size_t small_page_blocks{0};
};

// NUMA-backed bump allocator. One numa_alloc upfront; every do_allocate advances an
// atomic bump pointer via lock-free CAS, so multiple threads can allocate concurrently
// without a mutex on the hot path. Monotonic semantics: do_deallocate decrements the
// logical counter but never returns memory; pages return to the OS only when this
// resource is destroyed. With reuse on (enable_reuse), a jemalloc arena inside the mapping
// serves the allocations instead and reuses freed memory.
//
// The `_serialize` constructor flag is retained for API compatibility but is now a
// no-op label — all access is thread-safe by construction.
//
// Layout: alignas(64) so that every object starts on a cache line, wherever the allocator puts it. Line 0 holds the
// vtable pointer and the fields that only the constructor writes; line 1 holds the four atomics the workers update.
// Without this, the object's address mod 64 decided whether the atomics took one or two lines and whether the vtable
// pointer shared a line with them, which changed Q14 by up to 35% from one process to the next (HANDOFF §21).
class alignas(64) NumaMonotonicResource : public std::pmr::memory_resource
{
  public:
    NumaMonotonicResource(std::size_t size_bytes, int numa_node, bool serialize = false,
                          std::pmr::memory_resource * /*upstream*/ = std::pmr::null_memory_resource(),
                          bool prefault = false)
        : _allocation(allocate_on_numa_node(size_bytes, numa_node, prefault)),
          // The mapping is rounded up to a whole page; hand the rounded-up capacity to the bump
          // pointer rather than wasting the tail.
          _size(_allocation.size),
          _numa_node(numa_node),
          _serialize(serialize),
          _huge_pages(numa_allocation_uses_huge_pages(size_bytes)),
          _buffer(static_cast<char *>(_allocation.ptr)),
          _end(_buffer + _size),
          _next(_buffer)
    {
    }

    ~NumaMonotonicResource() override
    {
        _destroy_arena();
        free_numa_allocation(_allocation);
    }

    std::uintptr_t start_address() const
    {
        return reinterpret_cast<std::uintptr_t>(_buffer);
    }

    std::uintptr_t end_address() const
    {
        return reinterpret_cast<std::uintptr_t>(_end);
    }

    std::size_t bump_ptr_offset() const
    {
        return static_cast<std::size_t>(_next.load(std::memory_order_relaxed) - _buffer);
    }

    std::size_t size() const
    {
        return _size;
    }

    // True if p points into this pool's mapping. The mapping is one contiguous range, so this identifies which pool
    // a pointer came from (used by GreedyResource to route deallocations).
    bool contains(const void *p) const
    {
        const auto address = reinterpret_cast<std::uintptr_t>(p);
        return address >= start_address() && address < end_address();
    }

    // Allocates `bytes` only if the pool's live bytes stay within `live_limit` and the bump region has room. Returns
    // nullptr (and changes nothing) otherwise, instead of throwing like allocate(). The live-byte reservation is a
    // single compare-and-swap that also checks the limit, so concurrent callers can never jointly exceed it. It takes
    // the place of the live-byte fetch_add that every allocation does anyway, so it adds no atomic operation.
    void *try_allocate(std::size_t bytes, std::size_t alignment, std::size_t live_limit);

    size_t allocated_bytes() const
    {
        return _allocated_bytes.load(std::memory_order_relaxed);
    }

    // Kept for API compatibility — atomic loads are already safe; no lock needed.
    size_t allocated_bytes_mutex() const
    {
        return _allocated_bytes.load(std::memory_order_acquire);
    }

    size_t numa_node() const
    {
        return _numa_node;
    }

    // Used part of the pool (everything below the bump pointer), rounded up to whole pages of the pool's page size.
    std::size_t used_bytes() const;

    // Moves the pages of each pool in `moves` to the pool's target node in place (move_pages), using `thread_count`
    // threads for all of them together. Unlike a copy, the data keeps its addresses, so segments and every pointer
    // into the pools stay valid. Per pool: rebind the mapping to the target node (so later faults land there), release
    // the never-used tail instead of moving it (MADV_DONTNEED), move the used part, and record the new node -- unless
    // some pages could not be moved, in which case the pool keeps its old node (see PageMoveResult). Pools already on
    // their target node are skipped. The pools must not be allocated from concurrently.
    static PageMoveResult move_pages_to_nodes(const std::vector<std::pair<NumaMonotonicResource *, int>> &moves,
                                              std::size_t thread_count);

    // Bytes of the used part that are backed by huge pages, via the PAGEMAP_SCAN ioctl (Linux 6.7+). nullopt if the
    // kernel does not support it, and for pools on 4 KiB pages.
    std::optional<std::size_t> used_bytes_on_huge_pages() const;

    void reset_peak();

    // Memory reuse (`setting exec_memory_reuse on`, used for the execution pools 2 and 3). Off (the default): bump
    // allocation; freed memory comes back only with reset(). On: allocations are served by a jemalloc arena whose
    // extents are carved from this pool's mapping with the bump pointer, so memory freed by finished operators and
    // queries is reused right away, and the bump pointer marks the arena's footprint. Placement is unchanged (the
    // mapping is bound to the pool's node), and so is the accounting (live, peak and total bytes, try_allocate's live
    // limit). Each thread uses its own jemalloc tcache for the pool. Both switches require that nothing is live in the
    // pool and that no other thread allocates from it meanwhile; turning reuse off destroys the arena and rewinds.
    // enable_reuse fails in builds without jemalloc. Footprint and timing results: HANDOFF §42.
    void enable_reuse();
    void disable_reuse();
    bool reuses_memory() const
    {
        return _arena_index != 0;
    }
    // jemalloc's statistics for the pool's arena (active, dirty, muzzy, retained and mapped bytes, plus what the arena
    // claimed from the mapping), one line. Empty if reuse is off.
    std::string arena_stats() const;
    // For the arena's extent hooks only: claims `bytes` of the mapping, or returns nullptr if it is used up.
    void *claim_extent(std::size_t bytes, std::size_t alignment)
    {
        return _bump(bytes, alignment);
    }

    // Rewind the bump pointer to the start of the buffer, reusing the underlying pages.
    // MUST only be called when nothing still holds memory from this pool — otherwise the
    // next allocation hands back live addresses, causing silent memory corruption.
    // With reuse on, only the counters are reset: the arena keeps the memory below the bump pointer and reuses it.
    void reset()
    {
        const auto live = _allocated_bytes.load(std::memory_order_acquire);
        Assertf(live == 0, "NumaMonotonicResource::reset called with %lu live bytes remaining\n", live);
        if (_arena_index == 0)
        {
            _next.store(_buffer, std::memory_order_release);
        }
        _allocated_bytes.store(0, std::memory_order_relaxed);
        _peak_allocated_bytes.store(0, std::memory_order_relaxed);
        _total_allocated_bytes.store(0, std::memory_order_relaxed);
        _mapping_full_count.store(0, std::memory_order_relaxed);
    }

    int verify_numa_node() const
    {
        // Allocate a tiny page to test
        void *test_ptr = numa_alloc_onnode(4096, _numa_node);
        if (!test_ptr)
            return -1;

        // Fault it in
        *static_cast<volatile char *>(test_ptr) = 0;

        void *pages[1] = {test_ptr};
        int status[1] = {-1};
        const auto rc = move_pages(0, 1, pages, nullptr, status, 0);

        numa_free(test_ptr, 4096);

        if (rc == 0 && status[0] >= 0)
        {
            return status[0]; // kernel says this node works
        }
        return -1; // couldn't verify
    }

    hyrise::MemResourceStatus status() const
    {
        hyrise::MemResourceStatus status;
        status.description = std::string("NumaMonotonicResource") + (_serialize ? "_serialized" : "");
        status.resource_id = std::numeric_limits<size_t>::max(); // No fixed ID
        status.capacity_bytes = _size;
        status.allocated_bytes = _allocated_bytes.load(std::memory_order_relaxed);
        status.peak_allocated_bytes = _peak_allocated_bytes.load(std::memory_order_relaxed);
        status.total_allocated_bytes = _total_allocated_bytes.load(std::memory_order_relaxed);
        status.numa_node = _numa_node;
        status.bump_ptr_loc = bump_ptr_offset();
        status.mapping_full_count = _mapping_full_count.load(std::memory_order_relaxed);
        return status;
    }
    static bool track_peak;
    // Set by a thread whose caller handles std::bad_alloc from a full pool by retrying elsewhere (column migration,
    // which sizes pools exactly and opens another pool for segments that did not fit). Suppresses the failure
    // report, whose symbolized backtrace takes seconds; the exception is thrown either way.
    static thread_local bool expect_exhaustion;

  protected:
    void *do_allocate(std::size_t bytes, std::size_t alignment) override;

    void do_deallocate(void *p, std::size_t bytes, std::size_t /*alignment*/) override
    {
        // Bump mode: the memory is not actually returned. We only decrement the logical
        // counter so allocated_bytes() reflects "still-live bytes" rather than
        // "ever-allocated bytes". With reuse on, the arena gets the memory back.
        if (_arena_index != 0)
        {
            _arena_deallocate(p);
        }
        _allocated_bytes.fetch_sub(bytes, std::memory_order_relaxed);
    }

    bool do_is_equal(const std::pmr::memory_resource &other) const noexcept override
    {
        return this == &other;
    }

  private:
    // Advances the bump pointer by `bytes` (after aligning). Returns nullptr if the pool's mapping has no room left.
    char *_bump(std::size_t bytes, std::size_t alignment);
    // Raises the recorded peak to `live` if it is higher (only when track_peak is set).
    void _update_peak(std::size_t live);
    // Reuse mode: allocate from / return to the arena (nullptr if the arena cannot get memory from the mapping).
    void *_arena_allocate(std::size_t bytes, std::size_t alignment);
    void _arena_deallocate(void *p);
    // Destroys the arena (and the tcaches used with it) if reuse is on. Does not touch the bump pointer.
    void _destroy_arena();

    // Cache line 0, together with the vtable pointer: written only by the constructor (and _numa_node by
    // move_pages_to_nodes), read on every allocation (_end), on every Greedy deallocation (_buffer, _end) and on every
    // virtual call (the vtable pointer).
    NumaAllocation _allocation{};
    std::size_t _size{};
    int _numa_node{-1};
    // Retained only so status() can label the pool with "_serialized" if you want to
    // mark it that way externally. No longer used for synchronization — the resource
    // is lock-free and always safe for concurrent allocate.
    bool _serialize{false};
    // Whether the mapping is on 2 MiB pages (2 MiB-aligned, a multiple of 2 MiB) or on 4 KiB pages.
    bool _huge_pages{false};
    // jemalloc arena serving the allocations if reuse is on, 0 (never an arena created for a pool) if off. Written
    // only by enable_reuse/disable_reuse, while nothing allocates from the pool.
    unsigned _arena_index{0};
    char *_buffer{};
    char *_end{};

    // Cache line 1: everything the workers write. Keeping the four hot fields on one line is deliberate: one shared
    // line was faster than two in the HANDOFF §21 experiments. Only reset() writes them outside allocate/deallocate.
    alignas(64) std::atomic<char *> _next; // bump pointer; only moves forward
    std::atomic<size_t> _allocated_bytes{0};      // alloc minus dealloc — "live" bytes
    std::atomic<size_t> _peak_allocated_bytes{0}; // max value of _allocated_bytes since last reset_peak
    std::atomic<size_t> _total_allocated_bytes{0}; // cumulative alloc only — "ever allocated" bytes
    // try_allocate calls the live limit allowed but the mapping could not serve. Written only on that path, so the
    // line's hot traffic is unchanged.
    std::atomic<size_t> _mapping_full_count{0};
};

// A field added to line 0 that does not fit pushes the atomics to the next line, and this fails.
static_assert(alignof(NumaMonotonicResource) == 64, "NumaMonotonicResource must start on a cache line");
static_assert(sizeof(NumaMonotonicResource) == 128, "NumaMonotonicResource must be exactly two cache lines");

namespace hyrise
{
class MemPoolManager
{
  public:
    size_t create_pool(uint64_t size, int numa_node, bool serialize = false, bool prefault = false);
    std::shared_ptr<NumaMonotonicResource> get_pool(const size_t pool_id);
    bool exists(const size_t pool_id) const
    {
        return _pools.find(pool_id) != _pools.end();
    }
    void delete_pool(const size_t pool_id)
    {
        auto it = _pools.find(pool_id);
        Assertf(it != _pools.end(), "Trying to delete non-existing pool %lu\n", pool_id);
        Assertf(it->second.use_count() == 1, "Pool has %d sharers left, not 1", it->second.use_count());
        _pools.erase(pool_id);
    }

    void reset_pool(const size_t pool_id)
    {
        auto it = _pools.find(pool_id);
        Assertf(it != _pools.end(), "Trying to reset non-existing pool %lu\n", pool_id);
        it->second->reset();
    }

    void print_status() const
    {
        std::unordered_map<size_t, size_t> size_by_numa;

        std::cout << "Original Table Pools:\n";
        for (const auto &[pool_id, pool] : _pools)
        {
            std::cout << "  Pool ID: " << pool_id
                      << ", Size: " << pool->size() << " bytes"
                      << ", Allocated: " << pool->allocated_bytes() << " bytes"
                      << ", NUMA Node: " << pool->numa_node() << "\n";

            if (size_by_numa.find(pool->numa_node()) == size_by_numa.end())
            {
                size_by_numa[pool->numa_node()] = 0;
            }
            size_by_numa[pool->numa_node()] += pool->allocated_bytes();
        }
        std::cout << "Total allocated bytes by NUMA node:\n";
        for (const auto &[numa_node, total_bytes] : size_by_numa)
        {
            std::cout << "  NUMA Node " << numa_node << ": " << total_bytes << " bytes\n";
        }
    }

  private:
    size_t unique_pool_id()
    {
        return _unique_pool_id++;
    }

    std::unordered_map<size_t, std::shared_ptr<NumaMonotonicResource>> _pools;
    size_t _unique_pool_id{0};
};
} // namespace hyrise