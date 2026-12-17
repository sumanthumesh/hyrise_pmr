#pragma once

#include <atomic>
#include <cstddef>
#include <memory_resource>

class NumaMonotonicResource;

namespace hyrise
{

/**
 * The memory resource handed out under MemManager's Greedy strategy (by pick_runtime_exec_resource() and as the
 * default resource). It decides placement per allocation, taking the requested size into account:
 *   1. local execution pool, if its live bytes plus the request stay within the local limit and the pool's mapping
 *      has room left;
 *   2. otherwise the remote execution pool, under the same two conditions with the remote limit;
 *   3. otherwise std::bad_alloc.
 * Because the decision is made on every allocation, an operator that obtains its resource once still never pushes
 * the local pool past its limit, and a growing vector is re-placed on each reallocation.
 *
 * The limits are capacities minus whatever else occupies the node (migrated columns, other MemManager pools), as
 * computed by MemManager when the strategy, the capacities, or the migrated-column sizes (`hsh mem_usage`) change.
 *
 * The pools are referenced, not owned: as with the default resource before, pools 2 and 3 must not be deleted while
 * the Greedy strategy is active.
 *
 * alignas(64): every allocation and deallocation reads its fields, so it gets a cache line to itself instead
 * of sharing lines with whatever the allocator puts next to it (HANDOFF §21).
 */
class alignas(64) GreedyResource : public std::pmr::memory_resource
{
  public:
    void set_pools(NumaMonotonicResource *local_pool, NumaMonotonicResource *remote_pool);
    void set_limits(std::size_t local_live_limit, std::size_t remote_live_limit);

    std::size_t local_live_limit() const
    {
        return _local_live_limit.load(std::memory_order_relaxed);
    }
    std::size_t remote_live_limit() const
    {
        return _remote_live_limit.load(std::memory_order_relaxed);
    }
    // Live bytes of the local and remote pools, which do_allocate checks against the limits. 0 before set_pools.
    std::size_t local_live_bytes() const;
    std::size_t remote_live_bytes() const;

  protected:
    void *do_allocate(std::size_t bytes, std::size_t alignment) override;
    void do_deallocate(void *pointer, std::size_t bytes, std::size_t alignment) override;
    bool do_is_equal(const std::pmr::memory_resource &other) const noexcept override;

  private:
    NumaMonotonicResource *_local_pool{nullptr};
    NumaMonotonicResource *_remote_pool{nullptr};
    // Atomic because the console may update them while workers read them; relaxed loads cost nothing extra.
    std::atomic<std::size_t> _local_live_limit{0};
    std::atomic<std::size_t> _remote_live_limit{0};
};

static_assert(alignof(GreedyResource) == 64, "GreedyResource must start on a cache line");
static_assert(sizeof(GreedyResource) == 64, "GreedyResource must fit in one cache line");

} // namespace hyrise
