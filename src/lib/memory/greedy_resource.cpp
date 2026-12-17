#include "greedy_resource.hpp"

#include <iostream>
#include <new>

#include "storage/mem_pool.hpp"
#include "utils/debug_util.hpp"

namespace hyrise
{

void GreedyResource::set_pools(NumaMonotonicResource *local_pool, NumaMonotonicResource *remote_pool)
{
    _local_pool = local_pool;
    _remote_pool = remote_pool;
}

void GreedyResource::set_limits(std::size_t local_live_limit, std::size_t remote_live_limit)
{
    _local_live_limit.store(local_live_limit, std::memory_order_relaxed);
    _remote_live_limit.store(remote_live_limit, std::memory_order_relaxed);
}

std::size_t GreedyResource::local_live_bytes() const
{
    return _local_pool ? _local_pool->allocated_bytes() : 0;
}

std::size_t GreedyResource::remote_live_bytes() const
{
    return _remote_pool ? _remote_pool->allocated_bytes() : 0;
}

void *GreedyResource::do_allocate(std::size_t bytes, std::size_t alignment)
{
    if (auto *pointer = _local_pool->try_allocate(bytes, alignment, _local_live_limit.load(std::memory_order_relaxed)))
    {
        return pointer;
    }
    if (auto *pointer = _remote_pool->try_allocate(bytes, alignment, _remote_live_limit.load(std::memory_order_relaxed)))
    {
        return pointer;
    }

    std::cerr << "GreedyResource: cannot place " << bytes << " bytes. Local pool: " << _local_pool->allocated_bytes()
              << " live bytes of " << local_live_limit() << " allowed, " << _local_pool->size() - _local_pool->bump_ptr_offset()
              << " bytes left in its mapping. Remote pool: " << _remote_pool->allocated_bytes() << " live bytes of "
              << remote_live_limit() << " allowed, " << _remote_pool->size() - _remote_pool->bump_ptr_offset()
              << " bytes left in its mapping.\n";
    std::cerr << print_backtrace() << std::endl;
    throw std::bad_alloc{};
}

void GreedyResource::do_deallocate(void *pointer, std::size_t bytes, std::size_t alignment)
{
    // Every pointer handed out came from one of the two pools; each pool is one contiguous mapping.
    if (_local_pool->contains(pointer))
    {
        _local_pool->deallocate(pointer, bytes, alignment);
    }
    else
    {
        _remote_pool->deallocate(pointer, bytes, alignment);
    }
}

bool GreedyResource::do_is_equal(const std::pmr::memory_resource &other) const noexcept
{
    return this == &other;
}

} // namespace hyrise
