#include "mem_pool.hpp"

#include <cassert>
#include <iostream>
#include <memory_resource>
#include <numa.h>
#include "numaif.h"
#include <vector>
#include <cerrno>
#include <stdexcept>
#include <algorithm>
#include <array>
#include <limits>
#include <string>
#include <atomic>
#include <cstring>
#include <thread>

#include <fcntl.h>
#include <linux/ioctl.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <unistd.h>

#ifdef HYRISE_WITH_JEMALLOC
#include <jemalloc/jemalloc.h>
#endif

using namespace hyrise;

namespace
{
constexpr std::size_t HUGE_PAGE_SIZE = std::size_t{2} << 20;
constexpr std::size_t SMALL_PAGE_SIZE = std::size_t{4} << 10;
constexpr std::size_t BITS_PER_MASK_WORD = 8 * sizeof(unsigned long);

// Prefault for pools below one huge page (4 KiB pages): one byte per page. At most 511 pages, so this runs on the
// calling thread; starting threads would cost more than the faults.
void prefault_small(char *base, std::size_t bytes)
{
    for (auto offset = std::size_t{0}; offset < bytes; offset += SMALL_PAGE_SIZE)
    {
        base[offset] = 0;
    }
}

// Write one byte into every huge page of [base, base + bytes) so the pages are faulted in
// (and, thanks to the preceding mbind, placed on the target node) before anybody copies data
// into the pool. Done in parallel because faulting is the dominant cost of a fresh pool.
void prefault_parallel(char *base, std::size_t bytes)
{
    const auto page_count = bytes / HUGE_PAGE_SIZE;
    if (page_count == 0)
    {
        return;
    }

    // Faulting is bandwidth-bound; a handful of threads saturates it.
    auto thread_count = std::min({std::size_t{std::max(1u, std::thread::hardware_concurrency())}, page_count,
                                  std::size_t{16}});

    auto threads = std::vector<std::thread>{};
    threads.reserve(thread_count);
    const auto pages_per_thread = (page_count + thread_count - 1) / thread_count;

    for (auto thread_id = std::size_t{0}; thread_id < thread_count; ++thread_id)
    {
        const auto first_page = thread_id * pages_per_thread;
        const auto last_page = std::min(first_page + pages_per_thread, page_count);
        if (first_page >= last_page)
        {
            break;
        }
        threads.emplace_back([base, first_page, last_page] {
            for (auto page = first_page; page < last_page; ++page)
            {
                base[page * HUGE_PAGE_SIZE] = 0;
            }
        });
    }

    for (auto &thread : threads)
    {
        thread.join();
    }
}
} // namespace

bool NumaMonotonicResource::track_peak = false;
thread_local bool NumaMonotonicResource::expect_exhaustion = false;

#ifdef HYRISE_WITH_JEMALLOC
namespace
{
// Memory reuse (NumaMonotonicResource::enable_reuse): one jemalloc arena per pool, whose extents come from the pool's
// mapping. jemalloc passes &hooks back to every hook, which finds the pool from it.
struct PoolExtentHooks
{
    extent_hooks_t hooks;
    NumaMonotonicResource *pool;
};

void *extent_alloc_hook(extent_hooks_t *extent_hooks, void *new_addr, size_t size, size_t alignment, bool *zero,
                        bool *commit, unsigned /*arena_index*/)
{
    // Extents are only carved from the unused tail of the mapping; growing an extent in place is not supported.
    if (new_addr != nullptr)
    {
        return nullptr;
    }
    auto *pointer = reinterpret_cast<PoolExtentHooks *>(extent_hooks)->pool->claim_extent(size, alignment);
    if (pointer && *zero)
    {
        // Fresh parts of the mapping are zero, but the pool may have been used before reuse was turned on.
        std::memset(pointer, 0, size);
    }
    *commit = true;
    return pointer;
}

// true opts out: jemalloc keeps the extent ("retained") and reuses it. The memory belongs to the mapping.
bool extent_dalloc_hook(extent_hooks_t * /*hooks*/, void * /*addr*/, size_t /*size*/, bool /*committed*/,
                        unsigned /*arena_index*/)
{
    return true;
}

void extent_destroy_hook(extent_hooks_t * /*hooks*/, void * /*addr*/, size_t /*size*/, bool /*committed*/,
                         unsigned /*arena_index*/)
{
}

// The mapping stays committed: commit succeeds (false), decommit opts out (true). No purge hooks: decay is off.
bool extent_commit_hook(extent_hooks_t * /*hooks*/, void * /*addr*/, size_t /*size*/, size_t /*offset*/,
                        size_t /*length*/, unsigned /*arena_index*/)
{
    return false;
}

bool extent_decommit_hook(extent_hooks_t * /*hooks*/, void * /*addr*/, size_t /*size*/, size_t /*offset*/,
                          size_t /*length*/, unsigned /*arena_index*/)
{
    return true;
}

// All extents lie in one contiguous mapping, so any split or merge is fine (false = success).
bool extent_split_hook(extent_hooks_t * /*hooks*/, void * /*addr*/, size_t /*size*/, size_t /*size_a*/,
                       size_t /*size_b*/, bool /*committed*/, unsigned /*arena_index*/)
{
    return false;
}

bool extent_merge_hook(extent_hooks_t * /*hooks*/, void * /*addr_a*/, size_t /*size_a*/, void * /*addr_b*/,
                       size_t /*size_b*/, bool /*committed*/, unsigned /*arena_index*/)
{
    return false;
}

// Explicit tcaches. A tcache caches one arena's memory and must not be used by two threads at once, so every thread
// has one per arena. They are destroyed when the thread exits or when the arena is destroyed (jemalloc requires all
// tcaches used with an arena to be flushed before). An arena's generation changes when it is destroyed, which tells
// threads that their tcache for that index is gone (jemalloc reuses the indices of destroyed arenas).
constexpr auto MAX_ARENAS = size_t{4096};
constexpr auto NO_TCACHE = std::numeric_limits<unsigned>::max();

struct ArenaRegistry
{
    std::mutex mutex;
    std::array<std::atomic<uint32_t>, MAX_ARENAS> generations{};
    // Per arena: the tcaches used with it, and its hooks, which must outlive it.
    std::unordered_map<unsigned, std::vector<unsigned>> tcaches;
    std::unordered_map<unsigned, std::unique_ptr<PoolExtentHooks>> hooks;
};

// Never destroyed: threads may exit, and give back their tcaches, after static destruction.
ArenaRegistry &arena_registry()
{
    static auto *const registry = new ArenaRegistry{};
    return *registry;
}

void destroy_tcache(unsigned tcache)
{
    mallctl("tcache.destroy", nullptr, nullptr, &tcache, sizeof(tcache));
}

struct ThreadTcaches
{
    struct Entry
    {
        unsigned arena;
        uint32_t generation;
        unsigned tcache;
    };
    std::vector<Entry> entries;

    ThreadTcaches() = default;
    ThreadTcaches(const ThreadTcaches &) = delete;
    ThreadTcaches &operator=(const ThreadTcaches &) = delete;

    ~ThreadTcaches()
    {
        auto &registry = arena_registry();
        const auto lock = std::lock_guard<std::mutex>{registry.mutex};
        for (const auto &entry : entries)
        {
            // A tcache of an older generation was destroyed with its arena.
            if (entry.tcache == NO_TCACHE ||
                registry.generations[entry.arena].load(std::memory_order_relaxed) != entry.generation)
            {
                continue;
            }
            auto &arena_tcaches = registry.tcaches[entry.arena];
            arena_tcaches.erase(std::remove(arena_tcaches.begin(), arena_tcaches.end(), entry.tcache),
                                arena_tcaches.end());
            destroy_tcache(entry.tcache);
        }
    }
};

thread_local ThreadTcaches thread_tcaches;

// mallocx/dallocx flags for `arena` with this thread's tcache for it (created on first use).
int arena_flags(const unsigned arena)
{
    auto &registry = arena_registry();
    const auto generation = registry.generations[arena].load(std::memory_order_acquire);
    auto *entry = static_cast<ThreadTcaches::Entry *>(nullptr);
    for (auto &candidate : thread_tcaches.entries)
    {
        if (candidate.arena == arena)
        {
            entry = &candidate;
            break;
        }
    }
    if (!entry || entry->generation != generation)
    {
        auto tcache = NO_TCACHE;
        {
            const auto lock = std::lock_guard<std::mutex>{registry.mutex};
            auto size = sizeof(tcache);
            if (mallctl("tcache.create", &tcache, &size, nullptr, 0) == 0)
            {
                registry.tcaches[arena].push_back(tcache);
            }
            else
            {
                // Out of tcache IDs: allocate without a tcache (slower, still correct).
                tcache = NO_TCACHE;
            }
        }
        if (entry)
        {
            *entry = {arena, generation, tcache};
        }
        else
        {
            entry = &thread_tcaches.entries.emplace_back(ThreadTcaches::Entry{arena, generation, tcache});
        }
    }
    return MALLOCX_ARENA(arena) | (entry->tcache == NO_TCACHE ? MALLOCX_TCACHE_NONE : MALLOCX_TCACHE(entry->tcache));
}
} // namespace
#endif

void *NumaMonotonicResource::_arena_allocate(std::size_t bytes, std::size_t alignment)
{
#ifdef HYRISE_WITH_JEMALLOC
    // mallocx does not take size 0.
    return mallocx(std::max(bytes, std::size_t{1}), arena_flags(_arena_index) | MALLOCX_ALIGN(alignment));
#else
    Fail("Memory reuse needs jemalloc");
#endif
}

void NumaMonotonicResource::_arena_deallocate(void *p)
{
#ifdef HYRISE_WITH_JEMALLOC
    // jemalloc looks the size up itself; the caller's size only updates the live-byte count.
    dallocx(p, arena_flags(_arena_index));
#else
    Fail("Memory reuse needs jemalloc");
#endif
}

void NumaMonotonicResource::enable_reuse()
{
#ifdef HYRISE_WITH_JEMALLOC
    if (_arena_index != 0)
    {
        return;
    }
    const auto live = _allocated_bytes.load(std::memory_order_acquire);
    Assertf(live == 0, "enable_reuse called with %lu live bytes in the pool\n", live);
    // Everything the bump pointer handed out is dead, so the arena starts at the beginning of the mapping. Creating
    // the arena already claims memory for jemalloc's metadata.
    _next.store(_buffer, std::memory_order_release);

    auto hooks = std::make_unique<PoolExtentHooks>();
    hooks->hooks = extent_hooks_t{extent_alloc_hook,  extent_dalloc_hook,   extent_destroy_hook,
                                  extent_commit_hook, extent_decommit_hook, nullptr,
                                  nullptr,            extent_split_hook,    extent_merge_hook};
    hooks->pool = this;
    auto *hooks_pointer = &hooks->hooks;

    auto &registry = arena_registry();
    const auto lock = std::lock_guard<std::mutex>{registry.mutex};
    auto arena = unsigned{0};
    auto arena_size = sizeof(arena);
    const auto create_error = mallctl("arenas.create", &arena, &arena_size, &hooks_pointer, sizeof(hooks_pointer));
    Assertf(create_error == 0, "arenas.create failed with error %d\n", create_error);
    Assertf(arena > 0 && arena < MAX_ARENAS, "arenas.create returned arena %u, outside 1..%zu\n", arena, MAX_ARENAS - 1);
    // Purge right away. With these hooks a purge gives nothing back to the OS (decommit opts out, no purge hooks), so
    // the pages stay faulted in; it moves freed extents from the dirty set, where jemalloc merges small extents only
    // when they are purged and picks best fit, to the retained set, which it merges immediately and reuses first fit.
    // With purging off (-1), the footprint grew by ~380 MiB per pass of the 21 TPC-H queries at SF 1 and dirty
    // memory was not reused; with 0 it stayed at 287 MiB (largest query peak 230 MiB). HANDOFF §42.
    for (const auto *const decay : {"dirty_decay_ms", "muzzy_decay_ms"})
    {
        auto immediately = ssize_t{0};
        const auto name = "arena." + std::to_string(arena) + "." + decay;
        const auto decay_error = mallctl(name.c_str(), nullptr, nullptr, &immediately, sizeof(immediately));
        Assertf(decay_error == 0, "Setting %s failed with error %d\n", name.c_str(), decay_error);
    }
    // When no retained extent fits a request, jemalloc claims a new extent from the hooks, and by default each claim is
    // one size class larger than the previous one, whatever the request (2 MiB, 2.5 MiB, ..., 5 GiB, 6 GiB, ...). At
    // SF 10 that made late misses cost GiBs: a lock-step batch with a 235 MiB peak claimed 3 GiB, and the arena grew
    // to 3x the bump pool size. With the limit at 2 MiB, a claim is the smallest size class that holds the request (at
    // least 2 MiB); the rest of it is retained and reused. Claims are contiguous in the mapping, so jemalloc merges
    // them like one large extent. HANDOFF §43.
    const auto grow_limit_name = "arena." + std::to_string(arena) + ".retain_grow_limit";
    auto grow_limit = size_t{2} << 20;
    const auto grow_limit_error = mallctl(grow_limit_name.c_str(), nullptr, nullptr, &grow_limit, sizeof(grow_limit));
    Assertf(grow_limit_error == 0, "Setting %s failed with error %d\n", grow_limit_name.c_str(), grow_limit_error);
    registry.hooks[arena] = std::move(hooks);
    _arena_index = arena;
#else
    Fail("Memory reuse needs jemalloc (HYRISE_WITH_JEMALLOC)");
#endif
}

std::string NumaMonotonicResource::arena_stats() const
{
#ifdef HYRISE_WITH_JEMALLOC
    if (_arena_index == 0)
    {
        return {};
    }
    // Statistics are snapshots taken when the epoch advances.
    auto epoch = uint64_t{1};
    auto epoch_size = sizeof(epoch);
    mallctl("epoch", &epoch, &epoch_size, &epoch, epoch_size);
    const auto read = [&](const std::string &name)
    {
        auto value = size_t{0};
        auto size = sizeof(value);
        return mallctl(name.c_str(), &value, &size, nullptr, 0) == 0 ? value : size_t{0};
    };
    auto page = size_t{0};
    auto page_size_size = sizeof(page);
    mallctl("arenas.page", &page, &page_size_size, nullptr, 0);
    const auto prefix = "stats.arenas." + std::to_string(_arena_index) + ".";
    const auto mib = [](const size_t bytes) { return std::to_string(bytes >> 20) + " MiB"; };
    return "arena " + std::to_string(_arena_index) + ": active " + mib(read(prefix + "pactive") * page) + ", dirty " +
           mib(read(prefix + "pdirty") * page) + ", muzzy " + mib(read(prefix + "pmuzzy") * page) + ", retained " +
           mib(read(prefix + "retained")) + ", mapped " + mib(read(prefix + "mapped")) + ", claimed from the pool " +
           mib(bump_ptr_offset());
#else
    return {};
#endif
}

void NumaMonotonicResource::disable_reuse()
{
    if (_arena_index == 0)
    {
        return;
    }
    const auto live = _allocated_bytes.load(std::memory_order_acquire);
    Assertf(live == 0, "disable_reuse called with %lu live bytes in the pool\n", live);
    _destroy_arena();
    // The arena is gone, and with it every claim on the mapping.
    _next.store(_buffer, std::memory_order_release);
}

void NumaMonotonicResource::_destroy_arena()
{
#ifdef HYRISE_WITH_JEMALLOC
    if (_arena_index == 0)
    {
        return;
    }
    auto &registry = arena_registry();
    const auto lock = std::lock_guard<std::mutex>{registry.mutex};
    for (const auto tcache : registry.tcaches[_arena_index])
    {
        destroy_tcache(tcache);
    }
    registry.tcaches.erase(_arena_index);
    registry.generations[_arena_index].fetch_add(1, std::memory_order_release);
    // Also called from the destructor, so no Assert: report and go on.
    const auto name = "arena." + std::to_string(_arena_index) + ".destroy";
    const auto error = mallctl(name.c_str(), nullptr, nullptr, nullptr, 0);
    if (error != 0)
    {
        std::cerr << name << " failed with error " << error << "\n";
    }
    // Only now: jemalloc calls the hooks while destroying the arena.
    registry.hooks.erase(_arena_index);
    _arena_index = 0;
#endif
}

// Allocate raw memory on a given NUMA node.
//
// Deliberately does NOT use numa_alloc_onnode: that hands back a plain 4 KiB-page mapping, and on
// hosts where transparent hugepages are set to "madvise" (the common default) every byte written
// into a fresh pool costs a 4 KiB fault. That alone caps migration throughput at ~1.5-2 GB/s.
// Instead we map a 2 MiB-aligned region, ask for THP explicitly, bind it to the target node, and
// pre-fault it in parallel, so the actual segment copies hit warm, huge-page-backed memory.
// Requests below 2 MiB are the exception: they get a plain mapping on 4 KiB pages (THP explicitly
// disabled), since a huge page would be mostly empty.
//
// `prefault` is opt-in because it eagerly commits the whole mapping: right for a pool sized to the
// data that is about to fill it, wrong for a deliberately oversized pool (`hsh new_mem 64000000000`)
// that would otherwise only occupy what it actually uses. THP is requested either way (for 2 MiB and up).
//
// Returns the mapping, whose size is the requested size rounded up to a whole page (2 MiB, or 4 KiB
// below 2 MiB). The caller must release it with free_numa_allocation (NOT numa_free).
NumaAllocation allocate_on_numa_node(std::size_t bytes, int node, bool prefault)
{
    if (numa_available() < 0)
    {
        std::cerr << "NUMA not available on this system\n";
        std::abort();
    }
    if (node < 0 || node > numa_max_node())
    {
        std::cerr << "Invalid NUMA node " << node
                  << " (valid: 0.." << numa_max_node() << ")\n";
        std::abort();
    }
    if (bytes == 0)
    {
        return NumaAllocation{};
    }

    // Pools smaller than a huge page use 4 KiB pages: a 2 MiB page for a column of a few hundred bytes would be
    // almost entirely empty (TPC-DS SF 10 has 256 such columns, 57 MiB of data that took 512 MiB of huge pages).
    const auto use_huge_pages = numa_allocation_uses_huge_pages(bytes);
    const auto page_size = use_huge_pages ? HUGE_PAGE_SIZE : SMALL_PAGE_SIZE;
    const auto mapped_size = (bytes + page_size - 1) & ~(page_size - 1);

    char *aligned = nullptr;
    if (use_huge_pages)
    {
        // Over-map by one huge page so we can hand back a 2 MiB-aligned start: the kernel only backs a
        // region with huge pages on 2 MiB-aligned boundaries, so an unaligned start silently degrades
        // most of the mapping to 4 KiB pages.
        auto *raw = static_cast<char *>(mmap(nullptr, mapped_size + HUGE_PAGE_SIZE, PROT_READ | PROT_WRITE,
                                             MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0));
        if (raw == MAP_FAILED)
        {
            std::cerr << "Failed to map " << bytes << " bytes for node " << node << ": " << std::strerror(errno) << "\n";
            std::abort();
        }

        aligned = reinterpret_cast<char *>((reinterpret_cast<std::uintptr_t>(raw) + HUGE_PAGE_SIZE - 1) &
                                           ~(static_cast<std::uintptr_t>(HUGE_PAGE_SIZE) - 1));
        // Trim the slack on both sides so the mapping is exactly [aligned, aligned + mapped_size).
        if (aligned > raw)
        {
            munmap(raw, static_cast<std::size_t>(aligned - raw));
        }
        auto *tail = aligned + mapped_size;
        auto *raw_end = raw + mapped_size + HUGE_PAGE_SIZE;
        if (raw_end > tail)
        {
            munmap(tail, static_cast<std::size_t>(raw_end - tail));
        }

        if (madvise(aligned, mapped_size, MADV_HUGEPAGE) != 0)
        {
            // Not fatal: the pool still works, just with 4 KiB pages and the old throughput.
            std::cerr << "madvise(MADV_HUGEPAGE) failed: " << std::strerror(errno) << "\n";
        }
    }
    else
    {
        // mmap returns page-aligned memory, so no over-mapping is needed.
        auto *raw = static_cast<char *>(mmap(nullptr, mapped_size, PROT_READ | PROT_WRITE,
                                             MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0));
        if (raw == MAP_FAILED)
        {
            std::cerr << "Failed to map " << bytes << " bytes for node " << node << ": " << std::strerror(errno) << "\n";
            std::abort();
        }
        aligned = raw;

        // Keeps the pool on 4 KiB pages also where transparent hugepages are set to "always" (the kernel may merge
        // neighbouring small pools into one mapping and back it with huge pages).
        if (madvise(aligned, mapped_size, MADV_NOHUGEPAGE) != 0)
        {
            std::cerr << "madvise(MADV_NOHUGEPAGE) failed: " << std::strerror(errno) << "\n";
        }
    }

    // Bind before faulting -- the node is chosen at fault time, so the order matters. Note that this
    // is also why MAP_POPULATE cannot be used above: it would fault the pages in before the bind.
    const auto node_count = static_cast<std::size_t>(numa_max_node()) + 1;
    auto node_mask = std::vector<unsigned long>((node_count + BITS_PER_MASK_WORD - 1) / BITS_PER_MASK_WORD, 0UL);
    node_mask[static_cast<std::size_t>(node) / BITS_PER_MASK_WORD] |=
        1UL << (static_cast<std::size_t>(node) % BITS_PER_MASK_WORD);
    if (mbind(aligned, mapped_size, MPOL_BIND, node_mask.data(), node_count + 1, MPOL_MF_STRICT) != 0)
    {
        std::cerr << "mbind of " << mapped_size << " bytes to node " << node << " failed: " << std::strerror(errno)
                  << "\n";
        std::abort();
    }

    if (prefault)
    {
        if (use_huge_pages)
        {
            prefault_parallel(aligned, mapped_size);
        }
        else
        {
            prefault_small(aligned, mapped_size);
        }
    }

    return NumaAllocation{aligned, mapped_size};
}

void free_numa_allocation(const NumaAllocation &allocation)
{
    if (allocation.ptr && allocation.size)
    {
        munmap(allocation.ptr, allocation.size);
    }
}

bool numa_allocation_uses_huge_pages(std::size_t bytes)
{
    return bytes >= HUGE_PAGE_SIZE;
}

std::size_t NumaMonotonicResource::used_bytes() const
{
    const auto page_size = _huge_pages ? HUGE_PAGE_SIZE : SMALL_PAGE_SIZE;
    return std::min(_size, (bump_ptr_offset() + page_size - 1) & ~(page_size - 1));
}

PageMoveResult NumaMonotonicResource::move_pages_to_nodes(
    const std::vector<std::pair<NumaMonotonicResource *, int>> &moves, std::size_t thread_count)
{
    auto result = PageMoveResult{};

    // A piece of one pool's used part that one thread moves with one or a few move_pages() calls: up to 32 huge pages
    // (64 MiB), so that a large pool is spread over the threads, or a whole pool on 4 KiB pages (below 2 MiB).
    struct Unit
    {
        std::size_t move_index;
        char *begin;
        std::size_t bytes;
    };
    constexpr auto HUGE_PAGES_PER_UNIT = std::size_t{32};
    auto units = std::vector<Unit>{};

    // 1. Per pool, serially: rebind and release the unused tail. mbind without MPOL_MF_MOVE only changes the policy;
    //    with it, mbind would move the data too, but one large call stalls page faults in all other threads of the
    //    process for milliseconds (HANDOFF §18.3), and it cannot be spread over threads.
    const auto node_count = static_cast<std::size_t>(numa_max_node()) + 1;
    for (auto move_index = std::size_t{0}; move_index < moves.size(); ++move_index)
    {
        auto *pool = moves[move_index].first;
        const auto node = moves[move_index].second;
        if (pool->_size == 0 || pool->_numa_node == node)
        {
            continue;
        }
        auto node_mask = std::vector<unsigned long>((node_count + BITS_PER_MASK_WORD - 1) / BITS_PER_MASK_WORD, 0UL);
        node_mask[static_cast<std::size_t>(node) / BITS_PER_MASK_WORD] |=
            1UL << (static_cast<std::size_t>(node) % BITS_PER_MASK_WORD);
        if (mbind(pool->_buffer, pool->_size, MPOL_BIND, node_mask.data(), node_count + 1, 0) != 0)
        {
            std::cerr << "mbind of a pool to node " << node << " failed: " << std::strerror(errno) << "\n";
        }

        const auto used = pool->used_bytes();
        if (used < pool->_size && madvise(pool->_buffer + used, pool->_size - used, MADV_DONTNEED) != 0)
        {
            std::cerr << "madvise(MADV_DONTNEED) of a pool's unused tail failed: " << std::strerror(errno) << "\n";
        }
        result.bytes += used;

        const auto unit_bytes = pool->_huge_pages ? HUGE_PAGES_PER_UNIT * HUGE_PAGE_SIZE : used;
        for (auto offset = std::size_t{0}; offset < used; offset += unit_bytes)
        {
            units.push_back({move_index, pool->_buffer + offset, std::min(unit_bytes, used - offset)});
        }
    }

    // 2. Move the units in parallel.
    auto pages_not_moved = std::vector<std::atomic<std::size_t>>(moves.size());
    auto small_page_blocks = std::atomic<std::size_t>{0};
    auto next_unit = std::atomic<std::size_t>{0};

    const auto worker = [&]
    {
        auto pages = std::vector<void *>{};
        auto nodes = std::vector<int>{};
        auto status = std::vector<int>{};
        auto failed = std::vector<void *>{};

        // Moves `pages` to `node`; appends the ones that did not get there to `failed`. -ENOENT (never touched) and
        // -EFAULT (no page of its own, e.g. the zero page) are not failures: such a page is faulted in on the new node
        // when it is written.
        const auto move = [&](const int node)
        {
            nodes.assign(pages.size(), node);
            status.assign(pages.size(), 0);
            if (move_pages(0, pages.size(), pages.data(), nodes.data(), status.data(), MPOL_MF_MOVE) < 0)
            {
                failed.insert(failed.end(), pages.begin(), pages.end());
                return;
            }
            for (auto index = std::size_t{0}; index < pages.size(); ++index)
            {
                const auto page_status = status[index];
                if (page_status == node || page_status == -ENOENT || page_status == -EFAULT)
                {
                    continue;
                }
                failed.push_back(pages[index]);
            }
        };

        for (;;)
        {
            const auto unit_index = next_unit.fetch_add(1, std::memory_order_relaxed);
            if (unit_index >= units.size())
            {
                return;
            }
            const auto &unit = units[unit_index];
            auto *pool = moves[unit.move_index].first;
            const auto node = moves[unit.move_index].second;
            failed.clear();

            if (!pool->_huge_pages)
            {
                pages.clear();
                for (auto offset = std::size_t{0}; offset < unit.bytes; offset += SMALL_PAGE_SIZE)
                {
                    pages.push_back(unit.begin + offset);
                }
                move(node);
            }
            else
            {
                // One address per 2 MiB block: for a huge page, that moves the whole page.
                const auto block_count = unit.bytes / HUGE_PAGE_SIZE;
                pages.clear();
                for (auto block = std::size_t{0}; block < block_count; ++block)
                {
                    pages.push_back(unit.begin + block * HUGE_PAGE_SIZE);
                }
                move(node);
                auto first_page_failed = std::vector<bool>(block_count, false);
                for (auto *page : failed)
                {
                    first_page_failed[static_cast<std::size_t>(static_cast<char *>(page) - unit.begin) /
                                      HUGE_PAGE_SIZE] = true;
                }
                failed.clear();

                // A block that was not one huge page consists of 4 KiB pages, of which only the first has moved. It
                // is recognized by its last 4 KiB page not being on the target node (move_pages() without target
                // nodes only reports), and is then moved 4 KiB page by page (again from its first page, which also
                // retries a huge page whose move failed).
                pages.clear();
                for (auto block = std::size_t{0}; block < block_count; ++block)
                {
                    pages.push_back(unit.begin + (block + 1) * HUGE_PAGE_SIZE - SMALL_PAGE_SIZE);
                }
                status.assign(pages.size(), 0);
                if (move_pages(0, pages.size(), pages.data(), nullptr, status.data(), 0) != 0)
                {
                    status.assign(pages.size(), -1); // Unknown: treat every block as unmoved.
                }
                auto block_pages = std::vector<void *>{};
                for (auto block = std::size_t{0}; block < block_count; ++block)
                {
                    if (status[block] == node)
                    {
                        continue;
                    }
                    if (!first_page_failed[block])
                    {
                        small_page_blocks.fetch_add(1, std::memory_order_relaxed);
                    }
                    auto *block_begin = unit.begin + block * HUGE_PAGE_SIZE;
                    for (auto offset = std::size_t{0}; offset < HUGE_PAGE_SIZE; offset += SMALL_PAGE_SIZE)
                    {
                        block_pages.push_back(block_begin + offset);
                    }
                }
                if (!block_pages.empty())
                {
                    pages = std::move(block_pages);
                    move(node);
                }
            }

            // One retry for pages the kernel could not move right away (e.g. -EBUSY while briefly pinned).
            if (!failed.empty())
            {
                pages = failed;
                failed.clear();
                move(node);
                pages_not_moved[unit.move_index].fetch_add(failed.size(), std::memory_order_relaxed);
            }
        }
    };

    const auto threads_to_use = std::max(std::size_t{1}, std::min(thread_count, units.size()));
    auto threads = std::vector<std::thread>{};
    threads.reserve(threads_to_use - 1);
    for (auto thread_index = std::size_t{1}; thread_index < threads_to_use; ++thread_index)
    {
        threads.emplace_back(worker);
    }
    worker();
    for (auto &thread : threads)
    {
        thread.join();
    }

    // 3. Record the new node of every pool that moved completely.
    for (auto move_index = std::size_t{0}; move_index < moves.size(); ++move_index)
    {
        const auto not_moved = pages_not_moved[move_index].load(std::memory_order_relaxed);
        result.pages_not_moved += not_moved;
        if (not_moved == 0)
        {
            moves[move_index].first->_numa_node = moves[move_index].second;
        }
    }
    result.small_page_blocks = small_page_blocks.load(std::memory_order_relaxed);
    return result;
}

namespace
{
// The PAGEMAP_SCAN ioctl of /proc/PID/pagemap (Linux 6.7, <linux/fs.h>), declared here because the kernel headers
// this is built against may predate it.
struct PagemapRegion
{
    std::uint64_t start;
    std::uint64_t end;
    std::uint64_t categories;
};
struct PagemapScanArg
{
    std::uint64_t size;
    std::uint64_t flags;
    std::uint64_t start;
    std::uint64_t end;
    std::uint64_t walk_end;
    std::uint64_t vec;
    std::uint64_t vec_len;
    std::uint64_t max_pages;
    std::uint64_t category_inverted;
    std::uint64_t category_mask;
    std::uint64_t category_anyof_mask;
    std::uint64_t return_mask;
};
constexpr auto PAGEMAP_SCAN_REQUEST = _IOWR('f', 16, PagemapScanArg);
constexpr auto PAGEMAP_PAGE_IS_HUGE = std::uint64_t{1} << 6; // PMD-mapped THP or hugetlb
} // namespace

std::optional<std::size_t> NumaMonotonicResource::used_bytes_on_huge_pages() const
{
    if (!_huge_pages)
    {
        return std::nullopt;
    }
    const auto fd = open("/proc/self/pagemap", O_RDONLY | O_CLOEXEC);
    if (fd < 0)
    {
        return std::nullopt;
    }
    const auto end = reinterpret_cast<std::uint64_t>(_buffer) + used_bytes();
    auto regions = std::vector<PagemapRegion>(64);
    auto arg = PagemapScanArg{};
    arg.size = sizeof(arg);
    arg.start = reinterpret_cast<std::uint64_t>(_buffer);
    arg.end = end;
    arg.vec = reinterpret_cast<std::uint64_t>(regions.data());
    arg.vec_len = regions.size();
    arg.category_mask = PAGEMAP_PAGE_IS_HUGE; // report only regions on huge pages
    arg.return_mask = PAGEMAP_PAGE_IS_HUGE;

    auto huge_bytes = std::size_t{0};
    auto supported = true;
    while (arg.start < end)
    {
        const auto region_count = ioctl(fd, PAGEMAP_SCAN_REQUEST, &arg);
        if (region_count < 0)
        {
            supported = false;
            break;
        }
        for (auto index = 0; index < region_count; ++index)
        {
            huge_bytes += regions[static_cast<std::size_t>(index)].end - regions[static_cast<std::size_t>(index)].start;
        }
        if (arg.walk_end <= arg.start)
        {
            break;
        }
        arg.start = arg.walk_end; // the walk stops early when `regions` is full
    }
    close(fd);
    if (!supported)
    {
        return std::nullopt;
    }
    return huge_bytes;
}

size_t MemPoolManager::create_pool(uint64_t size, int numa_node, bool serialize, bool prefault)
{
    auto mem_pool_ptr = std::make_shared<NumaMonotonicResource>(size, numa_node, serialize,
                                                                std::pmr::null_memory_resource(), prefault);
    size_t pool_id = unique_pool_id();
    _pools.insert(std::make_pair(pool_id, mem_pool_ptr));
    return pool_id;
}

std::shared_ptr<NumaMonotonicResource> MemPoolManager::get_pool(const size_t pool_id)
{
    if (_pools.find(pool_id) == _pools.end())
    {
        std::cerr << "Pool with id " << pool_id << " not found\n";
        exit(2);
    }
    return _pools.find(pool_id)->second;
}

char *NumaMonotonicResource::_bump(std::size_t bytes, std::size_t alignment)
{
    // Lock-free bump-pointer allocate. Standard CAS loop:
    //   1. Read current bump position.
    //   2. Compute aligned start and new bump position.
    //   3. CAS — if another thread moved the pointer in between, retry against the new value.
    char *cur = _next.load(std::memory_order_relaxed);
    for (;;)
    {
        const auto a = (reinterpret_cast<std::uintptr_t>(cur) + alignment - 1) & ~(alignment - 1);
        auto *aligned = reinterpret_cast<char *>(a);
        auto *new_next = aligned + bytes;
        if (new_next > _end)
        {
            return nullptr;
        }
        if (_next.compare_exchange_weak(cur, new_next,
                                        std::memory_order_acq_rel,
                                        std::memory_order_relaxed))
        {
            return aligned;
        }
        // cur was updated by compare_exchange_weak to the current value; retry.
    }
}

void NumaMonotonicResource::_update_peak(std::size_t live)
{
    if (!track_peak)
    {
        return;
    }
    // Lock-free max(): load, compare, CAS, retry if stale.
    auto prev_peak = _peak_allocated_bytes.load(std::memory_order_relaxed);
    while (live > prev_peak &&
           !_peak_allocated_bytes.compare_exchange_weak(prev_peak, live,
                                                        std::memory_order_relaxed,
                                                        std::memory_order_relaxed))
    {
        // prev_peak refreshed by CAS; loop continues if live still exceeds it.
    }
}

void *NumaMonotonicResource::do_allocate(std::size_t bytes, std::size_t alignment)
{
    auto *aligned =
        _arena_index != 0 ? static_cast<char *>(_arena_allocate(bytes, alignment)) : _bump(bytes, alignment);
    if (!aligned)
    {
        if (!expect_exhaustion)
        {
            std::cerr << "NumaMonotonicResource allocation failed: requested " << bytes << " bytes with alignment "
                      << alignment << ", but only " << (_end - _next.load(std::memory_order_relaxed))
                      << " bytes remain unclaimed in the pool of size " << _size << " on NUMA node " << _numa_node
                      << (_arena_index != 0 ? " (reuse on: the arena found no free memory that fits)" : "") << "\n";
            std::cerr << print_backtrace() << std::endl;
        }
        throw std::bad_alloc{};
    }
    _allocated_bytes.fetch_add(bytes, std::memory_order_relaxed);
    _total_allocated_bytes.fetch_add(bytes, std::memory_order_relaxed);
    _update_peak(_allocated_bytes.load(std::memory_order_relaxed));
    return aligned;
}

void *NumaMonotonicResource::try_allocate(std::size_t bytes, std::size_t alignment, std::size_t live_limit)
{
    // Reserve on the live counter first: the limit check and the increment are one CAS, so two threads that each see
    // room cannot both get it. Written as `live > live_limit - bytes` to avoid overflowing `live + bytes`.
    auto live = _allocated_bytes.load(std::memory_order_relaxed);
    do
    {
        if (bytes > live_limit || live > live_limit - bytes)
        {
            return nullptr;
        }
    } while (!_allocated_bytes.compare_exchange_weak(live, live + bytes, std::memory_order_relaxed,
                                                     std::memory_order_relaxed));

    auto *aligned =
        _arena_index != 0 ? static_cast<char *>(_arena_allocate(bytes, alignment)) : _bump(bytes, alignment);
    if (!aligned)
    {
        // The budget allowed it, but the mapping is used up (in bump mode, freed memory is never reused; with reuse
        // on, the arena found no free memory that fits). Give the reservation back.
        _allocated_bytes.fetch_sub(bytes, std::memory_order_relaxed);
        _mapping_full_count.fetch_add(1, std::memory_order_relaxed);
        return nullptr;
    }
    _total_allocated_bytes.fetch_add(bytes, std::memory_order_relaxed);
    _update_peak(live + bytes);
    return aligned;
}

void NumaMonotonicResource::reset_peak()
{
    // Seed peak at whatever is currently live so subsequent max-updates measure the true
    // high-water mark from this point forward, not "high-water above zero".
    _peak_allocated_bytes.store(_allocated_bytes.load(std::memory_order_acquire),
                                std::memory_order_relaxed);
}