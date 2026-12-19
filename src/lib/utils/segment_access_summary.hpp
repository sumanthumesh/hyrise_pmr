#pragma once

#include <array>
#include <cstdint>
#include <string>
#include <vector>

#include "magic_enum/magic_enum.hpp"

#include "storage/segment_access_counter.hpp"
#include "types.hpp"

namespace hyrise
{

// One slot per SegmentAccessCounter::AccessType, in enum order (Point, Sequential, Monotonic, Random, Dictionary).
constexpr auto ACCESS_TYPE_COUNT = magic_enum::enum_count<SegmentAccessCounter::AccessType>();
template <typename T>
using AccessCountsByType = std::array<T, ACCESS_TYPE_COUNT>;

struct SegmentAccessSummary
{
    std::string table_name;
    std::string column_name;
    ChunkID chunk_id;
    uint64_t total_accesses;
    AccessCountsByType<uint64_t> accesses_by_type{};
};

struct ColumnAccessSummary
{
    std::string table_name;
    std::string column_name;
    uint64_t total_accesses;
    AccessCountsByType<uint64_t> accesses_by_type{};
};

// Difference of two column snapshots (after - before) for one column.
struct ColumnAccessDelta
{
    std::string table_name;
    std::string column_name;
    int64_t total_delta;
    AccessCountsByType<int64_t> delta_by_type{};
};

// Snapshot the per-segment access counters across every table registered with the StorageManager.
// One row is produced per (table, column, chunk); zero-access rows are included. total_accesses is the sum of
// SegmentAccessCounter's five AccessType counters (Point + Sequential + Monotonic + Random + Dictionary), and
// accesses_by_type holds the five counters themselves.
// Values are cumulative since the segment was created; per-query deltas are the caller's responsibility.
std::vector<SegmentAccessSummary> collect_segment_access_summary();

// Per-column roll-up of the above: total_accesses and accesses_by_type are summed across all chunks of the given
// column. One row per (table, column); zero-access rows are included. Cumulative values.
std::vector<ColumnAccessSummary> collect_column_access_summary();

// after - before, per column of `after` (a column missing from `before` counts as 0 there), in the order of `after`.
std::vector<ColumnAccessDelta> column_access_deltas(const std::vector<ColumnAccessSummary> &before,
                                                    const std::vector<ColumnAccessSummary> &after);

} // namespace hyrise
