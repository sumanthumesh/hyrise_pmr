#include "segment_access_summary.hpp"

#include <cstdint>
#include <unordered_map>

#include "magic_enum/magic_enum.hpp"

#include "hyrise.hpp"
#include "storage/chunk.hpp"
#include "storage/segment_access_counter.hpp"
#include "storage/table.hpp"
#include "types.hpp"

namespace hyrise
{

std::vector<SegmentAccessSummary> collect_segment_access_summary()
{
    auto summary = std::vector<SegmentAccessSummary>{};

    for (const auto &[table_name, table] : Hyrise::get().storage_manager.tables())
    {
        const auto chunk_count = table->chunk_count();
        const auto column_count = table->column_count();

        for (auto chunk_id = ChunkID{0}; chunk_id < chunk_count; ++chunk_id)
        {
            const auto &chunk = table->get_chunk(chunk_id);
            // Skip physically deleted chunks.
            if (!chunk)
            {
                continue;
            }

            for (auto column_id = ColumnID{0}; column_id < column_count; ++column_id)
            {
                const auto &segment = chunk->get_segment(column_id);
                const auto &access_counter = segment->access_counter;

                auto total = uint64_t{0};
                auto by_type = AccessCountsByType<uint64_t>{};
                for (const auto access_type : magic_enum::enum_values<SegmentAccessCounter::AccessType>())
                {
                    const auto count = access_counter[access_type].load(std::memory_order_relaxed);
                    by_type[magic_enum::enum_index(access_type).value()] = count;
                    total += count;
                }

                summary.push_back({table_name, table->column_name(column_id), chunk_id, total, by_type});
            }
        }
    }

    return summary;
}

std::vector<ColumnAccessSummary> collect_column_access_summary()
{
    auto summary = std::vector<ColumnAccessSummary>{};

    for (const auto &[table_name, table] : Hyrise::get().storage_manager.tables())
    {
        const auto chunk_count = table->chunk_count();
        const auto column_count = table->column_count();

        auto per_column_by_type = std::vector<AccessCountsByType<uint64_t>>(column_count);

        for (auto chunk_id = ChunkID{0}; chunk_id < chunk_count; ++chunk_id)
        {
            const auto &chunk = table->get_chunk(chunk_id);
            // Skip physically deleted chunks.
            if (!chunk)
            {
                continue;
            }

            for (auto column_id = ColumnID{0}; column_id < column_count; ++column_id)
            {
                const auto &segment = chunk->get_segment(column_id);
                const auto &access_counter = segment->access_counter;

                for (const auto access_type : magic_enum::enum_values<SegmentAccessCounter::AccessType>())
                {
                    per_column_by_type[column_id][magic_enum::enum_index(access_type).value()] +=
                        access_counter[access_type].load(std::memory_order_relaxed);
                }
            }
        }

        for (auto column_id = ColumnID{0}; column_id < column_count; ++column_id)
        {
            auto total = uint64_t{0};
            for (const auto count : per_column_by_type[column_id])
            {
                total += count;
            }
            summary.push_back({table_name, table->column_name(column_id), total, per_column_by_type[column_id]});
        }
    }

    return summary;
}

std::vector<ColumnAccessDelta> column_access_deltas(const std::vector<ColumnAccessSummary> &before,
                                                    const std::vector<ColumnAccessSummary> &after)
{
    auto before_by_column = std::unordered_map<std::string, const ColumnAccessSummary *>{};
    before_by_column.reserve(before.size());
    for (const auto &entry : before)
    {
        before_by_column[entry.table_name + "." + entry.column_name] = &entry;
    }

    auto deltas = std::vector<ColumnAccessDelta>{};
    deltas.reserve(after.size());
    for (const auto &entry : after)
    {
        const auto before_it = before_by_column.find(entry.table_name + "." + entry.column_name);
        const auto *const before_entry = before_it == before_by_column.end() ? nullptr : before_it->second;

        auto delta = ColumnAccessDelta{entry.table_name, entry.column_name,
                                       static_cast<int64_t>(entry.total_accesses) -
                                           static_cast<int64_t>(before_entry ? before_entry->total_accesses : 0),
                                       {}};
        for (auto type_index = size_t{0}; type_index < ACCESS_TYPE_COUNT; ++type_index)
        {
            delta.delta_by_type[type_index] =
                static_cast<int64_t>(entry.accesses_by_type[type_index]) -
                static_cast<int64_t>(before_entry ? before_entry->accesses_by_type[type_index] : 0);
        }
        deltas.push_back(std::move(delta));
    }

    return deltas;
}

} // namespace hyrise
