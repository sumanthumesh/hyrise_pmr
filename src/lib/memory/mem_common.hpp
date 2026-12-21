#pragma once

#include <cstddef>
#include <string>
#include <sstream>
#include <iomanip>

namespace hyrise
{
    /**
     * Simple representation of the status of a memory resource, used for logging and debugging.
     */
struct MemResourceStatus
{
    std::string description{""};
    size_t resource_id{std::numeric_limits<size_t>::max()};
    size_t capacity_bytes{0};
    size_t allocated_bytes{0};
    size_t peak_allocated_bytes{0};
    size_t total_allocated_bytes{0};
    int numa_node{-1};
    size_t bump_ptr_loc{std::numeric_limits<size_t>::max()}; // Offset of bump pointer from pool start; max() means N/A
    // NumaMonotonicResource: allocations refused by try_allocate because the mapping was used up although the live
    // limit had room (under Greedy, they went to the remote pool instead). Not part of to_string().
    size_t mapping_full_count{0};

    std::string to_string() const
    {
        std::stringstream ss;
        ss << "MemResourceStatus {" << description << "," << std::dec << resource_id << ","
           << std::dec << capacity_bytes << "," << std::dec << allocated_bytes << ","
           << std::dec << peak_allocated_bytes << ","
           << std::dec << total_allocated_bytes << ","
           << std::dec << numa_node << ",";
        if (bump_ptr_loc == std::numeric_limits<size_t>::max())
            ss << "N/A";
        else
            ss << bump_ptr_loc;
        ss << "}";
        return ss.str();
    }
};
} // namespace hyrise