import os
import sys
import argparse
import csv
import json
from typing import Dict, List, Optional, Set, Tuple
from solver_core import solve_column_placement
from tpch_columns import table_from_column

def parse_hotness_file(hotness_file_path):
    with open(hotness_file_path, 'r') as f:
        hotness_raw = json.load(f)
    hotness:Dict[str,int] = {}
    for deltas in hotness_raw["column_access_deltas"]:
        hotness[deltas["column_name"]] = deltas["access_delta"]
    return hotness


def combine_hotness(hotness_files, expected_columns):
    """Sum per-column access counts over all queries of a batch.

    Each file holds one query's counts from a single-query run. A query runs the same plan
    inside a batch, so it reads the same rows, and the batch's accesses are the sum over its
    queries. Files are summed as given, without deduplication: pass a file twice to count its
    query twice. Every file must list exactly the columns of the size file.
    """
    combined: Dict[str, int] = {col: 0 for col in expected_columns}
    for path in hotness_files:
        hotness = parse_hotness_file(path)
        if set(hotness.keys()) != expected_columns:
            print(f"Error: hotness file {path} and the size file must have the same columns.")
            missing_in_hotness = expected_columns - set(hotness.keys())
            missing_in_size = set(hotness.keys()) - expected_columns
            if missing_in_hotness:
                print(f"Columns missing in hotness file: {missing_in_hotness}")
            if missing_in_size:
                print(f"Columns missing in size file: {missing_in_size}")
            sys.exit(1)
        for col, access in hotness.items():
            combined[col] += access
    return combined

def parse_row_count_file(row_count_file_path):
    """CSV of `Table,Count` -> {table: rows}."""
    rows: Dict[str, int] = {}
    with open(row_count_file_path, newline="") as f:
        for record in csv.DictReader(f):
            rows[record["Table"].strip()] = int(record["Count"])
    return rows


def weight_by_row_bytes(hotness, col_sizes, table_rows):
    """Scale each column's access count by its average bytes per row.

    The solver's objective is sum(hotness * latency), so `hotness` has to stand
    for the traffic a placement moves, not the number of row accesses: one
    access to a 6-byte column moves six times the bytes of one access to a
    1-byte column. Deriving the width as size/rows also captures encoding --
    a dictionary-encoded key column is correctly treated as narrow.
    """
    weighted: Dict[str, float] = {}
    for col, access in hotness.items():
        table = table_from_column.get(col)
        if table is None:
            sys.exit(f"Error: no table known for column '{col}'")
        if table not in table_rows:
            sys.exit(f"Error: row count file has no entry for table '{table}'")
        n_rows = table_rows[table]
        if n_rows <= 0:
            sys.exit(f"Error: row count for table '{table}' must be positive")
        weighted[col] = access * (col_sizes[col] / n_rows)
    return weighted


def parse_size_file(size_file_path):
    col_sizes:Dict[str,int] = {}
    with open(size_file_path, 'r') as f:
        col_sizes_raw = json.load(f)
    return col_sizes_raw

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Run the column placement solver"
    )

    parser.add_argument("-p", "--hotness-file", "--hotness-files", dest="hotness_files", nargs="+", action="extend",
                        required=True,
                        help="Hotness json file(s), one per query. With several files (a batch), their access "
                             "counts are summed and the placement is for running all of them. Files are not "
                             "deduplicated: list a file twice to count its query twice.")
    parser.add_argument("-s","--size-file", required=True, help="Path to the size json file")
    parser.add_argument("-r","--row-count-file", default=None,
                        help="Path to a CSV of Table,Count. When given, each column's "
                             "access count is weighted by its average bytes per row, so "
                             "the solver optimises bytes moved rather than row accesses.")
    parser.add_argument("-c","--mem-capacities", required=True, help="comma-separated list of memory capacities (use 'None' for unbounded)")
    parser.add_argument("-l","--mem-latencies", required=True, help="comma-separated list of memory latencies (must match the number of capacities)")
    parser.add_argument("-o","--output-file", required=True, help="Path to the output json file")
    parser.add_argument("--sql-out", action="store_true", help="Set to true if you want a sql output file that moves all columns according to the placement")

    args = parser.parse_args()

    #Parse the size file, then sum the hotness of all queries (checks every file's columns)
    col_sizes = parse_size_file(args.size_file)
    hotness = combine_hotness(args.hotness_files, set(col_sizes.keys()))

    # Weight accesses by column width when row counts are available.
    if args.row_count_file:
        table_rows = parse_row_count_file(args.row_count_file)
        hotness = weight_by_row_bytes(hotness, col_sizes, table_rows)
    else:
        print("Warning: no --row-count-file; optimising raw access counts, which "
              "treats a 1-byte column and a 6-byte column as equally valuable.",
              file=sys.stderr)

    # Combine into a single dictionary of columns with (hotness, size)
    columns:Dict[str,Tuple[float, int]] = {col:(hotness[col], col_sizes[col]) for col in hotness.keys()}

    #Parse the memory capacities and latencies
    mem_capacities = [None if cap.strip().lower() == "none" else int(cap.strip()) for cap in args.mem_capacities.split(",")]
    mem_latencies = [int(lat.strip()) for lat in args.mem_latencies.split(",")]

    if len(mem_capacities) != len(mem_latencies):
        print("Error: The number of memory capacities and latencies must match.")
        sys.exit(1)

    memories:List[Tuple[Optional[int], int]] = list(zip(mem_capacities, mem_latencies))

    #Solve the column placement problem
    placement = solve_column_placement(columns, memories)

    assert len(placement) == len(memories), "Placement result length does not match number of memories"

    total_sizes = [sum(col_sizes[col] for col in mem) for mem in placement]

    #Write the placement to the output file
    placment_output_file = args.output_file
    with open(placment_output_file, 'w') as f:
        json.dump({
            "placement": [sorted(mem) for mem in placement],
            "total_sizes": total_sizes,
            "hotness_files": [os.path.abspath(path) for path in args.hotness_files],
        }, f, indent=4)

    #Based on the mapping, need to move all columns except those in the first memory to remote memory
    sql_output_file = args.output_file.replace(".json", "_migrate.sql")
    if args.sql_out:
        with open(sql_output_file, 'w') as f:
            for mem_idx, mem in enumerate(placement):
                for col in mem:
                    f.write(f"move2cxl {table_from_column[col]} {col} {mem_idx}\n")