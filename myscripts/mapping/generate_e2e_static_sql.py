#!/usr/bin/env python3
"""Write the SQL script for a static-placement end-to-end run.

Static placement: one column mapping per (DAM size, table fraction) serves the whole workload. Each given
migration script is applied once, and then every query or batch of the workload runs --num-trials times on
that placement, with no migration in between. This is the baseline for per-batch placement
(generate_e2e_mapped_sql.py), which applies a mapping made for each batch before that batch runs.

The workload is chosen like in generate_e2e_baseline.py: --batch-size 1 runs the queries one at a time,
--batch-size 2 or more runs the batches from generate_batches with the same defaults as generate_mappings.py
(--queries, --num-batches 50, --seed), i.e. the batches that have per-batch mappings. A batch's queries are
queued and run concurrently (hsh query_queue).

Static mappings: a mapping for one batch that holds all the workload's queries, e.g. from
  python3 generate_mappings.py --batch-size 21 --num-batches 1 --dam-fractions 0.25,0.5 \\
      --table-fractions 0.1,0.25,0.5 --output-dir <dir> | bash
which writes map_d<DAM bytes>_f<table fraction %>_q1q2q3...q22_migrate.sql (all 21 queries weighted equally).
Every migration script must match map_d<DAM bytes>_f<table fraction %>_q<id>[q<id>...]_*migrate.sql; the
query ids in the name are the queries the mapping was made for.

Labels: <hotness source>_static_d<DAM bytes>_tf<table bytes>_q<id> for single queries, and
<hotness source>_static_d<DAM bytes>_tf<table bytes>_q1q3q9_q<id> for each query of a batch (the same scheme
generate_e2e_mapped_sql.py uses, with "static" in place of "greedy"; execution memory is Greedy in both).

Examples:
  # the batch sweep's 50 batches of 3 on each static mapping, peaks recorded
  python3 generate_e2e_static_sql.py static/map_d*_q1q2*_migrate.sql -H acctr -s 10 -n 10 \\
      --batch-size 3 --track-peak -o sf10_e2e_batch3_static.sql
  # all 21 queries one at a time on the same mappings
  python3 generate_e2e_static_sql.py static/map_d*_q1q2*_migrate.sql -H acctr -s 10 -n 10 -o sf10_e2e_static.sql
"""
import argparse
import math
import os
import re
import sys

from generate_batches import SEED, generate_batches
from generate_mappings import TPCH_QUERIES, batch_tag, int_list

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_HYRISE_ROOT = os.path.dirname(os.path.dirname(SCRIPT_DIR))  # repo root: myscripts/mapping/../..
DEFAULT_NUM_BATCHES = 50  # generate_mappings.py's default, so the static run has the same batches

# map_d{DAM_size}_f{table_fraction}_q{id}[q{id}...]_migrate.sql, as in generate_e2e_mapped_sql.py.
migration_file_regex = re.compile(r"map_d(\d+)_f(\d+)_((?:q\d+)+)_.*migrate\.sql")


def reset_commands():
    return "hsh clear_plan_caches\nhsh clear_pipeline\nhsh reset_exec_pools\n"


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("migration_scripts", nargs="+",
                        help="static migration scripts, one per (DAM size, table fraction); each is applied once "
                             "and the whole workload runs on it")

    run = parser.add_argument_group("run (same options as generate_e2e_mapped_sql.py)")
    run.add_argument("-H", "--hotness-source", choices=["acctr", "pqp", "lqp"], required=True,
                     help="source of the hotness data the mappings were made from (first part of the label)")
    run.add_argument("-s", "--scaling-factor", type=float, required=True,
                     help="scale factor for the generate_tpch command, e.g. 10 (or 0.01 for a quick functional check)")
    run.add_argument("-n", "--num-trials", type=int, required=True,
                     help="times each query or batch runs on each placement")
    run.add_argument("--track-peak", action="store_true",
                     help="record peak pool usage (setting track_peak on), e.g. for batch peaks in "
                          "batch_exec_info_<id>.json")
    run.add_argument("--pool-size", type=float,
                     help="size in GiB of each execution pool (2 on node 0, 3 on node 1). The pools only free "
                          "memory at the reset between trials, so this must hold everything one query or batch "
                          "allocates, not just its peak (default: the scale factor, i.e. SF x 1 GiB)")

    batches = parser.add_argument_group("workload (same options and defaults as generate_mappings.py)")
    batches.add_argument("--queries", type=int_list, default=TPCH_QUERIES,
                         help="comma-separated query ids to run or form batches from "
                              "(default: the 21 TPC-H queries without 15)")
    batches.add_argument("--batch-size", type=int, default=1,
                         help="queries per batch; 1 runs the queries one at a time (default: %(default)s)")
    batches.add_argument("--num-batches",
                         help="number of batches, or 'all' for every batch of that size "
                              f"(default: all for --batch-size 1, otherwise {DEFAULT_NUM_BATCHES})")
    batches.add_argument("--seed", type=int, default=SEED, help="seed for picking batches (default: %(default)s)")

    paths = parser.add_argument_group("paths (written into the script, so they must exist on the machine that runs it)")
    paths.add_argument("-o", "--output-file", required=True, help="SQL script to write")
    paths.add_argument("--hyrise-root", default=DEFAULT_HYRISE_ROOT,
                       help="repo root, for myscripts/all_cols_to_remote.sql "
                            "(default: the repo this script is in, %(default)s)")
    paths.add_argument("--queries-dir", help="directory with <query id>.sql (default: <hyrise root>/../tpch_queries)")

    args = parser.parse_args()
    if args.num_trials < 1:
        parser.error("--num-trials must be at least 1")
    if args.pool_size is None:
        args.pool_size = args.scaling_factor
    if args.pool_size <= 0:
        parser.error("--pool-size must be positive")
    if args.num_batches is None:
        args.num_batches = "all" if args.batch_size == 1 else str(DEFAULT_NUM_BATCHES)
    if args.num_batches != "all" and not args.num_batches.isdigit():
        parser.error(f"--num-batches must be a number or 'all', got {args.num_batches!r}")
    return parser, args


def main():
    parser, args = parse_args()
    root = os.path.abspath(args.hyrise_root)
    queries_dir = os.path.abspath(args.queries_dir or f"{root}/../tpch_queries")
    output_file = os.path.abspath(args.output_file)
    scaling_factor = args.scaling_factor
    pool_bytes = int(args.pool_size * 2**30)

    # One placement per migration script: (path, DAM bytes, table bytes, query ids the mapping was made for).
    placements = []
    for migration_script in args.migration_scripts:
        filename = os.path.basename(migration_script)
        match = migration_file_regex.match(filename)
        if not match:
            parser.error(f"migration script filename '{filename}' does not match the expected pattern "
                         "'map_d{DAM_size}_f{table_fraction}_q{query_id}[q{query_id}...]_*migrate.sql'")
        match_dam_size, match_table_fraction, match_tag = match.groups()
        dam_size = int(match_dam_size)
        table_bytes = int(dam_size * float(match_table_fraction) / 100)
        mapped_queries = {int(query_id) for query_id in re.findall(r"q(\d+)", match_tag)}
        placements.append((os.path.abspath(migration_script), dam_size, table_bytes, mapped_queries))

    total = math.comb(len(args.queries), args.batch_size) if 1 <= args.batch_size <= len(args.queries) else 0
    num_batches = total if args.num_batches == "all" else int(args.num_batches)
    try:
        batches = generate_batches(args.queries, args.batch_size, num_batches, seed=args.seed)
    except ValueError as error:
        parser.error(str(error))
    if args.batch_size == 1:
        # Single queries run in --queries order, as in generate_e2e_baseline.py.
        batches.sort(key=lambda batch: args.queries.index(batch[0]))

    # A static mapping should cover the whole workload; a query it wasn't made for gets no columns of its own.
    workload_queries = {query_id for batch in batches for query_id in batch}
    for path, _, _, mapped_queries in placements:
        unmapped = sorted(workload_queries - mapped_queries)
        if unmapped:
            print(f"warning: {os.path.basename(path)} was not made for queries {unmapped}, which the workload runs",
                  file=sys.stderr)

    # The paths are for the machine that runs the script; on this machine they are only worth a warning.
    referenced = [f"{root}/myscripts/all_cols_to_remote.sql"]
    referenced += [path for path, _, _, _ in placements]
    referenced += [f"{queries_dir}/{query_id}.sql" for query_id in sorted(workload_queries)]
    missing = [path for path in referenced if not os.path.isfile(path)]
    if missing:
        print("warning: the script refers to files that don't exist on this machine:\n  " + "\n  ".join(missing),
              file=sys.stderr)

    text = (
        "setting print off\n"
        "setting binary_caching on\n"
        "setting workers 16\n"
        f"generate_tpch {scaling_factor:g}\n"
        "hsh mem_usage\n"
        f"script {root}/myscripts/all_cols_to_remote.sql\n"
        "hsh mem_usage\n"
        f"hsh new_mem {pool_bytes} 0 2 prefault\n"
        f"hsh new_mem {pool_bytes} 1 3 prefault\n"
        "hsh mem_usage\n"
        "setting workers 8\n"
        "setting mem_strategy Greedy\n"
        f"setting max_concurrency {args.batch_size}\n"
        "setting exec_memory_reuse on\n"
    )
    if args.track_peak:
        text += "setting track_peak on\n"

    for path, dam_size, table_bytes, _ in placements:
        prefix = f"{args.hotness_source}_static_d{dam_size}_tf{table_bytes}"
        # Apply the placement once. Every migration script moves all columns, so this also undoes the previous one.
        text += f"setting label {prefix}\n"
        text += f"hsh set_mem_capacity {dam_size} 1000000000000\n"
        text += f"script {path}\n"
        text += "hsh mem_usage\n"  # refreshes the migrated column sizes the Greedy gate counts (HANDOFF section 7)
        for batch in batches:
            label = f"{prefix}_{batch_tag(batch)}"
            text += f"setting label {label}\n"
            for _ in range(args.num_trials):
                text += reset_commands()
                if len(batch) == 1:
                    text += f"script {queries_dir}/{batch[0]}.sql\n"
                else:
                    # Queue the batch; its queries run concurrently when the queue is closed (HANDOFF section 14).
                    text += "hsh query_queue start\n"
                    for query_id in batch:
                        text += f"setting label {label}_q{query_id}\n"
                        text += f"script {queries_dir}/{query_id}.sql\n"
                    text += "hsh query_queue end\n"
                text += "hsh mem_usage\n"
            text += reset_commands()
    text += "hsh mem_usage\n"
    text += "quit\n"

    with open(output_file, "w") as f:
        f.write(text)
    what = "queries" if args.batch_size == 1 else f"batches of {args.batch_size} (of {total} possible)"
    print(f"wrote {output_file}: {len(placements)} static placements x {len(batches)} {what} x "
          f"{args.num_trials} trials, execution pools {args.pool_size:g} GiB each", file=sys.stderr)


if __name__ == "__main__":
    main()
