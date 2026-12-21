#!/usr/bin/env python3
"""Write the SQL script for a baseline end-to-end run: no column mapping.

All base-table columns go to one node (--table-loc), execution memory follows one strategy
(--execution-mode), and every query or batch runs --num-trials times at each local DRAM (DAM) size.

Single queries (--batch-size 1, the default) give the same script as before this option existed:
queries in --queries order, labels <table loc>_<Mode>_d<DAM bytes>_tf0_q<id>.

Batches (--batch-size 2 or more) come from generate_batches with the same defaults as
generate_mappings.py (--queries, --num-batches 50, --seed), so the baseline runs exactly the batches
that have mappings. A batch's queries are queued and run concurrently (hsh query_queue). Each query is
labelled <table loc>_<Mode>_d<DAM bytes>_tf0_q1q3q9_q<id>, the same scheme generate_e2e_mapped_sql.py
uses for batches.

Examples:
  # all 21 queries one at a time, tables and execution memory local, two DAM sizes
  python3 generate_e2e_baseline.py -t local -e local --dam-fractions 0.1,0.25 -o sf10_e2e_baseline_local_local.sql
  # the batch sweep's 50 batches of 3, tables remote, Greedy execution memory
  python3 generate_e2e_baseline.py -t remote -e greedy --batch-size 3 -o sf10_e2e_batch3_baseline_remote_greedy.sql
"""
import argparse
import math
import os
import sys

from generate_batches import SEED, generate_batches
from generate_mappings import TPCH_QUERIES, batch_tag, float_list, int_list

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_HYRISE_ROOT = os.path.dirname(os.path.dirname(SCRIPT_DIR))  # repo root: myscripts/mapping/../..
DEFAULT_NUM_BATCHES = 50  # generate_mappings.py's default, so both scripts pick the same batches


def reset_commands():
    return "hsh clear_plan_caches\nhsh clear_pipeline\nhsh reset_exec_pools\n"


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    run = parser.add_argument_group("run")
    run.add_argument("-t", "--table-loc", choices=["local", "remote"], required=True,
                     help="node all base-table columns are moved to")
    run.add_argument("-e", "--execution-loc", choices=["local", "remote", "greedy"], required=True,
                     help="execution memory strategy (setting mem_strategy)")
    run.add_argument("-s", "--sf", "--scaling-factor", dest="sf", type=float, default=10,
                     help="TPC-H scale factor for generate_tpch (default: %(default)g)")
    run.add_argument("--dam-fractions", "--local-dram-size", dest="dam_fractions", type=float_list, default=[0.25],
                     help="comma-separated DAM sizes as fractions of SF GiB, e.g. 0.05,0.1,0.25; each becomes the "
                          "local capacity in hsh set_mem_capacity (default: 0.25, i.e. 2.5 GiB at SF 10)")
    run.add_argument("-n", "--num-trials", type=int, default=10,
                     help="times each query or batch runs per DAM size (default: %(default)s)")
    run.add_argument("--track-peak", action="store_true",
                     help="record peak pool usage (setting track_peak on), e.g. for batch peaks in "
                          "batch_exec_info_<id>.json")
    run.add_argument("--pool-size",type=float,required=True,help="Size of the pool we want to allocate")
    run.add_argument("--mem-mode",choices=["bump","reuse"],required=True,help="Should we use the reusable pools that deallocate after each query or the large bump pools")

    batches = parser.add_argument_group("batches (same options and defaults as generate_mappings.py)")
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
                       help="repo root, for myscripts/all_cols_to_<table loc>.sql "
                            "(default: the repo this script is in, %(default)s)")
    paths.add_argument("--queries-dir", help="directory with <query id>.sql (default: <hyrise root>/../tpch_queries)")

    args = parser.parse_args()
    if args.num_trials < 1:
        parser.error("--num-trials must be at least 1")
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
    mode = args.execution_loc.capitalize()  # Local, Remote, Greedy: the spelling setting mem_strategy expects
    prefix = f"{args.table_loc}_{args.execution_loc}"
    pool_bytes = int(args.pool_size * 2**30)
    dam_sizes = [int(fraction * args.sf * 2**30) for fraction in args.dam_fractions]

    total = math.comb(len(args.queries), args.batch_size) if 1 <= args.batch_size <= len(args.queries) else 0
    num_batches = total if args.num_batches == "all" else int(args.num_batches)
    try:
        batches = generate_batches(args.queries, args.batch_size, num_batches, seed=args.seed)
    except ValueError as error:
        parser.error(str(error))
    if args.batch_size == 1:
        # Single queries run in --queries order, as they did before batches existed.
        batches.sort(key=lambda batch: args.queries.index(batch[0]))

    # The paths are for the machine that runs the script; on this machine they are only worth a warning.
    referenced = [f"{root}/myscripts/all_cols_to_{args.table_loc}.sql"]
    referenced += [f"{queries_dir}/{query_id}.sql" for query_id in args.queries]
    missing = [path for path in referenced if not os.path.isfile(path)]
    if missing:
        print("warning: the script refers to files that don't exist on this machine:\n  " + "\n  ".join(missing),
              file=sys.stderr)

    text = (
        "setting print off\n"
        "setting binary_caching on\n"
        "setting workers 16\n"
        f"generate_tpch {args.sf:g}\n"
        "hsh mem_usage\n"
        f"script {root}/myscripts/all_cols_to_{args.table_loc}.sql\n"
        "hsh mem_usage\n"
        f"hsh new_mem {pool_bytes} 0 2 prefault\n"
        f"hsh new_mem {pool_bytes} 1 3 prefault\n"
        "hsh mem_usage\n"
        "setting workers 8\n"
        f"setting mem_strategy {mode}\n"
        f"setting max_concurrency {args.batch_size}\n"
    )
    if args.track_peak:
        text += "setting track_peak on\n"
        
    if args.mem_mode == 'reuse':
        text += "setting exec_memory_reuse on\n"
    else:
        text += "setting exec_memory_reuse off\n"

    for dam_size in dam_sizes:
        for batch in batches:
            label = f"{prefix}_d{dam_size}_tf0_{batch_tag(batch)}"
            text += f"setting label {label}\n"
            text += f"hsh set_mem_capacity {dam_size} 1000000000000\n"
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
    print(f"wrote {output_file}: {len(dam_sizes)} DAM sizes x {len(batches)} {what} x {args.num_trials} trials",
          file=sys.stderr)


if __name__ == "__main__":
    main()
