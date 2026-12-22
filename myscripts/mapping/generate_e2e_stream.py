#!/usr/bin/env python3
"""Write the SQL script that compares streamed with batched execution of the same queries: no column mapping.

The query sequence is --stream-size passes over --queries, each pass a fresh shuffle (seeded by --seed), so every
query appears exactly --stream-size times. The sequence runs in two modes, with the same tables, pools and settings:

  stream  the whole sequence in one query queue with setting max_concurrency C (--concurrency): C queries run at a
          time, and when one finishes, the next query in the sequence starts.
  batch   the sequence cut into consecutive batches of C, each in its own queue: a batch's queries start together,
          and the next batch starts when all of them have finished. The last batch is shorter when C does not divide
          the sequence length.

Both modes run the same queries in the same order. For each trial and DAM size, compare the stream queue's duration
(the "duration" in its batch_exec_info_<id>.json) with the sum of the batch queues' durations. Don't sum the
stream's per-query durations: its queries overlap.

All base-table columns go to one node (--table-loc), and execution memory follows one strategy (--execution-loc).
For every trial and, within it, every DAM size, the script sets the DAM, runs the stream, then runs the batches.
After each queue it clears the plan caches and the pipeline and resets the execution pools. setting
exec_memory_reuse is on, and setting pipe_reset is on, so each query's plan and result are freed as soon as the
query finishes rather than when its queue ends.

Each query is labelled
  <table loc>_<exec loc>_d<DAM bytes>_tf0_<mode>_c<C>_t<trial>_b<batch>_i<position>_q<query id>
    mode      stream or batch
    c         --concurrency
    t         trial, 0 to --num-trials - 1
    b         batch index within the trial; 0 for the stream, which is a single queue
    i         position in the shared query sequence; the same (d, t, i) in both modes is the same query
    q         TPC-H query id
LABEL_REGEX parses it. The batch's query list isn't in the label: the batch's batch_exec_info_<id>.json lists its
queries.

Example:
  # 5 passes over the 21 queries (105 per stream), 4 at a time, tables remote, Greedy execution memory at 2.5 GiB
  python3 generate_e2e_stream.py -t remote -e greedy -c 4 --stream-size 5 --pool-size 16 -o sf10_stream_c4_remote_greedy.sql
"""
import argparse
import os
import random
import re
import sys

from generate_batches import SEED
from generate_mappings import TPCH_QUERIES, float_list, int_list

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_HYRISE_ROOT = os.path.dirname(os.path.dirname(SCRIPT_DIR))  # repo root: myscripts/mapping/../..

LABEL_REGEX = re.compile(r"^(?P<table>local|remote)_(?P<exec>local|remote|greedy)_d(?P<d>\d+)_tf0_"
                         r"(?P<mode>stream|batch)_c(?P<c>\d+)_t(?P<t>\d+)_b(?P<b>\d+)_i(?P<i>\d+)_q(?P<q>\d+)$")


def reset_commands():
    return "hsh clear_plan_caches\nhsh clear_pipeline\nhsh reset_exec_pools\n"


def queue_commands(labelled_queries, queries_dir):
    """One query queue: (label, query id) pairs in queue order, then the resets."""
    text = "hsh query_queue start\n"
    for label, query_id in labelled_queries:
        text += f"setting label {label}\n"
        text += f"script {queries_dir}/{query_id}.sql\n"
    text += "hsh query_queue end\n"
    text += "hsh mem_usage\n"
    text += reset_commands()
    text += "hsh mem_usage\n"
    return text


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    run = parser.add_argument_group("run")
    run.add_argument("-t", "--table-loc", choices=["local", "remote"], required=True,
                     help="node all base-table columns are moved to")
    run.add_argument("-e", "--execution-loc", choices=["local", "remote", "greedy"], required=True,
                     help="execution memory strategy (setting mem_strategy)")
    run.add_argument("-s", "--sf", "--scaling-factor", dest="sf", type=float, default=10,
                     help="TPC-H scale factor for generate_tpch (default: %(default)g)")
    run.add_argument("-n", "--num-trials", type=int, default=10,
                     help="times the stream and the batches run at each DAM size (default: %(default)s)")
    run.add_argument("--stream-size", type=int, required=True,
                     help="passes over --queries in the query sequence; each pass is a fresh shuffle, so every query "
                          "runs this many times in the stream and this many times in the batches")
    run.add_argument("-c", "--concurrency", type=int, required=True,
                     help="C: queries running at a time in the stream (setting max_concurrency), and the batch size")
    run.add_argument("--pool-size", type=float, required=True,
                     help="GiB for each execution pool (hsh new_mem: pool 2 on node 0, pool 3 on node 1). With "
                          "pipe_reset on, a pool needs to hold the live memory of C concurrent queries")
    run.add_argument("--track-peak", action="store_true",
                     help="record peak pool usage (setting track_peak on), in each queue's batch_exec_info_<id>.json")
    run.add_argument("--dam-fractions", "--local-dram-size", dest="dam_fractions", type=float_list, default=[0.25],
                     help="comma-separated DAM sizes as fractions of SF GiB, e.g. 0.05,0.1,0.25; each becomes the "
                          "local capacity in hsh set_mem_capacity (default: 0.25, i.e. 2.5 GiB at SF 10). Only "
                          "Greedy reads it: under Local and Remote, execution memory always goes to pool 2 or 3, so "
                          "every DAM size repeats the same run under a different label")

    queries = parser.add_argument_group("query sequence")
    queries.add_argument("--queries", type=int_list, default=TPCH_QUERIES,
                         help="comma-separated query ids the sequence is shuffled from "
                              "(default: the 21 TPC-H queries without 15)")
    queries.add_argument("--seed", type=int, default=SEED,
                         help="seed for shuffling the sequence (default: generate_batches' SEED, %(default)s)")

    paths = parser.add_argument_group("paths (written into the script, so they must exist on the machine that runs it)")
    paths.add_argument("-o", "--output-file", required=True, help="SQL script to write")
    paths.add_argument("--hyrise-root", default=DEFAULT_HYRISE_ROOT,
                       help="repo root, for myscripts/all_cols_to_<table loc>.sql "
                            "(default: the repo this script is in, %(default)s)")
    paths.add_argument("--queries-dir", help="directory with <query id>.sql (default: <hyrise root>/../tpch_queries)")

    args = parser.parse_args()
    if args.num_trials < 1:
        parser.error("--num-trials must be at least 1")
    if args.stream_size < 1:
        parser.error("--stream-size must be at least 1")
    if args.concurrency < 1:
        parser.error("--concurrency must be at least 1")
    if args.pool_size <= 0:
        parser.error("--pool-size must be positive")
    return args


def main():
    args = parse_args()
    root = os.path.abspath(args.hyrise_root)
    queries_dir = os.path.abspath(args.queries_dir or f"{root}/../tpch_queries")
    output_file = os.path.abspath(args.output_file)
    mode = args.execution_loc.capitalize()  # Local, Remote, Greedy: the spelling setting mem_strategy expects
    prefix = f"{args.table_loc}_{args.execution_loc}"
    pool_bytes = int(args.pool_size * 2**30)
    dam_sizes = [int(fraction * args.sf * 2**30) for fraction in args.dam_fractions]
    concurrency = args.concurrency

    # The paths are for the machine that runs the script; on this machine they are only worth a warning.
    referenced = [f"{root}/myscripts/all_cols_to_{args.table_loc}.sql"]
    referenced += [f"{queries_dir}/{query_id}.sql" for query_id in args.queries]
    missing = [path for path in referenced if not os.path.isfile(path)]
    if missing:
        print("warning: the script refers to files that don't exist on this machine:\n  " + "\n  ".join(missing),
              file=sys.stderr)

    # The shared query sequence: --stream-size shuffled passes over --queries.
    rng = random.Random(args.seed)
    sequence = []
    for _ in range(args.stream_size):
        sequence.extend(rng.sample(args.queries, len(args.queries)))
    batch_starts = list(range(0, len(sequence), concurrency))

    # Zero-padded so that labels sort in sequence order; LABEL_REGEX reads any width.
    position_width = len(str(len(sequence) - 1))
    batch_width = len(str(len(batch_starts) - 1))

    def label(run_mode, dam_size, trial, batch_index, position):
        return (f"{prefix}_d{dam_size}_tf0_{run_mode}_c{concurrency}_t{trial}_b{batch_index:0{batch_width}d}"
                f"_i{position:0{position_width}d}_q{sequence[position]}")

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
        f"setting max_concurrency {concurrency}\n"
        "setting exec_memory_reuse on\n"
        "setting pipe_reset on\n"
    )
    if args.track_peak:
        text += "setting track_peak on\n"

    for trial in range(args.num_trials):
        for dam_size in dam_sizes:
            text += f"hsh set_mem_capacity {dam_size} 1000000000000\n"

            # Stream: the whole sequence in one queue, at most C queries at a time.
            text += queue_commands(
                [(label("stream", dam_size, trial, 0, position), sequence[position])
                 for position in range(len(sequence))],
                queries_dir)

            # Batches: consecutive slices of C, one queue each.
            for batch_index, start in enumerate(batch_starts):
                positions = range(start, min(start + concurrency, len(sequence)))
                text += queue_commands(
                    [(label("batch", dam_size, trial, batch_index, position), sequence[position])
                     for position in positions],
                    queries_dir)
    text += "quit\n"

    with open(output_file, "w") as f:
        f.write(text)
    queue_count = args.num_trials * len(dam_sizes) * (1 + len(batch_starts))
    print(f"wrote {output_file}: {len(sequence)} queries per stream, {len(batch_starts)} batches of up to "
          f"{concurrency}, {args.num_trials} trial(s) x {len(dam_sizes)} DAM size(s), {queue_count} queues",
          file=sys.stderr)


if __name__ == "__main__":
    main()
