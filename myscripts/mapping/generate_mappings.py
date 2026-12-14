#!/usr/bin/env python3
"""Print one mapping.py command per (DAM size, table fraction, batch).

Each command places columns for one batch of queries: it passes one hotness file per query
(mapping.py sums them) and writes map_d<DAM bytes>_f<table fraction %>_q1q3q9.json plus its
_migrate.sql, so the file name tells which queries the mapping is for. The batches come from
generate_batches (fixed seed, stable for any count) and are the same for every (d, tf).

Run the printed commands with e.g. `python3 generate_mappings.py ... | bash` or GNU parallel.
With no arguments it reproduces the current batch sweep (see the defaults in --help).
--batch-size 1 --num-batches 21 gives the single-query mappings (map_d.._f.._q9.json).
"""
import argparse
import math
import os
import sys

from generate_batches import SEED, generate_batches

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_HYRISE_ROOT = os.path.dirname(os.path.dirname(SCRIPT_DIR))  # repo root: myscripts/mapping/../..
TPCH_QUERIES = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19, 20, 21, 22]


def float_list(text):
    return [float(x) for x in text.split(",")]


def int_list(text):
    return [int(x) for x in text.split(",")]


def batch_tag(batch):
    """[1, 3, 9] -> 'q1q3q9', so a mapping's file name tells which queries it was made for."""
    return "".join(f"q{query_id}" for query_id in batch)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sweep = parser.add_argument_group("sweep")
    sweep.add_argument("--sf", type=float, default=10, help="TPC-H scale factor (default: %(default)g)")
    sweep.add_argument("--dam-fractions", type=float_list, default=[0.25],
                       help="comma-separated DAM sizes as fractions of SF GiB, e.g. 0.05,0.1,0.25 "
                            "(default: 0.25, i.e. 2.5 GiB at SF 10)")
    sweep.add_argument("--table-fractions", type=float_list, default=[0.1, 0.2, 0.4, 0.5, 0.9],
                       help="comma-separated shares of the DAM size the mapping may fill with columns "
                            "(default: 0.1,0.2,0.4,0.5,0.9)")
    sweep.add_argument("--queries", type=int_list, default=TPCH_QUERIES,
                       help="comma-separated query ids to form batches from (default: the 21 TPC-H queries without 15)")
    sweep.add_argument("--batch-size", type=int, default=3, help="queries per batch (default: %(default)s)")
    sweep.add_argument("--num-batches", default="50",
                       help="number of batches, or 'all' for every batch of that size (default: %(default)s)")
    sweep.add_argument("--seed", type=int, default=SEED, help="seed for picking batches (default: %(default)s)")

    inputs = parser.add_argument_group("inputs and output (defaults are relative to --hyrise-root and --sf)")
    inputs.add_argument("--hyrise-root", default=DEFAULT_HYRISE_ROOT,
                        help="repo root (default: the repo this script is in, %(default)s)")
    inputs.add_argument("--hotness-source", choices=["acctr", "pqp", "lqp"], default="acctr",
                        help="which hotness files to use (default: %(default)s)")
    inputs.add_argument("--hotness-dir", help="directory with hotness_<query>.json "
                                              "(default: myscripts/saved_data/sf<SF>_hotness/<hotness source>)")
    inputs.add_argument("--size-file", help="column size file (default: myscripts/saved_data/column_sizes_sf<SF>.dat)")
    inputs.add_argument("--row-count-file", help="row count CSV (default: myscripts/saved_data/sf<SF>_row_count.csv)")
    inputs.add_argument("--no-row-count-file", action="store_true",
                        help="don't pass a row count file (optimise raw access counts, as older runs did)")
    inputs.add_argument("--latencies", default="45,145", help="memory latencies passed to mapping.py (default: %(default)s)")
    inputs.add_argument("--output-dir", help="where mapping.py writes the mappings "
                                             "(default: <hyrise root>/../hyrise_sync/saved_mappings/sf<SF>/batch_<batch size>)")
    inputs.add_argument("--python", default="python", help="interpreter in the printed commands (default: %(default)s)")
    return parser.parse_args()


def main():
    args = parse_args()
    root = os.path.abspath(args.hyrise_root)
    sf = f"{args.sf:g}"
    saved = f"{root}/myscripts/saved_data"
    mapping_script = f"{root}/myscripts/mapping/mapping.py"
    hotness_dir = os.path.abspath(args.hotness_dir or f"{saved}/sf{sf}_hotness/{args.hotness_source}")
    size_file = os.path.abspath(args.size_file or f"{saved}/column_sizes_sf{sf}.dat")
    row_count_file = None if args.no_row_count_file else os.path.abspath(args.row_count_file or f"{saved}/sf{sf}_row_count.csv")
    output_dir = os.path.abspath(args.output_dir or f"{root}/../hyrise_sync/saved_mappings/sf{sf}/batch_{args.batch_size}")

    # Fail now rather than in thousands of printed commands.
    needed = [mapping_script, size_file] + ([row_count_file] if row_count_file else [])
    needed += [f"{hotness_dir}/hotness_{query_id}.json" for query_id in args.queries]
    missing = [path for path in needed if not os.path.isfile(path)]
    if missing:
        sys.exit("Error: missing input file(s):\n  " + "\n  ".join(missing))

    total = math.comb(len(args.queries), args.batch_size)
    num_batches = total if args.num_batches == "all" else int(args.num_batches)
    batches = generate_batches(args.queries, args.batch_size, num_batches, seed=args.seed)
    dam_sizes = [int(args.sf * fraction * 2**30) for fraction in args.dam_fractions]
    os.makedirs(output_dir, exist_ok=True)

    row_count = f" --row-count-file {row_count_file}" if row_count_file else ""
    for dam_size in dam_sizes:
        for table_fraction in args.table_fractions:
            for batch in batches:
                # One hotness file per query in the batch; mapping.py sums them.
                hotness_files = " ".join(f"{hotness_dir}/hotness_{query_id}.json" for query_id in batch)
                output_file = f"{output_dir}/map_d{dam_size}_f{round(table_fraction * 100)}_{batch_tag(batch)}.json"
                print(f"{args.python} {mapping_script} -p {hotness_files} -s {size_file} "
                      f"-c {int(dam_size * table_fraction)},none -l {args.latencies}{row_count} "
                      f"-o {output_file} --sql-out")

    # print(f"{len(dam_sizes)} DAM sizes x {len(args.table_fractions)} table fractions x {len(batches)} batches "
    #       f"(of {total} possible) = {len(dam_sizes) * len(args.table_fractions) * len(batches)} commands; "
    #       f"first batch {batch_tag(batches[0]) if batches else '-'}; output in {output_dir}", file=sys.stderr)


if __name__ == "__main__":
    main()
