import os
import sys
import argparse
import re


HYRISE_ROOT = os.path.abspath("../..")
TPCH_QUERIES_DIR = os.path.abspath(f"{HYRISE_ROOT}/../tpch_queries")

# map_d{DAM_size}_f{table_fraction}_q{id}[q{id}...]_migrate.sql, e.g. map_d536870912_f10_q8q12q16_migrate.sql.
# One query id = a single-query mapping; several = a mapping for that batch.
migration_file_regex = re.compile(r"map_d(\d+)_f(\d+)_((?:q\d+)+)_.*migrate\.sql")


def reset_commands():
    return "hsh clear_plan_caches\nhsh clear_pipeline\nhsh reset_exec_pools\n"


if __name__ == "__main__":

    parser = argparse.ArgumentParser("Given a list of mapping/migration sql scripts, generate a single sql script to run all of them with a single generate_tpch command")
    parser.add_argument("migration_scripts", nargs="+", help="List of migration sql scripts to combine. A script made for a batch (several q ids in its name) runs those queries concurrently as one batch.")
    parser.add_argument("-H","--hotness-source", choices=["acctr", "pqp", "lqp"], required=True, help="Source of hotness data")
    parser.add_argument("-s","--scaling-factor", type=int, required=True, help="Scaling factor for the generate_tpch command")
    parser.add_argument("-n","--num-trials", required=True, help="Number of times to run each query or batch (for averaging)")
    parser.add_argument("-p","--pool-size", required=True, type=float, help="Size of the execution pool in GiB")
    parser.add_argument("-o","--output-file", required=True, help="Path to the output sql file")
    parser.add_argument("-m","--max-concurrency", required=True, type=int, help="Maximum number of concurrent queries")
    parser.add_argument("--track-peak", action="store_true", help="Record peak pool usage (setting track_peak on), e.g. for batch peaks in batch_exec_info_<id>.json")

    args = parser.parse_args()

    input_files = [os.path.abspath(script) for script in args.migration_scripts]
    scaling_factor = args.scaling_factor
    num_trials = int(args.num_trials)
    output_file = os.path.abspath(args.output_file)

    final_script_text = (
        f"setting print off\n"
        f"setting binary_caching on\n"
        f"setting workers 16\n"
        f"generate_tpch {scaling_factor}\n"
        f"hsh mem_usage\n"
        f"script {HYRISE_ROOT}/myscripts/all_cols_to_remote.sql\n"
        f"hsh mem_usage\n"
        f"hsh new_mem {int(args.pool_size*2**30)} 0 2 prefault\n"
        f"hsh new_mem {int(args.pool_size*2**30)} 1 3 prefault\n"
        f"hsh mem_usage\n"
        f"setting workers 8\n"
        f"setting mem_strategy Greedy\n"
        "setting exec_memory_reuse on\n"
        f"setting max_concurrency {args.max_concurrency}\n"
    )
    if args.track_peak:
        final_script_text += "setting track_peak on\n"


    for migration_script in input_files:
        filename = os.path.basename(migration_script)
        match = migration_file_regex.match(filename)
        if not match:
            print(f"Error: Migration script filename '{filename}' does not match expected pattern 'map_d{{DAM_size}}_f{{table_fraction}}_q{{query_id}}[q{{query_id}}...]_.*migrate.sql'")
            sys.exit(1)
        match_dam_size, match_table_fraction, match_batch_tag = match.groups()
        query_ids = re.findall(r"q(\d+)", match_batch_tag)
        dam_size = int(match_dam_size)
        table_fraction = float(match_table_fraction)
        # Single query: acctr_greedy_d.._tf.._q9 (as before). Batch: acctr_greedy_d.._tf.._q1q3q9 here, and each
        # query in the batch gets this label plus its own id, e.g. acctr_greedy_d.._tf.._q1q3q9_q3.
        label = f"{args.hotness_source}_greedy_d{match_dam_size}_tf{int(dam_size*table_fraction/100)}_{match_batch_tag}"
        final_script_text += f"setting label {label}\n"
        final_script_text += f"hsh set_mem_capacity {dam_size} 1000000000000\n"
        final_script_text += f"script {migration_script}\n"
        final_script_text += f"hsh mem_usage\n"
        for trial in range(num_trials):
            final_script_text += reset_commands()
            if len(query_ids) == 1:
                final_script_text += f"script {TPCH_QUERIES_DIR}/{query_ids[0]}.sql\n"
            else:
                # Queue the batch; its queries run concurrently when the queue is closed (HANDOFF section 14).
                final_script_text += "hsh query_queue start\n"
                for query_id in query_ids:
                    final_script_text += f"setting label {label}_q{query_id}\n"
                    final_script_text += f"script {TPCH_QUERIES_DIR}/{query_id}.sql\n"
                final_script_text += "hsh query_queue end\n"
            final_script_text += f"hsh mem_usage\n"
        final_script_text += reset_commands()
    final_script_text += "hsh mem_usage\n"
    final_script_text += "quit\n"

    with open(output_file, 'w') as f:
        f.write(final_script_text)
