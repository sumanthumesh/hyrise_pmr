import os
import sys
import argparse
import re


HYRISE_ROOT = os.path.abspath("../..")
TPCH_QUERIES_DIR = os.path.abspath(f"{HYRISE_ROOT}/../tpch_queries")

def comma_separated_list(string):
    return [item.strip() for item in string.split(',') if item.strip()]

if __name__ == "__main__":

    parser = argparse.ArgumentParser("Given a list of mapping/migration sql scripts, generate a single sql script to run all of them with a single generate_tpch command")
    parser.add_argument("-t", "--table-loc", choices=["local", "remote"], help="Where should the tables be located (local or remote)")
    parser.add_argument("-e", "--execution-mode", choices=["local", "remote", "greedy"], help="Execution memory strategy")
    parser.add_argument("-s","--scaling-factor", type=int, required=True, help="Scaling factor for the generate_tpch command")
    parser.add_argument("--local-dram-size", required=True, help="Set of comma separated floats which when multipled by scale factor in GB give the local dram capacity")
    parser.add_argument("-n","--num-trials", required=True, help="Number of times to run each query (for averaging)")
    parser.add_argument("-o","--output-file", required=True, help="Path to the output sql file")

    args = parser.parse_args()

    local_dram_sizes_arg = comma_separated_list(args.local_dram_size)
    execution_mode = args.execution_mode[0].upper() + args.execution_mode[1:].lower()
    table_loc = args.table_loc
    scaling_factor = args.scaling_factor
    local_dram_sizes_bytes = [int(float(size) * scaling_factor * 2**30) for size in local_dram_sizes_arg]
    num_trials = int(args.num_trials)
    output_file = os.path.abspath(args.output_file)

    final_script_text = (
        f"setting print off\n"
        f"setting binary_caching on\n"
        f"setting workers 16\n"
        f"generate_tpch {scaling_factor}\n"
        f"hsh mem_usage\n"
        f"script {HYRISE_ROOT}/myscripts/all_cols_to_{table_loc}.sql\n"
        f"hsh mem_usage\n"
        f"hsh new_mem {int(scaling_factor*2**30)} 0 2 prefault\n"
        f"hsh new_mem {int(scaling_factor*2**30)} 1 3 prefault\n"
        f"hsh mem_usage\n"
        f"setting workers 8\n"
        f"setting mem_strategy {execution_mode}\n"
    )

    tpch_query_ids = [1,2,3,4,5,6,7,8,9,10,11,12,13,14,16,17,18,19,20,21,22]

    for local_dram_size in local_dram_sizes_bytes:
        for query_id in tpch_query_ids:
            final_script_text += f"setting label {table_loc}_{execution_mode}_d{local_dram_size}_tf{0}_q{query_id}\n"
            final_script_text += f"hsh set_mem_capacity {local_dram_size} 1000000000000\n"
            for trial in range(num_trials):
                final_script_text += f"hsh clear_plan_caches\n"
                final_script_text += f"hsh clear_pipeline\n"
                final_script_text += f"hsh reset_exec_pools\n"
                final_script_text += f"script {TPCH_QUERIES_DIR}/{query_id}.sql\n"
                final_script_text += f"hsh mem_usage\n"
            final_script_text += f"hsh clear_plan_caches\n"
            final_script_text += f"hsh clear_pipeline\n"
            final_script_text += f"hsh reset_exec_pools\n"
    final_script_text += "hsh mem_usage\n"
    final_script_text += "quit\n"

    with open(output_file, 'w') as f:
        f.write(final_script_text)
