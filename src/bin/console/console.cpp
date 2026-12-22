#include "console.hpp"

#include <setjmp.h> // NOLINT(hicpp-deprecated-headers,modernize-deprecated-headers)

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <inttypes.h>
#include <iomanip>
#include <iostream>
#include <latch>
#include <malloc.h>
#include <memory>
#include <regex>
#include <sstream>
#include <set>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/join.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <boost/lexical_cast.hpp>
#include <readline/history.h>  // NOLINT(build/include_order): cpplint considers readline headers as C system headers.
#include <readline/readline.h> // NOLINT(build/include_order)

#include "SQLParser.h"
#include "SQLParserResult.h"
#include "magic_enum/magic_enum.hpp"
#include "nlohmann/json.hpp"

#include "benchmark_config.hpp"
#include "hyrise.hpp"
#include "logical_query_plan/lqp_utils.hpp"
#include "memory/default_memory_resource.hpp"
#include "memory/mem_manager.hpp"
#include "operators/export.hpp"
#include "operators/get_table.hpp"
#include "operators/import.hpp"
#include "operators/print.hpp"
#include "operators/table_wrapper.hpp"
#include "optimizer/join_ordering/join_graph.hpp"
#include "optimizer/optimizer.hpp"
#include "pagination.hpp"
#include "scheduler/immediate_execution_scheduler.hpp"
#include "scheduler/node_queue_scheduler.hpp"
#include "sql/sql_pipeline.hpp"
#include "sql/sql_pipeline_builder.hpp"
#include "sql/sql_pipeline_statement.hpp"
#include "sql/sql_plan_cache.hpp"
#include "sql/sql_translator.hpp"
#include "ssb/ssb_table_generator.hpp"
#include "storage/chunk_encoder.hpp"
#include "storage/base_value_segment.hpp"
#include "storage/encoding_type.hpp"
#include "storage/reference_segment.hpp"
#include "storage/abstract_encoded_segment.hpp"
#include "storage/segment_encoding_utils.hpp"
#include "storage/vector_compression/fixed_width_integer/fixed_width_integer_vector.hpp"
#include "storage/migration.hpp"
#include "tpcc/tpcc_table_generator.hpp"
#include "tpcds/tpcds_table_generator.hpp"
#include "tpch/tpch_constants.hpp"
#include "tpch/tpch_table_generator.hpp"
#include "types.hpp"
#include "utils/assert.hpp"
#include "utils/debug_util.hpp"
#include "utils/format_duration.hpp"
#include "utils/invalid_input_exception.hpp"
#include "utils/segment_access_summary.hpp"
#include "utils/load_table.hpp"
#include "utils/meta_table_manager.hpp"
#include "utils/print_utils.hpp"
#include "utils/string_utils.hpp"
#include "visualization/join_graph_visualizer.hpp"
#include "visualization/lqp_visualizer.hpp"
#include "visualization/pqp_visualizer.hpp"

#define ANSI_COLOR_RED "\x1B[31m"   // NOLINT(cppcoreguidelines-macro-usage)
#define ANSI_COLOR_GREEN "\x1B[32m" // NOLINT(cppcoreguidelines-macro-usage)
#define ANSI_COLOR_RESET "\x1B[0m"  // NOLINT(cppcoreguidelines-macro-usage)

#define ANSI_COLOR_RED_RL "\001\x1B[31m\002"   // NOLINT(cppcoreguidelines-macro-usage)
#define ANSI_COLOR_GREEN_RL "\001\x1B[32m\002" // NOLINT(cppcoreguidelines-macro-usage)
#define ANSI_COLOR_RESET_RL "\001\x1B[0m\002"  // NOLINT(cppcoreguidelines-macro-usage)

// Returns a string containing a timestamp of the current date and time.
std::string current_timestamp()
{
    auto time = std::time(nullptr);
    const auto local_time = *std::localtime(&time); // NOLINT(concurrency-mt-unsafe): not called concurrently.

    auto oss = std::ostringstream{};
    oss << std::put_time(&local_time, "%Y-%m-%d %H:%M:%S");
    return oss.str();
}

namespace
{

/**
 * Buffer for program state
 *
 * We use this to make Ctrl+C work on all platforms by jumping back into main() from the Ctrl+C signal handler. This
 * was the only way to get this to work on all platforms inclusing macOS.
 * See here (https://github.com/hyrise/hyrise/pull/198#discussion_r135539719) for a discussion about this.
 *
 * The known caveats of goto/longjmp aside, this will probably also cause problems (queries continuing to run in the
 * background) when the scheduler/multithreading is enabled.
 */
sigjmp_buf jmp_env; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

// Removes the coloring commands (e.g. '\x1B[31m') from input, to have a clean logfile.
// If remove_rl_codes_only is true, then it only removes the Readline specific escape sequences '\001' and '\002'
std::string remove_coloring(const std::string &input, bool remove_rl_codes_only = false)
{
    // Matches any characters that need to be escaped in RegEx except for '|'.
    const auto special_chars = std::regex{R"([-[\]{}()*+?.,\^$#\s])"};
    auto sequences = std::string{"\x1B[31m|\x1B[32m|\x1B[0m|\001|\002"};
    if (remove_rl_codes_only)
    {
        sequences = "\001|\002";
    }
    const auto sanitized_sequences = std::regex_replace(sequences, special_chars, R"(\$&)");

    // Remove coloring commands and escape sequences before writing to logfile.
    const auto expression = std::regex{"(" + sanitized_sequences + ")"};
    return std::regex_replace(input, expression, "");
}

std::vector<std::string> tokenize(std::string input)
{
    boost::algorithm::trim<std::string>(input);

    // Remove whitespace duplicates to not get empty tokens after boost::algorithm::split.
    const auto both_are_spaces = [](char left, char right)
    {
        return (left == right) && (left == ' ');
    };
    const auto unique_range = std::ranges::unique(input, both_are_spaces);
    input.erase(unique_range.begin(), unique_range.end());

    auto tokens = std::vector<std::string>{};
    boost::algorithm::split(tokens, input, boost::is_space());

    return tokens;
}

} // namespace

namespace hyrise
{

Console::Console()
    : _prompt("> "),
      _out(std::cout.rdbuf()),
      _log("console.log", std::ios_base::app | std::ios_base::out),
      _verbose(false),
      _pagination_active(false)
{
    // Init readline basics, tells readline to use our custom command completion function.
    rl_attempted_completion_function = &Console::_command_completion;
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast)
    rl_completer_word_break_characters = const_cast<char *>(" \t\n\"\\'`@$><=;|&{(");

    // Set Hyrise caches.
    Hyrise::get().default_pqp_cache = std::make_shared<SQLPhysicalPlanCache>();
    Hyrise::get().default_lqp_cache = std::make_shared<SQLLogicalPlanCache>();

    // Use scheduler.
    Hyrise::get().set_scheduler(std::make_shared<NodeQueueScheduler>());

    // Register default commands.
    register_command("exit", std::bind(&Console::_exit, this, std::placeholders::_1));
    register_command("quit", std::bind(&Console::_exit, this, std::placeholders::_1));

    register_command("help", std::bind(&Console::_help, this, std::placeholders::_1));
    register_command("generate_tpcc", std::bind(&Console::_generate_tpcc, this, std::placeholders::_1));
    register_command("generate_tpch", std::bind(&Console::_generate_tpch, this, std::placeholders::_1));
    register_command("generate_tpcds", std::bind(&Console::_generate_tpcds, this, std::placeholders::_1));
    register_command("generate_ssb", std::bind(&Console::_generate_ssb, this, std::placeholders::_1));
    register_command("load", std::bind(&Console::_load_table, this, std::placeholders::_1));
    register_command("export", std::bind(&Console::_export_table, this, std::placeholders::_1));
    register_command("script", std::bind(&Console::_exec_script, this, std::placeholders::_1));
    register_command("print", std::bind(&Console::_print_table, this, std::placeholders::_1));
    register_command("visualize", std::bind(&Console::_visualize, this, std::placeholders::_1));
    register_command("txinfo", std::bind(&Console::_print_transaction_info, this));
    register_command("pwd", std::bind(&Console::_print_current_working_directory, this));
    register_command("pid", std::bind(&Console::_print_current_process_id, this));
    register_command("setting", std::bind(&Console::_change_runtime_setting, this, std::placeholders::_1));
    register_command("load_plugin", std::bind(&Console::_load_plugin, this, std::placeholders::_1));
    register_command("unload_plugin", std::bind(&Console::_unload_plugin, this, std::placeholders::_1));
    register_command("reset", std::bind(&Console::_reset, this));
    register_command("move2cxl", std::bind(&Console::_move2cxl, this, std::placeholders::_1));
    register_command("create_mem", std::bind(&Console::_create_mem, this, std::placeholders::_1));
    register_command("hsh", std::bind(&Console::_hshell, this, std::placeholders::_1));
    register_command("dump_addr", std::bind(&Console::_dump_addr, this));
}

Console::~Console()
{
    _rollback();
    Hyrise::get().scheduler()->finish();

    out("Bye.\n");

    // Timestamp dump only to logfile.
    out("--- Session end --- " + current_timestamp() + "\n", false);
}

int Console::read()
{
    char *buffer = nullptr;

    // Prompt user for input.
    buffer = readline(_prompt.c_str());
    if (!buffer)
    {
        return ReturnCode::Quit;
    }

    auto input = std::string{buffer};
    boost::algorithm::trim<std::string>(input);

    // Only save non-empty commands to history.
    if (!input.empty())
    {
        add_history(buffer);
        // Save command to history file.
        if (!_history_file.empty())
        {
            if (append_history(1, _history_file.c_str()) != 0)
            {
                out("Error appending to history file: " + _history_file + "\n");
            }
        }
    }

    // Free buffer, since readline() allocates new string every time.
    std::free(buffer); // NOLINT(cppcoreguidelines-no-malloc,hicpp-no-malloc,cppcoreguidelines-owning-memory)

    return _eval(input);
}

int Console::execute_script(const std::string &filepath)
{
    return _exec_script(filepath);
}

int Console::_eval(const std::string &input)
{
    // Do nothing if no input was given.
    if (input.empty() && _multiline_input.empty())
    {
        return ReturnCode::Ok;
    }

    // Dump command to logfile, and to the Console if input comes from a script file. Also remove Readline specific
    // escape sequences ('\001' and '\002') to make it look normal.
    out(remove_coloring(_prompt + input + "\n", true), _verbose);

    // Check if we already are in multiline input.
    if (_multiline_input.empty())
    {
        // Check if a registered command was entered.
        const auto command_name = input.substr(0, input.find_first_of(" \n;"));
        const auto it = _commands.find(command_name);
        if (it != _commands.end())
        {
            if (_query_queue_active)
            {
                if (command_name == "quit" || command_name == "exit")
                {
                    out("Warning: query queue still open, discarding " + std::to_string(_query_queue.size()) +
                        " queued queries\n");
                    _query_queue.clear();
                    _query_queue_active = false;
                }
                else if (!_allowed_while_query_queue_open(command_name, input))
                {
                    out("Error: '" + command_name +
                        "' is not allowed while a query queue is open (allowed: SQL, script, setting label, hsh "
                        "query_queue end)\n");
                    return ReturnCode::Error;
                }
            }
            return _eval_command(it->second, input);
        }

        // Regard query as complete if input is valid and not already in multiline.
        auto parse_result = hsql::SQLParserResult{};
        hsql::SQLParser::parse(input, &parse_result);
        if (parse_result.isValid())
        {
            return _eval_sql(input);
        }
    }

    // Regard query as complete if last character is semicolon, regardless of multiline or not.
    if (input.back() == ';')
    {
        const auto return_code = _eval_sql(_multiline_input + input);
        _multiline_input = "";
        return return_code;
    }

    // If query is not complete(/valid), and the last character is not a semicolon, enter/continue multiline.
    _multiline_input += input;
    _multiline_input += '\n';
    return ReturnCode::Multiline;
}

int Console::_eval_command(const CommandFunction &func, const std::string &command)
{
    auto cmd = command;
    if (command.back() == ';')
    {
        cmd = command.substr(0, command.size() - 1);
    }
    boost::algorithm::trim<std::string>(cmd);

    const auto first = cmd.find(' ');
    const auto last = cmd.find('\n');

    // If no whitespace is found, zero arguments are provided.
    if (std::string::npos == first)
    {
        return static_cast<int>(func(""));
    }

    auto args = cmd.substr(first + 1, last - (first + 1));

    // Remove whitespace duplicates in args.
    const auto both_are_spaces = [](char left, char right)
    {
        return (left == right) && (left == ' ');
    };
    const auto unique_range = std::ranges::unique(args, both_are_spaces);
    args.erase(unique_range.begin(), unique_range.end());

    return static_cast<int>(func(args));
}

bool Console::_initialize_pipeline(const std::string &sql)
{
    try
    {
        auto builder = SQLPipelineBuilder{sql};
        if (_explicitly_created_transaction_context)
        {
            builder.with_transaction_context(_explicitly_created_transaction_context);
        }
        _sql_pipeline = std::make_unique<SQLPipeline>(builder.create_pipeline());
    }
    catch (const InvalidInputException &exception)
    {
        out(std::string(exception.what()) + '\n');
        return false;
    }

    return true;
}

bool Console::_allowed_while_query_queue_open(const std::string &command_name, const std::string &input) const
{
    if (command_name == "script")
    {
        return true;
    }

    auto command = input;
    if (!command.empty() && command.back() == ';')
    {
        command.pop_back();
    }
    const auto tokens = tokenize(command);

    if (command_name == "setting")
    {
        return tokens.size() >= 2 && tokens[1] == "label";
    }
    if (command_name == "hsh")
    {
        // `start` is let through so that the handler can report that a queue is already open.
        return tokens.size() >= 2 && tokens[1] == "query_queue";
    }
    return false;
}

int Console::_eval_sql(const std::string &sql)
{
    if (_query_queue_active)
    {
        // Label and script file are captured now: they may change before `hsh query_queue end` runs the batch.
        _query_queue.push_back({sql, Hyrise::get().label, Hyrise::get().recently_parsed_script_file});
        out("Queued query " + std::to_string(_query_queue.size() - 1) + "\n");
        return ReturnCode::Ok;
    }

    if (!_initialize_pipeline(sql))
    {
        return ReturnCode::Error;
    }

    try
    {
        _sql_pipeline->get_result_tables();
    }
    catch (const InvalidInputException &exception)
    {
        out(std::string(exception.what()) + "\n");
        out("Following statements have not been executed.\n");
        if (!_explicitly_created_transaction_context && _sql_pipeline->statement_count() > 1)
        {
            out("All previous statements have been committed.\n");
        }

        // Store the transaction context as potentially modified by the pipeline. It might be a new context if a transaction
        // was started or nullptr if we are in auto-commit mode or the last transaction was finished.
        _explicitly_created_transaction_context = _sql_pipeline->transaction_context();

        _sql_pipeline.reset();

        return ReturnCode::Error;
    }

    _explicitly_created_transaction_context = _sql_pipeline->transaction_context();

    const auto [pipeline_status, table] = _sql_pipeline->get_result_table();
    // Failed (i.e., conflicted) pipelines should be impossible in the single-user console.
    Assert(pipeline_status == SQLPipelineStatus::Success, "Unexpected pipeline status.");

    const auto row_count = table ? table->row_count() : 0;

    // Print result to console and logfile.
    if (table && Hyrise::get().print_out())
    {
        out(table);
    }

    out("===\n");
    out(std::to_string(row_count) + " rows total\n");

    auto stream = std::ostringstream{};
    stream << _sql_pipeline->metrics();

    out(stream.str());

    if (_reset_pipeline_after_exec)
    {
        if (_sql_pipeline->pqp_cache)
        {
            _sql_pipeline->pqp_cache->clear();
        }
        if (_sql_pipeline->lqp_cache)
        {
            _sql_pipeline->lqp_cache->clear();
        }

        _sql_pipeline.reset();
    }

    // Reset the operators global IDs to zero to avoid large numbers in the next visualization.
    AbstractOperator::global_operator_id = 0;

    return ReturnCode::Ok;
}

void Console::register_command(const std::string &name, const CommandFunction &func)
{
    _commands[name] = func;
}

Console::RegisteredCommands Console::commands()
{
    return _commands;
}

void Console::set_prompt(const std::string &prompt)
{
    if constexpr (HYRISE_DEBUG)
    {
        _prompt = ANSI_COLOR_RED_RL "(debug)" ANSI_COLOR_RESET_RL + prompt;
    }
    else
    {
        _prompt = ANSI_COLOR_GREEN_RL "(release)" ANSI_COLOR_RESET_RL + prompt;
    }
}

void Console::set_logfile(const std::string &logfile)
{
    _log = std::ofstream(logfile, std::ios_base::app | std::ios_base::out);
}

void Console::set_console_path(const std::string &path)
{
    _path = path;
}

void Console::load_history(const std::string &history_file)
{
    _history_file = history_file;

    // Check if history file exist, create empty history file if not.
    const auto file = std::ifstream{_history_file};
    if (!file.good())
    {
        out("Creating history file: " + _history_file + "\n");
        if (write_history(_history_file.c_str()) != 0)
        {
            out("Error creating history file: " + _history_file + "\n");
            return;
        }
    }

    if (read_history(_history_file.c_str()) != 0)
    {
        out("Error reading history file: " + _history_file + "\n");
    }
}

void Console::out(const std::string &output, bool console_print)
{
    if (console_print)
    {
        _out << output;
    }
    // Remove coloring commands like '\x1B[32m' when writing to logfile.
    _log << remove_coloring(output);
    _log.flush();
}

void Console::out(const std::shared_ptr<const Table> &table, const PrintFlags flags)
{
    auto size_y = int32_t{0};
    auto size_x = int32_t{0};
    rl_get_screen_size(&size_y, &size_x);

    auto stream = std::stringstream{};
    Print::print(table, flags, stream);

    auto fits_on_one_page = true;
    const auto stream_backup = stream.str();
    auto line = std::string{};
    auto line_count = size_t{0};
    while (std::getline(stream, line, '\n'))
    {
        ++line_count;
        if (line.length() > static_cast<uint64_t>(size_x) || line_count > static_cast<uint64_t>(size_y) - 2)
        {
            fits_on_one_page = false;
            break;
        }
    }
    stream.str(stream_backup);

    static bool pagination_disabled = false;
    if (!fits_on_one_page && !std::getenv("TERM") && !pagination_disabled)
    { // NOLINT(concurrency-mt-unsafe)
        out("Your TERM environment variable is not set - most likely because you are running the console from an IDE. "
            "Pagination is disabled.\n\n");
        pagination_disabled = true;
    }

    // Paginate only if table has more rows or printed columns that fit in the terminal.
    if (fits_on_one_page || pagination_disabled)
    {
        _out << stream.rdbuf();
    }
    else
    {
        _pagination_active = true;
        Pagination(stream).display();
        _pagination_active = false;
    }
}

// Command functions

// NOLINTNEXTLINE: while this particular method could be made static, others cannot.
int Console::_exit(const std::string & /*args*/)
{
    std::cout << "$:Quit\n";
    return ReturnCode::Quit;
}

int Console::_help(const std::string & /*args*/)
{
    auto encoding_options = std::string{"                                                 Encoding options: "};
    encoding_options += all_encoding_options();
    // Split the encoding options in lines of 120 and add padding. For each input line, it takes up to 120 characters
    // and replaces the following space(s) with a new line. `(?: +|$)` is a non-capturing group that matches either
    // a non-zero number of spaces or the end of the line.
    const auto line_wrap = std::regex{"(.{1,120})(?: +|$)"};
    encoding_options =
        regex_replace(encoding_options, line_wrap, "$1\n                                                    ");
    // Remove the 49 spaces and the new line added at the end.
    encoding_options.resize(encoding_options.size() - 50);

    // clang-format off
  out("HYRISE SQL Interface\n\n");
  out("Available commands:\n");
  out("  generate_tpcc NUM_WAREHOUSES [CHUNK_SIZE] - Generate all TPC-C tables\n");
  out("  generate_tpch SCALE_FACTOR [CHUNK_SIZE]   - Generate all TPC-H tables\n");
  out("  generate_tpcds SCALE_FACTOR [CHUNK_SIZE]  - Generate all TPC-DS tables\n");
  out("  generate_ssb SCALE_FACTOR [CHUNK_SIZE]    - Generate all SSB tables\n");
  out("  load FILEPATH [TABLENAME [ENCODING]]      - Load table from disk specified by filepath FILEPATH, store it with name TABLENAME\n");  // NOLINT(whitespace/line_length)
  out("                                                   The import type is chosen by the type of FILEPATH.\n");
  out("                                                     Supported types: '.bin', '.csv', '.tbl'\n");
  out("                                                   If no table name is specified, the filename without extension is used\n");  // NOLINT(whitespace/line_length)
  out(encoding_options + "\n");
  out("  export TABLENAME FILEPATH                 - Export table named TABLENAME from storage manager to filepath FILEPATH\n");  // NOLINT(whitespace/line_length)
  out("                                                 The export type is chosen by the type of FILEPATH.\n");
  out("                                                   Supported types: '.bin', '.csv'\n");
  out("  script SCRIPTFILE                         - Execute script specified by SCRIPTFILE\n");
  out("  print TABLENAME                           - Fully print the given table (including MVCC data)\n");
  out("  visualize [options] [SQL]                 - Visualize a SQL query\n");
  out("                                                 Options\n");
  out("                                                  - {exec, noexec} Execute the query before visualization.\n");
  out("                                                                   Default: exec\n");
  out("                                                  - {lqp, unoptlqp, pqp, joins} Type of plan to visualize. unoptlqp gives the\n");  // NOLINT(whitespace/line_length)
  out("                                                                         unoptimized lqp; joins visualized the join graph.\n");  // NOLINT(whitespace/line_length)
  out("                                                                         Default: pqp\n");
  out("                                                SQL\n");
  out("                                                  - Optional, a query to visualize. If not specified, the last\n");  // NOLINT(whitespace/line_length)
  out("                                                    previously executed query is visualized.\n");
  out("  txinfo                                    - Print information on the current transaction\n");
  out("  pwd                                       - Print current working directory\n");
  out("  load_plugin FILE                          - Load and start plugin stored at FILE\n");
  out("  unload_plugin NAME                        - Stop and unload the plugin libNAME.so/dylib (also clears the query cache)\n");  // NOLINT(whitespace/line_length)
  out("  quit                                      - Exit the HYRISE Console\n");
  out("  help                                      - Show this message\n");
  out("  setting [property] [value]                - Change a runtime setting\n");
  out("           scheduler (on|off)               - Turn the scheduler on (default) or off\n");
  out("           binary_caching (on|off)          - Use cached binary tables for benchmarks (default) or not\n");
  out("  reset                                     - Clear all stored tables and cached query plans and restore the default settings\n\n");  // NOLINT(whitespace/line_length)
    // clang-format on

    return ReturnCode::Ok;
}

int Console::_generate_tpcc(const std::string &args)
{
    const auto arguments = tokenize(args);

    if (arguments.empty() || arguments.size() > 2)
    {
        // clang-format off
    out("Usage: ");
    out("  generate_tpcc NUM_WAREHOUSES [CHUNK_SIZE]   Generate TPC-C tables with the specified number of warehouses. \n");  // NOLINT(whitespace/line_length)
    out("                                              Chunk size is " + std::to_string(Chunk::DEFAULT_SIZE) + " by default. \n");  // NOLINT(whitespace/line_length)
        // clang-format on
        return ReturnCode::Error;
    }

    const auto num_warehouses = boost::lexical_cast<size_t>(arguments[0]);

    auto chunk_size = Chunk::DEFAULT_SIZE;
    if (arguments.size() > 1)
    {
        chunk_size = ChunkOffset{boost::lexical_cast<ChunkOffset::base_type>(arguments[1])};
    }

    out("Generating all TPCC tables (this might take a while) ...\n");
    const auto config = std::make_shared<BenchmarkConfig>(chunk_size, _binary_caching);
    TPCCTableGenerator{num_warehouses, config}.generate_and_store();

    return ReturnCode::Ok;
}

int Console::_generate_tpch(const std::string &args)
{
    const auto arguments = tokenize(args);

    if (arguments.empty() || arguments.size() > 2)
    {
        // clang-format off
    out("Usage: ");
    out("  generate_tpch SCALE_FACTOR [CHUNK_SIZE]   Generate TPC-H tables with the specified scale factor. \n");
    out("                                            Chunk size is " + std::to_string(Chunk::DEFAULT_SIZE) + " by default. \n");  // NOLINT(whitespace/line_length)
        // clang-format on
        return ReturnCode::Error;
    }

    const auto scale_factor = boost::lexical_cast<float>(arguments[0]);

    auto chunk_size = Chunk::DEFAULT_SIZE;
    if (arguments.size() > 1)
    {
        chunk_size = ChunkOffset{boost::lexical_cast<ChunkOffset::base_type>(arguments[1])};
    }

    out("Generating all TPCH tables (this might take a while) ...\n");
    const auto config = std::make_shared<BenchmarkConfig>(chunk_size, _binary_caching);
    TPCHTableGenerator{scale_factor, ClusteringConfiguration::None, config}.generate_and_store();

    return ReturnCode::Ok;
}

int Console::_generate_tpcds(const std::string &args)
{
    const auto arguments = tokenize(args);

    if (arguments.empty() || arguments.size() > 2)
    {
        out("Usage: ");
        out("  generate_tpcds SCALE_FACTOR [CHUNK_SIZE]   Generate TPC-DS tables with the specified scale factor. \n");
        out("                                             Chunk size is " + std::to_string(Chunk::DEFAULT_SIZE) +
            " by default. \n");
        return ReturnCode::Error;
    }

    const auto scale_factor = boost::lexical_cast<uint32_t>(arguments[0]);

    auto chunk_size = Chunk::DEFAULT_SIZE;
    if (arguments.size() > 1)
    {
        chunk_size = ChunkOffset{boost::lexical_cast<ChunkOffset::base_type>(arguments[1])};
    }

    out("Generating all TPC-DS tables (this might take a while) ...\n");
    const auto config = std::make_shared<BenchmarkConfig>(chunk_size, _binary_caching);
    TPCDSTableGenerator{scale_factor, config}.generate_and_store();

    return ReturnCode::Ok;
}

int Console::_generate_ssb(const std::string &args)
{
    const auto arguments = tokenize(args);

    if (arguments.empty() || arguments.size() > 2)
    {
        out("Usage: ");
        out("  generate_ssb SCALE_FACTOR [CHUNK_SIZE]   Generate SSB tables with the specified scale factor. \n");
        out("                                           Chunk size is " + std::to_string(Chunk::DEFAULT_SIZE) +
            " by default. \n");
        return ReturnCode::Error;
    }

    const auto scale_factor = boost::lexical_cast<float>(arguments[0]);

    auto chunk_size = Chunk::DEFAULT_SIZE;
    if (arguments.size() > 1)
    {
        chunk_size = ChunkOffset{boost::lexical_cast<ChunkOffset::base_type>(arguments[1])};
    }

    // Try to find dbgen binary.
    const auto executable_path = std::filesystem::canonical(_path).remove_filename();
    const auto ssb_dbgen_path = executable_path / "third_party/ssb-dbgen";
    const auto csv_meta_path = executable_path / "../resources/benchmark/ssb/schema";

    if (!std::filesystem::exists(ssb_dbgen_path / "dbgen"))
    {
        out(std::string{"SSB dbgen not found at "} + ssb_dbgen_path.string() + "\n");
        return ReturnCode::Error;
    }

    // Create the ssb_data directory (if needed) and generate the ssb_data/sf-... path.
    auto ssb_data_path = std::stringstream{};
    ssb_data_path << "ssb_data/sf-" << std::noshowpoint << scale_factor;
    std::filesystem::create_directories(ssb_data_path.str());

    out("Generating all SSB tables (this might take a while) ...\n");
    const auto config = std::make_shared<BenchmarkConfig>(chunk_size, _binary_caching);
    SSBTableGenerator{ssb_dbgen_path, csv_meta_path, ssb_data_path.str(), scale_factor, config}.generate_and_store();

    return ReturnCode::Ok;
}

int Console::_load_table(const std::string &args)
{
    const auto arguments = trim_and_split(args);

    if (arguments.empty() || arguments.size() > 3)
    {
        out("Usage:\n");
        out("  load FILEPATH [TABLENAME [ENCODING]]\n");
        return ReturnCode::Error;
    }

    const auto filepath = std::filesystem::path{arguments.at(0)};
    const auto tablename = arguments.size() >= 2 ? arguments.at(1) : std::string{filepath.stem()};

    out("Loading " + filepath.string() + " into table \"" + tablename + "\"\n");

    if (Hyrise::get().storage_manager.has_table(tablename))
    {
        out("Table \"" + tablename + "\" already existed. Replacing it.\n");
    }

    try
    {
        const auto importer = std::make_shared<Import>(filepath, tablename, Chunk::DEFAULT_SIZE);
        importer->execute();
    }
    catch (const std::exception &exception)
    {
        out("Error: Exception thrown while importing table:\n  " + std::string(exception.what()) + "\n");
        return ReturnCode::Error;
    }

    const auto encoding = arguments.size() == 3 ? arguments.at(2) : "Unencoded";

    const auto encoding_type = magic_enum::enum_cast<EncodingType>(encoding);
    if (!encoding_type)
    {
        out("Error: Invalid encoding type: '" + encoding + "', try one of these: " + all_encoding_options() + "\n");
        return ReturnCode::Error;
    }

    // Check if the specified encoding can be used.
    const auto &table = Hyrise::get().storage_manager.get_table(tablename);
    auto supported = true;
    for (auto column_id = ColumnID{0}; column_id < table->column_count(); ++column_id)
    {
        if (!encoding_supports_data_type(*encoding_type, table->column_data_type(column_id)))
        {
            out("Encoding \"" + encoding + "\" not supported for column \"" + table->column_name(column_id) +
                "\", table left unencoded\n");
            supported = false;
        }
    }

    if (supported)
    {
        out("Encoding \"" + tablename + "\" using " + encoding + "\n");
        auto immutable_chunks = std::vector<ChunkID>{};
        for (ChunkID chunk_id(0); chunk_id < table->chunk_count(); ++chunk_id)
        {
            if (!table->get_chunk(chunk_id)->is_mutable())
            {
                immutable_chunks.emplace_back(chunk_id);
            }
        }
        ChunkEncoder::encode_chunks(table, immutable_chunks, SegmentEncodingSpec{*encoding_type});
    }

    return ReturnCode::Ok;
}

int Console::_export_table(const std::string &args)
{
    const auto arguments = trim_and_split(args);

    if (arguments.size() != 2)
    {
        out("Usage:\n");
        out("  export TABLENAME FILEPATH\n");
        return ReturnCode::Error;
    }

    const auto &tablename = arguments.at(0);
    const auto &filepath = arguments.at(1);

    const auto &storage_manager = Hyrise::get().storage_manager;
    const auto &meta_table_manager = Hyrise::get().meta_table_manager;

    auto table_operator = std::shared_ptr<AbstractOperator>{};
    if (MetaTableManager::is_meta_table_name(tablename))
    {
        if (!meta_table_manager.has_table(tablename))
        {
            out("Error: MetaTable does not exist in MetaTableManager\n");
            return ReturnCode::Error;
        }
        table_operator = std::make_shared<TableWrapper>(meta_table_manager.generate_table(tablename));
    }
    else
    {
        if (!storage_manager.has_table(tablename))
        {
            out("Error: Table does not exist in StorageManager\n");
            return ReturnCode::Error;
        }
        table_operator = std::make_shared<GetTable>(tablename);
    }

    table_operator->execute();
    out("Exporting \"" + tablename + "\" into \"" + filepath + "\" ...\n");

    try
    {
        auto exporter = std::make_shared<Export>(table_operator, filepath);
        exporter->execute();
    }
    catch (const std::exception &exception)
    {
        out("Error: Exception thrown while exporting:\n  " + std::string(exception.what()) + "\n");
        return ReturnCode::Error;
    }

    return ReturnCode::Ok;
}

int Console::_print_table(const std::string &args)
{
    const auto arguments = trim_and_split(args);

    if (arguments.size() != 1)
    {
        out("Usage:\n");
        out("  print TABLENAME\n");
        return ReturnCode::Error;
    }

    const auto &tablename = arguments.at(0);

    const auto &storage_manager = Hyrise::get().storage_manager;
    if (!storage_manager.has_table(tablename))
    {
        out("Error: Table does not exist in StorageManager\n");
        return ReturnCode::Error;
    }

    const auto get_table = std::make_shared<GetTable>(tablename);
    get_table->execute();

    out(get_table->get_output(), PrintFlags::Mvcc);

    return ReturnCode::Ok;
}

int Console::_visualize(const std::string &input)
{
    /**
     * "visualize" supports three dimensions of options:
     *    - "noexec"; or implicit "exec", the execution of the specified query
     *    - "lqp", "unoptlqp", "joins"; or implicit "pqp"
     *    - A sql query can either be specified or not. If it is not, the previously executed query is visualized.
     */

    auto input_words = std::vector<std::string>{};
    boost::algorithm::split(input_words, input, boost::is_any_of(" \n"));

    constexpr auto EXEC = "exec";
    constexpr auto NOEXEC = "noexec";
    constexpr auto PQP = "pqp";
    constexpr auto LQP = "lqp";
    constexpr auto UNOPTLQP = "unoptlqp";
    constexpr auto JOINS = "joins";

    // Determine whether the specified query is to be executed before visualization.
    auto no_execute = false; // Default
    if (input_words.front() == NOEXEC || input_words.front() == EXEC)
    {
        no_execute = input_words.front() == NOEXEC;
        input_words.erase(input_words.begin());
    }

    // Determine the plan type to visualize.
    enum class PlanType : uint8_t
    {
        LQP,
        UnoptLQP,
        PQP,
        Joins
    };
    auto plan_type = PlanType::PQP;
    auto plan_type_str = std::string{"pqp"};
    if (input_words.front() == LQP || input_words.front() == UNOPTLQP || input_words.front() == PQP ||
        input_words.front() == JOINS)
    {
        if (input_words.front() == LQP)
        {
            plan_type = PlanType::LQP;
        }
        else if (input_words.front() == UNOPTLQP)
        {
            plan_type = PlanType::UnoptLQP;
        }
        else if (input_words.front() == JOINS)
        {
            plan_type = PlanType::Joins;
        }

        plan_type_str = input_words.front();
        input_words.erase(input_words.begin());
    }

    // Removes plan type and noexec (+ leading whitespace) so that only the sql string is left.
    const auto sql = boost::algorithm::join(input_words, " ");

    // If no SQL is provided, use the last execution. Else, create a new pipeline.
    if (!sql.empty() && !_initialize_pipeline(sql))
    {
        return ReturnCode::Error;
    }

    // If there is no pipeline (i.e., neither was SQL passed in with the visualize command, nor was there a previous
    // execution), return an error.
    if (!_sql_pipeline)
    {
        out("Error: Nothing to visualize.\n");
        return ReturnCode::Error;
    }

    if (no_execute && !sql.empty() && _sql_pipeline->requires_execution())
    {
        out("Error: We do not support the visualization of multiple dependent statements in 'noexec' mode.\n");
        return ReturnCode::Error;
    }

    const auto img_filename = plan_type_str + std::to_string(Hyrise::get().query_counter() - 1) + ".png";

    try
    {
        switch (plan_type)
        {
        case PlanType::LQP:
        case PlanType::UnoptLQP:
        {
            auto lqp_roots = std::vector<std::shared_ptr<AbstractLQPNode>>{};

            const auto &lqps = (plan_type == PlanType::LQP) ? _sql_pipeline->get_optimized_logical_plans()
                                                            : _sql_pipeline->get_unoptimized_logical_plans();

            lqp_roots.reserve(lqps.size());

            for (const auto &lqp : lqps)
            {
                lqp_roots.emplace_back(lqp);
            }

            auto visualizer = LQPVisualizer{};
            visualizer.visualize(lqp_roots, img_filename);
        }
        break;

        case PlanType::PQP:
        {
            if (!no_execute)
            {
                _sql_pipeline->get_result_table();

                // Store the transaction context as potentially modified by the pipeline. It might be a new context if a
                // transaction was started or nullptr if we are in auto-commit mode or the last transaction was finished.
                _explicitly_created_transaction_context = _sql_pipeline->transaction_context();
            }

            auto visualizer = PQPVisualizer{};
            visualizer.visualize(_sql_pipeline->get_physical_plans(), img_filename);
        }
        break;

        case PlanType::Joins:
        {
            out("NOTE: Join graphs will show only Cross and Inner joins, not Semi, Left, Right, Full outer, "
                "AntiNullAsTrue and AntiNullAsFalse joins.\n");

            auto join_graphs = std::vector<JoinGraph>{};

            const auto &lqps = _sql_pipeline->get_optimized_logical_plans();
            for (const auto &lqp : lqps)
            {
                const auto sub_lqps = lqp_find_subplan_roots(lqp);

                for (const auto &sub_lqp : sub_lqps)
                {
                    const auto sub_lqp_join_graphs = JoinGraph::build_all_in_lqp(sub_lqp);
                    for (const auto &sub_lqp_join_graph : sub_lqp_join_graphs)
                    {
                        join_graphs.emplace_back(sub_lqp_join_graph);
                    }
                }
            }

            auto visualizer = JoinGraphVisualizer{};
            visualizer.visualize(join_graphs, img_filename);
        }
        break;
        }
    }
    catch (const InvalidInputException &exception)
    {
        out(std::string(exception.what()) + '\n');
        return 0;
    }

    // NOLINTBEGIN(concurrency-mt-unsafe): system() is not thread-safe, but it is not used concurrently here.
    auto scripts_dir = std::string{"./scripts/"};
    auto ret = system((scripts_dir + "planviz/is_iterm2.sh 2>/dev/null").c_str());
    if (ret != 0)
    {
        // Try in parent directory.
        scripts_dir = std::string{"."} + scripts_dir;
        ret = system((scripts_dir + "planviz/is_iterm2.sh").c_str());
    }
    if (ret != 0)
    {
        std::string msg{"Currently, only iTerm2 can print the visualization inline. You can find the plan at "};
        msg += img_filename + "\n";
        out(msg);

        return ReturnCode::Ok;
    }

    const auto cmd = scripts_dir + "/planviz/imgcat.sh " + img_filename;
    ret = system(cmd.c_str());
    Assert(ret == 0, "Printing the image using ./scripts/imgcat.sh failed.");
    // NOLINTEND(concurrency-mt-unsafe)

    return ReturnCode::Ok;
}

int Console::_change_runtime_setting(const std::string &input)
{
    const auto property = input.substr(0, input.find_first_of(" \n"));
    const auto value = input.substr(input.find_first_of(" \n") + 1, input.size());

    if (property == "scheduler")
    {
        if (value == "on")
        {
            Hyrise::get().set_scheduler(std::make_shared<NodeQueueScheduler>());
            out("Scheduler turned on\n");
        }
        else if (value == "off")
        {
            Hyrise::get().set_scheduler(std::make_shared<ImmediateExecutionScheduler>());
            out("Scheduler turned off\n");
        }
        else
        {
            out("Usage: scheduler (on|off)\n");
            return 1;
        }
        return 0;
    }

    if (property == "workers")
    {
        auto num_workers = std::stoull(value);
        Assertf(num_workers > 0, "Number of workers must be greater than zero\n");
        NodeQueueScheduler::_preferred_worker_count = num_workers;
        Hyrise::get().set_scheduler(std::make_shared<NodeQueueScheduler>());
        out("Scheduler set to use " + std::to_string(num_workers) + " workers\n");
        return 0;
    }

    if (property == "label")
    {
        Hyrise::get().label = value;
        out("Label set to " + value + "\n");
        return 0;
    }

    if (property == "print")
    {
        if (value == "on")
        {
            Hyrise::get().print_out() = true;
            out("Print output turned on\n");
        }
        else if (value == "off")
        {
            Hyrise::get().print_out() = false;
            out("Print output turned off\n");
        }
        else
        {
            out("Usage: print (on|off)\n");
            return 1;
        }
        return 0;
    }

    if (property == "binary_caching")
    {
        if (value == "on")
        {
            _binary_caching = true;
            out("Binary caching turned on\n");
        }
        else if (value == "off")
        {
            _binary_caching = false;
            out("Binary caching turned off\n");
        }
        else
        {
            out("Usage: binary_caching (on|off)\n");
            return 1;
        }
        return 0;
    }
    
    if (property == "table_log")
    {
        if (value == "on")
        {
            Table::log_create_destroy = true;
            out("Table log turned on\n");
        }
        else if (value == "off")
        {
            Table::log_create_destroy = false;
            out("Table log turned off\n");
        }
        else
        {
            out("Usage: table_log (on|off)\n");
            return 1;
        }
        return 0;
    }

    if (property == "pipe_reset")
    {
        if (value == "on")
        {
            _reset_pipeline_after_exec = true;
            out("Pipeline reset turned on\n");
        }
        else if (value == "off")
        {
            _reset_pipeline_after_exec = false;
            out("Pipeline reset turned off\n");
        }
        else
        {
            out("Usage: pipe_reset (on|off)\n");
            return 1;
        }
        return 0;
    }
    if (property == "track_mem")
    {
        if (value == "on")
        {
            OperatorMemoryUsage::tracking_enabled = true;
            out("Memory tracking turned on\n");
        }
        else if (value == "off")
        {
            OperatorMemoryUsage::tracking_enabled = false;
            out("Memory tracking turned off\n");
        }
        else
        {
            out("Usage: track_mem (on|off)\n");
            return 1;
        }
        return 0;
    }
    if (property == "track_per_op_mem")
    {
        if (value == "on")
        {
            AbstractOperator::track_per_operator_memory = true;
            out("Per-operator memory delta tracking turned on (use SINGLE-worker only)\n");
        }
        else if (value == "off")
        {
            AbstractOperator::track_per_operator_memory = false;
            out("Per-operator memory delta tracking turned off\n");
        }
        else
        {
            out("Usage: track_per_op_mem (on|off)\n");
            return 1;
        }
        return 0;
    }
    if (property == "track_segment_type")
    {
        if (value == "on")
        {
            SegmentsUsed::tracking_enabled = true;
            out("Segment type tracking turned on\n");
        }
        else if (value == "off")
        {
            SegmentsUsed::tracking_enabled = false;
            out("Segment type tracking turned off\n");
        }
        else
        {
            out("Usage: track_segment_type (on|off)\n");
            return 1;
        }
        return 0;
    }
    if (property == "track_op_type")
    {
        if (value == "on")
        {
            OperatorsUsed::tracking_enabled = true;
            out("Operator type tracking turned on\n");
        }
        else if (value == "off")
        {
            OperatorsUsed::tracking_enabled = false;
            out("Operator type tracking turned off\n");
        }
        else
        {
            out("Usage: track_op_type (on|off)\n");
            return 1;
        }
        return 0;
    }
    if (property == "mem_strategy")
    {
        if (value == "TableGen")
        {
            MemManager::get().set_strategy(MemManager::AllocationStrategy::TableGen);
            out("Memory strategy set to TableGen\n");
        }
        else if (value == "PartialTableGen")
        {
            MemManager::get().set_strategy(MemManager::AllocationStrategy::PartialTableGen);
            out("Memory strategy set to PartialTableGen\n");
        }
        else if (value == "Local")
        {
            MemManager::get().set_strategy(MemManager::AllocationStrategy::Local);
            out("Memory strategy set to Local\n");
        }
        else if (value == "Remote")
        {
            MemManager::get().set_strategy(MemManager::AllocationStrategy::Remote);
            out("Memory strategy set to Remote\n");
        }
        else if (value == "Greedy")
        {
            MemManager::get().set_strategy(MemManager::AllocationStrategy::Greedy);
            out("Memory strategy set to Greedy\n");
        }
        else if (value == "Heap")
        {
            MemManager::get().set_strategy(MemManager::AllocationStrategy::Heap);
            out("Memory strategy set to Heap\n");
        }
        else
        {
            out("Usage: mem_strategy (Heap|TableGen|Local|Remote|Greedy)\n");
            return 1;
        }
        return 0;
    }

    if (property == "access_delta_tracking")
    {
        if (value == "on")
        {
            Hyrise::get().set_access_delta_tracking(true);
            out("Access delta tracking turned on\n");
        }
        else if (value == "off")
        {
            Hyrise::get().set_access_delta_tracking(false);
            out("Access delta tracking turned off\n");
        }
        else
        {
            out("Usage: access_delta_tracking (on|off)\n");
            return 1;
        }
        return 0;
    }

    if (property == "migration_method")
    {
        if (value == "copy")
        {
            MigrationEngine::migration_method = MigrationEngine::MigrationMethod::Copy;
        }
        else if (value == "move")
        {
            MigrationEngine::migration_method = MigrationEngine::MigrationMethod::Move;
        }
        else
        {
            out("Usage: migration_method (copy|move). Current: " +
                std::string{MigrationEngine::migration_method_name(MigrationEngine::migration_method)} + "\n");
            // Without a value, this only reports the current method.
            return value == property ? 0 : 1;
        }
        out("Migration method set to " +
            std::string{MigrationEngine::migration_method_name(MigrationEngine::migration_method)} + "\n");
        return 0;
    }

    if (property == "page_move_threads")
    {
        const auto is_digit = [](const char c) { return std::isdigit(static_cast<unsigned char>(c)) != 0; };
        // At most 6 digits, so that std::stoull cannot overflow.
        const auto is_number = !value.empty() && value.size() <= 6 && std::all_of(value.begin(), value.end(), is_digit);
        const auto thread_count = is_number ? std::stoull(value) : 0;
        if (thread_count == 0)
        {
            out("Usage: page_move_threads N (N >= 1). Current: " +
                std::to_string(MigrationEngine::page_move_threads) + "\n");
            return value == property ? 0 : 1;
        }
        MigrationEngine::page_move_threads = thread_count;
        out("Page moves use " + std::to_string(thread_count) + " threads\n");
        return 0;
    }

    if (property == "exec_memory_reuse")
    {
        if (value != "on" && value != "off")
        {
            out(std::string{"Usage: exec_memory_reuse (on|off). Current: "} +
                (MemManager::get().exec_memory_reuse() ? "on" : "off") + "\n");
            return value == property ? 0 : 1;
        }
        const auto error = MemManager::get().set_exec_memory_reuse(value == "on");
        if (!error.empty())
        {
            out("Error: " + error + "\n");
            return 1;
        }
        out(value == "on" ? "Execution pools 2 and 3 reuse freed memory (jemalloc arenas inside the pools)\n"
                          : "Execution pools 2 and 3 use bump allocation\n");
        return 0;
    }

    if (property == "max_concurrency")
    {
        const auto is_digit = [](const char c) { return std::isdigit(static_cast<unsigned char>(c)) != 0; };
        // At most 6 digits, so that std::stoull cannot overflow.
        const auto is_number = !value.empty() && value.size() <= 6 && std::all_of(value.begin(), value.end(), is_digit);
        if (!is_number)
        {
            out("Usage: max_concurrency N (N >= 1; 0 runs all queued queries at once). Current: " +
                std::to_string(_max_concurrency) + "\n");
            return value == property ? 0 : 1;
        }
        _max_concurrency = std::stoull(value);
        out(_max_concurrency == 0
                ? std::string{"Query batches run all queued queries at once\n"}
                : "Query batches run at most " + std::to_string(_max_concurrency) +
                      (_max_concurrency == 1 ? " query" : " queries") + " at a time\n");
        return 0;
    }

    if (property == "print_migration_stats")
    {
        if (value == "on")
        {
            MigrationEngine::print_migration_stats = true;
            out("Print migration stats turned on\n");
        }
        else if (value == "off")
        {
            MigrationEngine::print_migration_stats = false;
            out("Print migration stats turned off\n");
        }
        else
        {
            out("Usage: print_migration_stats (on|off)\n");
            return 1;
        }
        return 0;
    }
    
    if (property == "track_peak")
    {
        if (value == "on")
        {
            NumaMonotonicResource::track_peak = true;
            out("Track peak allocation turned on\n");
        }
        else if (value == "off")
        {
            NumaMonotonicResource::track_peak = false;
            out("Track peak allocation turned off\n");
        }
        else
        {
            out("Usage: track_peak (on|off)\n");
            return 1;
        }
        return 0;
    }

    out("Error: Unknown property\n");
    return 1;
}

int Console::_exec_script(const std::string &script_file)
{
    auto filepath = script_file;
    boost::algorithm::trim(filepath);
    auto script = std::ifstream{filepath};

    if (!script.good())
    {
        out("Error: Script file '" + filepath + "' does not exist.\n");
        return ReturnCode::Error;
    }

    if (!std::filesystem::is_regular_file(filepath))
    {
        out("Error: '" + filepath + "' is not a regular file.\n");
        return ReturnCode::Error;
    }

    out("Executing script file: " + filepath + "\n");
    Hyrise::get().recently_parsed_script_file = std::filesystem::absolute(filepath).string();
    _verbose = true;
    auto command = std::string{};
    // TODO(anyone): Use std::to_underlying(ReturnCode::Ok) once we use C++23.
    auto return_code = magic_enum::enum_underlying(ReturnCode::Ok);
    while (std::getline(script, command))
    {
        return_code = _eval(command);
        if (return_code == ReturnCode::Error || return_code == ReturnCode::Quit)
        {
            break;
        }
    }
    out("Executing script file done\n");
    _verbose = false;
    return return_code;
}

void print_memory()
{
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line))
    {
        if (line.rfind("VmRSS:", 0) == 0 || line.rfind("VmSize:", 0) == 0)
        {
            std::cout << line << "\n";
        }
    }
}

// size_t vmrss()
// {
//     std::ifstream in("/proc/self/status");
//     std::string line;
//     while (std::getline(in, line))
//     {
//         if (line.rfind("VmRSS:", 0) == 0)
//         {
//             return std::stol(line.substr(line.find_first_of("0123456789")));
//         }
//     }
//     return 0;
// }

// Run cmd in background, don't wait.
void run_detached(const char *cmd)
{
    pid_t pid = fork();
    if (pid < 0)
    {
        // fork failed
        return;
    }
    if (pid == 0)
    {
        // Child: exec the shell command
        execl("/bin/sh", "sh", "-c", cmd, (char *)nullptr);
        _exit(127); // exec failed
    }
    // Parent: just return, child continues in background
}

// int Console::_move2cxl(const std::string &args)
// {
//     const auto arguments = tokenize(args);

//     if (arguments.size() != 3)
//     {
//         // clang-format off
//     out("Usage: ");
//     out("  move2cxl TABLE_NAME COLUMN_NAME POOL_NAME  Move the column to cxl memory \n");  // NOLINT(whitespace/line_length)

//         // clang-format on
//         return ReturnCode::Error;
//     }

//     // Fetch table manager
//     auto &storage_manager = Hyrise::get().storage_manager;
//     // Check if table exists
//     auto &table_name = arguments[0];
//     if (!storage_manager.has_table(table_name))
//     {
//         std::cerr << "Cannot find table " << table_name << "\n";
//         return ReturnCode::Error;
//     }
//     auto table = storage_manager.get_table(table_name);
//     auto chunk_count = table->chunk_count();

//     auto &column_name = arguments[1];
//     // This will throw error if column does not exist
//     auto column_id = table->column_id_by_name(column_name);

//     // Fetch memory pool
//     auto &pool_name = arguments[2];
//     auto &pool_manager = Hyrise::get().mem_pool_manager;
//     auto mem_pool = pool_manager.get_pool(pool_name);

//     print_memory();

//     // Fetch migration engine
//     auto &migration_engine = Hyrise::get().migration_engine;

//     auto start_migration = std::chrono::system_clock::now();

//     size_t moved_bytes = 0;

//     // Loop over chunks
//     for (ChunkID cid = ChunkID{0}; cid < chunk_count; cid++)
//     {
//         auto chunk_ptr = table->get_chunk(cid);
//         // Fetch segments corresponding to column id
//         auto segment_ptr = chunk_ptr->get_segment(column_id);
//         Assertf(segment_ptr != nullptr, "Failed to fetch segment\n");

//         moved_bytes += segment_ptr->memory_usage(MemoryUsageCalculationMode::Full);

//         // Need to copy segment and replace the original segment ptr with this new one
//         // Cast to correct dictionary segment first
//         auto data_type = segment_ptr->data_type();
//         // auto abs_encoded_segment_ptr = std::dynamic_pointer_cast<AbstractEncodedSegment>(segment_ptr);
//         // Assertf(abs_encoded_segment_ptr != nullptr, "AbstractSegment to AbstractEncodedSegment conversion failed\n");

//         if (std::dynamic_pointer_cast<AbstractEncodedSegment>(segment_ptr))
//         {
//             switch (data_type)
//             {
//             case hyrise::DataType::Int:
//             {
//                 migration_engine.migrate_numerical_dictionary_segment<int32_t>(chunk_ptr, segment_ptr, column_id, mem_pool);
//                 break;
//             }
//             case hyrise::DataType::Long:
//             {
//                 migration_engine.migrate_numerical_dictionary_segment<int64_t>(chunk_ptr, segment_ptr, column_id, mem_pool);
//                 break;
//             }
//             case hyrise::DataType::Float:
//             {
//                 migration_engine.migrate_numerical_dictionary_segment<float>(chunk_ptr, segment_ptr, column_id, mem_pool);
//                 break;
//             }
//             case hyrise::DataType::Double:
//             {
//                 migration_engine.migrate_numerical_dictionary_segment<double>(chunk_ptr, segment_ptr, column_id, mem_pool);
//                 break;
//             }
//             case hyrise::DataType::String:
//             {
//                 migration_engine.migrate_string_dictionary_segment(chunk_ptr, segment_ptr, column_id, mem_pool);
//                 break;
//             }
//             default:
//                 std::cout << "Should not have reached here\n";
//                 return ReturnCode::Error;
//             }
//         }
//         else if (std::dynamic_pointer_cast<BaseValueSegment>(segment_ptr))
//         {
//             switch (data_type)
//             {
//             case DataType::Int:
//             {
//                 migration_engine.migrate_numerical_value_segment<int32_t>(chunk_ptr, segment_ptr, column_id, mem_pool);
//                 break;
//             }
//             case DataType::Long:
//             {
//                 migration_engine.migrate_numerical_value_segment<int64_t>(chunk_ptr, segment_ptr, column_id, mem_pool);
//                 break;
//             }
//             case DataType::Float:
//             {
//                 migration_engine.migrate_numerical_value_segment<float>(chunk_ptr, segment_ptr, column_id, mem_pool);
//                 break;
//             }
//             case DataType::Double:
//             {
//                 migration_engine.migrate_numerical_value_segment<double>(chunk_ptr, segment_ptr, column_id, mem_pool);
//                 break;
//             }
//             default:
//                 std::cout << "Should not have reached here\n";
//                 return ReturnCode::Error;
//             }
//         }
//         else
//         {
//             std::cout << "Segment type not Dictionary or ValueSegment, but is instead " << Print::_segment_type(segment_ptr) << "\n";
//             return ReturnCode::Error;
//         }
//     }

//     auto end_migration = std::chrono::system_clock::now();

//     auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end_migration - start_migration);

//     print_memory();
//     malloc_trim(0);
//     print_memory();

//     // std::cout<<"Migrated "<<moved_bytes<<" in "<<duration.count()<<" ns\n";
//     std::cout << moved_bytes << "," << duration.count() << "," << ((double)moved_bytes * std::pow(2, -30)) / ((double)duration.count() * 1e-9) << "GB/s\n";
//     // std::cout << "Migration Duration: " << duration.count() << "ns\n";
//     std::ofstream migration_log("migration_log.txt", std::ios_base::app);
//     migration_log << table_name << "," << column_name << "," << pool_name << "," << moved_bytes << "," << duration.count() << "\n";
//     migration_log.close();
//     return ReturnCode::Ok;
// }

int Console::_move2cxl(const std::string &args)
{
    const auto arguments = tokenize(args);

    if (arguments.size() != 3)
    {
        // clang-format off
    out("Usage: ");
    out("  move2cxl TABLE_NAME COLUMN_NAME NUMA_NODE  Move the column to cxl memory \n");  // NOLINT(whitespace/line_length)
    out("  (setting migration_method copy|move: copy into new pools, or move the pages of the column's pools)\n");  // NOLINT(whitespace/line_length)

        // clang-format on
        return ReturnCode::Error;
    }

    // Fetch table manager
    auto &storage_manager = Hyrise::get().storage_manager;
    // Check if table exists
    auto &table_name = arguments[0];
    if (!storage_manager.has_table(table_name))
    {
        std::cerr << "Cannot find table " << table_name << "\n";
        return ReturnCode::Error;
    }
    auto table_ptr = storage_manager.get_table(table_name);

    auto &column_name = arguments[1];

    int numa_node = boost::lexical_cast<int>(arguments[2]);

    if (_migration_queue_active) {
        _migration_queue.push_back({table_name, column_name, numa_node});
        return ReturnCode::Ok;
    }

    // Fetch migration engine
    auto &migration_engine = Hyrise::get().migration_engine;

    size_t moved_bytes = 0;

    const auto method = MigrationEngine::migration_method;
    auto start_migration = std::chrono::system_clock::now();

    if (method == MigrationEngine::MigrationMethod::Move)
    {
        if (!migration_engine->move_column(table_ptr, column_name, numa_node))
        {
            migration_engine->aggregate_migrated_status();
            return ReturnCode::Error;
        }
    }
    else
    {
        migration_engine->migrate_column(table_ptr, column_name, numa_node);
    }
    auto end_migration = std::chrono::system_clock::now();

    auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end_migration - start_migration);

    // print_memory();
    // malloc_trim(0);
    // print_memory();

    // std::cout<<"Migrated "<<moved_bytes<<" in "<<duration.count()<<" ns\n";
    // std::cout << moved_bytes << "," << duration.count() << "," << ((double)moved_bytes * std::pow(2, -30)) / ((double)duration.count() * 1e-9) << "GB/s\n";
    // std::cout << "Migration Duration: " << duration.count() << "ns\n";
    std::ofstream migration_log("migration_log.txt", std::ios_base::app);
    migration_log << table_name << "," << column_name << "," << MigrationEngine::migration_method_name(method) << ","
                  << moved_bytes << "," << duration.count() << "\n";
    migration_log.close();

    // Recalculate memory usage after migration
    migration_engine->aggregate_migrated_status();

    return ReturnCode::Ok;
}

int Console::_create_mem(const std::string &args)
{
    const auto arguments = tokenize(args);

    if (arguments.size() != 2)
    {
        // clang-format off
    out("Usage: ");
    out("  create_mem SIZE_IN_BYTES NUMA_NODE  Create memory resource for std::pmr\n");  // NOLINT(whitespace/line_length)

        // clang-format on
        return ReturnCode::Error;
    }

    // // Fetch pool manager
    // auto &mem_manager = MemoryManager::get();

    // auto pool_size = boost::lexical_cast<uint64_t>(arguments[1]);
    // auto numa_node = boost::lexical_cast<int>(arguments[2]);

    // size_t pool_id = MemManager::get().add_pool(pool_size, numa_node);

    // // Print out created pool details
    // std::printf("%lu,0x%016" PRIxPTR ",0x%016" PRIxPTR ",%lu\n",
    //             pool_id,
    //             reinterpret_cast<uintptr_t>(mem_pool_manager.get_pool(pool_id)->start_address()),
    //             reinterpret_cast<uintptr_t>(mem_pool_manager.get_pool(pool_id)->end_address()),
    //             mem_pool_manager.get_pool(pool_id)->size());

    return ReturnCode::Ok;
}

int Console::_hshell(const std::string &args)
{
    std::cout << "$:hsh "<< args << "\n";
    const auto arguments = tokenize(args);

    auto &cmd = arguments[0];
    if (cmd == "size")
    {
        if (arguments.size() != 3)
        {
            out("Usage: ");
            out("  hshell size TABLE_NAME COLUMN_NAME  Size of the column in bytes\n");
            return ReturnCode::Error;
        }

        // Fetch table manager
        auto &storage_manager = Hyrise::get().storage_manager;
        // Check if table exists
        auto &table_name = arguments[1];
        if (!storage_manager.has_table(table_name))
        {
            std::cerr << "Cannot find table " << table_name << "\n";
            return ReturnCode::Error;
        }

        size_t column_size = 0;

        auto table = storage_manager.get_table(table_name);
        auto &column_name = arguments[2];
        auto column_id = table->column_id_by_name(column_name);
        auto chunk_count = table->chunk_count();

        // Loop over chunks
        for (ChunkID cid = ChunkID{0}; cid < chunk_count; cid++)
        {
            auto chunk_ptr = table->get_chunk(cid);
            // Fetch segments corresponding to column id
            auto segment_ptr = chunk_ptr->get_segment(column_id);
            Assertf(segment_ptr != nullptr, "Failed to fetch segment\n");

            column_size += segment_ptr->memory_usage(MemoryUsageCalculationMode::Full);
        }

        std::cout << column_size << "B\n";
    }
    else if (cmd == "find_numa")
    {
        if (arguments.size() != 2)
        {
            out("Usage: ");
            out("  hshell find_numa MEM_RESOURCE_NAME  Find the NUMA node for the given memory resource\n");
            return ReturnCode::Error;
        }
        auto pool_id = boost::lexical_cast<size_t>(arguments[1]);
        auto &pool_manager = Hyrise::get().mem_pool_manager;
        auto mem_pool = pool_manager.get_pool(pool_id);

        std::cout << mem_pool->verify_numa_node() << "\n";
    }
    else if (cmd == "ops")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh ops  Print all the operators used\n");
            return ReturnCode::Error;
        }
        OperatorsUsed::get().print_operators_used();
    }
    else if (cmd == "segments")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh segments  Print all the segments used\n");
            return ReturnCode::Error;
        }
        SegmentsUsed::get().print_segments_used();
    }
    else if (cmd == "tables")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh tables  Print all the segments used\n");
            return ReturnCode::Error;
        }
        std::cout << "Existing table IDs:\n";
        for (auto &id : Table::_existing_table_ids)
        {
            std::cout << id << "\n";
        }
    }
    else if (cmd == "table_info")
    {
        if (arguments.size() != 1 && arguments.size() != 2)
        {
            out("Usage: ");
            out("  hsh table_info [TABLE_NAME]  Print table schema information\n");
            return ReturnCode::Error;
        }
        auto& storage_manager = Hyrise::get().storage_manager;
        auto print_table_details = [&](const std::string& table_name) {
            if (!storage_manager.has_table(table_name))
            {
                std::cerr << "Cannot find table " << table_name << "\n";
                return;
            }
            auto table = storage_manager.get_table(table_name);
            std::cout << "Table: " << table_name << "\n";
            std::cout << "Columns:\n";
            for (ColumnID column_id{0}; column_id < table->column_count(); ++column_id)
            {
                auto column_name = table->column_name(column_id);
                auto data_type = table->column_data_type(column_id);
                auto segment_descriptions = std::set<std::string>{};
                auto encoding_descriptions = std::set<std::string>{};
                const auto chunk_count = table->chunk_count();
                for (auto chunk_id = ChunkID{0}; chunk_id < chunk_count; ++chunk_id)
                {
                    const auto chunk = table->get_chunk(chunk_id);
                    if (!chunk)
                    {
                        continue;
                    }

                    const auto segment = chunk->get_segment(column_id);
                    if (!segment)
                    {
                        segment_descriptions.emplace("UnknownSegment");
                        encoding_descriptions.emplace("Unknown");
                        continue;
                    }

                    if (std::dynamic_pointer_cast<const ReferenceSegment>(segment))
                    {
                        segment_descriptions.emplace("ReferenceSegment");
                        encoding_descriptions.emplace("N/A");
                        continue;
                    }

                    if (std::dynamic_pointer_cast<const BaseValueSegment>(segment))
                    {
                        segment_descriptions.emplace("ValueSegment");
                    }
                    else if (std::dynamic_pointer_cast<const AbstractEncodedSegment>(segment))
                    {
                        segment_descriptions.emplace("EncodedSegment");
                    }
                    else
                    {
                        segment_descriptions.emplace("UnknownSegment");
                    }

                    const auto segment_encoding_spec = get_segment_encoding_spec(segment);
                    auto encoding_description = std::string{magic_enum::enum_name(segment_encoding_spec.encoding_type)};
                    if (segment_encoding_spec.vector_compression_type)
                    {
                        encoding_description +=
                            "/" + std::string{magic_enum::enum_name(*segment_encoding_spec.vector_compression_type)};
                    }
                    encoding_descriptions.emplace(encoding_description);
                }

                const auto encoding_info = encoding_descriptions.empty()
                                               ? std::string{"N/A"}
                                               : boost::algorithm::join(std::vector<std::string>{encoding_descriptions.begin(),
                                                                                                 encoding_descriptions.end()},
                                                                        ", ");
                const auto segment_info = segment_descriptions.empty()
                                              ? std::string{"UnknownSegment"}
                                              : boost::algorithm::join(std::vector<std::string>{segment_descriptions.begin(),
                                                                                                segment_descriptions.end()},
                                                                       ", ");

                std::cout << "  - " << column_name << ": " << data_type_to_string.left.at(data_type)
                          << " (segment: " << segment_info << ", encoding: "
                          << encoding_info << ")\n";
            }
        };
        if (arguments.size() == 1)
        {
            for (auto &table_name : storage_manager.table_names())
            {
                print_table_details(table_name);
            }
        }
        else
        {
            print_table_details(arguments[1]);
        }
    }
    else if (cmd == "mem_usage")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh mem_usage  Print memory usage statistics\n");
            return ReturnCode::Error;
        }

        std::cout<<"------------------------------------------\n";
        std::cout<<"Memory Usage Statistics:\n";
        print_memory();
        // Get from migration engine
        auto &migration_status = Hyrise::get().migration_engine->aggregate_migrated_status();
        for (const auto& status : migration_status)
        {
            std::cout << status.first << ": " << status.second.to_string() << "\n";
        }
        // Update MemManager with data from migration engine
        MemManager::get().update_migrated_status(migration_status);

        // Get from MemManager
        auto all_manager_pools_status = MemManager::get().all_pool_status();
        for (const auto& status : all_manager_pools_status)
        {
            std::cout << status.to_string() << "\n";
        }
        for (const auto pool_id : {size_t{2}, size_t{3}})
        {
            if (MemManager::get().exists(pool_id) && MemManager::get().get_pool(pool_id)->reuses_memory())
            {
                std::cout << "Pool " << pool_id << " reuses memory, " << MemManager::get().get_pool(pool_id)->arena_stats()
                          << "\n";
            }
        }
        auto &mem_manager_status = MemManager::get().aggregate_manager_status();
        for (const auto& status : mem_manager_status)
        {
            std::cout << status.first << ": " << status.second.to_string() << "\n";
        }
        // Get from DefaultMemoryResource
        auto default_mem_resource_status = DefaultResource::get().status();
        std::cout << default_mem_resource_status.to_string() << "\n";
        
        // Quick view from MemManager
        std::cout << "Quick Memory Usage Overview:\n";
        auto used_capacity = MemManager::get().quick_size_check();
        std::printf("Used Capacity: %lu, %lu\n", used_capacity.first, used_capacity.second);
        // Computed by update_migrated_status above, so they reflect the migrations done so far.
        const auto greedy_limits = MemManager::get().greedy_limits();
        std::printf("Greedy live-byte limits for pools 2, 3: %lu, %lu\n", greedy_limits.first, greedy_limits.second);
        // Occupancy as Greedy counts it: data outside the execution pools (taken off the capacity to get the limit)
        // plus the execution pool's live bytes (checked against the limit on every allocation).
        if (MemManager::get().strategy() == MemManager::AllocationStrategy::Greedy)
        {
            const auto [local, remote] = MemManager::get().greedy_occupancy();
            std::printf("Greedy occupancy for nodes 0, 1: %zu, %zu of capacity %zu, %zu (other data %zu, %zu + execution "
                        "pools 2, 3 live %zu, %zu)\n",
                        local.other_bytes + local.execution_live_bytes, remote.other_bytes + remote.execution_live_bytes,
                        local.capacity_bytes, remote.capacity_bytes, local.other_bytes, remote.other_bytes,
                        local.execution_live_bytes, remote.execution_live_bytes);
        }
        else
        {
            std::printf("Greedy occupancy: not tracked, the strategy is not Greedy\n");
        }
        std::cout<<"------------------------------------------\n";
    }
    else if (cmd == "track_mem")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh track_mem\n");
            return ReturnCode::Error;
        }
        std::string command = "../myscripts/memory_tracker.bin " + std::to_string(getpid()) + " mem_track_" + Hyrise::get().label + ".dat";
        run_detached(command.c_str());
    }
    else if (cmd == "print_mem_usage")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh print_mem_usage\n");
            return ReturnCode::Error;
        }
        OperatorMemoryUsage::get().print_memory_usage("mem_track_" + Hyrise::get().label + "_" + std::to_string(Hyrise::get().query_counter() - 1) + ".dat");
    }
    else if (cmd == "set_mem_capacity")
    {
        if (arguments.size() != 3)
        {
            out("Usage: ");
            out("  hsh set_mem_capacity LOCAL_CAPACITY REMOTE_CAPACITY\n");
            return ReturnCode::Error;
        }
        
        auto local_capacity = boost::lexical_cast<size_t>(arguments[1]);
        auto remote_capacity = boost::lexical_cast<size_t>(arguments[2]);
        MemManager::get().set_numa_node_capacities(local_capacity,remote_capacity);
    }
    else if (cmd == "reset_peak")
    {
        if (arguments.size() != 2)
        {
            out("Usage: ");
            out("  hsh reset_peak MEM_POOL_ID\n");
            return ReturnCode::Error;
        }
        
        auto resource_id = boost::lexical_cast<size_t>(arguments[1]);
        auto pool = MemManager::get().get_pool(resource_id);

        pool->reset_peak();

        std::printf("Peak usage of pool %lu reset!\n",resource_id);
    }
    else if (cmd == "new_mem")
    {
        if (arguments.size() != 4 && arguments.size() != 5)
        {
            out("Usage: ");
            out("  hsh new_mem SIZE NUM_NODE POOL_ID [serialize|prefault]\n");
            return ReturnCode::Error;
        }
        bool serialize = false, prefault = false;
        if (arguments.size() == 5)
        {
            if(arguments[4] == "serialize")
            {
                serialize = true;
            }
            else if (arguments[4] == "prefault")
            {
                prefault = true;
            }
            else
            {
                out("Error: optional argument should be prefault or serialize, not " + arguments[4] + "\n");
                return ReturnCode::Error;
            }
        }
        auto start = std::chrono::steady_clock::now();
        auto pool_id = MemManager::get().add_pool(boost::lexical_cast<size_t>(arguments[1]), boost::lexical_cast<int>(arguments[2]), boost::lexical_cast<size_t>(arguments[3]), serialize, prefault);
        auto end = std::chrono::steady_clock::now();
        if (prefault)
        {
            std::cout<<"Prefaulted pool created in "<<std::chrono::duration_cast<std::chrono::milliseconds>(end-start).count() << " ms\n";
        }
        auto pool = MemManager::get().get_pool(pool_id);
        std::printf("%lu,0x%016" PRIxPTR ",0x%016" PRIxPTR "\n",
                    pool_id,
                    reinterpret_cast<uintptr_t>(pool->start_address()),
                    reinterpret_cast<uintptr_t>(pool->end_address()));
    }
    else if (cmd == "delete_mem")
    {
        if (arguments.size() != 2)
        {
            out("Usage: ");
            out("  hsh delete_mem POOL_ID\n");
            return ReturnCode::Error;
        }
        std::cout<<"delete_mem "<<arguments[1]<<"\n";
        auto pool_id = boost::lexical_cast<size_t>(arguments[1]);
        auto pool = MemManager::get().get_pool(pool_id);
        if (pool->allocated_bytes() > 0)
        {
            out("Error: Cannot delete memory pool that still has allocated memory\n");
            return ReturnCode::Error;
        }
        else
        {
            MemManager::get().destroy_pool(pool_id);
            std::cout << "Deleted pool with ID: " << pool_id << "\n";
        }
    }
    else if (cmd == "col_sizes")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh col_sizes\n");
            return ReturnCode::Error;
        }
        auto column_sizes = Hyrise::get().migration_engine->column_sizes();
        auto json_out = nlohmann::json::object();
        for (const auto &[column_name, bytes] : column_sizes)
        {
            json_out[column_name] = bytes;
        }
        std::ofstream json_file("column_sizes.json");
        json_file << json_out.dump(2) << "\n";
    }
    else if (cmd == "queue")
    {
        if (arguments.size() != 2)
        {
            out("Usage: hsh queue (start|end)\n");
            return ReturnCode::Error;
        }
        if (arguments[1] == "start")
        {
            _migration_queue.clear();
            _migration_queue_active = true;
            _migration_queue_method = MigrationEngine::migration_method;
            out("Migration queue open (method " +
                std::string{MigrationEngine::migration_method_name(_migration_queue_method)} + ")\n");
        }
        else if (arguments[1] == "end")
        {
            _migration_queue_active = false;
            if (_migration_queue.empty())
            {
                out("Migration queue is empty, nothing to do\n");
                return ReturnCode::Ok;
            }

            out("Running " + std::to_string(_migration_queue.size()) + " migrations in parallel (method " +
                std::string{MigrationEngine::migration_method_name(_migration_queue_method)} + ")\n");
            auto &migration_engine = Hyrise::get().migration_engine;
            auto &sm = Hyrise::get().storage_manager;

            auto requests = std::vector<MigrationEngine::MigrationRequest>{};
            requests.reserve(_migration_queue.size());
            for (const auto &m : _migration_queue) {
                requests.push_back({sm.get_table(m.table_name), m.column_name, m.numa_node});
            }

            auto moved = true;
            if (_migration_queue_method == MigrationEngine::MigrationMethod::Move)
            {
                moved = migration_engine->run_parallel_page_moves(requests, Hyrise::get().label);
            }
            else
            {
                migration_engine->run_parallel_migrations(requests, Hyrise::get().label);
            }

            migration_engine->aggregate_migrated_status();
            _migration_queue.clear();
            if (!moved)
            {
                return ReturnCode::Error;
            }
            out("Parallel migration done\n");
        }
        else
        {
            out("Usage: hsh queue (start|end)\n");
            return ReturnCode::Error;
        }
    }
    else if (cmd == "clear_plan_caches")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh clear_plan_caches\n");
            return ReturnCode::Error;
        }
        if (Hyrise::get().default_pqp_cache)
        {
            Hyrise::get().default_pqp_cache->clear();
        }
        if (Hyrise::get().default_lqp_cache)
        {
            Hyrise::get().default_lqp_cache->clear();
        }
        out("Cleared PQP and LQP caches\n");
    }
    else if (cmd == "clear_pipeline")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh clear_pipeline\n");
            return ReturnCode::Error;
        }
        // The most recent SQLPipeline is still owned by the Console; its cached operator tree
        // transitively holds shared_ptr<AbstractSegment> to every storage segment it touched.
        // Releasing it is necessary before re-migrating those columns.
        _sql_pipeline.reset();
        // Pipelines of the last query batch hold the same kind of references.
        _batch_pipelines.clear();
        out("Released last SQLPipeline\n");
    }
    else if (cmd == "query_queue")
    {
        if (arguments.size() != 2)
        {
            out("Usage: hsh query_queue (start|end)\n");
            return ReturnCode::Error;
        }
        if (arguments[1] == "start")
        {
            if (_query_queue_active)
            {
                out("Error: a query queue is already open\n");
                return ReturnCode::Error;
            }
            _query_queue.clear();
            _query_queue_active = true;
            out("Query queue open\n");
        }
        else if (arguments[1] == "end")
        {
            if (!_query_queue_active)
            {
                out("Error: no query queue is open (use hsh query_queue start)\n");
                return ReturnCode::Error;
            }
            _query_queue_active = false;
            return _run_query_batch();
        }
        else
        {
            out("Usage: hsh query_queue (start|end)\n");
            return ReturnCode::Error;
        }
    }
    else if (cmd == "reset_exec_pools")
    {
        if (arguments.size() != 1)
        {
            out("Usage: ");
            out("  hsh reset_exec_pools\n");
            return ReturnCode::Error;
        }
        // Under Local/Remote/Greedy, pools 2 and 3 are the execution pools. Table-generation
        // pools 0/1 are frozen after load and migrated-column pools (id >= 100) hold permanent
        // storage — never reset those. reset() asserts on non-zero live bytes, so call
        // `hsh clear_plan_caches` and `hsh clear_pipeline` first to drop any lingering
        // shared_ptrs into these pools.
        for (const auto pool_id : {size_t{2}, size_t{3}})
        {
            if (MemManager::get().exists(pool_id))
            {
                MemManager::get().get_pool(pool_id)->reset();
            }
        }
        out(MemManager::get().exec_memory_reuse()
                ? "Reset execution pools (2, 3) counters (reuse on: the arenas keep their memory)\n"
                : "Reset execution pools (2, 3) bump pointers to start\n");
    }
    else
    {
        out("Error: Unknown hshell command\n");
        return ReturnCode::Error;
    }

    return ReturnCode::Ok;
}

int Console::_run_query_batch()
{
    auto queries = std::move(_query_queue);
    _query_queue.clear();

    if (queries.empty())
    {
        out("Query queue is empty, nothing to do\n");
        return ReturnCode::Ok;
    }

    // With the ImmediateExecutionScheduler, schedule() runs a task on the calling thread, so the queries would simply
    // execute one after another on this thread.
    if (!std::dynamic_pointer_cast<NodeQueueScheduler>(Hyrise::get().scheduler()))
    {
        out("Error: query batches require the NodeQueueScheduler (e.g., `setting workers 16`)\n");
        return ReturnCode::Error;
    }

    // These are single-query instruments: they either measure deltas on shared pools per operator or write to global
    // containers without synchronization while operators execute.
    auto conflicting_settings = std::vector<std::string>{};
    if (AbstractOperator::track_per_operator_memory)
    {
        conflicting_settings.emplace_back("track_per_op_mem");
    }
    if (OperatorsUsed::tracking_enabled)
    {
        conflicting_settings.emplace_back("track_op_type");
    }
    if (SegmentsUsed::tracking_enabled)
    {
        conflicting_settings.emplace_back("track_segment_type");
    }
    if (OperatorMemoryUsage::tracking_enabled)
    {
        conflicting_settings.emplace_back("track_mem");
    }
    if (Table::log_create_destroy)
    {
        conflicting_settings.emplace_back("Table::log_create_destroy");
    }
    if (!conflicting_settings.empty())
    {
        out("Error: turn off " + boost::algorithm::join(conflicting_settings, ", ") +
            " before running a query batch\n");
        return ReturnCode::Error;
    }

    // Release the previous batch (and its references to storage segments) before planning the next one.
    _batch_pipelines.clear();

    auto batch_info = std::make_shared<QueryBatchInfo>();
    batch_info->batch_id = _batch_counter++;
    const auto batch_tag = "[batch " + std::to_string(batch_info->batch_id) + "] ";

    // With pipe_reset on, each query's pipeline is released as soon as the query finishes (see the client loop below).
    const auto release_finished_pipelines = _reset_pipeline_after_exec;

    // Plan every query (parse -> LQP -> optimize -> PQP -> tasks) before any of them executes. Statement query IDs are
    // assigned here, in queue order. Batch pipelines always auto-commit; they are meant for read-only queries.
    auto pipelines = std::vector<std::unique_ptr<SQLPipeline>>{};
    pipelines.reserve(queries.size());
    for (auto query_index = size_t{0}; query_index < queries.size(); ++query_index)
    {
        const auto &query = queries[query_index];
        try
        {
            auto builder = SQLPipelineBuilder{query.sql};
            builder.with_run_info(QueryRunInfo{query.label, query.script_file, batch_info});
            if (release_finished_pipelines)
            {
                // The PQP cache stores the plan object that is then executed (later hits get deep copies), so the first
                // instance of each query would keep its operators and result alive in the cache after its pipeline is
                // released. The LQP cache holds no data and stays.
                builder.with_pqp_cache(nullptr);
            }
            auto pipeline = std::make_unique<SQLPipeline>(builder.create_pipeline());
            pipeline->get_tasks();
            pipelines.emplace_back(std::move(pipeline));
        }
        catch (const std::exception &exception)
        {
            out(batch_tag + "Error: planning query " + std::to_string(query_index) + " (" + query.script_file +
                ") failed: " + exception.what() + "\n");
            out(batch_tag + "Batch cancelled, no query was executed\n");
            return ReturnCode::Error;
        }
    }

    // Batch-level memory baseline. reset_peak() is called here, once, instead of per query (see
    // SQLPipelineStatement::get_result_table). Peaks are only tracked with `setting track_peak on`.
    auto total_allocated_before = std::unordered_map<size_t, size_t>{};
    auto allocated_before = std::unordered_map<size_t, size_t>{};
    auto mapping_full_before = std::unordered_map<size_t, size_t>{};
    for (const auto &status : MemManager::get().all_pool_status())
    {
        total_allocated_before[status.resource_id] = status.total_allocated_bytes;
        allocated_before[status.resource_id] = status.allocated_bytes;
        mapping_full_before[status.resource_id] = status.mapping_full_count;
        MemManager::get().get_pool(status.resource_id)->reset_peak();
    }
    auto access_counters_before = std::vector<ColumnAccessSummary>{};
    if (Hyrise::get().track_access_delta())
    {
        access_counters_before = collect_column_access_summary();
    }

    // Client threads, not worker tasks. Each client takes the next query in queue order, runs it to completion and takes
    // the next, so at most `client_count` queries run at a time and a finished query's slot is refilled right away. A
    // client hands its query's operator tasks to the workers and blocks until they are done, as the console thread does
    // for a single query. Running queries as worker tasks instead (as BenchmarkRunner::_schedule_item_run does) lets a
    // worker that waits for its query's operators pick up another whole query from the queue (Worker::_wait_for_tasks):
    // the first query then cannot finish before the second does, and its time includes the second query.
    // Lock-step batches are the special case of one query per client (max_concurrency 0, or at least the queue size).
    const auto client_count = _max_concurrency == 0 ? queries.size() : std::min(_max_concurrency, queries.size());
    auto errors = std::vector<std::string>(pipelines.size());
    auto client_of_query = std::vector<size_t>(pipelines.size());
    // Recorded by the client when its query finishes, so that the pipeline can be released right away. The metrics are
    // shared pointers and outlive the pipeline. With print on, the result tables are kept for printing after the batch
    // (the rest of the pipeline is still released).
    const auto keep_result_tables = Hyrise::get().print_out();
    auto query_metrics =
        std::vector<std::vector<std::shared_ptr<const SQLPipelineStatementMetrics>>>(pipelines.size());
    auto row_counts = std::vector<uint64_t>(pipelines.size());
    auto result_tables = std::vector<std::vector<std::shared_ptr<const Table>>>(pipelines.size());
    auto next_query_index = std::atomic<size_t>{0};
    auto start_signal = std::latch{1};
    auto clients = std::vector<std::thread>{};
    clients.reserve(client_count);
    for (auto client_id = size_t{0}; client_id < client_count; ++client_id)
    {
        clients.emplace_back(
            [&, client_id]()
            {
                start_signal.wait();
                while (true)
                {
                    const auto query_index = next_query_index.fetch_add(1);
                    if (query_index >= pipelines.size())
                    {
                        return;
                    }
                    client_of_query[query_index] = client_id;
                    // An exception escaping a thread would terminate the process. Record it instead; any failure fails
                    // the batch once all queries have finished. (Exceptions thrown by operators are raised on the
                    // worker that executes the operator and still terminate the process, as in single-query mode.)
                    auto &error = errors[query_index];
                    try
                    {
                        auto &pipeline = pipelines[query_index];
                        const auto [status, tables] = pipeline->get_result_tables();
                        if (status != SQLPipelineStatus::Success)
                        {
                            error = "transaction was rolled back";
                        }
                        else
                        {
                            // Each client touches only its own query's slots, so no synchronization is needed.
                            for (const auto &table : tables)
                            {
                                if (table)
                                {
                                    row_counts[query_index] += table->row_count();
                                }
                            }
                            if (keep_result_tables)
                            {
                                result_tables[query_index] = tables;
                            }
                            query_metrics[query_index] = pipeline->metrics().statement_metrics;
                            if (release_finished_pipelines)
                            {
                                // Frees the query's operators and result into the pools now, not when the batch ends.
                                // A failed query's pipeline is kept for the failure path below.
                                pipeline.reset();
                            }
                        }
                    }
                    catch (const std::exception &exception)
                    {
                        error = exception.what();
                    }
                    catch (...)
                    {
                        error = "unknown exception";
                    }
                }
            });
    }

    // The clients are created first and released together, so that thread creation is not part of the batch.
    batch_info->start = std::chrono::steady_clock::now();
    start_signal.count_down();
    for (auto &client : clients)
    {
        client.join();
    }
    const auto batch_end = std::chrono::steady_clock::now();
    const auto batch_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(batch_end - batch_info->start);

    auto batch_failed = false;
    for (auto query_index = size_t{0}; query_index < errors.size(); ++query_index)
    {
        if (!errors[query_index].empty())
        {
            out(batch_tag + "Error: query " + std::to_string(query_index) + " (" + queries[query_index].script_file +
                ") failed: " + errors[query_index] + "\n");
            batch_failed = true;
        }
    }
    if (batch_failed)
    {
        out(batch_tag + "Batch failed, batch_exec_info was not written\n");
        _batch_pipelines = std::move(pipelines);
        return ReturnCode::Error;
    }

    // Same keys as the per-query memory_deltas in query_exec_info_<id>.json.
    auto memory_deltas = nlohmann::json::array();
    for (const auto &status_after : MemManager::get().all_pool_status())
    {
        const auto total_it = total_allocated_before.find(status_after.resource_id);
        const auto total_before = total_it == total_allocated_before.end() ? size_t{0} : total_it->second;
        const auto live_it = allocated_before.find(status_after.resource_id);
        const auto live_before = live_it == allocated_before.end() ? size_t{0} : live_it->second;
        const auto full_it = mapping_full_before.find(status_after.resource_id);
        const auto mapping_full_delta =
            status_after.mapping_full_count - (full_it == mapping_full_before.end() ? size_t{0} : full_it->second);
        if (mapping_full_delta > 0)
        {
            // Under Greedy, these allocations went to the remote pool although the local live limit had room: the
            // pool's mapping, which never reuses freed memory, was used up. Batches longer than one query per client
            // need a mapping that holds all of their allocations (see total_allocated_bytes_delta).
            out(batch_tag + "Warning: pool " + std::to_string(status_after.resource_id) + " ran out of space " +
                std::to_string(mapping_full_delta) +
                " times although its live limit had room; those allocations went to the next pool. Make the pool "
                "larger.\n");
        }
        memory_deltas.push_back({
            {"resource_id", status_after.resource_id},
            {"numa_node", status_after.numa_node},
            {"total_allocated_bytes_delta",
             static_cast<int64_t>(status_after.total_allocated_bytes) - static_cast<int64_t>(total_before)},
            {"allocated_bytes", status_after.allocated_bytes},
            {"peak_mem_usage",
             static_cast<int64_t>(status_after.peak_allocated_bytes) - static_cast<int64_t>(live_before)},
            {"mapping_full_count_delta", mapping_full_delta},
            // Bump mode: how far the bump pointer got. Reuse on: the arena's footprint in the mapping.
            {"mapping_used_bytes", status_after.bump_ptr_loc},
        });
    }

    const auto offset_ns = [&](const std::chrono::steady_clock::time_point time_point)
    {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(time_point - batch_info->start).count();
    };

    auto queries_json = nlohmann::json::array();
    for (auto query_index = size_t{0}; query_index < pipelines.size(); ++query_index)
    {
        for (const auto &statement_metrics : query_metrics[query_index])
        {
            queries_json.push_back({
                {"queue_index", query_index},
                {"client", client_of_query[query_index]},
                {"query_id", statement_metrics->query_id ? nlohmann::json(*statement_metrics->query_id)
                                                         : nlohmann::json(nullptr)},
                {"label", queries[query_index].label},
                {"script_file", queries[query_index].script_file},
                {"duration", statement_metrics->plan_execution_duration.count()},
                {"exec_start_offset_ns", offset_ns(statement_metrics->execution_start)},
                {"exec_end_offset_ns", offset_ns(statement_metrics->execution_end)},
            });
        }
    }

    auto batch_exec_info = nlohmann::json{
        {"batch_id", batch_info->batch_id},
        {"query_count", queries.size()},
        {"max_concurrency", _max_concurrency},
        {"client_count", client_count},
        {"duration", batch_duration.count()},
        {"memory_deltas", memory_deltas},
        {"queries", queries_json},
    };

    if (Hyrise::get().track_access_delta())
    {
        // access_delta is the sum over the five access types; access_delta_by_type splits it.
        auto column_access_deltas_json = nlohmann::json::array();
        for (const auto &delta : column_access_deltas(access_counters_before, collect_column_access_summary()))
        {
            auto by_type = nlohmann::json::object();
            for (const auto access_type : magic_enum::enum_values<SegmentAccessCounter::AccessType>())
            {
                by_type[SegmentAccessCounter::access_type_string_mapping.at(access_type)] =
                    delta.delta_by_type[magic_enum::enum_index(access_type).value()];
            }
            column_access_deltas_json.push_back({
                {"table_name", delta.table_name},
                {"column_name", delta.column_name},
                {"access_delta", delta.total_delta},
                {"access_delta_by_type", by_type},
            });
        }
        batch_exec_info["column_access_deltas"] = column_access_deltas_json;
    }

    auto batch_exec_info_file =
        std::ofstream{"batch_exec_info_" + std::to_string(batch_info->batch_id) + ".json"};
    batch_exec_info_file << batch_exec_info.dump(2) << "\n";
    batch_exec_info_file.close();

    // Results, in queue order, from what the clients recorded (with pipe_reset on, the pipelines are gone by now).
    for (auto query_index = size_t{0}; query_index < pipelines.size(); ++query_index)
    {
        for (const auto &table : result_tables[query_index])
        {
            if (table)
            {
                out(table);
            }
        }
        auto execution_duration = std::chrono::nanoseconds{0};
        for (const auto &statement_metrics : query_metrics[query_index])
        {
            execution_duration += statement_metrics->plan_execution_duration;
        }
        out(batch_tag + "query " + std::to_string(query_index) + " (" + queries[query_index].script_file + "): " +
            std::to_string(row_counts[query_index]) + " rows, execution " + format_duration(execution_duration) + "\n");
    }
    result_tables.clear();
    out(batch_tag + std::to_string(queries.size()) + " queries finished in " + format_duration(batch_duration) +
        (client_count < queries.size() ? " (at most " + std::to_string(client_count) + " at a time)" : std::string{}) +
        "\n");

    if (_reset_pipeline_after_exec)
    {
        if (Hyrise::get().default_pqp_cache)
        {
            Hyrise::get().default_pqp_cache->clear();
        }
        if (Hyrise::get().default_lqp_cache)
        {
            Hyrise::get().default_lqp_cache->clear();
        }
    }
    else
    {
        _batch_pipelines = std::move(pipelines);
    }

    // As after single queries: keep operator IDs small for the next visualization.
    AbstractOperator::global_operator_id = 0;

    return ReturnCode::Ok;
}

int Console::_dump_addr()
{
    // Function lists all the TPCH tables
    // Access storate manager
    auto &storage_manager = Hyrise::get().storage_manager;
    // From the storage manager try to access the table pointers and print out
    // the data if you can access them
    //  std::vector<std::string> field_names =
    //  storage_manager.get_table("region")->column_names(); for(std::string &s:
    //  field_names) {
    //    std::cout<<s<<",";
    //  }
    // std::cout << "\n";
    const std::vector<std::string> &table_names = storage_manager.table_names();
    // table_names.emplace_back("customer");
    // table_names.emplace_back("orders");
    // table_names.emplace_back("lineitem");
    // table_names.emplace_back("part");
    // table_names.emplace_back("partsupp");
    // table_names.emplace_back("supplier");
    // table_names.emplace_back("nation");
    // table_names.emplace_back("region");

    // Data structure to keep track of uniq id associated with each column
    // #ifdef GEM5_RUN
    std::unordered_map<size_t, std::pair<std::string, std::string>> uniq_id_table;
    // #endif
    // std::vector<std::pair<uintptr_t, uintptr_t>> addr_ranges;
    std::vector<std::pair<size_t, std::pair<uintptr_t, uintptr_t>>> addr_ranges;

    // Print out number of segments and chunks
    std::ostringstream counters;
    std::ofstream f("chunks.txt");
    for (const std::string &table_name : table_names)
    {
        f << "Name: " << table_name << "\n";
        auto num_chunks = storage_manager.get_table(table_name)->chunk_count();
        f << "Chunks: " << num_chunks << "\n";
        auto chunk_ptr = storage_manager.get_table(table_name)->get_chunk(ChunkID{0});
        auto col_count = chunk_ptr->column_count();
        f << "Segments: " << col_count << "\n";
    }
    // #ifdef GEM5_RUN
    size_t uniq_id;
    // #endif

#ifndef GEM5_RUN
    std::ofstream fout("mem_regions.dat");
#endif
    // For every table print out some stuff
    for (size_t table_id = 0; table_id < table_names.size(); table_id++)
    // for (std::string &table_name : table_names)
    {

        std::string table_name = table_names[table_id];
        std::vector<std::string> field_names = storage_manager.get_table(table_name)->column_names();

        // std::cout << "===================\n";
        // std::cout << "Name: " << table_name << "\n";
        // Now print out all the segments in each table
        // Iterate over all chunks
        auto num_chunks = storage_manager.get_table(table_name)->chunk_count();
        for (auto chunk_id = ChunkID{0}; chunk_id < num_chunks; chunk_id++)
        {
            auto chunk_ptr = storage_manager.get_table(table_name)->get_chunk(chunk_id);
            // Iterate over all segments
            auto col_count = chunk_ptr->column_count();
            // std::cout << "-------------------\n";
            // std::cout << "Rows : " << chunk_ptr->size() << "\n";
            for (auto col_id = ColumnID{0}; col_id < col_count; col_id++)
            {
                // #ifdef GEM5_RUN
                uniq_id = table_id * 10000000 + col_id * 100000 + chunk_id;
                if (uniq_id_table.find(uniq_id) == uniq_id_table.end())
                {
                    uniq_id_table.insert({uniq_id, std::make_pair(table_name, field_names[col_id])});
                }
                // #endif
                // log_to_file(field_names[col_id]);
                // std::cout << "Chunk: " << chunk_id << "\n";
                // std::cout << "Segmt: " << col_id << "\n";
                auto segment_ptr = chunk_ptr->get_segment(col_id);
                // std::cout << "Type : " << Print::_segment_type(segment_ptr) << "\n";
                // Print the datatype for now
                // std::cout << "Data : " << segment_ptr->data_type() << "\n";
                if (const auto &encoded_segment = std::dynamic_pointer_cast<AbstractEncodedSegment>(segment_ptr))
                {
                    // Get access to attribute vector and print out the data ranges
                    auto attr_vector_ptr = dynamic_pointer_cast<BaseDictionarySegment>(encoded_segment)->attribute_vector();
                    switch (attr_vector_ptr->type())
                    {
                    case CompressedVectorType::FixedWidthInteger1Byte:
                    {
                        auto attr_vec_1B_ptr = dynamic_pointer_cast<const FixedWidthIntegerVector<uint8_t>>(attr_vector_ptr);
                        if (!attr_vec_1B_ptr)
                        {
                            std::cerr << "Conversion to FixedWidthIntegerVector<UnsignedIntType::uint8_t> failed" << std::endl;
                            exit(2);
                        }
                        const auto &vector = attr_vec_1B_ptr->data();
                        // const uint8_t* raw_ptr = vector.data();
                        fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(vector.data()) << "," << reinterpret_cast<uint64_t>(vector.data()) + vector.size() * sizeof(uint8_t) << "\n";
                    }
                    break;
                    case CompressedVectorType::FixedWidthInteger2Byte:
                    {
                        auto attr_vec_2B_ptr = dynamic_pointer_cast<const FixedWidthIntegerVector<uint16_t>>(attr_vector_ptr);
                        if (!attr_vec_2B_ptr)
                        {
                            std::cerr << "Conversion to FixedWidthIntegerVector<UnsignedIntType::uint16_t> failed" << std::endl;
                            exit(2);
                        }
                        const auto &vector = attr_vec_2B_ptr->data();
                        fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(vector.data()) << "," << reinterpret_cast<uint64_t>(vector.data()) + vector.size() * sizeof(uint16_t) << "\n";
                    }
                    break;
                    case CompressedVectorType::FixedWidthInteger4Byte:
                    {
                        auto attr_vec_4B_ptr = dynamic_pointer_cast<const FixedWidthIntegerVector<uint32_t>>(attr_vector_ptr);
                        if (!attr_vec_4B_ptr)
                        {
                            std::cerr << "Conversion to FixedWidthIntegerVector<UnsignedIntType::uint132_t> failed" << std::endl;
                            exit(2);
                        }
                        const auto &vector = attr_vec_4B_ptr->data();
                        fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(vector.data()) << "," << reinterpret_cast<uint64_t>(vector.data()) + vector.size() * sizeof(uint32_t) << "\n";
                    }
                    break;
                    default:
                        std::cerr << "Unknown attribute vector type" << std::endl;
                        exit(2);
                    }

                    // Get access to dictionary and print out the data ranges
                    switch (encoded_segment->encoding_type())
                    {
                    case EncodingType::Unencoded:
                    {
                        Fail("An actual segment should never have this type");
                    }
                    case EncodingType::Dictionary:
                    {
                        switch (segment_ptr->data_type())
                        {
                        case detail::DataType::Null:
                            Fail("Incorrect type");
                            break;
                        case detail::DataType::Int:
                        {
                            auto dict = std::dynamic_pointer_cast<DictionarySegment<int>>(std::dynamic_pointer_cast<BaseDictionarySegment>(encoded_segment))->dictionary();
                            // const int32_t *T = dict->data();
                            // std::ostringstream oss;
                            // oss << std::dec << "-1:0x" << std::hex << reinterpret_cast<uintptr_t>(T) << ",0x" << reinterpret_cast<uintptr_t>(T + dict->size()) << "\n";
                            // std::cout<<oss.str();
#ifdef GEM5_RUN
                            m5_add_mem_region(uniq_id, reinterpret_cast<uint64_t>(dict->data()), reinterpret_cast<uint64_t>(dict->data()) + (dict->size() + 1) * sizeof(int));
#else
                            fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(dict->data()) << "," << reinterpret_cast<uint64_t>(dict->data()) + (dict->size() + 1) * sizeof(int) << "\n";
                            // m5_add_mem_region(uniq_id, reinterpret_cast<uint64_t>(dict->data()), reinterpret_cast<uint64_t>(dict->data()) + (dict->size() + 1) * sizeof(int));
#endif
                            break;
                        }
                        case detail::DataType::Long:
                        {
                            auto dict = std::dynamic_pointer_cast<DictionarySegment<long int>>(std::dynamic_pointer_cast<BaseDictionarySegment>(encoded_segment))->dictionary();
                            // const long *T = dict->data();
                            // std::ostringstream oss;
                            // oss << std::dec << "-2:0x" << std::hex << reinterpret_cast<uintptr_t>(T) << ",0x" << reinterpret_cast<uintptr_t>(T + dict->size()) << "\n";
                            // std::cout<<oss.str();
#ifdef GEM5_RUN
                            m5_add_mem_region(uniq_id, reinterpret_cast<uint64_t>(dict->data()), reinterpret_cast<uint64_t>(dict->data()) + (dict->size() + 1) * sizeof(long));
#else
                            fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(dict->data()) << "," << reinterpret_cast<uint64_t>(dict->data()) + (dict->size() + 1) * sizeof(int) << "\n";
#endif
                            break;
                        }
                        case detail::DataType::Float:
                        {
                            auto dict = std::dynamic_pointer_cast<DictionarySegment<float>>(std::dynamic_pointer_cast<BaseDictionarySegment>(encoded_segment))->dictionary();
                            // const float *T = dict->data();
                            // std::ostringstream oss;
                            // oss << std::dec << "-3:0x" << std::hex << reinterpret_cast<uintptr_t>(T) << ",0x" << reinterpret_cast<uintptr_t>(T + dict->size()) << "\n";
                            // std::cout<<oss.str();
#ifdef GEM5_RUN
                            m5_add_mem_region(uniq_id, reinterpret_cast<uint64_t>(dict->data()), reinterpret_cast<uint64_t>(dict->data()) + (dict->size() + 1) * sizeof(float));
#else
                            fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(dict->data()) << "," << reinterpret_cast<uint64_t>(dict->data()) + (dict->size() + 1) * sizeof(int) << "\n";
#endif
                            break;
                        }
                        case detail::DataType::Double:
                        {
                            auto dict = std::dynamic_pointer_cast<DictionarySegment<double>>(std::dynamic_pointer_cast<BaseDictionarySegment>(encoded_segment))->dictionary();
                            // const double *T = dict->data();
                            // std::ostringstream oss;
                            // oss << std::dec << "-4:0x" << std::hex << reinterpret_cast<uintptr_t>(T) << ",0x" << reinterpret_cast<uintptr_t>(T + dict->size()) << "\n";
                            // std::cout<<oss.str();
#ifdef GEM5_RUN
                            m5_add_mem_region(uniq_id, reinterpret_cast<uint64_t>(dict->data()), reinterpret_cast<uint64_t>(dict->data()) + (dict->size() + 1) * sizeof(double));
#else
                            fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(dict->data()) << "," << reinterpret_cast<uint64_t>(dict->data()) + (dict->size() + 1) * sizeof(int) << "\n";
#endif
                            break;
                        }
                        case detail::DataType::String:
                        {
                            auto dict = std::dynamic_pointer_cast<DictionarySegment<pmr_string>>(std::dynamic_pointer_cast<BaseDictionarySegment>(encoded_segment))->dictionary();
                            // const pmr_string *T = dict->data();
                            for (unsigned long i = 0; i < dict->size(); i++)
                            {
                                // #ifdef GEM5_RUN
                                auto data = dict->data();
                                // #endif
                                std::ostringstream oss;
                                // std::cout << "String " << i << "(" <<

                                // data[i].size() << "): " << static_cast<const
                                // void*>(data[i].data()) << "\n";
                                // oss << std::dec << "-5:0x" << std::hex << reinterpret_cast<uint64_t>(data[i].data()) << ",0x" << reinterpret_cast<uint64_t>(data[i].data()) + data[i].size()+1 << "\n";
                                // std::cout<<oss.str();
#ifdef GEM5_RUN
                                m5_add_mem_region(uniq_id, reinterpret_cast<uint64_t>(data[i].data()), reinterpret_cast<uint64_t>(data[i].data()) + data[i].size() + 1);
#else
                                fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(data[i].data()) << "," << reinterpret_cast<uint64_t>(data[i].data()) + data[i].size() + 1 << "\n";
#endif
                            }
                            break;
                        }
                        }
                        break;
                    }
                    default:
                        break;
                    }
                }
                else if (const auto &base_value_segment_ptr = std::dynamic_pointer_cast<BaseValueSegment>(segment_ptr))
                {
                    // Its a value segment, uncoded
                    // Cast to correct data type and print addresses
                    // Print out the data ranges
                    switch (base_value_segment_ptr->data_type())
                    {
                    case detail::DataType::Null:
                        Fail("Incorrect type");
                        break;
                    case detail::DataType::Int:
                    {
                        const auto &value_segment_ptr = std::dynamic_pointer_cast<ValueSegment<int32_t>>(base_value_segment_ptr);
                        Assertf(value_segment_ptr != nullptr, "BaseValueSegment to ValueSegment<int32_t> conversion failed\n");
                        const auto &vector = value_segment_ptr->values();
                        const int32_t *raw_ptr = vector.data();
                        fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(raw_ptr) << "," << reinterpret_cast<uint64_t>(raw_ptr) + (vector.size() + 1) * sizeof(int32_t) << "\n";
                        break;
                    }
                    case detail::DataType::Long:
                    {
                        const auto &value_segment_ptr = std::dynamic_pointer_cast<ValueSegment<int64_t>>(base_value_segment_ptr);
                        Assertf(value_segment_ptr != nullptr, "BaseValueSegment to ValueSegment<int64_t> conversion failed\n");
                        const auto &vector = value_segment_ptr->values();
                        const int64_t *raw_ptr = vector.data();
                        fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(raw_ptr) << "," << reinterpret_cast<uint64_t>(raw_ptr) + (vector.size() + 1) * sizeof(int64_t) << "\n";
                        break;
                    }
                    case detail::DataType::Float:
                    {
                        const auto &value_segment_ptr = std::dynamic_pointer_cast<ValueSegment<float>>(base_value_segment_ptr);
                        Assertf(value_segment_ptr != nullptr, "BaseValueSegment to ValueSegment<float> conversion failed\n");
                        const auto &vector = value_segment_ptr->values();
                        const float *raw_ptr = vector.data();
                        fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(raw_ptr) << "," << reinterpret_cast<uint64_t>(raw_ptr) + (vector.size() + 1) * sizeof(float) << "\n";
                        break;
                    }
                    case detail::DataType::Double:
                    {
                        const auto &value_segment_ptr = std::dynamic_pointer_cast<ValueSegment<double>>(base_value_segment_ptr);
                        Assertf(value_segment_ptr != nullptr, "BaseValueSegment to ValueSegment<double> conversion failed\n");
                        const auto &vector = value_segment_ptr->values();
                        const double *raw_ptr = vector.data();
                        fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(raw_ptr) << "," << reinterpret_cast<uint64_t>(raw_ptr) + (vector.size() + 1) * sizeof(double) << "\n";
                        break;
                    }
                    case detail::DataType::String:
                    {
                        const auto &value_segment_ptr = std::dynamic_pointer_cast<ValueSegment<pmr_string>>(base_value_segment_ptr);
                        Assertf(value_segment_ptr != nullptr, "BaseValueSegment to ValueSegment<pmr_string> conversion failed\n");
                        const auto &vector = value_segment_ptr->values();
                        for (auto &s : vector)
                        {
                            const char *raw_ptr = s.data();
                            fout << std::dec << uniq_id << "," << std::hex << reinterpret_cast<uint64_t>(raw_ptr) << "," << reinterpret_cast<uint64_t>(raw_ptr) + s.size() + 1 << "\n";
                        }
                        break;
                    }
                    }
                }
                else
                {
                    Fail("Unknown segment type");
                }
                // std::cout << "-------------------\n";
            }
            // std::cout << "===================\n";
        }
    }

    std::string filename = "mem_regions.csv";
    std::ofstream ofs;
    ofs.open(filename);
    // // std::cout<<"###########\n";
    for (auto &ele : uniq_id_table)
    {
        ofs << ele.first << ":" << ele.second.first << "," << ele.second.second << "\n";
    }
    ofs.close();
    // // std::cout<<"###########\n";
#ifdef GEM5_RUN
    m5_mem_region_cmd(0);
#endif
    return ReturnCode::Ok;
}

void Console::handle_signal(int sig)
{
    if (sig == SIGINT)
    {
        auto &console = Console::get();
        // When in pagination mode, just quit pagination. Otherwise, reset console.
        if (console._pagination_active)
        {
            Pagination::push_ctrl_c();
        }
        else
        {
            // Reset console state
            console._out << "\n";
            console._multiline_input = "";
            console.set_prompt("!> ");
            console._verbose = false;
            // Restore program state stored in jmp_env set with sigsetjmp(2). See comment on jmp_env for details.
            siglongjmp(jmp_env, 1);
        }
    }
}

int Console::_print_transaction_info()
{
    if (!_explicitly_created_transaction_context)
    {
        out("Console is in auto-commit mode. Type `begin` to start a manual transaction.\n");
        return ReturnCode::Error;
    }

    const auto transaction_id = std::to_string(_explicitly_created_transaction_context->transaction_id());
    const auto snapshot_commit_id = std::to_string(_explicitly_created_transaction_context->snapshot_commit_id());
    out("Active transaction: { transaction id = " + transaction_id + ", snapshot commit id = " + snapshot_commit_id +
        " }\n");
    return ReturnCode::Ok;
}

int Console::_print_current_working_directory()
{
    out(std::filesystem::current_path().string() + "\n");
    return ReturnCode::Ok;
}

int Console::_print_current_process_id()
{
    out(std::to_string(getpid()) + "\n");
    return ReturnCode::Ok;
}

int Console::_load_plugin(const std::string &args)
{
    const auto arguments = trim_and_split(args);

    if (arguments.size() != 1)
    {
        out("Usage:\n");
        out("  load_plugin PLUGINPATH\n");
        return ReturnCode::Error;
    }

    const auto &plugin_path_str = arguments.at(0);

    const auto plugin_path = std::filesystem::path{plugin_path_str};
    const auto plugin_name = plugin_name_from_path(plugin_path);

    Hyrise::get().plugin_manager.load_plugin(plugin_path);

    out("Plugin (" + plugin_name + ") successfully loaded.\n");

    return ReturnCode::Ok;
}

int Console::_unload_plugin(const std::string &input)
{
    const auto arguments = trim_and_split(input);

    if (arguments.size() != 1)
    {
        out("Usage:\n");
        out("  unload_plugin NAME\n");
        return ReturnCode::Error;
    }

    const auto &plugin_name = arguments.at(0);

    Hyrise::get().plugin_manager.unload_plugin(plugin_name);

    // The presence of some plugins might cause certain query plans to be generated which will not work if the plugin
    // is stopped. Therefore, we clear the cache. For example, a plugin might create indexes which lead to query plans
    // using IndexScans, these query plans might become unusable after the plugin is unloaded.
    Hyrise::get().default_lqp_cache->clear();
    Hyrise::get().default_pqp_cache->clear();

    out("Plugin (" + plugin_name + ") stopped.\n");

    return ReturnCode::Ok;
}

int Console::_reset()
{
    _rollback();

    _query_queue.clear();
    _query_queue_active = false;
    _batch_pipelines.clear();

    Hyrise::reset();
    Hyrise::get().default_pqp_cache = std::make_shared<SQLPhysicalPlanCache>();
    Hyrise::get().default_lqp_cache = std::make_shared<SQLLogicalPlanCache>();

    // Restore default settings.
    _binary_caching = true;
    Hyrise::get().set_scheduler(std::make_shared<NodeQueueScheduler>());

    return ReturnCode::Ok;
}

void Console::_rollback()
{
    if (_explicitly_created_transaction_context)
    {
        _explicitly_created_transaction_context->rollback(RollbackReason::User);
        out("A transaction was still open and has been rolled back.\n");
    }
}

// GNU readline interface to our commands

char **Console::_command_completion(const char *text, const int start, const int /*end*/)
{
    char **completion_matches = nullptr;

    const auto input = std::string{rl_line_buffer};

    const auto tokens = tokenize(input);

    // Choose completion function depending on the input.
    const auto &first_word = tokens[0];
    if (first_word == "visualize")
    {
        // Completion only for three words, "visualize", and at most two options.
        if (tokens.size() <= 3)
        {
            completion_matches = rl_completion_matches(text, &Console::_command_generator_visualize);
        }
        // Turn off filepath completion.
        rl_attempted_completion_over = 1;
    }
    else if (first_word == "setting")
    {
        if (tokens.size() <= 2)
        {
            completion_matches = rl_completion_matches(text, &Console::_command_generator_setting);
        }
        else if (tokens.size() <= 3 && tokens[1] == "scheduler")
        {
            completion_matches = rl_completion_matches(text, &Console::_command_generator_setting_scheduler);
        }
        // Turn off filepath completion.
        rl_attempted_completion_over = 1;

        // NOLINTNEXTLINE(bugprone-branch-clone)
    }
    else if (first_word == "quit" || first_word == "exit" || first_word == "help")
    {
        // Turn off filepath completion.
        rl_attempted_completion_over = 1;
    }
    else if ((first_word == "load" || first_word == "script") && tokens.size() > 2)
    {
        // Turn off filepath completion after first argument for "load" and "script".
        rl_attempted_completion_over = 1;
    }
    else if (start == 0)
    {
        completion_matches = rl_completion_matches(text, &Console::_command_generator_default);
    }

    return completion_matches;
}

char *Console::_command_generator(const char *text, int state, const std::vector<std::string> &commands)
{
    static std::vector<std::string>::const_iterator it;
    if (state == 0)
    {
        it = commands.begin();
    }

    for (; it != commands.end(); ++it)
    {
        const auto &command = *it;
        if (command.find(text) != std::string::npos)
        {
            auto *completion = new char[command.size()]; // NOLINT(cppcoreguidelines-owning-memory)
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
            static_cast<void>(std::snprintf(completion, command.size() + 1, "%s", command.c_str()));
            return completion;
        }
    }
    return nullptr;
}

char *Console::_command_generator_default(const char *text, int state)
{
    auto commands = std::vector<std::string>();
    for (auto const &command : Console::get()._commands)
    {
        commands.emplace_back(command.first);
    }
    return _command_generator(text, state, commands);
}

char *Console::_command_generator_visualize(const char *text, int state)
{
    return _command_generator(text, state, {"exec", "noexec", "pqp", "lqp", "unoptlqp", "joins"});
}

char *Console::_command_generator_setting(const char *text, int state)
{
    return _command_generator(text, state, {"scheduler"});
}

char *Console::_command_generator_setting_scheduler(const char *text, int state)
{
    return _command_generator(text, state, {"on", "off"});
}

} // namespace hyrise

// int main(int argc, char** argv) {
//   // Make sure the TransactionManager is initialized before the console so that we don't run into destruction order
//   // problems (#1635).
//   hyrise::Hyrise::get();

//   using Return = hyrise::Console::ReturnCode;
//   auto& console = hyrise::Console::get();

//   // Bind CTRL-C to behaviour specified in Console::handle_signal.
//   static_cast<void>(std::signal(SIGINT, &hyrise::Console::handle_signal));

//   console.set_prompt("> ");
//   console.set_logfile("console.log");
//   console.set_console_path(argv[0]);

//   // Load command history
//   console.load_history(".repl_history");

//   // Timestamp dump only to logfile
//   console.out("--- Session start --- " + current_timestamp() + "\n", false);

//   // TODO(anyone): Use std::to_underlying(ReturnCode::Ok) once we use C++23.
//   auto return_code = magic_enum::enum_underlying(Return::Ok);

//   // Display usage if too many arguments are provided.
//   if (argc > 2) {
//     return_code = Return::Quit;
//     console.out("Usage:\n");
//     console.out("  ./hyriseConsole [SCRIPTFILE] - Start the interactive SQL interface.\n");
//     console.out("                                 Execute script if specified by SCRIPTFILE.\n");
//   }

//   // Execute .sql script if specified.
//   if (argc == 2) {
//     return_code = console.execute_script(std::string(argv[1]));
//     // Terminate Console if an error occured during script execution
//     if (return_code == Return::Error) {
//       return_code = Return::Quit;
//     }
//   }

//   // Display welcome message if console started normally.
//   if (argc == 1) {
//     console.out("HYRISE SQL Interface\n");
//     console.out("Type 'help' for more information.\n\n");

//     console.out("Hyrise is running a ");
//     if constexpr (HYRISE_DEBUG) {
//       console.out(ANSI_COLOR_RED "(debug)" ANSI_COLOR_RESET);
//     } else {
//       console.out(ANSI_COLOR_GREEN "(release)" ANSI_COLOR_RESET);
//     }
//     console.out(" build.\n\n");
//   }

//   // Set jmp_env to current program state in preparation for siglongjmp(2). See comment on jmp_env for details.
//   while (sigsetjmp(jmp_env, 1) != 0) {}

//   // Main REPL loop.
//   while (return_code != Return::Quit) {
//     return_code = console.read();
//     if (return_code == Return::Ok) {
//       console.set_prompt("> ");
//     } else if (return_code == Return::Multiline) {
//       console.set_prompt("... ");
//     } else {
//       console.set_prompt("!> ");
//     }
//   }
// }
