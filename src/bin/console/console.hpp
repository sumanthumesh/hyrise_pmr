#pragma once

#include <fstream>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "operators/print.hpp"
#include "sql/sql_pipeline.hpp"
#include "sql/sql_plan_cache.hpp"
#include "storage/migration.hpp"
#include "storage/table.hpp"
#include "utils/singleton.hpp"

namespace hyrise
{

class TransactionContext;

/*
 * SQL REPL Console for Hyrise, built on GNU readline. https://cnswww.cns.cwru.edu/php/chet/readline/rltop.html
 */
class Console : public Singleton<Console>
{
  public:
    using CommandFunction = std::function<int(const std::string &)>;
    using RegisteredCommands = std::unordered_map<std::string, CommandFunction>;

    enum ReturnCode
    {
        Multiline = -2,
        Quit = -1,
        Ok = 0,
        Error = 1
    };

    /*
     * Prompts user for one line of input, evaluates the given input, and prints out the result.
     *
     * @returns ReturnCode::Quit if Console should be terminated,
     *          ReturnCode::Error if an error occured,
     *          ReturnCode::Multiline if the last command ended with a '\' and should be continued next line,
     *          ReturnCode::Ok if the input was evaluated/executed correctly.
     */
    int read();

    int execute_script(const std::string &filepath);

    /*
     * Register a custom command which can be called from the console.
     */
    void register_command(const std::string &name, const CommandFunction &func);
    RegisteredCommands commands();

    /*
     * Set prompt which is shown at the beginning of each line.
     */
    void set_prompt(const std::string &prompt);

    /*
     * Set logfile path.
     */
    void set_logfile(const std::string &logfile);

    /*
     * Set the executable path. Used to call external programs, such as data generators.
     */
    void set_console_path(const std::string &path);

    /*
     * Load command history from history file.
     */
    void load_history(const std::string &history_file);

    /*
     * Prints to the log_file (and the console).
     *
     * @param output        The text that should be printed.
     * @param console_print If set to false, then \p output gets printed ONLY to the log_file.
     */
    void out(const std::string &output, bool console_print = true);

    /*
     * Outputs a table, either directly to the _out stream if it is small enough, or using pagination.
     *
     * @param output The output table.
     * @param flags  Flags for the Print operator.
     */
    void out(const std::shared_ptr<const Table> &table, PrintFlags flags = PrintFlags::None);

    /*
     * Handler for SIGINT signal (caused by CTRL-C key sequence).
     * Resets the Console state and clears the current line.
     */
    static void handle_signal(int sig);

  protected:
    /*
     * Non-public constructor, since Console is a Singleton.
     */
    Console();
    ~Console() override;

    friend class Singleton;

    /*
     * Evaluates given input string. Calls either _eval_command or _eval_sql.
     */
    int _eval(const std::string &input);

    /*
     * Evaluates given Console command.
     */
    static int _eval_command(const CommandFunction &func, const std::string &command);

    /*
     * Evaluates given SQL statement using hyrise::SqlQueryTranslator.
     */
    int _eval_sql(const std::string &sql);

    // Command functions, registered to be called from the Console
    int _exit(const std::string & /*args*/);
    int _help(const std::string & /*args*/);
    int _generate_tpcc(const std::string &args);
    int _generate_tpch(const std::string &args);
    int _generate_tpcds(const std::string &args);
    int _generate_ssb(const std::string &args);
    int _load_table(const std::string &args);
    int _export_table(const std::string &args);
    int _exec_script(const std::string &script_file);
    int _print_table(const std::string &args);
    int _visualize(const std::string &input);
    int _change_runtime_setting(const std::string &input);
    int _move2cxl(const std::string &args);
    int _create_mem(const std::string &args);
    int _hshell(const std::string &args);

    int _print_transaction_info();
    int _print_current_working_directory();
    int _print_current_process_id();
    int _dump_addr();

    int _load_plugin(const std::string &args);
    int _unload_plugin(const std::string &input);

    int _reset();
    void _rollback();

    // Creates the pipelines and returns whether is was successful (true) or not (false)
    bool _initialize_pipeline(const std::string &sql);

    // While a query queue is open, only SQL, `script`, `setting label`, and `hsh query_queue ...` are accepted (plus
    // `quit`/`exit`, which discard the queue). Everything else would run immediately instead of in script order.
    bool _allowed_while_query_queue_open(const std::string &command_name, const std::string &input) const;

    // Plans all queued queries, executes them concurrently, and writes batch_exec_info_<id>.json. Any failure fails the
    // whole batch (ReturnCode::Error).
    int _run_query_batch();

    // GNU readline interface to our commands
    static char **_command_completion(const char *text, const int start, const int /*end*/);
    static char *_command_generator(const char *text, int state, const std::vector<std::string> &commands);
    static char *_command_generator_default(const char *text, int state);
    static char *_command_generator_visualize(const char *text, int state);
    static char *_command_generator_setting(const char *text, int state);
    static char *_command_generator_setting_scheduler(const char *text, int state);

    std::string _prompt;
    std::string _multiline_input;
    std::string _history_file;
    RegisteredCommands _commands;
    std::ostream _out;
    std::ofstream _log;
    bool _verbose;
    bool _pagination_active;
    std::string _path;
    bool _binary_caching{true};

    std::unique_ptr<SQLPipeline> _sql_pipeline;
    std::shared_ptr<TransactionContext> _explicitly_created_transaction_context;

    // `setting pipe_reset on`. Single queries: the plan caches and the pipeline are cleared after the query. Query
    // batches: queued queries are planned without the PQP cache, and each query's pipeline (its plan, operators, and
    // result) is released as soon as the query finishes, so a long queue does not keep every finished query's memory
    // live until the batch ends.
    bool _reset_pipeline_after_exec{false};

    struct QueuedMigration {
        std::string table_name;
        std::string column_name;
        int numa_node;
    };
    bool _migration_queue_active{false};
    std::vector<QueuedMigration> _migration_queue;
    // MigrationEngine::migration_method at `hsh queue start`; the whole queue runs with it.
    MigrationEngine::MigrationMethod _migration_queue_method{MigrationEngine::MigrationMethod::Copy};

    // Query batches: `hsh query_queue start`, queued `script`s / SQL, `hsh query_queue end`.
    struct QueuedQuery {
        std::string sql;
        // Captured when the query is queued, since they may change before the batch runs.
        std::string label;
        std::string script_file;
    };
    bool _query_queue_active{false};
    std::vector<QueuedQuery> _query_queue;
    // Pipelines of the most recent batch. Like _sql_pipeline, they hold references to storage segments; released by
    // `hsh clear_pipeline` or the next batch.
    std::vector<std::unique_ptr<SQLPipeline>> _batch_pipelines;
    size_t _batch_counter{0};
    // `setting max_concurrency N`: at most N queries of a batch run at a time; when one finishes, the next queued
    // query starts. 0 runs all queued queries at once.
    size_t _max_concurrency{0};
};

} // namespace hyrise

std::string current_timestamp();
