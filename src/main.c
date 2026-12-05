#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <unistd.h>

#include "structs.h"
#include "config.h"
#include "gitversion.h"
#include "query/query.h"
#include "query/output.h"
#include "db/temp.h"
#include "repl.h"

static int read_file(FILE *file, char **output);
static const char *expand_cli_path(const char *path, char *buf, size_t buf_sz);
static int is_long_option(const char *arg, const char *name);
static int read_long_value(
    int argc,
    char *argv[],
    int *argi,
    const char *name,
    const char **value,
    int allow_dash);
static void print_version(void);

int debug_verbosity = 0;

#ifdef DEBUG
const char *version_debug = "DEBUG";
#else
const char *version_debug = "";
#endif

/**
 * Expand a leading ~ in a CLI path. Other paths are returned unchanged.
 * Returns NULL on failure.
 */
static const char *expand_cli_path(const char *path, char *buf, size_t buf_sz)
{
    if (path[0] != '~')
    {
        return path;
    }

    if (csvdb_expand_path(path, buf, buf_sz) != 0)
    {
        fprintf(stderr, "Unable to expand path: '%s'\n", path);
        return NULL;
    }

    return buf;
}

/**
 * True when `arg` is `name` or `name=...`.
 */
static int is_long_option(const char *arg, const char *name)
{
    size_t name_len = strlen(name);

    if (strncmp(arg, name, name_len) != 0)
    {
        return 0;
    }

    return arg[name_len] == '\0' || arg[name_len] == '=';
}

/**
 * Read the value of a long option already matched by is_long_option.
 * Accepts `--name value` and `--name=value`.
 * `allow_dash` permits a separate argument of `-` (stdin or stdout).
 * Returns 0 on success, -1 if the value is missing.
 */
static int read_long_value(
    int argc,
    char *argv[],
    int *argi,
    const char *name,
    const char **value,
    int allow_dash)
{
    const char *arg = argv[*argi];
    size_t name_len = strlen(name);

    if (arg[name_len] == '=')
    {
        if (arg[name_len + 1] == '\0')
        {
            fprintf(stderr, "Expected a value after %s=\n", name);
            return -1;
        }

        *value = arg + name_len + 1;
        return 0;
    }

    if (*argi + 1 >= argc)
    {
        fprintf(stderr, "Expected a value after %s\n", name);
        return -1;
    }

    const char *next = argv[*argi + 1];
    int is_dash = next[0] == '-' && next[1] == '\0';
    int is_flag = next[0] == '-' && next[1] != '\0';

    if (is_flag || (is_dash && !allow_dash))
    {
        fprintf(stderr, "Expected a value after %s\n", name);
        return -1;
    }

    *value = next;
    (*argi)++;
    return 0;
}

static void print_version(void)
{
    if (version_debug[0] == '\0')
    {
        printf("%s\n", gitversion);
        return;
    }

    printf("%s %s\n", gitversion, version_debug);
}

void printUsage(const char *name, FILE *file)
{
    fprintf(
        file,
        "Usage:\n"
        "\t%1$s <options> \"<query>\"\n"
        "\t%1$s <options> -f file.sql\n"
        "\t%1$s <options> -f - (expects SQL on stdin)\n"
        "\t%1$s \"CREATE [UNIQUE] INDEX [<index_file>] ON <file> (<field>)\"\n"
        "\t%1$s \"CREATE TABLE <file> AS <query>\"\n"
        "\t%1$s \"INSERT INTO <file> <query>\"\n"
        "\t%1$s \"CREATE VIEW <file> AS <query>\"\n"
        "\t%1$s -h|--help\n"
        "\t%1$s --version\n"
        "\n"
        "Where <query> is one of:\n"
        "\tSELECT [DISTINCT [ON (...)] ] <fields, ...> \n"
        "\t    FROM <file> [JOIN <file> [ON ...]]\n"
        "\t    [WHERE] [GROUP BY] [HAVING]\n"
        "\t    [ORDER BY] [OFFSET <n> ROWS] [FETCH (FIRST|NEXT) <m> ROWS]\n"
        "\tSELECT <fields, ...> FROM (<query>) ...\n"
        "\tVALUES (value, ...), ...\n"
        "\tTABLE <file>\n"
        "\tWITH <name> AS (<query>) FROM <name> ...\n"
        "\n"
        "\t<file> can be a CSV file, which behaves as a table; or a SQL file, which\n"
        "\tbehaves as a view. Filetype is determined from the filename extension.\n"
        "\tIf an exact filename match cannot be found, %1$s will automatically\n"
        "\tappend '.csv' and then '.sql' and attempt to open the file as either a\n"
        "\t table or a view respectively.\n"
        "\tIf <file> is the string 'stdin' then an attempt will be made to read the\n"
        "\ttable data from stdin.\n"
        "\n"
        "Options:\n"
        "\t[-h|--help]\n"
        "\t[--version] Print version and exit\n"
#ifndef DEBUG
        "\t[-v] Print version when no query is given\n"
#endif
        "\t[-f (<filename.sql>|-)] Read SQL from file ('-' for stdin)\n"
        "\t[-E|--explain]\n"
        "\t[-H|--headers] (default; TTY may follow ~/.config/csvdb/config)\n"
        "\t[-N|--no-headers]\n"
        "\t[-F|--format <format>] Set output formatting\n"
        "\t                       (TTY default: box, or config [output] format)\n"
        "\t[-i|--input <filename>] Read from file instead of stdin\n"
        "\t[-o|--output <filename>] Write output to file instead of stdout\n"
        "\tValue options accept --option value and --option=value\n"
        "\t[--stats] Write timing data to 'stats.csv'\n"
#ifdef DEBUG
        "\t[-v|-vv|-vvv|--verbose <n>] Set DEBUG verbosity\n"
        "\t[-A] Output AST"
#endif
        "\n"
        "\n"
        "Where <format> is one of:\n"
        "\t(table|box|tsv|csv[:excel]|html|json[:(object|array)]|"
        "sql[:(insert|create|values)]|xml|record)"
        "\n"
        "\n"
        "Version: %2$s %3$s\n",
        name, gitversion, version_debug);
}

int main(int argc, char *argv[])
{
    srand((unsigned)time(NULL) * getpid());

    csvdb_config_load();

    int flags = 0;
    int headers_from_cli = 0;
    int stats_from_cli = 0;

    FILE *output = stdout;
    const char *format_val = NULL;
    const char *input_name = NULL;
    const char *output_name = NULL;
    char input_buf[FILENAME_MAX];
    char output_buf[FILENAME_MAX];
    char *buffer = NULL;
    char *write_ptr = NULL;
    size_t buffer_cap = 0;

    int argi = 1;

    while (argi < argc)
    {
        const char *arg = argv[argi];

        if (strcmp(arg, "-h") == 0 || strcmp(arg, "--help") == 0)
        {
            printUsage(argv[0], stdout);
            return 0;
        }

        if (strcmp(arg, "--version") == 0)
        {
            print_version();
            return 0;
        }

        if (strcmp(arg, "-E") == 0 || strcmp(arg, "--explain") == 0)
        {
            flags |= FLAG_EXPLAIN;
        }
        else if (strcmp(arg, "-H") == 0 || strcmp(arg, "--headers") == 0)
        {
            flags |= OUTPUT_OPTION_HEADERS;
            headers_from_cli = 1;
        }
        else if (strcmp(arg, "-N") == 0 || strcmp(arg, "--no-headers") == 0)
        {
            flags &= ~OUTPUT_OPTION_HEADERS;
            headers_from_cli = 1;
        }
        else if (strcmp(arg, "-F") == 0 || is_long_option(arg, "--format"))
        {
            if (strcmp(arg, "-F") == 0)
            {
                if (argi + 1 >= argc)
                {
                    fprintf(stderr, "Expected format to be specified after -F\n");
                    printUsage(argv[0], stderr);
                    exit(-1);
                }

                format_val = argv[++argi];
            }
            else if (
                read_long_value(
                    argc, argv, &argi, "--format", &format_val, 0) < 0)
            {
                printUsage(argv[0], stderr);
                return -1;
            }
        }
        else if (strcmp(arg, "-i") == 0 || is_long_option(arg, "--input"))
        {
            if (strcmp(arg, "-i") == 0)
            {
                if (
                    argi + 1 >= argc ||
                    (argv[argi + 1][0] == '-' && argv[argi + 1][1] != '\0'))
                {
                    fprintf(stderr,
                            "Expected input name to be specified after -i\n");
                    printUsage(argv[0], stderr);
                    exit(-1);
                }

                input_name = argv[++argi];
            }
            else if (
                read_long_value(
                    argc, argv, &argi, "--input", &input_name, 1) < 0)
            {
                printUsage(argv[0], stderr);
                return -1;
            }
        }
        else if (strcmp(arg, "-o") == 0 || is_long_option(arg, "--output"))
        {
            if (strcmp(arg, "-o") == 0)
            {
                if (
                    argi + 1 >= argc ||
                    (argv[argi + 1][0] == '-' && argv[argi + 1][1] != '\0'))
                {
                    fprintf(stderr,
                            "Expected output name to be specified after -o\n");
                    printUsage(argv[0], stderr);
                    exit(-1);
                }

                output_name = argv[++argi];
            }
            else if (
                read_long_value(
                    argc, argv, &argi, "--output", &output_name, 1) < 0)
            {
                printUsage(argv[0], stderr);
                return -1;
            }
        }
        else if (strcmp(arg, "-v") == 0)
        {
            flags |= OUTPUT_OPTION_VERBOSE;
#ifdef DEBUG
            debug_verbosity = 1;
#endif
        }
#ifdef DEBUG
        else if (strcmp(arg, "-vv") == 0)
        {
            flags |= OUTPUT_OPTION_VERBOSE;
            debug_verbosity = 2;
        }
        else if (strcmp(arg, "-vvv") == 0)
        {
            flags |= OUTPUT_OPTION_VERBOSE;
            debug_verbosity = 3;
        }
        else if (is_long_option(arg, "--verbose"))
        {
            const char *verbose_val = NULL;

            if (
                read_long_value(
                    argc, argv, &argi, "--verbose", &verbose_val, 0) < 0)
            {
                printUsage(argv[0], stderr);
                return -1;
            }

            flags |= OUTPUT_OPTION_VERBOSE;
            debug_verbosity = atoi(verbose_val);
        }
        else if (strcmp(arg, "-A") == 0)
        {
            flags |= OUTPUT_OPTION_AST;
        }
#endif
        else if (strcmp(arg, "--stats") == 0)
        {
            flags |= OUTPUT_OPTION_STATS;
            stats_from_cli = 1;
        }
        else if (strcmp(arg, "-f") == 0)
        {
            if (argi + 1 >= argc)
            {
                fprintf(stderr, "Expected file to be specified after -f\n");
                printUsage(argv[0], stderr);
                exit(-1);
            }

            const char *filename = argv[++argi];
            char script_buf[FILENAME_MAX];

            FILE *f;

            if (strcmp(filename, "-") == 0)
            {
                f = stdin;
            }
            else
            {
                const char *opened = expand_cli_path(
                    filename,
                    script_buf,
                    sizeof(script_buf));
                if (opened == NULL)
                {
                    return -1;
                }

                f = fopen(opened, "r");

                if (!f)
                {
                    fprintf(stderr, "Couldn't open file '%s'\n", filename);
                    return -1;
                }
            }

            size_t count = read_file(f, &buffer);

            fclose(f);

            if (count == 0)
            {
                fprintf(stderr, "File '%s' was empty\n", filename);
                return -1;
            }
        }
        else if (strcmp(arg, "-0") == 0)
        {
            // Secret internal argument to force read-only mode
            flags |= FLAG_READ_ONLY;
        }
        else if (arg[0] == '-')
        {
            fprintf(stderr, "Unknown option %s\n", arg);
            printUsage(argv[0], stderr);
            return -1;
        }
        else
        {
            /* Query text is copied with a trailing space. Grow past 1024. */
            size_t add = strlen(argv[argi]) + 2;
            if (buffer == NULL)
            {
                buffer_cap = add > 1024 ? add : 1024;
                buffer = malloc(buffer_cap);
                if (buffer == NULL)
                {
                    fprintf(stderr, "Out of memory\n");
                    return -1;
                }
                write_ptr = buffer;
            }
            else
            {
                size_t used = (size_t)(write_ptr - buffer);
                if (used + 1 + add > buffer_cap)
                {
                    size_t cap = buffer_cap * 2;
                    while (used + 1 + add > cap)
                    {
                        cap *= 2;
                    }
                    char *grown = realloc(buffer, cap);
                    if (grown == NULL)
                    {
                        fprintf(stderr, "Out of memory\n");
                        return -1;
                    }
                    write_ptr = grown + used;
                    buffer = grown;
                    buffer_cap = cap;
                }
                *(write_ptr++) = ' ';
            }

            write_ptr += sprintf(write_ptr, "%s ", argv[argi]);
        }

        argi++;
    }

    if (input_name != NULL)
    {
        if (strcmp(input_name, "-") == 0)
        {
            // Do nothing, it's already stdin
        }
        else
        {
            input_name = expand_cli_path(input_name, input_buf, sizeof(input_buf));
            if (input_name == NULL)
            {
                return -1;
            }
            // Swap the process's stdin for the file specified on the command
            // line.
            FILE *result = freopen(input_name, "r", stdin);
            if (result == NULL)
            {
                fprintf(
                    stderr,
                    "Couldn't open file '%s' for reading\n",
                    input_name);
                return -1;
            }
        }
    }

    if (output_name != NULL)
    {
        if (strcmp(output_name, "-") == 0)
        {
            output = stdout;
        }
        else
        {
            output_name = expand_cli_path(
                output_name,
                output_buf,
                sizeof(output_buf));
            if (output_name == NULL)
            {
                return -1;
            }

            output = fopen(output_name, "w");

            if (!output)
            {
                fprintf(
                    stderr,
                    "Couldn't open file '%s' for writing\n",
                    output_name);
                return -1;
            }
        }
    }

    int output_is_tty = isatty(fileno(output));
    const struct CsvdbConfig *cfg = csvdb_config();

    if (format_val != NULL)
    {
        int format_flag = csvdb_parse_format(format_val);
        if (format_flag < 0)
        {
            fprintf(stderr, "Unrecognised format: %s\n", format_val);
            return -1;
        }
        flags |= format_flag;
    }
    else if (output_is_tty)
    {
        if (cfg->has_format)
        {
            flags |= cfg->format;
        }
        else
        {
            flags |= OUTPUT_FORMAT_BOX;
        }
    }
    else
    {
        // Pipes/redirects stay machine-readable regardless of config format
        flags |= OUTPUT_FORMAT_COMMA;
    }

    if (!headers_from_cli)
    {
        if (output_is_tty && cfg->has_headers)
        {
            if (cfg->headers)
            {
                flags |= OUTPUT_OPTION_HEADERS;
            }
        }
        else
        {
            // Default: with headers (including non-TTY)
            flags |= OUTPUT_OPTION_HEADERS;
        }
    }

    if (!stats_from_cli && cfg->has_stats && cfg->stats)
    {
        flags |= OUTPUT_OPTION_STATS;
    }

#ifdef PERSISTENT_TEMP
    temp_setMappingDB(temp_openMappingDB("/tmp/csvdb.session.0000.temp.csv"));
#endif

    if (buffer != NULL)
    {
        int result = runQueries(buffer, flags, output);
        free(buffer);

#ifndef PERSISTENT_TEMP
        temp_dropAll();
#endif

        return result;
    }

#ifndef DEBUG
    // No query was given. -v is the version flag, including when stdin is a
    // pipe. --version already returned during argument parsing.
    if (flags & OUTPUT_OPTION_VERBOSE)
    {
        print_version();
        return 0;
    }
#endif

    // If we're here it means we don't yet have a query.
    // If stdin is something more than a tty (i.e pipe or redirected file)
    // then we will assume the following query:
    //  SELECT * FROM stdin
    if (!isatty(fileno(stdin)))
    {
        return query("", flags, output, NULL);
    }

#ifdef DEBUG
    // If verbose option is set but we don't actually have a query, then we
    // treat it like a version flag.
    if (flags & OUTPUT_OPTION_VERBOSE)
    {
        print_version();
        return 0;
    }
#endif

    repl(flags);

#ifndef PERSISTENT_TEMP
    temp_dropAll();
#endif

    return 0;
}

/**
 * @brief Read a file into a buffer created by this function. It is the caller's
 * responsibility to free the buffer returned in output
 *
 * @param file
 * @param output OUT a buffer will be malloc'd and written to this pointer
 * @return int Size of file read in bytes
 */
static int read_file(FILE *file, char **output)
{
    size_t read_size = 1024;
    size_t alloc_size = read_size;

    char *buffer = malloc(alloc_size);

    size_t count = 0;
    size_t bytes_read;

    while (
        (bytes_read = fread(buffer + count, 1, read_size, file)) == read_size)
    {
        alloc_size += read_size;
        buffer = realloc(buffer, alloc_size);

        if (buffer == NULL)
        {
            fprintf(
                stderr,
                "Unable to allocate read buffer of size %ld\n",
                alloc_size);
            exit(-1);
        }

        count += bytes_read;
    }

    count += bytes_read;

    buffer[count] = '\0';

    *output = buffer;

    return count;
}

