#pragma once

#include <stdio.h>

#include "limits.h"

#define ROWID_NULL  -1

#define NOT_FOUND   -2

#define DB_SUBQUERY (void *)-1

#define dt(stop,start)  (stop.tv_sec - start.tv_sec) * 1000000 + stop.tv_usec - start.tv_usec

#define MIN(a,b)    ((a<=b)?(a):(b))
#define MAX(a,b)    ((a>=b)?(a):(b))

enum VFSType {
    VFS_NULL        = 0,
    VFS_TEMP        = 1,
    VFS_WSV_MEM     = 2,
    VFS_TSV_MEM     = 3,
    VFS_COL_MEM     = 4,
    VFS_CSV_MMAP    = 5,
    VFS_CSV_MEM     = 6,
    VFS_CSV         = 7,
    VFS_VIEW        = 8,
    VFS_CALENDAR    = 9,
    VFS_SEQUENCE    = 10,
    VFS_SAMPLE      = 11,
    VFS_DIR         = 12,
    VFS_TSV         = 13,
    VFS_EPHEMERIS   = 14,
    VFS_PERMUTATIONS = 15,
    VFS_COMBINATIONS = 16,
    VFS_CRON         = 17,
    VFS_INFO_SCHEMA  = 18,

    VFS_COUNT
};

struct DB {
    enum VFSType vfs;
    FILE *file;
    char *fields;
    int field_count;
    long *line_indices;
    char * data;
    int _record_count;
};

enum Order {
    ORDER_UN =      0,
    ORDER_ASC =     '\x1e',
    ORDER_DESC =    '\x1f',
};

struct TreeNode {
    int key;
    char value[MAX_TABLE_LENGTH];
    struct TreeNode *left;
    struct TreeNode *right;
};

enum Function {
    MASK_FUNC_FAMILY =              0xE0,
    // xxxa aaaa
    // xxx          = family (mask 0xD0)
    //    a aaaa    = function (mask 0x1F)

    // This gives 8 families with 32 functions each
    // (00 function is usable in each family)

    // Family 000x (0x00) Basic
    // FUNC_FAM_BASIC =             0x00,

    // Does nothing
    FUNC_UNITY =                    0x00,
    // Converts integer codepoint to UTF-8 bytes
    FUNC_CHR =                      0x01,
    // Converts base 10 integer to base 16 integer with '0x' prefix
    FUNC_TO_HEX =                   0x02,
    // Reads a single UTF-8 sequence and returns codepoint as integer
    FUNC_CODEPOINT =                0x03,
    // Maps badly encoded Windows 1252 characters into true UTF-8 bytes
    FUNC_W1252 =                    0x04,
    // For each byte in string, return two hex digits. (Based on MySQL HEX())
    FUNC_HEX =                      0x05,

    // Produces random integer between 0 and MAX_INT
    FUNC_RANDOM =                   0x0A,
    // Returns the csvdb version string. The parentheses keep it distinct
    // from a column named VERSION.
    FUNC_VERSION =                  0x0B,
    // Returns π. Zero-arg call form avoids clashing with a column named PI.
    FUNC_PI =                       0x0C,

    // Maths functions

    FUNC_LOG10 =                    0x10,

    FUNC_ADD =                      0x11,
    FUNC_SUB =                      0x12,
    FUNC_MUL =                      0x13,
    FUNC_DIV =                      0x14,
    FUNC_MOD =                      0x15,
    FUNC_POW =                      0x16,
    FUNC_ABS =                      0x17,
    FUNC_SQRT =                     0x18,
    FUNC_FLOOR =                    0x19,
    FUNC_CEIL =                     0x1A,
    FUNC_ROUND =                    0x1B,
    FUNC_EXP =                      0x1C,
    FUNC_LN =                       0x1D,

    FUNC_SUBQUERY =                 0x1E,
    FUNC_PARENS =                   0x1F,

    // Family 001x (0x20) String
    FUNC_FAM_STRING =               0x20,

    FUNC_LENGTH =                   0x21,
    FUNC_LEFT =                     0x22,
    FUNC_RIGHT =                    0x23,
    FUNC_CONCAT =                   0x24,

    FUNC_CAST_INT =                 0x31,
    FUNC_CAST_DURATION =            0x32,

    // Family 010x (0x40) Extract
    FUNC_FAM_EXTRACT =              0x40,

    FUNC_EXTRACT_YEAR =             0x41,
    FUNC_EXTRACT_MONTH =            0x42,
    FUNC_EXTRACT_DAY =              0x43,
    FUNC_EXTRACT_WEEK =             0x44,
    FUNC_EXTRACT_WEEKDAY =          0x45,
    FUNC_EXTRACT_WEEKYEAR =         0x46,
    FUNC_EXTRACT_YEARDAY =          0x47,
    FUNC_EXTRACT_HEYEAR =           0x48,
    FUNC_EXTRACT_MILLENNIUM =       0x49,
    FUNC_EXTRACT_CENTURY =          0x4A,
    FUNC_EXTRACT_DECADE =           0x4B,
    FUNC_EXTRACT_QUARTER =          0x4C,

    FUNC_EXTRACT_HOUR =             0x4D,
    FUNC_EXTRACT_MINUTE =           0x4E,
    FUNC_EXTRACT_SECOND =           0x4F,

    FUNC_EXTRACT_MONTH_STRING =     0x50,
    FUNC_EXTRACT_WEEK_STRING =      0x51,
    FUNC_EXTRACT_YEARDAY_STRING =   0x52,

    FUNC_EXTRACT_JULIAN =           0x5C,
    FUNC_EXTRACT_DATE =             0x5D,
    FUNC_EXTRACT_TIME =             0x5E,
    FUNC_EXTRACT_DATETIME =         0x5F,

    // Family 011x (0x60) (Date)
    FUNC_FAM_DATE_60 =              0x60,

    FUNC_DATE_ADD =                 0x61,
    FUNC_DATE_SUB =                 0x62,
    FUNC_DATE_DIFF =                0x63,
    FUNC_DATE_TRUNC =               0x64,
    FUNC_AT_TIME_ZONE =             0x65,

    FUNC_DATE_TODAY =               0x70,
    FUNC_DATE_NOW =                 0x71,
    FUNC_DATE_DATE =                0x72,
    FUNC_DATE_TIME =                0x73,
    FUNC_DATE_CLOCK =               0x74,
    FUNC_MAKE_DATE =                0x75,
    FUNC_MAKE_TIME =                0x76,
    FUNC_MAKE_DATETIME =            0x77,

    // Family 100x (0x80) Complex
    FUNC_FAM_COMPLEX =              0x80,

    FUNC_COMPLEX =                  0x81,
    FUNC_RE =                       0x82,
    FUNC_IM =                       0x83,
    FUNC_CONJ =                     0x84,
    FUNC_ARG =                      0x85,

    // Family 101x (0xA0) Agg
    FUNC_FAM_AGG =                  0xA0,

    FUNC_AGG_COUNT =                0xA1,
    FUNC_AGG_MIN =                  0xA2,
    FUNC_AGG_MAX =                  0xA3,
    FUNC_AGG_SUM =                  0xA4,
    FUNC_AGG_AVG =                  0xA5,
    FUNC_AGG_LISTAGG =              0xA6,
    // Sample (Bessel-corrected, n−1) standard deviation / variance
    FUNC_AGG_STDDEV_SAMP =          0xA7,
    FUNC_AGG_VAR_SAMP =             0xA8,
    // Population (n) standard deviation / variance
    FUNC_AGG_STDDEV_POP =           0xA9,
    FUNC_AGG_VAR_POP =              0xAA,
    // Discrete median: always a value from the set (lower middle when n even)
    FUNC_AGG_MEDIAN =               0xAB,
    // Most frequent value (string equality); ties → lexicographically smallest
    FUNC_AGG_MODE =                 0xAC,
    // Continuous percentile (interpolated)
    FUNC_AGG_PERCENTILE_CONT =      0xAD,
    // Discrete percentile: always a value from the set; PERCENTILE aliases this
    FUNC_AGG_PERCENTILE_DISC =      0xAE,

    FUNC_VECTOR_CODEPOINT =         0xB1,

    // Family 110x (0xC0) (Comparison Operators)
    // FUNC_FAM_OPERATOR =          0xC0, // (Aliased below)

    // Operator bitmap
    //
    //          GT      LT      EQ
    // NV                           |   0   Never
    // EQ                       1   |   1
    // LT               1       0   |   2
    // LE               1       1   |   3
    // GT       1       0       0   |   4
    // GE       1       0       1   |   5
    // NE       1       1       0   |   6
    // AL       1       1       1   |   7   Always

    OPERATOR_NEVER =                0xC0,
    OPERATOR_EQ =                   0xC1,
    OPERATOR_LT =                   0xC2,
    OPERATOR_LE =                   0xC3,
    OPERATOR_GT =                   0xC4,
    OPERATOR_GE =                   0xC5,
    OPERATOR_NE =                   0xC6,
    OPERATOR_ALWAYS =               0xC7,
    OPERATOR_LIKE =                 0xC8,
    OPERATOR_OR =                   0xC9,
    OPERATOR_AND =                  0xCA,
    /**
     * Quantified comparison: <expr> <op> ANY|ALL (subquery).
     * children[0] = left expr, children[1] = FUNC_SUBQUERY (or folded).
     * field.index holds the comparison operator (OPERATOR_EQ/LT/…).
     * IN (subquery) is parsed as OPERATOR_ANY with compare EQ.
     */
    OPERATOR_ANY =                  0xCB,
    OPERATOR_ALL =                  0xCC,

    // Family 111x (0xE0) (Dummy / non-scalar)
    FUNC_FAM_DUMMY =                0xE0,

    FUNC_PK =                       0xE1,
    FUNC_UNIQUE =                   0xE2,
    FUNC_INDEX =                    0xE3,

    /**
     * Relational set ops (not scalar expressions). Live on Query.set_op with
     * two children, each holding a Query* in child.subquery.
     * High 0xF0 block — outside maths and outside OPERATOR_* (0xC0–0xCF).
     */
    FUNC_UNION_ALL =                0xF0,
    FUNC_UNION =                    0xF1,  // set union (dedup)
    FUNC_INTERSECT =                0xF2,
    FUNC_EXCEPT =                   0xF3,

    FUNC_UNKNOWN =                  0xFF
};

#define FUNC_FAM_OPERATOR        OPERATOR_NEVER

enum FieldIndex {
    FIELD_UNKNOWN =                     -1,
    FIELD_STAR =                        -2,
    FIELD_ROW_NUMBER =                  -4,
    FIELD_ROW_INDEX =                   -5,
    FIELD_CONSTANT =                    -6,
};

enum TableType
{
    TABLE_NONE = -1,
};

struct Field {
    char text[MAX_FIELD_LENGTH];
    enum TableType table_id;
    enum FieldIndex index;
};

struct Query; /* forward decl — Node may own a nested Query for FUNC_SUBQUERY */

// Since Field is first field of Node, it means that Node can be cast to Field
struct Node {
    struct Field field;
    enum Function function;
    char alias[MAX_FIELD_LENGTH];
    /**
     * @brief When function != FUNC_UNITY, child_count = -1 means this node is
     * it's own child.
     * i.e. this node's table_id and field are the single parameter to the
     * function.
     */
    int child_count;
    /* Can only be used when function is not FUNC_UNITY */
    struct Node *children;
    /* To filter aggregate functions */
    struct Node *filter;
    /**
     * Parsed subquery (FUNC_SUBQUERY, or RHS of OPERATOR_ANY/ALL).
     * Owned by this node; cloned per outer row at evaluation time.
     */
    struct Query *subquery;
};

/** Comparison operator stored on OPERATOR_ANY / OPERATOR_ALL nodes. */
#define quantifiedCompare(node) ((enum Function)(int)(node)->field.index)
#define setQuantifiedCompare(node, op) \
    ((node)->field.index = (enum FieldIndex)(int)(op))

enum AliasSearchMode {
    NO_ALIASES,
    ALIASES_FIRST,
    ALIASES_LAST,
};

enum IndexSearchResult {
    RESULT_FOUND =          0,
    RESULT_NO_ROWS =       -1,
    RESULT_BETWEEN =       -2,
    RESULT_BELOW_MIN =     -3,
    RESULT_ABOVE_MAX =     -4,

    RESULT_NO_INDEX =     -10,
};

enum IndexSearchType {
    INDEX_NONE =        0,
    INDEX_ANY =         0,
    INDEX_REGULAR =     1,
    INDEX_UNIQUE =      2,
    INDEX_PRIMARY =     3,
};

enum IndexScanMode {
    MODE_UNIQUE =        0,
    MODE_LOWER_BOUND =   1,
    MODE_UPPER_BOUND =   2,
};

enum PlanStepType {
    NO_PLAN =                   0,

    // POP = 0, PUSH = 1
    PLAN_TABLE_ACCESS_FULL =    0x01,
    PLAN_TABLE_SCAN =           0x02,
    PLAN_PK =                   0x04,
    PLAN_PK_RANGE =             0x05,
    PLAN_UNIQUE =               0x06,
    PLAN_UNIQUE_RANGE =         0x07,
    PLAN_INDEX_RANGE =          0x08,
    PLAN_INDEX_SCAN =           0x09,
    PLAN_COVERING_INDEX_SEEK =  0x0A,
    PLAN_DUMMY_ROW =            0x0F,

    // POP = 1(n), PUSH = 1(n'); n' < n
    PLAN_TABLE_ACCESS_ROWID =   0x10,

    // POP = 1(n x m), PUSH = 1(n' x m+1)
    PLAN_CROSS_JOIN =           0x21,
    PLAN_CONSTANT_JOIN =        0x22,
    PLAN_LOOP_JOIN =            0x23,
    PLAN_UNIQUE_JOIN =          0x24,
    PLAN_INDEX_JOIN =           0x25,

    // POP = 1, PUSH = 1
    PLAN_SORT =                 0x30,
    PLAN_REVERSE =              0x31,
    PLAN_SLICE =                0x32,
    PLAN_OFFSET =               0x33,
    PLAN_DISTINCT =             0x34,

    // POP = 1, PUSH = N
    PLAN_GROUP_SORTED =         0x40,
    PLAN_GROUP =                0x41,
    // POP = N, PUSH = M (M <= N); filter group lists
    PLAN_HAVING =               0x42,

    // POP = 2, PUSH = 1 — bag-concatenate two row lists (no dedup).
    // Not SQL UNION; set ops materialize in select.c.
    PLAN_APPEND =               0x50,
    // Reserved for a future plan-level set-op design (unused today):
    // PLAN_INTERSECT =          0x51,
    // PLAN_EXCEPT =             0x52,
    // PLAN_UNION =              0x53,

    // POP = N, PUSH = 0
    PLAN_SELECT =               0x60,
};

struct PlanStep {
    enum PlanStepType type;
    int limit;
    int node_count;
    struct Node *nodes;
};

struct Plan {
    int step_count;
    struct PlanStep steps[MAX_PLAN_STEPS];
};

// hsxx aaaa
// h         - headers
//  s        - stats
//   v       - verbose
//    a      - ast
//      aaaa - format

enum OutputOption {
    OUTPUT_OPTION_HEADERS =     1 << 7,
    OUTPUT_OPTION_STATS =       1 << 6,
    OUTPUT_OPTION_VERBOSE =     1 << 5,
    OUTPUT_OPTION_AST =         1 << 4,

    OUTPUT_MASK_FORMAT =        0x0F,

    OUTPUT_FORMAT_TAB =            1,
    OUTPUT_FORMAT_COMMA =          2,
    OUTPUT_FORMAT_JSON =           3,
    OUTPUT_FORMAT_HTML =           4,
    OUTPUT_FORMAT_JSON_ARRAY =     5,
    OUTPUT_FORMAT_SQL_INSERT =     6,
    OUTPUT_FORMAT_TABLE =          7,
    OUTPUT_FORMAT_INFO_SEP =       8,
    OUTPUT_FORMAT_XML =            9,
    OUTPUT_FORMAT_SQL_VALUES =    10,
    OUTPUT_FORMAT_SQL_CREATE =    11,
    OUTPUT_FORMAT_CSV_EXCEL =     12,
    OUTPUT_FORMAT_BOX =           13,
};

enum QueryFlag {
    FLAG_HAVE_PREDICATE =       (1<<0),
    FLAG_GROUP =                (1<<1),
    FLAG_DISTINCT =             (1<<2),
    FLAG_DISTINCT_ON =          (1<<3),
    FLAG_EXPLAIN =              (1<<12),
    FLAG_READ_ONLY =            (1<<13),
};

enum JoinType {
    JOIN_INNER =    0,
    JOIN_CROSS =    0,
    JOIN_LEFT =     1,
    /* Parsed only; rewritten to JOIN_LEFT by swapping tables. */
    JOIN_RIGHT =    2,
};

struct Table {
    char name[MAX_TABLE_LENGTH];
    char alias[MAX_TABLE_LENGTH];
    struct DB * db;
    struct Node join;
    enum JoinType join_type;
    /**
     * Parsed FROM / CTE subquery body (heap Query*).
     * When non-NULL and db == DB_SUBQUERY, populate_tables materializes this
     * instead of reparsing SQL from name. Owned by the Table; cloned with the
     * parent Query. Remains after materialization as a re-run template.
     */
    struct Query *subquery;
};

typedef int RowListIndex;

struct Query {
    #ifdef DEBUG
    int id;
    #endif
    enum QueryFlag flags;
    struct Table *tables;
    int table_count;
    struct Node *column_nodes;
    int column_count;
    struct Node *predicate_nodes;
    int predicate_count;
    struct Node *having_nodes;
    int having_count;
    struct Node order_nodes[MAX_FIELD_COUNT];
    int order_count;
    struct Node group_nodes[MAX_FIELD_COUNT];
    int group_count;
    /** DISTINCT ON (...) expressions; unused when FLAG_DISTINCT without ON */
    struct Node distinct_nodes[MAX_FIELD_COUNT];
    int distinct_count;
    int offset_value;
    int limit_value;

    /**
     * Optional set operation over two arm Queries.
     * When function is FUNC_UNION_ALL / FUNC_UNION / FUNC_INTERSECT /
     * FUNC_EXCEPT, child_count == 2 and each child has subquery set to a full
     * Query arm. Outer ORDER/LIMIT/OFFSET live on this Query; arms hold their
     * own primary clauses. Not evaluated as a SELECT expression —
     * process_query expands it to a temp table first.
     */
    struct Node set_op;

    /**
     * Optional outer-row binding for correlated scalar subqueries.
     * When set, unresolved columns in this query are looked up on the outer
     * tables and frozen to FIELD_CONSTANT from the current outer row.
     */
    struct Table *outer_tables;
    int outer_table_count;
    RowListIndex outer_row_list;
    int outer_row_index;
    int has_outer_row;
};

#define ROWLIST_ROWID -1

struct RowList {
    unsigned int row_count;
    unsigned int join_count;
    int group;
    int * row_ids;
};

struct ResultSet {
    int size;
    int count;
    int *row_list_indices;
};

/**
 * Sentinel tz_offset_minutes value: wall-clock local time with no known
 * UTC offset. Timezone conversion (e.g. AT_TIME_ZONE) is not supported.
 */
#define TZ_LOCAL ((short)0x8000)

/** Format offset 0 as Z (canonical UTC). */
#define TZ_FMT_Z 0
/** Always format as ±HH:MM (even when offset is 0 → +00:00). */
#define TZ_FMT_OFFSET 1

struct DateTime
{
    /** Year, range approx -32768 to 32767 */
    short year;
    /** Month, 1-based indexing */
    unsigned char month;
    /** Day of month */
    unsigned char day;
    /**
     * Hour. Negative, together with minute and second, when this value is a
     * negative duration (see timeFromSeconds). sprintTime prints one minus.
     */
    short hour;
    /** Minute, normally 0–59. Negative for a negative duration. */
    signed char minute;
    /** Second, normally 0–59. Negative for a negative duration. */
    signed char second;
    /**
     * Minutes east of UTC for the wall-clock fields above.
     * 0 = UTC. TZ_LOCAL = unknown/local (no conversion).
     */
    short tz_offset_minutes;
    /**
     * How to render a zero offset: TZ_FMT_Z → trailing Z; TZ_FMT_OFFSET → +00:00.
     * Ignored when tz_offset_minutes is TZ_LOCAL or non-zero.
     */
    unsigned char tz_format;
};

struct VFS {
    int (* openDB)(struct DB *db, const char *filename, char **resolved);
    void (* closeDB)(struct DB *db);
    int (* getFieldIndex)(struct DB *db, const char *field);
    char *(* getFieldName)(struct DB *db, int field_index);
    int (* getRecordCount)(struct DB *db);
    int (* getRecordValue)(
        struct DB *db,
        int record_index,
        int field_index,
        char *value,
        size_t value_max_length
    );
    /**
     * When non-zero, the planner may rewrite index seeks into covering-index
     * access (reading selected columns from the index file). Virtual VFSes
     * such as CALENDAR/SEQUENCE leave this at 0.
     */
    int supports_covering_index;
    enum IndexSearchType (* findIndex)(
        struct DB *db,
        const char *table_name,
        struct Node *node,
        int index_type_flags,
        char **resolved
    );
    int (* fullTableAccess)(
        struct DB *db,
        int row_list,
        struct Node *nodes,
        int node_count,
        int limit_value
    );
    int (* fullTableScan)(
        struct DB *db,
        int row_list,
        int start_rowid,
        int limit_value
    );
    int (* indexSearch)(
        struct DB *db,
        const char *value,
        int mode,
        int * output_flag
    );
    int (* insertRow)(
        struct DB *db,
        const char *row
    );
    int (* insertFromQuery)(
        struct DB *db,
        const char *query,
        const char **end_ptr
    );
};

enum OperandType
{
    OPERAND_UNKNOWN = 0,
    OPERAND_INT = 1,
    OPERAND_DATE_TIME = 2,
    OPERAND_DATE = 3,
    OPERAND_TIME = 4,
};