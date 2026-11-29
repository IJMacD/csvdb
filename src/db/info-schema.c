#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <ctype.h>
#include <dirent.h>
#include <sys/stat.h>

#include "../structs.h"
#include "../config.h"
#include "../limits.h"
#include "helper.h"
#include "info-schema.h"

#define INFO_MAX_ROWS 1000
#define INFO_VIEW_DEF_MAX 1024

enum InfoKind {
    INFO_KIND_TABLES = 1,
    INFO_KIND_VIEWS = 2,
};

struct InfoEntry {
    char table_name[MAX_TABLE_LENGTH];
    char table_type[16];
    char view_definition[INFO_VIEW_DEF_MAX];
};

struct InfoState {
    enum InfoKind kind;
    int count;
    struct InfoEntry entries[INFO_MAX_ROWS];
};

static char *tables_fields[] = {
    "table_catalog",
    "table_schema",
    "table_name",
    "table_type",
};

static char *views_fields[] = {
    "table_catalog",
    "table_schema",
    "table_name",
    "view_definition",
    "check_option",
    "is_updatable",
};

static int name_is (const char *a, const char *b) {
    return strcasecmp(a, b) == 0;
}

static int has_suffix (const char *name, const char *suffix) {
    size_t n = strlen(name);
    size_t s = strlen(suffix);
    if (n < s) {
        return 0;
    }
    return strcmp(name + n - s, suffix) == 0;
}

static int is_index_sidecar (const char *name) {
    return has_suffix(name, ".index.csv") || has_suffix(name, ".unique.csv");
}

static int is_base_table_file (const char *name) {
    if (is_index_sidecar(name)) {
        return 0;
    }
    return has_suffix(name, ".csv")
        || has_suffix(name, ".tsv")
        || has_suffix(name, ".col")
        || has_suffix(name, ".wsv");
}

static int is_view_file (const char *name) {
    return has_suffix(name, ".sql");
}

static int already_listed (const struct InfoState *state, const char *name) {
    for (int i = 0; i < state->count; i++) {
        if (strcmp(state->entries[i].table_name, name) == 0) {
            return 1;
        }
    }
    return 0;
}

static void read_view_definition (const char *path, char *out, size_t out_sz) {
    out[0] = '\0';
    FILE *f = fopen_regular(path, "r");
    if (f == NULL) {
        return;
    }
    size_t n = fread(out, 1, out_sz - 1, f);
    out[n] = '\0';
    fclose(f);

    /* Collapse trailing whitespace for cleaner cells */
    while (n > 0 && isspace((unsigned char)out[n - 1])) {
        out[--n] = '\0';
    }
}

static int add_entry (
    struct InfoState *state,
    const char *name,
    const char *type,
    const char *definition
) {
    if (state->count >= INFO_MAX_ROWS) {
        return 0;
    }
    if (already_listed(state, name)) {
        return 1;
    }
    if (strlen(name) >= MAX_TABLE_LENGTH) {
        return 0;
    }

    struct InfoEntry *e = &state->entries[state->count];
    strcpy(e->table_name, name);
    strncpy(e->table_type, type, sizeof(e->table_type) - 1);
    e->table_type[sizeof(e->table_type) - 1] = '\0';
    if (definition != NULL) {
        strncpy(e->view_definition, definition, INFO_VIEW_DEF_MAX - 1);
        e->view_definition[INFO_VIEW_DEF_MAX - 1] = '\0';
    }
    else {
        e->view_definition[0] = '\0';
    }
    state->count++;
    return 1;
}

static void scan_directory (struct InfoState *state, const char *dir) {
    DIR *dfd = opendir(dir);
    if (dfd == NULL) {
        return;
    }

    struct dirent *dp;
    while ((dp = readdir(dfd)) != NULL) {
        if (dp->d_name[0] == '.') {
            continue;
        }

        char path[CSVDB_MAX_PATH_LEN + MAX_TABLE_LENGTH + 2];
        int n = snprintf(path, sizeof(path), "%s/%s", dir, dp->d_name);
        if (n < 0 || (size_t)n >= sizeof(path)) {
            continue;
        }

        struct stat st;
        if (stat(path, &st) != 0 || !S_ISREG(st.st_mode)) {
            continue;
        }

        if (state->kind == INFO_KIND_TABLES) {
            if (is_base_table_file(dp->d_name)) {
                add_entry(state, dp->d_name, "BASE TABLE", NULL);
            }
            else if (is_view_file(dp->d_name)) {
                add_entry(state, dp->d_name, "VIEW", NULL);
            }
        }
        else if (state->kind == INFO_KIND_VIEWS && is_view_file(dp->d_name)) {
            char def[INFO_VIEW_DEF_MAX];
            read_view_definition(path, def, sizeof(def));
            add_entry(state, dp->d_name, "VIEW", def);
        }

        if (state->count >= INFO_MAX_ROWS) {
            break;
        }
    }

    closedir(dfd);
}

static void add_builtins (struct InfoState *state) {
    if (state->kind != INFO_KIND_TABLES) {
        return;
    }

#ifdef COMPILE_CALENDAR
    add_entry(state, "CALENDAR", "BASE TABLE", NULL);
#endif
#ifdef COMPILE_SEQUENCE
    add_entry(state, "SEQUENCE", "BASE TABLE", NULL);
#endif
#ifdef COMPILE_EPHEMERIS
    add_entry(state, "EPHEMERIS", "BASE TABLE", NULL);
#endif
#ifdef COMPILE_PERMUTATIONS
    add_entry(state, "PERMUTATIONS", "BASE TABLE", NULL);
    add_entry(state, "COMBINATIONS", "BASE TABLE", NULL);
#endif
#ifdef COMPILE_CRON
    add_entry(state, "CRON", "BASE TABLE", NULL);
#endif
#ifdef COMPILE_SAMPLE
    add_entry(state, "SAMPLE", "BASE TABLE", NULL);
#endif
#ifdef COMPILE_DIR
    add_entry(state, "DIR", "BASE TABLE", NULL);
#endif
}

static void populate (struct InfoState *state) {
    state->count = 0;

    /* cwd first so local files win over data_dirs duplicates */
    scan_directory(state, ".");

    const struct CsvdbConfig *cfg = csvdb_config();
    for (int i = 0; i < cfg->data_dir_count; i++) {
        if (state->count >= INFO_MAX_ROWS) {
            break;
        }
        scan_directory(state, cfg->data_dirs[i]);
    }

    add_builtins(state);
}

int infoSchema_openDB (
    struct DB *db,
    const char *filename,
    __attribute__((unused)) char **resolved
) {
    enum InfoKind kind = 0;

    if (name_is(filename, "INFORMATION_SCHEMA.TABLES")) {
        kind = INFO_KIND_TABLES;
    }
    else if (name_is(filename, "INFORMATION_SCHEMA.VIEWS")) {
        kind = INFO_KIND_VIEWS;
    }
    else {
        return -1;
    }

    struct InfoState *state = calloc(1, sizeof(*state));
    if (state == NULL) {
        return -1;
    }
    state->kind = kind;
    populate(state);

    db->vfs = VFS_INFO_SCHEMA;
    db->field_count = (kind == INFO_KIND_TABLES)
        ? (int)(sizeof(tables_fields) / sizeof(tables_fields[0]))
        : (int)(sizeof(views_fields) / sizeof(views_fields[0]));
    db->_record_count = state->count;
    db->line_indices = NULL;
    db->file = NULL;
    db->fields = NULL;
    db->data = (char *)state;

    return 0;
}

void infoSchema_closeDB (struct DB *db) {
    free(db->data);
    db->data = NULL;
}

int infoSchema_getFieldIndex (struct DB *db, const char *field) {
    struct InfoState *state = (struct InfoState *)db->data;
    char **names = (state->kind == INFO_KIND_TABLES)
        ? tables_fields
        : views_fields;

    for (int i = 0; i < db->field_count; i++) {
        if (strcasecmp(field, names[i]) == 0) {
            return i;
        }
    }
    return -1;
}

char *infoSchema_getFieldName (struct DB *db, int field_index) {
    struct InfoState *state = (struct InfoState *)db->data;
    char **names = (state->kind == INFO_KIND_TABLES)
        ? tables_fields
        : views_fields;
    return names[field_index];
}

int infoSchema_getRecordCount (struct DB *db) {
    return db->_record_count;
}

int infoSchema_getRecordValue (
    struct DB *db,
    int record_index,
    int field_index,
    char *value,
    __attribute__((unused)) size_t value_max_length
) {
    struct InfoState *state = (struct InfoState *)db->data;
    if (record_index < 0 || record_index >= state->count) {
        return -1;
    }

    const struct InfoEntry *e = &state->entries[record_index];

    if (state->kind == INFO_KIND_TABLES) {
        switch (field_index) {
            case 0: return sprintf(value, "%s", "csvdb");
            case 1: return sprintf(value, "%s", "");
            case 2: return sprintf(value, "%s", e->table_name);
            case 3: return sprintf(value, "%s", e->table_type);
            default: return -1;
        }
    }

    /* VIEWS */
    switch (field_index) {
        case 0: return sprintf(value, "%s", "csvdb");
        case 1: return sprintf(value, "%s", "");
        case 2: return sprintf(value, "%s", e->table_name);
        case 3: return sprintf(value, "%s", e->view_definition);
        case 4: return sprintf(value, "%s", "NONE");
        case 5: return sprintf(value, "%s", "NO");
        default: return -1;
    }
}
