#include <string.h>
#include <libgen.h>
#include <stdlib.h>

#include "../structs.h"
#include "./node.h"
#include "../db/db.h"
#include "../functions/util.h"

#define COVERING_INDEX_SUPPORT 1

static long log_10 (long value);

static void setTableName (char * dest, struct Table *table);

int explain_select_query (
    struct Table *tables,
    struct Plan *plan,
    int output_flags,
    FILE * output
) {
    if (output_flags & OUTPUT_OPTION_HEADERS) {
        fprintf(output, "ID,Operation,Table,Predicate,Rows,Cost\n");
    }

    long rows = 0;
    long cost = 0;

    int join_count = 0;

    int row_estimate = 1;

    int log_rows = log_10(row_estimate);


    for (int i = 0; i < plan->step_count; i++) {
        struct PlanStep s = plan->steps[i];

        char *operation = "";
        char table[MAX_TABLE_LENGTH + MAX_TABLE_LENGTH] = {0};
        char predicate[MAX_FIELD_LENGTH] = {0};

        if (s.node_count == 0) {
            predicate[0] = '\0';
        }
        else if (s.type != PLAN_SELECT) {
            char *ptr = predicate;
            for (int i = 0; i < s.node_count; i++) {
                size_t remaining = MAX_FIELD_LENGTH - (size_t)(ptr - predicate);

                if (remaining == 0) {
                    break;
                }

                if (i > 0) {
                    // Need room for "; " plus a NUL for any following snprintf.
                    if (remaining < 3) {
                        break;
                    }
                    *(ptr++) = ';';
                    *(ptr++) = ' ';
                    remaining -= 2;
                }

                char *name = "";

                struct Node *node = &s.nodes[i];

                // SORT nodes have 1 child; PREDICATE nodes have 2
                if (node->child_count > 1) {
                    node = &node->children[0];
                }

                if (node != NULL) {
                    struct Field *field = (node->child_count <= 0)
                        ? &node->field
                        : &node->children[0].field;

                    if (field != NULL) {
                        name = field->text;

                        if (field->index == FIELD_ROW_INDEX) {
                            name = "rowid";
                        }

                        int written = 0;

                        if (node->function == FUNC_UNITY) {
                            written = snprintf(
                                ptr,
                                remaining,
                                "%s",
                                name
                            );
                        }
                        else if (node->function != OPERATOR_ALWAYS) {
                            written = snprintf(
                                ptr,
                                remaining,
                                "F(%s)",
                                name
                            );
                        }

                        // snprintf returns the untruncated length; do not
                        // advance ptr past the buffer on truncation.
                        if (written < 0) {
                            break;
                        }
                        if ((size_t)written >= remaining) {
                            ptr += remaining - 1;
                            remaining = 1;
                        }
                        else {
                            ptr += written;
                            remaining -= (size_t)written;
                        }
                    }
                }

                *ptr = '\0';
            }
        }

        if (s.type == PLAN_TABLE_ACCESS_FULL){
            operation = "TABLE ACCESS FULL";
            rows = getRecordCount(tables[join_count].db);
            cost = rows;

            for (int i = 0; i < s.node_count; i++) {
                if (s.nodes[i].function == OPERATOR_EQ) {
                    rows = rows / 1000;
                } else {
                    rows = rows / 2;
                }
            }

            if (s.limit >= 0) {
                rows = (s.limit < rows) ? s.limit : rows;
            }

            setTableName(table, &tables[join_count]);
        }
        else if (s.type == PLAN_TABLE_SCAN){
            operation = "TABLE SCAN";
            rows = getRecordCount(tables[join_count].db);
            cost = rows;

            for (int i = 0; i < s.node_count; i++) {
                if (s.nodes[i].function == OPERATOR_EQ) {
                    rows = 1;
                } else {
                    rows = rows / 2;
                }
            }

            if (s.limit >= 0) {
                rows = (s.limit < rows) ? s.limit : rows;
            }

            setTableName(table, &tables[join_count]);
        }
        else if (s.type == PLAN_TABLE_ACCESS_ROWID) {
            operation = "ACCESS BY ROWID";

            if (cost < rows) {
                cost = rows;
            }

            for (int i = 0; i < s.node_count; i++) {
                if (s.nodes[i].function == OPERATOR_EQ) {
                    rows = rows / 1000;
                } else {
                    rows = rows / 2;
                }
            }

            if (s.limit >= 0) {
                rows = (s.limit < rows) ? s.limit : rows;
            }

            if (s.node_count > 0) {
                int table_id = whichBit(getTableBitMap(&s.nodes[0]));

                if (table_id < 0) {
                    strcpy(table, "{multiple}");
                }
                else {
                    setTableName(table, &tables[table_id]);
                }
            }
        }
        else if (s.type == PLAN_PK) {
            operation = "PRIMARY KEY UNIQUE";

            char *t = tables[join_count].alias;

            const char *field_name = nodeGetFieldName(&s.nodes[0].children[0]);

            sprintf(
                table,
                "%s__%s",
                t,
                field_name
            );
            rows = 1;
            cost = log_rows;
        }
        else if (s.type == PLAN_PK_RANGE) {
            operation = "PRIMARY KEY RANGE";

            // char *t = basename(tables[join_count].name);
            char *t = tables[join_count].alias;

            const char *field_name = nodeGetFieldName(&s.nodes[0].children[0]);

            sprintf(
                table,
                "%s__%s",
                t,
                field_name
            );
            rows = getRecordCount(tables[join_count].db) / 2;
            cost = rows;
        }
        else if (s.type == PLAN_UNIQUE) {
            operation = "INDEX UNIQUE";

            char *index_filename = NULL;
            struct Node *index_node = &s.nodes[0];
            if (
                s.node_count > 0 &&
                (index_node->function & MASK_FUNC_FAMILY) == FUNC_FAM_OPERATOR)
            {
                index_node = &index_node->children[0];
            }

            findIndex(
                NULL,
                tables[join_count].name,
                index_node,
                INDEX_ANY,
                &index_filename);

            if (index_filename != NULL) {
                strcpy(table, basename(index_filename));
                free(index_filename);
            }

            rows = 1;
            cost = log_rows;
        }
        else if (s.type == PLAN_UNIQUE_RANGE) {
            operation = "INDEX UNIQUE RANGE";

            char *index_filename = NULL;
            struct Node *index_node = &s.nodes[0];
            if (
                s.node_count > 0 &&
                (index_node->function & MASK_FUNC_FAMILY) == FUNC_FAM_OPERATOR)
            {
                index_node = &index_node->children[0];
            }

            findIndex(
                NULL,
                tables[join_count].name,
                index_node,
                INDEX_ANY,
                &index_filename);

            if (index_filename != NULL) {
                strcpy(table, basename(index_filename));
                free(index_filename);
            }

            int row_estimate = getRecordCount(tables[join_count].db);
            if (s.node_count > 0) {
                if (s.limit >= 0) {
                    rows = (s.limit < row_estimate) ? s.limit : row_estimate;
                    cost = rows;
                }
                else if (s.nodes[0].function == OPERATOR_EQ) {
                    rows = row_estimate / 1000;
                    cost = log_rows * 2;
                }
                else if (s.nodes[0].function == FUNC_UNKNOWN) {
                    rows = row_estimate;
                    cost = rows;
                }
                else {
                    rows = row_estimate / 2;
                    cost = rows;
                }
            } else {
                rows = row_estimate;
                cost = rows;
            }
        }
        else if (s.type == PLAN_INDEX_RANGE) {
            operation = "INDEX SEEK";

            char *index_filename;
            findIndex(
                NULL,
                tables[join_count].name,
                &s.nodes[0].children[0],
                INDEX_ANY,
                &index_filename
            );

            strcpy(table, basename(index_filename));
            free(index_filename);

            int row_estimate = getRecordCount(tables[join_count].db);
            if (s.node_count > 0) {
                if (s.limit >= 0) {
                    rows = (s.limit < row_estimate) ? s.limit : row_estimate;
                    cost = rows;
                }
                else if (s.nodes[0].function == OPERATOR_EQ) {
                    rows = row_estimate / 1000;
                    cost = log_rows * 2;
                }
                else if (s.nodes[0].function == FUNC_UNKNOWN) {
                    rows = row_estimate;
                    cost = rows;
                }
                else {
                    rows = row_estimate / 2;
                    cost = rows;
                }
            } else {
                rows = row_estimate;
                cost = rows;
            }
        }
        else if (s.type == PLAN_INDEX_SCAN) {
            operation = "INDEX SCAN";

            char *index_filename;
            findIndex(
                NULL,
                tables[join_count].name,
                &s.nodes[0],
                INDEX_ANY,
                &index_filename
            );

            strcpy(table, basename(index_filename));
            free(index_filename);
        }
        else if (s.type == PLAN_COVERING_INDEX_SEEK) {
            operation = "COVERING INDEX SEEK";

            char *index_filename = NULL;
            struct Node *index_node = &s.nodes[0];
            if (
                s.node_count > 0 &&
                (index_node->function & MASK_FUNC_FAMILY) == FUNC_FAM_OPERATOR)
            {
                index_node = &index_node->children[0];
            }

            findIndex(
                NULL,
                tables[join_count].name,
                index_node,
                INDEX_ANY,
                &index_filename
            );

            if (index_filename != NULL) {
                strcpy(table, basename(index_filename));
                free(index_filename);
            }
        }
        else if (s.type == PLAN_SORT) {
            operation = "SORT";
            long new_cost = rows * rows;
            if (cost < new_cost) {
                cost = new_cost;
            }
        }
        else if (s.type == PLAN_REVERSE) {
            operation = "REVERSE";
            if (cost < rows) {
                cost = rows;
            }
        }
        else if (s.type == PLAN_APPEND) {
            operation = "APPEND";
            // Two source lists collapsed; approximate with prior row estimate.
            if (cost < rows) {
                cost = rows;
            }
        }
        else if (s.type == PLAN_SLICE) {
            operation = "SLICE";
            if (s.limit < rows) {
                rows = s.limit;
            }
        }
        else if (s.type == PLAN_GROUP_SORTED) {
            operation = "GROUP SORTED";

            if (s.node_count > 0) {
                rows /= 10;
            } else {
                rows = 1;
            }
        }
        else if (s.type == PLAN_GROUP) {
            operation = "GROUP";

            if (s.node_count > 0) {
                rows /= 10;
            } else {
                rows = 1;
            }
        }
        else if (s.type == PLAN_HAVING) {
            operation = "HAVING";

            if (rows > 1) {
                rows = rows * 8 / 10;
                if (rows < 1) {
                    rows = 1;
                }
            }
        }
        else if (s.type == PLAN_DISTINCT) {
            operation = "DISTINCT";

            if (rows > 1) {
                rows = rows * 8 / 10;
                if (rows < 1) {
                    rows = 1;
                }
            }
        }
        else if (s.type == PLAN_OFFSET) {
            operation = "OFFSET";

            rows -= s.limit;
        }
        else if (s.type == PLAN_SELECT) {
            operation = "SELECT";
        }
        else if (s.type == PLAN_CROSS_JOIN) {
            operation = "CROSS JOIN";

            join_count++;

            struct Table *t = &tables[join_count];

            setTableName(table, t);

            int record_count = getRecordCount(t->db);
            rows *= record_count;
            if (cost < rows) {
                cost = rows;
            }
        }
        else if (s.type == PLAN_CONSTANT_JOIN) {
            operation = "CONSTANT JOIN";

            join_count++;

            struct Table *t = &tables[join_count];

            setTableName(table, t);

            int record_count = getRecordCount(t->db);

            if (s.node_count > 0) {
                if (s.nodes[0].function == OPERATOR_EQ) {
                    rows += record_count / 1000;
                } else {
                    rows += record_count / 10;
                }

                // We might have been too hasty copying predicate name
                if (s.nodes[0].children[0].field.table_id != join_count) {
                    snprintf(
                        predicate,
                        sizeof(predicate),
                        "%s",
                        s.nodes[0].children[1].field.text);
                }
            } else {
                rows += record_count;
            }

            if (cost < rows) {
                cost = rows;
            }
        }
        else if (s.type == PLAN_LOOP_JOIN) {
            operation = "LOOP JOIN";

            join_count++;

            struct Table *t = &tables[join_count];

            setTableName(table, t);

            int record_count = getRecordCount(t->db);

            if (s.node_count > 0) {
                if (s.nodes[0].function == OPERATOR_EQ) {
                    rows *= record_count / 1000;
                } else {
                    rows *= record_count / 10;
                }

                // We might have been too hasty copying predicate name
                if (s.nodes[0].children[0].field.table_id != join_count) {
                    snprintf(
                        predicate,
                        sizeof(predicate),
                        "%s",
                        s.nodes[0].children[1].field.text);
                }
            } else {
                rows *= record_count;
            }

            if (cost < rows) {
                cost = rows;
            }
        }
        else if (s.type == PLAN_UNIQUE_JOIN) {
            operation = "UNIQUE JOIN";

            join_count++;

            struct Table *t = &tables[join_count];

            setTableName(table, t);

            if (cost < rows) {
                cost = rows;
            }
        }
        else if (s.type == PLAN_INDEX_JOIN) {
            operation = "INDEX JOIN";

            join_count++;

            struct Table *t = &tables[join_count];

            setTableName(table, t);

            if (cost < rows) {
                cost = rows;
            }
        }
        else if (s.type == PLAN_DUMMY_ROW) {
            operation = "DUMMY ROW";
            rows = 1;
        }
        else {
            operation = "Unknown OP code";
            sprintf(table, "%d", s.type);
        }

        if (s.type != PLAN_OFFSET && s.limit >= 0) {
            rows = (s.limit < rows) ? s.limit : rows;
        }

        fprintf(
            output,
            "%d,%s,%s,%s,%ld,%ld\n",
            i,
            operation,
            table,
            predicate,
            rows,
            cost
        );
    }

    return 0;
}

static long log_10 (long value) {
    long i = 0;
    while (value > 0) {
        value /= 10;
        i++;
    }
    return i;
}

static void setTableName(char *dest, struct Table *table) {
    char *name = basename(table->name);

    if (strcmp(name, table->alias) == 0) {
        strcpy(dest, name);
    }
    else {
        sprintf(dest, "%s (%s)", name, table->alias);
    }
}