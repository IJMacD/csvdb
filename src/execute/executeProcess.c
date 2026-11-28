#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../structs.h"
#include "../query/result.h"
#include "../sort/sort-quick.h"
#include "../evaluate/evaluate.h"
#include "../fatal.h"

int executeSort (
    struct Table *tables,
    struct PlanStep *step,
    struct ResultSet *result_set
) {
    RowListIndex list_id = popRowList(result_set);

    // debugRowList(getRowList(list_id), 2);

    sortQuick(
        tables,
        step->nodes,
        step->node_count,
        list_id
    );

    // Self-limit: keep the first `limit` rows after ordering (same role as
    // SLICE). Avoids an extra plan step when LIMIT follows ORDER BY.
    if (
        step->limit >= 0 &&
        (unsigned)step->limit < getRowList(list_id)->row_count)
    {
        getRowList(list_id)->row_count = (unsigned)step->limit;
    }

    pushRowList(result_set, list_id);

    // debugRowList(getRowList(list_id), 2);

    return 0;
}

int executeReverse (
    __attribute__((unused)) struct Table *tables,
    struct PlanStep *step,
    struct ResultSet *result_set
) {

    RowListIndex list_id = popRowList(result_set);
    reverseRowList(getRowList(list_id), step->limit);
    pushRowList(result_set, list_id);

    return 0;
}

/**
 * POP 2 row lists, PUSH 1 concatenated list (bag append; no dedup).
 * Used after multi-source IN seeks so SORT/REVERSE see every arm.
 */
int executeAppend (
    __attribute__((unused)) struct Table *tables,
    __attribute__((unused)) struct PlanStep *step,
    struct ResultSet *result_set
) {
    RowListIndex b_id = popRowList(result_set);
    RowListIndex a_id = popRowList(result_set);
    struct RowList *a = getRowList(a_id);
    struct RowList *b = getRowList(b_id);

    if (a->join_count != b->join_count)
    {
        fprintf(
            stderr,
            "APPEND of row lists with different join counts (%u vs %u)\n",
            a->join_count,
            b->join_count);
        exit(-1);
    }

    unsigned int total = a->row_count + b->row_count;
    RowListIndex out_id = createRowList((int)a->join_count, (int)total);
    struct RowList *out = getRowList(out_id);

    for (unsigned int i = 0; i < a->row_count; i++)
    {
        copyResultRow(out, a, (int)i);
    }
    for (unsigned int i = 0; i < b->row_count; i++)
    {
        copyResultRow(out, b, (int)i);
    }

    destroyRowList(a_id);
    destroyRowList(b_id);
    pushRowList(result_set, out_id);

    return 0;
}

/**
 * @brief Group rows which are already sorted in the correct order. Probably
 * about the same speed but this can offer moderate memory usage improvements.
 *
 * @param query
 * @param step
 * @param result_set
 * @return int 0 for success
 */
int executeGroupSorted (
    struct Table *tables,
    struct PlanStep *step,
    struct ResultSet *result_set
) {

    // Important! PLAN_GROUP_SORTED requires rows are already sorted in
    // GROUP BY order

    if (step->node_count > 1) {
        fprintf(
            stderr,
            "Unable to do sorted group by with more than one node.\n"
        );
        csvdb_fatal(-1);
    }

    char values[2][MAX_VALUE_LENGTH] = {0};

    RowListIndex list_id = popRowList(result_set);

    int limit = getRowList(list_id)->row_count;
    if (step->limit > -1 && step->limit < limit) {
        limit = step->limit;
    }

    int count = 0;

    RowListIndex curr_list = -1;

    struct Node *col = &step->nodes[0];

    int join_count = getRowList(list_id)->join_count;
    int row_count = getRowList(list_id)->row_count;

    // debugRowList(getRowList(row_list), 2);

    for (unsigned int i = 0; i < getRowList(list_id)->row_count; i++) {
        char *curr_value = values[i%2];
        char *prev_value = values[(i+1)%2];

        evaluateNode(
            tables,
            list_id,
            i,
            col,
            curr_value,
            MAX_VALUE_LENGTH
        );

        if (strcmp(prev_value, curr_value)) {
            if (count >= limit) {
                break;
            }

            curr_list = createRowList(join_count, row_count - i);
            getRowList(curr_list)->group = 1;
            pushRowList(result_set, curr_list);
            count++;
        }

        copyResultRow(getRowList(curr_list), getRowList(list_id), i);
    }

    destroyRowList(list_id);

    return 0;
}

/**
 * @brief Group items by bucket index lookup
 *
 * @param query
 * @param step
 * @param result_set
 * @return int 0 for success
 */
int executeGroupBucket (
    struct Table *tables,
    struct PlanStep *step,
    struct ResultSet *result_set
) {
    // Aggregate function on entire row set
    if (step->node_count == 0) {
        RowListIndex row_list = popRowList(result_set);
        getRowList(row_list)->group = 1;
        pushRowList(result_set, row_list);
        return 0;
    }

    // Get RowList
    RowListIndex list_id = popRowList(result_set);

    int bucket_count = 0;
    char (*bucket_keys)[MAX_VALUE_LENGTH] = NULL;
    RowListIndex *buckets = NULL;

    // We cannot have a long kept reference to the RowList because
    // more RowLists get allocated in the loop

    int join_count = getRowList(list_id)->join_count;
    int row_count = getRowList(list_id)->row_count;

    // Iterate rows

    for (unsigned int i = 0; i < getRowList(list_id)->row_count; i++) {
        char value[MAX_VALUE_LENGTH] = {0};

        // Evaluate group key
        evaluateNodeList(
            tables,
            list_id,
            i,
            step->nodes,
            step->node_count,
            value,
            MAX_VALUE_LENGTH
        );

        // Find bucket index;
        int bucket_index = -1;
        for (int i = 0; i < bucket_count; i++) {
            if (strcmp(value, bucket_keys[i]) == 0) {
                bucket_index = i;
                break;
            }
        }

        if (bucket_index == -1) {
            // Bucket not found. We need to make a new bucket

            if (bucket_keys == NULL) {
                bucket_keys = malloc(sizeof(*bucket_keys));
                buckets = malloc(sizeof(*buckets));
            }
            else {
                bucket_keys = realloc(
                    bucket_keys,
                    sizeof(*bucket_keys) * (bucket_count + 1)
                );
                buckets = realloc(
                    buckets,
                    sizeof(*buckets) * (bucket_count + 1)
                );

                if (bucket_keys == NULL || buckets == NULL) {
                    fprintf(
                        stderr,
                        "Unable to allocate space for %d buckets.\n",
                        bucket_count + 1
                    );
                    csvdb_fatal(-1);
                }
            }

            strcpy(bucket_keys[bucket_count], value);
            buckets[bucket_count] = createRowList(join_count, row_count - i);

            getRowList(buckets[bucket_count])->group = 1;

            pushRowList(result_set, buckets[bucket_count]);

            bucket_index = bucket_count++;
        }

        copyResultRow(
            getRowList(buckets[bucket_index]),
            getRowList(list_id),
            i
        );
    }

    if (buckets != NULL) {
        free(buckets);
    }

    if (bucket_keys != NULL) {
        free(bucket_keys);
    }

    // Discard any buckets more than the limit
    if (step->limit > -1) {
        while (bucket_count > step->limit) {
            RowListIndex list = popRowList(result_set);
            destroyRowList(list);
            bucket_count--;
        }
    }

    destroyRowList(list_id);

    return 0;
}