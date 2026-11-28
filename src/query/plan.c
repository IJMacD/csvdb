#include <stdlib.h>
#include <string.h>

#include "../structs.h"
#include "./node.h"
#include "./optimise.h"
#include "../functions/util.h"
#include "../db/db.h"
#include "../db/indices.h"
#include "../evaluate/predicates.h"
#include "../evaluate/evaluate.h"
#include "../fatal.h"

static struct PlanStep *addStep(struct Plan *plan, int type);

static struct PlanStep *addStepWithNode(
    struct Plan *plan,
    int type,
    struct Node *node);

static struct PlanStep *addStepWithNodes(
    struct Plan *plan,
    int type,
    struct Node *nodes,
    int node_count);

static struct PlanStep *addStepWithLimit(
    struct Plan *plan,
    int type,
    int limit);

static void addOrderStepsIfRequired(struct Plan *plan, struct Query *q);

static void addJoinStepsIfRequired(struct Plan *plan, struct Query *q);

static void addGroupStepIfRequired(struct Plan *plan, struct Query *query);

static void addHavingStepIfRequired(struct Plan *plan, struct Query *query);

static void addDistinctStepsIfRequired(struct Plan *plan, struct Query *query);

static void addLimitStepIfRequired(struct Plan *plan, struct Query *query);

static int optimiseNodes(
    struct Query *q,
    struct Node *predicates,
    int count);

static int applySortLogic(
    struct Query *q,
    struct Plan *plan,
    int *sorts_needed);

static void checkCoveringIndex(
    struct Query *q,
    struct Plan *plan);

static int haveNonUniqueJoins(struct Plan *plan);

static int queryHasNonUniqueJoins(struct Query *q);

static void addPredicateSource(struct Plan *plan, struct Query *query);

static enum PlanStepType findIndexSource(struct Query *query);

static const char *getNodeFieldName(struct Node *node);

static int index_function_node(struct Query *query);

/**
 * PLAN_INDEX_SCAN on scan_nodes, with first-table predicates that live in the
 * index attached as residual filters on the scan. Predicates that need the
 * base table become PLAN_TABLE_ACCESS_ROWID.
 */
static void addIndexScanWithResiduals(
    struct Plan *plan,
    struct Query *query,
    struct Node *scan_nodes,
    int scan_node_count,
    struct Node *first_table_preds,
    int first_table_pred_count);

/**
 * True when predicate is an IN-style OR of EQ arms on one column that has an
 * index (PK / UNIQUE / regular). Multi-source seeks then beat an ordered
 * index scan that filters every row.
 */
static int isSeekableSameColumnEqOr(
    struct Query *query,
    struct Node *predicate)
{
    if (
        !areChildrenUnique(predicate) ||
        !isSameColumnEqOr(predicate) ||
        predicate->child_count < 1 ||
        predicate->children[0].child_count < 2 ||
        predicate->children[0].children[0].function != FUNC_UNITY)
    {
        return 0;
    }

    struct Node index_node = predicate->children[0].children[0];
    int dot = str_find_index(index_node.field.text, '.');
    if (dot >= 0)
    {
        strcpy(
            index_node.field.text,
            predicate->children[0].children[0].field.text + dot + 1);
    }

    return findIndex(
               NULL,
               query->tables[0].name,
               &index_node,
               INDEX_ANY,
               NULL) != INDEX_NONE;
}

/** Count source steps that each push their own row list. */
static int countPlanSourceSteps(struct Plan *plan)
{
    int n = 0;
    for (int i = 0; i < plan->step_count; i++)
    {
        enum PlanStepType t = plan->steps[i].type;
        if (
            t == PLAN_TABLE_ACCESS_FULL ||
            t == PLAN_TABLE_SCAN ||
            t == PLAN_PK ||
            t == PLAN_PK_RANGE ||
            t == PLAN_UNIQUE ||
            t == PLAN_UNIQUE_RANGE ||
            t == PLAN_INDEX_RANGE ||
            t == PLAN_INDEX_SCAN ||
            t == PLAN_COVERING_INDEX_SEEK ||
            t == PLAN_DUMMY_ROW)
        {
            n++;
        }
    }
    return n;
}

int makePlan(struct Query *q, struct Plan *plan)
{
    plan->step_count = 0;

    // Do we have any never predicates?
    int predicates_any_never = 0;
    for (int i = 0; i < q->predicate_count; i++)
    {
        if (q->predicate_nodes[i].function == OPERATOR_NEVER)
        {
            predicates_any_never = 1;
            break;
        }
    }

    // If there's a NEVER predicate then we have 0 rows.
    // Whole-set aggregates (COUNT/SUM/…) still need an empty input + GROUP so
    // they emit one row (e.g. COUNT(*) = 0) rather than an empty result.
    if (predicates_any_never)
    {
        if ((q->flags & FLAG_GROUP) && q->group_count == 0 && q->table_count > 0)
        {
            addStepWithLimit(plan, PLAN_TABLE_SCAN, 0);
            addStep(plan, PLAN_GROUP);
        }

        addStepWithNodes(plan, PLAN_SELECT, q->column_nodes, q->column_count);

        return plan->step_count;
    }

    // If there're no columns then there's absolutely nothing to do
    if (q->column_count == 0)
    {
        return 0;
    }

    // If there's no table specified then it must be a
    // single-row-all-constant query
    if (q->table_count == 0)
    {
        addStep(plan, PLAN_DUMMY_ROW);

        addStepWithNodes(plan, PLAN_SELECT, q->column_nodes, q->column_count);

        return plan->step_count;
    }

    int have_predicates = havePredicates(q);
    int have_group_by = q->group_count > 0;
    int have_grouping = have_group_by || (q->flags & FLAG_GROUP);

    if (have_predicates)
    {
        addPredicateSource(plan, q);
    }
    else if (
        // We need at least one ORDER BY node,
        q->order_count >= 1
        // it needs to be on a UNITY function,
        && q->order_nodes[0].function == FUNC_UNITY
        // without grouping
        && !have_grouping)
    {
        // Before we do a full table scan... we have one more opportunity to use
        // an index to save a sort later, see if we can use an index for
        // ordering now.

        struct Table *table = &q->tables[0];

        struct DB index_db;

        enum IndexSearchType index_type = findIndex(
            &index_db,
            table->name,
            &q->order_nodes[0],
            INDEX_ANY,
            NULL);

        // If the first ORDER BY node is a unique index then we can make use of
        // it here if we're sure that each row on the first table can only
        // result in exactly one row in the output.
        // Joins are not in the plan yet — inspect the query, not the empty plan.
        if (index_type == INDEX_UNIQUE && queryHasNonUniqueJoins(q) == 0)
        {
            addStepWithNode(plan, PLAN_UNIQUE_RANGE, &q->order_nodes[0]);
        }
        else if (index_type != INDEX_NONE)
        {
            // We have found an index. Now check how many fields from the index are usable.

            enum Order primary_sort_dir = q->order_nodes[0].alias[0];

            // The first field is already fixed
            int i = 1;
            for (; i < q->order_count; i++)
            {
                int index = getFieldIndex(&index_db, nodeGetFieldName(&q->order_nodes[i]));

                if (index != i)
                {
                    // fields in the ORDER BY clause need to match the index exactly
                    break;
                }

                // To use the index all ORDER BY nodes need to be the same direction
                enum Order sort_dir = q->order_nodes[i].alias[0];
                if (sort_dir != primary_sort_dir)
                {
                    // We can't use the index
                    break;
                }
            }

            // Nearly sorted sorts are *really* expensive, if the sort can't be
            // completely covered by the index it probably isn't worth it.
            if (index_type != INDEX_NONE && q->order_count == i)
            {
                addStepWithNodes(plan, PLAN_INDEX_SCAN, q->order_nodes, i);
            }
            else
            {
                addStep(plan, PLAN_TABLE_SCAN);
            }
        }
        else
        {
            addStep(plan, PLAN_TABLE_SCAN);
        }

        addJoinStepsIfRequired(plan, q);

        addOrderStepsIfRequired(plan, q);
    }
    else if (
        have_group_by && q->group_nodes[0].function == FUNC_UNITY)
    {
        // Before we do a full table scan... we have one more opportunity to use
        // an index to save a sort later, see if we can use an index for
        // grouping now.

        struct Table *table = &q->tables[0];
        if (findIndex(
                NULL,
                table->name,
                &q->group_nodes[0],
                INDEX_ANY,
                NULL))
        {

            addStepWithNode(plan, PLAN_INDEX_SCAN, &q->group_nodes[0]);

            addJoinStepsIfRequired(plan, q);

            // Do not push LIMIT onto the scan/join: LIMIT applies to groups,
            // and addGroupStepIfRequired will attach it to the GROUP step.
        }
        else
        {
            addStep(plan, PLAN_TABLE_SCAN);

            addJoinStepsIfRequired(plan, q);
        }
    }
    else
    {
        addStep(plan, PLAN_TABLE_SCAN);

        addJoinStepsIfRequired(plan, q);

        addOrderStepsIfRequired(plan, q);
    }

    addGroupStepIfRequired(plan, q);

    addHavingStepIfRequired(plan, q);

    addDistinctStepsIfRequired(plan, q);

    addLimitStepIfRequired(plan, q);

    if (q->offset_value > 0)
    {
        addStepWithLimit(plan, PLAN_OFFSET, q->offset_value);
    }

    checkCoveringIndex(q, plan);

    addStepWithNodes(plan, PLAN_SELECT, q->column_nodes, q->column_count);

    return plan->step_count;
}

static void addPredicateSource(struct Plan *plan, struct Query *query)
{
    int have_order_by = query->order_count > 0;
    int have_group_by = query->group_count > 0;
    int have_grouping = have_group_by || (query->flags & FLAG_GROUP);

    // Try to find a predicate on the first table
    int predicatesOnFirstTable = optimiseNodes(
        query,
        query->predicate_nodes,
        query->predicate_count);

    // First table
    struct Table *table = &query->tables[0];

    // Check for INDEX() or UNIQUE()
    int index_fn_node = index_function_node(query);
    if (index_fn_node >= 0)
    {
        if (query->table_count > 1)
        {
            fprintf(stderr, "INDEX() not supported with more than one table\n");
            csvdb_fatal(-1);
        }

        struct Node *predicate = &query->predicate_nodes[index_fn_node];
        struct Node *left = &predicate->children[0];

        enum PlanStepType step_type = predicate->function == OPERATOR_EQ ? (left->function == FUNC_UNIQUE ? PLAN_UNIQUE : PLAN_INDEX_RANGE) : (left->function == FUNC_UNIQUE ? PLAN_UNIQUE_RANGE : PLAN_INDEX_RANGE);

        addStepWithNode(plan, step_type, predicate);

        // Remaining WHERE predicates still need to be applied
        if (query->predicate_count > 1)
        {
            addStepWithNodes(
                plan,
                PLAN_TABLE_ACCESS_ROWID,
                query->predicate_nodes + 1,
                query->predicate_count - 1);
        }

        addOrderStepsIfRequired(plan, query);

        return;
    }

    // First predicate
    struct Node *p = &query->predicate_nodes[0];
    enum Function op = p->function;

    struct Node *left = &p->children[0];
    struct Field *field_left = (struct Field *)left;

    if (predicatesOnFirstTable == 0)
    {
        // None of the predicates are on the first table, we'll need to do full
        // table scan

        addStep(plan, PLAN_TABLE_SCAN);

        addJoinStepsIfRequired(plan, query);

        addStepWithNodes(
            plan,
            PLAN_TABLE_ACCESS_ROWID,
            query->predicate_nodes,
            query->predicate_count);

        addOrderStepsIfRequired(plan, query);

        return;
    }

    enum PlanStepType step_type = 0;

    int skip_index = 0;

    // We know that CALENDAR can perform super efficient full table
    // scans with predicates.
    // Currently Index access can only use a single predicate at a
    // time which makes CALENDAR access much slower than it needs to
    // be.
    // In the future with real index ranges this special case could
    // probably be removed.
    if (
        predicatesOnFirstTable > 1 &&
        (table->db->vfs == VFS_CALENDAR || table->db->vfs == VFS_EPHEMERIS)
    )
    {
        struct Node *p2 = &query->predicate_nodes[1];
        struct Field *p2_field_left = (struct Field *)&p2->children[0];

        if (strcmp(field_left->text, p2_field_left->text) == 0)
        {
            skip_index = 1;
        }
    }

    if (skip_index == 0)
    {
        step_type = findIndexSource(query);
    }

    // If plan_type is set, that means we have an index
    if (step_type)
    {
        int consumed = 1;

        // BETWEEN / range pair: GE/GT + LE/LT on the same column → dual-bound
        // seek so the upper bound is not left as a residual filter.
        if (
            query->predicate_count >= 2 &&
            (step_type == PLAN_INDEX_RANGE ||
             step_type == PLAN_UNIQUE_RANGE ||
             step_type == PLAN_PK_RANGE))
        {
            struct Node *a = &query->predicate_nodes[0];
            struct Node *b = &query->predicate_nodes[1];
            int a_lo = a->function == OPERATOR_GE || a->function == OPERATOR_GT;
            int a_hi = a->function == OPERATOR_LE || a->function == OPERATOR_LT;
            int b_lo = b->function == OPERATOR_GE || b->function == OPERATOR_GT;
            int b_hi = b->function == OPERATOR_LE || b->function == OPERATOR_LT;

            if (
                a->child_count >= 2 && b->child_count >= 2 &&
                a->children[0].function == b->children[0].function &&
                a->children[0].field.table_id == b->children[0].field.table_id &&
                a->children[0].field.index == b->children[0].field.index &&
                ((a_lo && b_hi) || (a_hi && b_lo)))
            {
                consumed = 2;
            }
        }

        // Residuals whose columns live in the index file can be applied during
        // the index walk (avoids ACCESS BY ROWID against the base table).
        int can_index_filter =
            step_type == PLAN_INDEX_RANGE ||
            step_type == PLAN_UNIQUE ||
            step_type == PLAN_UNIQUE_RANGE;

        struct DB index_db = {0};
        int have_index_db = 0;

        if (can_index_filter)
        {
            struct Node index_node = query->predicate_nodes[0].children[0];
            int dot_index = str_find_index(index_node.field.text, '.');
            if (dot_index >= 0)
            {
                strcpy(
                    index_node.field.text,
                    index_node.field.text + dot_index + 1);
            }

            if (
                findIndex(
                    &index_db,
                    table->name,
                    &index_node,
                    INDEX_ANY,
                    NULL) != INDEX_NONE)
            {
                have_index_db = 1;
            }
        }

        int index_node_count = consumed;
        int table_filter_count = 0;
        // Combined seek + index-filter nodes for the index step
        struct Node *index_step_nodes = malloc(
            sizeof(*index_step_nodes) * query->predicate_count);
        struct Node *table_filter_nodes = malloc(
            sizeof(*table_filter_nodes) * query->predicate_count);

        for (int i = 0; i < consumed; i++)
        {
            index_step_nodes[i] = query->predicate_nodes[i];
        }

        for (int i = consumed; i < query->predicate_count; i++)
        {
            if (
                have_index_db &&
                predicateSatisfiableFromIndex(
                    &index_db, &query->predicate_nodes[i]))
            {
                index_step_nodes[index_node_count++] =
                    query->predicate_nodes[i];
            }
            else
            {
                table_filter_nodes[table_filter_count++] =
                    query->predicate_nodes[i];
            }
        }

        addStepWithNodes(plan, step_type, index_step_nodes, index_node_count);

        free(index_step_nodes);

        if (have_index_db)
        {
            closeDB(&index_db);
        }

        addJoinStepsIfRequired(plan, query);

        if (table_filter_count > 0)
        {
            addStepWithNodes(
                plan,
                PLAN_TABLE_ACCESS_ROWID,
                table_filter_nodes,
                table_filter_count);
        }

        free(table_filter_nodes);

        if (step_type == PLAN_PK || step_type == PLAN_UNIQUE)
        {
            // Reverse is never required if the plan is PLAN_PK or
            // PLAN_UNIQUE.
        }
        else if (have_grouping)
        {
            // Reverse is not required if we're grouping.
        }
        else if (have_order_by)
        {
            // Follow our own logic to add an order step
            // We can avoid it if we're just going to sort on the same
            // column we've just scanned.
            if (
                (query->order_count == 1) && query->order_nodes[0].function == FUNC_UNITY && strcmp(field_left->text, query->order_nodes[0].field.text) == 0)
            {

                // So a sort is not necessary but we might still need to
                // reverse
                if (query->order_nodes[0].alias[0] == ORDER_DESC)
                {
                    addStep(plan, PLAN_REVERSE);
                }
            }
            else
            {
                addOrderStepsIfRequired(plan, query);
            }
        }

        return;
    }

    // Before we do a full table scan... we have one more opportunity to
    // use an index to save a sort later, see if we can use an index for
    // ordering now.
    //
    // Skip for seekable IN-style OR (same-column unique EQ arms): an ordered
    // index scan + residual OR filter walks the whole table (e.g. CALENDAR
    // ~10M rows). Multi-source unique seeks + APPEND + SORT is far cheaper.
    if (
        skip_index == 0 && query->order_count == 1
        // If we're selecting a lot of rows this optimisation is
        // probably worth it. If we have an EQ operator then it's
        // probably cheaper to filter first.
        //
        // Tested with `WHERE score = 42 ORDER BY name`
        // example times:
        //  Index, then filter:     real    0m3.012s
        //  Filter, then sort:      real    0m1.637s
        // Prefer filter-then-sort for selective EQ without a small LIMIT
        // (full index scan then filter is usually worse). With a tiny LIMIT,
        // an ordered index scan can win if matches are dense in index order.
        && (op != OPERATOR_EQ ||
            (query->limit_value >= 0 && query->limit_value <= 5)) &&
        !(op == OPERATOR_OR &&
          isSeekableSameColumnEqOr(query, &query->predicate_nodes[0])) &&
        query->order_nodes[0].function == FUNC_UNITY &&
        findIndex(NULL, table->name, &query->order_nodes[0], INDEX_ANY, NULL))
    {
        addIndexScanWithResiduals(
            plan,
            query,
            &query->order_nodes[0],
            1,
            query->predicate_nodes,
            predicatesOnFirstTable);

        addJoinStepsIfRequired(plan, query);

        // Add step for remaining predicates filter
        if (query->predicate_count > predicatesOnFirstTable)
        {
            addStepWithNodes(
                plan,
                PLAN_TABLE_ACCESS_ROWID,
                query->predicate_nodes + predicatesOnFirstTable,
                query->predicate_count - predicatesOnFirstTable);
        }

        if (
            query->order_nodes[0].alias[0] == ORDER_DESC && !have_grouping)
        {
            addStep(plan, PLAN_REVERSE);
        }

        return;
    }

    if (
        skip_index == 0 && have_group_by && query->group_nodes[0].function == FUNC_UNITY)
    {
        // Before we do a full table scan... we have one more
        // opportunity to use an index to save a sort later, see if we
        // can use an index for ordering now
        struct Table *table = &query->tables[0];
        if (findIndex(
                NULL,
                table->name,
                &query->group_nodes[0],
                INDEX_ANY,
                NULL))
        {
            addIndexScanWithResiduals(
                plan,
                query,
                &query->group_nodes[0],
                1,
                query->predicate_nodes,
                predicatesOnFirstTable);

            addJoinStepsIfRequired(plan, query);

            if (query->predicate_count > predicatesOnFirstTable)
            {
                // Add the rest of the predicates after the join
                addStepWithNodes(
                    plan,
                    PLAN_TABLE_ACCESS_ROWID,
                    query->predicate_nodes + predicatesOnFirstTable,
                    query->predicate_count - predicatesOnFirstTable);
            }

            // Do not push LIMIT onto the scan/join/filter: LIMIT applies to
            // groups via addGroupStepIfRequired.
        }
        else
        {
            addStepWithNodes(
                plan,
                PLAN_TABLE_ACCESS_FULL,
                query->predicate_nodes,
                predicatesOnFirstTable);

            addJoinStepsIfRequired(plan, query);

            if (query->predicate_count > predicatesOnFirstTable)
            {
                // Add the rest of the predicates after the join
                addStepWithNodes(
                    plan,
                    PLAN_TABLE_ACCESS_ROWID,
                    query->predicate_nodes + predicatesOnFirstTable,
                    query->predicate_count - predicatesOnFirstTable);
            }
        }

        return;
    }

    /********************
     * TABLE ACCESS FULL
     ********************/
    if (query->table_count > 1)
    {

        // First predicates are from first table
        addStepWithNodes(
            plan,
            PLAN_TABLE_ACCESS_FULL,
            query->predicate_nodes,
            predicatesOnFirstTable);

        // The join
        addJoinStepsIfRequired(plan, query);

        if (query->predicate_count > predicatesOnFirstTable)
        {
            // Add the rest of the predicates after the join
            addStepWithNodes(
                plan,
                PLAN_TABLE_ACCESS_ROWID,
                query->predicate_nodes + predicatesOnFirstTable,
                query->predicate_count - predicatesOnFirstTable);
        }

        addOrderStepsIfRequired(plan, query);
    }
    /* table_count == 1 */
    // Special case if the only predicate is an OR of unique same-column EQ
    // arms (as produced by IN (...)). Multiple SOURCE steps each push their
    // own row list; SORT/REVERSE/SLICE only operate on the top list, so with
    // ORDER BY or LIMIT/OFFSET we APPEND those lists first. Without an index
    // on the IN column, prefer a single filter (+ SORT) instead of N full
    // scans. Cross-column or non-EQ OR must use a single filter — multi-source
    // would duplicate rows that match more than one arm.
    else if (
        query->predicate_count == 1 &&
        query->predicate_nodes[0].function == OPERATOR_OR &&
        areChildrenUnique(&query->predicate_nodes[0]) &&
        isSameColumnEqOr(&query->predicate_nodes[0]) &&
        (!have_order_by ||
         isSeekableSameColumnEqOr(query, &query->predicate_nodes[0])) &&
        // UNIQUE × N + APPEND × (N-1) + SORT/SLICE/SELECT must fit the plan.
        plan->step_count +
                query->predicate_nodes[0].child_count * 2 + 3 <
            MAX_PLAN_STEPS)
    {
        struct Node *or_children = query->predicate_nodes[0].children;
        struct Table *table0 = &query->tables[0];
        int arm_count = query->predicate_nodes[0].child_count;
        int need_single_list =
            have_order_by ||
            query->limit_value >= 0 ||
            query->offset_value > 0;

        for (int i = 0; i < arm_count; i++)
        {
            struct Node *child = &or_children[i];
            enum PlanStepType child_step = PLAN_TABLE_ACCESS_FULL;

            // Same-column EQ on an indexed column → index seek per OR arm
            if (
                child->function == OPERATOR_EQ &&
                child->child_count >= 2 &&
                child->children[0].function == FUNC_UNITY)
            {
                struct Node index_node = child->children[0];
                int dot = str_find_index(index_node.field.text, '.');
                if (dot >= 0)
                {
                    strcpy(
                        index_node.field.text,
                        child->children[0].field.text + dot + 1);
                }

                enum IndexSearchType idx = findIndex(
                    NULL,
                    table0->name,
                    &index_node,
                    INDEX_ANY,
                    NULL);

                if (idx == INDEX_PRIMARY)
                {
                    child_step = PLAN_PK;
                }
                else if (idx == INDEX_UNIQUE)
                {
                    child_step = PLAN_UNIQUE;
                }
                else if (idx == INDEX_REGULAR)
                {
                    child_step = PLAN_INDEX_RANGE;
                }
            }

            addStepWithNode(plan, child_step, child);
        }

        if (need_single_list)
        {
            // Collapse N source lists into one before SORT/REVERSE/SLICE.
            for (int i = 1; i < arm_count; i++)
            {
                addStep(plan, PLAN_APPEND);
            }
            if (have_order_by)
            {
                addOrderStepsIfRequired(plan, query);
            }
        }
    }
    /* table_count == 1 */
    else
    {

        // Only one table so add all predicates together
        addStepWithNodes(
            plan,
            PLAN_TABLE_ACCESS_FULL,
            query->predicate_nodes,
            query->predicate_count);

        addOrderStepsIfRequired(plan, query);
    }
}

static enum PlanStepType findIndexSource(struct Query *query)
{
    // First predicate
    struct Node *p = &query->predicate_nodes[0];
    enum Function op = p->function;

    struct Node *left = &p->children[0];
    struct Field *field_left = (struct Field *)left;
    struct Field *field_right = (struct Field *)&p->children[1];

    size_t len = strlen(field_right->text);

    if (field_left->index == FIELD_ROW_INDEX)
    {
        // SEQUENCE/CALENDAR bound multi-predicate and open-ended ranges in
        // fullTableAccess. PLAN_TABLE_SCAN only handles a single EQ/LT/LE.
        enum VFSType vfs = query->tables[0].db->vfs;
        if (
            vfs == VFS_SEQUENCE ||
            vfs == VFS_CALENDAR ||
            vfs == VFS_EPHEMERIS
        )
        {
            if (
                query->predicate_count == 1 &&
                (op == OPERATOR_EQ ||
                 op == OPERATOR_LT ||
                 op == OPERATOR_LE))
            {
                return PLAN_TABLE_SCAN;
            }
            return 0;
        }
        return PLAN_TABLE_SCAN;
    }

    // LIKE can only use index if '%' is at the end.
    // Guard empty pattern: text[len - 1] would under-read when len == 0.
    if (op == OPERATOR_LIKE && (len == 0 || field_right->text[len - 1] != '%'))
    {
        // Unable to use index
        return 0;
    }

    if (left->function == FUNC_PK)
    {
        if (op == OPERATOR_EQ)
        {
            return PLAN_PK;
        }

        // Prefix LIKE on PK: regular indexes handle this via INDEX_RANGE;
        // CALENDAR/SEQUENCE primary indexes don't implement LIKE ranges.
        if (op == OPERATOR_LIKE)
        {
            return 0;
        }

        return PLAN_PK_RANGE;
    }

    // Can only do indexes on bare columns for now
    if (left->function != FUNC_UNITY)
    {
        return 0;
    }

    /*******************
     * INDEX SCAN
     *******************/
    // First table
    struct Table *table = &query->tables[0];

    // findIndex matches on field text; strip a table qualifier for the lookup
    // only — never mutate the live predicate (breaks later qualified uses).
    struct Node index_node = *left;
    int dot_index = str_find_index(field_left->text, '.');
    if (dot_index >= 0)
    {
        strcpy(index_node.field.text, field_left->text + dot_index + 1);
    }

    // Try to find any index
    enum IndexSearchType find_result = findIndex(
        NULL,
        table->name,
        &index_node,
        INDEX_ANY,
        NULL);

    if (find_result == INDEX_NONE)
    {
        return 0;
    }

    if (find_result == INDEX_PRIMARY)
    {
        if (op == OPERATOR_EQ)
        {
            return PLAN_PK;
        }

        if (op == OPERATOR_LIKE)
        {
            return 0;
        }

        return PLAN_PK_RANGE;
    }

    // LIKE makes any INDEX automatically non-unique
    if (
        find_result == INDEX_UNIQUE && op != OPERATOR_LIKE)
    {
        if (op == OPERATOR_EQ)
        {
            return PLAN_UNIQUE;
        }

        return PLAN_UNIQUE_RANGE;
    }

    // INDEX RANGE can handle LIKE
    return PLAN_INDEX_RANGE;
}

void destroyPlan(struct Plan *plan)
{
    for (int i = 0; i < plan->step_count; i++)
    {
        if (plan->steps[i].nodes != NULL)
        {
            for (int j = 0; j < plan->steps[i].node_count; j++)
            {
                freeNode(&plan->steps[i].nodes[j]);
            }
            free(plan->steps[i].nodes);
            plan->steps[i].nodes = NULL;
        }
    }
}

static struct PlanStep *addStep(struct Plan *plan, int type)
{
    if (plan->step_count >= MAX_PLAN_STEPS)
    {
        fprintf(stderr, "Cannot have more than %d steps\n", MAX_PLAN_STEPS);
        csvdb_fatal(-1);
    }

    int i = plan->step_count;

    plan->steps[i].node_count = 0;
    plan->steps[i].nodes = NULL;
    plan->steps[i].type = type;
    plan->steps[i].limit = -1;

    plan->step_count++;

    return &plan->steps[i];
}

/**
 * @brief
 *
 * @param plan
 * @param type
 * @param node addStep() will malloc a copy of this node
 * @return struct PlanStep*
 */
static struct PlanStep *addStepWithNode(
    struct Plan *plan,
    int type,
    struct Node *node)
{
    return addStepWithNodes(plan, type, node, 1);
}

/**
 * @brief
 *
 * @param plan
 * @param type
 * @param nodes deep-copied into the step so later flipPredicate / text
 *              mutations on the query AST cannot affect planned steps
 * @param node_count
 * @return struct PlanStep*
 */
static struct PlanStep *addStepWithNodes(
    struct Plan *plan,
    int type,
    struct Node *nodes,
    int node_count)
{
    if (plan->step_count >= MAX_PLAN_STEPS)
    {
        fprintf(stderr, "Cannot have more than %d steps\n", MAX_PLAN_STEPS);
        csvdb_fatal(-1);
    }

    struct Node *ps = malloc(sizeof(*ps) * node_count);
    for (int n = 0; n < node_count; n++)
    {
        // copyNodeTree skips alias (see node.c); plan steps need it for
        // ORDER BY direction and SELECT display names.
        clearNode(&ps[n]);
        copyNodeTree(&ps[n], &nodes[n]);
        memcpy(ps[n].alias, nodes[n].alias, sizeof(ps[n].alias));
    }

    int i = plan->step_count;

    plan->steps[i].node_count = node_count;
    plan->steps[i].nodes = ps;
    plan->steps[i].type = type;
    plan->steps[i].limit = -1;

    plan->step_count++;

    return &plan->steps[i];
}

static struct PlanStep *addStepWithLimit(struct Plan *plan, int type, int limit)
{
    if (plan->step_count >= MAX_PLAN_STEPS)
    {
        fprintf(stderr, "Cannot have more than %d steps\n", MAX_PLAN_STEPS);
        csvdb_fatal(-1);
    }

    int i = plan->step_count;

    plan->steps[i].node_count = 0;
    plan->steps[i].nodes = NULL;
    plan->steps[i].type = type;
    plan->steps[i].limit = limit;

    plan->step_count++;

    return &plan->steps[i];
}

/**
 * Will not necessarily add order step.
 * Will check if it's necessary
 */
static void addOrderStepsIfRequired(struct Plan *plan, struct Query *q)
{
    // Check if there's an order by clause
    if (q->order_count == 0)
    {
        return;
    }

    if (q->flags & FLAG_GROUP)
    {
        return;
    }

    // DISTINCT / DISTINCT ON manage their own sort order (see
    // addDistinctStepsIfRequired). Early ORDER BY would fight uniqueness.
    if (q->flags & FLAG_DISTINCT)
    {
        return;
    }

    // indices of sort columns required
    int sorts_needed[10] = {0};

    int sorts_added = applySortLogic(q, plan, sorts_needed);

    if (sorts_added == 0)
    {
        return;
    }

    // We might just need a REVERSE
    if (sorts_added < 0)
    {
        addStep(plan, PLAN_REVERSE);
        return;
    }

    struct Node *tmp_node_list = malloc(
        sizeof(*tmp_node_list) * (size_t)sorts_added);

    for (int i = 0; i < sorts_added; i++)
    {
        int idx = sorts_needed[i];

        memcpy(
            &tmp_node_list[i],
            &q->order_nodes[idx],
            sizeof(*tmp_node_list));
    }

    addStepWithNodes(plan, PLAN_SORT, tmp_node_list, sorts_added);

    free(tmp_node_list);
}

static void addJoinStepsIfRequired(struct Plan *plan, struct Query *q)
{
    /*******************
     * JOIN
     *******************/
    for (int i = 1; i < q->table_count; i++)
    {
        struct Table *table = q->tables + i;
        struct Node *join = &table->join;

        enum Function op = join->function;

        if (op == OPERATOR_ALWAYS)
        {
            addStep(plan, PLAN_CROSS_JOIN);
        }
        else if (op == OPERATOR_NEVER)
        {
            // Just like predicates any NEVER — no join rows.
            // Leave an empty first-table scan so whole-set aggregates can still
            // produce COUNT(*)=0 via PLAN_GROUP later in makePlan.
            plan->step_count = 0;
            addStepWithLimit(plan, PLAN_TABLE_SCAN, 0);

            // We're done joining
            return;
        }
        else
        {
            int tableMap = getTableBitMap(join);
            int tableBit = 1 << i;

            // AND/OR bags are not binary comparisons — do not seek indexes or
            // flipPredicate on their children. LOOP/CONSTANT join evaluate the
            // whole tree (including nested OR from parseNodeList).
            if (op == OPERATOR_OR || op == OPERATOR_AND)
            {
                if (tableMap == tableBit)
                {
                    addStepWithNode(plan, PLAN_CONSTANT_JOIN, join);
                }
                else if (tableMap & tableBit)
                {
                    addStepWithNode(plan, PLAN_LOOP_JOIN, join);
                }
                else if (tableMap < tableBit)
                {
                    addStepWithNode(plan, PLAN_TABLE_ACCESS_ROWID, join);
                    addStep(plan, PLAN_CROSS_JOIN);
                }
                else
                {
                    fprintf(
                        stderr,
                        "Cannot join on a table we haven't got to yet. Table: "
                        "%d TableBitMap: %X\n",
                        i,
                        tableMap);
                    csvdb_fatal(-1);
                }
            }
            else if (tableMap == tableBit)
            {
                // the join predicate depends ONLY on this table
                addStepWithNode(plan, PLAN_CONSTANT_JOIN, join);
            }
            else if (tableMap & tableBit)
            {
                // the join predicate depends on this table and others

                // Try to find index on left
                enum IndexSearchType index_result = findIndex(
                    NULL,
                    table->name,
                    &join->children[0],
                    INDEX_ANY,
                    NULL);

                // Try to find Index on right
                if (index_result == INDEX_NONE)
                {
                    index_result = findIndex(
                        NULL,
                        table->name,
                        &join->children[1],
                        INDEX_ANY,
                        NULL);

                    if (index_result != INDEX_NONE)
                    {
                        flipPredicate(join);
                    }
                }

                if (index_result != INDEX_NONE)
                {
                    // We found an index (should be on left now)

                    if (op == OPERATOR_EQ && (index_result == INDEX_UNIQUE ||
                                              index_result == INDEX_PRIMARY))
                    {
                        addStepWithNode(plan, PLAN_UNIQUE_JOIN, join);
                    }
                    else
                    {
                        addStepWithNode(plan, PLAN_INDEX_JOIN, join);
                    }
                }
                else
                {
                    // No index, just O(NxM) loop both entire tables

                    // Loop step requires this table to be on left
                    if ((getTableBitMap(&join->children[0]) & tableBit) == 0)
                    {
                        flipPredicate(join);
                    }

                    addStepWithNode(plan, PLAN_LOOP_JOIN, join);
                }
            }
            else if (tableMap < tableBit)
            {
                // the join predicate is constant with respect to this table
                // it may even be completely constant

                // Don't know why the predicate was specified as a join
                // predicate but we can just filter by it anyway first
                addStepWithNode(plan, PLAN_TABLE_ACCESS_ROWID, join);

                // Then just do the join
                addStep(plan, PLAN_CROSS_JOIN);
            }
            else
            {
                // the predicate depends on tables which we haven't joined yet
                // bad!!
                fprintf(
                    stderr,
                    "Cannot join on a table we haven't got to yet. Table: %d "
                    "TableBitMap: %X\n",
                    i,
                    tableMap);
                csvdb_fatal(-1);
            }
        }
    }
}

static void addGroupStepIfRequired(struct Plan *plan, struct Query *q)
{

    /*******************
     * Grouping
     *******************/

    // HAVING / DISTINCT can remove groups, so LIMIT must not be pushed onto
    // the GROUP step when either is present.
    int push_limit = q->limit_value >= 0 &&
                     q->having_count == 0 &&
                     !(q->flags & FLAG_DISTINCT);

    // Aggregate function on all rows, single row output
    if (q->flags & FLAG_GROUP && q->group_count == 0)
    {
        struct PlanStep *prev = addStep(plan, PLAN_GROUP);

        if (push_limit)
        {
            prev->limit = q->offset_value + q->limit_value;
        }

        return;
    }

    if (q->flags & FLAG_GROUP && q->group_count > 0)
    {
        struct Node *group_node = &q->group_nodes[0];

        // Check if we can use sorted grouping first
        struct PlanStep *first_step = &plan->steps[0];
        if (
            first_step->type == PLAN_INDEX_RANGE || first_step->type == PLAN_INDEX_SCAN)
        {
            struct Node *first_node = &first_step->nodes[0];

            if (areNodesEqual(first_node, group_node))
            {
                struct PlanStep *prev = addStepWithNode(
                    plan,
                    PLAN_GROUP_SORTED,
                    group_node);

                if (push_limit)
                {
                    prev->limit = q->offset_value + q->limit_value;
                }

                return;
            }
        }

        struct PlanStep *prev = addStepWithNode(plan, PLAN_GROUP, group_node);

        if (push_limit)
        {
            prev->limit = q->offset_value + q->limit_value;
        }
    }
}

static void addHavingStepIfRequired(struct Plan *plan, struct Query *q)
{
    if (q->having_count <= 0)
    {
        return;
    }

    addStepWithNodes(plan, PLAN_HAVING, q->having_nodes, q->having_count);
}

/**
 * DISTINCT: sort by all SELECT columns, collapse equals, then optional ORDER BY.
 * DISTINCT ON: sort by ORDER BY (or ON keys), keep first row per ON peer group.
 */
static void addDistinctStepsIfRequired(struct Plan *plan, struct Query *q)
{
    if (!(q->flags & FLAG_DISTINCT))
    {
        return;
    }

    if (q->flags & FLAG_GROUP)
    {
        fprintf(
            stderr,
            "DISTINCT is not supported together with GROUP BY / aggregates\n");
        csvdb_fatal(-1);
    }

    if (q->flags & FLAG_DISTINCT_ON)
    {
        // Prefer ORDER BY for the sort (Postgres: must start with ON keys).
        // Fall back to the ON expressions alone.
        if (q->order_count > 0)
        {
            addStepWithNodes(plan, PLAN_SORT, q->order_nodes, q->order_count);
        }
        else
        {
            addStepWithNodes(
                plan,
                PLAN_SORT,
                q->distinct_nodes,
                q->distinct_count);
        }

        addStepWithNodes(
            plan,
            PLAN_DISTINCT,
            q->distinct_nodes,
            q->distinct_count);
        return;
    }

    // SELECT DISTINCT: uniqueness on the full projection
    if (q->column_count > 0)
    {
        addStepWithNodes(plan, PLAN_SORT, q->column_nodes, q->column_count);
        addStepWithNodes(plan, PLAN_DISTINCT, q->column_nodes, q->column_count);
    }

    // Presentation ORDER BY after unique (may differ from uniqueness keys)
    if (q->order_count > 0)
    {
        // Temporarily clear FLAG_DISTINCT so addOrderStepsIfRequired runs
        enum QueryFlag saved = q->flags;
        q->flags = (enum QueryFlag)(q->flags & ~FLAG_DISTINCT);
        addOrderStepsIfRequired(plan, q);
        q->flags = saved;
    }
}

static void addLimitStepIfRequired(struct Plan *plan, struct Query *query)
{

    if (query->limit_value >= 0)
    {
        int limit = query->offset_value + query->limit_value;

        if (
            query->order_count == 0 &&
            !(query->flags & FLAG_GROUP) &&
            !(query->flags & FLAG_DISTINCT) &&
            query->having_count == 0)
        {
            // First thing to check is if we have all LEFT joins.
            // If we have all left joins then we will never need more than LIMIT
            // rows from the first table.
            int all_left = 1;
            int join_count = 0;

            int table_id = 1;

            for (int i = 1; i < plan->step_count; i++)
            {
                if (
                    plan->steps[i].type == PLAN_CONSTANT_JOIN ||
                    plan->steps[i].type == PLAN_LOOP_JOIN ||
                    plan->steps[i].type == PLAN_CROSS_JOIN ||
                    plan->steps[i].type == PLAN_INDEX_JOIN ||
                    plan->steps[i].type == PLAN_UNIQUE_JOIN)
                {
                    join_count++;

                    if (query->tables[table_id].join_type != JOIN_LEFT)
                    {
                        all_left = 0;
                        break;
                    }

                    table_id++;
                }
            }

            // No WHERE: safe for no joins and for all-LEFT joins.
            // With WHERE: only push when there is at least one LEFT join and
            // every predicate is table-0-only (applied on the driving scan).
            // Single-table residual filters after an index seek must not get
            // LIMIT on the seek — that under-fetches before ACCESS BY ROWID.
            int preds_on_first_only = 1;
            for (int p = 0; p < query->predicate_count; p++)
            {
                // Bit 0 = table 0; any higher bit references another table.
                if ((getTableBitMap(&query->predicate_nodes[p]) & ~1) != 0)
                {
                    preds_on_first_only = 0;
                    break;
                }
            }

            int can_push = all_left && (
                query->predicate_count == 0 ||
                (join_count > 0 && preds_on_first_only)
            );

            if (can_push)
            {
                plan->steps[0].limit = limit;
                return;
            }
        }

        struct PlanStep *prev = &plan->steps[plan->step_count - 1];

        // Optimisation: Apply limit to previous step if possible instead of
        // adding explicit SLICE step.

        if (prev->type == PLAN_PK || prev->type == PLAN_UNIQUE)
        {
            // These steps never need a limit applied
            return;
        }

        // PLAN_APPEND ignores step->limit (just concatenates two lists).
        if (prev->type == PLAN_APPEND)
        {
            addStepWithLimit(plan, PLAN_SLICE, limit);
            return;
        }

        // If there's no previous limit or the limit was higher than
        // necessary we'll set our limit. PLAN_SORT truncates after ordering.
        if (prev->limit == -1 || prev->limit > limit)
        {
            prev->limit = limit;
        }
    }
}

/**
 * @brief Score how useful a first-table predicate is as an index source.
 * Higher is better. Returns -1 if the predicate is not first-table-only.
 *
 * Preference: PK/rowid EQ > unique/primary EQ > regular index EQ >
 * indexed LIKE/range > unindexed EQ > other.
 */
static int predicateIndexScore(struct Query *q, struct Node *predicate)
{
    // Whole predicate must only reference table 0 (and constants).
    if (getTableBitMap(predicate) != 1)
    {
        return -1;
    }

    if (
        predicate->function == OPERATOR_ALWAYS ||
        predicate->function == OPERATOR_NEVER)
    {
        return 0;
    }

    // OR/AND bags are not usable as a single index seek
    if (
        predicate->function == OPERATOR_OR ||
        predicate->function == OPERATOR_AND)
    {
        return 5;
    }

    if (predicate->child_count < 1)
    {
        return 0;
    }

    struct Node *left = &predicate->children[0];

    // PRIMARY KEY / rowid
    if (
        left->function == FUNC_PK ||
        left->field.index == FIELD_ROW_INDEX)
    {
        if (predicate->function == OPERATOR_EQ)
        {
            return 100;
        }
        return 65;
    }

    // Indexes only on bare columns for now
    if (left->function != FUNC_UNITY)
    {
        return 10;
    }

    struct Node index_node = *left;
    int dot_index = str_find_index(left->field.text, '.');
    if (dot_index >= 0)
    {
        strcpy(index_node.field.text, left->field.text + dot_index + 1);
    }

    enum IndexSearchType index_type = findIndex(
        NULL,
        q->tables[0].name,
        &index_node,
        INDEX_ANY,
        NULL);

    if (index_type == INDEX_NONE)
    {
        return predicate->function == OPERATOR_EQ ? 20 : 10;
    }

    int base = 70;
    if (index_type == INDEX_PRIMARY)
    {
        base = 90;
    }
    else if (index_type == INDEX_UNIQUE)
    {
        base = 80;
    }

    if (predicate->function == OPERATOR_EQ)
    {
        return base;
    }

    if (predicate->function == OPERATOR_LIKE)
    {
        // Prefix LIKE can use an index; others cannot
        if (predicate->child_count >= 2)
        {
            const char *pat = predicate->children[1].field.text;
            size_t len = strlen(pat);
            if (len > 0 && pat[len - 1] == '%' && strchr(pat, '%') == pat + len - 1)
            {
                return base - 25;
            }
        }
        return 15;
    }

    if (
        predicate->function == OPERATOR_LT ||
        predicate->function == OPERATOR_LE ||
        predicate->function == OPERATOR_GT ||
        predicate->function == OPERATOR_GE)
    {
        return base - 35;
    }

    return base - 50;
}

/**
 * @brief Re-order predicates so first N predicates only include first table and
 * constants, with the best indexable predicate first.
 *
 * @param q
 * @param predicates
 * @param count
 * @return int N, number of predicates on first table
 */
static int optimiseNodes(
    struct Query *q,
    struct Node *predicates,
    int count)
{
    if (count == 0)
    {
        return 0;
    }

    // Normalise binary comparison operands (constant on right, PK on left).
    // Do not normalise AND/OR bags — flipPredicate would swap their children.
    for (int i = 0; i < count; i++)
    {
        enum Function fn = predicates[i].function;
        if (
            (fn == OPERATOR_EQ || fn == OPERATOR_NE ||
             fn == OPERATOR_LT || fn == OPERATOR_LE ||
             fn == OPERATOR_GT || fn == OPERATOR_GE ||
             fn == OPERATOR_LIKE) &&
            predicates[i].child_count >= 2)
        {
            normalisePredicate(predicates + i);
        }
    }

    // Pick the highest-scoring first-table predicate as the index source.
    int chosen_predicate_index = -1;
    int best_score = -1;

    for (int i = 0; i < count; i++)
    {
        int score = predicateIndexScore(q, &predicates[i]);
        if (score > best_score)
        {
            best_score = score;
            chosen_predicate_index = i;
        }
    }

    if (chosen_predicate_index < 0)
    {
        return 0;
    }

    if (chosen_predicate_index > 0)
    {
        swapNodes(&predicates[0], &predicates[chosen_predicate_index]);
    }

    // Gather remaining first-table predicates into a contiguous prefix, and
    // keep them ordered by index score (best first) so later filters are the
    // cheaper residual ones.
    int first_table_count = 1;
    for (int i = 1; i < count; i++)
    {
        if (getTableBitMap(&predicates[i]) == 1)
        {
            if (i != first_table_count)
            {
                swapNodes(&predicates[first_table_count], &predicates[i]);
            }
            first_table_count++;
        }
    }

    // Insertion-sort the first-table group [1, first_table_count) by score desc
    // (slot 0 is already the overall best).
    for (int i = 2; i < first_table_count; i++)
    {
        for (int j = i; j > 1; j--)
        {
            int score_j = predicateIndexScore(q, &predicates[j]);
            int score_prev = predicateIndexScore(q, &predicates[j - 1]);
            if (score_j <= score_prev)
            {
                break;
            }
            swapNodes(&predicates[j], &predicates[j - 1]);
        }
    }

    return first_table_count;
}

/**
 * @brief Check which of the fields in the ORDER BY clause are *actually*
 * required. For example sorts might not be needed if retrieving rows from an
 * index, or if there is an equality constraint on the column.
 * Writes the map of required sorts into the array provided by sorts_needed
 *
 * @param q
 * @param plan
 * @param sorts_needed OUT array listing query order node indices required
 * @return int count of sort steps added, or -1 for a single reverse
 */
static int applySortLogic(
    struct Query *q,
    struct Plan *plan,
    int *sorts_needed)
{

    // Now start to iterate the sort columns to
    // decide which sorts are actually needed
    int sorts_added = 0;

    for (int i = 0; i < q->order_count; i++)
    {
        int sort_needed = 1;

        // If there is an equality predicate on this column then there is no
        // need to ever sort by it.
        for (int j = 0; j < q->predicate_count; j++)
        {
            struct Node *predicate = &q->predicate_nodes[j];
            struct Node *left = &predicate->children[0];

            if (
                predicate->function == OPERATOR_EQ &&
                left->function == q->order_nodes[i].function &&
                left->field.table_id == q->order_nodes[i].field.table_id &&
                left->field.index == q->order_nodes[i].field.index)
            {
                // OK we don't need to sort by this field

                sort_needed = 0;
                break;
            }
        }

        if (sort_needed)
        {
            sorts_needed[sorts_added++] = i;
        }
    }

    // These assumptions work if the rows are from exactly one table, they can
    // however be from additional tables if they are uniquely joined to the
    // first table.
    // Multi-source IN/OR plans APPEND lists in arm order, which is not the
    // ORDER BY order even when each seek uses the sort index — always SORT.
    if (sorts_added > 0 && countPlanSourceSteps(plan) > 1)
    {
        return sorts_added;
    }

    if (sorts_added > 0 && haveNonUniqueJoins(plan) == 0)
    {
        int primary_sort_idx = sorts_needed[0];
        struct Node *primary_sort_col = &q->order_nodes[primary_sort_idx];
        enum Order primary_sort_dir = primary_sort_col->alias[0];

        struct PlanStep *first_step = &plan->steps[0];

        // If we're sorting on rowid or PK on single table then we can optimse
        // Only works if results were retrieved in table order
        if (
            first_step->type == PLAN_TABLE_SCAN || first_step->type == PLAN_TABLE_SCAN)
        {

            if (
                primary_sort_col->function == FUNC_UNITY && primary_sort_col->field.index == FIELD_ROW_INDEX)
            {
                // No need to sort

                if (primary_sort_dir == ORDER_DESC)
                {
                    // Just need to reverse
                    return -1;
                }

                return 0;
            }
        }

        if (first_step->node_count > 0)
        {
            struct Node *predicate = &first_step->nodes[0];
            struct Node *left;

            if (predicate->function == FUNC_UNITY)
            {
                // INDEX SCAN leading nodes are UNITY order/group columns
                left = predicate;
            }
            else if (predicate->child_count == 2)
            {
                // Looks like a real predicate
                left = &predicate->children[0];
            }
            else
            {
                // Not a predicate, just bail
                return sorts_added;
            }

            // UNIQUE EQ returns at most one row — never needs a sort.
            if (first_step->type == PLAN_UNIQUE)
            {
                return 0;
            }

            if (
                first_step->type == PLAN_UNIQUE_RANGE &&
                left->field.table_id == primary_sort_col->field.table_id &&
                left->field.index == primary_sort_col->field.index)
            {
                // Rows were returned in UNIQUE index order on this column.
                if (primary_sort_dir == ORDER_DESC)
                {
                    return -1;
                }

                return 0;
            }

            if (
                (first_step->type == PLAN_INDEX_RANGE || first_step->type == PLAN_INDEX_SCAN) &&
                left->function == primary_sort_col->function &&
                left->field.table_id == primary_sort_col->field.table_id &&
                left->field.index == primary_sort_col->field.index)
            {
                // Seek/scan column matches primary sort. Trailing ORDER BY
                // columns on this INDEX SCAN step must share direction.
                // Residuals after the UNITY order nodes do not count.
                int check_count = first_step->type == PLAN_INDEX_SCAN
                    ? indexScanOrderNodeCount(
                          first_step->nodes, first_step->node_count)
                    : 1;

                for (int i = 1; i < check_count && i < sorts_added; i++)
                {
                    int sort_idx = sorts_needed[i];
                    struct Node *sort_col = &q->order_nodes[sort_idx];
                    enum Order sort_dir = sort_col->alias[0];
                    if (sort_dir != primary_sort_dir)
                    {
                        return sorts_added;
                    }
                }

                if (primary_sort_dir == ORDER_DESC)
                {
                    return -1;
                }

                return 0;
            }

            // EQ seek on leading index key: remaining sorts on the next
            // contiguous index columns are already satisfied (composite
            // index order). E.g. WHERE name = ? ORDER BY birth_date with
            // INDEX (name, birth_date).
            if (
                first_step->type == PLAN_INDEX_RANGE &&
                left->function == FUNC_UNITY &&
                ((predicate->function & MASK_FUNC_FAMILY) == FUNC_FAM_OPERATOR) &&
                predicate->function == OPERATOR_EQ)
            {
                struct DB index_db = {0};
                struct Node index_node = *left;
                int dot_index = str_find_index(index_node.field.text, '.');
                if (dot_index >= 0)
                {
                    strcpy(
                        index_node.field.text,
                        index_node.field.text + dot_index + 1);
                }

                if (
                    findIndex(
                        &index_db,
                        q->tables[0].name,
                        &index_node,
                        INDEX_ANY,
                        NULL) != INDEX_NONE)
                {
                    int seek_col = getFieldIndex(
                        &index_db, nodeGetFieldName(&index_node));
                    int ok = (seek_col >= 0);

                    for (int i = 0; ok && i < sorts_added; i++)
                    {
                        int sort_idx = sorts_needed[i];
                        struct Node *sort_col = &q->order_nodes[sort_idx];
                        if (sort_col->function != FUNC_UNITY)
                        {
                            ok = 0;
                            break;
                        }

                        int idx = getFieldIndex(
                            &index_db, nodeGetFieldName(sort_col));
                        if (idx != seek_col + 1 + i)
                        {
                            ok = 0;
                            break;
                        }

                        enum Order sort_dir = sort_col->alias[0];
                        if (sort_dir != primary_sort_dir)
                        {
                            ok = 0;
                            break;
                        }
                    }

                    closeDB(&index_db);

                    if (ok)
                    {
                        if (primary_sort_dir == ORDER_DESC)
                        {
                            return -1;
                        }

                        return 0;
                    }
                }
            }
        }
    }

    return sorts_added;
}

/**
 * @brief Is is possible to have more rows than only those on the first table?
 *
 * @param plan
 * @return int
 */
static int haveNonUniqueJoins(struct Plan *plan)
{
    int non_unique_joins = 0;
    for (int i = 0; i < plan->step_count; i++)
    {
        enum PlanStepType type = plan->steps[i].type;
        // INDEX_JOIN can match multiple right-hand rows per left row, so it
        // must count as non-unique for sort-elision decisions.
        if (
            type == PLAN_LOOP_JOIN ||
            type == PLAN_CONSTANT_JOIN ||
            type == PLAN_CROSS_JOIN ||
            type == PLAN_INDEX_JOIN)
        {
            non_unique_joins++;
        }
    }
    return non_unique_joins;
}

/**
 * @brief Will later joins be able to multiply rows from the first table?
 * Used before joins are planned (plan may still be empty).
 */
static int queryHasNonUniqueJoins(struct Query *q)
{
    for (int i = 1; i < q->table_count; i++)
    {
        struct Table *table = &q->tables[i];
        struct Node *join = &table->join;
        enum Function op = join->function;

        if (op == OPERATOR_ALWAYS)
        {
            return 1;
        }

        if (op == OPERATOR_NEVER)
        {
            continue;
        }

        // Same uniqueness test as addJoinStepsIfRequired: EQ on a UNIQUE /
        // PRIMARY index is 1:1; anything else can multiply rows.
        enum IndexSearchType index_result = INDEX_NONE;

        if (join->child_count >= 2)
        {
            index_result = findIndex(
                NULL,
                table->name,
                &join->children[0],
                INDEX_ANY,
                NULL);

            if (index_result == INDEX_NONE)
            {
                index_result = findIndex(
                    NULL,
                    table->name,
                    &join->children[1],
                    INDEX_ANY,
                    NULL);
            }
        }

        if (!(
                op == OPERATOR_EQ &&
                (index_result == INDEX_UNIQUE || index_result == INDEX_PRIMARY)))
        {
            return 1;
        }
    }

    return 0;
}

/**
 * If the first step is an index seek/scan and every column we need already
 * lives in that index file, rewrite the plan to read from the index alone
 * (PLAN_COVERING_INDEX_SEEK, or TABLE SCAN of the index for INDEX SCAN).
 *
 * VFSes that only fake indexes (CALENDAR, SEQUENCE, …) set
 * supports_covering_index = 0 so this path is skipped for them.
 */
static void checkCoveringIndex(
    struct Query *q,
    struct Plan *plan)
{
    // Covering rewrite is single-table only for now
    if (q->table_count > 1)
    {
        return;
    }

    if (plan->step_count == 0)
    {
        return;
    }

    struct Table *firstTable = &q->tables[0];

    if (firstTable->db == NULL || !dbSupportsCoveringIndex(firstTable->db))
    {
        return;
    }

    struct PlanStep *firstStep = &plan->steps[0];

    // Check if we have an index access
    if (
        firstStep->type != PLAN_INDEX_RANGE && firstStep->type != PLAN_INDEX_SCAN && firstStep->type != PLAN_UNIQUE && firstStep->type != PLAN_UNIQUE_RANGE)
    {
        return;
    }

    // Later table access means we still need the base table — not covering.
    // Multiple index sources (OR multi-seek) also share the base table slot.
    for (int i = 1; i < plan->step_count; i++)
    {
        enum PlanStepType t = plan->steps[i].type;
        if (
            t == PLAN_TABLE_ACCESS_ROWID ||
            t == PLAN_INDEX_RANGE ||
            t == PLAN_INDEX_SCAN ||
            t == PLAN_UNIQUE ||
            t == PLAN_UNIQUE_RANGE ||
            t == PLAN_PK ||
            t == PLAN_PK_RANGE ||
            t == PLAN_TABLE_ACCESS_FULL ||
            t == PLAN_TABLE_SCAN)
        {
            return;
        }
    }

    if (firstStep->node_count <= 0)
    {
        return;
    }

    // Leading nodes: seek bounds (INDEX_RANGE/UNIQUE) or UNITY order columns
    // (INDEX_SCAN). Any further nodes are residual filters on index columns.
    int lead_count = firstStep->type == PLAN_INDEX_SCAN
        ? indexScanOrderNodeCount(firstStep->nodes, firstStep->node_count)
        : indexStepSeekNodeCount(firstStep->nodes, firstStep->node_count);
    if (lead_count < 1)
    {
        return;
    }

    // findIndex expects a field/UNITY node; index range steps store a predicate
    struct Node *index_node = &firstStep->nodes[0];
    if ((index_node->function & MASK_FUNC_FAMILY) == FUNC_FAM_OPERATOR)
    {
        index_node = &index_node->children[0];
    }

    const char *col_name = getNodeFieldName(index_node);

    struct DB *db = malloc(sizeof(*db));

    if (
        findIndex(db, firstTable->name, index_node, INDEX_ANY, NULL) == INDEX_NONE)
    {
        fprintf(
            stderr,
            "We were told there's an index but we can't find it now.\n");
        free(db);
        return;
    }

    // Residual filter columns must exist in the index (planner should have
    // ensured this; re-check so covering never evaluates against missing cols).
    for (int i = lead_count; i < firstStep->node_count; i++)
    {
        const char *filter_col = getNodeFieldName(&firstStep->nodes[i]);
        if (getFieldIndex(db, filter_col) < 0)
        {
            free(db);
            return;
        }
    }

    int *mapped_cols = malloc(sizeof(*mapped_cols) * q->column_count);

    // Every column in the SELECT clause must be present in the index
    for (int i = 0; i < q->column_count; i++)
    {
        const char *col_name = getNodeFieldName(&q->column_nodes[i]);

        mapped_cols[i] = getFieldIndex(db, col_name);

        if (mapped_cols[i] < 0)
        {
            free(db);
            free(mapped_cols);
            return;
        }
    }

    // Every column in the ORDER BY clause must be present in the index
    for (int i = 0; i < q->order_count; i++)
    {
        const char *col_name = getNodeFieldName(&q->order_nodes[i]);

        int result = getFieldIndex(db, col_name);

        if (result < 0)
        {
            free(db);
            free(mapped_cols);
            return;
        }
    }

    // Every column in the GROUP BY clause must be present in the index
    for (int i = 0; i < q->group_count; i++)
    {
        const char *col_name = getNodeFieldName(&q->group_nodes[i]);

        int result = getFieldIndex(db, col_name);

        if (result < 0)
        {
            free(db);
            free(mapped_cols);
            return;
        }
    }

    // Success!

    // INDEX SCAN of a covering index → read the index file directly.
    // Residual filters (if any) become TABLE ACCESS FULL predicates on that
    // file; without residuals a plain TABLE SCAN preserves index order.
    if (firstStep->type == PLAN_INDEX_SCAN)
    {
        int residual_count = firstStep->node_count - lead_count;

        // This is mainly for EXPLAIN
        char table_name[MAX_TABLE_LENGTH + MAX_FIELD_LENGTH + 3];
        snprintf(
            table_name,
            sizeof(table_name),
            "%s__%s",
            q->tables[0].name,
            col_name != NULL ? col_name : "");
        table_name[MAX_TABLE_LENGTH - 1] = '\0';
        strcpy(q->tables[0].name, table_name);
        strcpy(q->tables[0].alias, table_name);

        if (residual_count > 0)
        {
            struct Node *residuals = malloc(
                sizeof(*residuals) * (size_t)residual_count);
            for (int j = 0; j < residual_count; j++)
            {
                clearNode(&residuals[j]);
                copyNodeTree(
                    &residuals[j], &firstStep->nodes[lead_count + j]);
                memcpy(
                    residuals[j].alias,
                    firstStep->nodes[lead_count + j].alias,
                    sizeof(residuals[j].alias));

                // Remap filter column indexes into the index file now.
                if (
                    (residuals[j].function & MASK_FUNC_FAMILY) ==
                        FUNC_FAM_OPERATOR &&
                    residuals[j].child_count >= 1)
                {
                    const char *field_name = getNodeFieldName(&residuals[j]);
                    int field_index = getFieldIndex(db, field_name);
                    if (field_index >= 0)
                    {
                        residuals[j].children[0].field.index = field_index;
                    }
                }
            }

            for (int j = 0; j < firstStep->node_count; j++)
            {
                freeNode(&firstStep->nodes[j]);
            }
            free(firstStep->nodes);

            firstStep->nodes = residuals;
            firstStep->node_count = residual_count;
            firstStep->type = PLAN_TABLE_ACCESS_FULL;
            // Residuals already remapped; skip the generic remap loop.
            lead_count = residual_count;
        }
        else
        {
            if (firstStep->nodes != NULL)
            {
                for (int j = 0; j < firstStep->node_count; j++)
                {
                    freeNode(&firstStep->nodes[j]);
                }
                free(firstStep->nodes);
                firstStep->nodes = NULL;
            }
            firstStep->type = PLAN_TABLE_SCAN;
            firstStep->node_count = 0;
            lead_count = 0;
        }
    }
    else
    {
        firstStep->type = PLAN_COVERING_INDEX_SEEK;
    }

    q->tables[0].db = db;

    // Replace the SELECT nodes with references to the index
    for (int i = 0; i < q->column_count; i++)
    {
        q->column_nodes[i].field.index = mapped_cols[i];
    }

    // Remap residual filter predicates on the covering index step so their
    // left-side field indexes point into the index file.
    for (int j = lead_count; j < firstStep->node_count; j++)
    {
        struct Node *filter = &firstStep->nodes[j];
        if (
            (filter->function & MASK_FUNC_FAMILY) == FUNC_FAM_OPERATOR &&
            filter->child_count >= 1)
        {
            const char *field_name = getNodeFieldName(filter);
            int field_index = getFieldIndex(db, field_name);
            if (field_index >= 0)
            {
                filter->children[0].field.index = field_index;
            }
        }
    }

    // Replace the ORDER BY nodes with references to the index
    for (int i = 0; i < plan->step_count; i++)
    {
        struct PlanStep *step = &plan->steps[i];
        if (step->type == PLAN_SORT)
        {
            for (int j = 0; j < step->node_count; j++)
            {
                const char *field_name = getNodeFieldName(&step->nodes[j]);
                int field_index = getFieldIndex(db, field_name);
                if (step->nodes[j].child_count <= 0)
                {
                    step->nodes[j].field.index = field_index;
                }
                else
                {
                    step->nodes[j].children[0].field.index = field_index;
                }
            }
        }
    }

    // Replace the GROUP BY nodes with references to the index
    for (int i = 0; i < plan->step_count; i++)
    {
        struct PlanStep *step = &plan->steps[i];
        if (step->type == PLAN_GROUP)
        {
            for (int j = 0; j < step->node_count; j++)
            {
                const char *field_name = getNodeFieldName(&step->nodes[j]);
                int field_index = getFieldIndex(db, field_name);
                if (step->nodes[j].child_count <= 0)
                {
                    step->nodes[j].field.index = field_index;
                }
                else
                {
                    step->nodes[j].children[0].field.index = field_index;
                }
            }
        }
    }

    free(mapped_cols);
}

static const char *getNodeFieldName(struct Node *node)
{
    if ((node->function & MASK_FUNC_FAMILY) == FUNC_FAM_OPERATOR)
    {
        return node->children[0].field.text;
    }

    return node->field.text;
}

/**
 * PLAN_INDEX_SCAN on scan_nodes, attaching first-table predicates that the
 * index can evaluate as residual filters on the same step. Remaining
 * first-table predicates become PLAN_TABLE_ACCESS_ROWID.
 */
static void addIndexScanWithResiduals(
    struct Plan *plan,
    struct Query *query,
    struct Node *scan_nodes,
    int scan_node_count,
    struct Node *first_table_preds,
    int first_table_pred_count)
{
    struct Table *table = &query->tables[0];
    struct DB index_db = {0};
    int have_index_db = 0;

    if (scan_node_count > 0)
    {
        struct Node index_node = scan_nodes[0];
        int dot = str_find_index(index_node.field.text, '.');
        if (dot >= 0)
        {
            strcpy(
                index_node.field.text,
                scan_nodes[0].field.text + dot + 1);
        }

        if (
            findIndex(
                &index_db,
                table->name,
                &index_node,
                INDEX_ANY,
                NULL) != INDEX_NONE)
        {
            have_index_db = 1;
        }
    }

    int step_node_count = scan_node_count;
    int table_filter_count = 0;
    struct Node *step_nodes = malloc(
        sizeof(*step_nodes) *
        (size_t)(scan_node_count + first_table_pred_count));
    struct Node *table_filters = malloc(
        sizeof(*table_filters) * (size_t)(first_table_pred_count > 0
            ? first_table_pred_count
            : 1));

    for (int i = 0; i < scan_node_count; i++)
    {
        step_nodes[i] = scan_nodes[i];
    }

    for (int i = 0; i < first_table_pred_count; i++)
    {
        if (
            have_index_db &&
            predicateSatisfiableFromIndex(
                &index_db, &first_table_preds[i]))
        {
            step_nodes[step_node_count++] = first_table_preds[i];
        }
        else
        {
            table_filters[table_filter_count++] = first_table_preds[i];
        }
    }

    addStepWithNodes(plan, PLAN_INDEX_SCAN, step_nodes, step_node_count);
    free(step_nodes);

    if (have_index_db)
    {
        closeDB(&index_db);
    }

    if (table_filter_count > 0)
    {
        addStepWithNodes(
            plan,
            PLAN_TABLE_ACCESS_ROWID,
            table_filters,
            table_filter_count);
    }

    free(table_filters);
}

/**
 * Looks for:
 * - INDEX('a') = 'x'
 * - UNIQUE('a') = 'x'
 *
 * Node:
 * - Must be an operator node with exactly two children
 * - Can be any operator
 * Index Function Node:
 * - Must be on left
 * - Must have single constant child (or self-child)
 *
 * If found at a non-zero index, swaps it to predicate 0 so later steps can
 * treat remaining predicates as contiguous from index 1.
 *
 * @return -1 if not found; or 0 after ensuring the match is at predicate 0
 */
static int index_function_node(struct Query *query)
{
    for (int i = 0; i < query->predicate_count; i++)
    {
        struct Node *node = &query->predicate_nodes[i];

        if ((node->function & MASK_FUNC_FAMILY) != FUNC_FAM_OPERATOR)
        {
            continue;
        }

        if (node->child_count != 2)
        {
            // We're looking for an operator with exactly two children.
            // Operators can have different numbers of children i.e. (OR/AND)
            continue;
        }

        struct Node *left = &node->children[0];

        if (left->function == FUNC_INDEX || left->function == FUNC_UNIQUE)
        {
            if (left->child_count == -1 || left->child_count == 1)
            {
                if (i > 0)
                {
                    swapNodes(&query->predicate_nodes[0], &query->predicate_nodes[i]);
                }
                return 0;
            }
        }
    }

    return -1;
}