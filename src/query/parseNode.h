#include "../structs.h"

int parseNode(
    const char *query,
    size_t *index,
    struct Node *node,
    struct Query *q);

int parseComplexNode(
    const char *query,
    size_t *index,
    struct Node *node,
    struct Query *q);

int parseNodeList(
    const char *query,
    size_t *index,
    struct Node *node,
    struct Query *q);

/**
 * Select-item display: time-constant − time-constant becomes
 * CAST(… AS DURATION). Call only on a finished select-list node. Comparisons
 * and nested arithmetic must keep the raw second count.
 */
void wrapSelectTimeDifference(struct Node *node);
