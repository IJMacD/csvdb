# Plan steps

Internal reference for `enum PlanStepType` (`src/structs.h`) and the
executor (`src/execute/`). Plans are a linear sequence of steps over a
**ResultSet stack** of `RowList`s. Each list holds rowids (one column per
joined table so far). `limit` on a step is `-1` when unused.

Stack notation:

| Notation | Meaning |
|----------|---------|
| POP 0 / PUSH 1 | Source: create a new list and push it |
| POP 1 / PUSH 1 | Transform the top list in place or replace it |
| POP 1 / PUSH N | Consume one list; push one list per group |
| POP 2 / PUSH 1 | Combine two lists into one |
| POP N / PUSH 0 | Drain the stack (output) |
| POP N / PUSH M | Filter group lists on the stack (`M ≤ N`) |

Predicates vs other nodes: many steps store **operator trees** (filters /
join conditions). Others store **expressions** (sort keys, group keys,
projection). Those are called out per step.

---

## Sources (POP 0, PUSH 1)

All source steps open **table 0** (or a covering index substituted for it).
They allocate a new `RowList` and `pushRowList`.

### `PLAN_TABLE_ACCESS_FULL` (`0x01`)

Sequential scan of the table. Every row is tested against the step’s
predicates (AND); matching rowids are appended.

| | |
|--|--|
| **Nodes** | 0..N filter predicates (any shape `fullTableAccess` accepts) |
| **Limit** | Yes — stop after `limit` matches |

### `PLAN_TABLE_SCAN` (`0x02`)

Walk a contiguous rowid range via `fullTableScan` (no per-row predicate
eval beyond the bound). Used for unbounded scans, never-predicates
(`limit = 0`), and rowid-bounded virtual tables (SEQUENCE / CALENDAR / …).

| | |
|--|--|
| **Nodes** | 0 or **1** predicate only. Must be rowid/`FIELD_ROW_INDEX` vs a constant: `=`, `<`, `<=`, `>`, `>=`. EQ/LT/LE also tighten the effective limit. |
| **Limit** | Yes — caps how many rowids are written |

### `PLAN_PK` / `PLAN_PK_RANGE` (`0x04` / `0x05`)

Binary search on the **base table** treated as a primary-key index
(`executeSourcePK`). Same executor for both; the type distinguishes EQ
(cardinality ≤ 1) from range for EXPLAIN / planner heuristics.

| | |
|--|--|
| **Nodes** | Leading **1** (or **2** for complementary GE/GT+LE/LT on the same column) seek bound(s). Further nodes are residual filters applied during the walk if present. |
| **Limit** | Yes in the seek/walk. Planner usually skips pushing LIMIT onto `PLAN_PK` (at most one row for EQ). |

### `PLAN_UNIQUE` / `PLAN_UNIQUE_RANGE` (`0x06` / `0x07`)

Seek on a **unique sidecar index** (`executeSourceUnique`). Same executor
for both.

| | |
|--|--|
| **Nodes** | Same layout as PK: 1–2 seek bounds, then optional residual filters satisfiable from the index file. A bare `FUNC_UNITY` node means a full unique-index scan (`OPERATOR_ALWAYS`). |
| **Limit** | Yes. Planner skips LIMIT on `PLAN_UNIQUE` (EQ → ≤ 1 row). |

### `PLAN_INDEX_RANGE` (`0x08`)

Seek on a regular (non-unique) index. EXPLAIN label: **INDEX SEEK**.

| | |
|--|--|
| **Nodes** | 1–2 seek bound predicates on the indexed column, then 0..N residual filters evaluated during `indexWalk` (must be index-resident columns). |
| **Limit** | Yes — stop after `limit` matches |

### `PLAN_INDEX_SCAN` (`0x09`)

Full ordered walk of an index (for `ORDER BY` / `GROUP BY` on an indexed
column), not a value seek.

| | |
|--|--|
| **Nodes** | Leading 1..K `FUNC_UNITY` **order/group** columns (must match the index key prefix). Further nodes are residual **filter** predicates applied during the walk (index-resident only). |
| **Limit** | Yes — stop after `limit` matches |

### `PLAN_COVERING_INDEX_SEEK` (`0x0A`)

Like an index seek, but `tables[0].db` *is* the index file and rowids are
index positions (`FIELD_ROW_INDEX`). Produced by the covering rewrite when
every needed column lives in the index.

| | |
|--|--|
| **Nodes** | Same as `PLAN_INDEX_RANGE` (seek bounds + residual filters), with field indexes remapped into the index file. |
| **Limit** | Yes |

### `PLAN_DUMMY_ROW` (`0x0F`)

No table: push a single empty-join row (constant `SELECT` with no `FROM`).

| | |
|--|--|
| **Nodes** | None |
| **Limit** | Ignored |

---

## Row filter (POP 1, PUSH 1)

### `PLAN_TABLE_ACCESS_ROWID` (`0x10`)

Residual WHERE (or join predicate treated as a filter). Pops the top list,
clears its count, re-appends rows that pass, pushes the same list back.

| | |
|--|--|
| **Nodes** | 1..N filter predicates, AND-ed (`evaluateOperatorNodeListAND`) |
| **Limit** | Yes — stop once `limit` rows have been kept |

---

## Joins (POP 1, PUSH 1 with `join_count + 1`)

Join steps pop the current list (left side), build a wider list that
includes the next table’s rowid column, destroy the old list, and push the
new one. The next table is `tables[join_count]`.

### `PLAN_CROSS_JOIN` (`0x21`)

Cartesian product: every left row × every right rowid.

| | |
|--|--|
| **Nodes** | None (unconditional) |
| **Limit** | Yes — stop after `limit` joined rows |

### `PLAN_CONSTANT_JOIN` (`0x22`)

Join predicate depends only on the **right** table (and constants). Right
side is filtered once via `fullTableAccess`, then crossed with every left
row. Supports `LEFT JOIN` (NULL right rowid when the filtered right side is
empty).

| | |
|--|--|
| **Nodes** | 1..N predicates on the right table (table ids rewritten to 0 for the one-shot scan) |
| **Limit** | Yes |

### `PLAN_LOOP_JOIN` (`0x23`)

Nested loop: for each left row, partially evaluate the join predicate with
outer values, then `fullTableAccess` the right table. Supports `LEFT JOIN`.

| | |
|--|--|
| **Nodes** | **1** join predicate tree (planner always attaches a single `ON` node; AND/OR live inside that tree) |
| **Limit** | Yes |

### `PLAN_UNIQUE_JOIN` (`0x24`)

Per left row, unique-index seek on the right → 0 or 1 match. Supports
`LEFT JOIN`.

| | |
|--|--|
| **Nodes** | **1** equality (or comparable) join predicate with the right-table key on one side |
| **Limit** | Yes |

### `PLAN_INDEX_JOIN` (`0x25`)

Per left row, non-unique index seek on the right → 0..N matches. Supports
`LEFT JOIN`.

| | |
|--|--|
| **Nodes** | **1** join predicate usable as an index seek key on the right table |
| **Limit** | Yes |

---

## Ordering / slicing (POP 1, PUSH 1)

### `PLAN_SORT` (`0x30`)

In-place quicksort of the top list (`sortQuick`). Does **not** append
rowids; it reorders an already-filled list.

| | |
|--|--|
| **Nodes** | 1..N sort-key expressions (`alias[0]` holds `ASC`/`DESC`) |
| **Limit** | Yes — after sorting, truncate `row_count` to `limit` (self-limit for `ORDER BY … LIMIT`) |

### `PLAN_REVERSE` (`0x31`)

Reverse row order of the top list (when an index/table already supplied the
opposite order).

| | |
|--|--|
| **Nodes** | None |
| **Limit** | Yes — reverse then truncate to `limit` (`reverseRowList`) |

### `PLAN_SLICE` (`0x32`)

Keep only the first `limit` rows of the top list. Used when the previous
step cannot self-limit (today: after `PLAN_APPEND`).

| | |
|--|--|
| **Nodes** | None |
| **Limit** | **Required** — the slice size (often `OFFSET + LIMIT` so a later `OFFSET` can drop the leading rows) |

### `PLAN_OFFSET` (`0x33`)

Drop the first *N* rows (or group lists). The offset value is stored in
`step->limit` (field reuse).

| | |
|--|--|
| **Nodes** | None |
| **Limit** | Field holds the **offset count**, not a max row count. For grouped results (multiple group lists on the stack), drops the oldest *N* lists; otherwise rebuilds the top list without the first *N* rows. |

### `PLAN_DISTINCT` (`0x34`)

Collapse adjacent duplicates on the given keys (input must already be
sorted on those keys — planner inserts `SORT` first). Keeps the first row
of each peer group (`DISTINCT` / `DISTINCT ON`).

| | |
|--|--|
| **Nodes** | 1..N uniqueness-key expressions (not WHERE predicates) |
| **Limit** | **No** — `step->limit` is ignored if set |

---

## Grouping (POP 1, PUSH N)

### `PLAN_GROUP_SORTED` (`0x40`)

Streaming group: input must already be ordered by the group key. Pops one
list; pushes one **group** `RowList` (`group = 1`) per distinct key value.

| | |
|--|--|
| **Nodes** | **Exactly 1** group-key expression |
| **Limit** | Yes — stop after `limit` groups have been opened |

### `PLAN_GROUP` (`0x41`)

Hash/bucket grouping (`executeGroupBucket`). Pops one list; pushes one
group list per distinct key. With `node_count == 0`, marks the single list
as one whole-set aggregate group (no split).

| | |
|--|--|
| **Nodes** | 0 (whole-set agg) or 1..N group-key expressions |
| **Limit** | Yes — after bucketing, pop/destroy excess group lists beyond `limit` |

### `PLAN_HAVING` (`0x42`)

Filter **group lists** already on the stack (does not pop/push a single
list). Each list is kept or destroyed based on HAVING predicates
(aggregates evaluate over the group).

| | |
|--|--|
| **Stack** | POP N / PUSH M (`M ≤ N`) — compact the `ResultSet` in place |
| **Nodes** | 1..N HAVING predicates, AND-ed |
| **Limit** | **No** |

---

## Set / combine

### `PLAN_APPEND` (`0x50`)

Bag-concatenate two row lists (no dedup). Used after multi-source `IN` /
same-column OR seeks so later `SORT` / `REVERSE` / `SLICE` see one list.
**Not** SQL `UNION` (those materialize in `select.c`).

| | |
|--|--|
| **Stack** | POP 2 / PUSH 1 |
| **Nodes** | None |
| **Limit** | **No** — ignored; planner adds `SLICE` after APPEND when needed |

### Reserved (unused)

Commented placeholders only — not emitted, not handled in `execute.c`:

| Opcode | Name |
|--------|------|
| `0x51` | `PLAN_INTERSECT` |
| `0x52` | `PLAN_EXCEPT` |
| `0x53` | `PLAN_UNION` (SQL set union; distinct from `PLAN_APPEND`) |

---

## Output

### `PLAN_SELECT` (`0x60`)

Project and print. Drains **every** remaining list on the stack (group lists
emit one aggregate row each; normal lists emit one output row per entry).

| | |
|--|--|
| **Stack** | POP N / PUSH 0 |
| **Nodes** | 1..N **projection** expressions (SELECT list), not predicates |
| **Limit** | **No** — row caps are applied by earlier steps; OFFSET is a prior `PLAN_OFFSET` |

---

## Limit pushdown (planner notes)

`addLimitStepIfRequired` prefers setting `step->limit` on the previous step
instead of emitting `SLICE`, except:

- `PLAN_PK` / `PLAN_UNIQUE` — LIMIT omitted (≤ 1 row already)
- `PLAN_APPEND` — always followed by `SLICE` when a limit is required

`limit` values often include OFFSET (`offset + limit`) so a following
`PLAN_OFFSET` can discard the leading rows after an early cut.

When LIMIT is pushed onto a **source** that is followed by
`PLAN_TABLE_ACCESS_ROWID`, under-fetching can drop rows that would have
passed the residual filter — the planner avoids that pattern for
single-table residual cases.

---

## Quick reference

| Step | Stack | Nodes | Limit |
|------|-------|-------|-------|
| `TABLE_ACCESS_FULL` | +1 | 0..N filters | yes |
| `TABLE_SCAN` | +1 | 0–1 rowid bound | yes |
| `PK` / `PK_RANGE` | +1 | 1–2 seek + residuals | yes* |
| `UNIQUE` / `UNIQUE_RANGE` | +1 | 1–2 seek + residuals | yes* |
| `INDEX_RANGE` | +1 | 1–2 seek + residuals | yes |
| `INDEX_SCAN` | +1 | 1..K UNITY + residuals | yes |
| `COVERING_INDEX_SEEK` | +1 | 1–2 seek + residuals | yes |
| `DUMMY_ROW` | +1 | — | no |
| `TABLE_ACCESS_ROWID` | 1→1 | 1..N filters | yes |
| `CROSS_JOIN` | 1→1 | — | yes |
| `CONSTANT_JOIN` | 1→1 | 1..N right filters | yes |
| `LOOP_JOIN` | 1→1 | 1 join tree | yes |
| `UNIQUE_JOIN` | 1→1 | 1 join pred | yes |
| `INDEX_JOIN` | 1→1 | 1 join pred | yes |
| `SORT` | 1→1 | 1..N sort keys | yes (truncate) |
| `REVERSE` | 1→1 | — | yes |
| `SLICE` | 1→1 | — | yes (required) |
| `OFFSET` | 1→1 or N→M | — | field = offset |
| `DISTINCT` | 1→1 | 1..N keys | no |
| `GROUP_SORTED` | 1→N | 1 group key | yes |
| `GROUP` | 1→N | 0..N group keys | yes |
| `HAVING` | N→M | 1..N preds | no |
| `APPEND` | 2→1 | — | no |
| `SELECT` | N→0 | 1..N projection | no |

\*Planner typically does not attach LIMIT to EQ unique/PK seeks.
