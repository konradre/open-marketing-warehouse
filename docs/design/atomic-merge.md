# Insert-first merge on ClickHouse (open item O1)

Status: **built** (branch `t28-fix-o1-atomic-merge`). Closes O1 of `docs/design/slices-options.md`
(Review T25, "Findings open").

## The problem

dlt's `delete-insert` merge on ClickHouse (dlt 1.32, `ClickHouseMergeJob`) runs two statements:
`DELETE FROM t WHERE (key) IN (SELECT key FROM staging)`, then `INSERT INTO t SELECT ... FROM staging`.
ClickHouse has no transactions. When the insert fails (a memory or quota limit, a dropped connection, a
constraint), the re-pulled window reads empty: spend disappears from the marts until dlt loads the pending
package again, and a terminal error abandons the package.

## The merge

`omw.pipelines.destination.clickhouse` is dlt's ClickHouse destination with the same name and config
section (`destination.clickhouse.*`) and one change: `InsertFirstMergeJob` generates the `delete-insert`
SQL. Every pipeline (`build_pipeline`), the demo and the integration tests load through it.

For a root table without nested tables, with a merge key or a primary key, and with dlt's `_dlt_load_id`
and `_dlt_id` columns (every sliced report and entity table here), the job runs three statements. *This
load* is the `_dlt_load_id` of the staging rows; *the rows* are what dlt's insert would write (staging minus
the `hard_delete` clearing rows, de-duplicated by primary key where there is one).

1. `DELETE` the stored rows of this load, unless they are exactly the rows, each once (`count()` and
   `uniqExact(_dlt_id)` both equal the row count). Clears an insert that broke off part way, or a block
   stored twice; keeps a complete insert.
2. `INSERT` the rows, unless this load already has rows stored.
3. `DELETE` the stored rows of every *other* load whose merge key or primary key appears in staging (the
   clearing rows' keys among them).

**Each delete is synchronous.** Step 2 counts what step 1 left, and a reader after step 3 must not see the
older rows. A lightweight `DELETE` waits for its rows to go only when `lightweight_deletes_sync` is above 0
(ClickHouse: "the same as `mutations_sync`, but controls only execution of lightweight deletes"; server
default 2, but a settings profile can lower it). Both deletes therefore end in `SETTINGS
lightweight_deletes_sync = 2` (`SYNC_DELETE` in `destination.py`); the unit tests pin it on both.

Every state a failed attempt can leave ends in the same answer when dlt retries the job or the next run
loads the pending package first:

| Failed at | Stored after the failure | The retry |
|---|---|---|
| 1 or 2 (before any row) | the old rows | inserts, then deletes the old rows |
| 2 (part way) | the old rows and part of the load | clears the part, inserts, deletes the old rows |
| 3 | the old rows and the whole load (read twice) | skips 1 and 2, deletes the old rows |
| after 3 | the answer | changes nothing |

**Cost.** A failure at step 3, or a reader between steps 2 and 3, sees the window twice instead of not at
all. The over-count check (`omw/checks/overcount.py`) is the backstop; the next re-pull of the window
deletes both older loads. Two lightweight deletes instead of one, and two scalar counts per merge.

**An abandoned package.** The table above assumes dlt loads the package again. When the insert breaks off part
way and the package is then abandoned (a terminal error, or the pending package dropped by hand), the part
stays stored beside the older rows: those keys are counted twice until a later load re-pulls them, and its
step 3 deletes both older loads. A key that has left the re-pull window by then is never loaded again, so it
stays doubled until someone deletes the abandoned load (`DELETE ... WHERE _dlt_load_id = '<load id>'`); the
over-count check (`omw/checks/overcount.py`) is what shows it. dlt's own merge left the same window empty
instead.

**Clearing rows.** Unchanged: their keys select the older rows step 3 deletes, and step 2 never inserts
them. A load of clearing rows only inserts nothing and deletes the older rows of its days.

**Kept on dlt's merge:** tables with nested tables, a merge source filter, a destination scope, no key, or
without `_dlt_load_id`/`_dlt_id`. None of the sliced report tables is one of them.

**dlt internals.** `destination.py` subclasses `ClickHouseClient` and `ClickHouseMergeJob` and calls
internals outside dlt's documented API (`_create_merge_followup_jobs`, `_get_hard_delete_col_and_cond`,
`gen_select_from_dedup_sql`, `get_merge_conditions`, `get_dedup_sort_tuple`). `pyproject.toml` therefore pins `dlt>=1.32,<1.33`, the
line this was built and tested against (the lock holds 1.32.0). Before moving the pin to another dlt, run
`tests/unit/test_atomic_merge_sql.py` and `tests/integration/test_atomic_merge.py`: they pin the SQL the job
renders and the end states on ClickHouse.

## Tests

- `tests/integration/test_slices_review_t25.py`: the T25 reproduction (a `CHECK` constraint fails the
  insert) keeps the 9 rows; the run after the cause is gone leaves the new rows once, one load id.
- `tests/integration/test_atomic_merge.py`: each state of the table above, a clearing-only load, a primary
  key table with a key twice in the load; each merge run twice.
- `tests/unit/test_atomic_merge_sql.py`: the statements for every sliced resource, both key kinds, the
  fallbacks, `lightweight_deletes_sync = 2` on both deletes, the `dedup_sort` order (newest `updated_at`
  first) for the twenty primary-key tables, and that every pipeline builds the destination.
- `tests/unit/test_slices.py`, `tests/unit/twenty/test_edge2_runs.py`: each keeps its check of dlt's stock
  merge job as a record of dlt's behaviour and runs the same check on the omw destination's SQL.
