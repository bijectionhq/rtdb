# Proposal: SQL reads the backfill of a typed column

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source.

## What happens today

- A typed define can add a column with a backfill.
  A typed read, a guard and an index show the backfill for each version written before that define, and the stored cell for every later version, null included (`Defined::predates`).
- SQL and XTQL read the stored cells, so such a version has NULL there.
  `WHERE`, `JOIN`, aggregates and `ASSERT` see that NULL, and `INSERT … SELECT` copies it.
- Until some row stores the column, SQL does not know it at all, because its catalog takes the columns from stored rows (`CatalogSnapshot::binding`).
- The `rtdb.v1` feed gives the stored cells too.

This is an omission.
The commit that made the rule (`348cf6e60e`) names typed reads only, and no document gives a reason for SQL.

## What does not need a change

- **Writes.** SQL cannot write a table of `app` or `sys`, so no INSERT, UPDATE or index build of SQL meets a backfill there.
- **Indexes.** A typed index holds the backfill, and its identity includes it. SQL does not read typed indexes, so no plan mixes the two answers.
- **Stored data.** No file, record or schema changes.

## What to build

1. The snapshot of a read carries, for each table, the columns with a backfill: type, value and the position of the define, from the definition at the read's cut.
   It carries the label columns in the same way (`label_columns_at`).
2. `TableBinding` carries them to the binder and adds a column that no row stores yet.
   The plan cache compares bindings, so a define retires the plans that it changes.
3. SQL binds such a column as an expression over the scan: the backfill if the version's written position is absent or below the define's, else the stored cell.
   The written position is the last eight bytes of `_rtdb_written_basis`.

Every filter, join and aggregate then reads the expression.
A filter on it is no longer a test of the stored column, so no page, zone map or leaf statistic drops a row for its stored NULL.
Scans of slices stay possible, because the plan is still one scan with computed columns.

## What it costs

- A filter on a backfilled column reads every page of the table's range until a page test learns the rule. Other columns keep their page tests.
- SQL answers change for each table that has such a column: a changelog entry, and tests that compare SQL with the typed read before and after a flush, a compaction and a fork.
- It touches `fold-persisted`, `query`, `plan` and `sql`. Typed answers do not change.

## What the owner decides

1. **Does SQL show the backfill?** Recommended: yes. Two surfaces of one database should not disagree about a row, and an aggregate over NULL is wrong without a sign.
2. **Does the `rtdb.v1` feed show it?** Recommended: not in the same step, but decide it together. A client that copies a table by SQL and follows it by this feed would hold the backfill from the copy and no value from an older image in the feed. Until the feed follows, such a client should use the typed feed.
3. **Does XTQL follow?** Recommended: yes, in the same step, in its own binder. Its answers were to stay as they are, so this needs a word from the owner.
