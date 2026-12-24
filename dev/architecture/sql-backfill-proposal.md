# SQL takes the columns and backfills of a typed table from its definition

SQL and XTQL show what a typed read shows: the backfill in each version written before the define that added the column, and the stored cell in every later version, null included.
The coordinator of the lanes decided this on 2026-12-23, and the owner can veto it.

## Where the definitions come from

- A typed definition is a row of the registry table `sys._tables`, not a part of the fold's metadata.
- `fold-persisted/src/typed_columns.rs` reads that table with its history and takes the newest version at the read's cut.
  A definition later than the cut fills nothing there, and a dropped table has no backfill.
- The decoded history stays with the head's definition lines.
  A define or a restore starts an empty one, so statements between two defines read the registry once.
- `DatabaseSnapshot::with_definitions` loads it before a statement binds.
  Binding a table that may be typed without it is a fault (`rtdb.query/definitions-unread`), so no caller can forget it and answer null.

## Which columns a table has

The definition at the cut gives the columns, their types and whether they can be null (`columns_at` in `query/src/context/snapshot.rs`).
So `SELECT *` at one cut has the same columns for ever, a column that a later define added is unknown there, and a nullable column is declared nullable also while every row has a value.
A required column is never nullable at a cut whose definition requires it, although a later definition relaxed it.
Once an earlier table of the name was dropped, a scan with `FOR SYSTEM_TIME` can reach its rows, so that scan alone declares every column nullable.
It shows a backfill only in the versions from the drop on (`DroppedTable`), since a row of a dropped table never had the later column.
Where its system time shows the rows of an earlier table and it reads a column that this table stored with another type, it is refused with `rtdb.query/dropped-column-type` (`check_dropped_types`).
`DefinedColumns::retyped` lists these columns for each earlier table, so a drop long ago refuses no read of a later time.
The registry keeps the versions of each time that a read may name, so the definition of the table that such a read shows is there.
A typed table is unknown at a cut before its first definition (`ReadDefinitions::reaches_definition`), because only typed submissions write it and none is older.
A dropped table has the columns of its last definition, since an earlier system time still shows its rows.
A name that a dropped table stored with another type keeps both types, because the files of both are still read.

## How a plan shows it

- `TableBinding::with_backfills` gives the column the type that a query sees, and adds a column that no version stores yet.
- `Relation::shown_scan` puts a projection over the scan. SQL and XTQL both bind through it, and it is the one place that decides.
- A required column is `COALESCE(stored, backfill)`: every version since the define has a cell, so a missing one means an older version.
  Its type has no null, in the Arrow schema and in Describe too.
- A nullable column tests the version in `_rtdb_written_basis`, because a null put after the define stays null.
- Neither expression can fail, so filters on other columns, key filters and row bounds pass the projection.
- The plan cache and `PreparedQuery` compare the backfills with the binding, so a define retires the plans that it changes.

## What it costs

A comparison of a backfilled column with constants puts a weaker test into the scan (`beneath_backfill`): the stored cell passes, or it is missing and the backfill passes.
The scan skips a page by it where no stored value passes and the backfill fails, or where the page counts as many values as rows (`holds_every_row`).
The comparison itself stays above the projection and decides.
Any other test of such a column, and a join on it, reads every page of the table's range.
EXPLAIN lists such columns of a scan under `backfilled`.
Other columns keep their page tests.

## What is open

- The `rtdb.v1` feed shows the backfills in its images and has no event for a definition.
  A follower that was past a row before the definition added a column must read the table again to get the value.
- A statement after a drop whose `FOR SYSTEM_TIME` reaches back before it has the columns of the later table.
  A column that only the dropped table had is unknown there, and a read at a cut before the drop shows it.
- A table outside `app` and `sys` has no definition, and its column types are kept only as the join of all writes.
  An older cut there can show a later column, with null. [Row 27](format-changes-before-first-data.md) says what a repair would store.
