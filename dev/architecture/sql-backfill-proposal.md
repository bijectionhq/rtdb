# SQL reads the backfill of a typed column

SQL and XTQL show what a typed read shows: the backfill in each version written before the define that added the column, and the stored cell in every later version, null included.
The coordinator of the lanes decided this on 2026-12-23, and the owner can veto it.

## Where the definitions come from

- A typed definition is a row of the registry table `sys._tables`, not a part of the fold's metadata.
- `fold-persisted/src/typed_backfill.rs` reads that table with its history and takes the newest version at the read's cut.
  A definition later than the cut fills nothing there, and a dropped table has no backfill.
- The decoded history stays with the head's definition lines.
  A define or a restore starts an empty one, so statements between two defines read the registry once.
- `DatabaseSnapshot::with_backfills` loads it before a statement binds.
  Binding a table that may be typed without it is a fault (`rtdb.query/backfills-unread`), so no caller can forget it and answer null.

## How a plan shows it

- `TableBinding::with_backfills` gives the column the type that a query sees, and adds a column that no version stores yet.
- `Relation::shown_scan` puts a projection over the scan. SQL and XTQL both bind through it, and it is the one place that decides.
- A required column is `COALESCE(stored, backfill)`: every version since the define has a cell, so a missing one means an older version.
  Its type has no null, in the Arrow schema and in Describe too.
- A nullable column tests the version in `_rtdb_written_basis`, because a null put after the define stays null.
- Neither expression can fail, so filters on other columns, key filters and row bounds pass the projection.
- The plan cache and `PreparedQuery` compare the backfills with the binding, so a define retires the plans that it changes.

## What it costs

A filter on a backfilled column reads every page of the table's range, because no page statistic knows the rule.
EXPLAIN lists such columns of a scan under `backfilled-without-page-pruning`.
Other columns keep their page tests.

## What is open

- The `rtdb.v1` feed gives the stored cells.
  A client that copies a table by SQL and follows it by that feed must apply the backfill itself to an image without the cell, or follow the typed feed.
- The other columns and types of a table come from the head, so an older cut can show a later column, with null.
