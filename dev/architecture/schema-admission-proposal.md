# Proposal: who may write a new schema during an upgrade

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source.

## What happens today

- A build knows one schema per family and both reads and writes it (`SchemaInventory`).
  The first writer of a new build that seats a database appends `SchemaAdmitted` for every family that is not lazy (`Writes::admit_schemas`).
  From then on every older build refuses that database as `BehindSchema`.
- Nothing asks first whether the other nodes read it.
  Until `a9d799238c` a gate did: a new writer refused its epoch as `Busy` until every live member of the pool read the format, and old nodes kept the database.
  Its replacement, `PoolView::schema_eligible`, is called only by tests.
- An old node learns of the refusal late. It takes the head over, replays, refuses, and answers a redirect that names no node.
  No placement filters by schema, because every router is built with `schemas: None`.
- A build with a changed schema for an existing family cannot open a database that admitted the earlier one.
- `spec/rtdb.allium` (redirect to a node that reads the schema) and `spec/control-plane.allium` (`AnalyticalReaderRole`: admitted only once every live reader reads it) promise more than this.

## Proposal

**One authority.** The cell's store admission already records which commits may write, and its floor proves that an older generation can no longer append.
The record also gets, for each commit, the names it reads, and one set of names that are enabled.
A pool view is not enough: it does not show a node that is paused, or that starts later.

1. **Who may hold a database.** Any listed build. A listed build reads every enabled name, and a writer admits no name that is not enabled, so every listed build can open every database.
   A newer build holds databases beside older ones and writes at the enabled level.
2. **What is judged, and when.** Control judges the edit: it refuses to enable a name that a listed commit does not read, and to list a commit that does not read an enabled name.
   A name counts as enabled only when the floor has reached its generation.
   A node compares its own compiled names with the record before it takes a head over, so an unfit node never fences a healthy writer. No read of the database is needed for that.
3. **Before the first write.** The writer appends the admission of a name before the first record that uses it.
   This second line holds where the floor does not reach, as for head parks: a build that does not know the name refuses the log.
4. **Without a record** (generation 0 admits every build) only the names of a fixed baseline, today's families, are written. Nothing new is enabled there.
5. **Readers.** Store admission binds only processes that write. Control therefore also refuses to enable a name while a live follower, worker or analytical reader does not advertise it.
   This protects service, not data: a reader that comes later refuses with `BehindSchema`.

**Two releases.**
Release one reads the new name and does not write it. Release two, or the same build after the edit, writes it.
For a new family this needs no new reader: `add_lazy` already reads a family that an open does not admit, and its write path would ask for the enabled name.
For a changed family, `reads` must hold several ids with a decoder each. A new family name avoids that and should be the usual way.

**Rollback.**
Before the edit that enables a name, list the old commit again: nothing was written.
After it, only a build that reads the name can be listed, so the way back is release one. An enabled name is never taken back.

**What an operator sees.**
`rtdb store-admission show` lists the generation, the floor, each commit with the enabled names that it reads, and the names that every listed commit reads but that are not enabled.
A refused edit names the commit or the member, and the family.
The upgrade is: list both commits, roll, list the new one, wait for the floor, enable.

## Record kinds and reading rules

It covers them, if a name can also stand for a rule.
The lapse of a turn on a suspended database has an unchanged schema. Older servers decode it and count it as more than erasure, so no schema id tells them apart.
The rule gets a name and an id of its own, is advertised, enabled and admitted like a family, and replaces the constant `LAPSES_COUNT_AS_ERASURE_EVERYWHERE`.
A suspended writer may append the admission itself, because `SchemaAdmitted` does not count as more than erasure.
Every later change of what an existing record means needs such a name.

## To decide

- Whether the names that a commit reads come from the release manifest (recommended, since a commit for a rollback may not be running) or from live members.
- Whether a pool may be enabled alone. The record is per cell, and a database can move between pools, so the proposal is no.
- What a region recovery and an attach from another cell must ask. Both can bring in a database that admits a name that is not enabled here.
- A build from before store admission ignores the record. None may run when the first name is enabled.
