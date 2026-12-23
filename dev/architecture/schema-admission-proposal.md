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
- `spec/rtdb.allium` and `spec/control-plane.allium` (`AnalyticalReaderRole`) say the same and point here. A change that builds the proposal updates both.

## What changed schemas have cost since 2026-12-16

The id of a family is the digest of its message file and of every file that it imports.
So one changed field gives a new id to each family whose file imports it.
A head states the ids that its database admitted, and a build that has another id for one of them refuses the head before it reads anything else (`BehindSchema`).

**Every database that a writer opened with a build older than `db9b5d302f` (2026-12-23, 03:58) refuses to open.**
That commit is the last one that changed a family which each opening admits. It follows `df7b596383`, the last change of `registers.proto`.
A database that was created and never opened by a writer has admitted nothing, so these ids do not refuse it.
A lazy family is admitted only by the first write that uses it.

| Family | Commits, oldest first | Cost for an existing database |
| --- | --- | --- |
| Transaction batch | 63 in all. Alone: `512dc86671`, `23573da0f1`, `c6298e02e2`, `63c4a9a3b9`, `2003361877`, `83d1e05939`, `8b349b125d`, `fcc2d00a7d`, `b24b1c1ef6`, `03b924afa6`, `ebcd01d0ec`, `c0cbc6a50a`, `1ba17e0528`, `f77ea54097`, `16ddebde7f`, `5b934c7090`, `a6740b1ef9`, `4f30309e00`, `d0ea210ccb`, `55247c0be5`, `9d36df2601`, `66c4ba89bb`, `77578fd483`, `3dd02b9157`, `5385c6c746`, `9446e911c4`, `86856b4425`. Also each commit below on registers, catalog, retention, forks, series and owner counters, whose messages it imports. | Every database that a writer of an older build opened refuses to open. |
| Registers of a head (cut, witness, lineage, definitions, retention, erasure, catalog), table definitions, scoped hold edit | 29 in all. Own: `53aca815f5`, `17886b8443`, `d0f7383176`, `895fa8bdb7`, `29a238e819`, `7bba80d564`, `b7e37e9957`, `a427cafc72`, `6904adf5f1`, `2ead2b8d03`, `9e5d652122`, `df7b596383`. Also each commit on catalog and retention records, which they import. | Every database that a writer of an older build opened refuses to open. |
| Catalog publication, root publication, root covered, removed files, flush cut, dropped sketches | `51043410a1`, `7ba6056986`, `5f2783383c`, `258aca7c3b`, `7fbdb0bb70`, `a2d63f73c7`, `63d8437948`, `0378052925`, `819f894ae6`, `6a9bb130e2`, `d6fe49e85a`, `7bdffc5525`. Root covered is new in `819f894ae6`. | Every database that a writer of an older build opened refuses to open. |
| History pin, released pin, refused pin request, window, raised floor | `5a70dca75c`, `6122922a5e`, `69158add16`, `98fe52f5a2`, `4a2a35b413`. The refused request is new in `69158add16`. | Every database that a writer of an older build opened refuses to open. |
| Fork pinned, released, materialized; restored | `53aca815f5`, `d0f7383176`, `895fa8bdb7` | Every database that a writer of an older build opened refuses to open. |
| Birth | `986988e1f6`, `ca4075b693`, `d70f6cbd63`, `a79c3ec982` | Every database that a writer of an older build opened refuses to open. |
| Row address history | `af997d3ad6` | Every database that a writer of an older build opened refuses to open. |
| Owner counter edit and snapshot (lazy) | `db9b5d302f` | By itself only a database with owner counters. The same commit changed the transaction batch, so every one. |
| Instant series manifest and delta (lazy) | New in `42dcdce7b1`. `d63b9fb302`, `74968ebecd`, `c8019203f2`, `04ceb3ac7b`, `ab59a9cf8d`, `5dfc959146` | By itself only a database with an instant series. Each of these commits changed the transaction batch, so every one. |
| Structural epochs (lazy) | New in `9018f8f7e4`. `17886b8443` | By itself only a database that recorded one. The commit changed the registers too, so every one. |
| Cold archive index (lazy) | New in `b759547dcf`. `258aca7c3b`, `a2d63f73c7` | By itself only a database with a cold archive. Both commits changed the catalog records too, so every one. |
| Decision binding (lazy) | New in `4f567cbba8`. `b55d333c28` | A database that recorded a decision binding in between refuses to open. Any other opens. |
| Decided bound, index rows | New in `5c77eed5c3` and `35daecd105`, unchanged since | Nothing. The database opens, and older builds refuse it afterwards. |

No commit costs only the tail of a log: an admission in the tail refuses the opening, as one in the root does.
Every other family has kept its id since 2026-12-16.
The list was made from the text of the message files at each commit, without comments, and not from built descriptors.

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

## What a reader says about a newer record

This is the second line, for a record that schema admission did not keep away from an old build.

- Today the decoders answer differently.
  The cold manifest, the census snapshot and the compact fragments say that the record is corrupt or malformed, and a sealed record only that it is invalid.
  The keyring and the top catalog page say that the format is unsupported, and a framed value says `BehindSchema`.
- An operator who reads "corrupt" may restore or repair data that is healthy.
- Every decoder should answer `BehindSchema` with the family of the record and the number that it found.
  The answer is on the wire already and cells redirect on it, so no new kind is needed.
- An unknown number proves a newer writer only after the digest or the seal of the bytes has been checked. Before that check it can be damage.
- A number that was retired gets an answer of its own, because a newer build does not read it either.
- On `BehindSchema` a build never deletes, quarantines, repairs or collects the record. Another node may still serve it.
- Each crate that stores records then changes its own decoder.

## To decide

- Whether the numbers of record formats are names in the store admission record, as schemas are. The proposal is yes, so that the answer above stays rare.
- Whether the names that a commit reads come from the release manifest (recommended, since a commit for a rollback may not be running) or from live members.
- Whether a pool may be enabled alone. The record is per cell, and a database can move between pools, so the proposal is no.
- What a region recovery and an attach from another cell must ask. Both can bring in a database that admits a name that is not enabled here.
- A build from before store admission ignores the record. None may run when the first name is enabled.
