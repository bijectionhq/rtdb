# Proposal: how to change the spatial cell recipe without refusing cold reads

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source.

## What happens today

- The cell recipe (`cells::RECIPE`) is part of the identity of every spatial section (`rtdb-index` `projection.rs`).
  A new recipe makes every spatial section owed again.
- A hot file without the section still answers: a read derives the section from the file within its own memory budget.
- A cold manifest without the section does not: every section read of the key refuses `rtdb.index/section-missing` until the manifest's successor lands (`spec/index.allium`, S4).
  Maintenance offers the successors of at most four manifests per table and key per pass, each of at most 256 runs, so a large archive refuses for many passes.
- Two defects wait for recipe v3, on the unpushed branch `held/spatial-recipe-v3`.
  An area can lose a cell that it holds, and the box of a short arc can miss the arc's highest point.
  Stored points are filed alike under both recipes; only the covers of stored shapes differ, and only in rare cells.

## Three ways

1. **Derive cold runs on read, as hot files do.** The derivation is the same code, so this is a small change.
   It changes S4, and each read opens every owed cold run whole, again on every read, and may still refuse for its budget.
   A scan of the run without the section costs the same and gives no rank, so it is not a separate choice.
2. **Read old sections by the old rule, and add the points of the first defect.** Queries on `main` already seek those points.
   It leaves stored shapes wrong for as long as old sections are read, and two recipes in one read give a shape two places in leaf order.
3. **Keep both recipes until the new one is complete.** This is the recommendation.
   One build maintains the sections of both identities and reads one of them, the old one until the new one covers the table.
   S4 stays as it is, because no read ever asks for an incomplete key.

## Procedure for the owner

1. Build way 3: covers take their recipe as a value, both identities are maintained, and a read picks the new one only when `section_coverage` reports nothing missing at its basis.
   The choice is one durable fact per table, so that all pages of one read and all nodes agree.
2. Roll that build out to every node, workers included.
   A writer that does not maintain an identity refuses its backfill, so nothing is built before this step ends.
3. Settle the cold erases that lag, since a manifest with a lagging settlement gets no section.
4. Let maintenance build the v3 sections, and watch the missing count of each table fall to zero.
5. Switch each table when its count is zero.
6. Release a build that knows v3 only. The v2 sections are unused bytes until their files are rewritten.

## What users see

- Until the switch: the answers of today, including the rare missed shape (`spec/spatial.allium` says so), no refusal, and more section bytes and derivation work on each write.
- At the switch: the missed shapes appear.
  A shape's place in leaf order can move, so an open continuation of a typed region read over shapes should be refused as expired and started again; points keep their places.
- If the held branch lands alone instead: every spatial section read of a table with a cold archive refuses until the archive is redone.

## Not known

- How long the build takes, and how many bytes both recipes need: no archive was measured.
- How much the second cover costs a query. The exact predicates no longer use the narrow box, and a query seeks the cover of recipe v2 and the cells of a sound cover, so points are found without the new recipe. Stored shapes can still lack a cell, which only the new recipe repairs.
