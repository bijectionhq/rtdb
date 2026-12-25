# Proposal: how to change the spatial cell recipe without refusing cold reads

**Recipe v3 is built since 2026-12-25, and none of the three ways below is.**
Fold encoder 16 refuses every database of recipe v2 when it opens, so no build reads the sections of both.
The rest of this page was written on 2026-12-23 and says why v3 was needed, and how a recipe could change once databases have to be kept.

## What happens today

- The cell recipe (`cells::RECIPE`) is part of the identity of every spatial section (`rtdb-index` `projection.rs`).
  A new recipe makes every spatial section owed again.
- A hot file without the section still answers: a read derives the section from the file within its own memory budget.
- A cold manifest without the section does not: every section read of the key refuses `rtdb.index/section-missing` until the manifest's successor lands (`spec/index.allium`, S4).
  Maintenance offers the successors of at most four manifests per table and key per pass, each of at most 256 runs, so a large archive refuses for many passes.
- One defect waits for recipe v3, on the unpushed branch `held/spatial-recipe-v3`: an area can lose a cell that it holds.
  That needs an edge that passes just outside the first corner of the cell, within a rounding, so whoever chooses the coordinates can make such an area on purpose.
- The branch also widens the box of a short arc, which can miss the arc's highest point by a rounding.
  No stored line was found that a read leaves out for it.
  A search met gaps of at most 4.0e-10 degrees against a padding of 1.1e-9, but the bound on the rounding is near 8e-9, so this is not proved.
- Stored points are filed alike under both recipes; only the covers of stored shapes differ, and only in rare cells.
- Until then, a SQL statement that writes or asserts, and a read inside a read-write transaction, test every row and use no spatial index (`SideIndexes::for_decisions`).
  Other reads, and every typed spatial answer with its guard, can still leave out such an area.

## An area that is lost

The polygon (-77.31808360525814 -19.91523451557318, -77.31824315781819 -19.917199753832087, -77.31616895641763 -19.917050249228406, -77.31616895641763 -19.914933711395737) holds the box from (-77.31745536451068 -19.916013470132818) to (-77.31727586655781 -19.915817370536566), up to a slight turn of its sides.
Its cover has 32 cells and none of them meets the cells of that box: the cell of face 4, level 16, i 47602, j 42410 is missing.
Recipe v3 has it.

## What v3 changes in stored bytes

- The identity of every spatial section, typed and SQL, since it hashes the name of the recipe.
- The postings of the areas whose cover changes.
- Nothing else: rows, their WKB and the log format stay.

No reset is needed: the rows are right, and only the indexes are built again.
Its cost is that a cold archive refuses its spatial reads until the successors of its manifests are published.
If v3 goes out with the joint reset of the format changes ([plan](format-break-plan.md)), that cost falls away, because no archive exists then, and so do the three ways below.
Whether it does is the owner's decision.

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

- Until the switch: the answers of today, including the rare missed area (`spec/spatial.allium` says so), no refusal, and more section bytes and derivation work on each write.
- At the switch: the missed shapes appear.
  A shape's place in leaf order can move, so an open continuation of a typed region read over shapes should be refused as expired and started again; points keep their places.
- If the held branch lands alone instead: every spatial section read of a table with a cold archive refuses until the archive is redone.

## Not known

- What an answer guard that was sealed before the switch does at a commit after it.
- How long the build takes, and how many bytes both recipes need: no archive was measured.
- How much the second cover costs a query. The exact predicates no longer use the narrow box, and a query seeks the cover of recipe v2 and the cells of a sound cover, so points are found without the new recipe. A stored area can still lack a cell, which only the new recipe repairs.
