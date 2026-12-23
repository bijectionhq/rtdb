# Proposal: a writer that opens from the root the log names

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source, and it is to be built only when tests may run.

## The gap

- A writer opens from a root object. If the newest one is damaged and no older one reaches the log, the open is refused with `rtdb/root-damaged` ([a root object that does not open](writer.md#a-root-object-that-does-not-open)).
- A reader has a way out there. The log holds the `RootPublish` of the newest root, the catalog that it names holds every row, and a replay starts again at it (`Committed::read_prefix`).
- So the acknowledged records are whole, and only the writer cannot serve them. What it lacks is what the object says beside the catalog.

## What the open needs

| Fact of the object | Who uses it | Where it would come from |
|---|---|---|
| The position that the root covers | `Opening`, whose replay must not begin above it, and the check that no root lies below the fenced segment | `RootPublish.through`. `Opening` is made after the replay, from the position that the replay opened at. |
| The last masking position (`last_masking`) | The boundary root of a loss (`sealed_last_masking`), and the check of a prewarmed state | The signed genesis of the segment that holds the position gives `masking_base`, and the records from the segment's base to the position are folded over it (`masking_fold`). For a root at the end of a segment, the `masking_base` of the next genesis is the value. |
| The checkpoint seal | The proof that a parked root is covered (`observe_seal`), and the basis that a loss or a fork signs | Nothing in the log stands for it. A published root needs none: the `RootCovered` record proves its cover. A parked root has no such record. |
| The older roots that still cover the log (`history`) | The choice of what a drop may take | The replay finds only the records above the root. The history starts with this one root, and a drop waits for the next. |
| The family erases that the root owes (`owed`) | The mask of every read from the first one | None are owed. Only a seated writer appends a `RootPublish`: `RecordSections::root` alone makes such a record, from a root that the writer stored (`append_root`), and that root owes none. A root that was cut without a writer can owe some, and it has no publication in the log. |
| The depth below the first ancestor | The next root | The lineage manifest of the birth. |

## What is never guessed

- **The masking position.** Too low a value says that nothing was erased above it, and a later reader could then show erased rows. The value of an older root is too low by construction. If one record between the segment's base and the position is gone, the open is refused as it is today.
  The keepers' own answer about their newest masking position is no substitute: it speaks of the end of the log and not of the root.
- **The owed erases.** A publication does not say "none owed". A root at a boundary cut lies below the resolution that the writer appends after it, and only its object says what it owes. So the open takes the debt of the older image it starts from and leaves out what the database's own ledger resolved at or below the publication, as `WriterCore::unresolved_birth_erases` does.
- **The seal.** It is never made up from the publication. A root that was parked and not followed by another stays refused.
- **The digest of the object.** The register names it. The open does not write another object under that name.

## The steps

1. `newest_replay_base` reports that every kept object is damaged or does not reach the log. Only then does the writer ask the log. A bucket that does not answer is no such case.
2. The walk over the segments takes its lower end from the publication. Today it needs an image first, so this is the larger part of the change.
3. The replay opens at the publication and reads to the end that the claim proved.
4. The writer folds the masking position, reads the lineage manifest, and makes the image as a type of its own (`LoggedRoot`), which no function that signs a basis accepts.
5. Before it admits a write, the writer publishes a root at its head. That root has an object, a seal and a masking position of its own, and the damaged one is counted and replaced as today.

A crash before step 5 leaves nothing behind, and the next writer does the same again.

## What it closes, and what it does not

It closes the open after a drop that stopped halfway, and the open after a roll whose boundary root is damaged, if the log holds that root's publication.
It does not close a parked database that was woken, nor one that has published no root: neither has a publication in its log. For both, the way back stays the object from a version of the bucket.

## Tests it needs first

- For each row in "Where a removal can stop" that ends in `rtdb/root-damaged`: the open answers with every acknowledged record, or refuses.
- An erase below the root and one above it, with the object damaged: no read shows an erased row, and the new root's `last_masking` is at the last erase or above it.
- A record missing between the segment's base and the root: refused.
- A database born with an owed family erase, whose first own root is damaged: the reads hide what the erase names.
- A stop between each two of the steps, and then a second writer.

## Recommendation

Build it after the tests run, and in this order: the rule about who appends a publication, the fold of the masking position with its proof, then the walk.
Until then the refusal is right. It loses nothing, it is counted, and an operator can end it.
