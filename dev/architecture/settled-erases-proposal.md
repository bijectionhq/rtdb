# Proposal: an erase that is done needs less memory

**The record is built, and nothing reads it at an opening yet.** So no memory is saved so far.
[What is built](#what-is-built) says where it stands, and [what an opening still needs](#what-an-opening-still-needs) says why it stops there.
It was written on 2026-12-23 from the source. Nothing was run, and every size is an estimate.

## Recommendation

Add one small record for each settled erase of a database: "every erase through position X is settled".
A database that opens after that record was written keeps the closed units of those erases, and leaves their rows in the bucket.

- **It saves** memory: an erase of a unit of its own that carried one row of one version costs 1,728 bytes today and 768 after it, of which 576 belong to its entry, its place in the family and its own list of units. A row that shares its unit with others costs about nothing. The default of 256 MiB then holds about 350,000 such erases in place of 150,000.
- **It costs** one new stored record, one more read for each ledger at an opening, and a longer read for a request that starts before an old erase.
- **It can wait.** The record only adds something, and a missing one means "nothing is settled". So it can come at any later time and closes no database.
- **When:** once `rtdb_erase_ledger_filling_total` rises in a real deployment. Until then the operator can raise `domainStorage.eraseLedgerBytes`.

It is not the setting `domainStorage.eraseRetirement`. That one also forgets the closed units, and a fork or a restored database can then take an erased unit again ([The setting that forgets](erasure.md#the-setting-that-forgets)).

## The problem

A database holds the masks of every erase that it and its ancestors ever recorded ([How large an erase ledger may grow](erasure.md#how-large-an-erase-ledger-may-grow)).
They never shrink, and a full ledger refuses each new erase.
Most of a mask is of no use once the purge has ended: no stored file holds the row any more, so there is nothing left to hide.

The closed unit is of use for ever. It is what refuses a later write under the erased unit, also in a fork that was cut before the erase and in a restored database.

## The record

| | |
|---|---|
| Name | one empty marker for each settled entry, in the ledger of its issuer |
| Content | none. The name gives the position X, inverted so that the newest comes first where a provider lists by name, and the number of the entry at X |
| Written by | the collector, which creates the next marker. The newest name is X |
| Missing | nothing is settled, and everything is held as today |
| Entries of the ledger | stay in the bucket, all of them |

The closed units stay in memory as full digests of 32 bytes. Shorter ones would need a second look at each hit, and they save little beside the rows.
What the read fingerprint covers stays in memory too: the positions read, the closed units, the resolutions and the custody numbers. So no cursor ends because an erase settles.

## When an erase is settled

A published receipt is not enough, because it says nothing of what changed after it.
The proof exists: ordered retirement makes it today in `erase_retirement.rs`, before it removes an entry.
The new step asks for the same, in this order:

1. The receipt is archived, and `settle_archived` passes: the audits hold, both regions destroyed the same keys, each lease of a key is over, and the frames and images of each member are gone.
2. `sources_current` finds each job and member as the receipt counted them.
3. `images_through` passes for each member of the family: each root that it keeps, a pinned one too, reflects the erase, and no upload is open.
4. `Joins::since` reads the family again and finds no fork whose first root is unproven.

X advances over the erases in their order and stops at the first that does not pass.
Two parts of retirement are not needed: the windows of the policy, and closing old cuts to new forks.

That order must be one decision with a law of its own, which retirement then uses too.

The review has five readings, not four: between 2 and 3 it asks that no database of the family has a deadline of a row that the entry names. Whether such a deadline ended is asked of the time of the erase, which only the row part of the entry gives.

## What is built

| Part | Where |
|---|---|
| The order of the five readings, and that X never passes an erase that is not settled | `erase-ledger` `settled::{Review, Step}` and `order::raised`, Verus area `settled_erases` |
| The record: an empty marker for each settled entry, of which the newest name counts. A disposal ends its writers with those of the ledger | `settled::{frontier, raise}`, `data/<domain>/erase-ledger/settled/<database>/<inverted position>.<number>` |
| The readings | `Reclamation::review_in_order`, for the record and for the retirement alike |
| When | each collection of a database, and the timer that reviews an archived erase asks for one while X is below that erase |

The markers are swept together with the ledger, never before it.
A ledger that retired entries before this record existed is never settled, because its first entry is gone. No such ledger exists.
The record goes to no recovery point, so a database that is opened from one finds nothing settled.
A fork that registers after the receipt is in none of its records. It answers by its birth, which the walks of the erase prove, or by its settled end, and its images are read like those of the others.
The successor of a declared loss answers by its birth too, but only as long as its birth object stands, which goes once the successor has published a root of its own. After that the reference `birth-roots/<successor>` in the lineage of the catalog's owner still names the root. It is not taken as proof, because an attempt that comes late can write it again with another root. Not built: the position and the digest of the birth root in the successor's own lineage register, which takes one birth and never another.
Without this, a customer who branches often would never have a settled erase.
With retirement on, an entry that names versions waits for one review more where a database joined during this one.
It also waits for a database that has no head yet, because nobody can say which deadlines that one will be born with.
Both waits end: a birth gets its head, or its timer ends the id and the disposal of the id settles.
Because nothing is fenced for the record, it also waits until the images of every relative were read or the relative is gone.
Two things of the retirement are not asked: its windows, and that an erase which the entry resolves is retired.

## What an opening still needs

"No kept root holds what the erase took" is true only for what still opens. The audit of an erase counts a page whose key is destroyed as clean (`audit.rs`, `ContentAudit::data_file`).
So these readers need the rows too, beside the ones in the table [below](#a-request-that-starts-before-the-erase):

| Who asks | If the row is missing |
|---|---|
| A read that meets a page without a key (`explain_missing_page` in `fold-persisted/src/read.rs`) | the loss is not explained, and the read fails |
| A restore to a cut before the erase, for the reactions to wake (`rows_consumed_at`) | a reaction keeps its copy of an erased row |
| The census of a fork at a cut before the erase (`without_rows_erased_above`) | the fork counts too few rows |
| Whether a deadline ended (`has_ended`), whose row the erase took | the deadline of a fork from a cut before the erase counts as ended and never fires. The review asks for deadlines, but a fork can be born after it |
| The sketches of a table that an ancestor erased from (`inherited_t_e`) | an old sketch is used again. One time for each table is enough and can stay in memory |

Each of them reads the ledger from the bucket when it asks, where the masks say that they left rows of its table out (`LineageErasures::leave_out`, `Snapshot::whole_masks`):

- The read counts against the memory of the question. It is kept for that question and dropped with it, so a scan over many such pages reads each entry once. A question over a table with N settled erases reads up to 2N small objects, 16 at a time.
- A ledger that cannot be read refuses `rtdb.erasure/erases-not-known`: not known now, try again. It is never "no erase" and never "erased". Verus area `settled_erases` proves that a reader of a page without a key then sees the same as with the whole ledger.
- The sketches need no read. The time of the latest erase of each table stays in memory.
- The audit goes on counting a page without a key as clean. To wait until no kept root names one would let a history window, a pin or a kept copy hold X back for as long as it lasts.

**Not done:** a write that asks whether a deadline of its row ended (`asked_row` in `tx/src/transact/adapter_resolve/deadlines.rs`) still takes the masks of its head. It decides without a wait, so its head has to be made whole before, like that of the guards [below](#a-request-that-starts-before-the-erase). No opening leaves a row out until both are built.

## Three checks, read to the end

### A fork that is born on an old root at that moment

**It is safe, in the order above.** No cut has to be closed.

- A birth first pins its root in the parent's manifest, and only then checks again that the root is still published (`pin_fork`).
- If the pin came before step 3 read the parent, step 3 sees the old root among those that the parent keeps, and the erase is not settled.
- If the pin came after it, the second check finds only roots that are published now. Step 3 found each of them clean, and a later root is clean as well, or is recorded as owed.
- If the fork joined the family in between, step 4 finds it, because step 4 is last.
- A fork may still take a cut from before the erase. It reads that cut from a clean root, and the closed units reach it through the entries of the ledger.

So step 4 must never move ahead of step 3. A test has to hold a birth between its pin and its admission.

### A reader that has an older head open

**It is safe only if a running database never drops a row.**

A head in memory can hold erased rows of a root from before the erase, and the end of a key lease does not empty that memory.
If such a head took the shorter masks at its next refresh, an erased row would come back.

So the record counts at an opening only:

1. Read the record of each ledger of the chain.
2. Then choose the root, or check that the root chosen before is still published. If it is not, open again.
3. Keep that X for as long as the database stays open. A refresh adds new erases and never raises X.

A root that is published after the record was written is clean, so the masks that it lacks hide nothing.
A database that stays open for months keeps its rows in memory until it moves, parks or restarts.

### A request that starts before the erase

**This was not among the open questions, and it is the larger part of the work.**
The rows in memory do more than hide. They also answer "was this row erased after position B?" for a reader that saw it at B:

| Who asks | If the row is missing |
|---|---|
| A feed that goes on from a cursor before the erase (`adapter_changes.rs`, `feed.rs`) | the reader is never told, and keeps the erased row |
| A guard or a witness with a basis before the erase (`witness.rs`, `rows.rs`) | a write passes that has to be refused |
| Ordered reads and text statistics at a cut before the erase (`ordered_reads.rs`, `read.rs`) | an answer that should end or be left out is given |
| Row deadlines that were set before the erase (`scan.rs`) | a deadline of an erased row could count again, if its entry is still stored |

So each of them needs one rule: if it starts before the newest settled erase on its own line, it first reads the rows of the ledger from the bucket.
The entries are still there, so nothing is lost. Such a request takes longer, and its rows count against its own memory.
For an inherited erase, the line that counts is the reader's: the position of its resolution, which stays in memory.
To make a forgotten caller impossible, the masks in memory should not answer such a question at all, but return "read the ledger".

## What has to hold before it is built

- A settled erase refuses writes to its unit for ever, also in a fork cut before it and in a restored database. There is a test of the ledger for this (`a_settled_erase_keeps_its_unit_closed_and_moves_no_read_fingerprint`), and no law yet.
- The change that builds it lists each caller of `closed_units()` and of `boundaries()`, with what it may assume.
- The masks of one ledger are not shared between the databases of a node in this step.

## What was not taken

- **To work it out from the receipts and progress records at each opening.** It needs several reads for each erase, and it does not see a fork that joined late.
- **To use the published receipt alone**, as the mark of the earliest unsettled erase does. It is not the proof above.
- **To turn on `eraseRetirement`.** It frees more, and it forgets the closed units.
