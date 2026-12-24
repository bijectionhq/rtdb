# Proposal: an erase that is done needs less memory

**The record is built, and an opening leaves the rows of settled erases in the ledger.** Nothing was run yet.
[What is built](#what-is-built) says where it stands, and [what an opening needed](#what-an-opening-needed) says who reads the rows from the bucket.
It was written on 2026-12-23 from the source. Nothing was run, and every size is an estimate.

## Recommendation

Add one small record for each settled erase of a database: "every erase through position X is settled".
A database that opens after that record was written keeps the closed units of those erases, and leaves their rows in the bucket.

- **It saves** memory: an erase of a unit of its own that carried one row of one version costs 1,728 bytes today and 768 after it, of which 576 belong to its entry, its place in the family and its own list of units. A row that shares its unit with others costs about nothing. The default of 256 MiB then holds about 350,000 such erases in place of 150,000.
- **It costs** one new stored record, one more read for each ledger at an opening, and a longer read for a request that starts before an old erase.
- **It can wait.** The record only adds something, and a missing one means "nothing is settled". So it can come at any later time and closes no database.
- **When:** once `rtdb_erase_ledger_filling_total` rises in a real deployment. Until then the operator can raise `domainStorage.eraseLedgerBytes`.

It is not the setting `domainStorage.eraseRetirement`. That one takes whole entries out of the ledger, so older cursors and guards expire for every table ([The setting that shortens a ledger](erasure.md#the-setting-that-shortens-a-ledger)).

## The problem

A database holds the masks of every erase that it and its ancestors ever recorded ([How large an erase ledger may grow](erasure.md#how-large-an-erase-ledger-may-grow)).
They never shrink, and a full ledger refuses each new erase.
Most of a mask is of no use once the purge has ended: no stored file holds the row any more, so there is nothing left to hide.

The closed unit is of use for ever. It is what refuses a later write under the erased unit, also in a fork that was cut before the erase and in a restored database.

## The record

| | |
|---|---|
| Name | one marker for each settled entry, in the ledger of its issuer. The name gives the position X, inverted so that the newest comes first where a provider lists by name, the number of the entry at X, and a random part |
| Content | for each database of the family the roots that count as clean, and from which log position on every later root does ([below](#which-roots-count)) |
| Written by | the collector, which creates the next marker. The newest one that opens is X |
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
| The record: a marker for each settled entry, of which the newest that opens counts. A disposal ends its writers with those of the ledger | `settled::{frontier, raise}`, `data/<domain>/erase-ledger/settled/<database>/<inverted position>.<number>.<random>` |
| Which roots of a database count as clean | `settled::{Kept, NoOlderUploads, RootPastErases}`, `roots::carried` |
| The readings | `Reclamation::review_in_order`, for the record and for the retirement alike |
| The opening: the marker first, then whether its root is published | `ErasureReader::leave_settled`, `settled::opening`, `leave_settled_rows` in `writer/src/pipeline/erasure.rs` |
| When | each collection of a database, and the timer that reviews an archived erase asks for one while X is below that erase |

The markers are swept together with the ledger, never before it.
A ledger that retired entries before this record existed is never settled, because its first entry is gone. No such ledger exists.
The record goes to no recovery point, so a database that is opened from one finds nothing settled.
A fork that registers after the receipt is in none of its records. It answers by its birth, which the walks of the erase prove, or by its settled end, and its images are read like those of the others.
The successor of a declared loss and a fork as of a time answer by their birth too. Their own lineage register names the root that they were born with, by its owner, position and digest (`BornOn::source`). It takes one birth and never another, and it stays after the birth object and the parent are gone. The successor of a database that never published a root was born with no rows, and its register says that too.
Without this, a customer who branches often would never have a settled erase.
With retirement on, an entry that names versions waits for one review more where a database joined during this one.
It also waits for a database that has no head yet, because nobody can say which deadlines that one will be born with.
Both waits end: a birth gets its head, or its timer ends the id and the disposal of the id settles.
Because nothing is fenced for the record, it also waits until the images of every relative were read or the relative is gone.
Two things of the retirement are not asked: its windows, and that an erase which the entry resolves is retired.

## Which roots count

The review of an erase reads the images for that erase only. That says nothing of an earlier one.
So the marker of X carries the proof along. For each database of the family it names the roots that the review kept and that the marker before it admits, and the position from which later roots count.

- **A listed root** is clean of every erase through X.
- **A later root** is one above every root that the review read. It counts if the marker could admit all of those, and if the register names it as published after the marker was read. That a later root adds nothing to the roots under it is a value of its own, `NoOlderUploads`. Only the review of the images makes it, once no upload that can lack the mask is open and an audit judged each pending and each owed root.
- **Any other root** does not count. Neither does any later one then, because it can name the same files.
- **A database that the marker does not name** was born after it. It is judged by the root in its birth record: all of its roots count, or none.
- **A database that the review did not read** is named with nothing.

`RootPastErases` is the answer about one root. It names that root, so the answer about a root that was prewarmed does not fit another one that the writer then opens. The ledger is read whole in that case.
A filtered fork asks the same before it opens an older root of its parent.

A marker that opens without a body, belongs to another ledger or does not follow the one before it is refused with `rtdb.multi/erase-ledger`. It is never taken for "nothing is kept".
The review then stops and raises nothing. An opening goes on and reads every row.
A marker whose writer stopped before it published the key opens for nobody. The review of its erase is made again under another name.

Verus area `settled_erases` proves that each root that a marker admits is clean of every erase through its own, if the marker before was right and the review found each kept root clean of its own erase.

## What an opening needed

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
- The rows of learned models are always read at the opening (`asks_beside_files`). A lifecycle row names its model, and a fork from a cut before the erase keeps that row although no file has the model.
- A recorded answer from before a settled erase of a table that it read is refused, and the caller reads again (`check_answer_erasure`).
- The capture of a hold reads old roots, so it takes every row for itself (`whole_masks_of`).
- The sketches need no read. The time of the latest erase of each table stays in memory.
- The audit goes on counting a page without a key as clean. To wait until no kept root names one would let a history window, a pin or a kept copy hold X back for as long as it lasts.

A write that asks whether a deadline of its row ended (`asked_row` in `tx/src/transact/adapter_resolve/deadlines.rs`) needs no read. It judges the versions that the files hold, and they hold none that a settled erase names. The names only spared it a read, so rows that were left out count as "may be this one" there.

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

1. Read the marker of each ledger of the chain.
2. Then ask the register whether the root chosen before is published, and the marker whether it admits that root. If it does not, or if one of the two is not known, leave nothing out. A birth root leaves nothing out either.
3. Keep that X for as long as the database stays open. A refresh adds new erases and never raises X. Another root is asked about anew.

The masks that such a root lacks hide nothing in it.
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
To make a forgotten caller impossible, the masks in memory do not answer such a question at all: `LineageErasures::named_rows` gives the rows only if no entry that the question is about was left out, and else that entry (`LeftInLedger`).
This covers each reader of the named rows. The masks that hide a version (`table`, `slot`, `erases`) can still be asked without it, and they stay right, because no file holds a version that a settled erase names.

What each of them does with that answer:

| Who asks | What it does |
|---|---|
| A feed from a cursor before the erase | reads the rows from the bucket for the page (`CapturedHead::telling`). A caller that forgets it gets an expired cursor or "not known now", never silence |
| A guard or a witness with a basis before the erase | is refused like one before a retired entry, and its reader reads again. A write decides without a wait, so it reads no bucket |
| A claim, a closing that may reach the table, a read that opened before the erase | takes it that the erase may have taken the row |
| Published text statistics before the erase | are left out, and the exact summary answers |
| A reaction whose source is older than the erase | reads the rows from the bucket once for each gate. The log can still name the row, and no reaction fires for an erased one |

An entry that was retired before this was built says nothing here. There are no users, so an installation is reset.

## What has to hold before it is built

- A settled erase refuses writes to its unit for ever, also in a fork cut before it and in a restored database. There is a test of the ledger for this (`a_settled_erase_keeps_its_unit_closed_and_moves_no_read_fingerprint`), and no law yet.
- The change that builds it lists each caller of `closed_units()` and of `boundaries()`, with what it may assume.
- The masks of one ledger are not shared between the databases of a node in this step.

## What was not taken

- **To work it out from the receipts and progress records at each opening.** It needs several reads for each erase, and it does not see a fork that joined late.
- **To use the published receipt alone**, as the mark of the earliest unsettled erase does. It is not the proof above.
- **To turn on `eraseRetirement`.** It frees more, and it expires older cursors and guards for every table.
