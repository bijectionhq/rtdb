# Proposal: which readers an erase tells

**This is a proposal. Nothing in it is built, and each part changes a stored format, so the owner decides.**
It was written on 2026-12-23 from the source.

## Recommendation

Build the third part, the labels of an erased sample, with the next change of the instant series family.
Build the first part, labels per table, with the next change of the transaction batch, and not before.
Leave the second part, the inherited erase, as it is until a tenant of a fork reports needless restarts.

No part is worth a change of a stored family on its own.
A family's id is the digest of its message file, so one new field makes every database that an older build opened refuse to open ([who may write a new schema](schema-admission-proposal.md)).
All three gaps tell a reader too much and never too little, so waiting loses no erase.

## The problem

An erase must end the answer and the feed of every reader who may hold the erased row.
A reader who may see some labels only must not learn of an erase of a row that it may not see.
RTDB therefore records the labels that a commit took from readers, and it asks that record when the row itself is gone.
Where the record does not say enough, RTDB tells every reader of labels.
That is the safe side for the erase, and it is a small leak.

What such a reader learns is always the same kind of thing: at some commit, an erase took something that it cannot see.
It never learns the row, its key, its label or how many rows there were.
A public reader without labels is told nothing in any of the three cases.
In a table whose label is the place, the place decides, so none of the three cases arises there.

## 1. Labels per table

**Today.** `rtdb$batches` holds one row per commit, with the labels of everything that the commit wrote, ended or erased, each as its digest under the lineage secret (`batch_label`).
The labels are not split by table.
The record of the commit carries the digests of the ended ones in `ended_labels`, because a replay can no longer read them from the rows.
The embedded engine keeps them per table, so the two engines differ here.

**What a reader learns.** A reader reads label A in tables T and U.
One commit erases a row of T with label B and writes a row of U with label A.
The hosted engine finds A among the labels of the commit and ends the reader's answer over T.
The reader learns that this commit erased a row of T under a label that it does not read.

**Additive form.** The record gets `ended_by_table`, a list of table and labels in strict order, beside `ended_labels`.
The batch row gets an optional column with the same content for ended labels only.
`ended_labels` and the column `labels` stay as they are, because the projected position counts by them.

| Case | What happens |
|---|---|
| New build, old row | The column is absent, and the labels of the whole commit decide, as today |
| Old build, new row | It would skip the column and decide by the whole commit, as today. It never gets that far, because it refuses the family id |
| Old build merges the file | It would write the row without the column, which falls back to today's answer |
| The unknown label in `ended_labels` | It stays the answer for every table that the new list does not name |

**Cost.** One table name and its labels for each table with visibility in which a commit ends a row.
A commit of one table pays about the length of the table name.
No read gets slower, since the same row is read.

**Recommendation.** Build it when the transaction batch changes for another reason.
It needs a commit that erases in one table and uses the reader's label in another, which is rare.

## 2. The inherited erase

**Today.** When an ancestor erases a unit, its forks hide the inherited rows at once, through the mask of the lineage.
The record that reflects the mask in the fork names the ancestors and the positions, and no label.
At that point the fork can no longer read the labels of the rows.

**What a reader learns.** Every reader of labels in the fork is told at the version of that record, whatever labels the erased rows had.
It learns that an ancestor erased something in the table that it follows, at about that time.

**Additive form.** The ancestor writes the labels that it took beside the erase, in the ledger entry that its forks read, and the fork copies them into its own batch row.

| Case | What happens |
|---|---|
| New fork, old ledger entry | No labels are stated, and every reader of labels is told, as today |
| Old fork, new ledger entry | It would skip the labels and tell every reader of labels, as today |
| Rows that the fork moved to another label | The ancestor does not know that label. The fork has to add the labels of its own later versions before it hides them, or state that the labels are unknown |

**Cost.** The ledger entry outlives the rows, and labels in it would too.
A label can be personal data, for example when it names a tenant or a person, and the ledger is what remains after an erase.
A keyed digest of the label would hide it, and then the fork needs the key of the ancestor.

**Recommendation.** Do not build it now.
The gain is a restart that some readers of a fork do not need, and the price is a label that survives its erase.

## 3. The erase of a series sample

**Today.** The batch of the erasing commit names the labels of the samples, by their digests, since `edeeae8418`.
So the projected position of a reader moves when its samples go.
The notice of the erase does not use that yet: an older build wrote batches that do not name them, and nothing in the batch says which build wrote it.
The manifest of the series keeps the marks of each table, `ErasedTable`, with the versions at which the table lost a sample. It names neither the place nor a label, because each can name a person.

**What a reader learns.** Every reader of labels that follows the place is told of the erase, also when all samples that went had labels that it does not read.

**Additive form.** `ErasedTable` gets `repeated bytes labels` in strict order and `bool labels_stated`.
The author and each replay compute them from the samples that they remove (`InstantSeriesManifest::close_at`), so nothing more has to be in the log.
A second erase in the same table joins its labels to the held ones, because a feed may stand below both.
The join of a stated and an unstated mark is unstated.
The closing of an inherited erase goes through the same function, so a fork gets the labels of its inherited samples with no label in any ledger.

| Case | What happens |
|---|---|
| New build, old mark | `labels_stated` is false, and every reader of labels is told, as today |
| Old build, new mark | It would skip both fields and tell every reader of labels. When it writes the manifest again it drops both fields together, which gives an old mark. It never gets that far either, because the transaction batch imports the family |
| Mark below the feed floor | It is removed as today, with its labels |

**Cost.** The distinct labels of the lost samples per place, until the feed floor passes the erase.
A cap is needed, for example 64 labels for one place; a mark above it is unstated.
The labels are in the manifest and not in the ledger, and they leave it with the mark.

**Recommendation.** Build it with the next change of `instant_series.proto`.
It closes the gap for a table whose places hold samples of several labels, and it also closes the inherited case for series.

## What does not work

- Marking the labels in the existing column with a prefix for the table or for the build. An older reader compares labels byte for byte, so it would miss an erase that concerns it. That is the wrong side.
- Taking the build from the seat of the writer. A replacement or a fork holds batches of builds that its own log does not name.
- Leaving the notice out where the labels are unknown. A reader would keep a row that is erased.
