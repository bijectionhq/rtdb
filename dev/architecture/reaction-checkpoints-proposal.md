# Proposal: a commit keeps its reaction edits, not a copy of the reaction state

**This is a proposal, and nothing in it is built.** It was written on 2026-12-23 from the source.
Nothing was compiled, run or measured, and every size is computed from the types or estimated.

- **Asked:** may the deadline index store what each commit changed in the state of the reactions, and a full copy of that state only now and then?
- **It costs** a new stored form of the deadline index. A build refuses an index of the other form by name, so it belongs in the one [format break before the first data](format-changes-before-first-data.md).
- **It repairs** an index that grows by an estimated 150 to 300 KB for each commit that a reaction observes, for as long as a restore may go back to it.
- **Without it** the page sweep still removes what no checkpoint names. What the checkpoints name stays, and that is the larger part.

**The measure:** what stays for good per commit is bounded by what the commit changed. It does not grow with the size of the reaction state, the number of lanes or the age of the database.

## What is stored today

The deadline index is one copy-on-write tree of slots.
It holds the timers of the application, the registry of reactions, the wake of each lane, and how far each lane has read.

When a commit wakes, consumes, enrolls or withdraws a reaction, the index records a checkpoint: the version of the commit and the digest of the whole tree as it was then (`record_reaction_cut`).
Four operations read these checkpoints to learn the state at an exact version: a restore, a continuing fork, an exported image, and the successor of a declared loss.
They have to be exact. **A consumed wake must not come back, and one that was still owed must not be lost.**

A checkpoint pins every page that its tree reaches. Two neighbouring trees share all but the changed pages, so each commit pins at least one new leaf and the path to it.
A leaf holds up to 2,048 rows, and it holds application timers beside the lanes.
So one woken lane keeps thousands of rows that did not change.

## The form

Three kinds of rows in the slot tree that exists today. There is no new kind of object and no list to keep.

| Row | Holds |
|---|---|
| **Edit**, one for each changed key and version | the new value of the key, or that it was removed |
| **Cut**, one for each version that changed the reaction state | how many bytes of edits were written up to it |
| **Copy**, one from time to time | the root of a tree that holds the whole reaction state at that version, and its weight |

**1. An edit is written with the change itself.**
Only reaction state enters: the registry and its stock, the wakes of reactions, and the progress and origin of lanes and places.
Timers of the application never enter, so an erase no longer has to take them out of old checkpoints.
Debt is worked out from the rest, so it does not enter either.

**2. A change without a version waits under its key.**
The due runner fires a wake between two commits, and no version belongs to that. The next cut takes such changes with it.

**3. A copy is due when the edits since the last copy weigh as much as that copy, and at least 64 KiB.**
A new copy weighs at most as much as the copy before it and the edits since, which is at most twice those edits.
So all copies together weigh at most twice as much as all edits, and all three kinds of rows about three times. It is less in fact, because a copy shares every page with the one before it that no edit touched.

The state at a version is the last copy at or below it, with the edits after it up to that version. For each key the newest edit counts.

This replaces the first draft of this page, which sealed edits into pages of a list.
Edits as rows need no second structure, and a trim or a sweep reads them as it reads every other row.
The price is that an edit row repeats its key. It is estimated, not measured.

## The questions

**Does one commit edit all lanes of a reaction, or only those of its rows?** Only the lanes that the hashes of its changed rows fall into.
One case wakes every lane of a place: an erase of a row whose images had more than one key value. Its feed names no lane, so each lane has to hear of it.
That is at most 256 edits for a place, and it happens at an erase and not at an ordinary commit.

**How does an erase clear it?** The review writes one copy at its bar and drops every cut and copy before it and every edit up to it.
An erased place can stand in the copy, in an edit and in a change that waits for its version, so the search for a place goes through all three.
A control leaves the edits out and has to be found by the test.

**What may be trimmed?** Only what lies before a copy.
The anchor of a floor is the last copy at or below the newest cut that the floor still needs. Neither it nor an edit after it goes.
So no kept version ever lies between a missing copy and its edits. Where there is no copy yet, nothing is trimmed.
The page sweep follows the slot tree, which holds the edits, and the tree of every copy. If one of them cannot be read, it deletes nothing in that round.

**What if a writer stops between the edit and the commit?** Nothing changes against today.
The edit is part of the new slot tree. The tree is staged, reserved and named by the head with the same append as the commit, so either both count or neither does.

**How much does a reader read?** One copy and the edits after it. The edits weigh less than that copy, or less than 64 KiB, plus one commit.
So a restore, a fork, an image and a successor read at most twice the weight of the last copy, or that copy and 64 KiB, and the edits of one commit.
A restore then writes only the keys whose value differs from the state it returns to.

**What has to be proved?** One statement in Lean: the copy with the edits up to a version equals the fold of the reaction transitions up to that version.
One pure function applies edits, where the newest value of a key counts. The writer calls it to make a copy, every reader calls it to read a version, and Verus holds it to that model.
The present law of the trim (`RTDB.Reclaim.CheckpointTrim`) is stated again for copies with edits.

## What stays open

**A copy is written by one commit.** It writes only the pages that changed since the copy before, but with edits spread over 100,000 waiting places that can be all of them, about 20 MB. So that one commit takes longer.
It could be written ahead in the background instead, over several commits. I would build the simple form first and measure it.

## The other ways

| Way | Why not |
|---|---|
| Only sweep the pages that nothing names | Built already. It leaves every page that a checkpoint names. |
| Take a checkpoint only when a wake is consumed | A wake that is owed at a version between two checkpoints would be lost or repeated by a restore to it, for reactions on whole tables and families. The erase review also reads from the checkpoint which versions a wake has observed. And each consumed wake still pins a leaf. |
| Keep the reactions in a tree of their own | The timers no longer lie in the leaves, but each commit still pins a leaf of other lanes. |
| Fewer checkpoints with a coarser restore | A restore would no longer be exact, and a consumed wake could come back. |

## The change of the format

| | |
|---|---|
| New | the edit rows, the copy rows, the rows of changes that wait for a version, and another value in the cut rows |
| Gone | the root digest in the cut rows, the checkpoint in the summary of a slot root, and the scrub of application rows |
| An older build with a new index | refuses it by the number of its format and writes nothing |
| The new build with an old index | refuses it with `behind-schema` and converts nothing |

The owner decides. My recommendation is yes, together with the other rows of the one break, so that the index changes its form once and not twice.
