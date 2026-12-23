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

**1. An entry for each version that changed the reaction state.**
It lists the changed keys with their new values, or says that a key was removed.
Only reaction state enters: the registry and its stock, the wakes of reactions, and the progress, origin and debt of lanes and places.
Timers of the application never enter, so an erase no longer has to take them out of old checkpoints.

**2. A full copy of the reaction state from time to time.**
It is written when the entries since the last one weigh as much as that copy did.
So all full copies together weigh about as much as all entries, and the total stays within about twice the edits.

**3. No extra object for a small commit.**
The newest entries lie in one value of the slot tree. When they reach 64 KiB, they are sealed as a page of a list, and the value names the list and the full copies.

The state at a version is the last full copy at or below it, with the entries after it up to that version applied in order.

## The questions

**Does one commit edit all lanes of a reaction, or only those of its rows?** Only the lanes that the hashes of its changed rows fall into.
One case wakes every lane of a place: an erase of a row whose images had more than one key value. Its feed names no lane, so each lane has to hear of it.
That is at most 256 edits for a place, and it happens at an erase and not at an ordinary commit.

**How does an erase clear it?** The review writes one full copy at its bar and drops everything before it.
An erased place can stand in the full copy and in an entry, so the search for a place goes through both.
A control leaves the entries out and has to be found by the test.

**What may be trimmed?** Only whole stretches from one full copy to the next.
The anchor of a floor is the last full copy at or below it, and neither it nor an entry after it goes.
So no kept version ever lies between a missing full copy and its entries.
The page sweep follows the list, the newest entries and every full copy. If one of them cannot be read, it deletes nothing in that round.

**What if a writer stops between the entry and the commit?** Nothing changes against today.
The entry is part of the new slot tree. The tree is staged, reserved and named by the head with the same append as the commit, so either both count or neither does.

**How much does a reader read?** One full copy and the entries after it. The entries weigh less than that copy plus one commit, so a restore, a fork, an image and a successor read at most about twice the reaction state.
A restore then writes only the keys that an entry after its version named.

**What has to be proved?** One statement in Lean: the full copy with the entries up to a version equals the fold of the reaction transitions up to that version.
One pure function applies entries, where the last value of a key counts. Writer and readers both call it, and Verus holds it to that model.
The present law of the trim (`RTDB.Reclaim.CheckpointTrim`) is stated again for full copies with entries.

## What stays open

**A full copy of a large state is written by one commit.** With 100,000 waiting places it is about 20 MB, so that one commit takes longer.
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
| New | an entry format, a list page, and the value that names them |
| Gone | the checkpoint rows, the checkpoint in the summary of a slot root, and the scrub of application rows |
| An older build with a new index | refuses it by the number of its format and writes nothing |
| The new build with an old index | refuses it with `behind-schema` and converts nothing |

The owner decides. My recommendation is yes, together with the other rows of the one break, so that the index changes its form once and not twice.
