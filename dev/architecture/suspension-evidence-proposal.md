# Proposal: what happens to a record that a suspension should not hold

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source.

## What happens today

- A suspended database admits only erasure. A park reads the records after the suspension's fence, and it seals the position of the first one that did more as `non_erase_at` in the standing.
- That mark blocks every resume. Only a restore clears it, or the end of the database.
- The mark names a position and nothing else. The park then drops the segment that holds the record, so nobody can read what the record did. Its rows are in the parked root, where they look like any others.
- If the writer rolled after the record, the segment is in its tail instead. The writer then keeps the segment and refuses the park with `rtdb/park-tail-retained`.
  A resume and a restore both need a parked head, so such a database has no way out at all. A failover reads the same segment and refuses again.
- A restore to the fence ends the suspension and hides the record's rows.
- That restore undoes no erase. The parked root already holds every erase from after the fence, and the restore's cap hides assertions and never an erase event. The restore also reads the erase ledgers afresh before it cuts its marker, and refuses to finish on an older reading.

## Where such a record comes from

- The fence of a suspension is the cut of its park. That park drains the admitted writes and fences the segment first, so no record from before the suspension lies past the fence.
- Only an erase-only writer appends past the fence. It admits a request by what it asks for, and it reads each record before it appends it.
- Until 2026-12-23 that reading covered control records alone. The record of a client's erase was not read, so an erase whose record committed something else would have passed. No such erase is known.
- One version recorded the lapse of a turn under a suspension. A server that parks the database and counts every turn event as more than erasure marks that record.
- So such a record needs a defect or a server of another version. A current writer refuses it with `rtdb/suspended` before the append.

## Recommended way out

**The writer seals a copy of the one record, and then lets the segment go.** It needs no new event of the standing and no act of an operator. The park succeeds again, and the restore to the fence is the way out that exists today.

1. The scan of a rolled segment finds the first record past the fence that is more than erasure. The writer stores the opened record, its position and the seal of its batch as one object, `data/<domain>/adapter-seals/<db>/suspended/<position>`.
   The directory exists, its objects are sealed under the database's keyring, and the disposal of the database sweeps it.
2. Once the object is stored, the segment counts as read, and the drop takes it as it does today.
3. The park lists that directory past the fence. It seals the first position that it finds there or in the log as `non_erase_at`. A writer that stopped after the drop and before the park therefore loses nothing: the next writer lists the same object.
4. A park that finds the record in its own segment stores the copy as well, before its seal.
5. The restore that ends the suspension deletes the copies after it shows its head.
6. A copy can hold rows. An erase that is admitted while a copy exists counts it among what it has to destroy. When the deadline of an open erase is near, the writer deletes the copy and raises the incident that a kept segment raises today. The erase wins over the evidence.

**What is lost.** Only the first such record is kept. Later ones in the same segment go with it, and the restore to the fence hides them all.

**Size.** About a day: the write and the list in `suspension.rs`, the park's mark, the two deletions, and one test that stops between each two steps.

**What an older server does.** It knows the family of the object, so it neither refuses nor deletes it. It does not list it either.
If it takes the database over after the drop and before the park, it finds nothing past the fence and parks without the mark. A resume is then allowed over the record.
So the drop in step 2 stays off until every server of the pool lists the copies, by a constant like the one for lapses (`LAPSES_COUNT_AS_ERASURE_EVERYWHERE`). Until then the segment is kept as today, and the database stays stuck as today.
Steps 1 and 4 can run from the start.

**When to build it.** A current writer cannot cause this state, so nothing urgent waits for it. It is worth the day if a database is found in this state, or before suspensions are used with servers of two versions.

## Considered and not recommended

- **Keep the segment through the park, the next wakes and the restore.** Five paths would change with it: the parker's drop, the drop of the next erase-only writer, the park's refusal over an owed drop, the order of all later segments, and the restore. Every kept segment also keeps the key of each row that it holds.
- **An act of an operator that accepts the record or undoes it.** Undoing is the restore that exists. Accepting makes a write stand that the suspension should have refused, and it needs a new event that every server of the pool reads.

## For the owner to decide

- Whether to build the copy now, or to wait until a database is found in this state.
- Whether the erase wins over the evidence, as this page assumes.
