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

## Proposal

**Part one: keep the segment.** While `non_erase_at` is set, no path drops the segment that holds the named record. The standing already carries the mark, so this needs no new record.

It is more than the parker's own drop, and each of these has to change with it:

1. The parker, which drops the segment right after its seal.
2. The next erase-only writer. It drops the parked segment when it opens, or records the drop as owed, and its drop pass then takes it. It has to read the mark from the standing, which its grant does not carry today.
3. The next park. It refuses while any drop is owed, so a kept segment would hold that writer `Hot` and the erase that woke it would not finish. The park has to except the kept segments.
4. Every later segment. A drop never overtakes an older segment, so all segments after the kept one stay as well.
5. The restore. It refuses while an older segment is owed, so with two kept segments the only way out would be shut. It has to drop the kept ones in order, oldest first, before it takes its claim.

Until the pool holds no older server, the segment is not safe: an older server knows none of this and drops the segment at its next wake. The database still opens there, so the mixed pool loses the evidence and nothing else.

**What it costs.** A kept segment keeps its key, and the key opens the log copy of each row that the segment holds. An erase of such a row is not complete before the segment goes. The incident for a kept segment near an erase deadline (`SUSPENDED_SEGMENT_UNREAD_TOTAL`) has to cover the parked ones too.

**Part two: an audited act of an operator.** The act names the database, the suspension and the marked position, as the restore order does. It is written with the name of who decided, and it does one of two things:

- **Accept.** The record stands. The mark is cleared, the verified prefix moves to the parked cut, and the segment may go.
- **Undo.** The database is restored to the fence, as today. The segment goes with the restore.

The operator reads the kept records first, under the same audit. The act is refused when the head or the mark is not the one it names. It needs a new event of the standing, so it waits until every server of the pool reads that event.

A park that is refused over a rolled segment needs the same act, and it has to be admitted on a `Hot` head for that.

## Open questions

- Which wins when an erase deadline passes while the segment is kept? This page assumes the erase: the segment goes, and the incident says that the evidence went with it.
- Is a copy of the one record enough? The writer could seal that record alone into an evidence object before it parks. The later segments would then go as they do today, and steps 2 to 5 would not be needed. It would need a new object kind, and an erase would have to reach it.
  This looks like the smaller change.
