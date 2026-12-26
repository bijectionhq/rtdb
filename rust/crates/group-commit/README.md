# RTDB WAL group commit

`GroupCommitPipeline<T>` batches ordered WAL records behind one durability
barrier per group. It owns no clock, thread or file. The caller supplies
monotonic microseconds, encoded lengths and I/O completions. All operations
use the existing storage boundary described in the
[storage model](../../../dev/architecture/storage.md).

## Driving the pipeline

1. **Collecting**. Call `enqueue(item, byte_len, now_micros)` to get a ticket.
   The first ticket is 1. Zero means no ticket, including admission refused
   after `u64::MAX`. Limit outstanding submissions at the caller if needed.
   The batch limits do not bound the backlog.
2. **Flushing**. Poll `poll_ready_to_flush(now_micros)` after enqueue and on
   timer wakeups. Write the returned items in order. Call `mark_flushed` only
   after every byte has been written, or `mark_flush_failed` on error.
3. **Syncing**. Call `poll_ready_to_sync()` to claim the written group and
   submit one barrier. Only `mark_synced(id)` releases its tickets as durable.
   On failure call `mark_sync_failed(id, reason)` and report the failure to
   the tickets in `failure.batch_id.tickets()`.

Poll again after each completion. Claiming a barrier frees the write slot.
While group A syncs, B can write and C can collect. If B finishes first, it
holds the write slot until A retires. A's barrier only acknowledges A, even
if the device also persisted some of B. Duplicate or wrong-stage completions
leave the slots unchanged. Route completions to their originating pipeline.

A group becomes ready at either cap, when the next record cannot fit, or
when the oldest record reaches `max_wait_micros`. An oversized record travels
alone. A zero cap makes every group a singleton. Zero wait makes a nonempty
group ready at the next poll. `next_flush_micros()` returns zero for a full
group, a deadline for a partial group, or `None` if empty or blocked on a
write. The timer bounds collection delay given a free slot and timely polls.

## Synchronous leader and followers

```rust
use rtdb_group_commit::{CommitError, GroupCommitConfig, GroupCommitRunner, MockWalSink};

fn main() -> Result<(), CommitError> {
    let mut leader = GroupCommitRunner::new(
        GroupCommitConfig { max_batch_items: 2, ..Default::default() },
        MockWalSink::new(5, 800),
    );
    let sender = leader.sender();
    let first = sender.enqueue(b"first".to_vec(), 5, 10)?;
    let second = sender.enqueue(b"second".to_vec(), 6, 11)?;
    assert_eq!(leader.drive_ready(11)?, 1);
    assert!(first.wait()? < second.wait()?);
    assert_eq!(leader.sink().sync_calls(), 1);
    Ok(())
}
```

Clone a `CommitSender` for each producer. The caller wakes the leader on new
work and timer expiry. `drive_ready` drains ready groups at the supplied time
and stops on the first error. This driver calls `DurableWalSink::flush` and
`sync` serially with the queue unlocked. Followers can enqueue through either
call and share one completion per group. Wait on a follower thread or after
driving the leader. Dropping a waiter leaves the write queued. Dropping the
leader releases outstanding waiters with `CommitError::Stopped`.

## Failures and integration

A failure retires only its own group. The watermark is the last ticket in
the contiguous durable prefix, initially zero. After a gap, successful
successors still get their own acknowledgements. They cannot move the
watermark past the gap.

A failed barrier leaves the on-disk outcome uncertain. Stop issuing I/O and
reconcile the WAL before resuming. Preserve the adapter's publication lock,
replay and recovery rules. After a crash, recover from the WAL and start a
fresh pipeline. In-memory tickets are local to one run.

- The writer owns framing, sequence state and durability.
- The [completion-driven WAL](../uring-shell/src/wal_driver.rs)
  already owns its barrier. Use its durable event to complete a submitted
  group and avoid issuing a second barrier. A backend that exposes write
  and sync separately can use both pipeline slots concurrently.

## Accounting

`total_commits` counts acknowledged tickets. `avg_batch_size` and
`max_batch_size` describe successful groups. `total_fsyncs` counts issued
barriers, including pending and failed attempts. `fsync_amplification_saved`
counts calls saved against one per acknowledged ticket, floored at zero.

The [concurrent case](tests/group_commit.rs) schedules ten producers with
50 outstanding tickets each. With 100 records per group, it expects five
syncs instead of 500, a 100× reduction in barrier calls. `MockWalSink`
charges virtual microseconds per write and sync, and discards staged data
on an injected error. Device throughput and crash recovery require separate
measurements on a real adapter.
