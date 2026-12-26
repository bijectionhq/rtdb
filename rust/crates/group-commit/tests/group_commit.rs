#![forbid(unsafe_code)]

use std::{
    io,
    sync::{Arc, Barrier},
    thread,
};

use rtdb_group_commit::{
    CommitError, CommitTicket, DurableWalSink, FailureStage, FlushBatch, GroupCommitConfig,
    GroupCommitPipeline, GroupCommitRunner, MockWalSink, PipelineMetrics, SyncBatchId,
};

const CONFIG: GroupCommitConfig = GroupCommitConfig {
    max_batch_items: 3,
    max_batch_bytes: 10,
    max_wait_micros: 50,
};

#[test]
fn item_limit_seals_a_group_but_only_sync_releases_it() {
    let mut pipe = GroupCommitPipeline::new(CONFIG);
    assert_eq!(pipe.metrics(), PipelineMetrics::default());
    let first = pipe.enqueue("a", 1, 0);
    let second = pipe.enqueue("b", 1, 1);
    assert!(pipe.poll_ready_to_flush(1).is_none());
    let third = pipe.enqueue("c", 1, 2);
    let batch = pipe.poll_ready_to_flush(2).unwrap();
    assert_eq!(batch.items, ["a", "b", "c"]);
    assert_eq!(batch.byte_len, 3);

    let id = batch.batch_id;
    assert!(pipe.poll_ready_to_sync().is_none());
    assert!(pipe.mark_synced(id).is_empty());
    assert!(pipe.mark_flushed(id));
    assert!(!pipe.mark_flushed(id));
    assert_eq!(pipe.durable_ticket_watermark(), CommitTicket::NONE);
    assert_eq!(pipe.poll_ready_to_sync(), Some(id));
    assert!(pipe.poll_ready_to_sync().is_none());
    assert_eq!(pipe.metrics().total_commits, 0);
    assert_eq!(pipe.mark_synced(id), [first, second, third]);
    assert!(pipe.mark_synced(id).is_empty());
    assert_eq!(pipe.durable_ticket_watermark(), third);
    assert_eq!(pipe.metrics().total_fsyncs, 1);
}

#[test]
fn byte_limit_seals_exact_fits_and_splits_before_overflow() {
    let mut pipe = GroupCommitPipeline::new(CONFIG);
    pipe.enqueue('a', 6, 0);
    assert!(pipe.poll_ready_to_flush(0).is_none());
    pipe.enqueue('b', 4, 0);
    let exact = pipe.poll_ready_to_flush(0).unwrap();
    assert_eq!(exact.items, ['a', 'b']);
    assert_eq!(exact.byte_len, 10);
    assert!(pipe.mark_flushed(exact.batch_id));
    let first = pipe.poll_ready_to_sync().unwrap();

    pipe.enqueue('c', 7, 1);
    pipe.enqueue('d', 4, 2);
    let split = pipe.poll_ready_to_flush(2).unwrap();
    assert_eq!(split.items, ['c']);
    assert_eq!(split.byte_len, 7);
    assert!(pipe.mark_flushed(split.batch_id));
    assert_eq!(pipe.mark_synced(first).len(), 2);
    let second = pipe.poll_ready_to_sync().unwrap();
    assert_eq!(pipe.next_flush_micros(), Some(52));
    pipe.enqueue('e', usize::MAX, 3);
    let tail = pipe.poll_ready_to_flush(3).unwrap();
    assert_eq!(tail.items, ['d']);
    assert!(pipe.mark_flushed(tail.batch_id));
    assert_eq!(pipe.mark_synced(second).len(), 1);
    assert_eq!(pipe.poll_ready_to_sync(), Some(tail.batch_id));
    pipe.enqueue('f', 0, 4);
    let oversized = pipe.poll_ready_to_flush(4).unwrap();
    assert_eq!(oversized.items, ['e']);
    assert_eq!(oversized.byte_len, usize::MAX);
}

#[test]
fn timer_runs_from_the_oldest_item_and_never_flushes_an_empty_group() {
    let mut pipe = GroupCommitPipeline::new(CONFIG);
    assert_eq!(pipe.next_flush_micros(), None);
    assert!(pipe.poll_ready_to_flush(u64::MAX).is_none());
    pipe.enqueue(10, 0, 100);
    pipe.enqueue(11, 0, 149);
    assert_eq!(pipe.next_flush_micros(), Some(150));
    assert!(pipe.poll_ready_to_flush(149).is_none());
    let batch = pipe.poll_ready_to_flush(150).unwrap();
    assert_eq!(batch.items, [10, 11]);
    assert!(pipe.mark_flushed(batch.batch_id));
    assert_eq!(pipe.poll_ready_to_sync(), Some(batch.batch_id));
    assert!(pipe.poll_ready_to_flush(u64::MAX).is_none());
}

#[test]
fn collecting_flushing_and_syncing_overlap_without_overtaking() {
    let mut pipe = GroupCommitPipeline::new(GroupCommitConfig {
        max_batch_items: 2,
        ..CONFIG
    });
    let a = pipe.enqueue('a', 1, 0);
    let b = pipe.enqueue('b', 1, 0);
    let first = pipe.poll_ready_to_flush(0).unwrap().batch_id;
    let c = pipe.enqueue('c', 1, 1);
    assert!(pipe.mark_flushed(first));
    assert_eq!(pipe.poll_ready_to_sync(), Some(first));
    let d = pipe.enqueue('d', 1, 2);
    let second = pipe.poll_ready_to_flush(2).unwrap().batch_id;

    // First is syncing and second is still writing. Admit a whole third group.
    let e = pipe.enqueue('e', 1, 3);
    let f = pipe.enqueue('f', 1, 3);
    assert_eq!([a, b, c, d, e, f], [1, 2, 3, 4, 5, 6].map(CommitTicket));
    assert!(!pipe.mark_flushed(first));
    assert!(pipe.mark_synced(second).is_empty());
    assert!(pipe.mark_sync_failed(second, "wrong slot").is_none());
    assert!(pipe.poll_ready_to_flush(3).is_none());
    assert!(pipe.mark_flushed(second));
    assert!(pipe.poll_ready_to_sync().is_none());
    assert!(pipe.poll_ready_to_flush(3).is_none());

    assert_eq!(pipe.mark_synced(first), [a, b]);
    assert_eq!(pipe.poll_ready_to_sync(), Some(second));
    let third = pipe.poll_ready_to_flush(3).unwrap();
    assert_eq!(third.items, ['e', 'f']);
    assert!(pipe.mark_synced(first).is_empty());
    assert!(pipe.mark_flushed(third.batch_id));
    assert_eq!(pipe.mark_synced(second), [c, d]);
    assert_eq!(pipe.poll_ready_to_sync(), Some(third.batch_id));
    assert_eq!(pipe.mark_synced(third.batch_id), [e, f]);
    assert_eq!(pipe.durable_ticket_watermark(), f);
}

#[test]
fn failed_barrier_leaves_both_newer_stages_intact() {
    let mut pipe = GroupCommitPipeline::new(GroupCommitConfig {
        max_batch_items: 1,
        ..CONFIG
    });
    let a = pipe.enqueue('a', 1, 0);
    let first = pipe.poll_ready_to_flush(0).unwrap().batch_id;
    assert!(pipe.mark_flushed(first));
    assert_eq!(pipe.poll_ready_to_sync(), Some(first));
    let b = pipe.enqueue('b', 1, 0);
    let second = pipe.poll_ready_to_flush(0).unwrap().batch_id;
    assert!(pipe.mark_flushed(second));
    let c = pipe.enqueue('c', 1, 0);

    let failed = pipe.mark_sync_failed(first, "disk error").unwrap();
    assert_eq!(failed.batch_id.tickets().collect::<Vec<_>>(), [a]);
    assert_eq!(failed.reason, "disk error");
    assert!(pipe.mark_sync_failed(first, "duplicate").is_none());
    assert_eq!(pipe.poll_ready_to_sync(), Some(second));
    assert!(pipe.mark_synced(first).is_empty());
    let third = pipe.poll_ready_to_flush(0).unwrap().batch_id;
    assert_eq!(pipe.mark_synced(second), [b]);
    assert!(pipe.mark_flushed(third));
    assert_eq!(pipe.poll_ready_to_sync(), Some(third));
    assert_eq!(pipe.mark_synced(third), [c]);
    assert_eq!(pipe.durable_ticket_watermark(), CommitTicket::NONE);
    assert_eq!(pipe.metrics().total_commits, 2);
}

#[test]
fn failed_write_never_gets_a_barrier_or_disturbs_the_earlier_sync() {
    let mut pipe = GroupCommitPipeline::new(GroupCommitConfig {
        max_wait_micros: 0,
        ..CONFIG
    });
    let a = pipe.enqueue('a', 1, 1);
    let first = pipe.poll_ready_to_flush(1).unwrap().batch_id;
    assert!(pipe.mark_flushed(first));
    assert_eq!(pipe.poll_ready_to_sync(), Some(first));
    pipe.enqueue('b', 1, 2);
    let second = pipe.poll_ready_to_flush(2).unwrap().batch_id;
    assert!(pipe.mark_flush_failed(first, "stale").is_none());
    let failed = pipe.mark_flush_failed(second, "short write").unwrap();
    assert_eq!(failed.stage, FailureStage::Flush);
    assert_eq!(failed.batch_id, second);
    assert_eq!(pipe.mark_synced(first), [a]);
    assert_eq!(pipe.durable_ticket_watermark(), a);
    assert!(pipe.poll_ready_to_sync().is_none());
    assert_eq!(pipe.metrics().total_fsyncs, 1);
}

// Rendezvous before and after each wave of submissions. The leader cannot
// complete its first barrier until all 500 tickets are outstanding.
struct CoordinatedSink {
    wal: MockWalSink<u64>,
    wave: Arc<Barrier>,
}

impl DurableWalSink for CoordinatedSink {
    type Item = u64;

    fn flush(&mut self, batch: FlushBatch<u64>) -> io::Result<()> {
        if self.wal.sync_calls() == 0 {
            self.wave.wait();
            self.wave.wait();
        }
        self.wal.flush(batch)
    }

    fn sync(&mut self, id: SyncBatchId) -> io::Result<()> {
        if self.wal.sync_calls() == 0 {
            self.wave.wait();
            self.wave.wait();
        }
        self.wal.sync(id)
    }
}

#[test]
fn five_hundred_concurrent_commits_share_five_fsyncs() {
    thread::scope(|scope| {
        let wave = Arc::new(Barrier::new(11));
        let sink = CoordinatedSink {
            wal: MockWalSink::new(5, 800),
            wave: wave.clone(),
        };
        let config = GroupCommitConfig {
            max_batch_items: 100,
            max_batch_bytes: 4096,
            max_wait_micros: 200,
        };
        let mut runner = GroupCommitRunner::new(config, sink);
        let mut followers = Vec::new();
        for producer in 0..10u64 {
            let sender = runner.sender();
            let wave = wave.clone();
            followers.push(scope.spawn(move || {
                let mut pending = Vec::new();
                // Ten each before I/O, ten during flush, thirty during sync.
                for i in 0..50 {
                    if i == 10 || i == 20 {
                        wave.wait();
                        wave.wait();
                    }
                    let value = producer * 50 + i;
                    let waiter = sender.enqueue(value, 8, 0).unwrap();
                    pending.push((value, waiter));
                }
                let all_pending = pending.iter().all(|(_, w)| w.try_result().is_none());
                wave.wait();
                assert!(all_pending);
                pending
                    .into_iter()
                    .map(|(value, waiter)| {
                        let ticket = waiter.ticket();
                        assert_eq!(waiter.wait(), Ok(ticket));
                        (ticket, value)
                    })
                    .collect::<Vec<_>>()
            }));
        }
        wave.wait();
        assert_eq!(runner.drive_ready(0), Ok(5));
        assert_eq!(runner.next_flush_micros(), Ok(None));

        let mut ordered = Vec::new();
        for follower in followers {
            ordered.extend(follower.join().unwrap());
        }
        ordered.sort_unstable_by_key(|&(ticket, _)| ticket);
        let wal = &runner.sink().wal;
        assert_eq!(wal.durable_items().len(), 500);
        assert_eq!(ordered.len(), 500);
        for (index, ((ticket, value), stored)) in
            ordered.iter().zip(wal.durable_items()).enumerate()
        {
            assert_eq!(*ticket, CommitTicket(index as u64 + 1));
            assert_eq!(value, stored);
        }
        assert_eq!(runner.durable_ticket_watermark(), Ok(CommitTicket(500)));
        assert_eq!(wal.sync_calls(), 5);
        assert!(500 > 50 * wal.sync_calls());
        assert_eq!(wal.elapsed_micros(), 5 * (5 + 800));
        assert_eq!(
            runner.metrics().unwrap(),
            PipelineMetrics {
                total_commits: 500,
                total_fsyncs: 5,
                avg_batch_size: 100.0,
                max_batch_size: 100,
                fsync_amplification_saved: 495,
            }
        );
    });
}

#[test]
fn second_sync_fails_only_its_waiters_and_keeps_the_durable_prefix() {
    let mut sink = MockWalSink::new(3, 100);
    sink.fail_sync_on(2);
    let mut runner = GroupCommitRunner::new(CONFIG, sink);
    let sender = runner.sender();
    let mut waiters = (1..=8)
        .map(|value| sender.enqueue(value, 1, 0).unwrap())
        .collect::<Vec<_>>();
    let tail = waiters.split_off(6);
    let failed = waiters.split_off(3);
    let error = runner.drive_ready(50).unwrap_err();
    let CommitError::Failed(failure) = &error else {
        panic!("expected a WAL failure");
    };
    assert_eq!(failure.stage, FailureStage::Sync);
    assert_eq!(failure.reason, "injected WAL sync failure");
    assert_eq!(failure.batch_id.first, CommitTicket(4));
    assert_eq!(failure.batch_id.last, CommitTicket(6));
    for waiter in waiters {
        let ticket = waiter.ticket();
        assert_eq!(waiter.wait(), Ok(ticket));
    }
    for waiter in failed {
        assert_eq!(waiter.wait(), Err(error.clone()));
    }
    assert!(tail.iter().all(|waiter| waiter.try_result().is_none()));
    assert_eq!(runner.durable_ticket_watermark(), Ok(CommitTicket(3)));
    assert_eq!(runner.sink().durable_items(), &[1, 2, 3]);
    assert_eq!(runner.sink().elapsed_micros(), 206);
    assert_eq!(runner.metrics().unwrap().total_commits, 3);
    assert_eq!(runner.metrics().unwrap().total_fsyncs, 2);

    // The mock has discarded the failed group's staging buffer.
    assert_eq!(runner.drive_ready(50), Ok(1));
    for waiter in tail {
        let ticket = waiter.ticket();
        assert_eq!(waiter.wait(), Ok(ticket));
    }
    assert_eq!(runner.sink().durable_items(), &[1, 2, 3, 7, 8]);
    assert_eq!(runner.durable_ticket_watermark(), Ok(CommitTicket(3)));
    assert_eq!(runner.metrics().unwrap().avg_batch_size, 2.5);
    assert_eq!(runner.metrics().unwrap().fsync_amplification_saved, 2);
}

#[test]
fn losing_a_follower_keeps_the_record_and_losing_the_leader_releases_waiters() {
    let mut runner = GroupCommitRunner::new(CONFIG, MockWalSink::new(1, 1));
    let sender = runner.sender();
    drop(sender.enqueue(1, 1, 10).unwrap());
    assert_eq!(runner.drive_ready(59), Ok(0));
    assert_eq!(runner.drive_ready(60), Ok(1));
    assert_eq!(runner.sink().durable_items(), &[1]);
    let pending = sender.enqueue(2, 1, 61).unwrap();
    drop(runner);
    assert_eq!(pending.wait(), Err(CommitError::Stopped));
    assert!(matches!(
        sender.enqueue(3, 1, 62),
        Err(CommitError::Stopped)
    ));
}
