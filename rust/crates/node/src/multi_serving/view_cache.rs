use std::future::Future;
use std::sync::{Arc, Mutex};

use rtdb_columnar::MemoryBudget;
use rtdb_index::{Snapshot, branches::BranchCut};
use rtdb_types::{Result, rtdb_v1::{Basis, Layer}};
use tokio::sync::{Notify, watch};

struct WaitingRound<T> {
    id: u64,
    extra: bool,
    tx: watch::Sender<Option<Result<T>>>,
    rx: watch::Receiver<Option<Result<T>>>,
}

struct CoalescerState<T> {
    next_id: u64,
    in_flight: bool,
    waiting: Option<WaitingRound<T>>,
}

impl<T> Default for CoalescerState<T> {
    fn default() -> Self {
        Self { next_id: 0, in_flight: false, waiting: None }
    }
}

/// Monitor Object that coalesces concurrent `fresh_view` refreshes into
/// linearizable two-phase single-flight rounds.
/// Every caller receives a refresh started strictly after it entered `run`.
pub(super) struct FreshViewCoalescer<T> {
    state: Mutex<CoalescerState<T>>,
    turn_free: Notify,
}

impl<T> Default for FreshViewCoalescer<T> {
    fn default() -> Self {
        Self { state: Mutex::new(CoalescerState::default()), turn_free: Notify::new() }
    }
}

struct ActiveRoundGuard<'a, T>(&'a FreshViewCoalescer<T>);

impl<T> Drop for ActiveRoundGuard<'_, T> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap_or_else(|e| e.into_inner()).in_flight = false;
        self.0.turn_free.notify_waiters();
    }
}

impl<T: Clone> FreshViewCoalescer<T> {
    pub(super) async fn run<F, Fut>(&self, extra: bool, mut refresh: F) -> Result<T>
    where
        F: FnMut(bool) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        loop {
            let role = {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if !state.in_flight
                    && state.waiting.as_ref().is_some_and(|round| round.tx.receiver_count() <= 1)
                {
                    state.waiting = None;
                }
                if !state.in_flight && state.waiting.is_none() {
                    state.in_flight = true;
                    None
                } else {
                    let (id, rx) = match &mut state.waiting {
                        Some(round) => {
                            round.extra |= extra;
                            (round.id, round.rx.clone())
                        }
                        None => {
                            let id = state.next_id;
                            state.next_id = state.next_id.wrapping_add(1);
                            let (tx, rx) = watch::channel(None);
                            let rx_clone = rx.clone();
                            state.waiting = Some(WaitingRound { id, extra, tx, rx });
                            (id, rx_clone)
                        }
                    };
                    Some((id, rx))
                }
            };

            let Some((my_id, mut rx)) = role else {
                let _guard = ActiveRoundGuard(self);
                return refresh(extra).await;
            };

            loop {
                let notified = self.turn_free.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();

                if let Some(result) = rx.borrow().clone() {
                    return result;
                }

                let promoted = {
                    let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(result) = rx.borrow().clone() {
                        return result;
                    }
                    if !state.in_flight && state.waiting.as_ref().is_some_and(|round| round.id == my_id) {
                        state.in_flight = true;
                        state.waiting.take()
                    } else {
                        None
                    }
                };

                if let Some(round) = promoted {
                    let _guard = ActiveRoundGuard(self);
                    let result = refresh(round.extra).await;
                    let _ = round.tx.send(Some(result.clone()));
                    return result;
                }

                tokio::select! {
                    changed = rx.changed() => {
                        match changed {
                            Ok(()) => {
                                if let Some(result) = rx.borrow().clone() {
                                    return result;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    _ = &mut notified => {}
                }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SnapshotCacheKey {
    pub(super) branch: String,
    pub(super) cut: BranchCut,
    pub(super) layer: Layer,
    pub(super) generation: u64,
    pub(super) erased: Option<Basis>,
}

/// Monitor Object holding at most one immutable plain branch snapshot.
/// Drops any prior entry before building a replacement so peak memory stays
/// bounded to one snapshot, and clears on residence drain.
#[derive(Default)]
pub(super) struct SnapshotCache {
    slot: Mutex<Option<(SnapshotCacheKey, Snapshot)>>,
    build: tokio::sync::Mutex<()>,
}

impl SnapshotCache {
    pub(super) fn clear(&self) {
        let evicted = self.slot.lock().unwrap_or_else(|e| e.into_inner()).take();
        drop(evicted);
    }

    pub(super) fn lookup(&self, key: &SnapshotCacheKey) -> Option<Snapshot> {
        let slot = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        slot.as_ref().filter(|(cached, _)| cached == key).map(|(_, snapshot)| snapshot.clone())
    }

    pub(super) async fn lock_build(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.build.lock().await
    }

    pub(super) fn store(&self, key: SnapshotCacheKey, snapshot: &Snapshot, memory: &Arc<MemoryBudget>) {
        if memory.used_bytes() <= memory.limit_bytes() / 2 {
            let mut slot = self.slot.lock().unwrap_or_else(|e| e.into_inner());
            *slot = Some((key, snapshot.clone()));
        }
    }

    pub(super) async fn get_or_build(
        &self,
        key: SnapshotCacheKey,
        memory: &Arc<MemoryBudget>,
        build_snapshot: impl FnOnce() -> Result<Snapshot>,
    ) -> Result<Snapshot> {
        if let Some(hit) = self.lookup(&key) {
            return Ok(hit);
        }
        let _building = self.lock_build().await;
        if let Some(hit) = self.lookup(&key) {
            return Ok(hit);
        }
        self.clear();
        let snapshot = build_snapshot()?;
        self.store(key, &snapshot, memory);
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use rtdb_types::Timestamp;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fresh_view_coalescer_batches_concurrent_callers_linearizably_and_recovers_on_cancel() {
        let coalescer = Arc::new(FreshViewCoalescer::<(usize, bool)>::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let round0_started = Arc::new(Notify::new());
        let release_round0 = Arc::new(Notify::new());

        let first = tokio::spawn({
            let (coalescer, calls, started, release) = (
                Arc::clone(&coalescer), Arc::clone(&calls), Arc::clone(&round0_started), Arc::clone(&release_round0),
            );
            async move {
                coalescer.run(false, |extra| {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let (started, release) = (Arc::clone(&started), Arc::clone(&release));
                    async move {
                        started.notify_one();
                        release.notified().await;
                        Ok((n, extra))
                    }
                }).await
            }
        });
        round0_started.notified().await;

        let mut queued = Vec::new();
        for want_extra in [false, true, false] {
            let (coalescer, calls) = (Arc::clone(&coalescer), Arc::clone(&calls));
            queued.push(tokio::spawn(async move {
                coalescer.run(want_extra, |extra| {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    async move { Ok((n, extra)) }
                }).await
            }));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        release_round0.notify_one();

        assert_eq!(first.await.unwrap().unwrap(), (1, false));
        for task in queued {
            assert_eq!(task.await.unwrap().unwrap(), (2, true));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let cancel_started = Arc::new(Notify::new());
        let aborted = tokio::spawn({
            let (coalescer, started) = (Arc::clone(&coalescer), Arc::clone(&cancel_started));
            async move {
                coalescer.run(false, |_| {
                    let started = Arc::clone(&started);
                    async move {
                        started.notify_one();
                        std::future::pending::<Result<(usize, bool)>>().await
                    }
                }).await
            }
        });
        cancel_started.notified().await;

        let follower = tokio::spawn({
            let (coalescer, calls) = (Arc::clone(&coalescer), Arc::clone(&calls));
            async move {
                coalescer.run(false, |extra| {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    async move { Ok((n, extra)) }
                }).await
            }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        aborted.abort();
        let _ = aborted.await;

        let recovered = tokio::time::timeout(Duration::from_secs(5), follower)
            .await.expect("follower wakes after cancelled leader").unwrap().unwrap();
        assert_eq!(recovered, (3, false));
    }

    #[tokio::test]
    async fn snapshot_cache_reuses_cut_and_invalidates_on_erasure_generation_and_clear() {
        let cache = SnapshotCache::default();
        let memory = MemoryBudget::new(8 << 20);
        let builds = AtomicUsize::new(0);
        let inc = [3u8; 16];
        let key = |pos: u64, generation: u64, erased: Option<u64>| SnapshotCacheKey {
            branch: "main".into(),
            cut: BranchCut { basis: Basis::new(inc, pos), system_time: Timestamp(100) },
            layer: Layer::Merged,
            generation,
            erased: erased.map(|e| Basis::new(inc, e)),
        };
        let make = || -> Result<Snapshot> {
            builds.fetch_add(1, Ordering::SeqCst);
            let index = rtdb_index::branches::BranchIndex::new(inc);
            let view = index.view("main", rtdb_types::rtdb_v1::At::Latest, Layer::Merged, Timestamp(100))?;
            rtdb_query::branch_snapshot(&view, &memory)
        };

        let first = cache.get_or_build(key(1, 1, None), &memory, make).await.unwrap();
        let second = cache.get_or_build(key(1, 1, None), &memory, make).await.unwrap();
        assert_eq!(builds.load(Ordering::SeqCst), 1);
        drop((first, second));

        let _gen2 = cache.get_or_build(key(1, 2, None), &memory, make).await.unwrap();
        assert_eq!(builds.load(Ordering::SeqCst), 2);
        let _erased = cache.get_or_build(key(1, 2, Some(1)), &memory, make).await.unwrap();
        assert_eq!(builds.load(Ordering::SeqCst), 3);
        drop((_gen2, _erased));

        cache.clear();
        assert_eq!(memory.used_bytes(), 0);
    }
}
