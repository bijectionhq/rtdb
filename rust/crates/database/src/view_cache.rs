use std::future::Future;
use std::sync::Mutex;

use rtdb_value::error::Result;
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

/// Monitor Object that coalesces concurrent head refreshes into
/// linearizable two-phase single-flight rounds.
/// Every caller receives a refresh started strictly after it entered `run`.
pub struct FreshViewCoalescer<T> {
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
    pub async fn run<F, Fut>(&self, extra: bool, mut refresh: F) -> Result<T>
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
                if rtdb_effects::buggify!("database::delay_refresh_leader") {
                    rtdb_effects::yield_now().await;
                }
                return refresh(extra).await;
            };

            loop {
                let notified = self.turn_free.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();

                if let Some(result) = rx.borrow().clone() {
                    return result;
                }

                if rtdb_effects::buggify!("database::race_refresh_promotion") {
                    rtdb_effects::yield_now().await;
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
                    biased;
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::{sync::Arc, time::Duration};

    use super::*;

    #[tokio::test]
    async fn cancelling_a_delayed_refresh_leader_releases_the_next_round() {
        use rtdb_effects::buggify::{BUGGIFY_PPM_SCALE, BuggifyConfig, BuggifyGuard};

        let heads = FreshViewCoalescer::<bool>::default();
        let _guard = BuggifyGuard::enter(33, BuggifyConfig::always_active(BUGGIFY_PPM_SCALE));
        let mut first = Box::pin(heads.run(false, |_| std::future::pending()));
        assert!(futures::poll!(&mut first).is_pending());
        let mut next = Box::pin(heads.run(true, |extra| async move { Ok(extra) }));
        assert!(futures::poll!(&mut next).is_pending());
        drop(first);
        assert!(next.await.unwrap());
    }

    #[tokio::test]
    async fn concurrent_confirmations_share_only_a_round_that_has_yet_to_start() {
        let heads = FreshViewCoalescer::default();
        let started = AtomicUsize::new(0);
        let release = Notify::new();
        let confirm = |_| async {
            let at = started.fetch_add(1, Ordering::SeqCst);
            if at < 2 { release.notified().await; }
            Ok(at)
        };
        let mut first = Box::pin(heads.run(false, confirm));
        assert!(futures::poll!(&mut first).is_pending());
        let mut second = Box::pin(heads.run(false, confirm));
        let mut third = Box::pin(heads.run(false, confirm));
        assert!(futures::poll!(&mut second).is_pending());
        assert!(futures::poll!(&mut third).is_pending());
        release.notify_one();
        assert_eq!(first.await.unwrap(), 0);
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(started.load(Ordering::SeqCst), 2);
        let mut late = Box::pin(heads.run(false, confirm));
        assert!(futures::poll!(&mut late).is_pending());
        release.notify_one();
        assert_eq!(second.await.unwrap(), 1);
        assert_eq!(third.await.unwrap(), 1);
        assert_eq!(late.await.unwrap(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn head_coalescer_batches_concurrent_callers_linearizably_and_recovers_on_cancel() {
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
}
