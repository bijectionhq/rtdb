//! Timer and cancellation adapters for the cell's periodic work.

use std::time::Duration;
use futures::{Stream, stream};
use rtdb_cell_registers::passes::{Due, Job};
use tokio::time::{Interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

/// Ends once either token is cancelled.
pub(crate) async fn stopped_by(cancellation: &CancellationToken, exit: &CancellationToken) {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => {}
        _ = exit.cancelled() => {}
    }
}

/// Ticks at once, and then every `period`. A tick that was read late moves the later ones.
pub(crate) fn ticks(period: Duration) -> Interval {
    let mut ticks = tokio::time::interval(period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticks
}

/// Due at each of the [`ticks`] of `period`.
pub(crate) fn every(period: Duration) -> impl Stream<Item = ()> {
    stream::unfold(ticks(period), |mut ticks| async move {
        ticks.tick().await;
        Some(((), ticks))
    })
}

/// A job that carries nothing, with a pass at each tick.
pub(crate) struct Ticked<F> {
    ticks: Interval,
    pass: F,
}

impl<F> Ticked<F> {
    pub(crate) fn new(period: Duration, pass: F) -> Self { Self { ticks: ticks(period), pass } }
}

impl<F, P> Job for Ticked<F>
where
    F: FnMut() -> P + Send,
    P: Future<Output = ()> + Send,
{
    async fn due(&mut self) -> Due {
        self.ticks.tick().await;
        Due::Pass
    }

    fn pass(&mut self) -> impl Future<Output = ()> + Send { (self.pass)() }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use parking_lot::Mutex;
    use rtdb_effects::actor::run_passes;
    use tokio::time::{Instant, sleep};

    use super::*;
    use rtdb_cell_registers::passes::run_job;

    const fn seconds(seconds: u64) -> Duration { Duration::from_secs(seconds) }

    #[tokio::test(start_paused = true)]
    async fn passes_start_at_once_and_then_each_period_until_the_stop() {
        let began = Instant::now();
        let starts = Mutex::new(Vec::new());
        run_passes(every(seconds(10)), sleep(seconds(25)), || {
            starts.lock().push(began.elapsed().as_secs());
            sleep(seconds(1))
        }).await;
        assert_eq!(starts.into_inner(), [0, 10, 20]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_wins_over_a_pass_that_is_due_at_the_same_time() {
        let passes = AtomicU64::new(0);
        run_job(Ticked::new(seconds(10), || async { passes.fetch_add(1, Ordering::Relaxed); }), sleep(seconds(10))).await;
        assert_eq!(passes.into_inner(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_drops_the_pass_where_it_stands() {
        let began = Instant::now();
        let ended = AtomicU64::new(0);
        let job = Ticked::new(seconds(10), || async {
            sleep(seconds(5)).await;
            ended.fetch_add(1, Ordering::Relaxed);
        });
        run_job(job, sleep(seconds(12))).await;
        assert_eq!((began.elapsed().as_secs(), ended.into_inner()), (12, 1));
    }
}
