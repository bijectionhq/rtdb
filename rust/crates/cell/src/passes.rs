//! Timer and cancellation adapters for the cell's periodic work.

use std::time::Duration;
use futures::{Stream, stream};
use rtdb_cell_registers::passes::{Due, Job};
use bijection_effects::Monotonic;
use rtdb_cell_registers::passes::Ticks;
use tokio_util::sync::CancellationToken;

/// Ends once either token is cancelled.
pub(crate) async fn stopped_by(cancellation: &CancellationToken, exit: &CancellationToken) {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => {}
        _ = exit.cancelled() => {}
    }
}

/// Due immediately and then once per period.
pub(crate) fn every(clock: &dyn Monotonic, period: Duration) -> impl Stream<Item = ()> + '_ {
    stream::unfold(Ticks::new(clock, period), |mut ticks| async move {
        ticks.tick().await;
        Some(((), ticks))
    })
}

/// A job that carries nothing, with a pass at each tick.
pub(crate) struct Ticked<'a, F> {
    ticks: Ticks<'a>,
    pass: F,
}

impl<'a, F> Ticked<'a, F> {
    pub(crate) fn new(clock: &'a dyn Monotonic, period: Duration, pass: F) -> Self { Self { ticks: Ticks::new(clock, period), pass } }
}

impl<F, P> Job for Ticked<'_, F>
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
    async fn a_cancelled_wait_keeps_its_deadline_and_a_late_tick_does_not_burst() {
        let clock = rtdb_effects::system::monotonic();
        let mut ticks = Ticks::new(clock.as_ref(), seconds(10));
        ticks.tick().await;
        assert!(tokio::time::timeout(seconds(3), ticks.tick()).await.is_err());
        let began = Instant::now();
        ticks.tick().await;
        assert_eq!(began.elapsed(), seconds(7));
        sleep(seconds(25)).await;
        ticks.tick().await;
        let late = Instant::now();
        ticks.tick().await;
        assert_eq!(late.elapsed(), seconds(10));
    }

    #[tokio::test(start_paused = true)]
    async fn passes_start_at_once_and_then_each_period_until_the_stop() {
        let began = Instant::now();
        let starts = Mutex::new(Vec::new());
        run_passes(every(rtdb_effects::system::monotonic().as_ref(), seconds(10)), sleep(seconds(25)), || {
            starts.lock().push(began.elapsed().as_secs());
            sleep(seconds(1))
        }).await;
        assert_eq!(starts.into_inner(), [0, 10, 20]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_wins_over_a_pass_that_is_due_at_the_same_time() {
        let passes = AtomicU64::new(0);
        run_job(Ticked::new(rtdb_effects::system::monotonic().as_ref(), seconds(10), || async { passes.fetch_add(1, Ordering::Relaxed); }), sleep(seconds(10))).await;
        assert_eq!(passes.into_inner(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_drops_the_pass_where_it_stands() {
        let began = Instant::now();
        let ended = AtomicU64::new(0);
        let clock = rtdb_effects::system::monotonic();
        let job = Ticked::new(clock.as_ref(), seconds(10), || async {
            sleep(seconds(5)).await;
            ended.fetch_add(1, Ordering::Relaxed);
        });
        run_job(job, sleep(seconds(12))).await;
        assert_eq!((began.elapsed().as_secs(), ended.into_inner()), (12, 1));
    }
}
