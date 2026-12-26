//! The jobs of this crate that work in passes.
//!
//! A [`Job`] owns what one pass leaves for the next, and [`run_job`] drives it. The stop of such a job drops the pass that
//! runs. Where the running pass has to end first, [`rtdb_effects::actor::run_passes`] drives the passes, and [`every`] says
//! when they are due.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cadence;
mod driver;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures::{FutureExt, Stream, future::BoxFuture, stream};
use bijection_effects::Monotonic;
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use tokio::time::{Interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use cadence::{Cadence, CadenceAct, CadenceNews, CadenceSource};

/// What ends the rest of a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Due {
    Pass,
    /// No pass will be due any more, and the job ends.
    Over,
}

/// One job, and what it carries from one pass to the next.
pub(crate) trait Job: Send {
    /// Ends when the next pass is due. It is asked once before each pass, also before the first one.
    fn due(&mut self) -> impl Future<Output = Due> + Send;

    fn pass(&mut self) -> impl Future<Output = ()> + Send;
}

/// Runs `job` until `stopped` or until nothing is due any more. The stop goes first where both are ready, and drops a pass
/// where it stands.
pub(crate) async fn run_job(job: impl Job, stopped: impl Future<Output = ()> + Send) {
    drive_exclusive(Cadence::Resting, &mut JobDesk(job), &mut Stop(stopped.boxed())).await;
}

struct JobDesk<J>(J);

impl<J: Job> Sources<Cadence, CadenceNews> for JobDesk<J> {
    fn sources(&mut self, _: &Cadence) -> Vec<(CadenceSource, BoxFuture<'_, CadenceNews>)> {
        let due = self.0.due().map(|due| match due {
            Due::Pass => CadenceNews::Due,
            Due::Over => CadenceNews::Over,
        });
        vec![(CadenceSource::Due, due.boxed())]
    }
}

impl<J: Job> Desk<Cadence, CadenceNews> for JobDesk<J> {
    fn hear(&mut self, news: CadenceNews) -> CadenceNews { news }

    async fn carry_out(&mut self, act: CadenceAct) -> CadenceNews {
        match act {
            CadenceAct::Pass => self.0.pass().await,
        }
        CadenceNews::Passed
    }
}

struct Stop<'a>(BoxFuture<'a, ()>);

impl Sources<Cadence, CadenceNews> for Stop<'_> {
    fn sources(&mut self, _: &Cadence) -> Vec<(CadenceSource, BoxFuture<'_, CadenceNews>)> {
        vec![(CadenceSource::Stop, self.0.as_mut().map(|()| CadenceNews::Stop).boxed())]
    }
}

/// When each thing that is not finished was first seen, or last reported to an operator.
pub(crate) struct Unfinished<K> {
    since: BTreeMap<K, i64>,
    after: Duration,
}

impl<K: Ord + Clone> Unfinished<K> {
    pub(crate) fn told_after(after: Duration) -> Self { Self { since: BTreeMap::new(), after } }

    /// What of `open` stands for longer than its time, each once for each such time. What is not open any more is forgotten.
    pub(crate) fn left(&mut self, open: &BTreeSet<K>, now_millis: i64) -> Vec<K> {
        self.since.retain(|one, _| open.contains(one));
        let mut left = Vec::new();
        for one in open {
            let since = self.since.entry(one.clone()).or_insert(now_millis);
            if let Some(reported) = cadence::report_time(*since, now_millis, self.after.as_millis()) {
                *since = reported;
                left.push(one.clone());
            }
        }
        left
    }

    pub(crate) fn open(&self) -> impl Iterator<Item = &K> { self.since.keys() }
}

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

/// A job that carries nothing, and rests for one period of the node's monotonic clock between two passes.
pub(crate) struct Spaced<'a, F> {
    clock: &'a dyn Monotonic,
    rest: Duration,
    /// The next pass is due without a rest.
    at_once: bool,
    pass: F,
}

impl<'a, F> Spaced<'a, F> {
    /// The first pass is due at once.
    pub(crate) fn from_now(clock: &'a dyn Monotonic, rest: Duration, pass: F) -> Self {
        Self { clock, rest, at_once: true, pass }
    }

    /// The first pass is due after a rest.
    pub(crate) fn after_a_rest(clock: &'a dyn Monotonic, rest: Duration, pass: F) -> Self {
        Self { clock, rest, at_once: false, pass }
    }
}

impl<F, P> Job for Spaced<'_, F>
where
    F: FnMut() -> P + Send,
    P: Future<Output = ()> + Send,
{
    async fn due(&mut self) -> Due {
        if !std::mem::take(&mut self.at_once) { self.clock.sleep(self.rest).await; }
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

    const fn seconds(seconds: u64) -> Duration { Duration::from_secs(seconds) }

    #[test]
    fn a_stop_has_first_place_even_during_a_pass() {
        use rtdb_effects::actor::exclusive::ExclusiveCore;

        assert_eq!(Cadence::Resting.rank(CadenceSource::Stop), Some(0));
        assert_eq!(Cadence::Resting.rank(CadenceSource::Due), Some(1));
        assert_eq!(Cadence::Working.rank(CadenceSource::Stop), Some(0));
        assert_eq!(Cadence::Working.rank(CadenceSource::Due), None);
        assert_eq!(Cadence::Ended.rank(CadenceSource::Stop), None);
        assert_eq!(Cadence::Ended.rank(CadenceSource::Due), None);
    }

    #[test]
    fn an_unfinished_pass_restarts_its_report_interval_when_told_or_reopened() {
        let mut unfinished = Unfinished::told_after(Duration::from_micros(1_500));
        let open = BTreeSet::from([1]);
        assert!(unfinished.left(&open, 10).is_empty());
        assert!(unfinished.left(&open, 9).is_empty());
        assert!(unfinished.left(&open, 11).is_empty());
        assert_eq!(unfinished.left(&open, 12), [1]);
        assert!(unfinished.left(&open, 13).is_empty());
        assert!(unfinished.left(&BTreeSet::new(), 14).is_empty());
        assert!(unfinished.left(&open, 15).is_empty());
        assert_eq!(unfinished.left(&open, 17), [1]);
        assert_eq!(cadence::report_time(i64::MIN, i64::MAX, i64::MAX as u128), None);
        assert_eq!(cadence::report_time(i64::MIN, i64::MAX, i64::MAX as u128 - 1), Some(i64::MAX));
    }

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

    #[tokio::test]
    async fn a_job_carries_its_state_and_ends_when_nothing_is_due() {
        struct Countdown<'a> { left: u64, sum: &'a AtomicU64 }
        impl Job for Countdown<'_> {
            async fn due(&mut self) -> Due { if self.left == 0 { Due::Over } else { Due::Pass } }
            async fn pass(&mut self) {
                self.sum.fetch_add(self.left, Ordering::Relaxed);
                self.left -= 1;
            }
        }
        let sum = AtomicU64::new(0);
        run_job(Countdown { left: 3, sum: &sum }, std::future::pending()).await;
        assert_eq!(sum.into_inner(), 6);
    }
}
