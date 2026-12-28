//! A job owns what one pass leaves for the next. Stopping the driver drops the current pass.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cadence;
mod driver;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_step;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures::{FutureExt, future::BoxFuture};
use bijection_effects::{Monotonic, Tick};
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};

use cadence::{Cadence, CadenceAct, CadenceNews, CadenceSource};
pub use due_step::Due;

/// A periodic wakeup on the caller's timeline. The first pass is ready at once.
/// A late pass starts a new period. Dropping a pending wait preserves its deadline.
pub struct Ticks<'a> {
    clock: &'a dyn Monotonic,
    period: Duration,
    next: Tick,
}

impl<'a> Ticks<'a> {
    pub fn new(clock: &'a dyn Monotonic, period: Duration) -> Self {
        Self { clock, period, next: clock.now() }
    }

    pub async fn tick(&mut self) {
        if cadence::wait_for_tick(self.clock.now().cmp(&self.next)) {
            self.clock.sleep_until(self.next).await;
        }
        self.next = self.clock.now().saturating_add(self.period);
    }
}

/// One job, and what it carries from one pass to the next.
pub trait Job: Send {
    /// Ends when the next pass is due. It is asked once before each pass, also before the first one.
    fn due(&mut self) -> impl Future<Output = Due> + Send;

    fn pass(&mut self) -> impl Future<Output = ()> + Send;
}

/// Runs `job` until `stopped` or until nothing is due any more. The stop goes first where both are ready, and drops a pass
/// where it stands.
pub async fn run_job(job: impl Job, stopped: impl Future<Output = ()> + Send) {
    drive_exclusive(Cadence::Resting, &mut JobDesk(job), &mut Stop(stopped.boxed())).await;
}

struct JobDesk<J>(J);

impl<J: Job> Sources<Cadence, CadenceNews> for JobDesk<J> {
    fn sources(&mut self, _: &Cadence) -> Vec<(CadenceSource, BoxFuture<'_, CadenceNews>)> {
        vec![(CadenceSource::Due, self.0.due().map(due_step::news_of).boxed())]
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
pub struct Unfinished<K> {
    since: BTreeMap<K, i64>,
    after: Duration,
}

impl<K: Ord + Clone> Unfinished<K> {
    pub fn told_after(after: Duration) -> Self { Self { since: BTreeMap::new(), after } }

    /// What of `open` stands for longer than its time, each once for each such time. What is not open any more is forgotten.
    pub fn left(&mut self, open: &BTreeSet<K>, now_millis: i64) -> Vec<K> {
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

    pub fn open(&self) -> impl Iterator<Item = &K> { self.since.keys() }
}

/// A job that carries nothing, and rests for one period of the node's monotonic clock between two passes.
pub struct Spaced<'a, F> {
    clock: &'a dyn Monotonic,
    rest: Duration,
    /// The next pass is due without a rest.
    at_once: bool,
    pass: F,
}

impl<'a, F> Spaced<'a, F> {
    /// The first pass is due at once.
    pub fn from_now(clock: &'a dyn Monotonic, rest: Duration, pass: F) -> Self {
        Self { clock, rest, at_once: true, pass }
    }

    /// The first pass is due after a rest.
    pub fn after_a_rest(clock: &'a dyn Monotonic, rest: Duration, pass: F) -> Self {
        Self { clock, rest, at_once: false, pass }
    }
}

impl<F, P> Job for Spaced<'_, F>
where
    F: FnMut() -> P + Send,
    P: Future<Output = ()> + Send,
{
    async fn due(&mut self) -> Due {
        if due_step::rests_first(&mut self.at_once) { self.clock.sleep(self.rest).await; }
        Due::Pass
    }

    fn pass(&mut self) -> impl Future<Output = ()> + Send { (self.pass)() }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use super::*;

    #[test]
    fn a_tick_waits_only_before_its_deadline() {
        use std::cmp::Ordering::{Equal, Greater, Less};

        assert!(cadence::wait_for_tick(Less));
        assert!(!cadence::wait_for_tick(Equal));
        assert!(!cadence::wait_for_tick(Greater));
    }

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
