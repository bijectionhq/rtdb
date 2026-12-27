//! The second copy of a slow read at an exact cut.
//!
//! Such a read has one answer wherever it is served and changes nothing, so asking twice is safe. The second copy goes out on
//! another connection once the first has taken longer than the recent p95. A bucket of tokens that only finished reads fill
//! bounds the copies to a twentieth of the reads and a small burst, so they cannot make an overload worse.
use std::{future::Future, pin::pin, time::Duration};

use bijection_effects::{Monotonic, Tick};
use parking_lot::Mutex;
use rtdb_value::error::{Anomaly, BusyKind, Kind, RouteRefusal};

use crate::sketch::Sketch;

const FLOOR: Duration = Duration::from_millis(1);
const CEILING: Duration = Duration::from_millis(25);
const QUANTILE: f64 = 0.95;
/// How often the delay is computed again, and how many reads that takes.
const REFRESH: Duration = Duration::from_millis(100);
const WINDOW: u64 = 64;
/// Tokens are thousandths of a copy.
const COPY: u32 = 1_000;
const EARNED: u32 = 50;
const MOST: u32 = 10 * COPY;
const IN_FLIGHT: u32 = 10;

/// Which of the two copies of a read a call is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Copied {
    First,
    Second,
}

/// The delay and the budget. One is shared by all databases behind the same connections, because they share the load.
pub(crate) struct Hedges(Mutex<State>);

struct State {
    latencies: Sketch,
    delay: Duration,
    refreshed: Option<Tick>,
    tokens: u32,
    in_flight: u32,
}

struct Permit<'a>(&'a Hedges);

impl Drop for Permit<'_> {
    fn drop(&mut self) { self.0.0.lock().in_flight -= 1; }
}

impl Hedges {
    pub(crate) fn new() -> Self {
        Self(Mutex::new(State { latencies: Sketch::new(), delay: CEILING, refreshed: None, tokens: 0, in_flight: 0 }))
    }

    fn delay(&self) -> Duration { self.0.lock().delay }

    fn permit(&self) -> Option<Permit<'_>> {
        let mut state = self.0.lock();
        if state.in_flight >= IN_FLIGHT { return None; }
        state.tokens = state.tokens.checked_sub(COPY)?;
        state.in_flight += 1;
        Some(Permit(self))
    }

    fn finished(&self, now: Tick, latency: Duration) {
        let mut state = self.0.lock();
        state.latencies.add(latency);
        state.tokens = (state.tokens + EARNED).min(MOST);
        let refreshed = *state.refreshed.get_or_insert(now);
        if state.latencies.count() < WINDOW || now.saturating_duration_since(refreshed) < REFRESH { return; }
        if let Some(p95) = state.latencies.quantile(QUANTILE) { state.delay = p95.clamp(FLOOR, CEILING); }
        state.latencies.clear();
        state.refreshed = Some(now);
    }

    /// Asks once, and a second time if the answer is late and the budget allows it. The first answer wins, and dropping the
    /// other call resets its stream.
    pub(crate) async fn ask<T, F>(&self, clock: &dyn Monotonic, send: impl Fn(Copied) -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<T, Anomaly>>,
    {
        let asked = clock.now();
        let answer = self.first_of_two(clock, send).await;
        if answer.is_ok() {
            let now = clock.now();
            self.finished(now, now.saturating_duration_since(asked));
        }
        answer
    }

    async fn first_of_two<T, F>(&self, clock: &dyn Monotonic, send: impl Fn(Copied) -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<T, Anomaly>>,
    {
        let mut first = pin!(send(Copied::First));
        let early = tokio::select! {
            biased;
            answer = &mut first => Some(answer),
            () = clock.sleep(self.delay()) => None,
        };
        if let Some(answer) = early { return answer; }
        let Some(_permit) = self.permit() else { return first.await };
        let mut second = pin!(send(Copied::Second));
        tokio::select! {
            biased;
            answer = &mut first => if left_to_the_other(&answer) { second.await } else { answer },
            answer = &mut second => if left_to_the_other(&answer) { first.await } else { answer },
        }
    }
}

/// Whether one copy failed for a cause that the other need not share. A judgement of the request is never hidden by a copy.
fn left_to_the_other<T>(answer: &Result<T, Anomaly>) -> bool {
    answer.as_ref().is_err_and(|anomaly| matches!(
        anomaly.kind, Kind::Unavailable(_) | Kind::Busy(BusyKind::BasisAhead) | Kind::Route(RouteRefusal::NotHere { .. })
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rtdb_value::error::{ForbiddenKind, UnavailableKind};

    use super::*;
    use crate::test_clock::TestClock;

    fn funded() -> Hedges {
        let hedges = Hedges::new();
        hedges.0.lock().tokens = MOST;
        hedges
    }

    fn unavailable() -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "lost") }
    fn forbidden() -> Anomaly { Anomaly::from_code(Kind::Forbidden(ForbiddenKind::OutOfScope).code(), "no") }

    /// Each copy answers after its time in milliseconds.
    async fn raced(hedges: &Hedges, first: (u64, Result<u8, Anomaly>), second: (u64, Result<u8, Anomaly>)) -> (Result<u8, Anomaly>, usize) {
        let sent = AtomicUsize::new(0);
        let answer = hedges.ask(&TestClock, |copy| {
            sent.fetch_add(1, Ordering::Relaxed);
            let (after, answer) = if copy == Copied::First { first.clone() } else { second.clone() };
            async move {
                tokio::time::sleep(Duration::from_millis(after)).await;
                answer
            }
        }).await;
        (answer, sent.load(Ordering::Relaxed))
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_late_answer_is_asked_for_twice() {
        let hedges = funded();
        assert_eq!(raced(&hedges, (5, Ok(1)), (0, Ok(2))).await, (Ok(1), 1));
        assert_eq!(raced(&hedges, (500, Ok(1)), (1, Ok(2))).await, (Ok(2), 2));
        assert_eq!(raced(&hedges, (30, Ok(1)), (500, Ok(2))).await, (Ok(1), 2));
        assert_eq!(hedges.0.lock().in_flight, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_token_the_first_copy_is_waited_for() {
        assert_eq!(raced(&Hedges::new(), (500, Ok(1)), (1, Ok(2))).await, (Ok(1), 1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_copy_leaves_the_answer_to_the_other_and_a_judgement_does_not() {
        assert_eq!(raced(&funded(), (50, Ok(1)), (1, Err(unavailable()))).await, (Ok(1), 2));
        assert_eq!(raced(&funded(), (30, Err(unavailable())), (50, Ok(2))).await, (Ok(2), 2));
        assert_eq!(raced(&funded(), (50, Ok(1)), (1, Err(forbidden()))).await, (Err(forbidden()), 2));
    }

    #[tokio::test(start_paused = true)]
    async fn finished_reads_earn_a_twentieth_of_a_copy_each() {
        let hedges = Hedges::new();
        let now = TestClock.now();
        for _ in 0..19 { hedges.finished(now, FLOOR); }
        assert!(hedges.permit().is_none());
        hedges.finished(now, FLOOR);
        assert!(hedges.permit().is_some());
        assert!(hedges.permit().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn the_delay_follows_the_recent_p95_within_its_bounds() {
        let hedges = Hedges::new();
        for (latency, delay) in [(Duration::from_millis(10), 10.0), (Duration::from_micros(5), 1.0), (Duration::from_secs(3), 25.0)] {
            for _ in 0..WINDOW { hedges.finished(TestClock.now(), latency); }
            tokio::time::advance(REFRESH).await;
            hedges.finished(TestClock.now(), latency);
            let told = hedges.delay().as_secs_f64() * 1e3;
            assert!((told - delay).abs() <= delay * 0.02, "{told}");
        }
    }
}
