//! The second copy of a slow read at an exact cut.
//!
//! Such a read has one answer wherever it is served and changes nothing, so asking twice is safe. The second copy goes out on
//! another connection once the first has taken longer than the recent p95. A bucket of tokens that only finished reads fill
//! bounds the copies to a twentieth of the reads and a small burst, so they cannot make an overload worse.
use rtdb_value::error::public;
use std::{future::Future, pin::{Pin, pin}, time::Duration};

use bijection_effects::{Monotonic, Tick};
use parking_lot::Mutex;
use rtdb_client_api::{Decision, SubmitError};
use rtdb_value::error::{Anomaly, Kind, RouteRefusal};

use crate::{hedge_step::{self, Answer}, sketch::Sketch};
pub(crate) use crate::hedge_step::Copied;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hedge_w38_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hedge_w45_step;
use hedge_w45_step::Reply;

const FLOOR_NANOS: u64 = 1_000_000;
const CEILING_NANOS: u64 = 25_000_000;
const CEILING: Duration = Duration::from_nanos(CEILING_NANOS);
const QUANTILE: f64 = 0.95;
/// How often the delay is computed again, and how many reads that takes.
const REFRESH: Duration = Duration::from_millis(100);
const WINDOW: u64 = 64;
/// Tokens are thousandths of a copy.
const COPY: u32 = 1_000;
const EARNED: u32 = 50;
const MOST: u32 = 10 * COPY;
const IN_FLIGHT: u32 = 10;

/// Observable decisions of an exact read. Dropping a copy says nothing
/// about work that the server might already have done.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HedgeEvent {
    Denied,
    Fired,
    Won,
    Transient(Copied),
    Dropped(Copied),
}

/// The delay and the budget. One is shared by all databases behind the same connections, because they share the load.
pub struct Hedges(Mutex<State>);

struct State {
    latencies: Sketch,
    delay: Duration,
    refreshed: Option<Tick>,
    tokens: u32,
    in_flight: u32,
}

impl State {
    /// Takes the delay from the reads of the window, and opens the next one.
    fn refresh(&mut self, now: Tick) {
        if let Some(p95) = self.latencies.quantile(QUANTILE) {
            self.delay = Duration::from_nanos(hedge_w38_step::bounded(p95.as_nanos(), FLOOR_NANOS, CEILING_NANOS));
        }
        self.latencies.clear();
        self.refreshed = Some(now);
    }
}

struct Permit<'a>(&'a Hedges);

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut state = self.0.0.lock();
        state.in_flight = hedge_w38_step::released(state.in_flight);
    }
}

impl Default for Hedges {
    fn default() -> Self { Self::new() }
}

impl Hedges {
    pub fn new() -> Self {
        Self(Mutex::new(State { latencies: Sketch::new(), delay: CEILING, refreshed: None, tokens: 0, in_flight: 0 }))
    }

    fn delay(&self) -> Duration { self.0.lock().delay }

    fn permit(&self) -> Option<Permit<'_>> {
        let mut state = self.0.lock();
        state.tokens = hedge_step::spend(state.in_flight, IN_FLIGHT, state.tokens, COPY)?;
        state.in_flight = hedge_w38_step::occupied(state.in_flight);
        Some(Permit(self))
    }

    fn finished(&self, now: Tick, latency: Duration) {
        let mut state = self.0.lock();
        state.latencies.add(latency);
        state.tokens = hedge_step::credit(state.tokens, EARNED, MOST);
        let refreshed = *state.refreshed.get_or_insert(now);
        let open = now.saturating_duration_since(refreshed);
        if hedge_w38_step::is_due(state.latencies.count(), WINDOW, open.as_nanos(), REFRESH.as_nanos()) { state.refresh(now); }
    }

    /// Race the same keyed order on two connections, keeping both sends inside one pipeline turn.
    pub(crate) async fn submit<F>(
        &self, clock: &dyn Monotonic, send: impl Fn(Copied) -> F,
    ) -> Result<Decision, SubmitError>
    where F: Future<Output = Result<Decision, SubmitError>> {
        let start = clock.now();
        let mut first = pin!(send(Copied::First));
        let answer = tokio::select! {
            biased;
            result = &mut first => result,
            () = clock.sleep(self.delay()) => self.submit_copy(first, &send).await,
        };
        self.submitted(clock, start, &answer);
        answer
    }

    /// Only a settled submission counts for the delay and earns a share of a copy.
    fn submitted(&self, clock: &dyn Monotonic, start: Tick, answer: &Result<Decision, SubmitError>) {
        if hedge_w45_step::settles(submission_reply(answer)) {
            let now = clock.now();
            self.finished(now, now.saturating_duration_since(start));
        }
    }

    async fn submit_copy<F>(
        &self, mut first: Pin<&mut F>, send: &impl Fn(Copied) -> F,
    ) -> Result<Decision, SubmitError>
    where F: Future<Output = Result<Decision, SubmitError>> {
        let Some(_permit) = self.permit() else { return first.await };
        let mut second = pin!(send(Copied::Second));
        let (early, pending) = tokio::select! {
            result = &mut first => (result, second),
            result = &mut second => (result, first),
        };
        if hedge_w45_step::settles(submission_reply(&early)) { return early; }
        combine(early, pending.await)
    }

    /// Asks once, and a second time if the answer is late and the budget allows it. The first answer wins, and dropping the
    /// other call resets its stream.
    pub(crate) async fn ask<T, F>(&self, clock: &dyn Monotonic, send: impl Fn(Copied) -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<T, Anomaly>>,
    {
        self.exchange(clock, |delay| clock.sleep(delay), send, |answer| hedge_w38_step::classified(answer.is_ok(), left_to_the_other(answer)), |_| {}).await
    }

    /// Race at most two copies of the same idempotent exact read. An adapter
    /// provides its wait (possibly forever in a frozen simulation), response
    /// classification and telemetry. Only a served answer earns more credit.
    pub async fn exchange<T, F, P>(
        &self, clock: &dyn Monotonic, pause: impl FnOnce(Duration) -> P,
        send: impl Fn(Copied) -> F, classify: impl Fn(&T) -> Answer, event: impl Fn(HedgeEvent),
    ) -> T
    where
        F: Future<Output = T>,
        P: Future<Output = ()>,
    {
        let asked = clock.now();
        let mut first = pin!(send(Copied::First));
        let answer = tokio::select! {
            biased;
            answer = &mut first => answer,
            () = pause(self.delay()) => self.race(first, &send, &classify, &event).await,
        };
        if hedge_w38_step::earns(classify(&answer)) {
            let now = clock.now();
            self.finished(now, now.saturating_duration_since(asked));
        }
        answer
    }
}

impl Hedges {
    /// Sends the second copy of a late read, if the budget allows it, and keeps one of the two answers.
    async fn race<T, F>(
        &self, mut first: Pin<&mut F>, send: &impl Fn(Copied) -> F, classify: &impl Fn(&T) -> Answer, event: &impl Fn(HedgeEvent),
    ) -> T
    where
        F: Future<Output = T>,
    {
        let Some(_permit) = self.permit() else {
            event(HedgeEvent::Denied);
            return first.await;
        };
        event(HedgeEvent::Fired);
        let mut second = pin!(send(Copied::Second));
        let (copy, answer) = tokio::select! {
            biased;
            answer = &mut first => (Copied::First, answer),
            answer = &mut second => (Copied::Second, answer),
        };
        let waits = hedge_step::waits_for_copy(classify(&answer));
        let (winner, answer) = settled(copy, answer, waits, first.as_mut(), second.as_mut(), event).await;
        if hedge_step::hedge_won(winner, classify(&answer)) { event(HedgeEvent::Won); }
        answer
    }
}

/// Keeps the answer of `copy`, or waits for the other one.
async fn settled<T, F>(
    copy: Copied, answer: T, waits: bool, first: Pin<&mut F>, second: Pin<&mut F>, event: &impl Fn(HedgeEvent),
) -> (Copied, T)
where
    F: Future<Output = T>,
{
    let other = hedge_step::other_copy(copy);
    if !waits {
        event(HedgeEvent::Dropped(other));
        return (copy, answer);
    }
    event(HedgeEvent::Transient(copy));
    let next = match other {
        Copied::First => first.await,
        Copied::Second => second.await,
    };
    (other, next)
}

/// Whether one copy failed for a cause that the other need not share. A judgement of the request is never hidden by a copy.
fn left_to_the_other<T>(answer: &Result<T, Anomaly>) -> bool {
    answer.as_ref().is_err_and(|anomaly| anomaly.has_detail(public::BASIS_AHEAD) || matches!(
        anomaly.kind, Kind::Unavailable(_) | Kind::Route(RouteRefusal::NotHere { .. })
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rtdb_value::error::UnavailableKind;

    use super::*;
    use crate::test_clock::TestClock;

    const FLOOR: Duration = Duration::from_nanos(FLOOR_NANOS);

    fn funded() -> Hedges {
        let hedges = Hedges::new();
        hedges.0.lock().tokens = MOST;
        hedges
    }

    fn unavailable() -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "lost") }
    fn forbidden() -> Anomaly { Anomaly::from_code(public::OUT_OF_SCOPE.code(), "no") }

    #[tokio::test(start_paused = true)]
    async fn a_prompt_submission_needs_no_copy_and_a_refused_copy_waits_for_the_original() {
        let hedges = funded();
        let unknown = SubmitError::Unknown(crate::answers::unanswered());
        for (delay, copies) in [(Duration::ZERO, 1), (CEILING * 2, 2)] {
            let sent = AtomicUsize::new(0);
            let result = hedges.submit(&TestClock, |copy| {
                sent.fetch_add(1, Ordering::Relaxed);
                let lost = unknown.clone();
                async move {
                    if copy == Copied::First {
                        if !delay.is_zero() { tokio::time::sleep(delay).await; }
                        Err(lost)
                    } else {
                        Err(SubmitError::NotApplied(crate::answers::invalid("refused")))
                    }
                }
            }).await;
            assert_eq!(result, Err(unknown.clone()));
            assert_eq!(sent.load(Ordering::Relaxed), copies);
        }
    }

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
    async fn only_a_late_read_is_copied_and_the_original_wins_both_ties() {
        let hedges = funded();
        assert_eq!(raced(&hedges, (5, Ok(1)), (0, Ok(2))).await, (Ok(1), 1));
        assert_eq!(raced(&hedges, (500, Ok(1)), (1, Ok(2))).await, (Ok(2), 2));
        assert_eq!(raced(&hedges, (30, Ok(1)), (500, Ok(2))).await, (Ok(1), 2));

        for pending_once in [false, true] {
            let events = std::cell::RefCell::new(Vec::new());
            let answer = hedges.exchange(
                &TestClock,
                |_| std::future::ready(()),
                |copy| async move {
                    if pending_once && copy == Copied::First { tokio::task::yield_now().await; }
                    copy
                },
                |_| Answer::Served,
                |event| events.borrow_mut().push(event),
            ).await;
            assert_eq!(answer, Copied::First);
            let expected = if pending_once { vec![HedgeEvent::Fired, HedgeEvent::Dropped(Copied::Second)] } else { vec![] };
            assert_eq!(events.into_inner(), expected);
        }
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
    async fn credits_and_concurrent_copies_are_both_bounded() {
        let hedges = Hedges::new();
        for _ in 0..10_000 { hedges.finished(TestClock.now(), FLOOR); }
        let held: Vec<_> = (0..IN_FLIGHT).map(|_| hedges.permit().unwrap()).collect();
        assert!(hedges.permit().is_none());
        for _ in 0..20 { hedges.finished(TestClock.now(), FLOOR); }
        assert!(hedges.permit().is_none());
        drop(held);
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

fn submission_reply(answer: &Result<Decision, SubmitError>) -> Reply {
    match answer {
        Ok(decision) => Reply::Decision(decision.settles_the_key()),
        Err(SubmitError::Forgotten(_)) => Reply::Forgotten,
        Err(SubmitError::Unknown(_)) => Reply::Unknown,
        Err(SubmitError::NotApplied(_)) => Reply::NotApplied,
    }
}

fn combine(early: Result<Decision, SubmitError>, late: Result<Decision, SubmitError>) -> Result<Decision, SubmitError> {
    if hedge_w45_step::take_late(submission_reply(&early), submission_reply(&late)) { late } else { early }
}

#[test]
fn an_unanswered_submission_is_still_open_after_a_refused_copy() {
    use rtdb_client_api::SubmitError::{NotApplied, Unknown};
    let lost = Err(Unknown(crate::answers::unanswered()));
    let refused = Err(NotApplied(crate::answers::invalid("refused")));
    assert_eq!(combine(lost.clone(), refused.clone()), lost);
    assert_eq!(combine(refused, lost.clone()), lost);
}

#[test]
fn forgotten_beats_unknown_and_keeps_the_first_cause() {
    use SubmitError::{Forgotten, Unknown};
    let forgotten = Err(Forgotten(crate::answers::invalid("first")));
    let unknown = Err(Unknown(crate::answers::unanswered()));
    assert_eq!(combine(unknown.clone(), forgotten.clone()), forgotten);
    assert_eq!(combine(forgotten.clone(), unknown), forgotten);
    assert_eq!(combine(forgotten.clone(), Err(Forgotten(crate::answers::invalid("second")))), forgotten);
}

#[test]
fn two_unapplied_copies_keep_the_later_refusal() {
    let first = Err(SubmitError::NotApplied(crate::answers::invalid("first")));
    let second = Err(SubmitError::NotApplied(crate::answers::invalid("second")));
    assert_eq!(combine(first, second.clone()), second);
}
