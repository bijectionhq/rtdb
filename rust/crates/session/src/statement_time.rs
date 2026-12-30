//! How long one statement may run, as `statement_timeout` sets it.

use std::{future::Future, sync::Arc, time::Duration};

mod limit;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settlement;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timeout;

mod poll_step {
    use super::settlement::{self, StepEnd};
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    /// Return the original future for settlement only after requesting cancellation.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires completed is None ==> call_requires(cancel, (work,)),
        ensures
            out is Err <==> completed is None,
            completed matches Some(value) ==> out == Ok(StepEnd::Finished(value)),
            out matches Err(future) ==> future == pending && call_ensures(cancel, (work,), ()),
    ))]
    pub(super) fn after_cancel<T, F, W, C: FnOnce(W)>(
        completed: Option<T>, pending: F, work: W, cancel: C,
    ) -> Result<StepEnd<T>, F> {
        match settlement::cancel_pending(completed, work, cancel) {
            Some(end) => Ok(end),
            None => Err(pending),
        }
    }
}

use limit::Limit;
use settlement::StepEnd;
use bijection_effects::{Monotonic, Tick};
use rtdb_value::{ending::{Stop, WriteState}, error::{Anomaly, InterruptedKind, Kind, Result}};
use tokio_util::sync::CancellationToken;

/// The time of one statement. It counts from the start of the statement to its last row, over each of the steps that a
/// front end runs under it. When it runs out, the work of the session's statements is cancelled, and the step under way
/// ends by itself, so that a commit still says what became of its write.
#[derive(Clone)]
pub struct StatementTime {
    limit: Limit,
    monotonic: Arc<dyn Monotonic>,
    work: CancellationToken,
}

impl StatementTime {
    /// Starts at `now` of `monotonic`. `work` is what the statement runs under.
    pub fn start(limit: Option<Duration>, now: Tick, monotonic: Arc<dyn Monotonic>, work: CancellationToken) -> Self {
        Self { limit: Limit::of(limit, now), monotonic, work }
    }

    /// A child cancellation token cancelled when this statement's timeout lapses (or its parent work cancels).
    pub fn child_token(&self) -> CancellationToken {
        self.work.child_token()
    }

    /// Rebinds this statement's remaining deadline onto a child work token (for cursors/streams that outlive a session lock).
    pub fn for_child(&self, work: CancellationToken) -> Self {
        Self { limit: self.limit, monotonic: Arc::clone(&self.monotonic), work }
    }

    /// Refuses once the time has run out.
    pub fn check(&self) -> Result<()> {
        settlement::deadline_result(self.lapsed(), timed_out)
    }

    /// Runs one step of the statement to its end, and says whether the time ran out before that.
    pub async fn run<T>(&self, step: impl Future<Output = T>) -> (T, bool) {
        settlement::reported_end(self.run_step(step).await)
    }

    async fn run_step<T>(&self, step: impl Future<Output = T>) -> StepEnd<T> {
        use settlement::DeadlineAction;
        let action = settlement::start_action(self.limit.end(), || self.lapsed());
        let mut step = std::pin::pin!(step);
        let completed = match action {
            DeadlineAction::Unbounded => Some((&mut step).await),
            DeadlineAction::Cancel => None,
            DeadlineAction::Race(end) => tokio::select! {
                biased;
                () = self.monotonic.sleep_until(end) => None,
                done = &mut step => Some(done),
            },
        };
        match poll_step::after_cancel(completed, step, &self.work, CancellationToken::cancel) {
            Ok(end) => end,
            Err(pending) => settlement::cancelled_end(pending.await),
        }
    }

    /// Waits for settlement and reports a timeout only for work cancelled by the deadline.
    pub async fn run_retold<T>(&self, step: impl Future<Output = Result<T>>) -> Result<T> {
        self.run_retold_with(Self::retold, step).await
    }

    /// Lets a protocol preserve its own error envelope when the deadline expires.
    pub async fn run_retold_with<T, E>(
        &self, retell: impl FnOnce(E) -> E, step: impl Future<Output = std::result::Result<T, E>>,
    ) -> std::result::Result<T, E> {
        settlement::translated_end(self.run_step(step).await, retell)
    }

    /// What the client reads for `error`, with which a step ended after the time had run out. An error that leaves a
    /// write unsettled, or that has another reason than the cancelled work, is told as it is.
    pub fn retold(error: Anomaly) -> Anomaly {
        let unknown = error.prior_use_unknown();
        let cancelled = error.is(&Kind::Interrupted(InterruptedKind::Cancelled));
        settlement::statement_error(error, unknown, cancelled, timed_out)
    }

    fn lapsed(&self) -> bool {
        self.limit.lapsed(self.monotonic.now())
    }
}

fn timed_out() -> Anomaly {
    Anomaly::stopped(Stop::StatementTime, WriteState::NotSent, |_| {
        Anomaly::from_code(crate::errors::STATEMENT_TIMEOUT, "canceling statement due to statement timeout")
    })
}

#[cfg(test)]
mod tests {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_value::error::OutcomeEffect;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(5);

    /// Runs `test` on a clock that moves only while everything waits.
    fn on_virtual_time<F: Future<Output = ()>>(test: impl FnOnce(Arc<dyn Monotonic>) -> F) {
        let host = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(host.effects().monotonic());
        host.block_on(test(monotonic));
    }

    #[test]
    fn a_step_past_the_time_is_cancelled_and_still_gives_its_own_end() {
        on_virtual_time(|monotonic| async move {
            let (start, work) = (monotonic.now(), CancellationToken::new());
            let limited = StatementTime::start(Some(LIMIT), start, Arc::clone(&monotonic), work.clone());
            assert_eq!(limited.run(async { work.cancelled().await; "settled" }).await, ("settled", true));
            let ended = monotonic.now();
            assert!(ended >= start.saturating_add(LIMIT) && ended < start.saturating_add(LIMIT + Duration::from_secs(1)));
            assert_eq!(limited.check().unwrap_err().code, crate::errors::STATEMENT_TIMEOUT);
            assert_eq!(limited.run(async { work.is_cancelled() }).await, (true, true), "a later step of the statement starts cancelled");
        });
    }

    #[test]
    fn retelling_distinguishes_external_cancellation_timeout_and_settlement() {
        on_virtual_time(|clock| async move {
            let work = CancellationToken::new();
            let time = StatementTime::start(Some(LIMIT), clock.now(), clock, work.clone());
            let cancelled = Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "cancelled");
            let early = time.run_retold::<()>(async { Err(cancelled.clone()) }).await.unwrap_err();
            assert_eq!(early.code, crate::errors::CONNECTION_CANCELLED);
            let late = time.run_retold::<()>(async { work.cancelled().await; Err(cancelled.clone()) }).await.unwrap_err();
            assert_eq!(late.code, crate::errors::STATEMENT_TIMEOUT);
            let unknown = time.run_retold::<()>(async { Err(cancelled.with_prior_use_unknown()) }).await.unwrap_err();
            assert!(unknown.prior_use_unknown());
            assert_eq!(time.run_retold(async { Ok(7) }).await.unwrap(), 7);
        });
    }

    #[test]
    fn a_success_after_deadline_cancellation_bypasses_the_error_translator() {
        on_virtual_time(|clock| async move {
            let work = CancellationToken::new();
            let time = StatementTime::start(Some(LIMIT), clock.now(), clock, work.clone());
            let result = time.run_retold_with(|_: u8| 9, async {
                work.cancelled().await;
                Ok(7)
            }).await;
            assert_eq!(result, Ok(7));
        });
    }

    #[test]
    fn a_statement_without_a_limit_or_within_it_is_left_alone() {
        on_virtual_time(|monotonic| async move {
            for limit in [None, Some(LIMIT)] {
                let work = CancellationToken::new();
                let free = StatementTime::start(limit, monotonic.now(), Arc::clone(&monotonic), work.clone());
                let step = async { monotonic.sleep_until(monotonic.now().saturating_add(LIMIT / 2)).await; 7 };
                assert_eq!(free.run(step).await, (7, false));
                assert!(free.check().is_ok() && !work.is_cancelled());
            }
        });
    }

    #[test]
    fn a_timeout_takes_the_place_of_a_cancellation_and_of_nothing_else() {
        let cancelled = Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "cancelled");
        let told = StatementTime::retold(cancelled.clone());
        assert_eq!((told.code.clone(), told.effect()), (crate::errors::STATEMENT_TIMEOUT, OutcomeEffect::NotApplied));
        let unsettled = StatementTime::retold(cancelled.with_prior_use_unknown());
        assert!(unsettled.prior_use_unknown());
        assert_eq!(unsettled.code, crate::errors::CONNECTION_CANCELLED);
        let other = Anomaly::from_code(crate::errors::TX_FAILED, "failed");
        assert_eq!(StatementTime::retold(other).code, crate::errors::TX_FAILED);
    }

    #[test]
    fn for_child_shares_deadline_without_cancelling_parent_work() {
        on_virtual_time(|monotonic| async move {
            let parent_work = CancellationToken::new();
            let parent = StatementTime::start(Some(LIMIT), monotonic.now(), Arc::clone(&monotonic), parent_work.clone());
            let child_work = parent.child_token();
            let child = parent.for_child(child_work.clone());
            assert_eq!(child.run(async { child_work.cancelled().await; "timed" }).await, ("timed", true));
            assert!(child_work.is_cancelled());
            assert!(!parent_work.is_cancelled(), "child stream timeout does not cancel sibling work on the session");
        });
    }
}
