//! How long one statement may run, as `statement_timeout` sets it.

use std::{future::Future, sync::Arc, time::Duration};

use logkeeper_contract::effects::{Monotonic, Tick};
use rtdb_value::{ending::{Stop, WriteState}, error::{Anomaly, InterruptedKind, Kind, Result}};
use tokio_util::sync::CancellationToken;

/// The time of one statement. It counts from the start of the statement to its last row, over each of the steps that a
/// front end runs under it. When it runs out, the work of the session's statements is cancelled, and the step under way
/// ends by itself, so that a commit still says what became of its write.
#[derive(Clone)]
pub struct StatementTime {
    end: Option<Tick>,
    monotonic: Arc<dyn Monotonic>,
    work: CancellationToken,
}

impl StatementTime {
    /// `None` is no limit, and so is one that ends after every instant this host can name. `work` is what the statement runs under.
    pub(crate) fn start(limit: Option<Duration>, monotonic: Arc<dyn Monotonic>, work: CancellationToken) -> Self {
        let end = limit.and_then(|limit| monotonic.now().checked_add(limit));
        Self { end, monotonic, work }
    }

    /// Refuses once the time has run out.
    pub fn check(&self) -> Result<()> {
        if self.lapsed() { Err(timed_out()) } else { Ok(()) }
    }

    /// Runs one step of the statement to its end, and says whether the time ran out before that.
    pub async fn run<T>(&self, step: impl Future<Output = T>) -> (T, bool) {
        let Some(end) = self.end else { return (step.await, false) };
        let mut step = std::pin::pin!(step);
        if !self.lapsed() {
            tokio::select! {
                biased;
                () = self.monotonic.sleep_until(end) => {}
                done = &mut step => return (done, false),
            }
        }
        self.work.cancel();
        (step.await, true)
    }

    /// What the client reads for `error`, with which a step ended after the time had run out. An error that leaves a
    /// write unsettled, or that has another reason than the cancelled work, is told as it is.
    pub fn retold(error: Anomaly) -> Anomaly {
        if error.prior_use_unknown() || !error.is(&Kind::Interrupted(InterruptedKind::Cancelled)) { error } else { timed_out() }
    }

    fn lapsed(&self) -> bool {
        self.end.is_some_and(|end| self.monotonic.now() >= end)
    }
}

fn timed_out() -> Anomaly {
    Anomaly::stopped(Stop::StatementTime, WriteState::NotSent, |_| {
        Anomaly::from_code(crate::errors::STATEMENT_TIMEOUT, "canceling statement due to statement timeout")
    })
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::OutcomeEffect;

    use super::*;

    fn time(limit: Option<Duration>) -> (StatementTime, CancellationToken) {
        let work = CancellationToken::new();
        (StatementTime::start(limit, rtdb_effects::system::monotonic(), work.clone()), work)
    }

    #[tokio::test]
    async fn a_step_past_the_time_is_cancelled_and_still_gives_its_own_end() {
        let (limited, work) = time(Some(Duration::from_millis(5)));
        let step = async { work.cancelled().await; "settled" };
        assert_eq!(limited.run(step).await, ("settled", true));
        assert_eq!(limited.check().unwrap_err().code, crate::errors::STATEMENT_TIMEOUT);
        let (late, work) = (limited.clone(), work.clone());
        assert_eq!(late.run(async { work.is_cancelled() }).await, (true, true), "a later step of the statement starts cancelled");
    }

    #[tokio::test]
    async fn a_statement_without_a_limit_or_within_it_is_left_alone() {
        for limit in [None, Some(Duration::from_secs(3600))] {
            let (free, work) = time(limit);
            assert_eq!(free.run(async { 7 }).await, (7, false));
            assert!(free.check().is_ok() && !work.is_cancelled());
        }
    }

    #[test]
    fn a_timeout_takes_the_place_of_a_cancellation_and_of_nothing_else() {
        let cancelled = Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "cancelled");
        let told = StatementTime::retold(cancelled.clone());
        assert_eq!((told.code.clone(), told.effect()), (crate::errors::STATEMENT_TIMEOUT, OutcomeEffect::NotApplied));
        assert!(StatementTime::retold(cancelled.with_prior_use_unknown()).prior_use_unknown());
        let other = Anomaly::from_code(crate::errors::TX_FAILED, "failed");
        assert_eq!(StatementTime::retold(other).code, crate::errors::TX_FAILED);
    }
}
