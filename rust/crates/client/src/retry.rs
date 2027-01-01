//! When a call is sent again, and what several sends of one submission add up to.
use rtdb_value::error::public;
use std::time::Duration;

use bijection_effects::Entropy;
use rtdb_client_api::{Decision, SubmitError};
use rtdb_value::error::{Anomaly, Kind, OutcomeEffect, Retry, RouteRefusal, UnavailableKind};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retry_step;

const SENDS: u32 = 4;
const FIRST_PAUSE: Duration = Duration::from_millis(20);
const LONGEST_PAUSE: Duration = Duration::from_secs(1);

/// The sends of one call that are left.
pub(crate) struct Sends(u32);

impl Sends {
    pub(crate) fn new() -> Self { Self(0) }

    /// The pause before the next send. `None` if this was the last one, or if waiting would exceed `budget`.
    pub(crate) fn pause(&mut self, anomaly: &Anomaly, budget: Option<Duration>, entropy: &dyn Entropy) -> Option<Duration> {
        self.0 += 1;
        let doublings = retry_step::doublings(self.0, SENDS)?;
        if anomaly.kind.retry() == Retry::Now {
            return Some(Duration::ZERO);
        }
        let longest = FIRST_PAUSE.saturating_mul(1 << doublings).min(LONGEST_PAUSE);
        let pause = longest.mul_f64(drawn_share(entropy)).max(anomaly.retry_after().unwrap_or_default());
        retry_step::affords(pause.as_nanos(), budget.map(|most| most.as_nanos())).then_some(pause)
    }
}

/// The share of the longest pause that is waited for. Without randomness it is the whole one, which only costs time.
fn drawn_share(entropy: &dyn Entropy) -> f64 {
    entropy.draw_u64().map_or(1.0, |drawn| drawn as f64 / u64::MAX as f64)
}

/// Whether a call that changes nothing twice can be answered if it is sent again as it is. The doubt about an effect does not
/// matter here.
pub(crate) fn may_repeat(anomaly: &Anomaly) -> bool {
    let elsewhere = matches!(anomaly.kind, Kind::Route(RouteRefusal::Moved { .. } | RouteRefusal::NotHere { .. }));
    let told = anomaly.remedy().is_some_and(|remedy| remedy.repeat() == rtdb_value::error::Repeat::AsItIs);
    // A read of a cut that is not there yet belongs to the caller, who knows how long it is worth waiting for.
    let ahead = anomaly.has_detail(public::BASIS_AHEAD);
    retry_step::repeats(ahead, elsewhere, told, matches!(anomaly.kind.retry(), Retry::Later | Retry::Now))
}

/// What the sends of one submission have shown so far.
#[derive(Default)]
pub(crate) struct Told {
    /// A send is without an answer, so it can still be applied.
    open: bool,
}

pub(crate) enum Next {
    Return(Result<Decision, SubmitError>),
    /// The answer if there is no other send.
    SendAgain(SubmitError),
}

impl Told {
    pub(crate) fn hear(&mut self, answer: Result<Decision, SubmitError>) -> Next {
        match answer {
            Ok(decision) => Next::Return(self.decided(decision)),
            Err(SubmitError::Forgotten(anomaly)) => Next::Return(Err(SubmitError::Forgotten(anomaly))),
            Err(SubmitError::NotApplied(anomaly)) => self.failed(false, may_repeat(&anomaly), anomaly),
            Err(SubmitError::Unknown(anomaly)) => self.failed(true, may_resubmit(&anomaly), anomaly),
        }
    }

    fn decided(&self, decision: Decision) -> Result<Decision, SubmitError> {
        if retry_step::leaves_unsettled(self.open, decision.settles_the_key()) { return Err(SubmitError::Unknown(unsettled())); }
        Ok(decision)
    }

    /// The end of a send that brought no decision, and no answer at all if `unanswered`.
    fn failed(&mut self, unanswered: bool, again: bool, anomaly: Anomaly) -> Next {
        self.open = retry_step::stays_open(self.open, unanswered);
        let error = if self.open { SubmitError::Unknown(anomaly.with_prior_use_unknown()) } else { SubmitError::NotApplied(anomaly) };
        if again { Next::SendAgain(error) } else { Next::Return(Err(error)) }
    }
}

/// Whether a submission without an answer is sent again. Its key makes that safe. An answer that cannot be read would only come
/// again.
fn may_resubmit(anomaly: &Anomaly) -> bool {
    !matches!(anomaly.kind, Kind::Fault(_) | Kind::Unsupported(_) | Kind::Forbidden(_) | Kind::Incorrect(_))
}

/// Keeps for a call without a key that one of its sends may have had an effect.
pub(crate) fn after(earlier: OutcomeEffect, anomaly: Anomaly) -> Anomaly {
    if earlier == OutcomeEffect::MayHaveApplied { anomaly.with_prior_use_unknown() } else { anomaly }
}

fn unsettled() -> Anomaly {
    Anomaly::from_code(public::OUTCOME_UNKNOWN.code(), "An earlier send of the submission has no answer")
}

#[cfg(test)]
mod tests {
    use bijection_effects::EntropyFailed;
    use rtdb_submit::submit::Refusal;
    use rtdb_value::error::{BusyKind, FaultKind, IncorrectKind};

    use super::*;

    struct Drawn(Option<u64>);

    impl Entropy for Drawn {
        fn fill_bytes(&self, dest: &mut [u8]) -> Result<(), EntropyFailed> {
            let Some(drawn) = self.0 else { return Err(EntropyFailed) };
            dest.copy_from_slice(&drawn.to_le_bytes()[..dest.len()]);
            Ok(())
        }
    }

    fn anomaly(kind: Kind) -> Anomaly { Anomaly::from_code(kind.code(), "told") }
    fn busy() -> Anomaly { anomaly(Kind::Busy(BusyKind::Busy)) }
    fn lost() -> SubmitError { SubmitError::Unknown(anomaly(Kind::Unavailable(UnavailableKind::Unavailable))) }
    fn refused(refusal: Refusal, recorded: bool) -> Result<Decision, SubmitError> { Ok(Decision::Refused { refusal: refusal.into(), recorded, receipt: None }) }

    #[test]
    fn a_call_ends_after_its_last_send_and_pauses_longer_each_time() {
        let mut sends = Sends::new();
        let pauses: Vec<_> = std::iter::from_fn(|| sends.pause(&busy(), Some(Duration::from_secs(1)), &Drawn(None))).collect();
        assert_eq!(pauses, [20, 40, 80].map(Duration::from_millis));
        assert_eq!(Sends::new().pause(&busy(), Some(Duration::from_secs(1)), &Drawn(Some(0))), Some(Duration::ZERO));
        let told = busy().with_retry_after(Duration::from_secs(3));
        assert_eq!(Sends::new().pause(&told, None, &Drawn(Some(0))), Some(Duration::from_secs(3)));
        assert_eq!(Sends::new().pause(&told, Some(Duration::from_secs(3)), &Drawn(Some(0))), Some(Duration::from_secs(3)));
        assert_eq!(Sends::new().pause(&told, Some(Duration::from_secs(2)), &Drawn(Some(0))), None);
        assert_eq!(Sends::new().pause(&busy(), Some(Duration::from_millis(10)), &Drawn(None)), None);
    }

    #[test]
    fn retry_now_retries_immediately_without_reading_retry_after() {
        let moved = Anomaly::moved("pool-b", 2).with_retry_after(Duration::from_secs(60));
        assert_eq!(Sends::new().pause(&moved, Some(Duration::from_millis(5)), &Drawn(None)), Some(Duration::ZERO));
        let mut sends = Sends::new();
        let pauses: Vec<_> = std::iter::from_fn(|| sends.pause(&moved, Some(Duration::from_millis(1)), &Drawn(None))).collect();
        assert_eq!(pauses, [Duration::ZERO; 3]);
    }

    #[test]
    fn only_an_answer_that_can_change_is_asked_for_again() {
        assert!(may_repeat(&busy()));
        assert!(may_repeat(&Anomaly::moved("pool-b", 2)));
        assert!(!may_repeat(&anomaly(Kind::Incorrect(IncorrectKind::Invalid))));
        assert!(!may_repeat(&Anomaly::from_code(public::BASIS_AHEAD.code(), "told")));
    }

    #[test]
    fn a_refusal_that_was_not_recorded_says_nothing_of_a_lost_send() {
        let mut told = Told::default();
        assert!(matches!(told.hear(Err(lost())), Next::SendAgain(SubmitError::Unknown(_))));
        assert!(matches!(told.hear(refused(Refusal::LeadsTooFar, false)), Next::Return(Err(SubmitError::Unknown(_)))));
        assert!(matches!(told.hear(Err(SubmitError::NotApplied(busy()))), Next::SendAgain(SubmitError::Unknown(_))));
    }

    #[test]
    fn a_decision_of_the_key_settles_every_send() {
        for answer in [refused(Refusal::LeadsTooFar, true), refused(Refusal::KeyConflict, false)] {
            let mut told = Told::default();
            told.hear(Err(lost()));
            let Next::Return(settled) = told.hear(answer.clone()) else { panic!("settled") };
            assert_eq!(settled, answer);
        }
    }

    #[test]
    fn a_first_send_that_applied_nothing_says_so() {
        let conflict = SubmitError::NotApplied(Anomaly::from_code(public::SUSPENDED.code(), "told"));
        assert!(matches!(Told::default().hear(Err(conflict)), Next::Return(Err(SubmitError::NotApplied(_)))));
        assert!(matches!(Told::default().hear(Err(SubmitError::NotApplied(busy()))), Next::SendAgain(SubmitError::NotApplied(_))));
        let unreadable = SubmitError::Unknown(anomaly(Kind::Fault(FaultKind::Internal)));
        assert!(matches!(Told::default().hear(Err(unreadable)), Next::Return(Err(SubmitError::Unknown(_)))));
    }
}
