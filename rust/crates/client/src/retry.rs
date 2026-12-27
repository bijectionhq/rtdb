//! When a call is sent again, and what several sends of one submission add up to.
use std::time::Duration;

use logkeeper_effects::Entropy;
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

    /// The pause before the next send. `None` if this was the last one.
    pub(crate) fn pause(&mut self, anomaly: &Anomaly, entropy: &dyn Entropy) -> Option<Duration> {
        self.0 += 1;
        let longest = FIRST_PAUSE.saturating_mul(1 << retry_step::doublings(self.0, SENDS)?).min(LONGEST_PAUSE);
        // Without randomness the whole pause is waited for, which only costs time.
        let share = entropy.draw_u64().map_or(1.0, |drawn| drawn as f64 / u64::MAX as f64);
        Some(longest.mul_f64(share).max(anomaly.retry_after().unwrap_or_default()))
    }
}

/// Whether a call that changes nothing twice can be answered if it is sent again as it is. The doubt about an effect does not
/// matter here.
pub(crate) fn may_repeat(anomaly: &Anomaly) -> bool {
    let elsewhere = matches!(anomaly.kind, Kind::Route(RouteRefusal::Moved { .. } | RouteRefusal::NotHere { .. }));
    let told = anomaly.remedy().is_some_and(|remedy| remedy.repeat() == rtdb_value::error::Repeat::AsItIs);
    // A read of a cut that is not there yet belongs to the caller, who knows how long it is worth waiting for.
    let ahead = matches!(anomaly.kind, Kind::Busy(rtdb_value::error::BusyKind::BasisAhead));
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
            Err(SubmitError::NotApplied(anomaly)) => {
                let again = may_repeat(&anomaly);
                self.failed(false, again, anomaly)
            }
            Err(SubmitError::Unknown(anomaly)) => {
                // The key makes a repeat safe. An answer that cannot be read would only come again.
                let again = !matches!(anomaly.kind, Kind::Fault(_) | Kind::Unsupported(_) | Kind::Forbidden(_) | Kind::Incorrect(_));
                self.failed(true, again, anomaly)
            }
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

/// Keeps for a call without a key that one of its sends may have had an effect.
pub(crate) fn after(earlier: OutcomeEffect, anomaly: Anomaly) -> Anomaly {
    if earlier == OutcomeEffect::MayHaveApplied { anomaly.with_prior_use_unknown() } else { anomaly }
}

fn unsettled() -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::OutcomeUnknown).code(), "An earlier send of the submission has no answer")
}

#[cfg(test)]
mod tests {
    use logkeeper_effects::EntropyFailed;
    use rtdb_typed_model::submit::Refusal;
    use rtdb_value::error::{BusyKind, ConflictKind, FaultKind, IncorrectKind};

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
    fn refused(refusal: Refusal, recorded: bool) -> Result<Decision, SubmitError> { Ok(Decision::Refused { refusal, recorded, receipt: None }) }

    #[test]
    fn a_call_ends_after_its_last_send_and_pauses_longer_each_time() {
        let mut sends = Sends::new();
        let pauses: Vec<_> = std::iter::from_fn(|| sends.pause(&busy(), &Drawn(None))).collect();
        assert_eq!(pauses, [20, 40, 80].map(Duration::from_millis));
        assert_eq!(Sends::new().pause(&busy(), &Drawn(Some(0))), Some(Duration::ZERO));
        let told = busy().with_retry_after(Duration::from_secs(3));
        assert_eq!(Sends::new().pause(&told, &Drawn(Some(0))), Some(Duration::from_secs(3)));
    }

    #[test]
    fn only_an_answer_that_can_change_is_asked_for_again() {
        assert!(may_repeat(&busy()));
        assert!(may_repeat(&Anomaly::moved("pool-b", 2)));
        assert!(!may_repeat(&anomaly(Kind::Incorrect(IncorrectKind::Invalid))));
        assert!(!may_repeat(&anomaly(Kind::Busy(BusyKind::BasisAhead))));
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
        let conflict = SubmitError::NotApplied(anomaly(Kind::Conflict(ConflictKind::Suspended)));
        assert!(matches!(Told::default().hear(Err(conflict)), Next::Return(Err(SubmitError::NotApplied(_)))));
        assert!(matches!(Told::default().hear(Err(SubmitError::NotApplied(busy()))), Next::SendAgain(SubmitError::NotApplied(_))));
        let unreadable = SubmitError::Unknown(anomaly(Kind::Fault(FaultKind::Internal)));
        assert!(matches!(Told::default().hear(Err(unreadable)), Next::Return(Err(SubmitError::Unknown(_)))));
    }
}
