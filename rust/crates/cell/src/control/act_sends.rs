//! The sends of one lifecycle act to the nodes of its pool, one after another.

#[path = "act_sends_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod act_sends_step;

use rtdb_cell_registers::records::LifecycleOutcome;
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::outcome::{Fate, Turn};
use act_sends_step::{Delivery, Retry as ActRetry, Trail};

use crate::lifecycle::dispatch_unavailable;
use crate::peer::Answer;

use super::repeat_ask::{ActHeard, act_fate};

/// What the nodes asked so far left of the act. A node may have applied it although a later one refuses it, so the call
/// ends with that said.
pub(super) struct ActSends {
    trail: Trail<Anomaly>,
}

/// What a node's answer lets control do next.
pub(super) enum Next {
    Acted(LifecycleOutcome),
    /// The call ends with this error.
    End(Anomaly),
    /// Another node may take the act. The error says how long to wait first.
    Ask,
}

impl ActSends {
    pub(super) fn new() -> Self {
        Self { trail: act_sends_step::fresh() }
    }

    /// Takes the answer of one node. The dialer marks each error that came after it sent the act, so an unmarked one was
    /// raised before the send and says nothing of the act.
    pub(super) fn answered(&mut self, reply: Result<Answer>) -> Next {
        let (heard, error) = match reply {
            Ok(Answer::Acted(outcome)) => return Next::Acted(outcome),
            Ok(Answer::Refused(refusal)) => (ActHeard::Refused {
                of_one_node: super::of_one_node(&refusal), may_stand: refusal.prior_use_unknown(), reason: refusal.kind.fate_under(false),
            }, refusal),
            Ok(_) => (ActHeard::Unanswered,
                Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, "A node answered a lifecycle act with something else")),
            Err(error) => {
                let heard = match act_sends_step::delivery(error.prior_use_unknown()) {
                    Delivery::Unanswered => ActHeard::Unanswered,
                    Delivery::Unsent => ActHeard::Unsent,
                };
                (heard, error)
            }
        };
        self.undecided(act_fate(heard), error)
    }

    fn undecided(&mut self, fate: Fate, error: Anomaly) -> Next {
        // Only the doubt of an earlier send is added to this error.
        let error = self.settled(error);
        let doubtful = act_sends_step::after(self.trail.doubtful, matches!(fate, Fate::Unknown { .. }));
        let turn = match fate.turn() {
            Turn::Stop => ActRetry::Stop,
            Turn::Again => ActRetry::Again,
            Turn::SameKey => ActRetry::SameKey,
        };
        match act_sends_step::route(turn, error) {
            Err(error) => {
                self.trail.doubtful = doubtful;
                Next::End(error)
            }
            Ok(error) => {
                self.trail = act_sends_step::remember(doubtful, error);
                Next::Ask
            }
        }
    }

    fn settled(&self, error: Anomaly) -> Anomaly {
        if act_sends_step::needs_mark(self.trail.doubtful, error.prior_use_unknown()) {
            error.with_prior_use_unknown()
        } else {
            error
        }
    }

    /// The error that the last node asked gave.
    pub(super) fn last(&self) -> Option<&Anomaly> { act_sends_step::last(&self.trail) }

    /// The end of a call whose time ran out.
    pub(super) fn expired(self) -> Anomaly {
        self.settled(dispatch_unavailable())
    }

    /// The end of a call that has no further node to ask.
    pub(super) fn exhausted(self) -> Anomaly {
        match act_sends_step::exhausted(self.trail) {
            Some(error) => error,
            None => dispatch_unavailable(),
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::errors::{ACCESS_DENIED, ACT_OUTCOME, NO_NODE, POOL_NOT_EMPTY};
    use rtdb_value::error::{Code, Kind, OutcomeEffect, Retry, RouteRefusal};

    use super::*;

    fn refused(code: Code) -> Result<Answer> {
        Ok(Answer::Refused(Anomaly::from_code(code, "refused")))
    }

    fn closing() -> Code { Kind::Route(RouteRefusal::WriterClosing).code() }

    #[test]
    fn a_clean_refusal_after_a_send_of_unknown_fate_says_that_the_act_may_have_applied() {
        let mut sends = ActSends::new();
        assert!(matches!(sends.answered(refused(ACT_OUTCOME)), Next::Ask));
        let Next::End(ended) = sends.answered(refused(POOL_NOT_EMPTY)) else { panic!("a definite refusal ends the call") };
        assert_eq!(ended.code, POOL_NOT_EMPTY);
        assert!(ended.prior_use_unknown());

        let mut sends = ActSends::new();
        assert!(matches!(sends.answered(refused(ACT_OUTCOME)), Next::Ask));
        assert!(matches!(sends.answered(refused(closing())), Next::Ask));
        assert_eq!(sends.exhausted().effect(), OutcomeEffect::MayHaveApplied);
    }

    /// (Unrun.) The seal landed there and a later step met a busy store. The next node answers the act as done.
    #[test]
    fn an_act_that_may_stand_is_asked_of_the_next_node_and_never_told_as_undone() {
        let marked = |code: Code| Ok(Answer::Refused(Anomaly::from_code(code, "later step").with_prior_use_unknown()));
        for passing in [closing(), ACT_OUTCOME] {
            let mut sends = ActSends::new();
            assert!(matches!(sends.answered(marked(passing)), Next::Ask));
            let Next::End(ended) = sends.answered(refused(ACCESS_DENIED)) else { panic!("a definite refusal ends the call") };
            assert!(ended.prior_use_unknown());
        }
        let mut sends = ActSends::new();
        let Next::End(ended) = sends.answered(marked(POOL_NOT_EMPTY)) else { panic!("the reason does not pass by itself") };
        assert!(ended.prior_use_unknown());
    }

    #[test]
    fn a_node_of_another_replication_policy_does_not_speak_for_its_pool() {
        let differs = rtdb_frame_evidence::errors::REPLICATION_DIFFERS;
        assert_eq!(differs.kind.retry(), Retry::Never, "that node says the same each time");
        let mut sends = ActSends::new();
        // An error that crossed the wire has the code of its kind.
        assert!(matches!(sends.answered(refused(differs.kind.code())), Next::Ask));
        let last = sends.exhausted();
        assert!(last.is(&differs.kind));
        assert_eq!(last.effect(), OutcomeEffect::MayHaveApplied);
    }

    #[test]
    fn a_refusal_after_sends_that_did_nothing_stays_definite() {
        let mut sends = ActSends::new();
        let unsent = Err(Anomaly::from_code(NO_NODE, "not reached"));
        assert!(matches!(sends.answered(unsent), Next::Ask));
        assert!(matches!(sends.answered(refused(closing())), Next::Ask));
        let Next::End(ended) = sends.answered(refused(ACCESS_DENIED)) else { panic!("a definite refusal ends the call") };
        assert_eq!((ended.retry(), ended.effect()), (Retry::Never, OutcomeEffect::NotApplied));
    }

    #[test]
    fn a_lost_reply_ends_the_call_and_a_late_end_keeps_the_doubt() {
        let mut sends = ActSends::new();
        let lost = Err(Anomaly::from_code(NO_NODE, "lost").with_prior_use_unknown());
        assert!(matches!(sends.answered(lost), Next::End(error) if error.prior_use_unknown()));
        assert!(sends.expired().prior_use_unknown());
        assert!(!ActSends::new().expired().prior_use_unknown());
    }
}
