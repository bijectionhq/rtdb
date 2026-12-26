//! What the refusal of a lifecycle order tells of the order.
//!
//! A caller repeats an order until it is answered, so a refusal speaks of every attempt. `NOT_APPLIED` needs a proof that no
//! attempt was recorded until then, or a recorded decision that the order did nothing. Everything else is `MAY_HAVE_APPLIED`.
//! Without that decision `NOT_APPLIED` speaks up to the refusal only: a send that is still under way can do the order later
//! (`Refusal.Effect` in `data/refusal.proto`).

use rtdb_cell::lifecycle::desk::OrderRefused;

use super::{Reason, Refusal, RefusalEffect, Verb, effect, outcome_unknown, told_of};
use effect::OrderKnowledge;

/// The refusal of a lifecycle order. No reason turns into one by itself: each place says what it knows of the order.
#[derive(Clone, Debug, PartialEq)]
pub struct Refused {
    reason: Reason,
    known: OrderKnowledge,
}

impl Refused {
    /// This attempt or an earlier one can have done the order.
    pub(crate) fn open(reason: Reason) -> Self { Self { reason, known: OrderKnowledge::Nothing } }

    /// Refused before this attempt ordered anything.
    pub(crate) fn before_order(reason: Reason) -> Self { Self { reason, known: OrderKnowledge::ThisOne } }

    /// No attempt was recorded until this refusal, or the order is decided and did nothing.
    pub(crate) fn settled(reason: Reason) -> Self { Self { reason, known: OrderKnowledge::Settled } }

    /// `reason` answers a question about the order, which changed nothing. A spent id is told of a fork that may have been born.
    pub(crate) fn replayed(reason: Reason) -> Self {
        let known = effect::replay_knowledge(matches!(reason, Reason::ForkIdSpent(_)));
        Self { reason, known }
    }

    /// `reason` tells the refusal of the desk or of Control.
    pub(crate) fn of(reason: Reason, refused: &OrderRefused) -> Self {
        if refused.is_without_effect() { Self::settled(reason) } else { Self::open(reason) }
    }

    pub fn reason(&self) -> &Reason { &self.reason }

    pub(super) fn told(self, verb: Verb) -> Refusal {
        let Self { reason, known } = self;
        let decided = matches!(reason, Reason::BirthEndedUnborn(_) | Reason::RestoreGivenUp(_));
        let used = matches!(reason, Reason::KeyConflict(_) | Reason::KeyExpired(_));
        let settled = effect::order_settled(known, decided, used);
        let effect = told_of(effect::write_behind(
            false, verb.order_is_open(settled), verb.is_keyed_write(), verb.is_mutating(), true, outcome_unknown(&reason),
        ));
        let appended_nothing = effect::order_unappended(known, effect == RefusalEffect::MayHaveApplied);
        Refusal { appended_nothing, ..Refusal::new(reason, effect) }
    }
}
