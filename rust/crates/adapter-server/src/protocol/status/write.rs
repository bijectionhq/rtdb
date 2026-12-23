//! What the refusal of a write tells of that write.
//!
//! Only the step that met the refusal knows how far the write had come. So it says it here, and a reason without that
//! knowledge never becomes a refusal that claims `NOT_APPLIED` after a step that may have written.

use rtdb_value::error::Anomaly;

use super::{Reason, Refusal, RefusalEffect, Verb, effect_behind};

/// The refusal of a call that writes. A bare reason converts into one that leaves the write open.
#[derive(Clone, Debug, PartialEq)]
pub struct WriteRefused {
    reason: Reason,
    open: bool,
}

impl From<Reason> for WriteRefused {
    fn from(reason: Reason) -> Self { Self { reason, open: true } }
}

impl WriteRefused {
    /// This call wrote nothing: it was refused before the writer had it, or the writer decided against it.
    pub fn settled(reason: Reason) -> Self { Self { reason, open: false } }

    /// `reason` tells `error`, which the writer answered. The error says whether the write can stand.
    pub fn of(reason: Reason, error: &Anomaly) -> Self { Self { reason, open: error.prior_use_unknown() } }

    pub fn reason(&self) -> &Reason { &self.reason }

    /// What the refusal says of the write of `verb`. A reason that leaves the outcome unknown leaves it open too.
    pub fn effect(&self, verb: Verb) -> RefusalEffect { effect_behind(verb, &self.reason, true, self.open) }

    pub(super) fn told(self, verb: Verb) -> Refusal {
        let effect = self.effect(verb);
        Refusal::new(self.reason, effect)
    }

    pub(crate) fn into_reason(self) -> Reason { self.reason }
}
