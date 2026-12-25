//! What the refusal of a write tells of that write.
//!
//! Only the step that met the refusal knows how far the write had come. So it says it here, and a reason without that
//! knowledge never becomes a refusal that claims `NOT_APPLIED` after a step that may have written.

use rtdb_value::{error::Anomaly, outcome::Fate};
use tonic::Status;

use super::{
    Reason, Refusal, RefusalEffect, Verb, cancelled_status, effect_behind, lost_effect, order_status, status_before_handoff,
    status_from_anomaly, status_from_verb_anomaly, unsettled_write_status,
};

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

/// The status that ends a call which writes. The handler of such a call answers `Result<_, WriteStatus>`, and a plain
/// [`Status`] does not turn into one: each way out names the step that ended the call, and the step gives the effect.
pub(crate) struct WriteStatus(Status);

impl WriteStatus {
    /// `status` of an edit without a retry key that was refused before anything was handed on. It speaks of this call only.
    pub(crate) fn refused(status: Status) -> Self { Self(status) }

    /// `status` of a call of `verb` that was refused before its backend had it. Under a key it leaves an earlier call open.
    pub(crate) fn before(verb: Verb, status: Status) -> Self { Self(status_before_handoff(verb, status)) }

    /// No answer of the backend of `verb`, which had the call.
    pub(crate) fn lost(verb: Verb) -> Self { Self(cancelled_status(lost_effect(verb))) }

    /// What the backend of `verb` answered.
    pub(crate) fn answered(verb: Verb, error: Anomaly) -> Self { Self(status_from_verb_anomaly(verb, error, true)) }

    /// `status` of the handler of `verb`. An order stays open, whatever refused it.
    pub(crate) fn of_handler(verb: Verb, status: Status) -> Self { Self(order_status(verb, status)) }

    /// What the owner of an edit answered. An edit that was cancelled or ran out of time may have applied.
    pub(crate) fn edited(error: Anomaly) -> Self {
        let effect = match error.fate_after_send() {
            Fate::Unknown { .. } => RefusalEffect::MayHaveApplied,
            Fate::Refused | Fate::Transient => RefusalEffect::NotApplied,
        };
        Self(status_from_anomaly(error, effect))
    }

    /// `status` of a node that an edit was sent to. A status without a typed error is the transport's own, and says nothing
    /// of what the node did.
    pub(crate) fn of_node(status: Status) -> Self {
        match rtdb_wire::grpc::decode_status_anomaly(&status) {
            Some(error) => Self::edited(error),
            None => Self(unsettled_write_status(status)),
        }
    }

    pub(crate) fn into_status(self) -> Status { self.0 }
}

/// The way out through the door. Nothing leads back: a [`Status`] says nothing of the step that ended the call.
impl From<WriteStatus> for Status {
    fn from(ended: WriteStatus) -> Self { ended.0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{proto::refusal::Effect, status::decode_status_refusal};
    use rtdb_value::error::{ConflictKind, InterruptedKind, Kind};

    fn effect(ended: WriteStatus) -> Effect { decode_status_refusal(&ended.into_status()).expect("a typed refusal").effect() }

    /// (Unrun.)
    #[test]
    fn an_edit_that_ran_out_of_time_or_lost_its_node_may_have_applied_and_a_conflicting_one_did_not() {
        let refused = |kind: Kind| Anomaly::from_code(kind.code(), "refused");
        for interrupted in [InterruptedKind::DeadlineExceeded, InterruptedKind::Cancelled, InterruptedKind::CompletionUnknown] {
            let kind = Kind::Interrupted(interrupted);
            assert_eq!(effect(WriteStatus::edited(refused(kind.clone()))), Effect::MayHaveApplied);
            assert_eq!(effect(WriteStatus::of_node(rtdb_wire::grpc::anomaly(refused(kind)))), Effect::MayHaveApplied);
        }
        let conflict = || refused(Kind::Conflict(ConflictKind::Conflict));
        assert_eq!(effect(WriteStatus::edited(conflict())), Effect::NotApplied);
        assert_eq!(effect(WriteStatus::of_node(rtdb_wire::grpc::anomaly(conflict()))), Effect::NotApplied);
        for lost in [Status::unavailable("gone"), Status::cancelled("gone"), Status::unknown("gone"), Status::invalid_argument("gone")] {
            assert_eq!(effect(WriteStatus::of_node(lost)), Effect::MayHaveApplied, "nobody typed it");
        }
    }
}
