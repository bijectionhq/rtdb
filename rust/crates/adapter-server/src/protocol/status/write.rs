//! What the refusal of a write tells of that write.
//!
//! Only the step that met the refusal knows how far the write had come. So it says it here, and a reason without that
//! knowledge never becomes a refusal that claims `NOT_APPLIED` after a step that may have written.

use rtdb_value::{error::Anomaly, outcome::Fate};
use tonic::Status;

use super::{
    Effect, Reason, Refusal, RefusalEffect, Verb, cancelled_status, decode_status_refusal, effect_behind, lost_effect, pin_reason,
    status_before_handoff, status_from_anomaly, status_from_verb_anomaly, status_step, unappended_write_status,
    unsettled_write_status,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod write_step;

/// The refusal of a call that writes. A bare reason does not turn into one: whoever has only a reason says that the write
/// stays [`Self::open`].
#[derive(Clone, Debug, PartialEq)]
pub struct WriteRefused {
    reason: Reason,
    open: bool,
}

impl WriteRefused {
    /// The write can stand: it was done before `reason` came up, or nobody knows.
    pub fn open(reason: Reason) -> Self { Self { reason, open: true } }

    /// This call wrote nothing: it was refused before the writer had it, or the writer decided against it.
    pub fn settled(reason: Reason) -> Self { Self { reason, open: false } }

    /// `reason` tells `error`, which the writer answered. The error says whether the write can stand.
    pub fn of(reason: Reason, error: &Anomaly) -> Self { Self { reason, open: error.prior_use_unknown() } }

    pub fn reason(&self) -> &Reason { &self.reason }

    /// What the refusal says of the write of `verb`. A reason that leaves the outcome unknown leaves it open too.
    pub fn effect(&self, verb: Verb) -> RefusalEffect { effect_behind(verb, &self.reason, true, self.open) }

    /// Whether the refusal of `verb` leaves its write open.
    pub(crate) fn leaves_open(&self, verb: Verb) -> bool { write_step::leaves_open(Some(self.effect(verb) == RefusalEffect::NotApplied)) }

    pub(super) fn told(self, verb: Verb) -> Refusal {
        let effect = self.effect(verb);
        let reason = match verb {
            Verb::PinFeed | Verb::ReleaseFeedPin => pin_reason(self.reason, effect),
            _ => self.reason,
        };
        Refusal::new(reason, effect)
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

    /// `status` of the handler of `verb`, which had the call. An order stays open, whatever refused it. So does any write
    /// whose status tells no effect: that one is the transport's, or somebody forgot it.
    pub(crate) fn of_handler(verb: Verb, status: Status) -> Self {
        let told = decode_status_refusal(&status).is_some();
        if status_step::handler_unsettled(verb.is_order(), verb.is_mutating(), told) {
            Self::unsettled(status)
        } else {
            Self(status)
        }
    }

    /// `status` of a call that may have written, or whose key nobody looked up.
    pub(crate) fn unsettled(status: Status) -> Self { Self(unsettled_write_status(status)) }

    /// `error` came behind a write that stands.
    pub(crate) fn behind(error: Anomaly) -> Self { Self::unsettled(rtdb_wire::grpc::anomaly(error)) }

    /// `status` of a call under a key that appended nothing. An earlier call under the key can have.
    pub(crate) fn unappended(status: Status) -> Self { Self(unappended_write_status(status)) }

    /// Whether this end leaves the write open.
    pub(crate) fn leaves_open(&self) -> bool {
        write_step::leaves_open(decode_status_refusal(&self.0).map(|refusal| refusal.effect() == Effect::NotApplied))
    }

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

    /// (Unrun.)
    #[test]
    fn a_handler_that_forgets_the_effect_leaves_its_write_open_and_no_read() {
        let forgotten = || Status::invalid_argument("no effect");
        assert!(WriteStatus::of_handler(Verb::PinFeed, forgotten()).leaves_open());
        assert_eq!(effect(WriteStatus::of_handler(Verb::PinFeed, forgotten())), Effect::MayHaveApplied);
        assert!(decode_status_refusal(&WriteStatus::of_handler(Verb::ReadPinRegister, forgotten()).into_status()).is_none());
        let settled = WriteStatus::before(Verb::PinFeed, forgotten());
        assert!(!settled.leaves_open());
        assert!(!WriteStatus::of_handler(Verb::PinFeed, settled.into_status()).leaves_open());
        assert!(WriteStatus::before(Verb::Submit, forgotten()).leaves_open(), "an earlier call under the key can have written");
    }

    #[test]
    fn a_definite_handler_status_cannot_settle_an_order() {
        for &verb in Verb::ALL {
            let status = WriteStatus::before(Verb::PinFeed, Status::invalid_argument("refused")).into_status();
            assert_eq!(effect(WriteStatus::of_handler(verb, status)) == Effect::MayHaveApplied, verb.is_order(), "{verb:?}");
        }
    }
}
