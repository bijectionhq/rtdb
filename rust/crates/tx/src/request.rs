//! The closed set of kernel requests admitted at the database's ordering point.

use std::collections::BTreeSet;
use std::time::Duration;

pub use rtdb_fold_persisted::catalog::{
    Decision as PublicationDecision, PublicationRequest, PublicationView,
};
use rtdb_value::{
    error::{Anomaly, OutcomeEffect, Result},
    id::TableRef,
};
use prost::Message as _;
use sha2::{Digest, Sha256};

use crate::{
    ledger::SubmitRefusal,
    transact::{Receipt, GuardedWrite, TxKey},
};

/// The admission kind of a request, for writer admission checks: each [`Request`] family's own kind, and
/// [`RequestKind::Erasure`] for a typed submit whose every operation is an erase (the writer's `transact_kind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestKind {
    Write,
    Erasure,
    Publication,
}

/// The closed set of requests admitted by the database writer.
/// Dispatched by one exhaustive `match` in [`crate::decide`].
pub enum Request {
    Write(Box<GuardedWrite>),
    Publication(PublicationRequest),
    /// A fork family member's resolution of an erase by unit another database of its family issued: its writer's own,
    /// never a client's.
    Resolve(FamilyResolution),
    /// A place owner's internal router lifecycle transaction.
    Router(crate::typed::routers::RouterCommit),
    RouterCalibration(crate::typed::routers::RouterCalibrationCommit),
    /// A change of the anchor table (SHARD-v2 §5.1 K4, R56): an erase's freeze of its units, the clear of a stale freeze at the
    /// anchor's owner, or a purged unit's compaction. A shard writer's own, never a client's.
    Anchors(crate::anchors::AnchorCommit),
    /// A legal hold's pre-copy batch (§2.10-H.15.7): `sys.held` copies its erase's coordinator commits inside the erase's turn,
    /// before the allocation. A shard writer's own, never a client's.
    HoldCopies(crate::hold_copies::HoldCopyCommit),
}

/// A fork family member's resolution of `erase` (`spec/erasure.allium` `MemberResolvesFamilyEraseInOrder`): an erase of
/// the versions of the member's own history that carry one of the erase's units, which owes the member's own ledger
/// entry recording the resolution. Its receipt key names the erase, so a member resolves each erase once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FamilyResolution {
    pub erase: rtdb_fold_core::erasure::FamilyErase,
}

impl FamilyResolution {
    /// Its receipt key, `family-erase\0`, the issuer and the position, under the resolution namespace, and the digest of
    /// its canonical request.
    pub fn retry(&self) -> (TxKey, [u8; 32]) {
        let key = [b"family-erase\0".as_slice(), &self.erase.issuer, &self.erase.position.to_be_bytes()].concat();
        let mut digest = Sha256::new();
        digest.update(b"rtdb/family-erase/v1\0");
        digest.update(self.admission());
        (TxKey { namespace: Some(resolution_namespace()), key }, digest.finalize().into())
    }

    /// Its canonical `rtdb.tx.ResolutionAdmission` message.
    pub(crate) fn admission(&self) -> Vec<u8> {
        crate::family::proto::ResolutionAdmission {
            issuer: Some(self.erase.issuer.to_vec()),
            position: Some(self.erase.position),
            units: self.erase.units.iter().map(|unit| unit.to_vec()).collect(),
        }.encode_to_vec()
    }
}

/// The receipt namespace of every family erase resolution, which no client's namespace digests to.
pub(crate) fn resolution_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb/v1/family-erase-receipt\0").into()
}

impl Request {
    pub fn kind(&self) -> RequestKind {
        match self {
            Self::Write(_) => RequestKind::Write,
            Self::Publication(_) => RequestKind::Publication,
            Self::Resolve(_) => RequestKind::Erasure,
            Self::Router(router) if matches!(router.change, crate::typed::routers::RouterChange::Retire { .. }) => RequestKind::Erasure,
            Self::Router(_) | Self::RouterCalibration(_) => RequestKind::Write,
            Self::Anchors(_) => RequestKind::Erasure,
            // A hold's copies are the erasure's own: a suspension never blocks the right to erasure, a hold's copies included.
            Self::HoldCopies(_) => RequestKind::Erasure,
        }
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        match self {
            Self::Write(write) => write.tables(),
            Self::Publication(_) | Self::Resolve(_) => BTreeSet::new(),
            Self::Router(_) | Self::RouterCalibration(_) => BTreeSet::from([
                crate::typed::routers::router_generations_table(), crate::typed::routers::router_models_table(),
            ]),
            Self::Anchors(_) => BTreeSet::new(),
            Self::HoldCopies(_) => {
                let held = rtdb_typed::model::legal_hold_definition().table;
                std::iter::once(held.table_ref()).chain(rtdb_typed::seek::Index::ALL.map(|kind| kind.of(&held))).collect()
            }
        }
    }

    pub fn admission_bytes(&self) -> Result<u64> {
        match self {
            Self::Write(write) => write.admission_bytes(),
            Self::Publication(_) | Self::Resolve(_) => Ok(0),
            Self::Router(request) => Ok(request.admission_bytes()),
            Self::RouterCalibration(request) => Ok(request.admission_bytes()),
            Self::Anchors(commit) => Ok(commit.admission_bytes()),
            Self::HoldCopies(commit) => Ok(commit.admission_bytes()),
        }
    }
}

/// Typed refusal for a `Request::Write` submission (Pass E §3.3, Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum WriteRefusal {
    /// Ledger domain refusal (`KeyConflict`, `KeyExpired`, `KeyWindowTooLong`); always `NotApplied`.
    Ledger(SubmitRefusal),
    /// Any other refusal or interruption, carrying its typed `Anomaly`.
    Anomaly(Anomaly),
}

/// Per-family outcome for `Request::Write` (Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum WriteOutcome {
    Applied(Receipt),
    NotYet { retry_after: Duration },
    Refused { refusal: WriteRefusal, effect: OutcomeEffect },
}

impl WriteOutcome {
    pub fn from_ledger_refusal(refusal: SubmitRefusal) -> Self {
        Self::Refused {
            refusal: WriteRefusal::Ledger(refusal),
            effect: OutcomeEffect::NotApplied,
        }
    }

    pub fn from_anomaly(anomaly: Anomaly, handed_off: bool) -> Self {
        let effect = if handed_off { anomaly.effect() } else { OutcomeEffect::NotApplied };
        Self::Refused { refusal: WriteRefusal::Anomaly(anomaly), effect }
    }

    /// `None` when applied, else `Some(NotApplied | MayHaveApplied)`.
    pub const fn effect(&self) -> Option<OutcomeEffect> {
        match self {
            Self::Applied(_) => None,
            Self::NotYet { .. } => Some(OutcomeEffect::NotApplied),
            Self::Refused { effect, .. } => Some(*effect),
        }
    }
}

/// Per-family outcome for `Request::Publication` (Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum PublicationOutcome {
    Decided(PublicationDecision),
    Refused { anomaly: Anomaly, effect: OutcomeEffect },
}

impl PublicationOutcome {
    pub fn from_anomaly(anomaly: Anomaly, handed_off: bool) -> Self {
        let effect = if handed_off { anomaly.effect() } else { OutcomeEffect::NotApplied };
        Self::Refused { anomaly, effect }
    }

    pub const fn effect(&self) -> Option<OutcomeEffect> {
        match self {
            Self::Decided(_) => None,
            Self::Refused { effect, .. } => Some(*effect),
        }
    }
}

/// Closed per-family outcome sum matching [`Request`] (Pass E §3.1, Pass N §3.2, Amendment 9).
#[derive(Clone, Debug)]
pub enum RequestOutcome {
    Write(WriteOutcome),
    Publication(PublicationOutcome),
}

impl RequestOutcome {
    pub const fn kind(&self) -> RequestKind {
        match self {
            Self::Write(_) => RequestKind::Write,
            Self::Publication(_) => RequestKind::Publication,
        }
    }

    /// `None` when applied/decided, else `Some(OutcomeEffect::{NotApplied, MayHaveApplied})`.
    pub const fn effect(&self) -> Option<OutcomeEffect> {
        match self {
            Self::Write(outcome) => outcome.effect(),
            Self::Publication(outcome) => outcome.effect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_family_outcomes_classify_not_applied_and_may_have_applied() {
        use rtdb_value::{
            error::{Code, InterruptedKind, Kind},
            timestamp::Timestamp,
        };

        let ledger = WriteOutcome::from_ledger_refusal(SubmitRefusal::KeyExpired {
            not_after: Timestamp(100),
        });
        assert_eq!(ledger.effect(), Some(OutcomeEffect::NotApplied));
        assert_eq!(RequestOutcome::Write(ledger).kind(), RequestKind::Write);

        let not_yet = WriteOutcome::NotYet { retry_after: Duration::from_millis(50) };
        assert_eq!(not_yet.effect(), Some(OutcomeEffect::NotApplied));

        let unknown = Anomaly::from_code(
            Code::new("rtdb/completion-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown)),
            "append outcome unknown",
        );
        assert_eq!(WriteOutcome::from_anomaly(unknown.clone(), false).effect(), Some(OutcomeEffect::NotApplied));
        assert_eq!(WriteOutcome::from_anomaly(unknown.clone(), true).effect(), Some(OutcomeEffect::MayHaveApplied));

        let conflict = Anomaly::from_code(rtdb_value::error::Code::new("rtdb/claim-conflict", rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict)), "stale claim");
        assert_eq!(WriteOutcome::from_anomaly(conflict, true).effect(), Some(OutcomeEffect::NotApplied));


        let pub_ok = RequestOutcome::Publication(PublicationOutcome::Decided(PublicationDecision::Applied));
        assert_eq!(pub_ok.kind(), RequestKind::Publication);
        assert_eq!(pub_ok.effect(), None);
        assert_eq!(PublicationOutcome::from_anomaly(unknown, true).effect(), Some(OutcomeEffect::MayHaveApplied));
    }
}
