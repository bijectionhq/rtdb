//! The fence premises that travel with a canonical ordered write.

use std::collections::BTreeSet;

use rtdb_fold_persisted::history::{DbHead, FenceEdits, FoldedFences};
use rtdb_typed::{
    fence::{
        FenceAuthorityRefusal, FenceClaim, FenceId, FenceIncarnation, FenceNamespace, FenceRefusal,
        FenceValue, FenceWrite, LineageStamp,
    },
    judge::judge_fence_claims,
    submit::{Mutation, Refusal},
};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, BusyKind, Kind, Result as TxResult},
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FencePremises {
    pub claims: Vec<FenceClaim>,
    pub expected_incarnation: Option<FenceIncarnation>,
}

impl FencePremises {
    pub fn is_empty(&self) -> bool {
        self.claims.is_empty() && self.expected_incarnation.is_none()
    }
}

/// The owner's application of the home enrollment gate at the ordered predecessor.
#[derive(Clone, Copy, Debug)]
pub struct FenceGate {
    pub incarnation: FenceIncarnation,
    pub enrollment: FenceEnrollment,
}

#[derive(Clone, Copy, Debug)]
pub enum FenceEnrollment {
    Enrolled,
    Unenrolled,
    Pending(FenceId),
    Unavailable,
}

impl FenceGate {
    pub(super) fn for_predecessor(head: &DbHead, owner_gate: Option<Self>) -> Self {
        let incarnation = head.fence_incarnation();
        owner_gate.filter(|gate| gate.incarnation == incarnation)
            .unwrap_or(Self { incarnation, enrollment: FenceEnrollment::Unenrolled })
    }

    pub(super) fn unready(self, head: &DbHead, claims: &[FenceClaim]) -> Result<Option<FenceId>, Anomaly> {
        match self.enrollment {
            FenceEnrollment::Unavailable => Err(registers_unavailable().with_prior_use_unknown()),
            FenceEnrollment::Pending(fence) => Ok(Some(fence)),
            FenceEnrollment::Unenrolled => Ok(claims.first().map(|claim| claim.fence)),
            FenceEnrollment::Enrolled => Ok(claims.iter().map(|claim| claim.fence).find(|fence| {
                !head.fence_floors().claim_enrollment(fence.namespace, fence.key.lineage.ledger)
                    .is_some_and(|tag| tag.lineage == fence.key.lineage)
            })),
        }
    }

    pub(super) fn require_incarnation(
        self,
        expected: Option<FenceIncarnation>,
    ) -> Result<(), Refusal> {
        if expected.is_some_and(|expected| self.incarnation != expected) {
            return Err(Refusal::IncarnationChanged);
        }
        Ok(())
    }

    pub(super) fn judge(self, head: &DbHead, claims: &[FenceClaim]) -> Result<(), FenceRefusal> {
        judge_fence_claims(head.fence_floors(), self.incarnation, matches!(self.enrollment, FenceEnrollment::Enrolled), claims)
    }
}

/// A pre-append cell authorization, scoped to one database, namespace and incarnation.
/// The object-store directory entries precede the linearizable lineage read.
#[derive(Clone, Debug)]
pub struct FenceAdmission {
    pub incarnation: FenceIncarnation,
    pub namespace: FenceNamespace,
    pub enrolled: BTreeSet<DatabaseId>,
    pub current_lineage: LineageStamp,
}

pub(super) fn selected_fence_operations(ops: &[Mutation]) -> Vec<FenceWrite> {
    ops.iter()
        .filter_map(|op| match op {
            Mutation::Fence(operation) => Some(operation.clone()),
            _ => None,
        })
        .collect()
}

pub(super) fn prepare_fence_edits(
    head: &DbHead,
    namespace: FenceNamespace,
    incarnation: FenceIncarnation,
    operations: Vec<FenceWrite>,
    authorization: Option<&FenceAdmission>,
    at: Version,
) -> TxResult<Option<(FenceEdits, FoldedFences)>> {
    let Some(edits) = FenceEdits::new(namespace, incarnation, operations) else {
        return Ok(None);
    };
    let authority =
        authorization.filter(|auth| auth.namespace == namespace && auth.incarnation == incarnation);
    for operation in edits.operations() {
        let ledger = operation.ledger().ok_or_else(|| authority_refusal(FenceAuthorityRefusal::MissingIssuer))?;
        let tag = head.fence_floors().enrollment(namespace, ledger);
        let enrolling = tag.is_none() || operation.issuer().zip(tag)
            .is_some_and(|(issued, tag)| issued.store_epoch != tag.store_epoch);
        let sealed_retry = matches!(operation, FenceWrite::Raise { key, issued_under: None, .. }
            if head.fence_floors().get(FenceId { namespace, key: *key }).is_some_and(|state| state.value == FenceValue::Sealed));
        if operation.issuer().is_none() && (!enrolling || sealed_retry) {
            continue;
        }
        if operation.issuer().is_none() {
            return Err(authority_refusal(FenceAuthorityRefusal::MissingIssuer));
        }
        let authority = authority.ok_or_else(registers_unavailable)?;
        if enrolling && !authority.enrolled.contains(&ledger) {
            return Err(registers_unavailable());
        }
        authority
            .current_lineage
            .admit(operation, enrolling)
            .map_err(|refusal| fence_lineage_refusal(refusal, authority.current_lineage.issuer()))?;
        if let Some(issuer) = operation.issuer()
            && let Some(local) = head.fence_floors().authority(namespace)
        {
            local.admit_floor(issuer).map_err(|refusal| fence_lineage_refusal(refusal, local.floor()))?;
        }
    }
    let folded = edits.fold(head.fence_floors(), at)?;
    Ok(Some((edits, folded)))
}

pub(super) fn committed_fence_noop(
    edits: &FenceEdits,
    committed: Option<&DbHead>,
    at: Version,
) -> TxResult<(
    rtdb_value::coord::TimedCut,
    Vec<rtdb_typed::fence::FenceState>,
)> {
    let pending = || {
        Anomaly::from_code(
            Kind::Busy(BusyKind::Busy).code(),
            "Fence evidence is awaiting committed read-back",
        )
    };
    let head = committed
        .filter(|head| head.fence_incarnation() == edits.incarnation())
        .ok_or_else(pending)?;
    let folded = edits.fold(head.fence_floors(), at).map_err(|_| pending())?;
    if folded.changed {
        return Err(pending());
    }
    Ok((head.head(), folded.states))
}

fn registers_unavailable() -> Anomaly {
    Anomaly::from_code(
        rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE,
        "The fence register authorization is unavailable",
    )
}

fn authority_refusal(refusal: FenceAuthorityRefusal) -> Anomaly {
    let (code, message) = match refusal {
        FenceAuthorityRefusal::MissingIssuer => (
            Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
            "An enrolling fence raise requires its issued lineage",
        ),
        FenceAuthorityRefusal::RegisterBehind => (
            rtdb_typed::errors::FENCE_REGISTER_BEHIND,
            "The cell fence register is behind the issued lineage",
        ),
        FenceAuthorityRefusal::RegisterRebuilt => (
            rtdb_typed::errors::FENCE_REGISTER_REBUILT,
            "The same fence lineage has been rebuilt at a later store edition",
        ),
        FenceAuthorityRefusal::Superseded | FenceAuthorityRefusal::InconsistentGeneration => (
            rtdb_typed::errors::FENCE_LINEAGE_SUPERSEDED,
            "The issued fence lineage is superseded",
        ),
    };
    Anomaly::from_code(code, message)
}

fn fence_lineage_refusal(refusal: FenceAuthorityRefusal, current: rtdb_typed::fence::FenceIssuer) -> Anomaly {
    let error = authority_refusal(refusal);
    if refusal != FenceAuthorityRefusal::Superseded {
        return error;
    }
    error.with_context("fence-lineage", serde_json::json!(current.lineage.bytes()))
        .with_context("fence-generation", current.generation.get().into())
        .with_context("fence-store-epoch", current.store_epoch.into())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use rtdb_typed::fence::{FenceIssuer, FenceKey, FenceLineage};

    use super::*;

    #[test]
    fn fence_noop_requires_the_committed_value_even_when_speculation_already_raised_it() {
        let database = DatabaseId([6; 16]);
        let ledger = DatabaseId([8; 16]);
        let namespace = FenceNamespace([5; 32]);
        let lineage = FenceLineage::first(ledger);
        let issuer = FenceIssuer {
            store_epoch: 0,
            generation: NonZeroU64::new(1).unwrap(),
            lineage,
        };
        let current_lineage = LineageStamp::new(issuer, BTreeSet::new(), lineage).unwrap();
        let committed = DbHead::genesis(database.0);
        let incarnation = committed.fence_incarnation();
        let raise = FenceWrite::Raise {
            key: FenceKey { lineage, slot: 1 },
            value: FenceValue::at(19).unwrap(),
            issued_under: Some(issuer),
        };
        let admitted = FenceAdmission {
            incarnation,
            namespace,
            enrolled: BTreeSet::from([ledger]),
            current_lineage,
        };
        let no_enrollment = prepare_fence_edits(
            &committed,
            namespace,
            incarnation,
            vec![raise.clone()],
            None,
            Version(8),
        );
        assert_eq!(
            no_enrollment.err().unwrap().code,
            rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE
        );
        let (edits, changed) = prepare_fence_edits(
            &committed,
            namespace,
            incarnation,
            vec![raise],
            Some(&admitted),
            Version(8),
        )
        .unwrap()
        .unwrap();
        assert!(changed.changed);
        assert!(committed_fence_noop(&edits, Some(&committed), Version(9)).is_err());
        let committed = committed.with_fence_floors(changed.register);
        let (_, states) = committed_fence_noop(&edits, Some(&committed), Version(9)).unwrap();
        assert_eq!(states, changed.states);
        assert_eq!(states[0].raised_at, Version(8));
    }
}
