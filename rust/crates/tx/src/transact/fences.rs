//! The fence premises that travel with a canonical ordered write.

use rtdb_fold_persisted::history::{DbHead, FenceEdits, FoldedFences};
use rtdb_typed_model::{
    fence::{
        FenceAuthorityRefusal, FenceClaim, FenceId, FenceIncarnation, FenceNamespace, FenceRefusal, FenceValue,
        FenceWrite,
    },
    submit::{Mutation, Refusal},
};
use rtdb_typed_engine::judge::judge_fence_claims;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{Anomaly, BusyKind, CurrentLineage, Kind, Result as TxResult};

use super::{fence_gate::{Readiness, Register, readiness, same_incarnation}, fence_premise::{FencePremise, fence_premise}};

pub use crate::model::{FenceAdmission, FenceEnrollment, FenceGate};

#[path = "fences_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fences_step;
use fences_step as step;

fn incarnation_key(at: FenceIncarnation) -> (u128, u64) {
    (u128::from_be_bytes(at.database.0), at.marker.0)
}

impl FenceGate {
    pub(super) fn for_predecessor(head: &DbHead, owner_gate: Option<Self>) -> Self {
        let incarnation = head.fence_incarnation();
        owner_gate.filter(|gate| same_incarnation(incarnation_key(gate.incarnation), incarnation_key(incarnation)))
            .unwrap_or(Self { incarnation, enrollment: FenceEnrollment::Unenrolled })
    }

    pub(super) fn unready(self, head: &DbHead, claims: &[FenceClaim]) -> Result<Option<FenceId>, Anomaly> {
        let (register, named) = match self.enrollment {
            FenceEnrollment::Unavailable => (Register::Unavailable, None),
            FenceEnrollment::Pending(fence) => (Register::Pending, Some(fence)),
            FenceEnrollment::Unenrolled => (Register::Unasked, None),
            FenceEnrollment::Enrolled => (Register::Confirmed, None),
        };
        let enrolled: Vec<bool> = claims.iter().map(|claim| {
            head.fence_floors().claim_enrollment(claim.fence.namespace, claim.fence.key.lineage.ledger)
                .is_some_and(|tag| tag.lineage == claim.fence.key.lineage)
        }).collect();
        match readiness(register, &enrolled) {
            Readiness::Unknown => Err(registers_unavailable().with_prior_use_unknown()),
            Readiness::Named => Ok(named),
            Readiness::Claim(at) => Ok(claims.get(at).map(|claim| claim.fence)),
            Readiness::Ready => Ok(None),
        }
    }

    pub(super) fn require_incarnation(
        self,
        expected: Option<FenceIncarnation>,
    ) -> Result<(), Refusal> {
        if !step::accepts_incarnation(incarnation_key(self.incarnation), expected.map(incarnation_key)) {
            return Err(Refusal::IncarnationChanged);
        }
        Ok(())
    }

    pub(super) fn judge(self, head: &DbHead, claims: &[FenceClaim]) -> Result<(), FenceRefusal> {
        judge_fence_claims(head.fence_floors(), self.incarnation, matches!(self.enrollment, FenceEnrollment::Enrolled), claims)
    }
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
    let authority = authorization.filter(|auth| {
        step::authority_scope(auth.namespace == namespace, same_incarnation(incarnation_key(auth.incarnation), incarnation_key(incarnation)))
    });
    for operation in edits.operations() {
        admit_operation(head, namespace, operation, authority)?;
    }
    let folded = edits.fold(head.fence_floors(), at)?;
    Ok(Some((edits, folded)))
}

fn admit_operation(
    head: &DbHead, namespace: FenceNamespace, operation: &FenceWrite, authority: Option<&FenceAdmission>,
) -> TxResult<()> {
    let ledger = operation.ledger();
    let tag = head.fence_floors().enrollment(namespace, ledger);
    let sealed = match operation {
        FenceWrite::Raise { key, .. } => step::sealed_raise(
            head.fence_floors().get(FenceId { namespace, key: *key }).map(|state| state.value == FenceValue::Sealed),
        ),
        FenceWrite::Seal { .. } | FenceWrite::Confirm { .. } | FenceWrite::Stamp { .. } => false,
    };
    let enrolling = match fence_premise(
        operation.issuer().map(|issuer| issuer.store_epoch), tag.map(|tag| tag.store_epoch), sealed,
    ) {
        FencePremise::Held => return Ok(()),
        FencePremise::MissingIssuer => return Err(authority_refusal(FenceAuthorityRefusal::MissingIssuer)),
        FencePremise::Register { enrolling } => enrolling,
    };
    let authority = authority.ok_or_else(registers_unavailable)?;
    if !step::enrollment_covered(enrolling, authority.enrolled.contains(&ledger)) {
        return Err(registers_unavailable());
    }
    authority
        .current_lineage
        .admit(operation, enrolling)
        .map_err(|refusal| fence_lineage_refusal(refusal, authority.current_lineage.issuer()))?;
    if let Some((issuer, local)) = step::floor_check(operation.issuer(), head.fence_floors().authority(namespace)) {
        local.admit_floor(issuer).map_err(|refusal| fence_lineage_refusal(refusal, local.floor()))?;
    }
    Ok(())
}

pub(super) fn committed_fence_noop(
    edits: &FenceEdits,
    committed: Option<&DbHead>,
    at: Version,
) -> TxResult<(
    rtdb_storage_encoding::coord::TimedCut,
    Vec<rtdb_typed_model::fence::FenceState>,
)> {
    let pending = || {
        Anomaly::from_code(
            Kind::Busy(BusyKind::Busy).code(),
            "Fence evidence is awaiting committed read-back",
        )
    };
    let head = committed
        .filter(|head| step::committed_scope(incarnation_key(head.fence_incarnation()), incarnation_key(edits.incarnation())))
        .ok_or_else(pending)?;
    let folded = edits.fold(head.fence_floors(), at).map(|result| (result.changed, result.states));
    let states = step::confirmed_noop(folded).ok_or_else(pending)?;
    Ok((head.head(), states))
}

fn registers_unavailable() -> Anomaly {
    Anomaly::from_code(
        rtdb_typed_model::errors::FENCE_REGISTERS_UNAVAILABLE,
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
            rtdb_typed_model::errors::FENCE_REGISTER_BEHIND,
            "The cell fence register is behind the issued lineage",
        ),
        FenceAuthorityRefusal::RegisterRebuilt => (
            rtdb_typed_model::errors::FENCE_REGISTER_REBUILT,
            "The same fence lineage has been rebuilt at a later store edition",
        ),
        FenceAuthorityRefusal::Superseded | FenceAuthorityRefusal::InconsistentGeneration => (
            rtdb_typed_model::errors::FENCE_LINEAGE_SUPERSEDED,
            "The issued fence lineage is superseded",
        ),
    };
    Anomaly::from_code(code, message)
}

fn fence_lineage_refusal(refusal: FenceAuthorityRefusal, current: rtdb_typed_model::fence::FenceIssuer) -> Anomaly {
    let error = authority_refusal(refusal);
    let Some(current) = step::lineage_detail(refusal == FenceAuthorityRefusal::Superseded, current) else {
        return error;
    };
    error.with_current_lineage(CurrentLineage {
        lineage: current.lineage.bytes(), generation: current.generation.get(), store_epoch: current.store_epoch,
    })
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, num::NonZeroU64};

    use rtdb_typed_model::fence::{FenceIssuer, FenceKey, FenceLineage, LineageStamp};
    use rtdb_storage_encoding::coord::DatabaseId;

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
            rtdb_typed_model::errors::FENCE_REGISTERS_UNAVAILABLE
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
