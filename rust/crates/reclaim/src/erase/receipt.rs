use std::collections::{BTreeMap, BTreeSet};
use {rtdb_budget::kernel::{ErasureProfile, Op, Receipt}, rtdb_value::coord::Version};
use super::receipt_is_after_rotation;
use super::state::{ErasureState, key_name};
use super::arm::CommittedErase;
use super::rotation::Rotation;
use super::clip::EraseProgressError;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErasureReceipt {
    erase: CommittedErase,
    deadline: i64,
    rotation: Rotation,
    pub(super) settlements: BTreeMap<u64, u64>,
    qualified: bool,
}

impl ErasureReceipt {
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut fields = b"RTDB-erasure-receipt\x01".to_vec();
        fields.extend_from_slice(&self.erase.database_id.0);
        fields.extend_from_slice(&self.erase.position.to_be_bytes());
        fields.extend_from_slice(&self.erase.digest);
        fields.extend_from_slice(&self.deadline.to_be_bytes());
        fields.extend_from_slice(&self.rotation.cut.to_be_bytes());
        fields.extend_from_slice(&self.rotation.generation.to_be_bytes());
        fields.push(u8::from(self.qualified));
        for (&generation, &version) in &self.settlements {
            fields.extend_from_slice(&generation.to_be_bytes());
            fields.extend_from_slice(&version.to_be_bytes());
        }
        fields
    }

    pub fn erasure_op<V>(&self, digest: impl FnOnce(&[u8]) -> rtdb_budget::kernel::Digest) -> Op<V> {
        Op::Receipt(Receipt::Erasure {
            erase_at: Version(self.erase.position),
            evidence: digest(&self.canonical_bytes()),
        })
    }
}

/// Settlement versions come from the durable ledger revision that first confirmed destruction.
pub fn receipt(
    state: &ErasureState,
    ledger: &crate::State,
    at: u64,
    settlement_version: impl FnMut(rtdb_budget::kernel::Name) -> Option<u64>,
) -> Option<ErasureReceipt> {
    let arm = state.armed.get(&at)?;
    let erase = arm.deadline.proposal.erase;
    let clip = arm.clip.as_ref()?;
    if state.identity != ledger.database() {
        return None;
    }
    let settlements =
        settlement_versions(ledger, &clip.scoped_generations, settlement_version)?;
    Some(ErasureReceipt {
        erase,
        deadline: arm.deadline.acknowledged_at()?,
        rotation: arm.rotation?,
        settlements,
        qualified: state.profile == ErasureProfile::Qualified,
    })
}

pub(super) fn settlement_versions(
    ledger: &crate::State,
    scope: &BTreeSet<u64>,
    mut settlement_version: impl FnMut(rtdb_budget::kernel::Name) -> Option<u64>,
) -> Option<BTreeMap<u64, u64>> {
    scope
        .iter()
        .map(|&generation| {
            let name = key_name(ledger.database(), generation);
            if !ledger.is_settled(&name) {
                return None;
            }
            Some((generation, settlement_version(name)?))
        })
        .collect()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommittedReceipt {
    pub(super) erase: CommittedErase,
    pub(super) rotation_cut: u64,
    pub(super) rotation_generation: u64,
    pub(super) receipt_position: u64,
    evidence: rtdb_budget::kernel::Digest,
}

impl CommittedReceipt {
    pub fn stored_evidence(&self) -> (u64, rtdb_budget::kernel::Digest) {
        (self.receipt_position, self.evidence)
    }

    pub fn from_erasure_op<V>(
        erase: CommittedErase,
        rotation_cut: u64,
        rotation_generation: u64,
        receipt_position: u64,
        operation: &Op<V>,
    ) -> Option<Self> {
        let Op::Receipt(Receipt::Erasure { erase_at, evidence }) = operation else {
            return None;
        };
        (erase_at.0 == erase.position
            && receipt_is_after_rotation(erase.position, rotation_cut, receipt_position))
        .then_some(Self {
            erase,
            rotation_cut,
            rotation_generation,
            receipt_position,
            evidence: *evidence,
        })
    }
}

/// The readback names the matching ERASE, rotation checkpoint and `Op.Receipt` in one history.
pub fn verify_receipt(
    receipt: &ErasureReceipt,
    readback: CommittedReceipt,
    digest: impl FnOnce(&[u8]) -> rtdb_budget::kernel::Digest,
) -> bool {
    readback.erase == receipt.erase
        && readback.rotation_cut == receipt.rotation.cut
        && readback.rotation_generation == receipt.rotation.generation
        && receipt_is_after_rotation(
            readback.erase.position,
            readback.rotation_cut,
            readback.receipt_position,
        )
        && readback.evidence == digest(&receipt.canonical_bytes())
}

pub fn record_receipt(
    state: &ErasureState,
    ledger: &crate::State,
    readback: CommittedReceipt,
    settlement_version: impl FnMut(rtdb_budget::kernel::Name) -> Option<u64>,
    digest: impl FnOnce(&[u8]) -> rtdb_budget::kernel::Digest,
) -> Result<ErasureState, EraseProgressError> {
    let at = readback.erase.position;
    let expected = receipt(state, ledger, at, settlement_version)
        .ok_or(EraseProgressError::ReceiptMismatch)?;
    if ledger.head() < readback.receipt_position || !verify_receipt(&expected, readback, digest)
    {
        return Err(EraseProgressError::ReceiptMismatch);
    }
    let mut next = state.clone();
    let arm = next
        .armed
        .get_mut(&at)
        .ok_or(EraseProgressError::ReceiptMismatch)?;
    match arm.receipt {
        Some(prior) if prior != readback => return Err(EraseProgressError::ReceiptMismatch),
        Some(_) => (),
        None => arm.receipt = Some(readback),
    }
    Ok(next)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErasePhase {
    Arming,
    Rotation,
    Clip,
    Receipt,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EraseStatus {
    Pending(ErasePhase),
    Overdue(ErasePhase),
    Complete {
        evidence: rtdb_budget::kernel::Digest,
        qualified: bool,
    },
}

pub fn status(
    state: &ErasureState,
    at: u64,
    now_micros: i64,
    physical_bound_micros: u64,
) -> Option<EraseStatus> {
    let arm = state.armed.get(&at)?;
    if let Some(receipt) = arm.receipt {
        return Some(EraseStatus::Complete {
            evidence: receipt.evidence,
            qualified: state.profile == ErasureProfile::Qualified,
        });
    }
    let Some(deadline) = arm.deadline.acknowledged_at() else {
        return Some(EraseStatus::Pending(ErasePhase::Arming));
    };
    let phase = if arm.rotation.is_none() {
        ErasePhase::Rotation
    } else if arm.clip.is_none() {
        ErasePhase::Clip
    } else {
        ErasePhase::Receipt
    };
    let overdue =
        i128::from(now_micros) >= i128::from(deadline) + i128::from(physical_bound_micros);
    Some(if overdue {
        EraseStatus::Overdue(phase)
    } else {
        EraseStatus::Pending(phase)
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EraseProgress {
    pub deadline: Option<i64>,
    pub profile: ErasureProfile,
    pub status: EraseStatus,
}

pub fn erasure_progress(
    state: &ErasureState,
    at: u64,
    now_micros: i64,
    physical_bound_micros: u64,
) -> Option<EraseProgress> {
    let arm = state.armed.get(&at)?;
    Some(EraseProgress {
        deadline: arm.deadline.acknowledged_at(),
        profile: state.profile,
        status: status(state, at, now_micros, physical_bound_micros)?,
    })
}

use {rtdb_value::{timestamp::Timestamp, position::WireBasis as Basis}, rtdb_budget::kernel::EraseBy, crate::erase::settlement::Erasure};

pub fn settle_pending(
    erasure: Option<Erasure>,
    basis: Basis,
    pending: Option<Basis>,
    deadline_at: impl FnMut(u64) -> EraseBy,
) -> Option<Erasure> {
    if erasure == Some(Erasure::Pending) && pending != Some(basis) {
        let unreadable_by = super::arm::receipt_positions(basis.position())
            .into_iter()
            .map(deadline_at)
            .find_map(open_deadline)
            .unwrap_or(Timestamp::MIN);
        Some(Erasure::Armed { unreadable_by })
    } else {
        erasure
    }
}

pub fn open_deadline(deadline: EraseBy) -> Option<Timestamp> {
    match deadline {
        EraseBy::Due(deadline) => Some(deadline),
        EraseBy::Passed | EraseBy::Unknown => None,
    }
}

pub fn armed_deadline(erasure: Option<Erasure>) -> Option<Timestamp> {
    match erasure {
        Some(Erasure::Armed { unreadable_by }) => Some(unreadable_by),
        Some(Erasure::Pending) | None => None,
    }
}
