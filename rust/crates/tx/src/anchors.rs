//! The anchor table's own changes (SHARD-v2 §5.1 K4, R56): the kernel request a shard writer orders to freeze an erase's
//! units under its plan, to clear a stale freeze at the anchor's owner, and to compact a purged unit's anchor to its
//! tombstone. A registration is no request of its own: the write that lands the unit carries it ([`crate::transact::Effect::Anchor`]).
//!
//! A change lies at the owner of each unit's anchor cell ([`UnitAnchorKey::cell`]): one whose anchors
//! one shard owns is that shard's own write, one whose anchors several shards own is one `Xact` over them. It is decided over
//! the anchors read at the decision's predecessor ([`rtdb_fold_persisted::persisted::ReadKey::Anchor`]) and writes nothing a
//! client reads. Nothing here runs at N = 1, where no unit registers.

use sha2::{Digest, Sha256};
use rtdb_fold_persisted::history::StagingRootEdit;
use rtdb_format::log_record::shard::FreezeAttempt;
use rtdb_format::log_record::shard::ShardId;

use std::{borrow::Cow, collections::BTreeMap};

use rtdb_value::{cell::Cell, error::{Anomaly, Result}, schema::Schema, timestamp::Timestamp, unit_digest::UnitAnchorKey};

use crate::transact::TxKey;

/// One change of the anchor table, never a client's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnchorCommit {
    /// Freezes each of `units` under `plan` (K4): an erase's first step, before its scoped grant. A unit closed already is left
    /// as it is; one frozen under another plan refuses the freeze, retryably.
    Freeze { plan: [u8; 32], attempt: FreezeAttempt, units: Vec<UnitAnchorKey> },
    /// Clears the freeze of `plan` on each of `units` that stands since before `before` (K4, X8): only the anchor's current
    /// owner orders it, once `slot_window_max` passed since the freeze, so an erase whose coordinator failed before its grant
    /// frees its units. A late grant of that erase then finds no freeze at `v − 1` and refuses (K5).
    Clear { plan: [u8; 32], attempt: Option<FreezeAttempt>, units: Vec<UnitAnchorKey>, before: Timestamp },
    /// Compacts the named anchors still closed by `erase` once its purge receipt landed (§2).
    Compact { erase: u64, units: Vec<UnitAnchorKey> },
    /// Registers each of `attaches` for rows home's files or staged parts held before the database's first `Place` (K3, X12):
    /// the first split's registration scan, in one record with its markers, at home. Idempotent: a pair already marked at home
    /// is left as it is, a unit closed is skipped (its rows are removed by the fingerprint sets, K11), and a unit frozen by an
    /// erase refuses the whole registration retryably (none is, before the first `Place`: an erase is home's own until then).
    FirstSplitScan { attaches: Vec<Attach> },
    /// Attaches each of `attaches` for a protected part a Stage is about to land (K2, K3, X12; R37): each unit at each cell its
    /// rows write, and at the cell the part is staged at, so the registered places contain the unit's staged parts as they
    /// contain its rows, in one record with the markers, at each cell's owner. Unlike the first split's scan, a unit closed on its anchor
    /// path refuses the whole attach `Erased`, as a write's attach does, and one frozen by an erase refuses it retryably.
    Stage { attaches: Vec<Attach>, bindings: StageBindings },
    /// Rechecks the staged proposals at the custodian's directory install grant.
    InstallStage(StageInstall),
}

/// Exact sealed proposals and their first reference in the part.
pub type StageBindings = BTreeMap<UnitAnchorKey, StageBindingLocation>;

/// The zero-based location of a binding reference in a staged part, primary arm followed by fallback.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StageBindingLocation {
    pub mutation_ordinal: u32,
    pub binding_ref_index: u32,
}

/// A prepared root edit and the proposal checks that must precede its installation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StageInstall {
    cell: Cell,
    owner: ShardId,
    edit: StagingRootEdit,
    lease_cutoff: Option<Timestamp>,
    bindings: StageBindings,
    tenancy: Option<crate::publication::StageTenancy>,
    retry: [u8; 32],
}

impl StageInstall {
    pub fn new(
        cell: Cell, owner: ShardId, edit: StagingRootEdit, lease_cutoff: Option<Timestamp>, bindings: StageBindings,
        tenancy: Option<crate::publication::StageTenancy>,
    ) -> Result<Self> {
        if (bindings.is_empty() && tenancy.is_none()) || edit.next == edit.predecessor {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::INVALID_SECTION, "An ordered Stage install requires premises and a directory edit"));
        }
        let mut digest = Sha256::new();
        digest.update(b"rtdb/anchor-commit/stage-install/v1\0");
        digest.update(Sha256::digest(edit.encode()?));
        digest.update(owner.0.to_be_bytes());
        hash_cell(&mut digest, cell);
        digest.update([u8::from(lease_cutoff.is_some())]);
        if let Some(cutoff) = lease_cutoff {
            digest.update(cutoff.0.to_be_bytes());
        }
        for (unit, location) in &bindings {
            digest.update(unit.cell_number().to_be_bytes());
            digest.update(unit.digest().0);
            // The reference index only locates a refusal. Retain the receipt key for the same install.
            digest.update(location.mutation_ordinal.to_be_bytes());
        }
        Ok(Self { cell, owner, edit, lease_cutoff, bindings, tenancy, retry: digest.finalize().into() })
    }

    pub fn cell(&self) -> Cell { self.cell }

    pub fn owner(&self) -> ShardId { self.owner }

    pub fn tenancy(&self) -> Option<&crate::publication::StageTenancy> { self.tenancy.as_ref() }

    pub fn edit(&self) -> &StagingRootEdit { &self.edit }

    pub fn lease_cutoff(&self) -> Option<Timestamp> { self.lease_cutoff }
}

/// One row-bearing cell a unit is attached at: as the first split's scan found it in home's files or staged parts, or as a
/// Stage's part writes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Attach {
    pub unit: UnitAnchorKey,
    pub cell: Cell,
}

impl AnchorCommit {
    /// The units whose anchors it changes.
    pub fn units(&self) -> Cow<'_, [UnitAnchorKey]> {
        match self {
            Self::Freeze { units, .. } | Self::Clear { units, .. } | Self::Compact { units, .. } => Cow::Borrowed(units),
            Self::FirstSplitScan { attaches } | Self::Stage { attaches, .. } => Cow::Owned(attaches.iter().map(|attach| attach.unit).collect()),
            Self::InstallStage(install) => Cow::Owned(install.bindings.keys().copied().collect()),
        }
    }

    /// The (unit, cell) pairs it registers with their markers: the first split's scan's or a Stage's; `None` for a change of anchors alone.
    pub fn attaches(&self) -> Option<&[Attach]> {
        match self {
            Self::FirstSplitScan { attaches } | Self::Stage { attaches, .. } => Some(attaches),
            Self::Freeze { .. } | Self::Clear { .. } | Self::Compact { .. } | Self::InstallStage(_) => None,
        }
    }

    /// Its receipt key, under [`anchor_namespace`]: the digest of what it changes, so a retry of the same change names it again.
    pub fn retry(&self) -> TxKey {
        let mut digest = Sha256::new();
        digest.update(b"rtdb/anchor-commit/v1\0");
        match self {
            Self::Freeze { plan, attempt, .. } => {
                digest.update(b"freeze\0");
                digest.update(plan);
                hash_attempt(&mut digest, *attempt);
            }
            Self::Clear { plan, attempt, before, .. } => {
                digest.update(b"clear\0");
                digest.update(plan);
                digest.update(before.0.to_be_bytes());
                digest.update([u8::from(attempt.is_some())]);
                if let Some(attempt) = attempt {
                    hash_attempt(&mut digest, *attempt);
                }
            }
            Self::Compact { erase, .. } => {
                digest.update(b"compact\0");
                digest.update(erase.to_be_bytes());
            }
            Self::FirstSplitScan { attaches } | Self::Stage { attaches, .. } => {
                digest.update(if self.is_first_split_scan() { b"first-split-scan\0".as_slice() } else { b"stage\0".as_slice() });
                for attach in attaches {
                    hash_cell(&mut digest, attach.cell);
                }
            }
            Self::InstallStage(install) => return TxKey { namespace: Some(anchor_namespace()), key: install.retry.to_vec() },
        }
        for unit in self.units().iter() {
            digest.update(unit.cell_number().to_be_bytes());
            digest.update(unit.digest().0);
        }
        TxKey { namespace: Some(anchor_namespace()), key: digest.finalize().to_vec() }
    }

    /// The bytes it is admitted with: each unit's anchor change.
    pub fn admission_bytes(&self) -> u64 { (self.units().len() as u64).saturating_mul(96) }

    /// Whether it is the first split's registration scan, which lands markers at home besides anchor changes.
    pub fn is_first_split_scan(&self) -> bool { matches!(self, Self::FirstSplitScan { .. }) }

    pub fn stage_bindings(&self) -> Option<&StageBindings> {
        match self {
            Self::Stage { bindings, .. } if !bindings.is_empty() => Some(bindings),
            Self::InstallStage(install) => Some(&install.bindings),
            _ => None,
        }
    }
}

fn hash_cell(digest: &mut Sha256, cell: Cell) {
    match cell {
        Cell::Home => digest.update([0; 9]),
        Cell::At(cell) => {
            digest.update([1]);
            digest.update(cell.to_be_bytes());
        }
    }
}

fn hash_attempt(digest: &mut Sha256, attempt: FreezeAttempt) {
    digest.update(attempt.coordinator.0.to_be_bytes());
    digest.update(attempt.epoch.to_be_bytes());
    digest.update(attempt.h.to_be_bytes());
}

/// The receipt namespace of the anchor table's changes.
pub fn anchor_namespace() -> [u8; 32] { Sha256::digest(b"rtdb/anchor-namespace/v1").into() }

/// The plan an erase by unit freezes its units under (SHARD-v2 §5.1 K4): the digest of its request's key, so the erase's
/// freeze, its decision's check that the freeze stands at `v − 1` (K5) and a retry of the same request all name one plan.
pub fn scoped_plan(request_key: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/scoped-erase/plan/v1\0");
    digest.update(request_key);
    digest.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unit() -> UnitAnchorKey { UnitAnchorKey::of(b"test-unit").unwrap() }

    #[test]
    fn a_change_names_one_receipt_key_and_a_plan_is_its_request_s() {
        let attempt = FreezeAttempt { coordinator: rtdb_format::log_record::shard::ShardId(1), epoch: 2, h: 3 };
        let freeze = AnchorCommit::Freeze { plan: scoped_plan(b"key"), attempt, units: vec![unit()] };
        assert_eq!(freeze.retry(), freeze.clone().retry());
        assert_ne!(freeze.retry(), AnchorCommit::Freeze { plan: scoped_plan(b"other"), attempt, units: vec![unit()] }.retry());
        assert_ne!(freeze.retry(), AnchorCommit::Clear { plan: scoped_plan(b"key"), attempt: Some(attempt), units: vec![unit()], before: Timestamp(5) }.retry());
        assert_eq!(freeze.retry().namespace, Some(anchor_namespace()));
        assert_eq!(scoped_plan(b"key"), scoped_plan(b"key"));
    }

    #[test]
    fn freeze_retry_keys_change_only_with_the_plan_attempt_or_units() {
        let issued = FreezeAttempt { coordinator: rtdb_format::log_record::shard::ShardId(1), epoch: 2, h: 3 };
        let key = |attempt| AnchorCommit::Freeze { plan: scoped_plan(b"erase"), attempt, units: vec![unit()] }.retry();
        assert_eq!(key(issued), key(issued));
        assert_ne!(key(issued), key(FreezeAttempt { h: 4, ..issued }));
        assert_ne!(key(issued), key(FreezeAttempt { epoch: 3, ..issued }));
        assert_ne!(key(issued), key(FreezeAttempt { coordinator: rtdb_format::log_record::shard::ShardId(2), ..issued }));
    }

    #[test]
    fn a_first_split_scan_names_its_pairs_and_the_cell_of_each() {
        let at = |cell| AnchorCommit::FirstSplitScan { attaches: vec![Attach { unit: unit(), cell }] };
        assert_eq!(at(Cell::At(7)).retry(), at(Cell::At(7)).retry(), "a retry of the same scan step names its receipt again");
        assert_ne!(at(Cell::At(7)).retry(), at(Cell::At(8)).retry());
        assert_ne!(at(Cell::At(7)).retry(), at(Cell::Home).retry());
        assert_eq!(at(Cell::Home).units().as_ref(), &[unit()]);
        let staged = AnchorCommit::Stage { attaches: vec![Attach { unit: unit(), cell: Cell::At(7) }], bindings: Default::default() };
        assert_ne!(staged.retry(), at(Cell::At(7)).retry(), "a Stage's attach is never answered by the scan's receipt");
        assert_eq!(staged.attaches(), Some([Attach { unit: unit(), cell: Cell::At(7) }].as_slice()));
        assert!(!staged.is_first_split_scan());
        assert!(at(Cell::Home).is_first_split_scan() && !AnchorCommit::Compact { erase: 5, units: vec![] }.is_first_split_scan());
    }

    #[test]
    fn a_scope_compaction_receipt_names_the_erase() {
        let earlier = AnchorCommit::Compact { erase: 7, units: vec![unit()] };
        let later = AnchorCommit::Compact { erase: 11, units: vec![unit()] };
        assert_eq!(earlier.retry(), earlier.clone().retry());
        assert_ne!(earlier.retry(), later.retry());
    }
}
