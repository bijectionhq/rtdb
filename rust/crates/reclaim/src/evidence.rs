//! Pure evidence value types projected by passive executors into the reclaim decision kernel (Pass D §2, §3.2).
//!
//! The kernel defines its own evidence values and never performs IO or reads storage records directly.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::key::ObjectKey;
use rtdb_value::coord::{Lsn, Version};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

/// A catalog root identified by `(catalog_owner, through, top_digest)`.
pub type CatalogRoot = (Uuid, u64, [u8; 32]);

/// A listed root object under `db/<db>/roots/`, verified against its body.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootObjectInfo {
    pub key: ObjectKey,
    pub through: Lsn,
    /// Published `root_publish.through` coordinate when it differs from `through` (e.g., parked beacon root).
    pub published_through: Option<Lsn>,
    /// The published catalog's logical frontier. A birth object carries its ancestry separately.
    pub version_frontier: Option<Version>,
    pub epoch: u64,
    pub digest: Option<[u8; 32]>,
    pub system_time_through: Option<Timestamp>,
    pub is_birth_or_empty: bool,
}

impl RootObjectInfo {
    /// Published `(through, digest)` coordinate matched against `RootSet`, fork edges, birth refs, and pins.
    pub fn coord(&self) -> Option<(u64, [u8; 32])> {
        let through = self.published_through.unwrap_or(self.through);
        self.digest.map(|digest| (through.0, digest))
    }
}

/// All current roots known for one database, projected from its root register, the only publication authority.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RootSet {
    pub registered_epoch: u64,
    pub published: BTreeSet<(u64, [u8; 32])>,
    pub live: BTreeSet<CatalogRoot>,
}

impl RootSet {
    pub fn holds_before(&self, database: Uuid, at: u64) -> bool {
        self.live.iter().any(|(owner, through, _)| *owner == database && *through < at)
    }
}

/// Immutable claimant kind carried by a projected claim.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ClaimantKind {
    WriterEpoch { epoch: u64, lapsed: bool },
    LogTail(u64),
    Rewrite(Uuid),
    EraseJob { issuer: Uuid, position: u64, lapsed: bool },
}

/// One projected upload claim on a storage-root-relative object key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClaimEvidence {
    pub database: Uuid,
    pub claimant: ClaimantKind,
    pub object: ObjectKey,
}

/// All claims projected for a database, plus the active erase positions that keep `EraseJob` claims live.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Claims {
    pub by_object: BTreeMap<ObjectKey, Vec<ClaimEvidence>>,
    pub active_erases: BTreeSet<(Uuid, u64)>,
    pub unrooted_tail: BTreeSet<ObjectKey>,
}

/// A birth-catalog reference between a parent (catalog owner) and child database.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BirthReference {
    pub database: Uuid,
    pub root: CatalogRoot,
}

/// Projected lineage manifest state for one database.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct LineageEvidence {
    pub parent: Option<Uuid>,
    pub has_live_children: bool,
    pub has_open_edges: bool,
    pub has_pending_child_edit: bool,
    /// The database succeeds a declared loss, and a fork taken before the loss still needs an erase in its ledger. Such a
    /// fork is no child of the successor.
    pub owes_beside_loss: bool,
}

impl LineageEvidence {
    pub fn has_lineage_holds(&self) -> bool {
        self.has_live_children || self.has_open_edges || self.has_pending_child_edit || self.owes_beside_loss
    }
}

/// A keeper-witnessed lower/upper time bound; the only time input the kernel accepts (Pass D §3.5, N15).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Witness {
    pub lower: Timestamp,
    pub upper: Timestamp,
}

/// Generation-range certification coverage projected for reclamation and disposal (Pass D law 5).
///
/// Any uncertified generation range projects to [`Coverage::Unknown`], which is always kept.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Coverage {
    Known,
    Unknown,
}

/// Coverage of what an admitted drop still stores. Where the unread incident with the drop's own end is `recorded`, the
/// admission was excused and nothing is left to certify: the ending released the objects, and not their coverage.
pub fn admitted_drop_coverage(stored: Coverage, recorded: bool) -> Coverage {
    if recorded { Coverage::Known } else { stored }
}

/// Projected certified generation history for one database (Pass D laws 5 & 7).
///
/// Generations at or below `certified_prefix` have been folded by cert-compact; generations strictly
/// above `certified_prefix` are certified individually in `certified_frames`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CertifiedGenerations {
    pub certified_prefix: u64,
    pub certified_frames: BTreeSet<u64>,
}

impl CertifiedGenerations {
    /// Projects whether the generation range `(after, through]` is certified (`Coverage::Known`)
    /// or uncertified (`Coverage::Unknown`).
    pub fn project(&self, after: u64, through: u64) -> Coverage {
        let covered = if after < through {
            u64::try_from(self.certified_frames.range((after + 1)..=through).count()).unwrap_or(u64::MAX)
        } else {
            0
        };
        if crate::kernel_step::project_step(after, through, self.certified_prefix, covered) {
            Coverage::Known
        } else {
            Coverage::Unknown
        }
    }

    /// Cert-compact: folds certified frame history strictly below the effective floor
    /// (`retained_from.min(pin)` when an RH hold pins a floor), bounded also by `punctured_through`
    /// and `settled_through`, so an active RH hold pins cert-compact at its floor.
    pub fn compact(
        &mut self,
        retained_from: u64,
        punctured_through: u64,
        settled_through: u64,
        rh_hold_pin: Option<u64>,
    ) {
        let through = crate::kernel_step::compact_through(retained_from, punctured_through, settled_through, rh_hold_pin);
        if through <= self.certified_prefix {
            return;
        }
        match through.checked_add(1) {
            Some(next) => self.certified_frames = self.certified_frames.split_off(&next),
            None => self.certified_frames.clear(),
        }
        self.certified_prefix = through;
    }
}

/// The closed checked ending variants built from a verified log head (Pass D §3.5, N7b).
///
/// A declared loss without a successor cannot construct [`CheckedEnding`] and never retires.
/// Only [`EndingKind::Dropped`] can carry a terminal retention hold (`retain_until`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EndingKind {
    Dropped { retain_until: Option<Timestamp> },
    Lost { successor: Uuid },
    Unborn,
    UnsealedFork { inherited_cut: u64 },
}

/// A verified ending of one database read from its checked log head or retirement receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CheckedEnding {
    database: Uuid,
    end_position: u64,
    kind: EndingKind,
}

impl CheckedEnding {
    pub fn database(self) -> Uuid { self.database }

    pub fn end_position(self) -> u64 { self.end_position }

    pub fn kind(self) -> EndingKind { self.kind }

    pub fn dropped(database: Uuid, end_position: u64, retain_until: Option<Timestamp>) -> Self {
        Self { database, end_position, kind: EndingKind::Dropped { retain_until } }
    }

    pub fn lost(database: Uuid, end_position: u64, successor: Option<Uuid>) -> Option<Self> {
        let successor = crate::kernel_step::lost_step(successor)?;
        Some(Self { database, end_position, kind: EndingKind::Lost { successor } })
    }

    pub fn unborn(database: Uuid) -> Self {
        Self { database, end_position: 0, kind: EndingKind::Unborn }
    }

    pub fn unsealed_fork(database: Uuid, end_position: u64, inherited_cut: u64) -> Option<Self> {
        if end_position != inherited_cut {
            return None;
        }
        Some(Self { database, end_position, kind: EndingKind::UnsealedFork { inherited_cut } })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compaction_preserves_certificates_above_the_effective_floor() {
        let mut generations = CertifiedGenerations {
            certified_prefix: 4,
            certified_frames: (5..=12).collect(),
        };
        generations.compact(10, 12, 12, Some(7));
        assert_eq!(generations.certified_prefix, 6);
        assert_eq!(generations.project(6, 12), Coverage::Known);

        generations.compact(10, 12, 8, None);
        assert_eq!(generations.certified_prefix, 8);
        assert_eq!(generations.project(6, 12), Coverage::Unknown);
        assert_eq!(generations.project(8, 12), Coverage::Known);
    }
}
