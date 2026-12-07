//! Pure evidence value types projected by passive executors into the reclaim decision kernel (Pass D §2, §3.2).
//!
//! The kernel defines its own evidence values and never performs IO or reads storage records directly.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::key::ObjectKey;
use rtdb_budget::kernel::{DatabaseId, RetirementGrant};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

/// A catalog root identified by `(catalog_owner, through, top_digest)`.
pub type CatalogRoot = (Uuid, u64, [u8; 32]);

/// A listed root object under `db/<db>/roots/`, verified against its body.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootObjectInfo {
    pub key: ObjectKey,
    pub through: u64,
    /// Published `root_publish.through` coordinate when it differs from `through` (e.g., parked beacon root).
    pub published_through: Option<u64>,
    pub epoch: u64,
    pub digest: Option<[u8; 32]>,
    pub system_time_through: Option<Timestamp>,
    pub is_birth_or_empty: bool,
}

impl RootObjectInfo {
    /// Published `(through, digest)` coordinate matched against `RootSet`, fork edges, birth refs, and pins.
    pub fn coord(&self) -> Option<(u64, [u8; 32])> {
        let through = self.published_through.unwrap_or(self.through);
        self.digest.map(|digest| (through, digest))
    }
}

/// All current roots known for one database, projected from its root register, lineage edges, and newest cold root.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RootSet {
    pub registered_epoch: u64,
    pub has_live_roots: bool,
    pub published: BTreeSet<(u64, [u8; 32])>,
    pub live: BTreeSet<CatalogRoot>,
    pub checked_head_root: Option<CatalogRoot>,
}

impl RootSet {
    pub fn holds_before(&self, database: Uuid, at: u64) -> bool {
        self.live.iter().any(|(owner, through, _)| *owner == database && *through < at)
    }
}

/// Immutable claimant kind carried by a projected claim.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ClaimantKind {
    WriterEpoch(u64),
    LogTail(u64),
    Rewrite(Uuid),
    EraseJob { issuer: Uuid, position: u64 },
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

/// One projected `Retirement` candidate record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetirementEvidence {
    pub database: Uuid,
    pub at: u64,
    pub root: [u8; 32],
    pub retired: Vec<ObjectKey>,
    pub added: Vec<ObjectKey>,
}

/// Projected retirement state for one database.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Retirements {
    pub records: Vec<RetirementEvidence>,
    pub final_retirement: Option<Vec<ObjectKey>>,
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
    pub incoming_birth: Option<BirthReference>,
    pub outgoing_births: Vec<BirthReference>,
    pub pinned_roots: BTreeSet<(u64, [u8; 32])>,
}

impl LineageEvidence {
    pub fn has_lineage_holds(&self) -> bool {
        self.has_live_children || self.has_open_edges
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
        if after < self.certified_prefix || after > through {
            return Coverage::Unknown;
        }
        if after == through {
            return Coverage::Known;
        }
        let expected = through - after;
        let covered = u64::try_from(self.certified_frames.range((after + 1)..=through).count()).ok();
        if covered == Some(expected) {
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
        let floor = match rh_hold_pin {
            Some(pin) => retained_from.min(pin),
            None => retained_from,
        };
        let through = floor
            .saturating_sub(1)
            .min(punctured_through)
            .min(settled_through);
        if through <= self.certified_prefix {
            return;
        }
        self.certified_frames = self.certified_frames.split_off(&(through + 1));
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
    pub database: Uuid,
    pub end_position: u64,
    pub kind: EndingKind,
}

impl CheckedEnding {
    pub fn dropped(database: Uuid, end_position: u64, retain_until: Option<Timestamp>) -> Self {
        Self { database, end_position, kind: EndingKind::Dropped { retain_until } }
    }

    pub fn lost(database: Uuid, end_position: u64, successor: Option<Uuid>) -> Option<Self> {
        let successor = successor?;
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

/// Projected create-only tombstone state for one database.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TombstoneEvidence {
    pub present: bool,
    pub parent: Option<Uuid>,
}

/// The sole retirement grant condemning one disposed database's entire generation series (Pass D §2, X13-g'').
///
/// Constructible only inside the kernel from [`crate::disposal::disposal_verdict`] returning
/// [`crate::disposal::DisposalVerdict::Gone`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CondemnedSeries(DatabaseId);

impl CondemnedSeries {
    pub(crate) fn from_gone(database: Uuid) -> Self {
        Self(rtdb_budget::kernel::catalog_database_id(*database.as_bytes()))
    }

    pub fn database_id(&self) -> DatabaseId {
        self.0
    }
}

impl RetirementGrant for CondemnedSeries {
    fn condemned_series(&self) -> DatabaseId {
        self.0
    }
}
