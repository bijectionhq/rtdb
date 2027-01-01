//! Pure evidence value types projected by passive executors into the reclaim decision kernel (Pass D §2, §3.2).
//!
//! The kernel defines its own evidence values and never performs IO or reads storage records directly.

#[path = "evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_unit_contract::key::ObjectKey;
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

pub use evidence_step::Coverage;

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
        let through = evidence_step::published_at(self.published_through.map(|at| at.0), self.through.0);
        evidence_step::root_coordinate(through, self.digest)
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
    /// Roots are ordered by owner, position and digest.
    /// If this owner's first position reaches the cut, every later position does too.
    pub fn holds_before(&self, database: Uuid, at: u64) -> bool {
        self.live.range((database, 0, [0; 32])..).next()
            .is_some_and(|(owner, through, _)| evidence_step::ends_before(*owner == database, *through, at))
    }
}

#[test]
fn retirement_seeks_only_the_requested_owner_and_keeps_the_strict_cut() {
    let owner = Uuid::from_u128;
    let mut roots = RootSet::default();
    assert!(!roots.holds_before(owner(1), u64::MAX));
    roots.live.extend([
        (owner(1), 0, [0; 32]), (owner(3), 9, [0; 32]), (owner(3), 5, [255; 32]),
        (owner(3), 5, [1; 32]), (owner(4), u64::MAX, [0; 32]),
    ]);
    for db in (0..=5).map(owner) {
        for at in [0, 1, 5, 6, 9, 10, u64::MAX] {
            let held = roots.live.iter().any(|(other, through, _)| *other == db && *through < at);
            assert_eq!(roots.holds_before(db, at), held, "database {db} at {at}");
        }
    }
}

/// Evidence that no append of a writer epoch below `below` can still become durable.
///
/// The end of a lease is none: a writer that pauses between its check and its send can make a record durable after any
/// deadline, and that record can name what it uploaded. Only the seal that a successor or a park puts on the log refuses
/// such a send. A fence stays true once it stands, so it may be read before the claims it is judged with, and never after.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct WriterFence { below: u64 }

impl WriterFence {
    /// The head names the installed writer `epoch`, whose predecessor was sealed before that.
    pub fn installed(epoch: u64) -> Self { Self { below: epoch } }

    /// The head is sealed, and `epoch` was the last to write to it.
    pub fn parked(epoch: u64) -> Self { Self { below: evidence_step::parked_below(epoch) } }

    /// The first writer epoch that may still append.
    pub fn below(self) -> u64 { self.below }
}

/// Immutable claimant kind carried by a projected claim.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ClaimantKind {
    /// `rooted` says that a published root of the database covers everything the upload can hold ([`upload_covered_step`]).
    /// `fence` is what the log says of the epochs that can append no more, beside the root register. Without either the
    /// upload stays, however old its lease is.
    ///
    /// [`upload_covered_step`]: crate::kernel_step::upload_covered_step
    WriterEpoch { epoch: u64, fence: Option<WriterFence>, rooted: bool },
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
        evidence_step::holds_lineage(
            self.has_live_children, self.has_open_edges, self.has_pending_child_edit, self.owes_beside_loss,
        )
    }
}

/// A keeper-witnessed lower/upper time bound; the only time input the kernel accepts (Pass D §3.5, N15).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Witness {
    pub lower: Timestamp,
    pub upper: Timestamp,
}

impl Coverage {
    /// The coverage of a range that a judgement of its stored evidence found `certified` or not.
    pub fn certified(certified: bool) -> Self { evidence_step::coverage_of(certified) }
}

/// Coverage of what an admitted drop still stores. Where the unread incident with the drop's own end is `recorded`, the
/// admission was excused and nothing is left to certify: the ending released the objects, and not their coverage.
pub fn admitted_drop_coverage(stored: Coverage, recorded: bool) -> Coverage {
    evidence_step::excused(stored, recorded)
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
    /// A child that ended before the first record of its own log.
    UnsealedFork,
}

/// Where the log of every database is born, whatever the database inherits. An empty log ends there.
pub(crate) const BIRTH_POSITION: u64 = 0;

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
        Self { database, end_position: BIRTH_POSITION, kind: EndingKind::Unborn }
    }

    /// `None` where the log of the child has a record, which only a drop accounts for.
    pub fn unsealed_fork(database: Uuid, end_position: u64) -> Option<Self> {
        let fork = crate::kernel_step::EndingStep::<()>::UnsealedFork { end_position, inherited_cut: BIRTH_POSITION };
        if !crate::kernel_step::skips_coverage_step(&fork) {
            return None;
        }
        Some(Self { database, end_position, kind: EndingKind::UnsealedFork })
    }
}
