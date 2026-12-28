//! Generation-stamped lineage authority for rare fence mutations (R84 F7, TH10).

#[path = "authority_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod authority_step;

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::num::NonZeroU64;

use rtdb_storage_encoding::coord::DatabaseId;
use serde::{Deserialize, Serialize};

use super::issued::Issued;
use super::issuer_order::{Asked, Place, Stand, Turned, admits, follows, place, stands, turned};
use super::{FenceKey, FenceLineage, FenceMutation, FenceSpan, FenceUpper, FenceValue};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceIssuer {
    pub store_epoch: u64,
    pub generation: NonZeroU64,
    pub lineage: FenceLineage,
}

impl From<Issued> for FenceIssuer {
    fn from(issued: Issued) -> Self {
        Self { store_epoch: issued.store_epoch, generation: issued.generation, lineage: FenceLineage::from_bytes(issued.lineage) }
    }
}

impl FenceIssuer {
    pub fn issued(self) -> Issued {
        Issued { store_epoch: self.store_epoch, generation: self.generation, lineage: self.lineage.bytes() }
    }

    pub fn edition(self) -> (u64, NonZeroU64) {
        (self.store_epoch, self.generation)
    }

    /// What orders it among the issuers of its namespace.
    pub(super) fn stand(self) -> Stand {
        let (store_epoch, generation) = self.edition();
        Stand { store_epoch, generation: generation.get(), lineage: self.lineage }
    }

    /// Only the current issuer acts.
    fn acts_under(self, current: Self) -> Result<(), FenceAuthorityRefusal> {
        match turned(self.stand(), current.stand()) {
            None => Ok(()),
            Some(Turned::Behind) => Err(FenceAuthorityRefusal::RegisterBehind),
            Some(Turned::Rebuilt) => Err(FenceAuthorityRefusal::RegisterRebuilt),
            Some(Turned::Superseded) => Err(FenceAuthorityRefusal::Superseded),
        }
    }
}

/// The full contents of the cell's lineage register at one generation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct LineageStamp {
    issuer: FenceIssuer,
    sealed_ids: BTreeSet<DatabaseId>,
    sealed_below: FenceLineage,
}

impl LineageStamp {
    pub fn new(
        issuer: FenceIssuer,
        sealed_ids: BTreeSet<DatabaseId>,
        sealed_below: FenceLineage,
    ) -> Option<Self> {
        stands(sealed_ids.contains(&issuer.lineage.ledger), sealed_below, issuer.lineage)
            .then_some(Self {
                issuer,
                sealed_ids,
                sealed_below,
            })
    }

    pub const fn issuer(&self) -> FenceIssuer {
        self.issuer
    }
    pub fn sealed_ids(&self) -> &BTreeSet<DatabaseId> {
        &self.sealed_ids
    }
    pub const fn sealed_below(&self) -> FenceLineage {
        self.sealed_below
    }

    /// Check an issuance against this linearizable observation of the cell register.
    pub fn admit_issuer(&self, issuer: FenceIssuer) -> Result<(), FenceAuthorityRefusal> {
        issuer.acts_under(self.issuer)
    }

    /// Check equality and the requested range against the same linearizable observation.
    pub fn admit(&self, write: &FenceWrite, enrolling: bool) -> Result<(), FenceAuthorityRefusal> {
        let Some(issuer) = write.issuer() else {
            return if authority_step::unissued_raise(matches!(write, FenceWrite::Raise { .. }), enrolling) {
                Ok(())
            } else {
                Err(FenceAuthorityRefusal::MissingIssuer)
            };
        };
        self.admit_issuer(issuer)?;
        if admits(self.request(write, enrolling, issuer.lineage)) {
            Ok(())
        } else {
            Err(FenceAuthorityRefusal::Superseded)
        }
    }

    fn request(&self, write: &FenceWrite, enrolling: bool, current: FenceLineage) -> Asked {
        let own_ledger = authority_step::same_ledger(
            u128::from_be_bytes(write.ledger().0), u128::from_be_bytes(current.ledger.0),
        );
        match write {
            FenceWrite::Raise { .. } => Asked::Raise { enrolling, own_ledger },
            FenceWrite::Seal { span, .. } => Asked::Seal {
                listed: self.sealed_ids.contains(&span.from().ledger), own_ledger,
                within: authority_step::seal_within(match span.upper() {
                    FenceUpper::To(line) => Some(line.cmp(&self.sealed_below)),
                    FenceUpper::IdEnd => None,
                }),
            },
            FenceWrite::Confirm { lineage, .. } => Asked::Confirm {
                own_lineage: authority_step::same_lineage(
                    own_ledger, lineage.marker, lineage.epoch, current.marker, current.epoch,
                ),
            },
            FenceWrite::Stamp { stamp, .. } => Asked::Stamp { same: stamp == self },
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum FenceWrite {
    Raise {
        key: FenceKey,
        value: FenceValue,
        issued_under: Option<FenceIssuer>,
    },
    Seal {
        span: FenceSpan,
        issued_under: FenceIssuer,
    },
    Confirm {
        lineage: FenceLineage,
        issued_under: FenceIssuer,
    },
    Stamp {
        stamp: LineageStamp,
        ledger: bool,
    },
}

impl FenceWrite {
    pub fn issuer(&self) -> Option<FenceIssuer> {
        match self {
            Self::Raise { issued_under, .. } => *issued_under,
            Self::Seal { issued_under, .. } | Self::Confirm { issued_under, .. } => {
                Some(*issued_under)
            }
            Self::Stamp { stamp, .. } => Some(stamp.issuer()),
        }
    }

    pub fn ledger(&self) -> DatabaseId {
        match self {
            Self::Raise { key, .. } => key.lineage.ledger,
            Self::Seal { span, .. } => span.from().ledger,
            Self::Confirm { lineage, .. } => lineage.ledger,
            Self::Stamp { stamp, .. } => stamp.issuer().lineage.ledger,
        }
    }

    pub fn mutation(&self) -> Option<FenceMutation> {
        match *self {
            Self::Raise { key, value, .. } => Some(FenceMutation::Raise { key, value }),
            Self::Seal { span, .. } => Some(FenceMutation::Seal(span)),
            Self::Confirm { lineage, .. } => Some(FenceMutation::Confirm(lineage)),
            Self::Stamp { .. } => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FenceAuthorityRefusal {
    MissingIssuer,
    Superseded,
    RegisterBehind,
    RegisterRebuilt,
    InconsistentGeneration,
}

/// Kept per namespace so independent installations can share one data database.
/// The floor carries its lineage to make every acted-on generation recoverable from a checkpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FenceAuthority {
    floor: FenceIssuer,
    highest_stamp: Option<LineageStamp>,
}

impl FenceAuthority {
    pub fn new(
        floor: FenceIssuer,
        highest_stamp: Option<LineageStamp>,
    ) -> Result<Self, FenceAuthorityRefusal> {
        if highest_stamp.as_ref().is_some_and(|stamp| {
            !authority_step::stamp_fits(issuer_order(stamp.issuer(), floor))
        }) {
            return Err(FenceAuthorityRefusal::InconsistentGeneration);
        }
        Ok(Self {
            floor,
            highest_stamp,
        })
    }

    pub const fn floor(&self) -> FenceIssuer {
        self.floor
    }
    pub fn highest_stamp(&self) -> Option<&LineageStamp> {
        self.highest_stamp.as_ref()
    }

    pub fn join(&self, other: &Self) -> Result<Self, FenceAuthorityRefusal> {
        let floor = pick_issuer(self.floor, other.floor)?;
        let highest_stamp = match (self.highest_stamp(), other.highest_stamp()) {
            (None, stamp) | (stamp, None) => stamp.cloned(),
            (Some(left), Some(right)) => {
                let (older, newer) = if authority_step::swap_stamps(issuer_order(left.issuer(), right.issuer())) {
                    (right, left)
                } else {
                    (left, right)
                };
                if !follows(
                    older.issuer().stand(), newer.issuer().stand(), older == newer, older.sealed_ids().is_subset(newer.sealed_ids()),
                    older.sealed_below, newer.sealed_below,
                ) {
                    return Err(FenceAuthorityRefusal::InconsistentGeneration);
                }
                Some(newer.clone())
            }
        };
        for (edition, other_floor) in [(self, other.floor), (other, self.floor)] {
            if let Some(stamp) = edition.highest_stamp() {
                pick_issuer(stamp.issuer(), other_floor)?;
            }
        }
        Self::new(floor, highest_stamp)
    }

    pub fn admit_floor(&self, issuer: FenceIssuer) -> Result<(), FenceAuthorityRefusal> {
        match authority_step::meets_floor(issuer_order(issuer, self.floor)) {
            Some(false) => issuer.acts_under(self.floor),
            Some(true) => Ok(()),
            None => Err(FenceAuthorityRefusal::InconsistentGeneration),
        }
    }
}

/// A clash has no ordering, even though its two editions are equal.
fn issuer_order(left: FenceIssuer, right: FenceIssuer) -> Option<Ordering> {
    match place(left.stand(), right.stand()) {
        Place::Older => Some(Ordering::Less),
        Place::Same => Some(Ordering::Equal),
        Place::Newer => Some(Ordering::Greater),
        Place::Clash => None,
    }
}

fn pick_issuer(
    left: FenceIssuer,
    right: FenceIssuer,
) -> Result<FenceIssuer, FenceAuthorityRefusal> {
    match authority_step::pick_left(issuer_order(left, right)) {
        Some(false) => Ok(right),
        Some(true) => Ok(left),
        None => Err(FenceAuthorityRefusal::InconsistentGeneration),
    }
}
