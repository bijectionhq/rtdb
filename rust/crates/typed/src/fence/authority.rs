//! Generation-stamped lineage authority for rare fence mutations (R84 F7, TH10).

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use rtdb_value::coord::DatabaseId;
use serde::{Deserialize, Serialize};

use super::issued::Issued;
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

    fn superseded_by(self, current: Self) -> FenceAuthorityRefusal {
        if self.lineage == current.lineage && self.edition() < current.edition() {
            FenceAuthorityRefusal::RegisterRebuilt
        } else {
            FenceAuthorityRefusal::Superseded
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
        (!sealed_ids.contains(&issuer.lineage.ledger)
            && sealed_below.ledger == issuer.lineage.ledger
            && sealed_below <= issuer.lineage)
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
        if issuer.edition() > self.issuer.edition() {
            return Err(FenceAuthorityRefusal::RegisterBehind);
        }
        if issuer != self.issuer {
            return Err(issuer.superseded_by(self.issuer));
        }
        Ok(())
    }

    /// Check equality and the requested range against the same linearizable observation.
    pub fn admit(&self, write: &FenceWrite, enrolling: bool) -> Result<(), FenceAuthorityRefusal> {
        let issuer = match (write, write.issuer()) {
            (FenceWrite::Raise { .. }, None) if !enrolling => return Ok(()),
            (_, Some(issuer)) => issuer,
            (_, None) => return Err(FenceAuthorityRefusal::MissingIssuer),
        };
        self.admit_issuer(issuer)?;
        let admitted = match write {
            FenceWrite::Raise { key, .. } => {
                !enrolling || key.lineage.ledger == issuer.lineage.ledger
            }
            FenceWrite::Seal { span, .. } => {
                let ledger = span.from().ledger;
                self.sealed_ids.contains(&ledger)
                    || (ledger == issuer.lineage.ledger
                        && span.upper() <= FenceUpper::To(self.sealed_below))
            }
            FenceWrite::Confirm { lineage, .. } => *lineage == issuer.lineage,
            FenceWrite::Stamp { stamp, .. } => stamp == self,
        };
        if admitted {
            Ok(())
        } else {
            Err(FenceAuthorityRefusal::Superseded)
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
            let issuer = stamp.issuer();
            issuer.edition() > floor.edition()
                || (issuer.edition() == floor.edition() && issuer != floor)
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
                let (older, newer) = if left.issuer().edition() <= right.issuer().edition() {
                    (left, right)
                } else {
                    (right, left)
                };
                if (older.issuer().edition() == newer.issuer().edition() && older != newer)
                    || !older.sealed_ids().is_subset(newer.sealed_ids())
                    || (older.sealed_below.ledger == newer.sealed_below.ledger
                        && older.sealed_below > newer.sealed_below)
                {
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
        if issuer.edition() < self.floor.edition() {
            return Err(issuer.superseded_by(self.floor));
        }
        pick_issuer(self.floor, issuer).map(|_| ())
    }
}

pub(super) fn pick_issuer(
    left: FenceIssuer,
    right: FenceIssuer,
) -> Result<FenceIssuer, FenceAuthorityRefusal> {
    use std::cmp::Ordering::{Equal, Greater, Less};
    match left.edition().cmp(&right.edition()) {
        Less => Ok(right),
        Greater => Ok(left),
        Equal if left == right => Ok(left),
        Equal => Err(FenceAuthorityRefusal::InconsistentGeneration),
    }
}
