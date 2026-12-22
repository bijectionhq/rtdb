//! The ownership decisions of a writer seat: which sealed epoch may open one, when an opened writer may be installed, and
//! when the head still names it.
//!
//! [`Tenure`] is the only epoch a residency holds a seat under. Its field is private, so a seat enters residency only
//! through [`SealedTenure::confirm`] (a wake, takeover, handoff or resume) or [`Tenure::reseated`] (a fenced roll).
//! `verification/verus/seat_ownership` mounts this file and `RTDB.System.Multi.SeatOwnership` composes its decisions
//! with the register's tenures: two installed seats never both append, and a replaced seat never appends again.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lowest writer epoch a seat may land at over a standing that retired every epoch through `retired_through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == (if retired_through == u64::MAX { retired_through as int } else { retired_through + 1 }),
))]
pub fn floor(retired_through: u64) -> u64 {
    if retired_through == u64::MAX { retired_through } else { retired_through + 1 }
}

/// Whether a `Hot` seal that landed at version `sealed` opens a tenure: it reaches `floor`, and a resume's seal is
/// `pinned` to the epoch its selection recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (floor <= sealed && (!pinned || sealed == floor)),
))]
pub fn admits(sealed: u64, floor: u64, pinned: bool) -> bool {
    floor <= sealed && (!pinned || sealed == floor)
}

/// Whether one observation of the head finds this seat's writer serving: the seat is `occupied` at its epoch, and the
/// head `names` its tenure on this node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (occupied && names),
))]
pub fn serves(occupied: bool, names: bool) -> bool {
    occupied && names
}

/// Whether a writer that opened at `opened` continues the tenure `held`. A self-seal keeps the epoch where the
/// head has one `recorded`; an unscoped head has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!recorded || opened == held),
))]
pub fn continues(held: u64, opened: u64, recorded: bool) -> bool {
    !recorded || opened == held
}

/// Whether a controlled park, or a pre-warmed cutover, still acts on the writer it was decided for: the head records
/// the decided epoch and `same`, the standing or segment read with that decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current == decided && same),
))]
pub fn authorizes(decided: u64, current: u64, same: bool) -> bool {
    current == decided && same
}

/// Whether the head a pre-warmed target won begins a tenure above the predecessor it was staged on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (predecessor < current && names),
))]
pub fn succeeds(predecessor: u64, current: u64, names: bool) -> bool {
    predecessor < current && names
}

/// The epoch of an admitted seal, before its writer opened. It installs nothing.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct SealedTenure {
    epoch: u64,
}

/// The epoch of a seat whose writer opened at it and was then named by the head.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Tenure {
    epoch: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl SealedTenure {
    pub closed spec fn at(self) -> u64 { self.epoch }
}

impl Tenure {
    pub closed spec fn at(self) -> u64 { self.epoch }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SealedTenure {
    /// The tenure of the seal at version `sealed`, or `None` where [`admits`] refuses it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(tenure) => tenure.at() == sealed && floor <= sealed && (!pinned || sealed == floor),
            None => !(floor <= sealed && (!pinned || sealed == floor)),
        },
    ))]
    pub fn select(sealed: u64, floor: u64, pinned: bool) -> Option<Self> {
        if admits(sealed, floor, pinned) {
            Some(Self { epoch: sealed })
        } else {
            None
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.at(),
    ))]
    pub fn epoch(self) -> u64 {
        self.epoch
    }

    /// Installs the writer that opened at `opened`: the head is still at the seal's own `revision`, whose standing
    /// admitted the grant, and it finds the writer serving.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(tenure) => tenure.at() == self.at() && opened == self.at() && revision && serves,
            None => !(opened == self.at() && revision && serves),
        },
    ))]
    pub fn confirm(self, opened: u64, revision: bool, serves: bool) -> Option<Tenure> {
        if opened == self.epoch && revision && serves {
            Some(Tenure { epoch: self.epoch })
        } else {
            None
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Tenure {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.at(),
    ))]
    pub fn epoch(self) -> u64 {
        self.epoch
    }

    /// Installs the writer a fenced roll opened at `opened`, where it [`continues`] this tenure and serves.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(tenure) => tenure.at() == opened && (!recorded || opened == self.at()) && serves,
            None => !((!recorded || opened == self.at()) && serves),
        },
    ))]
    pub fn reseated(self, opened: u64, recorded: bool, serves: bool) -> Option<Self> {
        if continues(self.epoch, opened, recorded) && serves {
            Some(Self { epoch: opened })
        } else {
            None
        }
    }

    /// A tenure no head confirmed, for tests of the residency around a seat.
    #[cfg(test)]
    pub fn fixture(epoch: u64) -> Self {
        Self { epoch }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seal_below_the_floor_or_off_its_resume_selection_opens_no_tenure() {
        assert_eq!(floor(6), 7);
        assert_eq!(SealedTenure::select(6, 7, false), None);
        assert_eq!(SealedTenure::select(8, 7, true), None);
        assert_eq!(SealedTenure::select(8, 7, false).map(SealedTenure::epoch), Some(8));
        assert_eq!(SealedTenure::select(7, 7, true).map(SealedTenure::epoch), Some(7));
    }

    #[test]
    fn only_a_serving_writer_at_the_sealed_epoch_and_revision_is_installed() {
        let sealed = SealedTenure::select(8, 7, false).unwrap();
        assert_eq!(sealed.confirm(8, true, true).map(Tenure::epoch), Some(8));
        assert_eq!(sealed.confirm(9, true, true), None);
        assert_eq!(sealed.confirm(8, false, true), None);
        assert_eq!(sealed.confirm(8, true, false), None);
    }

    #[test]
    fn a_roll_keeps_the_tenure_a_scoped_head_records() {
        let held = Tenure::fixture(8);
        assert_eq!(held.reseated(8, true, true), Some(held));
        assert_eq!(held.reseated(9, true, true), None);
        assert_eq!(held.reseated(8, true, false), None);
        assert_eq!(held.reseated(9, false, true).map(Tenure::epoch), Some(9));
    }
}
