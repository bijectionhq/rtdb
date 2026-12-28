//! Positions and relationships that a pair of verified writer seals establish.

use logkeeper_contract::Lsn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::path::VerifiedSeal;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct VerifiedBatch {
    pub(super) database: [u8; 16],
    pub(super) seal: VerifiedSeal,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BatchRelation {
    Reseal,
    Links,
    Equivocation,
    Unproved,
}

#[cfg(verus_keep_ghost)]
verus! {
impl VerifiedBatch {
    pub closed spec fn signed(self) -> VerifiedSeal { self.seal }

    /// Across segments even identical packet bodies prove no relation.
    pub open spec fn relation(self, next: Self) -> BatchRelation {
        let before = self.signed().value();
        let after = next.signed().value();
        if self.signed().tip().segment != next.signed().tip().segment {
            BatchRelation::Unproved
        } else if after.same_body(&before) {
            BatchRelation::Reseal
        } else if after.conflict(&before) {
            BatchRelation::Equivocation
        } else if before.last == after.previous_last && before.last.0 < after.last.0 && after.previous == before.chain {
            BatchRelation::Links
        } else {
            BatchRelation::Unproved
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl VerifiedBatch {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.signed().value().last.0))]
    pub fn end(&self) -> u64 {
        self.seal.seal().last.0
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.signed().value().chain))]
    pub fn chain(&self) -> [u8; 32] {
        self.seal.seal().chain
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.signed().value().previous_last.0))]
    pub fn previous_end(&self) -> u64 {
        self.seal.seal().previous_last.0
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.signed().value().last.0 <= self.signed().value().commit.0),
    ))]
    pub fn committed(&self) -> bool {
        self.seal.committed()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.signed().value().previous_last.0 < position <= self.signed().value().last.0),
    ))]
    pub fn holds(&self, position: u64) -> bool {
        self.seal.holds(Lsn(position))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.signed().value().previous_last.0 < position <= self.signed().value().last.0
            && position <= self.signed().value().commit.0),
    ))]
    pub fn commits_through(&self, position: u64) -> bool {
        crate::frame_header::commitment::commits_through_position(
            self.holds(position), position, self.seal.seal().commit.0,
        )
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.relation(*next)))]
    pub fn relation_to(&self, next: &Self) -> BatchRelation {
        if self.seal.segment_id().0 != next.seal.segment_id().0 {
            return BatchRelation::Unproved;
        }
        let (before, after) = (self.seal.seal(), next.seal.seal());
        if after.reseals(before) {
            BatchRelation::Reseal
        } else if after.last.0 == before.last.0 || after.equivocates(before) {
            BatchRelation::Equivocation
        } else if after.links_onto(before) {
            BatchRelation::Links
        } else {
            BatchRelation::Unproved
        }
    }
}
