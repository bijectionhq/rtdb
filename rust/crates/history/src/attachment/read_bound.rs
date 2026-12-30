//! Where a read may be served, and the cut that bounds it at a replica. Verus area `read_selection`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::coord::Cut as Basis;

/// Where a read of a database may be served, decided once from its request by [`ReadConsistency::of`]: the database's
/// writer, or a followed replica that has applied through the read's cut.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadConsistency {
    /// The database's latest commit, as its writer confirms it now: every read naming neither a min cut nor an exact
    /// position (a head read, with any seal evidence), and every read bound to a writer epoch.
    /// A follower can serve a head read once it carries the writer's certified exact cut.
    Linearizable,
    /// A read bounded by a cut it names, which a replica may serve once it has applied through that cut.
    Bounded(ReplicaRead),
}

/// A read a followed replica may serve, bounded by the request or by the writer's certified read index.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ReplicaRead(ReplicaCut);

/// The cut a replica read is bounded by.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReplicaCut {
    /// Answered at the replica's applied head once that head is at or above the cut.
    AtLeast(u64),
    /// Answered at exactly this retained position, once the replica has applied it.
    Exact(u64),
    /// Answered at exactly the database and version that were certified for this request: by the writer, or for a suspended
    /// database, which has none, by a quorum that confirmed its head.
    Certified(Basis),
}

#[cfg(verus_keep_ghost)]
verus! {

impl ReplicaRead {
    pub closed spec fn bound(self) -> ReplicaCut { self.0 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadConsistency {
    /// The consistency a read asks for: `Linearizable` when it is bound to a writer epoch or names no cut, and
    /// otherwise bounded by its min cut, or else by its exact position.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 
        out is Linearizable <==> writer_epoch is Some || (at is None && min_cut is None),
        out matches ReadConsistency::Bounded(read) ==> read.bound() == match min_cut {
            Some(cut) => ReplicaCut::AtLeast(cut),
            None => ReplicaCut::Exact(at->0),
        },
    ))]
    pub fn of(writer_epoch: Option<u64>, at: Option<u64>, min_cut: Option<u64>) -> Self {
        if writer_epoch.is_some() {
            return Self::Linearizable;
        }
        match (min_cut, at) {
            (Some(cut), _) => Self::Bounded(ReplicaRead(ReplicaCut::AtLeast(cut))),
            (None, Some(at)) => Self::Bounded(ReplicaRead(ReplicaCut::Exact(at))),
            (None, None) => Self::Linearizable,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReplicaRead {
    /// Admits the read index received from the writer over an authenticated pool relay.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.bound() == ReplicaCut::Certified(basis)))]
    pub fn from_read_index(basis: Basis) -> Self {
        Self(ReplicaCut::Certified(basis))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.bound()))]
    pub fn cut(&self) -> ReplicaCut { self.0 }

    /// The least position the replica must have applied before it answers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match self.bound() {
        ReplicaCut::AtLeast(position) => position,
        ReplicaCut::Exact(position) => position,
        ReplicaCut::Certified(basis) => basis.version.0,
    }))]
    pub fn applied_through(&self) -> u64 {
        match self.0 {
            ReplicaCut::AtLeast(position) | ReplicaCut::Exact(position) => position,
            ReplicaCut::Certified(basis) => basis.position(),
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_read_naming_no_cut_is_linearizable() {
        assert_eq!(ReadConsistency::of(None, None, None), ReadConsistency::Linearizable);
    }

    #[test]
    fn a_read_bound_to_a_writer_epoch_is_linearizable_whatever_cut_it_names() {
        assert_eq!(ReadConsistency::of(Some(3), None, None), ReadConsistency::Linearizable);
        assert_eq!(ReadConsistency::of(Some(3), None, Some(7)), ReadConsistency::Linearizable);
        assert_eq!(ReadConsistency::of(Some(3), Some(7), None), ReadConsistency::Linearizable);
    }

    #[test]
    fn a_read_naming_a_min_cut_or_an_exact_position_is_bounded_by_it() {
        let ReadConsistency::Bounded(at_least) = ReadConsistency::of(None, None, Some(7)) else {
            panic!("a min-cut read is bounded")
        };
        assert_eq!((at_least.cut(), at_least.applied_through()), (ReplicaCut::AtLeast(7), 7));
        let ReadConsistency::Bounded(exact) = ReadConsistency::of(None, Some(5), None) else {
            panic!("an exact read is bounded")
        };
        assert_eq!((exact.cut(), exact.applied_through()), (ReplicaCut::Exact(5), 5));
    }
}
