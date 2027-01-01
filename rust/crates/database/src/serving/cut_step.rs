//! The cut that a typed read answers at, and what a node may say of a position of its log. Verus area `serving_cut`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_history::attachment::read_bound::{ReplicaCut, ReplicaRead};

/// The cut of a typed read. `U` is until when a followed replica may take to apply it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TypedCut<U> {
    /// The writer's head, confirmed linearizable before it is captured.
    Head,
    /// One exact applied position.
    Exact(u64),
    /// The admitted head at or above a position.
    AtLeast(u64, U),
    /// One exact position a followed replica answers once it has applied it.
    ExactApplied(u64, U),
    /// A prefix selected by a writer certificate over the authenticated relay.
    CertifiedApplied(u64, U),
}

#[cfg(verus_keep_ghost)]
verus! {

impl<U> TypedCut<U> {
    /// The position that the answer must hold.
    pub(super) open spec fn holds(self) -> Option<u64> {
        match self {
            TypedCut::Head => None,
            TypedCut::Exact(position) => Some(position),
            TypedCut::AtLeast(position, _) => Some(position),
            TypedCut::ExactApplied(position, _) => Some(position),
            TypedCut::CertifiedApplied(position, _) => Some(position),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<U: Copy> TypedCut<U> {
    /// An omitted position asks for the confirmed head. Even position zero names an exact cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.holds() == at,
        out is Head <==> at is None,
        out is Exact <==> at is Some,
    ))]
    pub(super) fn requested(at: Option<u64>) -> Self {
        match at {
            Some(position) => Self::Exact(position),
            None => Self::Head,
        }
    }

    /// The cut of a read that a followed replica may serve.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.holds() == Some(match read.bound() {
            ReplicaCut::AtLeast(position) => position,
            ReplicaCut::Exact(position) => position,
            ReplicaCut::Certified(basis) => basis.version.0,
        }),
        !(out is Head) && !(out is Exact),
        out is AtLeast <==> read.bound() is AtLeast,
        out is CertifiedApplied <==> read.bound() is Certified,
    ))]
    pub(super) fn of_replica(read: ReplicaRead, until: U) -> Self {
        match read.cut() {
            ReplicaCut::AtLeast(position) => Self::AtLeast(position, until),
            ReplicaCut::Exact(position) => Self::ExactApplied(position, until),
            ReplicaCut::Certified(basis) => Self::CertifiedApplied(basis.position(), until),
        }
    }

    /// The position that the read answers at, or none for the head's own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> self is Head || self is AtLeast,
        out is Some ==> out == self.holds(),
    ))]
    pub(super) fn exact(&self) -> Option<u64> {
        match self {
            Self::Head | Self::AtLeast(..) => None,
            Self::Exact(position) | Self::ExactApplied(position, _) | Self::CertifiedApplied(position, _) => Some(*position),
        }
    }
}

/// Where a page with evidence must end that starts after `after`, in a database whose own log begins past `born`. One kind
/// of evidence opens each side of that cut, so no page has changes of both. `within_commit`: the page goes on inside the
/// commit at `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> born == Some(end) && (after < end || (after == end && within_commit)),
    out is None ==> (born matches Some(born) ==> born <= after && !(within_commit && after == born)),
))]
pub(super) fn page_end_at_birth(born: Option<u64>, after: u64, within_commit: bool) -> Option<u64> {
    match born {
        Some(born) if after < born || (after == born && within_commit) => Some(born),
        _ => None,
    }
}

/// Whether the log up to the confirmed `head` can hold a record at `position`. A false answer denies the record for good,
/// so `head` has to be confirmed after the question.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= position <= head))]
pub(super) fn can_be_recorded(position: u64, head: u64) -> bool { position != 0 && position <= head }

/// A frame can open only the requested version, even if its packet covers a later one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> version == requested))]
pub(super) fn opens_version(version: u64, requested: u64) -> bool {
    version == requested
}

/// Whether the packet of a tip through `held` answers for the version `covers`, so that the writer shows no new one. Its proof
/// stays true whatever the writer commits later, and after the node lost the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (held matches Some(through) && covers <= through)))]
pub(super) fn tip_answers(held: Option<u64>, covers: u64) -> bool {
    match held {
        Some(through) => covers <= through,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_named_zero_is_distinct_from_the_confirmed_head() {
        assert_eq!(TypedCut::<()>::requested(None), TypedCut::Head);
        for position in [0, 1, u64::MAX] {
            assert_eq!(TypedCut::<()>::requested(Some(position)), TypedCut::Exact(position));
        }
    }

    #[test]
    fn a_read_at_a_position_answers_there_and_nowhere_else() {
        let certified = ReplicaRead::from_read_index(rtdb_storage_encoding::coord::Cut::new([1; 16], 7));
        assert_eq!(TypedCut::of_replica(certified, ()), TypedCut::CertifiedApplied(7, ()));
        for exact in [TypedCut::Exact(7), TypedCut::ExactApplied(7, ()), TypedCut::CertifiedApplied(7, ())] {
            assert_eq!(exact.exact(), Some(7));
        }
        assert_eq!((TypedCut::<()>::Head.exact(), TypedCut::AtLeast(7, ()).exact()), (None, None));
    }

    #[test]
    fn a_page_ends_where_the_database_was_born() {
        let end = |after, within| page_end_at_birth(Some(5), after, within);
        assert_eq!((end(4, false), end(5, true), end(5, false), end(6, true)), (Some(5), Some(5), None, None));
        assert_eq!(page_end_at_birth(None, 0, true), None);
    }

    #[test]
    fn only_the_first_matching_frame_opens_the_cut() {
        let versions = [4, 5, 5, 6];
        let first = |at| versions.iter().position(|v| opens_version(*v, at));
        assert_eq!(first(5), Some(1));
        assert_eq!(first(7), None);
    }

    #[test]
    fn a_position_is_denied_only_past_the_head_and_a_tip_answers_up_to_itself() {
        assert!(can_be_recorded(1, 1) && !can_be_recorded(0, 1) && !can_be_recorded(2, 1));
        assert!(tip_answers(Some(4), 4) && !tip_answers(Some(4), 5) && !tip_answers(None, 0));
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum EraseLookup<S, E> {
    Receipt(S),
    Live,
    Locate(E),
}

/// Only a missing local record can send the lookup to a different issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    record matches Ok(Some(state)) ==> out == Ok(EraseLookup::<S, E>::Receipt(state)),
    record matches Ok(None) ==> out == Ok(EraseLookup::<S, E>::Live),
    record matches Err(error) ==> (unknown ==> out == Ok(EraseLookup::<S, E>::Locate(error))),
    record matches Err(error) ==> (!unknown ==> out == Err(error)),
))]
pub(super) fn erase_lookup<S, E>(record: Result<Option<S>, E>, unknown: bool) -> Result<EraseLookup<S, E>, E> {
    match record {
        Ok(Some(state)) => Ok(EraseLookup::Receipt(state)),
        Ok(None) => Ok(EraseLookup::Live),
        Err(error) if unknown => Ok(EraseLookup::Locate(error)),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
#[test]
fn only_unknown_erases_need_an_issuer_lookup() {
    assert!(matches!(erase_lookup::<u8, u8>(Err(9), false), Err(9)));
    assert!(matches!(erase_lookup::<u8, u8>(Err(9), true), Ok(EraseLookup::Locate(9))));
    assert!(matches!(erase_lookup::<u8, u8>(Ok(None), false), Ok(EraseLookup::Live)));
    assert!(matches!(erase_lookup::<u8, u8>(Ok(Some(4)), false), Ok(EraseLookup::Receipt(4))));
}
