//! The cut that a typed read answers at, and what a node may say of a position of its log. Verus area `serving_cut`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{ReplicaCut, ReplicaRead};

/// The cut of a typed read. `U` is until when a followed replica may take to apply it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    out matches Some(end) ==> born == Some(end) && after <= end,
    out is None ==> (born matches Some(born) ==> born <= after && !(within_commit && after == born)),
))]
pub(super) fn page_end_at_birth(born: Option<u64>, after: u64, within_commit: bool) -> Option<u64> {
    match born {
        Some(born) if after < born || (after == born && within_commit) => Some(born),
        _ => None,
    }
}

/// The incarnation under which the predecessor of a refused write may authorize a reservation: the one that stands, and only
/// if the head covers the predecessor (`covered`) and no restore came after it. `then` is the incarnation at the predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> covered && then == now,
    out matches Some(incarnation) ==> incarnation == now,
))]
pub(super) fn standing_incarnation(covered: bool, then: u64, now: u64) -> Option<u64> {
    if covered && then == now { Some(now) } else { None }
}

/// Whether the log up to the confirmed `head` can hold a record at `position`. A false answer denies the record for good,
/// so `head` has to be confirmed after the question.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= position <= head))]
pub(super) fn can_be_recorded(position: u64, head: u64) -> bool { position != 0 && position <= head }

/// Whether a signed tip through `held` answers for the version `covers`, so that no new one has to be signed. Its signature
/// stays true whatever the writer commits later, and after the node lost the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (held matches Some(through) && covers <= through)))]
pub(super) fn tip_answers(held: Option<u64>, covers: u64) -> bool {
    match held {
        Some(through) => covers <= through,
        None => false,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: counter_sweep = RTDB.Read.CounterSweep.serves
pub open spec fn serves_counter(owner: u32, home: u32) -> bool {
    owner == home
}

// lean-link: counter_sweep = RTDB.Read.CounterSweep.floor
pub open spec fn closure_floor(cut: i64, witness: Option<i64>) -> i64 {
    match witness {
        Some(lower) => if cut < lower { lower } else { cut },
        None => cut,
    }
}

// lean-link: counter_sweep = RTDB.Read.CounterSweep.refresh
pub open spec fn refresh_from(version: u64, pending: Option<i64>) -> Option<u64> {
    match pending {
        Some(_) => Some(version),
        None => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == serves_counter(owner, home)))]
pub(super) fn counter_owner(owner: u32, home: u32) -> bool {
    home == owner
}

/// A sweep's requested wake time cannot certify the closure of a counter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == closure_floor(cut, witness),
    out >= cut,
    out > cut ==> witness == Some(out),
))]
pub(super) fn counter_floor(cut: i64, witness: Option<i64>) -> i64 {
    match witness {
        Some(lower) if lower > cut => lower,
        _ => cut,
    }
}

/// A pending page asks for an idle advance from its own captured position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == refresh_from(version, pending)))]
pub(super) fn counter_refresh(version: u64, pending: Option<i64>) -> Option<u64> {
    if pending.is_some() { Some(version) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_counter_sweep_uses_only_the_captured_clock_and_position() {
        assert!(counter_owner(0, 0));
        assert!(!counter_owner(1, 0));
        assert_eq!(counter_floor(i64::MIN, None), i64::MIN);
        assert_eq!(counter_floor(-2, Some(-3)), -2);
        assert_eq!(counter_floor(-2, Some(-1)), -1);
        assert_eq!(counter_floor(0, Some(i64::MAX)), i64::MAX);
        assert_eq!(counter_refresh(7, None), None);
        assert_eq!(counter_refresh(7, Some(0)), Some(7));
        assert_eq!(counter_refresh(u64::MAX, Some(i64::MIN)), Some(u64::MAX));
    }

    #[test]
    fn a_read_at_a_position_answers_there_and_nowhere_else() {
        let certified = ReplicaRead::from_read_index(rtdb_value::coord::Cut::new([1; 16], 7));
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
    fn a_predecessor_past_the_head_or_before_a_restore_authorizes_nothing() {
        assert_eq!(standing_incarnation(true, 2, 2), Some(2));
        assert_eq!(standing_incarnation(false, 2, 2), None);
        assert_eq!(standing_incarnation(true, 1, 2), None);
    }

    #[test]
    fn a_position_is_denied_only_past_the_head_and_a_tip_answers_up_to_itself() {
        assert!(can_be_recorded(1, 1) && !can_be_recorded(0, 1) && !can_be_recorded(2, 1));
        assert!(tip_answers(Some(4), 4) && !tip_answers(Some(4), 5) && !tip_answers(None, 0));
    }
}
