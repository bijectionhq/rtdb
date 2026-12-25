//! Which head a read is answered from, and what a node says of itself. Every answer that claims to be current rests on a
//! head that the writer confirmed for this read; every other head only names its own cut.
//!
//! The head sources are [`crate::head_source::Source`]. Verus area `head_choice`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::coord::Cut as Basis;

use crate::read_selector::{ReadPoint, ReadSelector};

#[cfg(verus_keep_ghost)]
verus! {

/// Every commit that can still follow one at `last` has a time after `asked`.
pub open spec fn nothing_to_come(last: Option<i64>, asked: i64) -> bool {
    forall|next: i64| #[trigger] rtdb_tx::system_time::after(last, next) ==> asked < next
}

}

/// The head of a statement as of a time.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum InstantHead {
    /// The applied head already holds every commit up to the time.
    Applied,
    /// The writer confirms its head for this statement.
    Confirmed,
    /// Nothing here can answer for the time yet.
    Ahead,
}

/// The head that answers a statement as of `asked`, on a node whose applied head has its last commit at `last` and whose
/// clock reads `now`. Such a statement promises every commit up to its time. A node that is not the seat (`seat`) can
/// confirm nothing, and a time that the clock has not reached is settled by no confirmation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Applied ==> nothing_to_come(last, asked),
    out is Confirmed ==> seat && asked <= now,
    out is Ahead ==> !seat || now < asked,
    (last matches Some(last) && asked <= last) ==> out is Applied,
))]
pub(crate) fn instant_head(last: Option<i64>, asked: i64, seat: bool, now: i64) -> InstantHead {
    if rtdb_tx::system_time::settled(last, asked) {
        InstantHead::Applied
    } else if seat && asked <= now {
        InstantHead::Confirmed
    } else {
        InstantHead::Ahead
    }
}

/// The cut that a retained head has to cover to answer `at` without the writer. None where the statement asks for the
/// present: the newest cut, a confirmed one or the state at a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some ==> at.point is Head || at.point is Exact,
    out matches Some(cut) ==> (at.floor == Some(cut) || at.point == ReadPoint::Exact(cut)),
    out matches Some(cut) ==> (at.floor matches Some(floor) ==> floor.version.0 <= cut.version.0),
    out matches Some(cut) ==> (at.point matches ReadPoint::Exact(exact) ==> exact.version.0 <= cut.version.0),
    at.point is Exact ==> out is Some,
))]
pub(crate) fn retained_cut(at: ReadSelector) -> Option<Basis> {
    match at.point {
        ReadPoint::Head | ReadPoint::Exact(_) => at.required_basis(),
        ReadPoint::Linearizable | ReadPoint::AsOf(_) => None,
    }
}

/// A read that a followed replica answers.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) struct ReplicaSelection {
    pub at: ReadSelector,
    /// The cut that the replica must show before it answers. It is no floor of the reader: a restore that undid the
    /// reader's floor is still told.
    pub least: Option<Basis>,
}

/// How a followed replica answers `at`. A linearizable read takes the replica's newest cut, once that covers what the
/// writer `confirmed` after the read began. None for a read as of a time, which only the writer's clock settles, and for
/// a linearizable read without a confirmed cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> at.point is AsOf || (at.point is Linearizable && confirmed is None),
    out matches Some(read) ==> (read.at.point is Head || read.at.point is Exact),
    out matches Some(read) ==> read.at.floor == at.floor && read.at.cap == at.cap,
    at.point is Linearizable ==> (out matches Some(read) ==> read.least == confirmed && read.at.point is Head),
    !(at.point is Linearizable) ==> (out matches Some(read) ==> read.at == at && read.least is None),
))]
pub(crate) fn replica_selection(at: ReadSelector, confirmed: Option<Basis>) -> Option<ReplicaSelection> {
    match (at.point, confirmed) {
        (ReadPoint::Head | ReadPoint::Exact(_), _) => Some(ReplicaSelection { at, least: None }),
        (ReadPoint::Linearizable, Some(confirmed)) => Some(ReplicaSelection {
            at: ReadSelector { floor: at.floor, point: ReadPoint::Head, cap: at.cap },
            least: Some(confirmed),
        }),
        (ReadPoint::Linearizable, None) | (ReadPoint::AsOf(_), _) => None,
    }
}

/// Whether the prefix of a replica may be told as the head of the writer to a reader of the cut `read`. A replica that
/// `ended` holds what one writer committed, and its successor may have committed more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!ended && read.database == prefix.database && read.version.0 <= prefix_position),
))]
pub(crate) fn tells_the_writer_head(ended: bool, read: Basis, prefix: Basis, prefix_position: u64) -> bool {
    !ended && read.database.same(prefix.database) && read.position() <= prefix_position
}

/// What a node says of a database that it holds.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Health<F, R, W> {
    Failed(F),
    WritesStopped(R),
    Writing(W),
    Following,
}

/// A node says that it writes only if nothing stops its writes: neither a `failure` nor a recovery that is `refused`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Writing <==> writer is Some && failure is None && refused is None,
    out is Following <==> writer is None && failure is None && refused is None,
    failure matches Some(failure) ==> out == Health::<F, R, W>::Failed(failure),
    out matches Health::WritesStopped(why) ==> refused == Some(why),
    out matches Health::Writing(held) ==> writer == Some(held),
))]
pub(crate) fn health<F, R, W>(failure: Option<F>, refused: Option<R>, writer: Option<W>) -> Health<F, R, W> {
    match (failure, refused, writer) {
        (Some(failure), _, _) => Health::Failed(failure),
        (None, Some(refused), _) => Health::WritesStopped(refused),
        (None, None, Some(writer)) => Health::Writing(writer),
        (None, None, None) => Health::Following,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    fn cut(position: u64) -> Basis { Basis::new([1; 16], position) }

    #[test]
    fn a_time_is_answered_only_by_a_head_that_nothing_can_follow_at_it() {
        assert_eq!(instant_head(Some(20), 20, false, 0), InstantHead::Applied);
        assert_eq!(instant_head(Some(20), 21, true, 21), InstantHead::Confirmed);
        assert_eq!(instant_head(Some(20), 22, true, 21), InstantHead::Ahead);
        assert_eq!(instant_head(Some(20), 21, false, 30), InstantHead::Ahead);
        assert_eq!(instant_head(None, i64::MIN, false, 30), InstantHead::Ahead);
    }

    #[test]
    fn a_retained_head_answers_no_read_of_the_present() {
        for at in [ReadSelector::latest(), ReadSelector::linearizable().with_floor(Some(cut(4))), ReadSelector::as_of(Timestamp(3)).with_floor(Some(cut(4)))] {
            assert_eq!(retained_cut(at), None);
        }
        assert_eq!(retained_cut(ReadSelector::at_least(cut(4))), Some(cut(4)));
        assert_eq!(retained_cut(ReadSelector::exact(cut(3)).with_floor(Some(cut(4)))), Some(cut(4)));
    }

    #[test]
    fn a_replica_answers_a_linearizable_read_from_the_confirmed_cut_on() {
        let asked = ReadSelector::linearizable().with_floor(Some(cut(2)));
        let read = replica_selection(asked, Some(cut(6))).unwrap();
        assert_eq!((read.at, read.least), (ReadSelector::at_least(cut(2)), Some(cut(6))));
        assert_eq!(replica_selection(asked, None), None);
        assert_eq!(replica_selection(ReadSelector::as_of(Timestamp(3)), Some(cut(6))), None);
        let exact = ReadSelector::exact(cut(3));
        assert_eq!(replica_selection(exact, None), Some(ReplicaSelection { at: exact, least: None }));
    }

    #[test]
    fn a_replica_that_ended_names_no_writer_head() {
        assert!(tells_the_writer_head(false, cut(7), cut(9), 9));
        assert!(!tells_the_writer_head(true, cut(7), cut(9), 9));
        assert!(!tells_the_writer_head(false, cut(10), cut(9), 9));
        assert!(!tells_the_writer_head(false, Basis::new([2; 16], 7), cut(9), 9));
    }

    #[test]
    fn a_node_whose_writes_are_stopped_does_not_say_that_it_writes() {
        assert_eq!(health::<u8, u8, u8>(None, None, Some(3)), Health::Writing(3));
        assert_eq!(health::<u8, u8, u8>(None, Some(2), Some(3)), Health::WritesStopped(2));
        assert_eq!(health::<u8, u8, u8>(Some(1), Some(2), Some(3)), Health::Failed(1));
        assert_eq!(health::<u8, u8, u8>(None, None, None), Health::Following);
    }
}
