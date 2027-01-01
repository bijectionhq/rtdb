//! Which head a read is answered from, and what a node says of itself. Every answer that claims to be current rests on a
//! head that the writer confirmed for this read; every other head only names its own cut.
//!
//! The head sources are [`crate::head_source::Source`]. Verus area `head_choice`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::coord::Cut as Basis;

use rtdb_history::attachment::read_selector::{ReadPoint, ReadSelector};

#[cfg(verus_keep_ghost)]
verus! {

/// Every commit that can still follow one at `last` has a time after `asked`.
pub open spec fn nothing_to_come(last: Option<i64>, asked: i64) -> bool {
    forall|next: i64| #[trigger] rtdb_tx::system_time::after(last, next) ==> asked < next
}

// lean-link: replica_publication
pub(crate) open spec fn applied_settles(last: Option<i64>, asked: i64) -> bool {
    match last { Some(time) => asked <= time, None => false }
}

// lean-link: replica_publication = RTDB.Read.ReadNode.headAtTime
pub(crate) open spec fn instant_head_spec(last: Option<i64>, asked: i64, seat: bool, now: i64) -> InstantHead {
    if applied_settles(last, asked) { InstantHead::Applied }
    else if seat && asked <= now { InstantHead::Confirmed }
    else { InstantHead::Ahead }
}

}

/// A continuation's offset is valid only under the masks of its first page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (current@ == sealed@)))]
// lean-link: replica_publication = RTDB.Read.ReadNode.sameMasks
pub(crate) fn same_masks(current: &[u8; 32], sealed: &[u8; 32]) -> bool {
    let equal = *current == *sealed;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(current@ =~= sealed@); }
    }
    equal
}

/// Which evidence to acquire before deciding whether a time is settled.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatementPlan {
    Confirm,
    Applied,
    Settle(i64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Confirm <==> point is Linearizable,
    out is Applied <==> (point is Head || point is Exact),
    point matches ReadPoint::AsOf(time) ==> out == StatementPlan::Settle(time.0),
))]
pub(crate) fn statement_plan(point: ReadPoint) -> StatementPlan {
    match point {
        ReadPoint::Linearizable => StatementPlan::Confirm,
        ReadPoint::Head | ReadPoint::Exact(_) => StatementPlan::Applied,
        ReadPoint::AsOf(time) => StatementPlan::Settle(time.0),
    }
}

#[cfg(test)]
#[test]
fn only_time_reads_need_settlement() {
    use rtdb_value::timestamp::Timestamp;
    assert_eq!(statement_plan(ReadPoint::Linearizable), StatementPlan::Confirm);
    assert_eq!(statement_plan(ReadPoint::Head), StatementPlan::Applied);
    assert_eq!(statement_plan(ReadPoint::AsOf(Timestamp(-1))), StatementPlan::Settle(-1));
}

/// The head of a statement as of a time.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: replica_publication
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
    out == instant_head_spec(last, asked, seat, now),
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

/// What a node says of a database that it holds.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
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
        assert_eq!(instant_head(None, 12, true, 12), InstantHead::Confirmed);
        assert_eq!(instant_head(None, 12, false, 12), InstantHead::Ahead);
        assert_eq!(instant_head(Some(20), 19, true, 18), InstantHead::Applied);
        assert_eq!(instant_head(Some(20), 20, false, 0), InstantHead::Applied);
        assert_eq!(instant_head(Some(20), 21, true, 21), InstantHead::Confirmed);
        assert_eq!(instant_head(Some(20), 22, true, 21), InstantHead::Ahead);
        assert_eq!(instant_head(Some(20), 21, false, 30), InstantHead::Ahead);
        assert_eq!(instant_head(None, i64::MIN, false, 30), InstantHead::Ahead);
    }

    #[test]
    fn a_continuation_checks_every_byte_of_its_erasure_fingerprint() {
        let sealed = [7; 32];
        assert!(same_masks(&sealed, &sealed));
        for at in 0..sealed.len() {
            let mut changed = sealed;
            changed[at] ^= 1;
            assert!(!same_masks(&changed, &sealed));
        }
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
    fn a_node_whose_writes_are_stopped_does_not_say_that_it_writes() {
        assert_eq!(health::<u8, u8, u8>(None, None, Some(3)), Health::Writing(3));
        assert_eq!(health::<u8, u8, u8>(None, Some(2), Some(3)), Health::WritesStopped(2));
        assert_eq!(health::<u8, u8, u8>(Some(1), Some(2), Some(3)), Health::Failed(1));
        assert_eq!(health::<u8, u8, u8>(None, None, None), Health::Following);
    }
}
