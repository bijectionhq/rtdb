// A deadline has ended once its row showed an erased version since the arm, whoever asks and whenever.
//
// `has_ended` answers for the slices that it is given. `HeadState::row_slices` makes them from the stored versions and the
// erase masks, by reading. A removal of the row and a drop of its table are entries of the folded table (area
// deadline_rebuild). Lean `Bijection.Laws.Dispatch.ErasedSinceArm` states the same rule with the removals: `erased` there is
// `shows_erased` here, at the one instant `now` at which a reader asks.
use crate::ended_slot::{covered, ended, erased_at, has_ended, holds, least, shows_erased, Slice};
use vstd::prelude::*;

verus! {

/// While a row shows an erased version, every deadline of it has ended, also one that was armed at that instant. So a restore
/// to a cut brings none back where an erase above the cut takes the version that the row shows there.
pub fn none_on_an_erased_version(armed: i64, now: i64, slices: &[Slice]) -> (out: bool)
    requires
        armed <= now,
        shows_erased(slices@, now as int, now as int),
    ensures
        out,
{
    has_ended(armed, now, slices)
}

/// A deadline of a row that no erase names has not ended.
pub fn a_row_without_an_erase_keeps_its_deadlines(armed: i64, now: i64, slices: &[Slice]) -> (out: bool)
    requires
        forall|v: int| 0 <= v < slices@.len() ==> (#[trigger] slices@[v]).taken is None,
    ensures
        !out,
{
    has_ended(armed, now, slices)
}

/// An erase of a version that the row no longer shows, and does not show again, ends nothing: the time before the erase does
/// not count.
pub fn an_erase_after_it_was_shown_ends_nothing(armed: i64, now: i64, slices: &[Slice]) -> (out: bool)
    requires
        forall|v: int, at: int| 0 <= v < slices@.len() && (#[trigger] slices@[v]).taken is Some && at <= now
            && #[trigger] holds(slices@[v], at) && !covered(slices@, v + 1, at) ==> at < slices@[v].taken->0 && at < now,
    ensures
        !out,
{
    has_ended(armed, now, slices)
}

/// What has ended stays ended: a reader that asks later, with the same slices, never finds the deadline again.
pub fn an_ended_deadline_never_comes_back(armed: i64, now: i64, later: i64, slices: &[Slice]) -> (out: bool)
    requires
        now <= later,
        ended(armed as int, now as int, slices@),
        // An erase above `now` can only be known where a restore went back to `now`, and that asks at once.
        forall|v: int| 0 <= v < slices@.len() ==> ((#[trigger] slices@[v]).taken matches Some(taken) ==> taken <= now),
    ensures
        out,
{
    proof {
        let at = choose|at: int| armed <= at <= now && #[trigger] shows_erased(slices@, at, now as int);
        let v = choose|v: int| erased_at(slices@, v, at, now as int);
        assert(erased_at(slices@, v, at, later as int));
        assert(shows_erased(slices@, at, later as int));
    }
    has_ended(armed, later, slices)
}

/// `kept` shows an erased version at the same instants after `asked` as `slices` does.
pub open spec fn same_since(slices: Seq<Slice>, kept: Seq<Slice>, asked: int, now: int) -> bool {
    forall|at: int| asked <= at <= now ==> (#[trigger] shows_erased(slices, at, now) <==> shows_erased(kept, at, now))
}

/// A record that asks before its own change, and writes the end down where there is one, lets the older slices go: a reader
/// that has only what the row shows from `asked` on gives the same answer for a deadline that was still live then.
pub fn a_slice_may_go_after_a_record_asked(
    armed: i64, asked: i64, now: i64, Ghost(slices): Ghost<Seq<Slice>>, kept: &[Slice],
) -> (out: bool)
    requires
        armed <= asked <= now,
        !(exists|at: int| armed <= at <= asked && #[trigger] shows_erased(slices, at, now as int)),
        same_since(slices, kept@, asked as int, now as int),
    ensures
        out == ended(armed as int, now as int, slices),
{
    let out = has_ended(asked, now, kept);
    proof {
        if out {
            let at = choose|at: int| asked <= at <= now && #[trigger] shows_erased(kept@, at, now as int);
            assert(shows_erased(slices, at, now as int));
        }
        if ended(armed as int, now as int, slices) {
            let at = choose|at: int| armed <= at <= now && #[trigger] shows_erased(slices, at, now as int);
            assert(asked < at);
            assert(shows_erased(kept@, at, now as int));
        }
    }
    out
}

}
