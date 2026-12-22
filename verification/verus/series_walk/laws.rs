use crate::step::{leads, within};
use vstd::prelude::*;

verus! {

// lean-link: series_walk
pub type Window = Option<(i64, i64)>;

/// The nearest start of `present` in the window, or none.
// lean-link: series_walk = RTDB.Read.SeriesInstant.nearestIn
pub open spec fn nearest(present: spec_fn(i64) -> bool, window: Window, reverse: bool, found: Option<i64>) -> bool {
    match found {
        Some(at) => within(window, at) && present(at)
            && forall|other: i64| #[trigger] present(other) && within(window, other) && other != at ==> leads(reverse, at, other),
        None => forall|other: i64| #[trigger] present(other) ==> !within(window, other),
    }
}

// LAW SERIES-WALK-1. The candidate is the nearest start of both sources. The committed timeline is sought only in the gap
// before the staged start, and `committed` holds no start an edit masks.
pub proof fn the_candidate_is_the_nearest_of_both(
    staged: spec_fn(i64) -> bool, committed: spec_fn(i64) -> bool, both: spec_fn(i64) -> bool, window: (i64, i64), reverse: bool,
    first: Option<i64>, gap: Window, found: Option<i64>,
)
    requires
        window.0 <= window.1,
        forall|at: i64| #[trigger] both(at) == (staged(at) || committed(at)),
        nearest(staged, Some(window), reverse, first),
        forall|at: i64| #[trigger] within(gap, at)
            == (window.0 <= at <= window.1 && (first matches Some(taken) ==> leads(reverse, at, taken))),
        nearest(committed, gap, reverse, found),
    ensures
        nearest(both, Some(window), reverse, if found is Some { found } else { first }),
{
    let taken = if found is Some { found } else { first };
    if taken is Some {
        let at = taken->Some_0;
        if found is Some { assert(within(gap, at)); }
        assert(within(Some(window), at) && both(at));
        assert forall|other: i64| #[trigger] both(other) && within(Some(window), other) && other != at implies leads(reverse, at, other) by {
            if staged(other) {
                if first is Some && first->Some_0 != other { assert(leads(reverse, first->Some_0, other)); }
            } else {
                assert(committed(other));
                assert(within(gap, other) == (first matches Some(start) ==> leads(reverse, other, start)));
            }
        }
    } else {
        assert forall|other: i64| #[trigger] both(other) implies !within(Some(window), other) by {
            if committed(other) && within(Some(window), other) { assert(within(gap, other)); }
        }
    }
}

/// Between two steps: each start of the probe was taken or is still ahead, and all that is ahead comes after what was taken.
pub open spec fn walked(
    present: spec_fn(i64) -> bool, probe: Window, reverse: bool, taken: Set<i64>, ahead: Window,
) -> bool {
    &&& forall|at: i64| #[trigger] within(ahead, at) ==> within(probe, at)
    &&& forall|at: i64| #[trigger] present(at) && within(probe, at) ==> taken.contains(at) || within(ahead, at)
    &&& forall|at: i64| #[trigger] taken.contains(at) ==> present(at) && within(probe, at)
    &&& forall|at: i64, later: i64| #[trigger] taken.contains(at) && #[trigger] within(ahead, later) ==> leads(reverse, at, later)
}

// LAW SERIES-WALK-2. A step loses no start and takes none twice.
pub proof fn a_step_keeps_every_start(
    present: spec_fn(i64) -> bool, probe: Window, reverse: bool, taken: Set<i64>, ahead: Window, at: i64, rest: Window,
)
    requires
        walked(present, probe, reverse, taken, ahead),
        nearest(present, ahead, reverse, Some(at)),
        forall|later: i64| #[trigger] within(rest, later) == (within(ahead, later) && leads(reverse, at, later)),
    ensures
        !taken.contains(at),
        walked(present, probe, reverse, taken.insert(at), rest),
{
    assert(within(ahead, at) && present(at));
    if taken.contains(at) { assert(leads(reverse, at, at)); }
    let next = taken.insert(at);
    assert forall|start: i64| #[trigger] present(start) && within(probe, start) implies next.contains(start) || within(rest, start) by {
        if !taken.contains(start) && start != at {
            assert(within(ahead, start));
            assert(within(rest, start));
        }
    }
    assert forall|start: i64, later: i64| #[trigger] next.contains(start) && #[trigger] within(rest, later)
        implies leads(reverse, start, later) by {
        assert(within(ahead, later));
        if start != at { assert(taken.contains(start)); }
    }
    assert forall|start: i64| #[trigger] next.contains(start) implies present(start) && within(probe, start) by {
        if start != at { assert(taken.contains(start)); }
    }
}

// LAW SERIES-WALK-3. A walk with no start ahead took every start of its probe.
pub proof fn a_finished_walk_took_every_start(
    present: spec_fn(i64) -> bool, probe: Window, reverse: bool, taken: Set<i64>, ahead: Window, at: i64,
)
    requires
        walked(present, probe, reverse, taken, ahead), nearest(present, ahead, reverse, None),
        present(at), within(probe, at),
    ensures taken.contains(at),
{}

}
