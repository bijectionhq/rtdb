//! What a timeline counts at each valid time after a write: the written version within the write, and what it counted before
//! everywhere else.

use crate::overwrite::{edges, window, Edges};
use crate::restated::{counts, restates, rises};
use vstd::prelude::*;

verus! {

/// The version that starts to count at an instant, if one does. An erased key counts a version of its own.
pub(crate) type Changes<V> = spec_fn(int) -> Option<V>;

/// No version starts to count after `from` up to `to`.
pub(crate) open spec fn quiet<V>(changes: Changes<V>, from: int, to: int) -> bool {
    forall|j: int| from < j <= to ==> #[trigger] changes(j) is None
}

/// The timeline counts `v` at `t`: the version of the last change up to `t`, or the current one without such a change.
pub(crate) open spec fn reads<V>(current: V, changes: Changes<V>, t: int, v: V) -> bool {
    ||| exists|k: int| k <= t && #[trigger] changes(k) == Some(v) && quiet(changes, k, t)
    ||| v == current && forall|k: int| k <= t ==> #[trigger] changes(k) is None
}

/// The changes after a write of `size` in `[lower, upper)`, where `after` counted at `upper`.
pub(crate) open spec fn written<V>(changes: Changes<V>, lower: int, upper: int, edges: Edges, size: V, after: V) -> Changes<V> {
    |k: int| if k == upper && edges.resumes { Some(after) }
        else if k == lower && edges.starts { Some(size) }
        else if lower <= k <= upper { None }
        else { changes(k) }
}

proof fn one_version_counts<V>(current: V, changes: Changes<V>, t: int, a: V, b: V)
    requires reads(current, changes, t, a), reads(current, changes, t, b),
    ensures a == b,
{
    if exists|k: int| k <= t && #[trigger] changes(k) == Some(a) && quiet(changes, k, t) {
        let k = choose|k: int| k <= t && #[trigger] changes(k) == Some(a) && quiet(changes, k, t);
        assert(changes(k) is Some);
        let j = choose|j: int| j <= t && #[trigger] changes(j) == Some(b) && quiet(changes, j, t);
        assert(changes(j) == Some(b));
        if j < k { assert(changes(k) is None); }
        if k < j { assert(changes(j) is None); }
    }
}

/// What counts at `t` also counts at each later instant up to the next change.
proof fn a_quiet_time_goes_on<V>(current: V, changes: Changes<V>, t: int, later: int, v: V)
    requires t <= later, quiet(changes, t, later), reads(current, changes, t, v),
    ensures reads(current, changes, later, v),
{
    if exists|k: int| k <= t && #[trigger] changes(k) == Some(v) && quiet(changes, k, t) {
        let k = choose|k: int| k <= t && #[trigger] changes(k) == Some(v) && quiet(changes, k, t);
        assert forall|j: int| k < j <= later implies #[trigger] changes(j) is None by {
            if j <= t { assert(quiet(changes, k, t)); } else { assert(quiet(changes, t, later)); }
        }
        assert(changes(k) == Some(v) && quiet(changes, k, later));
    } else {
        assert forall|k: int| k <= later implies #[trigger] changes(k) is None by {
            if k > t { assert(quiet(changes, t, later)); }
        }
    }
}

/// And what counts at the later one counted at `t` already.
proof fn a_quiet_time_came_from<V>(current: V, changes: Changes<V>, t: int, later: int, v: V)
    requires t <= later, quiet(changes, t, later), reads(current, changes, later, v),
    ensures reads(current, changes, t, v),
{
    if exists|k: int| k <= later && #[trigger] changes(k) == Some(v) && quiet(changes, k, later) {
        let k = choose|k: int| k <= later && #[trigger] changes(k) == Some(v) && quiet(changes, k, later);
        assert(changes(k) is Some);
        assert(k <= t);
        assert forall|j: int| k < j <= t implies #[trigger] changes(j) is None by { assert(quiet(changes, k, later)); }
        assert(changes(k) == Some(v) && quiet(changes, k, t));
    }
}

/// Two timelines with the same changes up to `t` count the same version there.
proof fn only_what_came_counts<V>(current: V, changes: Changes<V>, other: Changes<V>, t: int, v: V)
    requires reads(current, changes, t, v), forall|k: int| k <= t ==> #[trigger] other(k) == changes(k),
    ensures reads(current, other, t, v),
{
    if exists|k: int| k <= t && #[trigger] changes(k) == Some(v) && quiet(changes, k, t) {
        let k = choose|k: int| k <= t && #[trigger] changes(k) == Some(v) && quiet(changes, k, t);
        assert forall|j: int| k < j <= t implies #[trigger] other(j) is None by { assert(changes(j) is None); }
        assert(other(k) == Some(v) && quiet(other, k, t));
    } else {
        assert forall|k: int| k <= t implies #[trigger] other(k) is None by { assert(changes(k) is None); }
    }
}

/// One instant `t` of TIMELINE-OVERWRITE-1.
proof fn a_write_at_one_instant<V>(
    current: V, changes: Changes<V>, time: int, lower: int, upper: int, before: V, after: V, size: V, e: Edges, t: int, old: V,
)
    requires
        time <= lower < upper <= i64::MAX, time <= t < i64::MAX,
        forall|k: int| k <= time ==> #[trigger] changes(k) is None,
        time < lower ==> reads(current, changes, lower - 1, before),
        upper < i64::MAX ==> reads(current, changes, upper, after),
        e.now == (lower == time), e.starts == (lower != time && before != size), e.resumes == (upper != i64::MAX && after != size),
        reads(current, changes, t, old),
    ensures
        reads(if e.now { size } else { current }, written(changes, lower, upper, e, size, after), t,
            if lower <= t < upper { size } else { old }),
{
    let now = if e.now { size } else { current };
    let new = written(changes, lower, upper, e, size, after);
    if t < lower {
        only_what_came_counts(current, changes, new, t, old);
    } else if t >= upper && !quiet(changes, upper, t) {
        // A change after the write decides, as it did before.
        let j = choose|j: int| upper < j <= t && !(#[trigger] changes(j) is None);
        if !(exists|k: int| k <= t && #[trigger] changes(k) == Some(old) && quiet(changes, k, t)) { assert(changes(j) is None); }
        let k = choose|k: int| k <= t && #[trigger] changes(k) == Some(old) && quiet(changes, k, t);
        if k < j { assert(changes(j) is None); }
        assert(new(k) == Some(old));
        assert forall|i: int| k < i <= t implies #[trigger] new(i) is None by { assert(changes(i) is None); }
        assert(quiet(new, k, t));
    } else {
        if t >= upper {
            a_quiet_time_came_from(current, changes, upper, t, old);
            one_version_counts(current, changes, upper, old, after);
        }
        if t >= upper && e.resumes {
            assert(new(upper) == Some(after));
            assert forall|i: int| upper < i <= t implies #[trigger] new(i) is None by { assert(changes(i) is None); }
            assert(quiet(new, upper, t));
        } else {
            // Nothing starts to count after the start of the write, so the written version counts.
            assert forall|i: int| lower < i <= t implies #[trigger] new(i) is None by {
                if i > upper { assert(changes(i) is None); }
            }
            if e.now {
                assert forall|k: int| k <= t implies #[trigger] new(k) is None by {
                    if k < lower { assert(changes(k) is None); }
                }
            } else if e.starts {
                assert(new(lower) == Some(size) && quiet(new, lower, t));
            } else {
                only_what_came_counts(current, changes, new, lower - 1, size);
                assert forall|i: int| lower - 1 < i <= t implies #[trigger] new(i) is None by {
                    if i == lower { assert(new(lower) is None); }
                }
                a_quiet_time_goes_on(now, new, lower - 1, t, size);
            }
        }
    }
}

/// TIMELINE-OVERWRITE-1: a write of `size` valid in `[from, to)`, on a timeline that stands at `time`, is what counts at each
/// instant of its valid time from now on. At every other instant the timeline counts what it did. `before` counts just
/// before the write and `after` at its end, as the timeline is read before it changes.
fn a_write_counts_exactly_in_its_valid_time<V>(
    time: i64, from: i64, to: i64, differs_before: bool, differs_after: bool,
    current: Ghost<V>, changes: Ghost<Changes<V>>, before: Ghost<V>, after: Ghost<V>, size: Ghost<V>,
) -> (out: Option<((i64, i64), Edges)>)
    requires
        time < i64::MAX,
        forall|k: int| k <= time ==> #[trigger] changes@(k) is None,
        differs_before == (before@ != size@), differs_after == (after@ != size@),
        time < from && from < to ==> reads(current@, changes@, from - 1, before@),
        time < to && from < to && to < i64::MAX ==> reads(current@, changes@, to as int, after@),
    ensures
        match out {
            None => to <= time || to <= from,
            Some((held, e)) => forall|t: int, old: V| time <= t < i64::MAX && #[trigger] reads(current@, changes@, t, old)
                ==> reads(if e.now { size@ } else { current@ },
                    written(changes@, held.0 as int, held.1 as int, e, size@, after@), t,
                    if from <= t < to { size@ } else { old }),
        },
{
    let Some((lower, upper)) = window(time, from, to) else { return None; };
    let e = edges(time, lower, upper, differs_before, differs_after);
    proof {
        assert forall|t: int, old: V| time <= t < i64::MAX && #[trigger] reads(current@, changes@, t, old)
            implies reads(if e.now { size@ } else { current@ },
                written(changes@, lower as int, upper as int, e, size@, after@), t,
                if from <= t < to { size@ } else { old }) by {
            a_write_at_one_instant(current@, changes@, time as int, lower as int, upper as int, before@, after@, size@, e, t, old);
        }
    }
    Some(((lower, upper), e))
}

/// TIMELINE-OVERWRITE-2: a timeline that moves to `time` holds the version that counts there and the later changes. It counts
/// the same at each instant from there on.
proof fn time_that_passes_changes_nothing<V>(current: V, changes: Changes<V>, time: int, held: V, t: int, v: V)
    requires time <= t, reads(current, changes, time, held), reads(current, changes, t, v),
    ensures reads(held, |k: int| if k <= time { None } else { changes(k) }, t, v),
{
    let new: Changes<V> = |k: int| if k <= time { None } else { changes(k) };
    if quiet(changes, time, t) {
        a_quiet_time_came_from(current, changes, time, t, v);
        one_version_counts(current, changes, time, v, held);
        assert forall|k: int| k <= t implies #[trigger] new(k) is None by { if k > time { assert(changes(k) is None); } }
    } else {
        let j = choose|j: int| time < j <= t && !(#[trigger] changes(j) is None);
        if !(exists|k: int| k <= t && #[trigger] changes(k) == Some(v) && quiet(changes, k, t)) { assert(changes(j) is None); }
        let k = choose|k: int| k <= t && #[trigger] changes(k) == Some(v) && quiet(changes, k, t);
        if k < j { assert(changes(j) is None); }
        assert(new(k) == Some(v));
        assert forall|i: int| k < i <= t implies #[trigger] new(i) is None by { assert(changes(i) is None); }
        assert(quiet(new, k, t));
    }
}

/// No change starts after `from` up to `to`.
pub(crate) open spec fn still<V>(changes: Seq<(i64, V)>, from: int, to: int) -> bool {
    forall|i: int| 0 <= i < changes.len() ==> !(from < (#[trigger] changes[i]).0 <= to)
}

/// TIMELINE-OVERWRITE-4: a timeline that is measured again counts at `at` the version that it did, with the measure of `at`.
/// The measure may change only where a change starts: a recount first enters an edge at the start of each of its segments,
/// and `at` lies in one of them.
proof fn a_recount_measures_every_instant<V>(now: int, current: V, changes: Seq<(i64, V)>, to: spec_fn(int, V) -> V, at: int)
    requires
        now <= at, rises(changes),
        forall|i: int| 0 <= i < changes.len() ==> now < (#[trigger] changes[i]).0,
        forall|start: int, version: V| now <= start <= at && still(changes, start, at) ==> #[trigger] to(start, version) == to(at, version),
    ensures restates(to(now, current), changes, to, at) == to(at, counts(current, changes, at)),
    decreases changes.len(),
{
    reveal(counts);
    reveal(restates);
    if changes.len() == 0 {
        assert(still(changes, now, at));
    } else if changes.last().0 <= at {
        let start = changes.last().0 as int;
        assert(changes[changes.len() - 1] == changes.last());
        assert(still(changes, start, at));
        assert(to(start, changes.last().1) == to(at, changes.last().1));
    } else {
        let before = changes.drop_last();
        assert forall|start: int, version: V| now <= start <= at && still(before, start, at)
            implies #[trigger] to(start, version) == to(at, version) by {
            assert forall|i: int| 0 <= i < changes.len() implies !(start < (#[trigger] changes[i]).0 <= at) by {
                if i < before.len() { assert(before[i] == changes[i]); }
            }
            assert(still(changes, start, at));
        }
        a_recount_measures_every_instant(now, current, before, to, at);
    }
}

}
