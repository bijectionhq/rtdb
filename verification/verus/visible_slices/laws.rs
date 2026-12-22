//! What a reader shows of one row, over every fold of its versions.

use super::coverage::held;
use super::page_statement::{defined_by, keeps_newest, newest};
use super::standing::{may_stand, recorded, stands, Standing};
use super::start::undecided;
use super::timeline::{shown, Edit, Timeline};
use super::window_step::{self, bounded, closed, crossed, listed};
use vstd::prelude::*;

verus! {

pub open spec fn taken_by(edits: Seq<Edit>, count: int, at: int) -> bool {
    exists|i: int| 0 <= i < count && (#[trigger] edits[i]).defines(at)
}

/// VISIBLE-SLICES-1: folding a row's versions newest first shows each instant from the newest version that defines it,
/// and from no other. Nothing is missing, stale or extra.
fn a_row_shows_its_timeline(edits: Vec<Edit>) -> (out: Vec<Vec<(i64, i64)>>)
    ensures
        out@.len() == edits@.len(),
        forall|i: int, at: int| 0 <= i < edits@.len() ==> #[trigger] held(out@[i]@, at) == shown(edits@, i, at),
{
    let mut timeline = Timeline::new();
    let mut out: Vec<Vec<(i64, i64)>> = Vec::new();
    let mut i = 0;
    while i < edits.len()
        invariant
            i <= edits@.len(),
            out@.len() == i,
            timeline.wf(),
            forall|at: int| #[trigger] timeline.taken(at) == taken_by(edits@, i as int, at),
            forall|j: int, at: int| 0 <= j < i ==> #[trigger] held(out@[j]@, at) == shown(edits@, j, at),
        decreases edits@.len() - i,
    {
        let ghost before = timeline;
        let ghost earlier = out@;
        let edit = Edit { lo: edits[i].lo, hi: edits[i].hi, shows: edits[i].shows, erases: edits[i].erases };
        let slices = timeline.take(edit);
        proof {
            assert(edit == edits@[i as int]);
            assert forall|at: int| #[trigger] held(slices@, at) == shown(edits@, i as int, at) by {
                assert(before.taken(at) == taken_by(edits@, i as int, at));
            }
            assert forall|at: int| #[trigger] timeline.taken(at) == taken_by(edits@, i + 1, at) by {
                assert(before.taken(at) == taken_by(edits@, i as int, at));
                if taken_by(edits@, i as int, at) {
                    let j = choose|j: int| 0 <= j < i && (#[trigger] edits@[j]).defines(at);
                    assert(edits@[j].defines(at));
                }
                if edit.defines(at) { assert(edits@[i as int].defines(at)); }
            }
        }
        out.push(slices);
        proof {
            assert forall|j: int, at: int| 0 <= j < i + 1 implies #[trigger] held(out@[j]@, at) == shown(edits@, j, at) by {
                if j < i {
                    assert(out@[j] == earlier[j]);
                    assert(held(earlier[j]@, at) == shown(edits@, j, at));
                } else {
                    assert(out@[j] == slices);
                }
            }
        }
        i += 1;
    }
    out
}

/// VISIBLE-SLICES-2: once the versions taken define the whole window, no older version shows any of it, so a read that
/// stops there answers as one that takes them all (`RTDB.Read.VisibleWindow.stop_sound`).
proof fn a_settled_window_needs_no_older_version(edits: Seq<Edit>, count: int, from: int, to: int)
    requires
        0 <= count <= edits.len(),
        forall|at: int| from <= at < to ==> #[trigger] taken_by(edits, count, at),
    ensures
        forall|i: int, at: int| count <= i < edits.len() && from <= at < to ==> !#[trigger] shown(edits, i, at),
{
    assert forall|i: int, at: int| count <= i < edits.len() && from <= at < to implies !#[trigger] shown(edits, i, at) by {
        assert(taken_by(edits, count, at));
        let newer = choose|j: int| 0 <= j < count && (#[trigger] edits[j]).defines(at);
        assert(edits[newer].defines(at));
    }
}

/// VISIBLE-SLICES-3: one version shows an instant.
proof fn one_version_shows_an_instant(edits: Seq<Edit>, i: int, j: int, at: int)
    requires shown(edits, i, at), shown(edits, j, at),
    ensures i == j,
{
    if i < j { assert(!edits[i].defines(at)); }
    if j < i { assert(!edits[j].defines(at)); }
}

/// VISIBLE-SLICES-4: a run the second look leaves closed holds no version that stands at the cut in any instant between
/// the start found so far and the window, so none that could move the start.
fn a_closed_run_moves_no_start(
    from: i64, window: i64, ended: Option<i64>, cut: i64, least_from: i64, recency: i64, cap: Option<i64>,
) -> (reads: bool)
    requires
        from < window,
        ended matches Some(end) ==> from <= end <= window,
    ensures
        !reads ==> forall|version: Standing, at: i64|
            recorded(version, least_from, recency) && (match ended { Some(end) => end, None => from }) <= at < window
                ==> !#[trigger] stands(version, at, cut, cap),
{
    match undecided(from, window, ended) {
        None => false,
        Some(start) => {
            let floor = if start < cut { start } else { cut };
            may_stand(least_from, recency, floor, cut, cap)
        }
    }
}

pub open spec fn admitted_by(versions: Seq<(i64, i64, bool, u64)>, cut: u64, count: int, at: int) -> bool {
    exists|i: int| 0 <= i < count && (#[trigger] versions[i]).3 <= cut && defined_by(versions[i], at)
}

/// VISIBLE-SLICES-5: a read that takes a key's versions newest first, passes over those above its cut and stops once the
/// window is settled keeps the newest version of every instant of the window, as a page says it.
fn a_settled_read_keeps_the_newest(versions: &[(i64, i64, bool, u64)], cut: u64, from: i64, to: i64) -> (count: usize)
    ensures
        count <= versions@.len(),
        keeps_newest(versions@, cut, |i: int| i < count, from as int, to as int),
{
    let mut timeline = Timeline::new();
    let mut count: usize = 0;
    let mut settled = timeline.settled(from, to);
    while !settled && count < versions.len()
        invariant
            count <= versions@.len(),
            timeline.wf(),
            forall|at: int| #[trigger] timeline.taken(at) == admitted_by(versions@, cut, count as int, at),
            settled ==> forall|at: int| from <= at < to ==> #[trigger] timeline.taken(at),
        decreases versions@.len() - count,
    {
        let version = versions[count];
        let ghost before = timeline;
        if version.3 <= cut {
            let _ = timeline.take(Edit { lo: version.0, hi: version.1, shows: false, erases: version.2 });
        }
        proof {
            assert(version == versions@[count as int]);
            assert forall|at: int| #[trigger] timeline.taken(at) == admitted_by(versions@, cut, count + 1, at) by {
                assert(before.taken(at) == admitted_by(versions@, cut, count as int, at));
                if admitted_by(versions@, cut, count as int, at) {
                    let i = choose|i: int| 0 <= i < count && (#[trigger] versions@[i]).3 <= cut && defined_by(versions@[i], at);
                    assert(versions@[i].3 <= cut && defined_by(versions@[i], at));
                }
                if version.3 <= cut && defined_by(version, at) {
                    assert(versions@[count as int].3 <= cut && defined_by(versions@[count as int], at));
                }
            }
        }
        settled = timeline.settled(from, to);
        count += 1;
    }
    proof {
        assert forall|index: int, at: int| from <= at && at < to && #[trigger] newest(versions@, cut, index, at)
            implies index < count by {
            if index >= count {
                assert(timeline.taken(at));
                assert(admitted_by(versions@, cut, count as int, at));
                let i = choose|i: int| 0 <= i < count && (#[trigger] versions@[i]).3 <= cut && defined_by(versions@[i], at);
                assert(!defined_by(versions@[i], at));
            }
        }
    }
    count
}

/// VISIBLE-SLICES-6: the closure of a window decides every slice the window shows, with its whole extent, whatever the
/// versions left out hold. `window_closure` takes these steps over an index that answers as `latest_end` and
/// `earliest_start` do.
fn a_closure_decides_the_window(history: &[(i64, i64)], from: i64, to: i64) -> (out: Vec<usize>)
    requires from < to,
    ensures closed(history@, out@, from as int, to as int),
{
    let found = window_step::meeting(history, from, to);
    let (before, after) = window_step::edges(&found, from, to);
    let ghost sides = (before, after);
    let start = match before {
        Some(edge) => window_step::latest_end(history, edge.position, edge.from, edge.to),
        None => None,
    };
    let end = match after {
        Some(edge) => window_step::earliest_start(history, edge.position, edge.from, edge.to),
        None => None,
    };
    proof {
        assert(listed(found@, history@, from as int, to as int));
        assert(crossed(history@, sides.0, sides.1, from as int, to as int));
        assert(bounded(history@, start, end, from as int, to as int));
    }
    window_step::kept(&found, start, end, from, to)
}

/// VISIBLE-SLICES-7: so the versions of a closure read are the newest of every instant of the window, as a page says it.
/// `spans` are the valid times the reader gives them (`by_valid`): an erase holds every instant.
proof fn a_closure_keeps_the_newest(
    versions: Seq<(i64, i64, bool, u64)>, spans: Seq<(i64, i64)>, cut: u64, kept: Seq<usize>, from: i64, to: i64,
)
    requires
        spans.len() == versions.len(), versions.len() <= usize::MAX,
        forall|i: int| 0 <= i < versions.len() ==> (#[trigger] versions[i]).3 <= cut
            && spans[i] == (if versions[i].2 { (i64::MIN, i64::MAX) } else { (versions[i].0, versions[i].1) }),
        closed(spans, kept, from as int, to as int),
    ensures keeps_newest(versions, cut, |i: int| kept.contains(i as usize), from as int, to as int),
{
    assert forall|index: int, at: int| from <= at && at < to && #[trigger] newest(versions, cut, index, at)
        implies kept.contains(index as usize) by {
        assert(versions[index].3 <= cut);
        assert forall|newer: int| 0 <= newer < index implies !window_step::holds(#[trigger] spans[newer], at) by {
            assert(versions[newer].3 <= cut);
        }
        assert(window_step::newest(spans, (index as usize) as int, at));
    }
}

/// The versions after an erase of those `erased` names. Each keeps its slice and shows nothing there.
pub open spec fn masked(edits: Seq<Edit>, erased: spec_fn(int) -> bool) -> Seq<Edit> {
    Seq::new(edits.len(), |i: int| Edit { shows: edits[i].shows && !erased(i), ..edits[i] })
}

/// VISIBLE-SLICES-8: an erase refunds each slice of a version it names that is visible before it, and that slice alone
/// stops being visible. Nothing older shows through, and a second erase of the version finds no slice of it
/// (`RTDB.Erase.SliceRefund`).
proof fn an_erase_ends_exactly_the_slices_it_refunds(edits: Seq<Edit>, erased: spec_fn(int) -> bool)
    ensures
        forall|i: int, at: int| #[trigger] shown(masked(edits, erased), i, at) == (shown(edits, i, at) && !erased(i)),
{
    let after = masked(edits, erased);
    assert forall|i: int, at: int| #[trigger] shown(after, i, at) == (shown(edits, i, at) && !erased(i)) by {
        assert forall|j: int| 0 <= j < edits.len() implies (#[trigger] after[j]).defines(at) == edits[j].defines(at) by {}
        if shown(after, i, at) {
            assert forall|newer: int| 0 <= newer < i implies !(#[trigger] edits[newer]).defines(at) by {
                assert(!after[newer].defines(at));
            }
        }
        if shown(edits, i, at) {
            assert forall|newer: int| 0 <= newer < i implies !(#[trigger] after[newer]).defines(at) by {
                assert(!edits[newer].defines(at));
            }
        }
    }
}

}
