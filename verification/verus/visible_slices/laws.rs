//! What a reader shows of one row, over every fold of its versions.

use super::coverage::held;
use super::page_statement::{defined_by, keeps_newest, newest};
use super::standing::{may_stand, recorded, stands, Standing};
use super::start::undecided;
use super::timeline::{shown, Edit, Timeline};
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

}
