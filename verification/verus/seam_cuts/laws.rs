use crate::Pos;
use crate::float::{ieee, in_order, one_is_at_most, ordered_are_numbers};
use crate::seam::{Ends, cut_at, from_start, joined_on, north_step, off_seam, on_seam_of, south_step};
use vstd::prelude::*;

verus! {

/// The step from position `i` to the next one passes the latitude.
pub open spec fn passes(run: Seq<Pos>, i: int, y: f64) -> bool {
    ||| run[i]@[1].ieee_le(y) && y.ieee_le(run[i + 1]@[1])
    ||| run[i + 1]@[1].ieee_le(y) && y.ieee_le(run[i]@[1])
}

/// A way that only goes north passes every latitude between its ends.
proof fn northward_passes_all(run: Seq<Pos>, from: int, to: int, y: f64)
    requires
        0 <= from < to < run.len(), forall|i: int| from <= i < to ==> #[trigger] north_step(run, i),
        run[from]@[1].ieee_le(y), y.ieee_le(run[to]@[1]),
    ensures exists|i: int| from <= i < to && #[trigger] passes(run, i, y),
    decreases to - from,
{
    assert(north_step(run, from));
    if to == from + 1 {
        assert(passes(run, from, y));
    } else {
        ordered_are_numbers(run[from]@[1], run[from + 1]@[1]);
        ordered_are_numbers(run[from]@[1], y);
        one_is_at_most(y, run[from + 1]@[1]);
        if y.ieee_le(run[from + 1]@[1]) {
            assert(passes(run, from, y));
        } else {
            northward_passes_all(run, from + 1, to, y);
        }
    }
}

/// A way that only goes south passes every latitude between its ends.
proof fn southward_passes_all(run: Seq<Pos>, from: int, to: int, y: f64)
    requires
        0 <= from < to < run.len(), forall|i: int| from <= i < to ==> #[trigger] south_step(run, i),
        y.ieee_le(run[from]@[1]), run[to]@[1].ieee_le(y),
    ensures exists|i: int| from <= i < to && #[trigger] passes(run, i, y),
    decreases to - from,
{
    assert(south_step(run, from));
    if to == from + 1 {
        assert(passes(run, from, y));
    } else {
        ordered_are_numbers(run[from + 1]@[1], run[from]@[1]);
        ordered_are_numbers(y, run[from]@[1]);
        one_is_at_most(run[from + 1]@[1], y);
        if run[from + 1]@[1].ieee_le(y) {
            assert(passes(run, from, y));
        } else {
            southward_passes_all(run, from + 1, to, y);
        }
    }
}

/// What a cut covers on its way out it covers again on its way back, so it bounds nothing: every latitude between its start
/// and its turn is passed by both legs.
proof fn a_cut_runs_back_over_itself(e: Ends, run: Seq<Pos>, turn: int, y: f64)
    requires
        cut_at(e, run, turn),
        run[0]@[1].ieee_le(y) && y.ieee_le(run[turn - 1]@[1]) || run[turn - 1]@[1].ieee_le(y) && y.ieee_le(run[0]@[1]),
    ensures
        exists|i: int| 0 <= i < turn - 1 && #[trigger] passes(run, i, y),
        exists|i: int| turn - 1 <= i < run.len() - 1 && #[trigger] passes(run, i, y),
{
    let last = run.len() - 1;
    let (start, end) = (run[0]@[1], run[turn - 1]@[1]);
    ordered_are_numbers(start, run.last()@[1]);
    if start.ieee_le(end) {
        if !(start.ieee_le(y) && y.ieee_le(end)) {
            in_order(end, y, start);
        }
        assert forall|i: int| 0 <= i < turn - 1 implies #[trigger] north_step(run, i) by {}
        assert forall|i: int| turn - 1 <= i < last implies #[trigger] south_step(run, i) by {}
        in_order(run.last()@[1], start, y);
        northward_passes_all(run, 0, turn - 1, y);
        southward_passes_all(run, turn - 1, last, y);
    } else {
        if !(end.ieee_le(y) && y.ieee_le(start)) {
            in_order(start, y, end);
        }
        assert forall|i: int| 0 <= i < turn - 1 implies #[trigger] south_step(run, i) by {}
        assert forall|i: int| turn - 1 <= i < last implies #[trigger] north_step(run, i) by {}
        in_order(y, start, run.last()@[1]);
        southward_passes_all(run, 0, turn - 1, y);
        northward_passes_all(run, turn - 1, last, y);
    }
}

proof fn a_position_off_the_seam_stays(e: Ends, positions: Seq<Pos>, i: int)
    requires 0 <= i < positions.len(), !on_seam_of(e, positions[i]),
    ensures off_seam(e, positions).contains(positions[i]),
    decreases positions.len(),
{
    reveal(off_seam);
    let before = off_seam(e, positions.drop_last());
    if i == positions.len() - 1 {
        assert(before.push(positions[i])[before.len() as int] == positions[i]);
    } else {
        assert(positions.drop_last()[i] == positions[i]);
        a_position_off_the_seam_stays(e, positions.drop_last(), i);
        let k = choose|k: int| 0 <= k < before.len() && before[k] == positions[i];
        if !on_seam_of(e, positions.last()) {
            assert(before.push(positions.last())[k] == positions[i]);
        }
    }
}

proof fn what_is_off_the_seam_was_there(e: Ends, positions: Seq<Pos>, p: Pos)
    requires off_seam(e, positions).contains(p),
    ensures positions.contains(p),
    decreases positions.len(),
{
    reveal(off_seam);
    if positions.len() > 0 {
        let before = off_seam(e, positions.drop_last());
        let k = choose|k: int| 0 <= k < off_seam(e, positions).len() && off_seam(e, positions)[k] == p;
        if k < before.len() {
            assert(before[k] == p);
            what_is_off_the_seam_was_there(e, positions.drop_last(), p);
            let i = choose|i: int| 0 <= i < positions.drop_last().len() && positions.drop_last()[i] == p;
            assert(positions[i] == p);
        } else {
            assert(positions[positions.len() - 1] == p);
        }
    }
}

/// A ring that is read without its cuts still has every position off the antimeridian.
fn no_position_is_lost(ring: &[Pos], i: usize)
    requires ieee(), i < ring@.len() - 1,
{
    let ends = Ends::new();
    let off = !ends.seam(ring[i]);
    let out = ends.uncut(ring);
    proof {
        if out is Some {
            let kept = out->0;
            if off {
                let start = choose|start: int| #[trigger] joined_on(ends, ring@, start, kept@);
                let open = from_start(ring@, start);
                let place = if i >= start { i - start } else { i + (ring@.len() - 1 - start) };
                assert(open[place] == ring@[i as int]);
                a_position_off_the_seam_stays(ends, open, place);
                what_is_off_the_seam_was_there(ends, kept@.drop_last(), ring@[i as int]);
                let k = choose|k: int| 0 <= k < kept@.drop_last().len() && kept@.drop_last()[k] == ring@[i as int];
                assert(kept@[k] == ring@[i as int]);
            }
        }
    }
    assert(out matches Some(kept) ==> off ==> kept@.contains(ring@[i as int]));
}

}
