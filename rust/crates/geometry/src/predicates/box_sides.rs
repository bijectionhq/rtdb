//! The longitudes between the two meridians of a box, on every turn on which an edge can be written.
//!
//! An edge that passes 180 goes on past it, so it is compared with the box a turn on or back too. Each side is moved from the
//! number as it was written: a side that is moved and moved back again may round past itself, and what lies on it is lost.
//! `verification/verus/box_sides` mounts this file.

#![allow(unexpected_cfgs)]

use crate::{boxes::TURN, float::{at_most, greatest, least, lowered, raised}};

#[cfg(verus_keep_ghost)]
use super::places::{in_a_part, in_the_turn, spans};
#[cfg(verus_keep_ghost)]
use crate::float::{ieee, in_order, less, more, number};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The two sides are moved on, or back, by the same turns.
pub open spec fn moved(west: f64, east: f64, by: f64, sides: (f64, f64)) -> bool {
    more(west, by, sides.0) && more(east, by, sides.1) || less(west, by, sides.0) && less(east, by, sides.1)
}

/// The sides of the box on one turn, the eastern one after the western one.
pub open spec fn on_a_turn(west: f64, east: f64, sides: (f64, f64)) -> bool {
    if west.ieee_le(east) {
        sides == (west, east) || moved(west, east, TURN, sides) || moved(west, east, 720.0, sides)
    } else {
        ||| sides.0 == west && more(east, TURN, sides.1)
        ||| less(west, TURN, sides.0) && sides.1 == east
        ||| less(west, 720.0, sides.0) && less(east, TURN, sides.1)
        ||| more(west, TURN, sides.0) && more(east, 720.0, sides.1)
        ||| more(west, 720.0, sides.0) && more(east, 1080.0, sides.1)
    }
}

/// PREMISE on the sides of a box over the date line, from -180 to 180: a turn on, the eastern one is past every longitude as
/// written, and a turn back, the western one is before every one.
pub open spec fn a_turn_passes(west: f64, east: f64) -> bool {
    &&& forall|o: f64, x: f64| #[trigger] more(east, TURN, o) && #[trigger] in_the_turn(x) ==> x.ieee_le(o)
    &&& forall|o: f64, x: f64| #[trigger] less(west, TURN, o) && #[trigger] in_the_turn(x) ==> o.ieee_le(x)
}

/// What the parts of `[from, to]` between the sides are.
pub open spec fn cut(sides: Seq<(f64, f64)>, from: f64, to: f64, parts: Seq<(f64, f64)>) -> bool {
    &&& forall|x: f64| from.ieee_le(x) && x.ieee_le(to) && in_a_part(sides, x) ==> #[trigger] in_a_part(parts, x)
    &&& forall|x: f64| #[trigger] in_a_part(parts, x) ==> from.ieee_le(x) && x.ieee_le(to) && in_a_part(sides, x)
}

}

/// The sides of the box on each turn on which an edge can meet it, from west to east.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), a_turn_passes(west, east),
    ensures
        out@.len() == 5, forall|i: int| 0 <= i < 5 ==> on_a_turn(west, east, #[trigger] out@[i]),
        if west.ieee_le(east) {
            out@[2] == (west, east)
        } else {
            out@[1].1 == east && less(west, TURN, out@[1].0) && out@[2].0 == west && more(east, TURN, out@[2].1)
        },
        forall|x: f64| in_the_turn(x) && spans(west, east, x) ==> #[trigger] in_a_part(out@, x),
))]
fn on_every_turn(west: f64, east: f64) -> [(f64, f64); 5] {
    const TWO: f64 = 720.0;
    if at_most(west, east) {
        let out = [
            (lowered(west, TWO), lowered(east, TWO)), (lowered(west, TURN), lowered(east, TURN)), (west, east),
            (raised(west, TURN), raised(east, TURN)), (raised(west, TWO), raised(east, TWO)),
        ];
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@[2] == (west, east)); }
        return out;
    }
    let out = [
        (lowered(west, TWO), lowered(east, TURN)), (lowered(west, TURN), east), (west, raised(east, TURN)),
        (raised(west, TURN), raised(east, TWO)), (raised(west, TWO), raised(east, 1080.0)),
    ];
    #[cfg(verus_keep_ghost)]
    proof! {
        let (back, on) = (out@[1], out@[2]);
        assert(less(west, TURN, back.0) && back.1 == east && on.0 == west && more(east, TURN, on.1));
        assert forall|x: f64| in_the_turn(x) && spans(west, east, x) implies #[trigger] in_a_part(out@, x) by {
            if west.ieee_le(x) { assert(x.ieee_le(on.1)); } else { assert(back.0.ieee_le(x)); }
        }
    }
    out
}

/// The parts of `[from, to]`, an unwrapped interval of longitudes, between the meridians of the box.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), a_turn_passes(west, east), number(from), number(to),
    ensures
        forall|x: f64| in_the_turn(x) && spans(west, east, x) && from.ieee_le(x) && x.ieee_le(to) ==> #[trigger] in_a_part(out@, x),
        exists|sides: Seq<(f64, f64)>| #[trigger] cut(sides, from, to, out@) && sides.len() == 5
            && forall|i: int| 0 <= i < 5 ==> on_a_turn(west, east, #[trigger] sides[i]),
))]
pub(super) fn clip(west: f64, east: f64, from: f64, to: f64) -> Vec<(f64, f64)> {
    let sides = on_every_turn(west, east);
    let mut parts: Vec<(f64, f64)> = Vec::with_capacity(1);
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= 5, ieee(), number(from), number(to), cut(sides@.subrange(0, at as int), from, to, parts@),
        decreases 5 - at,
    ))]
    while at < 5 {
        let (west, east) = sides[at];
        let (low, high) = (greatest(from, west), least(to, east));
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = parts@; let ghost seen = sides@.subrange(0, at as int); }
        // A side that is no number holds nothing.
        if at_most(low, high) && at_most(west, low) && at_most(high, east) { parts.push((low, high)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            let all = sides@.subrange(0, at + 1);
            assert(all[at as int] == (west, east));
            assert forall|x: f64| from.ieee_le(x) && x.ieee_le(to) && in_a_part(all, x) implies #[trigger] in_a_part(parts@, x) by {
                let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).0.ieee_le(x) && x.ieee_le(all[i].1);
                if i < at {
                    assert(seen[i] == all[i]);
                    assert(in_a_part(before, x));
                    let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).0.ieee_le(x) && x.ieee_le(before[k].1);
                    assert(parts@[k] == before[k]);
                } else {
                    in_order(low, x, high);
                    in_order(west, x, east);
                    assert(parts@[before.len() as int] == (low, high));
                }
            }
            assert forall|x: f64| #[trigger] in_a_part(parts@, x) implies from.ieee_le(x) && x.ieee_le(to) && in_a_part(all, x) by {
                let k = choose|k: int| 0 <= k < parts@.len() && (#[trigger] parts@[k]).0.ieee_le(x) && x.ieee_le(parts@[k].1);
                if k < before.len() {
                    assert(before[k] == parts@[k]);
                    assert(in_a_part(before, x));
                    let i = choose|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).0.ieee_le(x) && x.ieee_le(seen[i].1);
                    assert(all[i] == seen[i]);
                } else {
                    in_order(from, low, x);
                    in_order(x, high, to);
                    in_order(west, low, x);
                    in_order(x, high, east);
                    assert(all[at as int].0.ieee_le(x) && x.ieee_le(all[at as int].1));
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(sides@.subrange(0, 5) =~= sides@); }
    parts
}

/// Whether all of `[from, to]` lies between the meridians of the box.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), a_turn_passes(west, east),
    ensures
        in_the_turn(from) && in_the_turn(to) && from.ieee_le(to) && spans(west, east, from) && spans(west, east, to)
            && (west.ieee_le(from) || to.ieee_le(east)) ==> out,
        out ==> exists|sides: (f64, f64)| #[trigger] on_a_turn(west, east, sides) && sides.0.ieee_le(from) && to.ieee_le(sides.1),
))]
pub(super) fn keeps(west: f64, east: f64, from: f64, to: f64) -> bool {
    let sides = on_every_turn(west, east);
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 5, ieee(),
            forall|i: int| 0 <= i < 5 ==> on_a_turn(west, east, #[trigger] sides@[i]),
            forall|i: int| 0 <= i < at ==> !((#[trigger] sides@[i]).0.ieee_le(from) && to.ieee_le(sides@[i].1)),
        decreases 5 - at,
    ))]
    while at < 5 {
        if at_most(sides[at].0, from) && at_most(to, sides[at].1) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(on_a_turn(west, east, sides@[at as int])); }
            return true;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(!(sides@[1].0.ieee_le(from) && to.ieee_le(sides@[1].1)));
        assert(!(sides@[2].0.ieee_le(from) && to.ieee_le(sides@[2].1)));
    }
    false
}
