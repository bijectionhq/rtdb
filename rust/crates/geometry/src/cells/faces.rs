//! Which of the six cube faces a direction belongs to. A row is stored under the face that this names.
//!
//! `verification/verus/cell_faces` mounts this file.

#![allow(unexpected_cfgs)]

use crate::float::{at_most, lowered};

#[cfg(verus_keep_ghost)]
use crate::float::{ieee, in_order, less, number, one_is_at_most};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn above(x: f64, y: f64) -> bool { y.ieee_le(x) && !x.ieee_le(y) }

/// `m` is `x` without its sign.
pub open spec fn magnitude(x: f64, m: f64) -> bool { if above(0.0f64, x) { less(0.0f64, x, m) } else { m == x } }

pub open spec fn magnitudes(v: Seq<f64>, m: Seq<f64>) -> bool {
    m.len() == 3 && magnitude(v[0], m[0]) && magnitude(v[1], m[1]) && magnitude(v[2], m[2])
}

/// No component is longer than the one along `axis`.
pub open spec fn longest(m: Seq<f64>, axis: int) -> bool { m[0].ieee_le(m[axis]) && m[1].ieee_le(m[axis]) && m[2].ieee_le(m[axis]) }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == above(x, y)))]
fn is_above(x: f64, y: f64) -> bool { at_most(y, x) && !at_most(x, y) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures magnitude(x, out)))]
fn without_sign(x: f64) -> f64 { if is_above(0.0, x) { lowered(0.0, x) } else { x } }

/// The face of a direction: the axis of its longest component, and 3 more where that is below zero (S2's numbering). So the
/// other two components divided by it are never above one, and the direction lies in front of its face.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out < 6, (out >= 3) == above(0.0f64, v@[(out % 3) as int]),
        exists|m: Seq<f64>| #[trigger] magnitudes(v@, m)
            && (number(m[0]) && number(m[1]) && number(m[2]) ==> longest(m, (out % 3) as int)),
))]
pub(super) fn face_of(v: [f64; 3]) -> u8 {
    let m = [without_sign(v[0]), without_sign(v[1]), without_sign(v[2])];
    let axis: usize = if is_above(m[0], m[1]) {
        if is_above(m[0], m[2]) { 0 } else { 2 }
    } else if is_above(m[1], m[2]) {
        1
    } else {
        2
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(magnitudes(v@, m@));
        if number(m@[0]) && number(m@[1]) && number(m@[2]) {
            one_is_at_most(m@[0], m@[1]);
            one_is_at_most(m@[1], m@[2]);
            one_is_at_most(m@[0], m@[2]);
            if above(m@[0], m@[1]) {
                if !above(m@[0], m@[2]) { in_order(m@[1], m@[0], m@[2]); }
            } else if !above(m@[1], m@[2]) {
                in_order(m@[0], m@[1], m@[2]);
            }
            assert(longest(m@, axis as int));
        }
    }
    if is_above(0.0, v[axis]) { axis as u8 + 3 } else { axis as u8 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_direction_lies_in_front_of_its_face() {
        for (v, face) in [
            ([1.0, 0.0, 0.0], 0), ([0.0, 1.0, 0.0], 1), ([0.0, 0.0, 1.0], 2), ([-1.0, 0.5, 0.0], 3), ([0.5, -1.0, 0.0], 4),
            ([0.5, 0.5, -1.0], 5), ([1.0, 1.0, 1.0], 2), ([1.0, 1.0, 0.0], 1), ([1.0, -1.0, 0.0], 4), ([-1.0, 0.0, 1.0], 2),
        ] {
            assert_eq!(face_of(v), face, "{v:?}");
        }
    }
}
