use crate::cell_curve::{a_step_is_read_back, bit_of, position_of, side, square, there_and_back, walked};
use crate::cell_id::{CellId, agrees, cell, low};
use vstd::prelude::*;

verus! {

/// Two squares never have one leaf, and the leaf of a square names it.
fn a_leaf_is_read_back(face: u8, i: u32, j: u32)
    requires face < 6, i < 0x0800_0000, j < 0x0800_0000,
{
    let leaf = CellId::from_face_ij(face, i, j);
    let back = leaf.face_ij();
    proof {
        assert(side(27) == 0x0800_0000) by (compute_only);
        there_and_back(face as nat, 27, i as nat, j as nat);
        let raw = leaf.id();
        let wide = face as u64;
        let level = back.1 as u64;
        assert(level == 27) by (bit_vector) requires level <= 27, 1u64 << sub(54, mul(2, level)) == 1;
        let position = walked(face as nat, 27, i as nat, j as nat).1 as u64;
        assert(raw >> 55 == wide && (raw >> sub(55, mul(2, 27))) & sub(1u64 << mul(2, 27), 1) == position) by (bit_vector)
            requires
                wide < 6, position < 0x0040_0000_0000_0000u64,
                raw == add(add(mul(wide, 0x0080_0000_0000_0000u64), mul(2, position)), 1);
    }
    assert(back == (face, 27u32, i, j));
}

/// The cell one level up is the square around the cell's own.
fn a_coarser_cell_is_the_square_around(id: CellId)
    requires cell(id.id()),
{
    let (face, level, i, j) = id.face_ij();
    if let Some(up) = id.coarser() {
        let (over_face, over_level, over_i, over_j) = up.face_ij();
        proof {
            let (raw, high) = (id.id(), up.id());
            let (l, m) = (level as u64, over_level as u64);
            agrees(high, raw);
            assert(l == add(m, 1)) by (bit_vector)
                requires l <= 27, m <= 27, 1u64 << sub(54, mul(2, m)) == (1u64 << sub(54, mul(2, l))) << 2;
            let bit = low(high);
            assert(high >> 55 == raw >> 55
                && (high >> sub(55, mul(2, m))) & sub(1u64 << mul(2, m), 1)
                    == ((raw >> sub(55, mul(2, l))) & sub(1u64 << mul(2, l), 1)) / 4) by (bit_vector)
                requires l <= 27, l == add(m, 1), m < 27, bit == 1u64 << sub(54, mul(2, m)), (high ^ raw) < add(bit, bit);
            let position = position_of(raw, l);
            let (orientation, a, b) = square(face as nat, m as nat, (position / 4) as nat);
            let quadrant = crate::cell_curve::quadrant_of(orientation, position % 4);
            steps_stay_in(face as nat, m as nat, (position / 4) as nat);
            a_step_is_read_back(orientation, position % 4);
            assert(square(face as nat, l as nat, position as nat).1 == 2 * a + (quadrant / 2) as nat);
        }
        assert(over_face == face && over_level + 1 == level && over_i == i / 2 && over_j == j / 2);
    }
}

/// Every position is reached under one of the four orientations.
proof fn steps_stay_in(face: nat, level: nat, position: nat)
    ensures square(face, level, position).0 < 4,
    decreases level,
{
    if level > 0 {
        steps_stay_in(face, (level - 1) as nat, position / 4);
        a_step_is_read_back(square(face, (level - 1) as nat, position / 4).0, (position % 4) as u64);
    }
}

/// The ancestor at a level is the one cell of that level which holds the cell, so it is the one that `coarser` climbs to.
fn an_ancestor_is_the_cell_around(id: CellId, level: u32, around: CellId)
    requires
        cell(id.id()), cell(around.id()), crate::cell_id::over(around.id(), id.id()), level <= 27,
        low(around.id()) == bit_of(level as u64), low(id.id()) <= low(around.id()),
{
    let up = id.parent(level);
    proof { crate::cell_id::one_of_a_level(up.id(), around.id(), id.id()); }
    assert(up.id() == around.id());
}

}
