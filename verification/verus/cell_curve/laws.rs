use crate::cell_curve::{a_step_is_read_back, ancestor_prefix, ancestor_work, bit_of, in_square, lies_in, position_of, side, square, there_and_back, walked};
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
        reveal(side);
        assert(side(27) == 0x0800_0000) by (compute_only);
        there_and_back(face as nat, 27, i as nat, j as nat);
        let raw = leaf.id();
        let wide = face as u64;
        let level = back.1 as u64;
        assert(level == 27) by (bit_vector) requires level <= 27, 1u64 << sub(54, mul(2, level)) == 1;
        let position = walked(face as nat, 27, i as nat, j as nat).1 as u64;
        assert(raw >> 55u64 == wide && (raw >> sub(55u64, mul(2u64, 27u64))) & sub(1u64 << mul(2u64, 27u64), 1u64) == position) by (bit_vector)
            requires
                wide < 6, position < 0x0040_0000_0000_0000u64,
                raw == add(add(mul(wide, 0x0080_0000_0000_0000u64), mul(2, position)), 1);
    }
    assert(back == (face, 27u32, i, j));
}

/// Two occurrences of the same cell still visit its ancestors twice.
fn a_repeated_cell_is_charged_twice(id: CellId)
    requires cell(id.id()),
{
    let level = id.level();
    let pair = [id, id];
    let charged = ancestor_work(&pair);
    proof {
        reveal_with_fuel(ancestor_prefix, 3);
        assert(charged == 2 * level);
    }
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
            reveal(square);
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
    reveal(square);
    if level > 0 {
        steps_stay_in(face, (level - 1) as nat, position / 4);
        a_step_is_read_back(square(face, (level - 1) as nat, position / 4).0, (position % 4) as u64);
    }
}

/// The squares of a face.
#[verifier::opaque]
spec fn squares(level: nat) -> nat
    decreases level,
{
    if level == 0 { 1 } else { 4 * squares((level - 1) as nat) }
}

/// Every position of a level is that of one square of the face.
proof fn every_position_has_its_square(face: nat, level: nat, position: nat)
    requires position < squares(level),
    ensures
        square(face, level, position).1 < side(level), square(face, level, position).2 < side(level),
        walked(face, level, square(face, level, position).1, square(face, level, position).2)
            == (square(face, level, position).0, position),
    decreases level,
{
    reveal(squares);
    reveal(side);
    reveal(square);
    reveal(walked);
    if level > 0 {
        let step = (position % 4) as u64;
        every_position_has_its_square(face, (level - 1) as nat, position / 4);
        steps_stay_in(face, (level - 1) as nat, position / 4);
        let (orientation, a, b) = square(face, (level - 1) as nat, position / 4);
        a_step_is_read_back(orientation, step);
        let quadrant = crate::cell_curve::quadrant_of(orientation, step);
        let (i, j) = (2 * a + (quadrant / 2) as nat, 2 * b + (quadrant % 2) as nat);
        assert(quadrant / 2 <= 1 && i / 2 == a && j / 2 == b && i % 2 == quadrant / 2 && j % 2 == quadrant % 2);
        assert((2 * (i % 2) + j % 2) as u64 == quadrant);
        assert(4 * (position / 4) + step as nat == position);
    }
}

/// Every leaf is the leaf of its square, so the leaves of a face are its squares, each once.
fn a_leaf_is_that_of_its_square(leaf: CellId)
    requires cell(leaf.id()), low(leaf.id()) == 1,
{
    let (face, level, i, j) = leaf.face_ij();
    proof {
        let (raw, l, wide) = (leaf.id(), level as u64, face as u64);
        assert(l == 27) by (bit_vector) requires l <= 27, 1u64 << sub(54, mul(2, l)) == 1;
        let position = position_of(raw, 27);
        assert(position < 0x0040_0000_0000_0000u64 && raw == add(add(mul(wide, 0x0080_0000_0000_0000u64), mul(2, position)), 1))
            by (bit_vector)
            requires
                raw & !sub(raw, 1) == 1, raw < 0x0300_0000_0000_0000u64, wide == raw >> 55,
                position == (raw >> sub(55u64, mul(2u64, 27u64))) & sub(1u64 << mul(2u64, 27u64), 1u64);
        reveal(side);
        reveal(squares);
        assert(side(27) == 0x0800_0000 && squares(27) == 0x0040_0000_0000_0000) by (compute_only);
        every_position_has_its_square(face as nat, 27, position as nat);
    }
    let again = CellId::from_face_ij(face, i, j);
    assert(again.id() == leaf.id());
}

/// The square of a position, seen `n` levels up, is the square of the position there.
proof fn a_square_seen_from_above(face: nat, position: u64, i: u64, j: u64, n: u64)
    requires n <= 27, square(face, 27, position as nat).1 == i, square(face, 27, position as nat).2 == j,
    ensures
        square(face, (27 - n) as nat, (position >> mul(2, n)) as nat).1 == i >> n,
        square(face, (27 - n) as nat, (position >> mul(2, n)) as nat).2 == j >> n,
    decreases n,
{
    if n == 0 {
        assert(position >> mul(2, n) == position && i >> n == i && j >> n == j) by (bit_vector) requires n == 0;
    } else {
        let below = sub(n, 1);
        a_square_seen_from_above(face, position, i, j, below);
        let at = position >> mul(2, below);
        assert(position >> mul(2, n) == at / 4 && i >> n == (i >> below) / 2 && j >> n == (j >> below) / 2) by (bit_vector)
            requires 0 < n, n <= 27, below == sub(n, 1), at == position >> mul(2, below);
        let level = (27 - below) as nat;
        reveal(square);
        let (orientation, a, b) = square(face, (level - 1) as nat, (at / 4) as nat);
        steps_stay_in(face, (level - 1) as nat, (at / 4) as nat);
        a_step_is_read_back(orientation, at % 4);
        let quadrant = crate::cell_curve::quadrant_of(orientation, at % 4);
        assert(quadrant / 2 <= 1 && quadrant % 2 <= 1);
        assert(square(face, level, at as nat).1 == 2 * a + (quadrant / 2) as nat);
        assert(square(face, level, at as nat).2 == 2 * b + (quadrant % 2) as nat);
    }
}

/// A leaf under a cell lies in the cell's square. So a test that asks the square finds every row that is stored under the cell.
fn a_leaf_under_a_cell_is_in_its_square(id: CellId, leaf: CellId)
    requires cell(id.id()), cell(leaf.id()), low(leaf.id()) == 1, crate::cell_id::over(id.id(), leaf.id()),
{
    let around = id.face_ij();
    let (face, finest, i, j) = leaf.face_ij();
    proof {
        let (raw, under) = (id.id(), leaf.id());
        let (l, m) = (around.1 as u64, finest as u64);
        assert(m == 27) by (bit_vector) requires m <= 27, 1u64 << sub(54, mul(2, m)) == 1;
        agrees(raw, under);
        let bit = low(raw);
        let position = position_of(under, 27);
        assert(raw >> 55 == under >> 55
            && (raw >> sub(55, mul(2, l))) & sub(1u64 << mul(2, l), 1) == position >> mul(2, sub(27, l))) by (bit_vector)
            requires
                l <= 27, bit == 1u64 << sub(54, mul(2, l)), (raw ^ under) < add(bit, bit),
                position == (under >> sub(55u64, mul(2u64, 27u64))) & sub(1u64 << mul(2u64, 27u64), 1u64);
        a_square_seen_from_above(face as nat, position, i as u64, j as u64, sub(27, l));
        assert(27 - sub(27, l) == l);
    }
    let found = in_square(around, (face, i, j));
    assert(found);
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
