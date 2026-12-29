//! Where a cell lies on its face: the Hilbert curve that orders the leaves, read down and back.
//!
//! The bits of a cell's position are its steps from the face down, two for each level. `walked` takes the steps that lead to
//! a square, and `square` finds the square that steps lead to. `verification/verus/cell_curve` mounts this file.

#![allow(unexpected_cfgs)]

use super::{CellId, MAX_LEVEL, POS_BITS};

#[cfg(verus_keep_ghost)]
use super::{agrees, cell, low, lowest, over};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::bits::{axiom_u64_trailing_zeros, u64_trailing_zeros}};

/// S2's Hilbert tables with two bits an entry and eight a row: the step to a quadrant (i, j) under each orientation, the
/// quadrant of each step, and in one row how a step turns the orientation of its children.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const STEPS: u64 = 0x361e_9cb4;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const QUADRANTS: u64 = 0x874b_78b4;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const TURNS: u64 = 0xc1;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn entry_of(table: u64, row: u64, column: u64) -> u64 { (table >> add(mul(8, row), mul(2, column))) & 3 }

pub closed spec fn step_to(orientation: u64, quadrant: u64) -> u64 { entry_of(STEPS, orientation, quadrant) }

pub closed spec fn quadrant_of(orientation: u64, step: u64) -> u64 { entry_of(QUADRANTS, orientation, step) }

pub closed spec fn turned(orientation: u64, step: u64) -> u64 { orientation ^ entry_of(TURNS, 0, step) }

/// The orientation in the square (i, j) of a level and its position on the curve.
#[verifier::opaque]
pub open spec fn walked(face: nat, level: nat, i: nat, j: nat) -> (u64, nat)
    decreases level,
{
    if level == 0 {
        ((face % 2) as u64, 0)
    } else {
        let (orientation, position) = walked(face, (level - 1) as nat, i / 2, j / 2);
        let step = step_to(orientation, (2 * (i % 2) + j % 2) as u64);
        (turned(orientation, step), 4 * position + step as nat)
    }
}

/// The orientation at a position of a level and the square there.
#[verifier::opaque]
pub open spec fn square(face: nat, level: nat, position: nat) -> (u64, nat, nat)
    decreases level,
{
    if level == 0 {
        ((face % 2) as u64, 0, 0)
    } else {
        let (orientation, i, j) = square(face, (level - 1) as nat, position / 4);
        let step = (position % 4) as u64;
        let quadrant = quadrant_of(orientation, step);
        (turned(orientation, step), 2 * i + (quadrant / 2) as nat, 2 * j + (quadrant % 2) as nat)
    }
}

/// The leaf at (i, j) of a face lies in the square that a cell has: its face, its level and its place there.
pub open spec fn lies_in(around: (u8, u32, u32, u32), leaf: (u8, u32, u32)) -> bool {
    let up = sub(27, around.1 as u64);
    around.0 == leaf.0 && around.2 as u64 == (leaf.1 as u64) >> up && around.3 as u64 == (leaf.2 as u64) >> up
}

/// The squares along a side of a face.
#[verifier::opaque]
pub open spec fn side(level: nat) -> nat
    decreases level,
{
    if level == 0 { 1 } else { 2 * side((level - 1) as nat) }
}

/// The lowest set bit of the cells of a level.
pub open spec fn bit_of(level: u64) -> u64 { 1u64 << sub(54, mul(2, level)) }

/// The sentinel moves two places per ancestor, from the leaf at bit zero to the face at bit 54.
pub open spec fn ancestor_count(id: CellId) -> int {
    27 - (u64_trailing_zeros(low(id.id())) as int) / 2
}

/// Every position of the cover contributes separately, even when two cells share ancestors.
#[verifier::opaque]
pub open spec fn ancestor_prefix(cover: Seq<CellId>, n: nat) -> int
    recommends n <= cover.len(),
    decreases n,
{
    if n == 0 { 0 }
    else { ancestor_prefix(cover, (n - 1) as nat) + ancestor_count(cover[n - 1]) }
}

/// The position that the id of a cell of `level` holds.
pub open spec fn position_of(raw: u64, level: u64) -> u64 { (raw >> sub(55, mul(2, level))) & sub(1u64 << mul(2, level), 1) }

/// Each orientation has every quadrant at one step, and a turn leads to an orientation.
pub proof fn a_step_is_read_back(orientation: u64, quadrant: u64)
    requires orientation < 4, quadrant < 4,
    ensures
        step_to(orientation, quadrant) < 4, quadrant_of(orientation, quadrant) < 4, turned(orientation, quadrant) < 4,
        quadrant_of(orientation, step_to(orientation, quadrant)) == quadrant,
        step_to(orientation, quadrant_of(orientation, quadrant)) == quadrant,
{
    let step = entry_of(STEPS, orientation, quadrant);
    assert(step < 4 && (0x874b_78b4u64 >> add(mul(8, orientation), mul(2, step))) & 3 == quadrant) by (bit_vector)
        requires orientation < 4, quadrant < 4, step == (0x361e_9cb4u64 >> add(mul(8, orientation), mul(2, quadrant))) & 3;
    let back = entry_of(QUADRANTS, orientation, quadrant);
    assert(back < 4 && (0x361e_9cb4u64 >> add(mul(8, orientation), mul(2, back))) & 3 == quadrant) by (bit_vector)
        requires orientation < 4, quadrant < 4, back == (0x874b_78b4u64 >> add(mul(8, orientation), mul(2, quadrant))) & 3;
    assert(orientation ^ ((0xc1u64 >> add(mul(8, 0), mul(2, quadrant))) & 3) < 4) by (bit_vector) requires orientation < 4;
}

/// The order of S2's curve, which every stored cell follows: the quadrants in turn under each orientation, and how each step
/// turns it. A table that is exchanged with its inverse as one still leads there and back, and moves every cell.
proof fn the_order_is_that_of_s2()
    ensures
        quadrant_of(0, 0) == 0 && quadrant_of(0, 1) == 1 && quadrant_of(0, 2) == 3 && quadrant_of(0, 3) == 2,
        quadrant_of(1, 0) == 0 && quadrant_of(1, 1) == 2 && quadrant_of(1, 2) == 3 && quadrant_of(1, 3) == 1,
        quadrant_of(2, 0) == 3 && quadrant_of(2, 1) == 2 && quadrant_of(2, 2) == 0 && quadrant_of(2, 3) == 1,
        quadrant_of(3, 0) == 3 && quadrant_of(3, 1) == 1 && quadrant_of(3, 2) == 0 && quadrant_of(3, 3) == 2,
        turned(0, 0) == 1 && turned(0, 1) == 0 && turned(0, 2) == 0 && turned(0, 3) == 3,
{
    assert(entry_of(QUADRANTS, 0, 0) == 0 && entry_of(QUADRANTS, 0, 1) == 1 && entry_of(QUADRANTS, 0, 2) == 3
        && entry_of(QUADRANTS, 0, 3) == 2) by (compute_only);
    assert(entry_of(QUADRANTS, 1, 0) == 0 && entry_of(QUADRANTS, 1, 1) == 2 && entry_of(QUADRANTS, 1, 2) == 3
        && entry_of(QUADRANTS, 1, 3) == 1) by (compute_only);
    assert(entry_of(QUADRANTS, 2, 0) == 3 && entry_of(QUADRANTS, 2, 1) == 2 && entry_of(QUADRANTS, 2, 2) == 0
        && entry_of(QUADRANTS, 2, 3) == 1) by (compute_only);
    assert(entry_of(QUADRANTS, 3, 0) == 3 && entry_of(QUADRANTS, 3, 1) == 1 && entry_of(QUADRANTS, 3, 2) == 0
        && entry_of(QUADRANTS, 3, 3) == 2) by (compute_only);
    assert(0u64 ^ entry_of(TURNS, 0, 0) == 1 && 0u64 ^ entry_of(TURNS, 0, 1) == 0 && 0u64 ^ entry_of(TURNS, 0, 2) == 0
        && 0u64 ^ entry_of(TURNS, 0, 3) == 3) by (compute_only);
}

/// The steps that lead to a square lead back to it.
pub proof fn there_and_back(face: nat, level: nat, i: nat, j: nat)
    requires i < side(level), j < side(level),
    ensures
        walked(face, level, i, j).0 < 4,
        square(face, level, walked(face, level, i, j).1) == (walked(face, level, i, j).0, i, j),
    decreases level,
{
    reveal(side);
    reveal(walked);
    reveal(square);
    if level > 0 {
        there_and_back(face, (level - 1) as nat, i / 2, j / 2);
        let (orientation, position) = walked(face, (level - 1) as nat, i / 2, j / 2);
        let quadrant = (2 * (i % 2) + j % 2) as u64;
        a_step_is_read_back(orientation, quadrant);
        let step = step_to(orientation, quadrant);
        a_step_is_read_back(orientation, step);
        let all = 4 * position + step as nat;
        assert(all / 4 == position && all % 4 == step as nat);
        assert(quadrant / 2 == i % 2 && quadrant % 2 == j % 2);
    }
}

/// One step up the grid takes the last bit.
proof fn halved(i: u64, k: u64)
    requires k < 27,
    ensures i >> add(k, 1) == (i >> k) / 2, (i >> k) & 1 == (i >> k) % 2,
{
    assert(i >> add(k, 1) == (i >> k) / 2 && (i >> k) & 1 == (i >> k) % 2) by (bit_vector) requires k < 27;
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires row < 4, column < 4, ensures out == entry_of(table, row, column), out < 4))]
fn entry(table: u64, row: u64, column: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! { assert((table >> add(mul(8, row), mul(2, column))) & 3 < 4) by (bit_vector); }
    (table >> (8 * row + 2 * column)) & 3
}

/// Whether the leaf at a place of a face is under the cell that has a square. A test takes this without making the leaf's id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires around.1 <= 27, ensures out == lies_in(around, leaf)))]
pub(super) fn in_square(around: (u8, u32, u32, u32), leaf: (u8, u32, u32)) -> bool {
    let up = 27 - around.1 as u64;
    around.0 == leaf.0 && around.2 as u64 == leaf.1 as u64 >> up && around.3 as u64 == leaf.2 as u64 >> up
}

/// Charge the exact cover before emitting its ancestor keys. Wider point covers have no ancestor keys.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the cover index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        cover@.len() <= 128,
        forall|i: int| 0 <= i < cover@.len() ==> cell((#[trigger] cover@[i]).id()),
    ensures out == ancestor_prefix(cover@, cover@.len()), out <= 27 * cover@.len(),
))]
pub(crate) fn ancestor_work(cover: &[CellId]) -> usize {
    let mut at = 0usize;
    let mut total = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(ancestor_prefix(cover@, 0) == 0) by { reveal(ancestor_prefix); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= cover@.len() <= 128, total <= 27 * at,
            total == ancestor_prefix(cover@, at as nat),
            forall|i: int| 0 <= i < cover@.len() ==> cell((#[trigger] cover@[i]).id()),
        decreases cover@.len() - at,
    ))]
    while at < cover.len() {
        let level = cover[at].level();
        #[cfg(verus_keep_ghost)]
        proof! { assert(ancestor_prefix(cover@, (at + 1) as nat) == total + level) by { reveal(ancestor_prefix); } }
        total += level as usize;
        at += 1;
    }
    total
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CellId {
    /// A cell id read back from storage, or None when it names no cell.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out { Some(id) => id.id() == raw && cell(raw), None => !cell(raw) },
    ))]
    pub fn from_raw(raw: u64) -> Option<Self> {
        if raw == 0 || raw >= 0x0300_0000_0000_0000 { return None; }
        // The bits that mark a level: every second one, from a leaf's to a face's.
        let bit = raw & !(raw - 1);
        if bit & 0x0055_5555_5555_5555 == bit { Some(Self::of(raw)) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires cell(self.id()), ensures out < 6, out as u64 == self.id() >> 55))]
    pub fn face(self) -> u8 {
        let raw = self.raw();
        #[cfg(verus_keep_ghost)]
        proof! { assert(raw >> 55 < 6) by (bit_vector) requires raw < 0x0300_0000_0000_0000u64; }
        (raw >> POS_BITS) as u8
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires cell(self.id()), ensures out <= 27, low(self.id()) == bit_of(out as u64), out == ancestor_count(self)))]
    pub fn level(self) -> u32 {
        let bit = self.lsb();
        #[cfg(verus_keep_ghost)]
        proof! {
            lowest(self.id());
            axiom_u64_trailing_zeros(bit);
            let zeros = u64_trailing_zeros(bit) as u64;
            assert(zeros <= 54 && bit == 1u64 << sub(54, mul(2, sub(27, zeros / 2)))) by (bit_vector)
                requires
                    (bit >> zeros) & 1 == 1, zeros <= 63, bit & sub(bit, 1) == 0, bit & 0x0055_5555_5555_5555u64 == bit;
        }
        MAX_LEVEL - bit.trailing_zeros() / 2
    }

    /// The ancestor at `level`, which must not be finer than the cell.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires cell(self.id()), level <= 27, low(self.id()) <= bit_of(level as u64),
        ensures cell(out.id()), low(out.id()) == bit_of(level as u64), over(out.id(), self.id()),
    ))]
    pub fn parent(self, level: u32) -> Self {
        let (raw, level) = (self.raw(), level as u64);
        let bit = 1u64 << (54 - 2 * level);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(0 < bit && bit <= 0x0040_0000_0000_0000u64 && bit & sub(bit, 1) == 0 && bit & 0x0055_5555_5555_5555u64 == bit)
                by (bit_vector) requires bit == 1u64 << sub(54, mul(2, level)), level <= 27;
        }
        let up = (raw & !(bit - 1)) | bit;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(0 < up && up < 0x0300_0000_0000_0000u64 && up & !sub(up, 1) == bit
                && (up ^ raw) < add(bit, bit) && raw & sub(add(bit, bit), 1) != 0) by (bit_vector)
                requires
                    0 < raw, raw < 0x0300_0000_0000_0000u64, raw & !sub(raw, 1) <= bit, 0 < bit,
                    bit <= 0x0040_0000_0000_0000u64, bit & sub(bit, 1) == 0, up == (raw & !sub(bit, 1)) | bit;
            agrees(up, raw);
        }
        Self::of(up)
    }

    /// The leaf at (i, j) on a face, by the Hilbert curve.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires face < 6, i < 0x0800_0000, j < 0x0800_0000,
        ensures
            cell(out.id()), low(out.id()) == 1, walked(face as nat, 27, i as nat, j as nat).1 < 0x0040_0000_0000_0000,
            out.id() == face * 0x0080_0000_0000_0000 + 2 * walked(face as nat, 27, i as nat, j as nat).1 + 1,
    ))]
    pub fn from_face_ij(face: u8, i: u32, j: u32) -> Self {
        let (face, i, j) = (face as u64, i as u64, j as u64);
        let mut orientation = face & 1;
        let mut position = 0u64;
        let mut k = MAX_LEVEL as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(face & 1 == face % 2 && i >> 27 == 0 && j >> 27 == 0 && 1u64 << mul(2u64, sub(27u64, 27u64)) == 1) by (bit_vector)
                requires i < 0x0800_0000, j < 0x0800_0000;
            assert(walked(face as nat, 0, 0, 0) == (orientation, 0nat)) by { reveal(walked); }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                k <= 27, face < 6, i < 0x0800_0000, j < 0x0800_0000, orientation < 4, position < 1u64 << mul(2, sub(27, k)),
                walked(face as nat, (27 - k) as nat, (i >> k) as nat, (j >> k) as nat) == (orientation, position as nat),
            decreases k,
        ))]
        while k > 0 {
            k -= 1;
            #[cfg(verus_keep_ghost)]
            proof! {
                reveal(walked);
                halved(i, k);
                halved(j, k);
                assert((i >> k) & 1 < 2 && (j >> k) & 1 < 2) by (bit_vector);
            }
            let quadrant = 2 * ((i >> k) & 1) + ((j >> k) & 1);
            let step = entry(STEPS, orientation, quadrant);
            #[cfg(verus_keep_ghost)]
            proof! {
                a_step_is_read_back(orientation, quadrant);
                a_step_is_read_back(orientation, step);
                assert(position < 0x0010_0000_0000_0000u64 && add(mul(4, position), step) < 1u64 << mul(2, sub(27, k))) by (bit_vector)
                    requires k < 27, position < 1u64 << mul(2, sub(27, add(k, 1))), step < 4;
            }
            orientation = orientation ^ entry(TURNS, 0, step);
            position = 4 * position + step;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(i >> 0u64 == i && j >> 0u64 == j && 1u64 << mul(2u64, sub(27u64, 0u64)) == 0x0040_0000_0000_0000u64) by (bit_vector); }
        let raw = (face << POS_BITS) | (position << 1) | 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(raw == add(add(mul(face, 0x0080_0000_0000_0000u64), mul(2, position)), 1) && raw & !sub(raw, 1) == 1
                && raw < 0x0300_0000_0000_0000u64 && 1 & 0x0055_5555_5555_5555u64 == 1u64) by (bit_vector)
                requires face < 6, position < 0x0040_0000_0000_0000u64, raw == (face << 55) | (position << 1) | 1;
        }
        Self::of(raw)
    }

    /// The face, level and (i, j) of the cell at its own level.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires cell(self.id()),
        ensures
            out.0 < 6, out.0 as u64 == self.id() >> 55, out.1 <= 27, low(self.id()) == bit_of(out.1 as u64),
            square(out.0 as nat, out.1 as nat, position_of(self.id(), out.1 as u64) as nat).1 == out.2,
            square(out.0 as nat, out.1 as nat, position_of(self.id(), out.1 as u64) as nat).2 == out.3,
    ))]
    pub fn face_ij(self) -> (u8, u32, u32, u32) {
        let (face, level) = (self.face(), self.level() as u64);
        #[cfg(verus_keep_ghost)]
        proof! { assert(1u64 << mul(2, level) >= 1) by (bit_vector) requires level <= 27; }
        let position = (self.raw() >> (55 - 2 * level)) & ((1u64 << (2 * level)) - 1);
        let mut orientation = face as u64 & 1;
        let (mut i, mut j) = (0u64, 0u64);
        let mut k = level;
        #[cfg(verus_keep_ghost)]
        proof! {
            let wide = face as u64;
            assert(wide & 1 == wide % 2) by (bit_vector);
            let raw = self.id();
            assert((raw >> sub(55, mul(2, level))) & sub(1u64 << mul(2, level), 1) <= sub(1u64 << mul(2, level), 1)) by (bit_vector);
            assert(position >> mul(2, level) == 0) by (bit_vector)
                requires level <= 27, position <= sub(1u64 << mul(2, level), 1);
            assert(1u64 << sub(level, level) == 1) by (bit_vector);
            assert(square(face as nat, 0, 0) == (orientation, 0nat, 0nat)) by { reveal(square); }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                k <= level, level <= 27, orientation < 4, i < 1u64 << sub(level, k), j < 1u64 << sub(level, k),
                square(face as nat, (level - k) as nat, (position >> mul(2, k)) as nat) == (orientation, i as nat, j as nat),
            decreases k,
        ))]
        while k > 0 {
            k -= 1;
            let step = (position >> (2 * k)) & 3;
            #[cfg(verus_keep_ghost)]
            proof! {
                reveal(square);
                assert(step < 4 && step == (position >> mul(2, k)) % 4 && position >> mul(2, add(k, 1)) == (position >> mul(2, k)) / 4)
                    by (bit_vector) requires step == (position >> mul(2, k)) & 3, k < 27;
                a_step_is_read_back(orientation, step);
                let bound = 1u64 << sub(level, add(k, 1));
                assert(bound <= 0x0400_0000u64 && 1u64 << sub(level, k) == mul(2, bound)) by (bit_vector)
                    requires bound == 1u64 << sub(level, add(k, 1)), k < level, level <= 27;
            }
            let quadrant = entry(QUADRANTS, orientation, step);
            orientation = orientation ^ entry(TURNS, 0, step);
            i = 2 * i + quadrant / 2;
            j = 2 * j + quadrant % 2;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(position >> mul(2u64, 0u64) == position) by (bit_vector);
            assert(1u64 << sub(level, 0) <= 0x0800_0000u64) by (bit_vector) requires level <= 27;
        }
        (face, level as u32, i as u32, j as u32)
    }
}
