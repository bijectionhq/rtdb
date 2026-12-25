//! The number of a cell and the numbers under it.
//!
//! The lowest set bit of an id marks its level, and the bits above it name the place. So the ids under a cell are one
//! range about its own, and of two cells with a common leaf one holds the other (`nested`).
//! `verification/verus/spatial_key` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Quadtree levels below a face.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_LEVEL: u32 = 27;
/// Bits of Hilbert position and the sentinel.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const POS_BITS: u32 = 2 * MAX_LEVEL + 1;
/// Bits of a cell id: face, Hilbert position and sentinel.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ID_BITS: u32 = 3 + POS_BITS;
/// The lowest set bit of a whole face.
const FACE_BIT: u64 = 0x0040_0000_0000_0000;

/// A cell: face, Hilbert position and sentinel.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CellId(pub(super) u64);

#[cfg(verus_keep_ghost)]
verus! {

impl CellId {
    pub closed spec fn id(self) -> u64 { self.0 }
}

/// The lowest set bit.
pub open spec fn low(raw: u64) -> u64 { raw & !sub(raw, 1) }

/// `raw` names a cell of one of the six faces: its lowest bit is that of a level.
pub open spec fn cell(raw: u64) -> bool {
    0 < raw < 0x0300_0000_0000_0000 && low(raw) & 0x0055_5555_5555_5555 == low(raw)
}

/// The cell `raw` holds the id `other`.
pub open spec fn over(raw: u64, other: u64) -> bool { raw - (low(raw) - 1) <= other <= raw + (low(raw) - 1) }

/// Two cells of one level, `a` before `b`, with no id in common.
pub open spec fn before(a: u64, b: u64) -> bool { low(a) == low(b) && a + low(a) <= b - low(b) }

/// The cell `child` is one level finer than `raw` and lies in it.
pub open spec fn quarter_of(raw: u64, child: u64) -> bool {
    low(raw) == 4 * low(child) && raw - low(raw) <= child - low(child) && child + low(child) <= raw + low(raw)
}

pub proof fn lowest(raw: u64)
    requires cell(raw),
    ensures
        0 < low(raw) <= 0x0040_0000_0000_0000, low(raw) <= raw, low(raw) & sub(low(raw), 1) == 0,
        raw & low(raw) == low(raw), raw & sub(low(raw), 1) == 0,
{
    let c = low(raw);
    assert(0 < c && c <= 0x0040_0000_0000_0000u64 && c <= raw && c & sub(c, 1) == 0 && raw & c == c && raw & sub(c, 1) == 0)
        by (bit_vector)
        requires 0 < raw, c == raw & !sub(raw, 1), c & 0x0055_5555_5555_5555u64 == c;
}

/// A cell holds the ids that agree with it above its lowest bit and have a bit at or below it.
pub proof fn agrees(raw: u64, other: u64)
    requires cell(raw), other < 0x0400_0000_0000_0000,
    ensures over(raw, other) == ((raw ^ other) < add(low(raw), low(raw)) && other & sub(add(low(raw), low(raw)), 1) != 0),
{
    let c = low(raw);
    lowest(raw);
    assert((sub(raw, sub(c, 1)) <= other && other <= add(raw, sub(c, 1)))
        == ((raw ^ other) < add(c, c) && other & sub(add(c, c), 1) != 0)) by (bit_vector)
        requires
            0 < raw, raw < 0x0300_0000_0000_0000u64, other < 0x0400_0000_0000_0000u64,
            c == raw & !sub(raw, 1), c <= 0x0040_0000_0000_0000u64;
}

/// Of two cells with a common id, the one that is no finer holds the other.
pub proof fn nested(fine: u64, coarse: u64, common: u64)
    requires cell(fine), cell(coarse), over(fine, common), over(coarse, common), low(fine) <= low(coarse),
    ensures over(coarse, fine),
{
    let b = low(fine);
    let c = low(coarse);
    lowest(fine);
    lowest(coarse);
    agrees(fine, common);
    agrees(coarse, common);
    agrees(coarse, fine);
    assert((coarse ^ fine) < add(c, c) && fine & sub(add(c, c), 1) != 0) by (bit_vector)
        requires
            (fine ^ common) < add(b, b), (coarse ^ common) < add(c, c), 0 < b, b <= c, c <= 0x0040_0000_0000_0000u64,
            c & sub(c, 1) == 0, fine & b == b;
}

/// What a cell holds is held by every cell that holds it.
pub proof fn held_through(coarse: u64, middle: u64, id: u64)
    requires cell(coarse), cell(middle), over(coarse, middle), over(middle, id), low(middle) <= low(coarse),
    ensures over(coarse, id),
{
    let b = low(middle);
    let c = low(coarse);
    lowest(middle);
    lowest(coarse);
    agrees(coarse, middle);
    agrees(middle, id);
    agrees(coarse, id);
    assert((coarse ^ id) < add(c, c) && id & sub(add(c, c), 1) != 0) by (bit_vector)
        requires
            (coarse ^ middle) < add(c, c), (middle ^ id) < add(b, b), id & sub(add(b, b), 1) != 0, 0 < b, b <= c,
            c <= 0x0040_0000_0000_0000u64, c & sub(c, 1) == 0, b & sub(b, 1) == 0;
}

/// One cell of each level holds an id.
pub proof fn one_of_a_level(left: u64, right: u64, common: u64)
    requires cell(left), cell(right), over(left, common), over(right, common), low(left) == low(right),
    ensures left == right,
{
    let c = low(left);
    lowest(left);
    lowest(right);
    agrees(left, common);
    agrees(right, common);
    assert(left == right) by (bit_vector)
        requires
            (left ^ common) < add(c, c), (right ^ common) < add(c, c), 0 < c, c <= 0x0040_0000_0000_0000u64,
            c & sub(c, 1) == 0, left & c == c, right & c == c, left & sub(c, 1) == 0, right & sub(c, 1) == 0;
}

proof fn quarter(raw: u64, step: u64)
    requires cell(raw), low(raw) != 1, step == low(raw) >> 2,
    ensures low(raw) == 4 * step, 0 < step <= 0x0010_0000_0000_0000,
{
    let c = low(raw);
    lowest(raw);
    assert(0 < step && step <= 0x0010_0000_0000_0000u64 && c == mul(4, step)) by (bit_vector)
        requires
            0 < c, c != 1, c <= 0x0040_0000_0000_0000u64, c & sub(c, 1) == 0, c & 0x0055_5555_5555_5555u64 == c, step == c >> 2;
}

proof fn child_is_cell(raw: u64, step: u64, child: u64)
    requires
        cell(raw), low(raw) != 1, step == low(raw) >> 2,
        child == raw - 3 * step || child == raw - step || child == raw + step || child == raw + 3 * step,
    ensures cell(child), low(child) == step, over(raw, child),
{
    let c = low(raw);
    lowest(raw);
    quarter(raw, step);
    assert(0 < child && child < 0x0300_0000_0000_0000u64 && child & !sub(child, 1) == step && step & 0x0055_5555_5555_5555u64 == step)
        by (bit_vector)
        requires
            child == sub(raw, mul(3, step)) || child == sub(raw, step) || child == add(raw, step) || child == add(raw, mul(3, step)),
            0 < raw, raw < 0x0300_0000_0000_0000u64, c == raw & !sub(raw, 1), c != 1, c <= 0x0040_0000_0000_0000u64,
            c & 0x0055_5555_5555_5555u64 == c, step == c >> 2;
}

/// The ids between two children are even, so no leaf falls there.
proof fn leaf_is_no_seam(raw: u64, step: u64, leaf: u64)
    requires cell(raw), low(raw) != 1, step == low(raw) >> 2, leaf & 1 == 1,
    ensures leaf != raw - 2 * step, leaf != raw, leaf != raw + 2 * step,
{
    let c = low(raw);
    lowest(raw);
    quarter(raw, step);
    assert(leaf != sub(raw, mul(2, step)) && leaf != raw && leaf != add(raw, mul(2, step))) by (bit_vector)
        requires
            leaf & 1 == 1, 0 < raw, raw < 0x0300_0000_0000_0000u64, c == raw & !sub(raw, 1), c != 1,
            c & 0x0055_5555_5555_5555u64 == c, step == c >> 2;
}

/// No level lies between two neighbouring ones.
pub proof fn next_level(fine: u64, coarse: u64)
    requires cell(fine), cell(coarse), low(fine) < low(coarse),
    ensures low(fine) << 2 <= low(coarse),
{
    let b = low(fine);
    let c = low(coarse);
    lowest(fine);
    lowest(coarse);
    assert(b << 2 <= c) by (bit_vector)
        requires
            0 < b, b < c, c <= 0x0040_0000_0000_0000u64, b & sub(b, 1) == 0, c & sub(c, 1) == 0,
            b & 0x0055_5555_5555_5555u64 == b, c & 0x0055_5555_5555_5555u64 == c;
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CellId {
    /// The six face cells, in id order. Each leaf is under one of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|k: int| 0 <= k < 6 ==> cell((#[trigger] out@[k]).id()),
        forall|k: int, m: int| 0 <= k < m < 6 ==> before((#[trigger] out@[k]).id(), (#[trigger] out@[m]).id()),
        forall|leaf: u64| leaf & 1 == 1 && leaf < 0x0300_0000_0000_0000
            ==> exists|k: int| 0 <= k < 6 && over((#[trigger] out@[k]).id(), leaf),
    ))]
    pub fn faces() -> [Self; 6] {
        let faces = [
            Self(FACE_BIT), Self(3 * FACE_BIT), Self(5 * FACE_BIT), Self(7 * FACE_BIT), Self(9 * FACE_BIT), Self(11 * FACE_BIT),
        ];
        #[cfg(verus_keep_ghost)]
        proof! {
            let bit = 0x0040_0000_0000_0000u64;
            assert forall|raw: u64| raw == bit || raw == 3 * bit || raw == 5 * bit || raw == 7 * bit || raw == 9 * bit || raw == 11 * bit
                implies #[trigger] cell(raw) && low(raw) == bit by {
                assert(0 < raw && raw < 0x0300_0000_0000_0000u64 && raw & !sub(raw, 1) == bit && bit & 0x0055_5555_5555_5555u64 == bit)
                    by (bit_vector)
                    requires
                        bit == 0x0040_0000_0000_0000u64,
                        raw == 0x0040_0000_0000_0000u64 || raw == 0x00c0_0000_0000_0000u64 || raw == 0x0140_0000_0000_0000u64
                            || raw == 0x01c0_0000_0000_0000u64 || raw == 0x0240_0000_0000_0000u64 || raw == 0x02c0_0000_0000_0000u64;
            }
            assert(faces@[0].id() == bit && faces@[1].id() == 3 * bit && faces@[2].id() == 5 * bit);
            assert(faces@[3].id() == 7 * bit && faces@[4].id() == 9 * bit && faces@[5].id() == 11 * bit);
            assert(cell(faces@[0].id()) && cell(faces@[1].id()) && cell(faces@[2].id()));
            assert(cell(faces@[3].id()) && cell(faces@[4].id()) && cell(faces@[5].id()));
            assert forall|k: int| 0 <= k < 6 implies (#[trigger] faces@[k]).id() == (2 * k + 1) * bit && low(faces@[k].id()) == bit by {
                if k == 0 {} else if k == 1 {} else if k == 2 {} else if k == 3 {} else if k == 4 {} else {}
            }
            assert forall|k: int, m: int| 0 <= k < m < 6 implies before((#[trigger] faces@[k]).id(), (#[trigger] faces@[m]).id()) by {
                assert((2 * k + 1) * bit + bit <= (2 * m + 1) * bit - bit) by (nonlinear_arith) requires k + 1 <= m, bit > 0;
            }
            assert forall|leaf: u64| leaf & 1 == 1 && leaf < 0x0300_0000_0000_0000
                implies exists|k: int| 0 <= k < 6 && over((#[trigger] faces@[k]).id(), leaf) by {
                // The ids between two faces are even.
                assert(leaf % 2 == 1) by (bit_vector) requires leaf & 1 == 1;
                if leaf < 2 * bit { assert(over(faces@[0].id(), leaf)); }
                else if leaf < 4 * bit { assert(over(faces@[1].id(), leaf)); }
                else if leaf < 6 * bit { assert(over(faces@[2].id(), leaf)); }
                else if leaf < 8 * bit { assert(over(faces@[3].id(), leaf)); }
                else if leaf < 10 * bit { assert(over(faces@[4].id(), leaf)); }
                else { assert(over(faces@[5].id(), leaf)); }
            }
        }
        faces
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.id()))]
    pub fn raw(self) -> u64 { self.0 }

    /// The cell of an id that is known to name one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.id() == raw))]
    pub(super) fn of(raw: u64) -> Self { Self(raw) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires cell(self.id()), ensures out == low(self.id())))]
    pub(super) fn lsb(self) -> u64 { self.0 & !(self.0 - 1) }

    /// The first and last leaf ids under the cell, the cell included.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires cell(self.id()),
        ensures out.0 == self.id() - (low(self.id()) - 1), out.1 == self.id() + (low(self.id()) - 1),
    ))]
    pub fn range(self) -> (u64, u64) {
        #[cfg(verus_keep_ghost)]
        proof! { lowest(self.id()); }
        let below = self.lsb() - 1;
        (self.0 - below, self.0 + below)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires cell(self.id()), ensures out == over(self.id(), other.id())))]
    pub fn contains(self, other: Self) -> bool {
        let (first, last) = self.range();
        first <= other.0 && other.0 <= last
    }

    /// The cell one level coarser that holds this one; a face has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires cell(self.id()),
        ensures
            out is None ==> low(self.id()) == 0x0040_0000_0000_0000,
            out matches Some(up) ==> cell(up.id()) && over(up.id(), self.id())
                && low(up.id()) == low(self.id()) << 2 && low(self.id()) < low(up.id()),
    ))]
    pub fn coarser(self) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { lowest(self.id()); }
        let bit = self.lsb();
        if bit == FACE_BIT { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(0 < bit << 2) by (bit_vector) requires 0 < bit, bit < 0x0040_0000_0000_0000u64;
        }
        let next = bit << 2;
        let up = (self.0 & !(next - 1)) | next;
        #[cfg(verus_keep_ghost)]
        proof! {
            let raw = self.0;
            assert(0 < up && up < 0x0300_0000_0000_0000u64 && up & !sub(up, 1) == next && bit < next
                && next & 0x0055_5555_5555_5555u64 == next
                && (up ^ raw) < add(next, next) && raw & sub(add(next, next), 1) != 0) by (bit_vector)
                requires
                    0 < raw, raw < 0x0300_0000_0000_0000u64, bit == raw & !sub(raw, 1), bit < 0x0040_0000_0000_0000u64,
                    bit & 0x0055_5555_5555_5555u64 == bit, next == bit << 2, up == (raw & !sub(next, 1)) | next;
            agrees(up, raw);
        }
        Some(Self(up))
    }

    /// The four children in Hilbert order; a leaf has none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires cell(self.id()),
        ensures
            out is None ==> low(self.id()) == 1,
            out matches Some(four) ==> {
                &&& forall|k: int| 0 <= k < 4 ==> cell((#[trigger] four@[k]).id()) && over(self.id(), four@[k].id())
                        && quarter_of(self.id(), four@[k].id())
                &&& forall|k: int, m: int| 0 <= k < m < 4 ==> before((#[trigger] four@[k]).id(), (#[trigger] four@[m]).id())
                &&& forall|leaf: u64| #[trigger] over(self.id(), leaf) && leaf & 1 == 1
                    ==> over(four@[0].id(), leaf) || over(four@[1].id(), leaf) || over(four@[2].id(), leaf) || over(four@[3].id(), leaf)
            },
    ))]
    pub fn children(self) -> Option<[Self; 4]> {
        #[cfg(verus_keep_ghost)]
        proof! { lowest(self.id()); }
        let bit = self.lsb();
        if bit == 1 { return None; }
        let step = bit >> 2;
        #[cfg(verus_keep_ghost)]
        proof! {
            let raw = self.0;
            quarter(raw, step);
            child_is_cell(raw, step, (raw - 3 * step) as u64);
            child_is_cell(raw, step, (raw - step) as u64);
            child_is_cell(raw, step, (raw + step) as u64);
            child_is_cell(raw, step, (raw + 3 * step) as u64);
            assert forall|leaf: u64| #[trigger] over(raw, leaf) && leaf & 1 == 1 implies
                over((raw - 3 * step) as u64, leaf) || over((raw - step) as u64, leaf)
                    || over((raw + step) as u64, leaf) || over((raw + 3 * step) as u64, leaf) by {
                leaf_is_no_seam(raw, step, leaf);
            }
        }
        let first = self.0 - bit + step;
        Some([Self(first), Self(first + 2 * step), Self(first + 4 * step), Self(first + 6 * step)])
    }
}
