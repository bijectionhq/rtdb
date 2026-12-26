//! Hilbert key ranges shared by the spatial posting recipe.
//!
//! A shape is keyed by the cells of its cover, and a query seeks the cells of its own. When the two covers have a common
//! leaf, one of the query's ranges holds a key of the shape (`append_cover_ranges`). Joining the ranges loses no key
//! (`joined`), and a posting is passed over only where no range holds its key (`holds_key`).
//! `verification/verus/spatial_key` mounts this file.

#![allow(unexpected_cfgs)]

use crate::cells::{self, CellId};

#[cfg(verus_keep_ghost)]
use crate::cells::{cell, held_through, low, lowest, nested, next_level, one_of_a_level, over};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Quadtree levels of a leaf cell.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const CELL_LEVELS: u32 = cells::MAX_LEVEL;

/// Inclusive bounds on private spatial keys. These are candidate supersets;
/// the native predicate remains the authority for every returned row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct KeyRange {
    pub start: i64,
    pub end: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Where the key of a cell stands: the classes follow each other, and each holds its cells in id order.
pub open spec fn place(class: u8, raw: u64) -> int { class * 0x0400_0000_0000_0000 + raw }

pub open spec fn sought(ranges: Seq<KeyRange>, key: int) -> bool {
    exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).start <= key <= ranges[i].end
}

/// A finished range holds the key, or the one that is still `open` does.
spec fn reached(ranges: Seq<KeyRange>, open: KeyRange, key: int) -> bool { sought(ranges, key) || open.start <= key <= open.end }

/// One of two cells holds the other.
pub open spec fn meets(held: u64, raw: u64) -> bool { cell(raw) && (over(held, raw) || over(raw, held)) }

pub open spec fn extends(before: Seq<KeyRange>, after: Seq<KeyRange>) -> bool {
    before.len() <= after.len() && forall|i: int| 0 <= i < before.len() ==> #[trigger] after[i] == before[i]
}

pub proof fn still_sought(before: Seq<KeyRange>, after: Seq<KeyRange>, key: int)
    requires extends(before, after), sought(before, key),
    ensures sought(after, key),
{
    let i = choose|i: int| 0 <= i < before.len() && (#[trigger] before[i]).start <= key <= before[i].end;
    assert(after[i] == before[i]);
}

/// Ranges in the order of their starts, none empty.
pub open spec fn rising(ranges: Seq<KeyRange>) -> bool {
    &&& forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).start <= ranges[i].end
    &&& forall|i: int, j: int| 0 <= i < j < ranges.len() ==> (#[trigger] ranges[i]).start <= (#[trigger] ranges[j]).start
}

/// Ranges in ascending order, none empty and no two with a common key.
pub open spec fn apart(ranges: Seq<KeyRange>) -> bool {
    &&& forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).start <= ranges[i].end
    &&& forall|i: int, j: int| 0 <= i < j < ranges.len() ==> (#[trigger] ranges[i]).end < (#[trigger] ranges[j]).start
}

pub proof fn pushed(ranges: Seq<KeyRange>, range: KeyRange, key: int)
    ensures sought(ranges.push(range), key) == (sought(ranges, key) || range.start <= key <= range.end),
{
    let all = ranges.push(range);
    if sought(ranges, key) { still_sought(ranges, all, key); }
    if range.start <= key <= range.end { assert(all[ranges.len() as int] == range); }
    if sought(all, key) {
        let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).start <= key <= all[i].end;
        if i < ranges.len() { assert(all[i] == ranges[i]); }
    }
}

pub proof fn taken(ranges: Seq<KeyRange>, n: int, key: int)
    requires 0 <= n < ranges.len(),
    ensures sought(ranges.take(n + 1), key) == (sought(ranges.take(n), key) || ranges[n].start <= key <= ranges[n].end),
{
    assert(ranges.take(n + 1) =~= ranges.take(n).push(ranges[n]));
    pushed(ranges.take(n), ranges[n], key);
}

pub proof fn appended(ranges: Seq<KeyRange>, range: KeyRange)
    requires
        apart(ranges),
        range.start <= range.end,
        forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).end < range.start,
    ensures apart(ranges.push(range)),
{
    let all = ranges.push(range);
    assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).start <= all[i].end by {
        if i < ranges.len() { assert(all[i] == ranges[i]); }
    }
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies (#[trigger] all[i]).end < (#[trigger] all[j]).start by {
        assert(all[i] == ranges[i]);
        if j < ranges.len() { assert(all[j] == ranges[j]); }
    }
}

/// Two cells with a common id meet.
pub proof fn common_cells_meet(left: u64, right: u64, common: u64)
    requires cell(left), cell(right), over(left, common), over(right, common),
    ensures meets(left, right),
{
    if low(left) <= low(right) { nested(left, right, common); } else { nested(right, left, common); }
}

/// Each step to an ancestor moves its sentinel two bits toward the face.
/// Even a leaf therefore contributes at most 27 singleton ranges after its descendant range.
proof fn another_ancestor(used: int, bit: u64, next: u64)
    requires
        0 <= used <= 27,
        1u64 << ((2 * used) as u64) <= bit,
        bit < next <= 0x0040_0000_0000_0000, next == bit << 2,
    ensures used < 27, 1u64 << ((2 * (used + 1)) as u64) <= next,
{
    let shift = (2 * used) as u64;
    let following = (2 * (used + 1)) as u64;
    assert(shift < 54 && 1u64 << following <= next) by (bit_vector)
        requires
            shift <= 54, following == add(shift, 2),
            1u64 << shift <= bit, bit < next, next <= 0x0040_0000_0000_0000u64, next == bit << 2;
}

}

/// The key ranges that find every multi-cell cover meeting `cover`: each
/// cell's descendants, and each of its ancestors as one exact key. Merge once across all classes.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires class < 16, forall|q: int| 0 <= q < cover@.len() ==> cell((#[trigger] cover@[q]).id()),
    ensures
        extends(old(ranges)@, final(ranges)@),
        final(ranges)@.len() <= old(ranges)@.len() + 28 * cover@.len(),
        forall|q: int, raw: u64| 0 <= q < cover@.len() && #[trigger] meets(cover@[q].id(), raw)
            ==> sought(final(ranges)@, place(class, raw)),
))]
pub(crate) fn append_cover_ranges(ranges: &mut Vec<KeyRange>, class: u8, cover: &[CellId]) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            class < 16, at <= cover@.len(), forall|q: int| 0 <= q < cover@.len() ==> cell((#[trigger] cover@[q]).id()),
            extends(old(ranges)@, ranges@),
            ranges@.len() <= old(ranges)@.len() + 28 * at,
            forall|q: int, raw: u64| 0 <= q < at && #[trigger] meets(cover@[q].id(), raw) ==> sought(ranges@, place(class, raw)),
        decreases cover@.len() - at,
    ))]
    while at < cover.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = ranges@; }
        append_cell_ranges(ranges, class, cover[at]);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|q: int, raw: u64| 0 <= q < at + 1 && #[trigger] meets(cover@[q].id(), raw)
                implies sought(ranges@, place(class, raw)) by {
                if q < at { still_sought(before, ranges@, place(class, raw)); }
            }
        }
        at += 1;
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires class < 16, cell(held.id()),
    ensures
        extends(old(ranges)@, final(ranges)@),
        final(ranges)@.len() <= old(ranges)@.len() + 28,
        forall|raw: u64| #[trigger] meets(held.id(), raw) ==> sought(final(ranges)@, place(class, raw)),
))]
fn append_cell_ranges(ranges: &mut Vec<KeyRange>, class: u8, held: CellId) {
    ranges.push(descendants(class, held));
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost first = old(ranges)@.len() as int; }
    #[cfg(verus_keep_ghost)]
    proof! {
        lowest(held.id());
        assert(1u64 << 0 == 1u64) by (bit_vector);
        assert forall|raw: u64| cell(raw) && #[trigger] over(raw, held.id()) && low(raw) <= low(held.id())
            implies sought(ranges@, place(class, raw)) by {
            nested(raw, held.id(), held.id());
            assert(ranges@[first].start <= place(class, raw) <= ranges@[first].end);
        }
    }
    let mut below = held;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            class < 16, cell(held.id()), cell(below.id()), over(below.id(), held.id()),
            first == old(ranges)@.len(), first < ranges@.len() <= first + 28, extends(old(ranges)@, ranges@),
            1u64 << ((2 * (ranges@.len() - first - 1)) as u64) <= low(below.id()),
            ranges@[first].start == place(class, held.id()) - (low(held.id()) - 1),
            ranges@[first].end == place(class, held.id()) + (low(held.id()) - 1),
            forall|raw: u64| cell(raw) && #[trigger] over(raw, held.id()) && low(raw) <= low(below.id())
                ==> sought(ranges@, place(class, raw)),
        ensures low(below.id()) == 0x0040_0000_0000_0000, ranges@.len() <= first + 28,
        decreases 0x0040_0000_0000_0000 - low(below.id()),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = ranges@; }
        let Some(above) = below.coarser() else { break };
        let place_key = key(class, above);
        ranges.push(KeyRange { start: place_key, end: place_key });
        #[cfg(verus_keep_ghost)]
        proof! {
            lowest(above.id());
            another_ancestor(before.len() - first - 1, low(below.id()), low(above.id()));
            held_through(above.id(), below.id(), held.id());
            assert forall|raw: u64| cell(raw) && #[trigger] over(raw, held.id()) && low(raw) <= low(above.id())
                implies sought(ranges@, place(class, raw)) by {
                if low(raw) <= low(below.id()) {
                    still_sought(before, ranges@, place(class, raw));
                } else {
                    next_level(below.id(), raw);
                    one_of_a_level(raw, above.id(), held.id());
                    assert(ranges@[before.len() as int].start == place(class, raw));
                }
            }
        }
        below = above;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|raw: u64| #[trigger] meets(held.id(), raw) implies sought(ranges@, place(class, raw)) by {
            if over(held.id(), raw) {
                assert(ranges@[first].start <= place(class, raw) <= ranges@[first].end);
            } else {
                lowest(raw);
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires class < 16, cell(id.id()),
    ensures out == place(class, id.id()),
))]
pub(crate) fn key(class: u8, id: CellId) -> i64 { key_raw(class, id.raw()) }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires class < 16, raw < 0x0400_0000_0000_0000,
    ensures out == place(class, raw),
))]
fn key_raw(class: u8, raw: u64) -> i64 {
    let bits = class as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((bits << 58u32) | raw == add(mul(bits, 0x0400_0000_0000_0000), raw)
            && mul(bits, 0x0400_0000_0000_0000) <= 0x3c00_0000_0000_0000u64) by (bit_vector)
            requires bits < 16, raw < 0x0400_0000_0000_0000u64;
    }
    ((bits << cells::ID_BITS) | raw) as i64
}

/// Empty shapes have their own class, after all point and shape cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == place(10, 0)))]
pub fn empty_key() -> i64 {
    key_raw(10, 0)
}

/// Two empty shapes have no common leaf, so equality seeks their singleton.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.start == place(10, 0), out.end == out.start,
))]
pub(crate) fn empty_range() -> KeyRange {
    let key = empty_key();
    KeyRange { start: key, end: key }
}

/// Every key of a class under a cell, the cell's own included.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires class < 16, cell(id.id()),
    ensures
        out.start == place(class, id.id()) - (low(id.id()) - 1),
        out.end == place(class, id.id()) + (low(id.id()) - 1),
))]
pub(crate) fn descendants(class: u8, id: CellId) -> KeyRange {
    #[cfg(verus_keep_ghost)]
    proof! { lowest(id.id()); }
    let (first, last) = id.range();
    KeyRange { start: key_raw(class, first), end: key_raw(class, last) }
}

/// Ranges in the order of their starts, with overlapping and adjacent ones joined. The answer names the same keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rising(ranges@),
    ensures
        apart(out@),
        forall|key: int| #[trigger] sought(out@, key) == sought(ranges@, key),
))]
pub(crate) fn joined(ranges: &[KeyRange]) -> Vec<KeyRange> {
    let mut merged: Vec<KeyRange> = Vec::with_capacity(ranges.len());
    if ranges.len() == 0 { return merged; }
    let mut open = ranges[0];
    let mut next = 1usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: int| #[trigger] sought(ranges@.take(1), key) == (open.start <= key <= open.end) by {
            taken(ranges@, 0, key);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= next <= ranges@.len(),
            rising(ranges@),
            apart(merged@),
            open.start <= open.end,
            open.start <= ranges@[next - 1].start,
            forall|i: int| 0 <= i < merged@.len() ==> (#[trigger] merged@[i]).end < open.start,
            forall|key: int| #[trigger] reached(merged@, open, key) == sought(ranges@.take(next as int), key),
        decreases ranges@.len() - next,
    ))]
    while next < ranges.len() {
        let range = ranges[next];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = merged@; let ghost held = open; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ranges@[next - 1].start <= ranges@[next as int].start);
        }
        if range.start <= open.end || range.start - 1 == open.end {
            if range.end > open.end { open = KeyRange { start: open.start, end: range.end }; }
        } else {
            #[cfg(verus_keep_ghost)]
            proof! { appended(merged@, open); }
            merged.push(open);
            open = range;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|key: int| #[trigger] reached(merged@, open, key) == sought(ranges@.take(next + 1), key) by {
                taken(ranges@, next as int, key);
                assert(reached(before, held, key) == sought(ranges@.take(next as int), key));
                pushed(before, held, key);
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ranges@.take(next as int) =~= ranges@);
        appended(merged@, open);
        assert forall|key: int| #[trigger] sought(merged@.push(open), key) == sought(ranges@, key) by {
            pushed(merged@, open, key);
            assert(reached(merged@, open, key) == sought(ranges@.take(next as int), key));
        }
    }
    merged.push(open);
    merged
}

/// Whether one of ascending disjoint `ranges` holds `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires apart(ranges@),
    ensures out == sought(ranges@, key as int),
))]
pub fn holds_key(ranges: &[KeyRange], key: i64) -> bool {
    let mut low = 0usize;
    let mut high = ranges.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= ranges@.len(),
            apart(ranges@),
            forall|i: int| 0 <= i < low ==> (#[trigger] ranges@[i]).end < key,
            forall|i: int| high <= i < ranges@.len() ==> key < (#[trigger] ranges@[i]).start,
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        let range = ranges[middle];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < middle implies (#[trigger] ranges@[i]).end < range.start by {
                assert(ranges@[i].end < ranges@[middle as int].start);
            }
            assert forall|i: int| middle < i < ranges@.len() implies range.end < (#[trigger] ranges@[i]).start by {
                assert(ranges@[middle as int].end < ranges@[i].start);
            }
        }
        if range.end < key {
            low = middle + 1;
        } else if key < range.start {
            high = middle;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ranges@[middle as int].start <= key <= ranges@[middle as int].end); }
            return true;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if sought(ranges@, key as int) {
            let i = choose|i: int| 0 <= i < ranges@.len() && (#[trigger] ranges@[i]).start <= key <= ranges@[i].end;
            assert(i < low || high <= i);
        }
    }
    false
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_key_passes_exactly_where_a_joined_range_holds_it() {
        let range = |start, end| KeyRange { start, end };
        let ranges = [range(1, 4), range(2, 3), range(5, 6), range(9, 9), range(12, i64::MAX), range(20, 21)];
        let joined = joined(&ranges);
        assert_eq!(joined, [range(1, 6), range(9, 9), range(12, i64::MAX)]);
        for key in (0..24).chain([i64::MIN, i64::MAX]) {
            assert_eq!(holds_key(&joined, key), ranges.iter().any(|range| range.start <= key && key <= range.end), "{key}");
        }
        assert!(!holds_key(&[], 0));
    }

    #[test]
    fn a_shape_cell_is_sought_exactly_when_it_meets_the_cover() {
        let leaves = [(0, 0, 0), (2, 5, 9), (5, (1 << 27) - 1, 77), (5, 1 << 20, 1 << 13)].map(|(face, i, j)| CellId::from_face_ij(face, i, j));
        for held in leaves.iter().flat_map(|leaf| (0..=CELL_LEVELS).map(move |level| leaf.parent(level))) {
            let mut ranges = Vec::new();
            append_cover_ranges(&mut ranges, 9, &[held]);
            assert_eq!(ranges.len(), 1 + held.level() as usize);
            for shape in leaves.iter().flat_map(|leaf| (0..=CELL_LEVELS).map(move |level| leaf.parent(level))) {
                let sought = ranges.iter().any(|range| range.start <= key(9, shape) && key(9, shape) <= range.end);
                assert_eq!(sought, held.contains(shape) || shape.contains(held), "{held:?} {shape:?}");
            }
        }
    }
}
