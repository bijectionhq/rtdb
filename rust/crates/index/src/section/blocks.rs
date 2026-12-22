//! Which entries of a section each summary block answers for.
//!
//! A section keeps the sum of every full block of entries. A count or a total takes a block's sum where its range covers
//! the block, and adds the entries one by one where it does not. These decisions are what makes each entry of the range
//! count once.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many entries a summary block holds. The last block of a section may hold fewer.
pub(super) const BLOCK: usize = 128;

/// The entries of one block that lie in a range.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Clip {
    pub first: usize,
    pub past: usize,
    /// They are all the entries of the block.
    pub whole: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn covers(clip: Clip, at: int) -> bool { clip.first <= at < clip.past }

/// The block that holds the entry at `at`.
pub(super) open spec fn block_of(at: int) -> int { at / 128 }

/// Where the part of block `index` in `first..` starts.
pub(super) open spec fn clip_first(index: int, first: int) -> int { if index * 128 < first { first } else { index * 128 } }

/// Where the part of block `index` in `..past` ends.
pub(super) open spec fn clip_past(index: int, past: int) -> int { if index * 128 + 128 < past { index * 128 + 128 } else { past } }

/// The part of block `index` in `first..past`, of a section of `len` entries.
pub(super) open spec fn clipped(clip: Clip, index: int, first: int, past: int, len: int) -> bool {
    &&& forall|at: int| #[trigger] covers(clip, at) == (first <= at < past && block_of(at) == index)
    &&& clip.first == clip_first(index, first)
    &&& clip.past == clip_past(index, past)
    &&& clip.first < clip.past
    &&& clip.past <= len
    &&& clip.whole == (forall|at: int| 0 <= at < len && #[trigger] block_of(at) == index ==> first <= at < past)
}

/// How long a slice is shown inside a window at the instant `now`.
pub(super) open spec fn shown(from: int, to: int, window_from: int, window_to: int, now: int, expiry: int) -> int {
    let low = if from > window_from { from } else { window_from };
    let high = if to < window_to { to } else { window_to };
    if now < expiry && low < high { high - low } else { 0 }
}

}

/// The blocks that hold an entry of `first..past`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        first < past ==> out.0 == block_of(first as int) && out.1 == block_of(past - 1) + 1,
        first >= past ==> out.0 == out.1,
))]
pub(super) fn covering(first: usize, past: usize) -> (usize, usize) {
    if first >= past { return (0, 0); }
    (first / 128, (past - 1) / 128 + 1)
}

/// The part of block `index` in `first..past`, of a section of `len` entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first < past, past <= len, block_of(first as int) <= index <= block_of(past - 1),
    ensures clipped(out, index as int, first as int, past as int, len as int),
))]
pub(super) fn clip(index: usize, first: usize, past: usize, len: usize) -> Clip {
    let start = index * 128;
    let end = if len - start > 128 { start + 128 } else { len };
    let out = Clip {
        first: if start < first { first } else { start },
        past: if end < past { end } else { past },
        whole: first <= start && end <= past,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(block_of(start as int) == index);
        assert(block_of(end - 1) == index);
        assert forall|at: int| #[trigger] covers(out, at) == (first <= at < past && block_of(at) == index) by {}
        assert forall|at: int| 0 <= at < len && #[trigger] block_of(at) == index implies start <= at < end by {}
    }
    out
}

/// How long a slice is shown inside a window at the instant `now`. Zero selects nothing of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == shown(from as int, to as int, window_from as int, window_to as int, now as int, expiry as int),
))]
pub(super) fn live_width(from: i64, to: i64, window_from: i64, window_to: i64, now: i64, expiry: i64) -> i128 {
    let low = if from > window_from { from } else { window_from };
    let high = if to < window_to { to } else { window_to };
    if now < expiry && low < high { high as i128 - low as i128 } else { 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_blocks_of_a_range_hold_each_of_its_entries_once() {
        for len in [1, BLOCK - 1, BLOCK, BLOCK + 1, 2 * BLOCK, 3 * BLOCK - 5] {
            for first in [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, len] {
                for past in [0, 1, BLOCK, BLOCK + 1, len - 1, len] {
                    if past > len || first > past { continue; }
                    let (from, to) = covering(first, past);
                    let mut met = Vec::new();
                    for index in from..to {
                        let part = clip(index, first, past, len);
                        met.extend(part.first..part.past);
                        let block = index * BLOCK..(index * BLOCK + BLOCK).min(len);
                        assert_eq!(part.whole, (part.first..part.past) == block);
                    }
                    assert_eq!(met, (first..past).collect::<Vec<_>>());
                }
            }
        }
    }

    #[test]
    fn a_slice_is_shown_for_its_overlap_until_it_expires() {
        assert_eq!(live_width(2, 9, 0, 5, 3, 4), 3);
        assert_eq!(live_width(2, 9, 9, 12, 3, 4), 0);
        assert_eq!(live_width(2, 9, 0, 5, 4, 4), 0);
        assert_eq!(live_width(i64::MIN, i64::MAX, i64::MIN, i64::MAX, 0, 1), i128::from(u64::MAX));
    }
}
