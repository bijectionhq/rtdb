//! Which entries of a section each summary block answers for.
//!
//! A section keeps the sum of every full block of entries. A count or a total takes a block's sum where its range covers
//! the block, and adds the entries one by one where it does not. These decisions are what makes each entry of the range
//! count once.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many entries a summary block holds. The last block of a section may hold fewer.
pub(super) const BLOCK: usize = 128;

/// The entries of one block that lie in a range.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Clip {
    pub first: usize,
    pub past: usize,
    /// They are all the entries of the block.
    pub whole: bool,
}

/// Bounds of the entries of one block, of either sign.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Reach {
    pub first_at: u64,
    pub last_at: u64,
    /// Every slice the block holds was written by then or later.
    pub first_system: i64,
    pub from: i64,
    pub to: i64,
    pub last_expiry: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn covers(clip: Clip, at: int) -> bool { clip.first <= at < clip.past }

/// The block that holds the entry at `at`.
pub(super) open spec fn block_of(at: int) -> int { at / 128 }

/// Where the part of block `index` in `first..` starts.
pub open spec fn clip_first(index: int, first: int) -> int { if index * 128 < first { first } else { index * 128 } }

/// Where the part of block `index` in `..past` ends.
pub open spec fn clip_past(index: int, past: int) -> int { if index * 128 + 128 < past { index * 128 + 128 } else { past } }

/// The part of block `index` in `first..past`, of a section of `len` entries.
pub(super) open spec fn clipped(clip: Clip, index: int, first: int, past: int, len: int) -> bool {
    &&& forall|at: int| #[trigger] covers(clip, at) == (first <= at < past && block_of(at) == index)
    &&& clip.first == clip_first(index, first)
    &&& clip.past == clip_past(index, past)
    &&& clip.first < clip.past
    &&& clip.past <= len
    &&& clip.whole == (forall|at: int| 0 <= at < len && #[trigger] block_of(at) == index ==> first <= at < past)
}

impl Reach {
    pub(super) open spec fn holds(self, at: u64) -> bool { self.first_at <= at <= self.last_at }

    pub(super) open spec fn holds_slice(self, system: i64, from: i64, to: i64, expiry: i64) -> bool {
        self.first_system <= system && self.from <= from && to <= self.to && expiry <= self.last_expiry
    }
}

/// The positions do not fall.
pub(super) open spec fn ordered<T>(deltas: Seq<(u64, T)>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < deltas.len() ==> (#[trigger] deltas[i]).0 <= (#[trigger] deltas[j]).0
}

/// The prefix `end` holds the deltas at or below its position, and no other.
pub(super) open spec fn cuts<T>(deltas: Seq<(u64, T)>, prefix: (u64, usize)) -> bool {
    0 < prefix.1 <= deltas.len() && deltas[prefix.1 - 1].0 == prefix.0
        && forall|i: int| 0 <= i < deltas.len() ==> ((#[trigger] deltas[i]).0 <= prefix.0) == (i < prefix.1)
}

#[verifier::opaque]
spec fn all_cuts<T>(deltas: Seq<(u64, T)>, out: Seq<(u64, usize)>, taken: usize) -> bool {
    forall|k: int| 0 <= k < out.len() ==> cuts(deltas, #[trigger] out[k]) && out[k].1 <= taken
}

#[verifier::opaque]
spec fn strict_inc(out: Seq<(u64, usize)>) -> bool {
    forall|j: int, k: int| 0 <= j < k < out.len() ==> (#[trigger] out[j]).0 < (#[trigger] out[k]).0
}

#[verifier::opaque]
spec fn same_run<T>(deltas: Seq<(u64, T)>, out: Seq<(u64, usize)>) -> bool {
    &&& out.len() > 0 ==> forall|i: int| 0 <= i < out[0].1 ==> (#[trigger] deltas[i]).0 == out[0].0
    &&& forall|k: int, i: int| 0 < k < out.len() && out[k - 1].1 <= i < out[k].1
        ==> (#[trigger] deltas[i]).0 == (#[trigger] out[k]).0
}

#[verifier::opaque]
spec fn prefixes_inv<T>(deltas: Seq<(u64, T)>, out: Seq<(u64, usize)>, taken: usize) -> bool {
    &&& ordered(deltas)
    &&& taken <= deltas.len()
    &&& all_cuts(deltas, out, taken)
    &&& strict_inc(out)
    &&& out.len() == 0 ==> forall|i: int| 0 <= i < taken ==> (#[trigger] deltas[i]).0 == deltas[0].0
    &&& out.len() > 0 ==> forall|i: int| out[out.len() - 1].1 <= i < taken
        ==> (#[trigger] deltas[i]).0 == deltas[taken - 1].0
    &&& taken == deltas.len() && taken > 0 ==> out.len() > 0 && out[out.len() - 1].1 == taken
    &&& 0 < taken < deltas.len() && (out.len() == 0 || out[out.len() - 1].1 < taken)
        ==> deltas[taken as int].0 == deltas[taken - 1].0
    &&& same_run(deltas, out)
}

proof fn prefixes_init<T>(deltas: Seq<(u64, T)>)
    requires ordered(deltas),
    ensures prefixes_inv(deltas, Seq::empty(), 0),
{
    reveal(all_cuts);
    reveal(strict_inc);
    reveal(same_run);
    reveal(prefixes_inv);
}

proof fn prefixes_step_push<T>(deltas: Seq<(u64, T)>, prev: Seq<(u64, usize)>, taken: usize, at: u64)
    requires
        0 < taken <= deltas.len(),
        prefixes_inv(deltas, prev, (taken - 1) as usize),
        deltas[taken - 1].0 == at,
        taken == deltas.len() || deltas[taken as int].0 != at,
    ensures
        prefixes_inv(deltas, prev.push((at, taken)), taken),
{
    reveal(prefixes_inv);
    let out = prev.push((at, taken));
    assert(all_cuts(deltas, out, taken)) by {
        reveal(all_cuts);
        assert forall|i: int| 0 <= i < deltas.len() implies ((#[trigger] deltas[i]).0 <= at) == (i < taken) by {
            if i < taken {
                assert(deltas[i].0 <= deltas[taken - 1].0);
            } else {
                assert(deltas[taken - 1].0 <= deltas[taken as int].0);
                assert(deltas[taken as int].0 <= deltas[i].0);
            }
        }
        assert(cuts(deltas, (at, taken)));
        assert forall|k: int| 0 <= k < out.len() implies cuts(deltas, #[trigger] out[k]) && out[k].1 <= taken by {
            if k < prev.len() { assert(out[k] == prev[k]); }
        }
    }
    assert(strict_inc(out)) by {
        reveal(strict_inc);
        reveal(all_cuts);
        assert forall|j: int, k: int| 0 <= j < k < out.len() implies (#[trigger] out[j]).0 < (#[trigger] out[k]).0 by {
            if k < prev.len() {
                assert(out[j] == prev[j] && out[k] == prev[k]);
            } else {
                assert(out[j] == prev[j]);
                assert(cuts(deltas, prev[j]));
                assert(prev[j].1 <= taken - 1);
                assert(deltas[taken - 1].0 > prev[j].0);
            }
        }
    }
    assert(same_run(deltas, out)) by {
        reveal(same_run);
        if prev.len() == 0 {
            assert forall|i: int| 0 <= i < out[0].1 implies (#[trigger] deltas[i]).0 == out[0].0 by {
                if i < taken - 1 {
                    assert(deltas[i].0 == deltas[0].0);
                    assert(deltas[taken - 1].0 == deltas[taken - 2].0);
                    assert(deltas[taken - 2].0 == deltas[0].0);
                }
            }
        } else {
            assert(out[0] == prev[0]);
            assert forall|i: int| 0 <= i < out[0].1 implies (#[trigger] deltas[i]).0 == out[0].0 by {}
            assert forall|k: int, i: int| 0 < k < out.len() && out[k - 1].1 <= i < out[k].1
                implies (#[trigger] deltas[i]).0 == (#[trigger] out[k]).0 by {
                if k < prev.len() {
                    assert(out[k] == prev[k] && out[k - 1] == prev[k - 1]);
                } else {
                    assert(out[k - 1] == prev[prev.len() - 1]);
                    if i < taken - 1 {
                        assert(deltas[i].0 == deltas[taken - 2].0);
                        assert(deltas[taken - 1].0 == deltas[taken - 2].0);
                    }
                }
            }
        }
    }
}

proof fn prefixes_step_skip<T>(deltas: Seq<(u64, T)>, prev: Seq<(u64, usize)>, taken: usize, at: u64)
    requires
        0 < taken < deltas.len(),
        prefixes_inv(deltas, prev, (taken - 1) as usize),
        deltas[taken - 1].0 == at,
        deltas[taken as int].0 == at,
    ensures
        prefixes_inv(deltas, prev, taken),
{
    reveal(prefixes_inv);
    assert(all_cuts(deltas, prev, taken)) by { reveal(all_cuts); }
    if prev.len() == 0 {
        assert forall|i: int| 0 <= i < taken implies (#[trigger] deltas[i]).0 == deltas[0].0 by {
            if i == taken - 1 && taken > 1 {
                assert(deltas[taken - 1].0 == deltas[taken - 2].0);
                assert(deltas[taken - 2].0 == deltas[0].0);
            }
        }
    } else {
        assert forall|i: int| prev[prev.len() - 1].1 <= i < taken
            implies (#[trigger] deltas[i]).0 == deltas[taken - 1].0 by {
            if i < taken - 1 {
                assert(deltas[i].0 == deltas[taken - 2].0);
                assert(deltas[taken - 1].0 == deltas[taken - 2].0);
            }
        }
    }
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Reach {
    /// The bounds of no entry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|at: u64| !#[trigger] out.holds(at),
            forall|system: i64, from: i64, to: i64, expiry: i64|
                from <= to ==> !#[trigger] out.holds_slice(system, from, to, expiry),
    ))]
    pub(super) fn nothing() -> Self {
        Self { first_at: u64::MAX, last_at: 0, first_system: i64::MAX, from: i64::MAX, to: i64::MIN, last_expiry: i64::MIN }
    }

    /// Takes the position of an entry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.holds(at),
            forall|other: u64| self.holds(other) ==> #[trigger] out.holds(other),
            forall|system: i64, from: i64, to: i64, expiry: i64|
                #[trigger] out.holds_slice(system, from, to, expiry) == self.holds_slice(system, from, to, expiry),
    ))]
    pub(super) fn with(self, at: u64) -> Self {
        Self {
            first_at: if at < self.first_at { at } else { self.first_at },
            last_at: if self.last_at < at { at } else { self.last_at },
            ..self
        }
    }

    /// Takes the slice of an entry whose version and edit were both written by `system`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.holds_slice(system, from, to, expiry),
            forall|at: u64| #[trigger] out.holds(at) == self.holds(at),
            forall|s: i64, f: i64, t: i64, e: i64| self.holds_slice(s, f, t, e) ==> #[trigger] out.holds_slice(s, f, t, e),
    ))]
    pub(super) fn with_slice(self, system: i64, from: i64, to: i64, expiry: i64) -> Self {
        Self {
            first_system: if system < self.first_system { system } else { self.first_system },
            from: if from < self.from { from } else { self.from },
            to: if self.to < to { to } else { self.to },
            last_expiry: if self.last_expiry < expiry { expiry } else { self.last_expiry },
            ..self
        }
    }
}

/// Where the sum of a block is kept: once for each position its deltas have, after the last delta of that position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(deltas@),
    ensures
        forall|k: int| 0 <= k < out@.len() ==> cuts(deltas@, #[trigger] out@[k]),
        forall|j: int, k: int| 0 <= j < k < out@.len() ==> (#[trigger] out@[j]).0 < (#[trigger] out@[k]).0,
        deltas@.len() > 0 ==> out@.len() > 0 && out@[out@.len() - 1].1 == deltas@.len(),
        out@.len() > 0 ==> forall|i: int| 0 <= i < out@[0].1 ==> (#[trigger] deltas@[i]).0 == out@[0].0,
        forall|k: int, i: int| 0 < k < out@.len() && out@[k - 1].1 <= i < out@[k].1
            ==> (#[trigger] deltas@[i]).0 == (#[trigger] out@[k]).0,
))]
pub(super) fn prefixes<T>(deltas: &[(u64, T)]) -> Vec<(u64, usize)> {
    let mut out: Vec<(u64, usize)> = Vec::new();
    let mut taken = 0;
    #[cfg(verus_keep_ghost)]
    proof! { prefixes_init(deltas@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            taken <= deltas@.len(),
            prefixes_inv(deltas@, out@, taken),
        decreases deltas@.len() - taken,
    ))]
    while taken < deltas.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost prev = out@; }
        let at = deltas[taken].0;
        taken += 1;
        if taken == deltas.len() || deltas[taken].0 != at { out.push((at, taken)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            if out@.len() > prev.len() && (taken == deltas.len() || deltas[taken as int].0 != at) {
                prefixes_step_push(deltas@, prev, taken, at);
            } else if out@.len() == prev.len() && taken < deltas.len() && deltas[taken as int].0 == at {
                prefixes_step_skip(deltas@, prev, taken, at);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(prefixes_inv);
        reveal(all_cuts);
        reveal(strict_inc);
        reveal(same_run);
    }
    out
}

/// How many of the prefixes lie at or below the cut. The last of them holds what stands there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(prefixes@),
    ensures
        out <= prefixes@.len(),
        forall|i: int| 0 <= i < prefixes@.len() ==> ((#[trigger] prefixes@[i]).0 <= cut) == (i < out),
))]
pub(super) fn standing<T>(prefixes: &[(u64, T)], cut: u64) -> usize {
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (prefix.0 <= cut)))]
        |prefix: &(u64, T)| -> bool { prefix.0 <= cut }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|prefix: (u64, T)| prefix.0 <= cut) }
    let standing = cut::partition_point(prefixes, test);
    standing
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prefix_is_kept_after_the_last_delta_of_each_position() {
        assert_eq!(prefixes::<()>(&[]), []);
        let deltas = [(2, 'a'), (2, 'b'), (5, 'c'), (9, 'd'), (9, 'e')];
        let kept = prefixes(&deltas);
        assert_eq!(kept, [(2, 2), (5, 3), (9, 5)]);
        for cut in 0..=10 {
            let taken = standing(&kept, cut).checked_sub(1).map_or(0, |last| kept[last].1);
            assert_eq!(taken, deltas.iter().filter(|(at, _)| *at <= cut).count(), "{cut}");
        }
    }

    #[test]
    fn the_reach_of_a_block_bounds_each_entry_it_took() {
        let taken = Reach::nothing().with(7).with_slice(4, -3, 2, 9).with(5).with_slice(6, 1, 8, 3);
        assert_eq!(taken, Reach { first_at: 5, last_at: 7, first_system: 4, from: -3, to: 8, last_expiry: 9 });
    }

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
