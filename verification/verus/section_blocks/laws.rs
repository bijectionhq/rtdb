use crate::blocks::{block_of, clip_first, clip_past, ordered, prefixes, shown, standing, Reach};
use vstd::prelude::*;

verus! {

/// What the entries at `lo..hi` add up to, where `value` is what each one adds.
pub open spec fn sum(value: spec_fn(int) -> int, lo: int, hi: int) -> int
    decreases hi - lo,
{
    if hi <= lo { 0 } else { sum(value, lo, hi - 1) + value(hi - 1) }
}

/// What the clips of the blocks `from..to` add up to.
pub open spec fn block_sum(value: spec_fn(int) -> int, first: int, past: int, from: int, to: int) -> int
    decreases to - from,
{
    if to <= from {
        0
    } else {
        block_sum(value, first, past, from, to - 1) + sum(value, clip_first(to - 1, first), clip_past(to - 1, past))
    }
}

proof fn sums_join(value: spec_fn(int) -> int, lo: int, mid: int, hi: int)
    requires lo <= mid <= hi,
    ensures sum(value, lo, mid) + sum(value, mid, hi) == sum(value, lo, hi),
    decreases hi - mid,
{
    if mid < hi { sums_join(value, lo, mid, hi - 1); }
}

proof fn blocks_so_far(value: spec_fn(int) -> int, first: int, past: int, to: int)
    requires 0 <= first < past, block_of(first) < to <= block_of(past - 1) + 1,
    ensures block_sum(value, first, past, block_of(first), to) == sum(value, first, clip_past(to - 1, past)),
    decreases to,
{
    let from = block_of(first);
    if to - 1 == from {
        assert(block_sum(value, first, past, from, from) == 0);
        assert(clip_first(from, first) == first);
    } else {
        blocks_so_far(value, first, past, to - 1);
        assert(clip_past(to - 2, past) == (to - 1) * 128);
        assert(clip_first(to - 1, first) == (to - 1) * 128);
        sums_join(value, first, (to - 1) * 128, clip_past(to - 1, past));
    }
}

// LAW SECTION-BLOCKS-1. Adding a range block by block counts each of its entries once: the clips of its blocks add up to
// the range. A whole clip may take the block's stored sum, because it holds every entry of the block.
pub(crate) proof fn the_blocks_add_up_to_the_range(value: spec_fn(int) -> int, first: int, past: int)
    requires 0 <= first < past,
    ensures block_sum(value, first, past, block_of(first), block_of(past - 1) + 1) == sum(value, first, past),
{
    let to = block_of(past - 1) + 1;
    blocks_so_far(value, first, past, to);
    assert(clip_past(to - 1, past) == past);
}

// LAW SECTION-BLOCKS-2. A block may be skipped by its bounds. Where they show nothing, no slice inside them that expires
// no later is shown.
pub(crate) proof fn a_skipped_block_shows_nothing(
    from: int, to: int, expiry: int, block_from: int, block_to: int, last_expiry: int, window_from: int, window_to: int, now: int,
)
    requires block_from <= from, to <= block_to, expiry <= last_expiry,
    ensures shown(from, to, window_from, window_to, now, expiry) > 0
        ==> shown(block_from, block_to, window_from, window_to, now, last_expiry) > 0,
{}

// LAW SECTION-BLOCKS-3. The sum a block answers a cut with is over the entries at or below the cut, and over no other.
// `prefixes` says after which entries the sum so far is kept, and `standing` which of the kept sums answers.
pub(crate) fn a_kept_sum_holds_what_stands_at_the_cut(deltas: &[(u64, i64)], cut: u64) -> (taken: usize)
    requires ordered(deltas@),
    ensures taken <= deltas@.len(), forall|i: int| 0 <= i < deltas@.len() ==> ((#[trigger] deltas@[i]).0 <= cut) == (i < taken),
{
    let kept = prefixes(deltas);
    proof {
        assert forall|i: int, j: int| 0 <= i <= j < kept@.len() implies (#[trigger] kept@[i]).0 <= (#[trigger] kept@[j]).0 by {
            if i < j { assert(kept@[i].0 < kept@[j].0); }
        }
    }
    let count = standing(&kept, cut);
    if count == 0 {
        proof {
            assert forall|i: int| 0 <= i < deltas@.len() implies (#[trigger] deltas@[i]).0 > cut by {
                assert(kept@[0].0 > cut);
                assert(0 < kept@[0].1);
                assert(deltas@[0].0 == kept@[0].0);
                assert(deltas@[0].0 <= deltas@[i].0);
            }
        }
        0
    } else {
        let taken = kept[count - 1].1;
        proof {
            assert(kept@[count - 1].0 <= cut);
            assert forall|i: int| 0 <= i < deltas@.len() implies ((#[trigger] deltas@[i]).0 <= cut) == (i < taken) by {
                if i < taken {
                    assert(deltas@[i].0 <= kept@[count - 1].0);
                } else {
                    assert(taken < deltas@.len());
                    assert(count < kept@.len());
                    assert(kept@[count as int].0 > cut);
                    assert(kept@[count - 1].0 < kept@[count as int].0);
                    assert(deltas@[taken as int].0 > kept@[count - 1].0);
                    assert(deltas@[kept@[count as int].1 - 1].0 == kept@[count as int].0);
                    assert(taken < kept@[count as int].1);
                    assert(deltas@[taken as int].0 == kept@[count as int].0);
                    assert(deltas@[taken as int].0 <= deltas@[i].0);
                }
            }
        }
        taken
    }
}

// LAW SECTION-BLOCKS-4. The bounds of a block hold every entry it took, so a block that its bounds skip holds nothing
// a reader would have found (SECTION-BLOCKS-2).
pub(crate) fn a_block_bounds_its_entries(entries: &[(u64, i64, i64, i64, i64)]) -> (reach: Reach)
    ensures forall|i: int| 0 <= i < entries@.len() ==> reach.holds((#[trigger] entries@[i]).0)
        && reach.holds_slice(entries@[i].1, entries@[i].2, entries@[i].3, entries@[i].4),
{
    let mut reach = Reach::nothing();
    let mut i = 0;
    while i < entries.len()
        invariant
            i <= entries@.len(),
            forall|j: int| 0 <= j < i ==> reach.holds((#[trigger] entries@[j]).0)
                && reach.holds_slice(entries@[j].1, entries@[j].2, entries@[j].3, entries@[j].4),
        decreases entries@.len() - i,
    {
        let entry = entries[i];
        reach = reach.with(entry.0).with_slice(entry.1, entry.2, entry.3, entry.4);
        i += 1;
    }
    reach
}

}
