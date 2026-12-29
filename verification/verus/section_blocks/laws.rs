use crate::blocks::{block_of, clip_first, clip_past, ordered, prefixes, shown, standing, Reach};
use crate::clock::{before, earliest, expiry_boundary, moving_boundary, shown_moving};
use vstd::prelude::*;

verus! {

/// What the entries at `lo..hi` add up to, where `value` is what each one adds.
#[verifier::opaque]
pub open spec fn sum(value: spec_fn(int) -> int, lo: int, hi: int) -> int
    decreases hi - lo,
{
    if hi <= lo { 0 } else { sum(value, lo, hi - 1) + value(hi - 1) }
}

/// What the clips of the blocks `from..to` add up to.
#[verifier::opaque]
pub open spec fn block_sum(value: spec_fn(int) -> int, first: int, past: int, from: int, to: int) -> int
    decreases to - from,
{
    if to <= from {
        0
    } else {
        block_sum(value, first, past, from, to - 1) + sum(value, clip_first(to - 1, first), clip_past(to - 1, past))
    }
}

/// What an entry adds to a count at the cut.
// lean-link: section_blocks = RTDB.Read.SignedCount.weight
pub open spec fn weight(cut: u64, written: u64, asserts: bool) -> int {
    if written <= cut { if asserts { 1 } else { -1 } } else { 0 }
}

/// What the entries add to a count at the cut. Link area `section_blocks` reads this in Lean.
#[verifier::opaque]
// lean-link: section_blocks = RTDB.Read.SignedCount.total
pub open spec fn total(cut: u64, entries: Seq<(u64, bool)>) -> int
    decreases entries.len(),
{
    if entries.len() == 0 { 0 } else { weight(cut, entries[0].0, entries[0].1) + total(cut, entries.drop_first()) }
}

proof fn sums_join(value: spec_fn(int) -> int, lo: int, mid: int, hi: int)
    requires lo <= mid <= hi,
    ensures sum(value, lo, mid) + sum(value, mid, hi) == sum(value, lo, hi),
    decreases hi - mid,
{
    reveal_with_fuel(sum, 1);
    if mid < hi { sums_join(value, lo, mid, hi - 1); }
}

proof fn blocks_so_far(value: spec_fn(int) -> int, first: int, past: int, to: int)
    requires 0 <= first < past, block_of(first) < to <= block_of(past - 1) + 1,
    ensures block_sum(value, first, past, block_of(first), to) == sum(value, first, clip_past(to - 1, past)),
    decreases to,
{
    reveal_with_fuel(block_sum, 1);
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

proof fn range_so_far(value: spec_fn(int) -> int, cut: u64, section: Seq<(u64, bool)>, lo: int, past: int)
    requires
        0 <= lo <= past <= section.len(),
        forall|i: int| 0 <= i < section.len() ==> #[trigger] value(i) == weight(cut, section[i].0, section[i].1),
    ensures sum(value, lo, past) == total(cut, section.subrange(lo, past)),
    decreases past - lo,
{
    reveal_with_fuel(sum, 1);
    reveal_with_fuel(total, 1);
    let range = section.subrange(lo, past);
    if lo < past {
        range_so_far(value, cut, section, lo + 1, past);
        sums_join(value, lo, lo + 1, past);
        assert(sum(value, lo, lo) == 0);
        assert(sum(value, lo, lo + 1) == value(lo));
        assert(range[0] == section[lo]);
        assert(range.drop_first() =~= section.subrange(lo + 1, past));
    } else {
        assert(range.len() == 0);
    }
}

// LAW SECTION-BLOCKS-5. A count taken block by block is the signed total of the entries of its range.
pub(crate) proof fn a_count_adds_the_signs_of_its_range(
    value: spec_fn(int) -> int, cut: u64, section: Seq<(u64, bool)>, first: int, past: int,
)
    requires
        0 <= first < past <= section.len(),
        forall|i: int| 0 <= i < section.len() ==> #[trigger] value(i) == weight(cut, section[i].0, section[i].1),
    ensures
        block_sum(value, first, past, block_of(first), block_of(past - 1) + 1) == total(cut, section.subrange(first, past)),
{
    the_blocks_add_up_to_the_range(value, first, past);
    range_so_far(value, cut, section, first, past);
}

// LAW SECTION-BLOCKS-6. A kept sum knows no cut: it adds every sign of its entries. Over the entries that stand at the cut
// (SECTION-BLOCKS-3) that is the total of the whole block there.
pub(crate) proof fn what_stands_adds_up(cut: u64, entries: Seq<(u64, bool)>, taken: int)
    requires
        0 <= taken <= entries.len(),
        forall|i: int| 0 <= i < entries.len() ==> ((#[trigger] entries[i]).0 <= cut) == (i < taken),
    ensures total(u64::MAX, entries.subrange(0, taken)) == total(cut, entries),
    decreases entries.len(),
{
    reveal_with_fuel(total, 1);
    let kept = entries.subrange(0, taken);
    if entries.len() == 0 {
        assert(kept.len() == 0);
    } else {
        let rest = entries.drop_first();
        let left: int = if taken > 0 { taken - 1 } else { 0 };
        assert((entries[0].0 <= cut) == (0 < taken));
        assert forall|i: int| 0 <= i < rest.len() implies ((#[trigger] rest[i]).0 <= cut) == (i < left) by {
            assert(rest[i] == entries[i + 1]);
        }
        what_stands_adds_up(cut, rest, left);
        if taken > 0 {
            assert(kept[0] == entries[0]);
            assert(kept.drop_first() =~= rest.subrange(0, left));
        } else {
            assert(kept.len() == 0);
            assert(rest.subrange(0, left).len() == 0);
        }
    }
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
            assert(deltas@[0].0 <= cut);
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

/// An entry of either sign, as a total reads its clock.
pub struct Timed { pub asserts: bool, pub from: i64, pub to: i64, pub expiry: i64 }

/// What the first `count` entries add up to at `clock`, for a read of the one valid instant that moves with the clock.
#[verifier::opaque]
pub(crate) open spec fn moving_total(entries: Seq<Timed>, count: int, live_at: int, valid_at: int, clock: int) -> int
    decreases count,
{
    if count <= 0 {
        0
    } else {
        let entry = entries[count - 1];
        let adds = shown_moving(entry.from as int, entry.to as int, entry.expiry as int, live_at, valid_at, clock);
        moving_total(entries, count - 1, live_at, valid_at, clock) + if entry.asserts { adds } else { -adds }
    }
}

/// What the first `count` entries add up to at `clock`, for a read of the fixed window `from..to`.
#[verifier::opaque]
pub(crate) open spec fn fixed_total(entries: Seq<Timed>, count: int, from: int, to: int, clock: int) -> int
    decreases count,
{
    if count <= 0 {
        0
    } else {
        let entry = entries[count - 1];
        let adds = shown(entry.from as int, entry.to as int, from, to, clock, entry.expiry as int);
        fixed_total(entries, count - 1, from, to, clock) + if entry.asserts { adds } else { -adds }
    }
}

// LAW SECTION-BLOCKS-7. A moving total stays the same at every clock before the instant that it names, and the instant
// comes after the read. The entries of both signs name one, so what they net to need not be known. `total_boundary` folds
// the same two functions over the entries that it counts.
pub(crate) fn a_moving_total_stands_until_its_boundary(entries: &[Timed], valid_at: i64, live_at: i64) -> (out: Option<i64>)
    ensures
        out is Some ==> live_at < out->0,
        forall|clock: int| #![trigger moving_total(entries@, entries@.len() as int, live_at as int, valid_at as int, clock)]
            before(out, live_at as int, valid_at as int, clock) ==>
                moving_total(entries@, entries@.len() as int, live_at as int, valid_at as int, clock)
                    == moving_total(entries@, entries@.len() as int, live_at as int, valid_at as int, live_at as int),
{
    proof { reveal_with_fuel(moving_total, 1); }
    let mut out: Option<i64> = None;
    let mut i = 0;
    while i < entries.len()
        invariant
            i <= entries@.len(),
            out is Some ==> live_at < out->0,
            forall|clock: int| #![trigger moving_total(entries@, i as int, live_at as int, valid_at as int, clock)]
                before(out, live_at as int, valid_at as int, clock) ==>
                    moving_total(entries@, i as int, live_at as int, valid_at as int, clock)
                        == moving_total(entries@, i as int, live_at as int, valid_at as int, live_at as int),
        decreases entries@.len() - i,
    {
        let entry = &entries[i];
        let next = moving_boundary(entry.from, entry.to, entry.expiry, valid_at, live_at);
        let ghost earlier = out;
        out = earliest(out, next);
        proof {
            reveal_with_fuel(moving_total, 1);
            let (live, valid) = (live_at as int, valid_at as int);
            assert forall|clock: int| before(out, live, valid, clock) implies
                #[trigger] moving_total(entries@, i + 1, live, valid, clock) == moving_total(entries@, i + 1, live, valid, live) by {
                assert(before(earlier, live, valid, clock));
                assert(before(next, live, valid, clock));
                assert(moving_total(entries@, i as int, live, valid, clock) == moving_total(entries@, i as int, live, valid, live));
                assert(shown_moving(entry.from as int, entry.to as int, entry.expiry as int, live, valid, clock)
                    == shown_moving(entry.from as int, entry.to as int, entry.expiry as int, live, valid, live));
            }
        }
        i += 1;
    }
    out
}

// LAW SECTION-BLOCKS-8. A total over a fixed window stays the same until the earliest expiry of the entries that are live at
// the read. An entry that had expired before adds nothing at any later clock.
pub(crate) fn a_fixed_total_stands_until_its_boundary(entries: &[Timed], from: i64, to: i64, live_at: i64) -> (out: Option<i64>)
    ensures
        out is Some ==> live_at < out->0,
        forall|clock: int| #![trigger fixed_total(entries@, entries@.len() as int, from as int, to as int, clock)]
            live_at <= clock < i64::MAX && (out is Some ==> clock < out->0) ==>
                fixed_total(entries@, entries@.len() as int, from as int, to as int, clock)
                    == fixed_total(entries@, entries@.len() as int, from as int, to as int, live_at as int),
{
    proof { reveal_with_fuel(fixed_total, 1); }
    let mut out: Option<i64> = None;
    let mut i = 0;
    while i < entries.len()
        invariant
            i <= entries@.len(),
            out is Some ==> live_at < out->0,
            forall|clock: int| #![trigger fixed_total(entries@, i as int, from as int, to as int, clock)]
                live_at <= clock < i64::MAX && (out is Some ==> clock < out->0) ==>
                    fixed_total(entries@, i as int, from as int, to as int, clock)
                        == fixed_total(entries@, i as int, from as int, to as int, live_at as int),
        decreases entries@.len() - i,
    {
        let entry = &entries[i];
        let next = if live_at < entry.expiry { expiry_boundary(entry.expiry) } else { None };
        out = earliest(out, next);
        proof {
            reveal_with_fuel(fixed_total, 1);
            let (from, to, live) = (from as int, to as int, live_at as int);
            assert forall|clock: int| live <= clock < i64::MAX && (out is Some ==> clock < out->0) implies
                #[trigger] fixed_total(entries@, i + 1, from, to, clock) == fixed_total(entries@, i + 1, from, to, live) by {
                assert(fixed_total(entries@, i as int, from, to, clock) == fixed_total(entries@, i as int, from, to, live));
                assert(shown(entry.from as int, entry.to as int, from, to, clock, entry.expiry as int)
                    == shown(entry.from as int, entry.to as int, from, to, live, entry.expiry as int));
            }
        }
        i += 1;
    }
    out
}

}
