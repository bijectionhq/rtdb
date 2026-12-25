//! What a version holds after an edit, from what the edit ended and what survived.

use super::valid_coverage::{held, inside, separate};
use super::ended::{after, ended, met, one, Ended};
use vstd::prelude::*;

verus! {

pub open spec fn covered(lo: i64, hi: i64, at: int) -> bool { lo <= at < hi }

/// The edit takes from the version the instants it covers, and no other. Link area `ended_slices` reads this in Lean.
// lean-link: ended_slices = RTDB.Read.PairedEntries.Takes
pub open spec fn takes(before: spec_fn(int) -> bool, after: spec_fn(int) -> bool, covers: spec_fn(int) -> bool) -> bool {
    forall|at: int| #[trigger] after(at) == (before(at) && !covers(at))
}

/// The slices before the ended ones lie before the edit, and the slices after them lie after it.
proof fn beside(slices: Seq<(i64, i64)>, part: Ended, lo: i64, hi: i64)
    requires
        separate(slices), lo < hi, part.start < part.end <= slices.len(),
        forall|i: int| 0 <= i < slices.len() ==> met(#[trigger] slices[i], lo, hi) == (part.start <= i < part.end),
    ensures
        forall|i: int| 0 <= i < part.start ==> (#[trigger] slices[i]).1 <= lo,
        forall|i: int| part.end <= i < slices.len() ==> hi <= (#[trigger] slices[i]).0,
        slices[part.start as int].0 < hi, lo < slices[part.start as int].1,
        slices[part.end - 1].0 < hi, lo < slices[part.end - 1].1,
{
    assert(met(slices[part.start as int], lo, hi));
    assert(met(slices[part.end - 1], lo, hi));
    assert forall|i: int| 0 <= i < part.start implies (#[trigger] slices[i]).1 <= lo by {
        assert(!met(slices[i], lo, hi));
        assert(slices[i].1 < slices[part.start as int].0);
        assert(slices[i].0 < slices[i].1);
    }
    assert forall|i: int| part.end <= i < slices.len() implies hi <= (#[trigger] slices[i]).0 by {
        assert(!met(slices[i], lo, hi));
        assert(slices[part.end - 1].1 < slices[i].0);
        assert(slices[i].0 < slices[i].1);
    }
}

#[verifier::rlimit(30)]
proof fn leaves(slices: Seq<(i64, i64)>, part: Ended, lo: i64, hi: i64)
    requires
        separate(slices), lo < hi, part.start < part.end <= slices.len(),
        forall|i: int| 0 <= i < slices.len() ==> met(#[trigger] slices[i], lo, hi) == (part.start <= i < part.end),
        part.left == (if slices[part.start as int].0 < lo { Some((slices[part.start as int].0, lo)) } else { None }),
        part.right == (if hi < slices[part.end - 1].1 { Some((hi, slices[part.end - 1].1)) } else { None }),
    ensures
        separate(after(slices, part)),
        forall|at: int| #[trigger] held(after(slices, part), at) == (held(slices, at) && !covered(lo, hi, at)),
{
    beside(slices, part, lo, hi);
    let left = after(slices, part);
    let first = part.start as int;
    let last = part.end - 1;
    let middle = first + one(part.left).len();
    let tail = middle + one(part.right).len();
    let shift = part.end - tail;
    assert forall|i: int| 0 <= i < left.len() implies #[trigger] left[i] == (
        if i < first { slices[i] } else if i < middle { (slices[first].0, lo) }
        else if i < tail { (hi, slices[last].1) } else { slices[i + shift] }) by {}
    assert forall|i: int| 0 <= i < left.len() implies (#[trigger] left[i]).0 < left[i].1 by {
        if i < first { assert(slices[i].0 < slices[i].1); }
        if i >= tail { assert(slices[i + shift].0 < slices[i + shift].1); }
    }
    assert forall|i: int, j: int| 0 <= i < j < left.len() implies (#[trigger] left[i]).1 < (#[trigger] left[j]).0 by {
        if i < first {
            assert(slices[i].1 <= lo && slices[i].1 < slices[first].0);
            if j < first { assert(slices[i].1 < slices[j].0); }
            if j >= tail { assert(hi <= slices[j + shift].0); }
        } else if j >= tail {
            assert(hi <= slices[j + shift].0 && slices[last].1 < slices[j + shift].0);
            if i >= tail { assert(slices[i + shift].1 < slices[j + shift].0); }
        }
    }
    assert forall|at: int| #[trigger] held(left, at) == (held(slices, at) && !covered(lo, hi, at)) by {
        if held(left, at) {
            let i = choose|i: int| 0 <= i < left.len() && #[trigger] inside(left[i], at);
            if i < first { assert(inside(slices[i], at)); }
            else if i < middle { assert(inside(slices[first], at)); }
            else if i < tail { assert(inside(slices[last], at)); }
            else { assert(inside(slices[i + shift], at)); }
        }
        if held(slices, at) && !covered(lo, hi, at) {
            let i = choose|i: int| 0 <= i < slices.len() && #[trigger] inside(slices[i], at);
            if i < first { assert(inside(left[i], at)); }
            else if i > last { assert(left[i - shift] == slices[i]); assert(inside(left[i - shift], at)); }
            else if at < lo {
                if first < i { assert(slices[first].1 < slices[i].0); }
                assert(inside(left[first], at));
            } else {
                if i < last { assert(slices[i].1 < slices[last].0); }
                assert(inside(left[middle], at));
            }
        }
    }
}

/// ENDED-SLICES-1: the version holds afterwards each instant it held that the edit does not cover, and no other. So the
/// slices retracted, less the slices asserted, are exactly the instants the edit took.
fn an_edit_takes_exactly_what_it_covers(slices: &[(i64, i64)], lo: i64, hi: i64) -> (out: Option<Ended>)
    requires separate(slices@),
    ensures
        match out {
            Some(part) => separate(after(slices@, part))
                && forall|at: int| #[trigger] held(after(slices@, part), at) == (held(slices@, at) && !covered(lo, hi, at)),
            None => forall|at: int| #[trigger] covered(lo, hi, at) ==> !held(slices@, at),
        },
        takes(
            |at: int| held(slices@, at),
            |at: int| held(match out { Some(part) => after(slices@, part), None => slices@ }, at),
            |at: int| covered(lo, hi, at),
        ),
{
    let out = ended(slices, lo, hi);
    proof {
        match out {
            Some(part) => leaves(slices@, part, lo, hi),
            None => {
                assert forall|at: int| #[trigger] covered(lo, hi, at) implies !held(slices@, at) by {
                    if held(slices@, at) {
                        let i = choose|i: int| 0 <= i < slices@.len() && #[trigger] inside(slices@[i], at);
                        assert(met(slices@[i], lo, hi));
                    }
                }
            }
        }
    }
    out
}

/// ENDED-SLICES-2: an edit ends all of a version when nothing is left of it, which is when an entry with no slice in its
/// key is retracted.
fn a_version_ends_when_nothing_is_left(slices: &[(i64, i64)], lo: i64, hi: i64) -> (out: bool)
    requires separate(slices@), slices@.len() > 0,
    ensures out ==> forall|at: int| #[trigger] held(slices@, at) ==> covered(lo, hi, at),
{
    let Some(part) = ended(slices, lo, hi) else { return false; };
    let whole = part.whole(slices.len());
    proof {
        leaves(slices@, part, lo, hi);
        if whole {
            assert(after(slices@, part).len() == 0);
            assert forall|at: int| #[trigger] held(slices@, at) implies covered(lo, hi, at) by {
                assert(!held(after(slices@, part), at));
            }
        }
    }
    whole
}

}
