//! The leaves that a spatial read seeks: which of a wider ring it has not sought, and what it has sought together.
//!
//! A leaf wrongly taken as sought is never read, so a point under it is missing from the page with no sign of it.
//! A shape has a posting for each cell of its cover, and a read fetches its row from one of them (`canonical_meeting`).
//! `verification/verus/leaf_cover` mounts this file. Lean `RTDB.Read.JoinPages.a_settled_ring_is_the_page` states when
//! the rings that were read decide the page.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Inclusive raw bounds of the leaf cells a typed point posting is keyed by.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LeafRange {
    pub first: u64,
    pub last: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn holds(range: LeafRange, leaf: u64) -> bool { range.first <= leaf && leaf <= range.last }

/// Whether one of `ranges` holds `leaf`.
pub open spec fn within(ranges: Seq<LeafRange>, leaf: u64) -> bool {
    exists|i: int| 0 <= i < ranges.len() && holds(#[trigger] ranges[i], leaf)
}

/// Ranges in ascending order, none empty and no two with a common leaf.
pub open spec fn disjoint(ranges: Seq<LeafRange>) -> bool {
    &&& forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).first <= ranges[i].last
    &&& forall|i: int, j: int| 0 <= i < j < ranges.len() ==> (#[trigger] ranges[i]).last < (#[trigger] ranges[j]).first
}

/// Ranges in the order of their first leaves, none empty.
pub open spec fn ascending(ranges: Seq<LeafRange>) -> bool {
    &&& forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).first <= ranges[i].last
    &&& forall|i: int, j: int| 0 <= i < j < ranges.len() ==> (#[trigger] ranges[i]).first <= (#[trigger] ranges[j]).first
}

/// A leaf that a shape's cover and the leaves of a read have in common.
pub open spec fn common(cover: Seq<LeafRange>, leaves: Seq<LeafRange>, leaf: u64) -> bool {
    within(cover, leaf) && within(leaves, leaf)
}

/// Whether `at` is the first common leaf, or there is none.
pub open spec fn meets_first(cover: Seq<LeafRange>, leaves: Seq<LeafRange>, at: Option<u64>) -> bool {
    match at {
        Some(first) => common(cover, leaves, first)
            && forall|leaf: u64| #[trigger] within(cover, leaf) && within(leaves, leaf) ==> first <= leaf,
        None => forall|leaf: u64| #[trigger] within(cover, leaf) ==> !within(leaves, leaf),
    }
}

/// Whether none of `ranges` is empty.
pub open spec fn filled(ranges: Seq<LeafRange>) -> bool {
    forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).first <= ranges[i].last
}

// lean-link: leaf_cover = RTDB.Read.JoinPages.settles
pub open spec fn settles_spec(reached: bool, lookahead_within: Option<bool>) -> bool {
    reached || match lookahead_within {
        Some(within_reach) => within_reach,
        None => false,
    }
}

pub proof fn pushed(ranges: Seq<LeafRange>, range: LeafRange, leaf: u64)
    ensures within(ranges.push(range), leaf) == (within(ranges, leaf) || holds(range, leaf)),
{
    let all = ranges.push(range);
    if within(ranges, leaf) {
        let i = choose|i: int| 0 <= i < ranges.len() && holds(#[trigger] ranges[i], leaf);
        assert(all[i] == ranges[i]);
    }
    if holds(range, leaf) { assert(all[ranges.len() as int] == range); }
    if within(all, leaf) {
        let i = choose|i: int| 0 <= i < all.len() && holds(#[trigger] all[i], leaf);
        if i < ranges.len() { assert(all[i] == ranges[i]); }
    }
}

pub proof fn taken(ranges: Seq<LeafRange>, n: int, leaf: u64)
    requires 0 <= n < ranges.len(),
    ensures within(ranges.take(n + 1), leaf) == (within(ranges.take(n), leaf) || holds(ranges[n], leaf)),
{
    assert(ranges.take(n + 1) =~= ranges.take(n).push(ranges[n]));
    pushed(ranges.take(n), ranges[n], leaf);
}

pub proof fn appended(ranges: Seq<LeafRange>, range: LeafRange)
    requires
        disjoint(ranges),
        range.first <= range.last,
        forall|i: int| 0 <= i < ranges.len() ==> (#[trigger] ranges[i]).last < range.first,
    ensures disjoint(ranges.push(range)),
{
    let all = ranges.push(range);
    assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).first <= all[i].last by {
        if i < ranges.len() { assert(all[i] == ranges[i]); }
    }
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies (#[trigger] all[i]).last < (#[trigger] all[j]).first by {
        assert(all[i] == ranges[i]);
        if j < ranges.len() { assert(all[j] == ranges[j]); }
    }
}

/// A leaf between two neighbours of a disjoint list is in none of it.
pub proof fn between(ranges: Seq<LeafRange>, at: int, leaf: u64)
    requires
        disjoint(ranges),
        0 <= at <= ranges.len(),
        forall|k: int| 0 <= k < at ==> (#[trigger] ranges[k]).last < leaf,
        at < ranges.len() ==> leaf < ranges[at].first,
    ensures !within(ranges, leaf),
{
    if within(ranges, leaf) {
        let i = choose|i: int| 0 <= i < ranges.len() && holds(#[trigger] ranges[i], leaf);
        if i > at { assert(ranges[at].last < ranges[i].first); }
    }
}

}

/// The parts of sorted disjoint `ranges` outside sorted disjoint `scanned`: each leaf of `ranges` is in the answer or
/// was scanned, and never both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires disjoint(ranges@), disjoint(scanned@),
    ensures
        disjoint(out@),
        forall|leaf: u64| #[trigger] within(out@, leaf) == (within(ranges@, leaf) && !within(scanned@, leaf)),
))]
pub fn uncovered(ranges: &[LeafRange], scanned: &[LeafRange]) -> Vec<LeafRange> {
    let mut left: Vec<LeafRange> = Vec::with_capacity(ranges.len());
    let mut at = 0usize;
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= ranges@.len(),
            at <= scanned@.len(),
            disjoint(ranges@),
            disjoint(scanned@),
            disjoint(left@),
            next < ranges@.len() ==> forall|k: int| 0 <= k < at ==> (#[trigger] scanned@[k]).last < ranges@[next as int].first,
            next < ranges@.len() ==> forall|i: int| 0 <= i < left@.len() ==> (#[trigger] left@[i]).last < ranges@[next as int].first,
            forall|leaf: u64| #[trigger] within(left@, leaf) == (within(ranges@.take(next as int), leaf) && !within(scanned@, leaf)),
        decreases ranges@.len() - next,
    ))]
    while next < ranges.len() {
        let range = ranges[next];
        let mut first = range.first;
        let mut open = true;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next < ranges@.len(),
                at <= scanned@.len(),
                range == ranges@[next as int],
                disjoint(scanned@),
                disjoint(left@),
                range.first <= first,
                open ==> first <= range.last,
                forall|k: int| 0 <= k < at ==> (#[trigger] scanned@[k]).last <= range.last,
                open ==> forall|k: int| 0 <= k < at ==> (#[trigger] scanned@[k]).last < first,
                forall|i: int| 0 <= i < left@.len() ==> (#[trigger] left@[i]).last <= range.last,
                open ==> forall|i: int| 0 <= i < left@.len() ==> (#[trigger] left@[i]).last < first,
                forall|leaf: u64| #[trigger] within(left@, leaf) == ((within(ranges@.take(next as int), leaf)
                    || (range.first <= leaf && (if open { leaf < first } else { leaf <= range.last })))
                    && !within(scanned@, leaf)),
            decreases scanned@.len() - at + (if open { 1int } else { 0int }),
        ))]
        while open && at < scanned.len() && scanned[at].first <= range.last {
            let done = scanned[at];
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = left@; let ghost low = first; let ghost here = at as int; }
            if done.first > first {
                let piece = LeafRange { first, last: done.first - 1 };
                #[cfg(verus_keep_ghost)]
                proof! { appended(left@, piece); }
                left.push(piece);
            }
            // One earlier ring can span several of these ranges, so it stays for the next one.
            if done.last >= range.last {
                open = false;
            } else {
                if done.last >= first { first = done.last + 1; }
                at += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(done == scanned@[here]);
                assert forall|leaf: u64| #[trigger] within(left@, leaf) == ((within(ranges@.take(next as int), leaf)
                    || (range.first <= leaf && (if open { leaf < first } else { leaf <= range.last })))
                    && !within(scanned@, leaf)) by {
                    assert(within(before, leaf) == ((within(ranges@.take(next as int), leaf)
                        || (range.first <= leaf && leaf < low)) && !within(scanned@, leaf)));
                    if done.first > low { pushed(before, LeafRange { first: low, last: (done.first - 1) as u64 }, leaf); }
                    if low <= leaf && leaf < done.first { between(scanned@, here, leaf); }
                    if done.first <= leaf && leaf <= done.last { assert(holds(scanned@[here], leaf)); }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = left@; }
        if open {
            let piece = LeafRange { first, last: range.last };
            #[cfg(verus_keep_ghost)]
            proof! { appended(left@, piece); }
            left.push(piece);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: u64| #[trigger] within(left@, leaf)
                == (within(ranges@.take(next + 1), leaf) && !within(scanned@, leaf)) by {
                taken(ranges@, next as int, leaf);
                assert(within(before, leaf) == ((within(ranges@.take(next as int), leaf)
                    || (range.first <= leaf && (if open { leaf < first } else { leaf <= range.last })))
                    && !within(scanned@, leaf)));
                if open {
                    pushed(before, LeafRange { first, last: range.last }, leaf);
                    if first <= leaf && leaf <= range.last { between(scanned@, at as int, leaf); }
                }
            }
            if next + 1 < ranges@.len() { assert(ranges@[next as int].last < ranges@[next + 1].first); }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(ranges@.take(next as int) =~= ranges@); }
    left
}

/// Ascending ranges with overlapping and adjacent ones joined. It names no leaf that `ranges` does not: a leaf id is odd,
/// so nothing lies between two ranges one apart, nor between two that are two apart after an odd bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(ranges@),
    ensures
        disjoint(out@),
        forall|leaf: u64| leaf % 2 == 1 ==> #[trigger] within(out@, leaf) == within(ranges@, leaf),
))]
pub fn joined(ranges: &[LeafRange]) -> Vec<LeafRange> {
    let mut merged: Vec<LeafRange> = Vec::with_capacity(ranges.len());
    if ranges.len() == 0 { return merged; }
    let mut open = ranges[0];
    let mut next = 1usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|leaf: u64| #[trigger] within(ranges@.take(1), leaf) == holds(open, leaf) by {
            taken(ranges@, 0, leaf);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= next <= ranges@.len(),
            ascending(ranges@),
            disjoint(merged@),
            open.first <= open.last,
            open.first <= ranges@[next - 1].first,
            forall|i: int| 0 <= i < merged@.len() ==> (#[trigger] merged@[i]).last < open.first,
            forall|leaf: u64| leaf % 2 == 1 ==>
                (#[trigger] within(merged@, leaf) || holds(open, leaf)) == within(ranges@.take(next as int), leaf),
        decreases ranges@.len() - next,
    ))]
    while next < ranges.len() {
        let range = ranges[next];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = merged@; let ghost held = open; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(ranges@[next - 1].first <= ranges@[next as int].first); }
        if range.first <= open.last || range.first - open.last <= 1 + open.last % 2 {
            if range.last > open.last { open = LeafRange { first: open.first, last: range.last }; }
        } else {
            #[cfg(verus_keep_ghost)]
            proof! { appended(merged@, open); }
            merged.push(open);
            open = range;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: u64| leaf % 2 == 1 implies
                (#[trigger] within(merged@, leaf) || holds(open, leaf)) == within(ranges@.take(next + 1), leaf) by {
                taken(ranges@, next as int, leaf);
                assert((within(before, leaf) || holds(held, leaf)) == within(ranges@.take(next as int), leaf));
                pushed(before, held, leaf);
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ranges@.take(next as int) =~= ranges@);
        appended(merged@, open);
        assert forall|leaf: u64| leaf % 2 == 1 implies
            #[trigger] within(merged@.push(open), leaf) == within(ranges@, leaf) by {
            pushed(merged@, open, leaf);
            assert((within(merged@, leaf) || holds(open, leaf)) == within(ranges@.take(next as int), leaf));
        }
    }
    merged.push(open);
    merged
}

/// Whether the rings that were read decide the page of a distance read. `reached` says that they reach every hit, and
/// `lookahead_within` whether the hit after the page lies within them. A page with no hit after it can still grow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settles_spec(reached, lookahead_within)))]
pub fn settles(reached: bool, lookahead_within: Option<bool>) -> bool {
    match lookahead_within {
        Some(true) => true,
        Some(false) | None => reached,
    }
}

/// The first leaf that `cell` and ascending disjoint `leaves` have in common.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires disjoint(leaves@), cell.first <= cell.last,
    ensures match out {
        Some(at) => holds(cell, at) && within(leaves@, at)
            && forall|leaf: u64| holds(cell, leaf) && #[trigger] within(leaves@, leaf) ==> at <= leaf,
        None => forall|leaf: u64| holds(cell, leaf) ==> !#[trigger] within(leaves@, leaf),
    },
))]
fn first_in(cell: LeafRange, leaves: &[LeafRange]) -> Option<u64> {
    let mut low = 0usize;
    let mut high = leaves.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= leaves@.len(),
            disjoint(leaves@),
            forall|i: int| 0 <= i < low ==> (#[trigger] leaves@[i]).last < cell.first,
            forall|i: int| high <= i < leaves@.len() ==> cell.first <= (#[trigger] leaves@[i]).last,
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        let range = leaves[middle];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(range == leaves@[middle as int]);
            assert forall|i: int| 0 <= i < middle implies (#[trigger] leaves@[i]).last < range.first by {
                assert(leaves@[i].last < leaves@[middle as int].first);
            }
            assert forall|i: int| middle < i < leaves@.len() implies range.last < (#[trigger] leaves@[i]).last by {
                assert(leaves@[middle as int].last < leaves@[i].first);
            }
        }
        if range.last < cell.first { low = middle + 1; } else { high = middle; }
    }
    if low < leaves.len() && leaves[low].first <= cell.last {
        let range = leaves[low];
        let at = if range.first < cell.first { cell.first } else { range.first };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(holds(leaves@[low as int], at));
            assert forall|leaf: u64| holds(cell, leaf) && #[trigger] within(leaves@, leaf) implies at <= leaf by {
                let i = choose|i: int| 0 <= i < leaves@.len() && holds(#[trigger] leaves@[i], leaf);
                assert(low <= i);
                if low < i { assert(leaves@[low as int].last < leaves@[i].first); }
            }
        }
        Some(at)
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: u64| holds(cell, leaf) implies !#[trigger] within(leaves@, leaf) by {
                if within(leaves@, leaf) {
                    let i = choose|i: int| 0 <= i < leaves@.len() && holds(#[trigger] leaves@[i], leaf);
                    assert(low <= i);
                    if low < i { assert(leaves@[low as int].last < leaves@[i].first); }
                }
            }
        }
        None
    }
}

/// The first leaf where any of `cover` meets ascending disjoint `leaves`: where a read meets a shape in leaf order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires disjoint(leaves@), filled(cover@),
    ensures meets_first(cover@, leaves@, out),
))]
pub fn first_meeting(cover: &[LeafRange], leaves: &[LeafRange]) -> Option<u64> {
    let mut first: Option<u64> = None;
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= cover@.len(),
            disjoint(leaves@),
            filled(cover@),
            meets_first(cover@.take(next as int), leaves@, first),
        decreases cover@.len() - next,
    ))]
    while next < cover.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = first; }
        let met = first_in(cover[next], leaves);
        first = match (first, met) {
            (Some(held), Some(at)) => Some(if at < held { at } else { held }),
            (Some(held), None) => Some(held),
            (None, met) => met,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: u64| #[trigger] within(cover@.take(next + 1), leaf)
                == (within(cover@.take(next as int), leaf) || holds(cover@[next as int], leaf)) by {
                taken(cover@, next as int, leaf);
            }
            assert(meets_first(cover@.take(next as int), leaves@, before));
            assert(meets_first(cover@.take(next + 1), leaves@, first));
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(cover@.take(next as int) =~= cover@); }
    first
}

/// Whether the posting of the cell `own` fetches the row of a shape with this cover, and at which leaf: it holds the first
/// leaf where the cover meets `leaves`, and no `prior` ring met the cover.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires disjoint(leaves@), disjoint(prior@), filled(cover@), cover@.contains(own),
    ensures match out {
        Some(at) => holds(own, at) && meets_first(cover@, leaves@, Some(at)) && meets_first(cover@, prior@, None),
        None => meets_first(cover@, leaves@, None) || !meets_first(cover@, prior@, None)
            || exists|at: u64| #[trigger] meets_first(cover@, leaves@, Some(at)) && !holds(own, at),
    },
))]
pub fn canonical_meeting(own: LeafRange, cover: &[LeafRange], leaves: &[LeafRange], prior: &[LeafRange]) -> Option<u64> {
    if first_meeting(cover, prior).is_some() { return None; }
    match first_meeting(cover, leaves) {
        Some(at) if own.first <= at && at <= own.last => Some(at),
        _ => None,
    }
}

/// The leaves that two ascending disjoint lists have in common: what a finished read keeps of the rings that it sought.
/// Ends are inclusive, so the leaf of a tied lookahead stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires disjoint(sought@), disjoint(near@),
    ensures
        disjoint(out@),
        forall|leaf: u64| #[trigger] within(out@, leaf) == (within(sought@, leaf) && within(near@, leaf)),
))]
pub fn intersect(sought: &[LeafRange], near: &[LeafRange]) -> Vec<LeafRange> {
    let mut kept: Vec<LeafRange> = Vec::new();
    let mut i = 0usize;
    let mut j = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= sought@.len(),
            j <= near@.len(),
            disjoint(sought@),
            disjoint(near@),
            disjoint(kept@),
            i < sought@.len() && j < near@.len() ==> forall|m: int| 0 <= m < kept@.len() ==>
                (#[trigger] kept@[m]).last < sought@[i as int].first || kept@[m].last < near@[j as int].first,
            forall|leaf: u64| #[trigger] within(kept@, leaf) ==> within(sought@, leaf) && within(near@, leaf),
            forall|leaf: u64, k: int| #![trigger within(sought@, leaf), sought@[k]]
                within(sought@, leaf) && within(near@, leaf) && 0 <= k < i && leaf <= sought@[k].last ==> within(kept@, leaf),
            forall|leaf: u64, k: int| #![trigger within(near@, leaf), near@[k]]
                within(sought@, leaf) && within(near@, leaf) && 0 <= k < j && leaf <= near@[k].last ==> within(kept@, leaf),
        decreases (sought@.len() - i) + (near@.len() - j),
    ))]
    while i < sought.len() && j < near.len() {
        let (a, b) = (sought[i], near[j]);
        let first = if a.first < b.first { b.first } else { a.first };
        let last = if a.last < b.last { a.last } else { b.last };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = kept@; }
        if first <= last {
            let both = LeafRange { first, last };
            #[cfg(verus_keep_ghost)]
            proof! { appended(kept@, both); }
            kept.push(both);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(a == sought@[i as int] && b == near@[j as int]);
            assert forall|leaf: u64| #[trigger] within(kept@, leaf)
                == (within(before, leaf) || (holds(a, leaf) && holds(b, leaf))) by {
                if first <= last { pushed(before, LeafRange { first, last }, leaf); }
            }
            // A common leaf that ends no later than the range that is passed lies in it and in the other list's range here.
            assert forall|leaf: u64| #[trigger] within(sought@, leaf) && within(near@, leaf) && leaf <= last
                implies within(kept@, leaf) by {
                let p = choose|p: int| 0 <= p < sought@.len() && holds(#[trigger] sought@[p], leaf);
                let q = choose|q: int| 0 <= q < near@.len() && holds(#[trigger] near@[q], leaf);
                if p < i {
                    assert(within(before, leaf));
                } else if q < j {
                    assert(within(before, leaf));
                } else {
                    if p > i { assert(sought@[i as int].last < sought@[p].first); }
                    if q > j { assert(near@[j as int].last < near@[q].first); }
                    assert(holds(a, leaf) && holds(b, leaf));
                }
            }
            if i + 1 < sought@.len() { assert(sought@[i as int].last < sought@[i + 1].first); }
            if j + 1 < near@.len() { assert(near@[j as int].last < near@[j + 1].first); }
        }
        if a.last <= b.last { i += 1; }
        if b.last <= a.last { j += 1; }
    }
    kept
}

/// The parts of ascending disjoint `leaves` within `envelope`, which holds nothing where it is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires disjoint(leaves@),
    ensures
        disjoint(out@),
        forall|leaf: u64| #[trigger] within(out@, leaf)
            == (within(leaves@, leaf) && envelope is Some && holds(envelope->0, leaf)),
))]
pub fn clip(leaves: Vec<LeafRange>, envelope: Option<LeafRange>) -> Vec<LeafRange> {
    let mut kept: Vec<LeafRange> = Vec::new();
    let Some(envelope) = envelope else { return kept };
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= leaves@.len(),
            disjoint(leaves@),
            disjoint(kept@),
            next < leaves@.len() ==> forall|m: int| 0 <= m < kept@.len() ==> (#[trigger] kept@[m]).last < leaves@[next as int].first,
            forall|leaf: u64| #[trigger] within(kept@, leaf) == (within(leaves@.take(next as int), leaf) && holds(envelope, leaf)),
        decreases leaves@.len() - next,
    ))]
    while next < leaves.len() {
        let range = leaves[next];
        let first = if range.first < envelope.first { envelope.first } else { range.first };
        let last = if envelope.last < range.last { envelope.last } else { range.last };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = kept@; }
        if first <= last {
            let part = LeafRange { first, last };
            #[cfg(verus_keep_ghost)]
            proof! { appended(kept@, part); }
            kept.push(part);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: u64| #[trigger] within(kept@, leaf)
                == (within(leaves@.take(next + 1), leaf) && holds(envelope, leaf)) by {
                taken(leaves@, next as int, leaf);
                assert(within(before, leaf) == (within(leaves@.take(next as int), leaf) && holds(envelope, leaf)));
                if first <= last { pushed(before, LeafRange { first, last }, leaf); }
            }
            if next + 1 < leaves@.len() { assert(leaves@[next as int].last < leaves@[next + 1].first); }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(leaves@.take(next as int) =~= leaves@); }
    kept
}
