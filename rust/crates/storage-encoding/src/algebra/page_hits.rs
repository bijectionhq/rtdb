//! The hits of a ranked page while the read still goes on, and the first position that it turned away.
//!
//! Hits come in any order. Those held stand in the order of the page, and no hit that is gone comes before the one named by
//! `next`. So the page can end at any held hit, and its cursor leaves out nothing: the hits of the page and those behind its
//! cursor are all that were offered.
//!
//! A position can be large, so a caller holds it behind a pointer, and a hit moves within the list at small cost.
//! `verification/verus/page_hits` mounts this file.

#![allow(unexpected_cfgs)]

use crate::algebra::cut;

#[cfg(verus_keep_ghost)]
use super::first_rows::{Before, before_of, compares, follows, ranks, tells_later, total_later, total_later_tells};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A hit that the page holds.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Hit<K, T> {
    pub position: K,
    /// What it takes of the bytes of the page.
    pub page_bytes: u64,
    /// What it charged to the budget of the read.
    pub charged: u64,
    pub row: T,
}

/// The held hits in the order of the page, what they take of its bytes, and the first position turned away.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PageHits<K, T> {
    kept: Vec<Hit<K, T>>,
    next: Option<K>,
    bytes: u128,
}

/// The last hit after it left the page. Its position is now the first one turned away, in place of `next`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Evicted<K, T> {
    pub charged: u64,
    pub row: T,
    pub next: Option<K>,
}

/// How a page ends.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ended<K, T> {
    /// `more` says that the next page begins behind the last of these hits. Otherwise it begins behind the place where the
    /// read stopped, if it stopped.
    Page { hits: Vec<Hit<K, T>>, more: bool },
    /// Two hits have one position, and no cursor can stand between them.
    Repeated,
    /// There is a hit to show and no room for it.
    TooLarge,
}

#[cfg(verus_keep_ghost)]
verus! {
/// `a` comes before `b`, and not the other way round.
pub open spec fn strictly<K>(before: Before<K>, a: K, b: K) -> bool { before(a, b) && !before(b, a) }

/// The bytes that hits take of a page.
#[verifier::opaque]
pub open spec fn total<K, T>(hits: Seq<Hit<K, T>>) -> nat
    decreases hits.len(),
{
    if hits.len() == 0 { 0 } else { total(hits.drop_last()) + hits.last().page_bytes as nat }
}

/// There are more hits than the page may have, or more bytes.
pub open spec fn over(hits: nat, bytes: nat, limit: nat, capacity: Option<u64>) -> bool {
    hits > limit || (capacity matches Some(most) && bytes > most)
}

pub open spec fn held_at<K, T>(hits: Seq<Hit<K, T>>, position: K) -> bool {
    exists|i: int| 0 <= i < hits.len() && (#[trigger] hits[i]).position == position
}

/// The positions that were offered.
pub type Seen<K> = spec_fn(K) -> bool;

pub open spec fn joined<K>(seen: Seen<K>, position: K) -> Seen<K> { |p: K| seen(p) || p == position }

/// Whether `later` tells that a position stands before `place`, or behind it.
pub open spec fn tells<K, F: Fn(&K) -> bool>(test: F, passes: spec_fn(K) -> bool) -> bool {
    &&& forall|p: &K| #[trigger] call_requires(test, (p,))
    &&& forall|p: &K, out: bool| #[trigger] call_ensures(test, (p,), out) ==> out == passes(*p)
}

impl<K, T> PageHits<K, T> {
    pub closed spec fn hits(self) -> Seq<Hit<K, T>> { self.kept@ }

    pub closed spec fn turned_away(self) -> Option<K> { self.next }

    pub closed spec fn counted(self) -> bool { self.bytes == total(self.kept@) }

    pub closed spec fn sound(self, before: Before<K>) -> bool {
        &&& self.bytes == total(self.kept@)
        &&& forall|i: int, j: int| 0 <= i < j < self.kept@.len() ==>
            before((#[trigger] self.kept@[i]).position, (#[trigger] self.kept@[j]).position)
        &&& self.next matches Some(next) ==>
            forall|i: int| 0 <= i < self.kept@.len() ==> before((#[trigger] self.kept@[i]).position, next)
    }

    /// Every position of `seen` is held, or it stands no earlier than the one turned away. Nothing else is held.
    pub closed spec fn knows(self, before: Before<K>, seen: Seen<K>) -> bool {
        &&& forall|i: int| 0 <= i < self.kept@.len() ==> seen((#[trigger] self.kept@[i]).position)
        &&& self.next matches Some(next) ==> seen(next)
        &&& forall|p: K| #[trigger] seen(p) ==>
            held_at(self.kept@, p) || (self.next matches Some(next) && before(next, p))
    }

    /// Nothing turned away stands before `position`.
    pub closed spec fn open_to(self, before: Before<K>, position: K) -> bool {
        self.next matches Some(next) ==> before(position, next)
    }
}

/// The law of a page. Its hits stand in strict order, each was offered, and none stands behind the place where the read
/// stopped. Every other position that was offered stands behind the cursor of the page. Without a cursor there is none.
pub open spec fn whole<K, T>(
    before: Before<K>, seen: Seen<K>, hits: Seq<Hit<K, T>>, stop: Option<&K>, more: bool,
) -> bool {
    &&& more ==> hits.len() > 0
    &&& forall|i: int, j: int| 0 <= i < j < hits.len() ==>
        strictly(before, (#[trigger] hits[i]).position, (#[trigger] hits[j]).position)
    &&& forall|i: int| 0 <= i < hits.len() ==> seen((#[trigger] hits[i]).position)
        && (stop matches Some(stop) ==> before(hits[i].position, *stop))
    &&& forall|p: K| #[trigger] seen(p) ==> held_at(hits, p) || (if more {
            strictly(before, hits.last().position, p)
        } else {
            stop matches Some(stop) && strictly(before, *stop, p)
        })
}

/// The position that the cursor of a page names.
pub open spec fn cursor<'a, K, T>(hits: Seq<Hit<K, T>>, stop: Option<&'a K>, more: bool) -> Option<K> {
    if more { Some(hits.last().position) } else { match stop { Some(stop) => Some(*stop), None => None } }
}

/// The hits and the cursor take no more than the room.
pub open spec fn fits<K, T, C: Fn(&K) -> Option<u64>>(
    hits: Seq<Hit<K, T>>, stop: Option<&K>, more: bool, room: Option<u64>, cursor_bytes: C,
) -> bool {
    room matches Some(room) ==> match cursor(hits, stop, more) {
        Some(at) => exists|bytes: u64| #[trigger] call_ensures(cursor_bytes, (&at,), Some(bytes))
            && total(hits) + bytes <= room,
        None => total(hits) <= room,
    }
}

proof fn cursor_fits<K, T, C: Fn(&K) -> Option<u64>>(
    hits: Seq<Hit<K, T>>, stop: Option<&K>, more: bool, room: u64, cursor_bytes: C, taken: u64,
)
    requires
        total(hits) + taken <= room,
        more ==> hits.len() > 0 && call_ensures(cursor_bytes, (&hits.last().position,), Some(taken)),
        !more ==> (stop matches Some(s) ==> call_ensures(cursor_bytes, (s,), Some(taken))),
    ensures fits(hits, stop, more, Some(room), cursor_bytes),
{
    let r = Some(room);
    assert(r->0 == room);
    let c = cursor(hits, stop, more);
    if c is Some {
        let at = c->0;
        assert(call_ensures(cursor_bytes, (&at,), Some(taken)));
    }
}

proof fn a_total_is_small<K, T>(hits: Seq<Hit<K, T>>)
    ensures total(hits) <= hits.len() * 0xffff_ffff_ffff_ffff,
    decreases hits.len(),
{
    reveal(total);
    if hits.len() > 0 {
        a_total_is_small(hits.drop_last());
        let n = (hits.len() - 1) as nat;
        assert((n + 1) * 0xffff_ffff_ffff_ffff == n * 0xffff_ffff_ffff_ffff + 0xffff_ffff_ffff_ffff) by (nonlinear_arith);
    }
}

/// One more hit never takes the sum past its type.
proof fn a_hit_can_be_counted<K, T>(hits: Seq<Hit<K, T>>, bytes: u64)
    requires hits.len() <= usize::MAX,
    ensures total(hits) + bytes <= u128::MAX,
{
    a_total_is_small(hits);
    let n = hits.len();
    assert(n <= 0xffff_ffff_ffff_ffff);
    assert(n * 0xffff_ffff_ffff_ffff <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
        requires n <= 0xffff_ffff_ffff_ffff;
    assert(0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff + 0xffff_ffff_ffff_ffff <= u128::MAX) by (compute);
}

proof fn a_hit_adds_its_bytes<K, T>(hits: Seq<Hit<K, T>>, at: int, hit: Hit<K, T>)
    requires 0 <= at <= hits.len(),
    ensures total(hits.insert(at, hit)) == total(hits) + hit.page_bytes,
    decreases hits.len(),
{
    reveal(total);
    let after = hits.insert(at, hit);
    if at == hits.len() {
        assert(after.drop_last() =~= hits);
    } else {
        assert(after.drop_last() =~= hits.drop_last().insert(at, hit));
        assert(after.last() == hits.last());
        a_hit_adds_its_bytes(hits.drop_last(), at, hit);
    }
}

proof fn no_later_then_strictly<K>(before: Before<K>, a: K, b: K, c: K)
    requires ranks(before), before(a, b), strictly(before, b, c),
    ensures strictly(before, a, c),
{
    follows(before, a, b, c);
    if before(c, a) { follows(before, c, a, b); }
}

proof fn strictly_then_no_later<K>(before: Before<K>, a: K, b: K, c: K)
    requires ranks(before), strictly(before, a, b), before(b, c),
    ensures strictly(before, a, c),
{
    follows(before, a, b, c);
    if before(c, a) { follows(before, b, c, a); }
}

/// The first `len` hits make a page. `within` of them stand no later than the place where the read stopped.
proof fn a_page_is_whole<K, T>(
    before: Before<K>, seen: Seen<K>, page: PageHits<K, T>, stop: Option<&K>, within: int, len: int, more: bool,
)
    requires
        ranks(before), page.sound(before), page.knows(before, seen), 0 <= len <= within <= page.kept@.len(),
        forall|i: int, j: int| 0 <= i < j < within ==>
            strictly(before, (#[trigger] page.kept@[i]).position, (#[trigger] page.kept@[j]).position),
        within > 0 ==> (page.next matches Some(next) ==> strictly(before, page.kept@[within - 1].position, next)),
        match stop {
            Some(stop) => {
                &&& forall|i: int| 0 <= i < within ==> before((#[trigger] page.kept@[i]).position, *stop)
                &&& forall|i: int| within <= i < page.kept@.len() ==> strictly(before, *stop, (#[trigger] page.kept@[i]).position)
            },
            None => within == page.kept@.len(),
        },
        more ==> len > 0,
        !more ==> len == within
            && (page.next matches Some(next) ==> (stop matches Some(stop) && strictly(before, *stop, next))),
    ensures whole(before, seen, page.kept@.take(len), stop, more),
{
    let kept = page.kept@;
    let hits = kept.take(len);
    assert forall|p: K| #[trigger] seen(p) implies held_at(hits, p) || (if more {
        strictly(before, hits.last().position, p)
    } else {
        stop matches Some(stop) && strictly(before, *stop, p)
    }) by {
        if more { assert(hits.last() == kept[len - 1]); }
        if held_at(kept, p) {
            let i = choose|i: int| 0 <= i < kept.len() && (#[trigger] kept[i]).position == p;
            if i < len {
                assert(hits[i].position == p);
            } else if more {
                if i < within {
                    assert(strictly(before, kept[len - 1].position, kept[i].position));
                } else if let Some(stop) = stop {
                    no_later_then_strictly(before, kept[len - 1].position, *stop, kept[i].position);
                }
            }
        } else if let Some(next) = page.next {
            if more {
                let (last, edge) = (kept[len - 1].position, kept[within - 1].position);
                if len < within { strictly_then_no_later(before, last, edge, next); }
                strictly_then_no_later(before, last, next, p);
            } else if let Some(stop) = stop {
                strictly_then_no_later(before, *stop, next, p);
            }
        }
    }
    assert forall|i: int| 0 <= i < hits.len() implies seen((#[trigger] hits[i]).position)
        && (stop matches Some(stop) ==> before(hits[i].position, *stop)) by {
        assert(hits[i] == kept[i]);
    }
}

/// Whether `other` does not come before `position` (so `position` comes before `other`).
pub open spec fn position_before<K>(before: Before<K>, position: K) -> spec_fn(K) -> bool {
    |other: K| !before(other, position)
}

/// Whether `position` does not come before `other` (so `position` comes after `other`).
pub open spec fn position_after<K>(before: Before<K>, position: K) -> spec_fn(K) -> bool {
    |other: K| !before(position, other)
}
}

/// No hit was offered yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(before): Ghost<Before<K>>
    ensures out.sound(before), out.knows(before, |p: K| false), out.hits().len() == 0, out.turned_away() is None,
))]
pub fn no_hits<K, T>() -> PageHits<K, T> {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(total); }
    PageHits { kept: Vec::new(), next: None, bytes: 0 }
}

/// Whether a hit can still come into the page. One that can't is gone, and the page stays as it is.
///
/// `earlier` tells whether the position of the hit stands before another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|p: &K| #[trigger] call_requires(earlier, (p,)),
    ensures forall|before: Before<K>, position: K| ranks(before) && #[trigger] page.sound(before)
        && #[trigger] tells(earlier, position_before(before, position)) ==> {
        &&& out ==> page.open_to(before, position)
        &&& !out ==> forall|seen: Seen<K>| #[trigger] page.knows(before, seen) ==> page.knows(before, joined(seen, position))
    },
))]
pub fn may_enter<K, T, E: Fn(&K) -> bool>(page: &PageHits<K, T>, earlier: E) -> bool {
    let out = match &page.next { Some(next) => earlier(next), None => true };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|before: Before<K>, position: K| ranks(before) && #[trigger] page.sound(before)
            && #[trigger] tells(earlier, position_before(before, position)) implies {
            &&& out ==> page.open_to(before, position)
            &&& !out ==> forall|seen: Seen<K>| #[trigger] page.knows(before, seen) ==> page.knows(before, joined(seen, position))
        } by {
            if out {
                if let Some(next) = page.next { compares(before, position, next); }
            }
        }
    }
    out
}

/// Whether the page has no room for a hit, though every held hit stands before it. Such a hit is turned away before its row
/// is copied.
///
/// `later` tells whether the position of the hit stands behind another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires page.counted(), forall|p: &K| #[trigger] call_requires(later, (p,)),
    ensures forall|before: Before<K>, position: K| ranks(before) && #[trigger] page.sound(before)
        && #[trigger] tells(later, position_after(before, position)) ==>
        (out ==> (capacity matches Some(most) && page_bytes > most) || (
            over(page.hits().len() + 1, total(page.hits()) + page_bytes as nat, limit as nat, capacity)
            && forall|i: int| 0 <= i < page.hits().len() ==> before((#[trigger] page.hits()[i]).position, position))),
))]
pub fn has_no_room<K, T, L: Fn(&K) -> bool>(
    page: &PageHits<K, T>, later: L, page_bytes: u64, limit: usize, capacity: Option<u64>,
) -> bool {
    if let Some(most) = capacity {
        if page_bytes > most { return true; }
    }
    let held = page.kept.len();
    if held == 0 || !later(&page.kept[held - 1].position) { return false; }
    #[cfg(verus_keep_ghost)]
    proof! {
        a_hit_can_be_counted(page.kept@, page_bytes);
        let last = page.kept@[held - 1].position;
        assert forall|before: Before<K>, position: K| ranks(before) && #[trigger] page.sound(before)
            && #[trigger] tells(later, position_after(before, position)) implies
            forall|i: int| 0 <= i < page.kept@.len() ==> before((#[trigger] page.kept@[i]).position, position) by {
            compares(before, last, position);
            assert forall|i: int| 0 <= i < page.kept@.len() implies before((#[trigger] page.kept@[i]).position, position) by {
                if i < held - 1 { follows(before, page.kept@[i].position, last, position); }
            }
        }
    }
    if held >= limit { return true; }
    match capacity { Some(most) => page.bytes + page_bytes as u128 > most as u128, None => false }
}

/// Turns a position away. The held hits behind it leave the page, and so does the position turned away before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_later(later), ranks(before_of(later)), old(page).sound(before_of(later)), old(page).open_to(before_of(later), position),
    ensures
        final(page).sound(before_of(later)),
        final(page).turned_away() == Some(position),
        out.1 == old(page).turned_away(),
        final(page).hits().len() + out.0@.len() == old(page).hits().len(),
        final(page).hits() == old(page).hits().take(final(page).hits().len() as int),
        forall|seen: Seen<K>| #[trigger] old(page).knows(before_of(later), seen) ==>
            final(page).knows(before_of(later), joined(seen, position)),
))]
pub fn turn_away<K, T, P: Fn(&K, &K) -> bool>(
    page: &mut PageHits<K, T>, position: K, later: P,
) -> (Vec<Hit<K, T>>, Option<K>) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = before_of(later);
        let ghost was = *page;
        let ghost all = page.kept@;
        let ghost place = position;
    }
    #[cfg(verus_keep_ghost)]
    proof! { total_later_tells(later); }
    let mut gone: Vec<Hit<K, T>> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            tells_later(later, before), position == place, page.next == was.next, all == was.kept@,
            page.kept@.len() + gone@.len() == all.len(),
            page.kept@ =~= all.take(page.kept@.len() as int),
            page.bytes == total(page.kept@),
            forall|i: int| page.kept@.len() <= i < all.len() ==> !before((#[trigger] all[i]).position, place),
        ensures page.kept@.len() > 0 ==> before(page.kept@[page.kept@.len() - 1].position, place),
        decreases page.kept@.len(),
    ))]
    while page.kept.len() > 0 {
        let last = page.kept.len() - 1;
        if !later(&page.kept[last].position, &position) { break; }
        #[cfg(verus_keep_ghost)]
        proof! { reveal(total); }
        if let Some(hit) = page.kept.pop() {
            page.bytes -= hit.page_bytes as u128;
            gone.push(hit);
        }
    }
    let mut next = Some(position);
    core::mem::swap(&mut page.next, &mut next);
    #[cfg(verus_keep_ghost)]
    proof! {
        let kept = page.kept@;
        assert forall|i: int| 0 <= i < kept.len() implies before((#[trigger] kept[i]).position, place) by {
            assert(kept[i] == all[i]);
            let last = kept.len() - 1;
            assert(kept[last] == all[last]);
            if i < last { follows(before, kept[i].position, kept[last].position, place); }
        }
        assert forall|i: int, j: int| 0 <= i < j < kept.len() implies
            before((#[trigger] kept[i]).position, (#[trigger] kept[j]).position) by {
            assert(kept[i] == all[i] && kept[j] == all[j]);
        }
        assert forall|seen: Seen<K>| #[trigger] was.knows(before, seen) implies page.knows(before, joined(seen, place)) by {
            assert forall|i: int| 0 <= i < kept.len() implies joined(seen, place)((#[trigger] kept[i]).position) by {
                assert(kept[i] == all[i]);
            }
            assert forall|p: K| #[trigger] joined(seen, place)(p) implies held_at(kept, p) || before(place, p) by {
                compares(before, place, p);
                if seen(p) && p != place {
                    if held_at(all, p) {
                        let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).position == p;
                        if i < kept.len() { assert(kept[i].position == p); }
                    } else if let Some(old) = was.next {
                        follows(before, place, old, p);
                    }
                }
            }
        }
    }
    (gone, next)
}

/// Takes a hit in at its place.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        total_later(later), ranks(before_of(later)), old(page).sound(before_of(later)), old(page).open_to(before_of(later), hit.position),
        old(page).hits().len() < usize::MAX,
    ensures
        final(page).sound(before_of(later)),
        final(page).turned_away() == old(page).turned_away(),
        final(page).hits().len() == old(page).hits().len() + 1,
        forall|seen: Seen<K>| #[trigger] old(page).knows(before_of(later), seen) ==>
            final(page).knows(before_of(later), joined(seen, hit.position)),
))]
pub fn take_in<K, T, P: Fn(&K, &K) -> bool>(page: &mut PageHits<K, T>, hit: Hit<K, T>, later: P) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = before_of(later);
        let ghost was = *page;
        let ghost all = page.kept@;
        let ghost new = hit;
        let ghost leads = |held: Hit<K, T>| before(held.position, new.position);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        total_later_tells(later);
        a_hit_can_be_counted(all, hit.page_bytes);
        assert forall|i: int, j: int| 0 <= i < j < all.len() && leads(#[trigger] all[j]) implies leads(#[trigger] all[i]) by {
            follows(before, all[i].position, all[j].position, new.position);
        }
        assert(cut::descends(all, leads, 0, all.len() as int));
    }
    let at = {
        #[cfg(verus_keep_ghost)]
        let new_g: Ghost<Hit<K, T>> = verus_exec_expr! { Ghost(hit) };
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == before(held.position, new_g@.position)))]
            |held: &Hit<K, T>| -> bool { !later(&held.position, &hit.position) }
        };
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(leads) }
        let at = cut::partition_point(page.kept.as_slice(), test);
        at
    };
    page.bytes += hit.page_bytes as u128;
    page.kept.insert(at, hit);
    #[cfg(verus_keep_ghost)]
    proof! {
        let kept = page.kept@;
        assert(kept == all.insert(at as int, new));
        a_hit_adds_its_bytes(all, at as int, new);
        assert(kept[at as int] == new);
        assert forall|i: int| 0 <= i < all.len() implies
            (#[trigger] all[i]) == kept[if i < at { i } else { i + 1 }] by {}
        assert forall|i: int, j: int| 0 <= i < j < kept.len() implies
            before((#[trigger] kept[i]).position, (#[trigger] kept[j]).position) by {
            if i == at {
                assert(kept[j] == all[j - 1]);
                assert(!leads(all[j - 1]));
                compares(before, new.position, all[j - 1].position);
            } else if j == at {
                assert(kept[i] == all[i]);
                assert(leads(all[i]));
            } else {
                assert(kept[i] == all[if i < at { i } else { i - 1 }]);
                assert(kept[j] == all[if j < at { j } else { j - 1 }]);
            }
        }
        if let Some(next) = was.next {
            assert forall|i: int| 0 <= i < kept.len() implies before((#[trigger] kept[i]).position, next) by {
                if i != at { assert(kept[i] == all[if i < at { i } else { i - 1 }]); }
            }
        }
        assert forall|seen: Seen<K>| #[trigger] was.knows(before, seen) implies
            page.knows(before, joined(seen, new.position)) by {
            assert forall|i: int| 0 <= i < kept.len() implies joined(seen, new.position)((#[trigger] kept[i]).position) by {
                if i != at { assert(kept[i] == all[if i < at { i } else { i - 1 }]); }
            }
            assert forall|p: K| #[trigger] joined(seen, new.position)(p) implies
                held_at(kept, p) || (page.next matches Some(next) && before(next, p)) by {
                if p == new.position {
                    assert(kept[at as int].position == p);
                } else if held_at(all, p) {
                    let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).position == p;
                    assert(kept[if i < at { i } else { i + 1 }].position == p);
                }
            }
        }
    }
}

/// Whether the held hits are more than the page may have, or take more bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires page.counted(),
    ensures out == over(page.hits().len(), total(page.hits()), limit as nat, capacity),
))]
pub fn is_over<K, T>(page: &PageHits<K, T>, limit: usize, capacity: Option<u64>) -> bool {
    page.kept.len() > limit || match capacity { Some(most) => page.bytes > most as u128, None => false }
}

/// Lets the last hit leave the page. No other held hit stands behind it, so it is the first position turned away.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(page).counted(),
    ensures
        final(page).counted(),
        out is None ==> old(page).hits().len() == 0,
        out matches Some(gone) ==> {
            &&& old(page).hits().len() > 0
            &&& final(page).hits() == old(page).hits().drop_last()
            &&& final(page).turned_away() == Some(old(page).hits().last().position)
            &&& gone.next == old(page).turned_away()
            &&& gone.charged == old(page).hits().last().charged
        },
        forall|before: Before<K>| ranks(before) && #[trigger] old(page).sound(before) ==> {
            &&& final(page).sound(before)
            &&& forall|seen: Seen<K>| #[trigger] old(page).knows(before, seen) ==> final(page).knows(before, seen)
        },
))]
pub fn evict_last<K, T>(page: &mut PageHits<K, T>) -> Option<Evicted<K, T>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost was = *page;
        let ghost all = page.kept@;
    }
    match page.kept.pop() {
        None => None,
        Some(hit) => {
            #[cfg(verus_keep_ghost)]
            proof! { reveal(total); }
            page.bytes -= hit.page_bytes as u128;
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost last = hit.position; }
            let Hit { position, page_bytes: _, charged, row } = hit;
            let mut next = Some(position);
            core::mem::swap(&mut page.next, &mut next);
            #[cfg(verus_keep_ghost)]
            proof! {
                let kept = page.kept@;
                assert(kept =~= all.drop_last());
                assert(all[all.len() - 1].position == last);
                assert forall|before: Before<K>| ranks(before) && #[trigger] was.sound(before) implies {
                    &&& page.sound(before)
                    &&& forall|seen: Seen<K>| #[trigger] was.knows(before, seen) ==> page.knows(before, seen)
                } by {
                    compares(before, last, last);
                    assert forall|seen: Seen<K>| #[trigger] was.knows(before, seen) implies page.knows(before, seen) by {
                        assert forall|i: int| 0 <= i < kept.len() implies seen((#[trigger] kept[i]).position) by {
                            assert(kept[i] == all[i]);
                        }
                        assert forall|p: K| #[trigger] seen(p) implies held_at(kept, p) || before(last, p) by {
                            if held_at(all, p) {
                                let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).position == p;
                                if i < kept.len() { assert(kept[i].position == p); }
                            } else if let Some(old) = was.next {
                                follows(before, last, old, p);
                            }
                        }
                    }
                }
            }
            Some(Evicted { charged, row, next })
        }
    }
}

/// Ends the page. The hits behind `stop`, up to which the read has looked, wait for the next page. The last hits also wait
/// until the hits and the cursor fit in `room`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        total_later(later), ranks(before_of(later)), page.sound(before_of(later)),
        forall|at: &K| #[trigger] call_requires(cursor_bytes, (at,)),
    ensures out matches Ended::Page { hits, more } ==> {
        &&& forall|seen: Seen<K>| #[trigger] page.knows(before_of(later), seen) ==> whole(before_of(later), seen, hits@, stop, more)
        &&& fits(hits@, stop, more, room, cursor_bytes)
    },
))]
pub fn end<K, T, C: Fn(&K) -> Option<u64>, P: Fn(&K, &K) -> bool>(
    page: PageHits<K, T>, stop: Option<&K>, room: Option<u64>, cursor_bytes: C, later: P,
) -> Ended<K, T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = before_of(later);
        let ghost was = page;
        let ghost all = page.kept@;
    }
    #[cfg(verus_keep_ghost)]
    proof! { total_later_tells(later); }
    let mut hits = page.kept;
    let next = page.next;
    let mut bytes = page.bytes;
    if let Some(stop) = stop {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                tells_later(later, before), hits@.len() <= all.len(), hits@ =~= all.take(hits@.len() as int),
                bytes == total(hits@),
                forall|i: int| hits@.len() <= i < all.len() ==> !before((#[trigger] all[i]).position, *stop),
            ensures hits@.len() > 0 ==> before(hits@[hits@.len() - 1].position, *stop),
            decreases hits@.len(),
        ))]
        while hits.len() > 0 {
            let last = hits.len() - 1;
            if !later(&hits[last].position, stop) { break; }
            #[cfg(verus_keep_ghost)]
            proof! { reveal(total); }
            if let Some(hit) = hits.pop() { bytes -= hit.page_bytes as u128; }
        }
    }
    let within = hits.len();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(hits@ =~= all.take(within as int));
        if let Some(stop) = stop {
            assert forall|i: int| 0 <= i < within implies before((#[trigger] all[i]).position, *stop) by {
                assert(hits@[within - 1] == all[within - 1]);
                if i < within - 1 { follows(before, all[i].position, all[within - 1].position, *stop); }
            }
            assert forall|i: int| within <= i < all.len() implies strictly(before, *stop, (#[trigger] all[i]).position) by {
                compares(before, *stop, all[i].position);
            }
        }
    }
    let mut more = match (&next, stop) {
        (Some(next), Some(stop)) => !later(next, stop),
        (Some(_), None) => true,
        (None, _) => false,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        if !more {
            if next is Some {
                let next_val = next->0;
                if let Some(stop) = stop { compares(before, *stop, next_val); }
            }
        }
    }
    if within > 0 {
        let mut at = 1usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                tells_later(later, before), 1 <= at <= within, within == hits@.len(),
                forall|i: int| 1 <= i < at ==> !before((#[trigger] hits@[i]).position, hits@[i - 1].position),
            decreases within - at,
        ))]
        while at < within {
            if !later(&hits[at].position, &hits[at - 1].position) { return Ended::Repeated; }
            at += 1;
        }
        if let Some(next) = &next {
            if !later(next, &hits[within - 1].position) { return Ended::Repeated; }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < within implies
                strictly(before, (#[trigger] all[i]).position, (#[trigger] all[j]).position) by {
                assert(hits@[j] == all[j] && hits@[j - 1] == all[j - 1]);
                assert(!before(all[j].position, all[j - 1].position));
                if i < j - 1 { no_later_then_strictly(before, all[i].position, all[j - 1].position, all[j].position); }
            }
            assert(hits@[within - 1] == all[within - 1]);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            was == page, before == before_of(later),
            ranks(before), was.sound(before), was.kept@ == all, was.next == next,
            hits@.len() <= within <= all.len(), hits@ =~= all.take(hits@.len() as int), bytes == total(hits@),
            forall|at: &K| #[trigger] call_requires(cursor_bytes, (at,)),
            forall|i: int, j: int| 0 <= i < j < within ==>
                strictly(before, (#[trigger] all[i]).position, (#[trigger] all[j]).position),
            within > 0 ==> (next matches Some(next) ==> strictly(before, all[within - 1].position, next)),
            match stop {
                Some(stop) => {
                    &&& forall|i: int| 0 <= i < within ==> before((#[trigger] all[i]).position, *stop)
                    &&& forall|i: int| within <= i < all.len() ==> strictly(before, *stop, (#[trigger] all[i]).position)
                },
                None => within == all.len(),
            },
            !more ==> hits@.len() == within
                && (next matches Some(next) ==> (stop matches Some(stop) && strictly(before, *stop, next))),
        decreases hits@.len(),
    ))]
    loop {
        if more && hits.len() == 0 { return Ended::TooLarge; }
        let has_room = match room {
            None => true,
            Some(cap) => {
                let taken = if more {
                    cursor_bytes(&hits[hits.len() - 1].position)
                } else {
                    match stop { Some(stop) => cursor_bytes(stop), None => Some(0) }
                };
                match taken {
                    Some(taken) => {
                        let ok = bytes <= cap as u128 && taken <= cap - bytes as u64;
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            if ok {
                                cursor_fits(hits@, stop, more, cap, cursor_bytes, taken);
                                assert(room == Some(cap));
                                assert(fits(hits@, stop, more, room, cursor_bytes));
                            }
                        }
                        ok
                    }
                    None => false,
                }
            }
        };
        if has_room {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(fits(hits@, stop, more, room, cursor_bytes));
                assert forall|seen: Seen<K>| #[trigger] was.knows(before, seen) implies
                    whole(before, seen, hits@, stop, more) by {
                    a_page_is_whole(before, seen, was, stop, within as int, hits@.len() as int, more);
                }
            }
            return Ended::Page { hits, more };
        }
        #[cfg(verus_keep_ghost)]
        proof! { reveal(total); }
        match hits.pop() {
            Some(hit) => { bytes -= hit.page_bytes as u128; }
            None => return Ended::TooLarge,
        }
        more = true;
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K, T> PageHits<K, T> {
    /// The hits held, in the order of the page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.hits()))]
    pub fn held(&self) -> &[Hit<K, T>] { self.kept.as_slice() }

    /// The first position turned away.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out { Some(next) => self.turned_away() == Some(*next), None => self.turned_away() is None },
    ))]
    pub fn next(&self) -> Option<&K> { match &self.next { Some(next) => Some(next), None => None } }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offer(page: &mut PageHits<u32, ()>, position: u32, limit: usize, capacity: Option<u64>, page_bytes: u64) {
        let later = |a: &u32, b: &u32| a > b;
        if !may_enter(page, |next| position < *next) { return; }
        if has_no_room(page, |held| position > *held, page_bytes, limit, capacity) {
            turn_away(page, position, later);
            return;
        }
        take_in(page, Hit { position, page_bytes, charged: 0, row: () }, later);
        while is_over(page, limit, capacity) { evict_last(page).expect("a page that is over holds a hit"); }
    }

    #[test]
    fn a_page_and_what_is_behind_its_cursor_are_all_hits() {
        let bytes = |position: u32| u64::from(position % 3) * 10 + 5;
        for limit in 1..5 {
            for capacity in [None, Some(20), Some(40)] {
                for stop in [None, Some(4), Some(20)] {
                    let offered = [7, 3, 9, 1, 8, 2, 6, 5];
                    let mut page = no_hits();
                    for position in offered { offer(&mut page, position, limit, capacity, bytes(position)); }
                    match end(page, stop.as_ref(), capacity, |_| Some(0), |a, b| a > b) {
                        Ended::Repeated => panic!("no position was offered twice"),
                        Ended::TooLarge => assert!(capacity.is_some_and(|most| bytes(1) > most)),
                        Ended::Page { hits, more } => {
                            let shown: Vec<_> = hits.iter().map(|hit| hit.position).collect();
                            assert!(shown.is_sorted() && shown.len() <= limit);
                            let cursor = if more { shown.last().copied() } else { stop };
                            for position in offered {
                                assert!(shown.contains(&position) || cursor.is_some_and(|at| position > at));
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn two_hits_at_one_position_end_no_page() {
        for limit in [1, 2] {
            let mut page = no_hits();
            for position in [4, 4] {
                let hit = Hit { position, page_bytes: 0, charged: 0, row: () };
                take_in(&mut page, hit, |a: &u32, b: &u32| a > b);
            }
            while is_over(&page, limit, None) { evict_last(&mut page); }
            assert!(matches!(end(page, None, None, |_| Some(0), |a, b| a > b), Ended::Repeated));
        }
    }
}
