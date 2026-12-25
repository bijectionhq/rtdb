//! Merge the register and the replay by position. Register winners
//! precede replay. Delayed writers preserve old coverage within their
//! epoch. A successor carries only installed seals independently of its
//! replayed history.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

use super::register::{CoveredRoot, ImageConstraint, RegisteredEntry, RegisteredRoot, RootRegister};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::root_history::RootHistory;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::{boundary::{positioned, reaches}, coverage::{self, RootHistory}, projection};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
use super::coverage::{holds, lookup};
use super::register::observed;

pub(super) open spec fn eligible(record: RegisteredEntry, all: bool) -> bool {
    all || record.evidence is Seal
}

pub(super) open spec fn offered(s: Seq<RegisteredEntry>, all: bool, at: u64) -> Option<RegisteredEntry> {
    match lookup(s, at) {
        Some(record) => if eligible(record, all) { Some(record) } else { None },
        None => None,
    }
}

proof fn found(s: Seq<RegisteredEntry>, at: u64, i: int)
    requires positioned(s), holds(s, at, i),
    ensures lookup(s, at) == Some(s[i]),
{
    assert(exists|j: int| holds(s, at, j));
    let j = choose|j: int| holds(s, at, j);
    assert(i == j);
}

// A later winner goes last, which leaves every earlier answer alone.
proof fn extend(s: Seq<RegisteredEntry>, record: RegisteredEntry)
    requires
        positioned(s), record.admissible(),
        forall|i: int| 0 <= i < s.len() ==> #[trigger] s[i].root.0 < record.root.0,
    ensures
        positioned(s.push(record)),
        forall|p: u64| #[trigger] lookup(s.push(record), p) ==
            if p == record.root.0 { Some(record) } else { lookup(s, p) },
{
    let t = s.push(record);
    let at = record.root.0;
    assert forall|i: int| 0 <= i < t.len() implies #[trigger] t[i].admissible() by {
        if i < s.len() { assert(t[i] == s[i]); }
    }
    assert forall|i: int, j: int| 0 <= i < j < t.len() implies
        #[trigger] t[i].root.0 < #[trigger] t[j].root.0 by {
        assert(t[i] == s[i]);
        if j < s.len() { assert(t[j] == s[j]); }
    }
    assert forall|p: u64| #[trigger] lookup(t, p) ==
        if p == at { Some(record) } else { lookup(s, p) } by {
        if p == at { found(t, p, s.len() as int); }
        else if lookup(s, p).is_some() {
            let i = choose|i: int| holds(s, p, i);
            assert(t[i] == s[i]);
            found(t, p, i);
        } else {
            assert forall|i: int| !holds(t, p, i) by {
                if 0 <= i < s.len() { assert(t[i] == s[i]); assert(!holds(s, p, i)); }
            }
        }
    }
}

// The winner at each position and the storage order determine the list.
pub(super) proof fn canonical(a: Seq<RegisteredEntry>, b: Seq<RegisteredEntry>)
    requires
        positioned(a), positioned(b),
        forall|p: u64| #[trigger] lookup(a, p) == #[trigger] lookup(b, p),
    ensures a == b,
{
    included(a, b);
    included(b, a);
}

proof fn included(a: Seq<RegisteredEntry>, b: Seq<RegisteredEntry>)
    requires
        positioned(a), positioned(b),
        forall|p: u64| #[trigger] lookup(a, p) == #[trigger] lookup(b, p),
    ensures a.len() <= b.len(), a.len() == b.len() ==> a == b,
{
    assert forall|i: int| 0 <= i < a.len() implies b.contains(#[trigger] a[i]) by {
        let p = a[i].root.0;
        found(a, p, i);
        assert(lookup(b, p) == Some(a[i]));
        let j = choose|j: int| holds(b, p, j);
        assert(b[j] == a[i]);
    }
    super::search::inclusion(a, b, |r: RegisteredEntry| r.root.0);
}

pub(super) open spec fn winner(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, at: u64,
) -> Option<RegisteredEntry> {
    match offered(prior, all, at) { Some(held) => Some(held), None => observed(lookup(replay, at)) }
}

pub(super) open spec fn greatest(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, at: u64,
) -> bool {
    &&& winner(prior, all, replay, at).is_some()
    &&& forall|p: u64| p > at ==> #[trigger] winner(prior, all, replay, p).is_none()
}

spec fn within(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, limit: Option<u64>,
) -> bool {
    &&& limit matches Some(at) ==> winner(prior, all, replay, at).is_some()
    &&& forall|p: u64| #[trigger] winner(prior, all, replay, p).is_some() ==>
        limit.is_some() && p <= limit.unwrap()
}

proof fn last_peak(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, limit: Option<u64>, at: u64,
)
    requires within(prior, all, replay, limit),
    ensures greatest(prior, all, replay, at) == (limit == Some(at)),
{
    if let Some(top) = limit {
        if at < top && greatest(prior, all, replay, at) { assert(winner(prior, all, replay, top).is_none()); }
        if at > top { assert(winner(prior, all, replay, at).is_none()); }
        assert forall|p: u64| p > top implies #[trigger] winner(prior, all, replay, p).is_none() by {}
    } else { assert(winner(prior, all, replay, at).is_none()); }
}
// Winners depend only on the answers of both sources, so equal answers
// also agree on the newest one.
proof fn same_greatest(
    a: Seq<RegisteredEntry>, x: bool, left: Seq<CoveredRoot>,
    b: Seq<RegisteredEntry>, y: bool, right: Seq<CoveredRoot>,
)
    requires forall|p: u64| #[trigger] winner(a, x, left, p) == #[trigger] winner(b, y, right, p),
    ensures forall|p: u64| #[trigger] greatest(a, x, left, p) == #[trigger] greatest(b, y, right, p),
{
    assert forall|p: u64| #[trigger] greatest(a, x, left, p) == #[trigger] greatest(b, y, right, p) by {
        assert(winner(a, x, left, p) == winner(b, y, right, p));
        if greatest(a, x, left, p) {
            assert forall|q: u64| q > p implies #[trigger] winner(b, y, right, q).is_none() by {
                assert(winner(a, x, left, q) == winner(b, y, right, q));
            }
        }
        if greatest(b, y, right, p) {
            assert forall|q: u64| q > p implies #[trigger] winner(a, x, left, q).is_none() by {
                assert(winner(a, x, left, q) == winner(b, y, right, q));
            }
        }
    }
}

pub(super) open spec fn selects(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, requested: Set<u64>, out: Seq<RegisteredEntry>,
) -> bool {
    &&& positioned(out)
    &&& forall|p: u64| #[trigger] lookup(out, p) ==
        if requested.contains(p) || greatest(prior, all, replay, p) { winner(prior, all, replay, p) }
        else { None }
    &&& forall|p: u64| #[trigger] greatest(out, true, replay, p) == #[trigger] greatest(prior, all, replay, p)
}

// The replay holds a covered root at or beyond every entry that the
// takeover does not carry over itself.
pub(super) open spec fn carried(prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>) -> bool {
    forall|i: int| 0 <= i < prior.len() ==> eligible(#[trigger] prior[i], all)
        || exists|j: int| 0 <= j < replay.len() && prior[i].root.0 <= (#[trigger] replay[j]).root.0
}

pub(super) open spec fn replayed(replay: Seq<CoveredRoot>, entry: RegisteredEntry) -> bool {
    exists|j: int| 0 <= j < replay.len() && (#[trigger] replay[j]).observation() == entry
}

proof fn crowned(prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, at: u64) -> (top: u64)
    requires winner(prior, all, replay, at).is_some(),
    ensures top >= at, greatest(prior, all, replay, top),
    decreases u64::MAX - at,
{
    if greatest(prior, all, replay, at) { at } else {
        let p = choose|p: u64| p > at && (#[trigger] winner(prior, all, replay, p)).is_some();
        assert(p > at && winner(prior, all, replay, p).is_some());
        crowned(prior, all, replay, p)
    }
}

proof fn retained(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, wanted: Set<u64>, out: Seq<RegisteredEntry>,
)
    requires
        positioned(prior), carried(prior, all, replay),
        selects(prior, all, replay, wanted, out),
    ensures reaches(prior, out),
{
    assert forall|i: int| 0 <= i < prior.len() implies exists|j: int| 0 <= j < out.len()
        && (#[trigger] prior[i]).root.0 <= (#[trigger] out[j]).root.0 by {
        let at = prior[i].root.0;
        let from = if eligible(prior[i], all) { at } else {
            let j = choose|j: int| 0 <= j < replay.len() && at <= (#[trigger] replay[j]).root.0;
            replay[j].root.0
        };
        if eligible(prior[i], all) {
            found(prior, at, i);
            assert(offered(prior, all, at) == Some(prior[i]));
        } else {
            let j = choose|j: int| 0 <= j < replay.len() && at <= (#[trigger] replay[j]).root.0;
            assert(holds(replay, from, j));
            assert(lookup(replay, from).is_some());
        }
        assert(winner(prior, all, replay, from).is_some());
        let top = crowned(prior, all, replay, from);
        assert(lookup(out, top) == winner(prior, all, replay, top));
        let k = choose|k: int| holds(out, top, k);
        assert(holds(out, top, k));
        assert(at <= out[k].root.0);
    }
}

// A selection invents nothing. Each entry was held before or was replayed.
pub(super) proof fn sourced(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, wanted: Set<u64>, out: Seq<RegisteredEntry>,
)
    requires selects(prior, all, replay, wanted, out),
    ensures forall|i: int| 0 <= i < out.len() ==> prior.contains(#[trigger] out[i]) || replayed(replay, out[i]),
{
    assert forall|i: int| 0 <= i < out.len() implies
        prior.contains(#[trigger] out[i]) || replayed(replay, out[i]) by {
        let at = out[i].root.0;
        found(out, at, i);
        assert(lookup(out, at) == Some(out[i]));
        assert(winner(prior, all, replay, at) == Some(out[i]));
        if offered(prior, all, at).is_some() {
            let k = choose|k: int| holds(prior, at, k);
            assert(holds(prior, at, k));
            assert(prior[k] == out[i]);
        } else {
            let k = choose|k: int| holds(replay, at, k);
            assert(holds(replay, at, k));
            assert(replay[k].observation() == out[i]);
        }
    }
}

// One source is read up to a cut.
spec fn split<E: Copy>(s: Seq<CoveredRoot<E>>, i: int, cut: int) -> bool {
    &&& 0 <= i <= s.len()
    &&& forall|k: int| 0 <= k < i ==> #[trigger] s[k].root.0 < cut
    &&& forall|k: int| i <= k < s.len() ==> #[trigger] s[k].root.0 >= cut
}

// Move one source past the next position of either source.
proof fn advance<E: Copy>(s: Seq<CoveredRoot<E>>, i: int, cut: int, at: u64)
    requires
        split(s, i, cut), cut <= at, i < s.len() ==> s[i].root.0 >= at,
        forall|j: int, k: int| 0 <= j < k < s.len() ==> #[trigger] s[j].root.0 < #[trigger] s[k].root.0,
    ensures
        forall|p: u64| cut <= p < at ==> #[trigger] lookup(s, p) is None,
        lookup(s, at) == if i < s.len() && s[i].root.0 == at { Some(s[i]) } else { None },
        split(s, if i < s.len() && s[i].root.0 == at { i + 1 } else { i }, at + 1),
{
    assert forall|k: int| i < k < s.len() implies #[trigger] s[k].root.0 > at by {
        assert(s[i].root.0 < s[k].root.0);
    }
    assert forall|p: u64| cut <= p < at implies #[trigger] lookup(s, p) is None by {
        assert forall|k: int| !holds(s, p, k) by {}
    }
    if i < s.len() && s[i].root.0 == at {
        assert(holds(s, at, i));
        let k = choose|k: int| holds(s, at, k);
        assert(k == i);
    } else {
        assert forall|k: int| !holds(s, at, k) by {}
    }
}

spec fn crest(out: Seq<RegisteredEntry>, aside: Option<RegisteredEntry>) -> Option<u64> {
    match aside {
        Some(record) => Some(record.root.0),
        None => if out.len() > 0 { Some(out.last().root.0) } else { None },
    }
}

// Every position below the cut is decided. A winner nobody requested is
// set aside, because it is stored only if no later one replaces it.
spec fn decided(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, wanted: Set<u64>,
    out: Seq<RegisteredEntry>, aside: Option<RegisteredEntry>, cut: int,
) -> bool {
    &&& positioned(out)
    &&& forall|p: u64| #[trigger] lookup(out, p) ==
        if p < cut && wanted.contains(p) { winner(prior, all, replay, p) } else { None }
    &&& forall|i: int| 0 <= i < out.len() ==> #[trigger] out[i].root.0 < cut
    &&& aside matches Some(record) ==> {
        &&& record.root.0 < cut && record.admissible() && !wanted.contains(record.root.0)
        &&& winner(prior, all, replay, record.root.0) == Some(record)
    }
    &&& forall|p: u64| p < cut && #[trigger] winner(prior, all, replay, p).is_some() ==>
        crest(out, aside).is_some() && p <= crest(out, aside).unwrap()
}

proof fn decide(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, wanted: Set<u64>,
    out: Seq<RegisteredEntry>, aside: Option<RegisteredEntry>, cut: int, at: u64,
    next: Seq<RegisteredEntry>, later: Option<RegisteredEntry>,
)
    requires
        decided(prior, all, replay, wanted, out, aside, cut), cut <= at,
        forall|p: u64| cut <= p < at ==> #[trigger] winner(prior, all, replay, p).is_none(),
        match winner(prior, all, replay, at) {
            Some(record) => record.root.0 == at && record.admissible() && if wanted.contains(at) {
                next == out.push(record) && later is None
            } else { next == out && later == Some(record) },
            None => next == out && later == aside,
        },
    ensures decided(prior, all, replay, wanted, next, later, at + 1),
{
    if let Some(record) = winner(prior, all, replay, at) {
        if wanted.contains(at) { extend(out, record); }
    }
    assert forall|p: u64| #[trigger] lookup(next, p) ==
        if p < at + 1 && wanted.contains(p) { winner(prior, all, replay, p) } else { None } by {
        assert(lookup(out, p) == if p < cut && wanted.contains(p) { winner(prior, all, replay, p) } else { None });
    }
    assert forall|p: u64| p < at + 1 && #[trigger] winner(prior, all, replay, p).is_some() implies
        crest(next, later).is_some() && p <= crest(next, later).unwrap() by {
        if winner(prior, all, replay, at).is_none() {
            assert(!winner(prior, all, replay, p).is_none());
            assert(p < cut);
        }
    }
}

proof fn finish(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, wanted: Set<u64>,
    out: Seq<RegisteredEntry>, aside: Option<RegisteredEntry>, cut: int, result: Seq<RegisteredEntry>,
)
    requires
        decided(prior, all, replay, wanted, out, aside, cut),
        split(prior, prior.len() as int, cut), split(replay, replay.len() as int, cut),
        result == match aside { Some(record) => out.push(record), None => out },
    ensures selects(prior, all, replay, wanted, result),
{
    let top = crest(out, aside);
    assert forall|p: u64| #[trigger] winner(prior, all, replay, p).is_some() implies p < cut by {
        if p >= cut {
            assert forall|k: int| !holds(prior, p, k) by {}
            assert forall|k: int| !holds(replay, p, k) by {}
        }
    }
    if let Some(record) = aside {
        assert forall|i: int| 0 <= i < out.len() implies #[trigger] out[i].root.0 < record.root.0 by {
            found(out, out[i].root.0, i);
            assert(winner(prior, all, replay, out[i].root.0).is_some());
        }
        extend(out, record);
    } else if out.len() > 0 {
        found(out, out.last().root.0, out.len() - 1);
    }
    assert(within(prior, all, replay, top));
    assert forall|p: u64| #[trigger] lookup(result, p) ==
        if wanted.contains(p) || greatest(prior, all, replay, p) { winner(prior, all, replay, p) }
        else { None } by {
        last_peak(prior, all, replay, top, p);
        assert(lookup(out, p) == if p < cut && wanted.contains(p) { winner(prior, all, replay, p) } else { None });
    }
    if let Some(at) = top { assert(lookup(result, at).is_some()); }
    assert forall|p: u64| #[trigger] winner(result, true, replay, p).is_some() implies
        top.is_some() && p <= top.unwrap() by {
        assert(winner(prior, all, replay, p).is_some());
    }
    assert(within(result, true, replay, top));
    assert forall|p: u64| #[trigger] greatest(result, true, replay, p) == #[trigger] greatest(prior, all, replay, p) by {
        last_peak(prior, all, replay, top, p);
        last_peak(result, true, replay, top, p);
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == eligible(record, all)))]
fn available(record: RegisteredEntry, all: bool) -> bool {
    all || matches!(record.evidence, ImageConstraint::Seal { .. })
}

/// Merge two ascending sources in one pass. A stored register wins its
/// position. The newest winner is kept even if nobody requested it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires positioned(prior@), coverage::ordered(replay@), btree_set_inv(wanted),
    ensures selects(prior@, all, replay@, wanted@, out@),
))]
fn retain(
    prior: &[RegisteredEntry], all: bool, replay: &[CoveredRoot], wanted: &BTreeSet<u64>,
) -> Vec<RegisteredEntry> {
    let mut out: Vec<RegisteredEntry> = Vec::new();
    let mut aside: Option<RegisteredEntry> = None;
    let mut i = 0;
    let mut j = 0;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost mut cut = 0int; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        projection::key_order();
        assert forall|p: u64| #[trigger] lookup(out@, p).is_none() by {}
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            positioned(prior@), coverage::ordered(replay@), btree_set_inv(wanted),
            obeys_cmp::<u64>(), obeys_cmp_concrete_eq::<u64>(),
            split(prior@, i as int, cut), split(replay@, j as int, cut),
            decided(prior@, all, replay@, wanted@, out@, aside, cut),
        decreases prior@.len() - i + replay@.len() - j,
    ))]
    while i < prior.len() || j < replay.len() {
        let at = if j == replay.len() || (i < prior.len() && prior[i].root.0 <= replay[j].root.0) {
            prior[i].root.0
        } else {
            replay[j].root.0
        };
        let stored = i < prior.len() && prior[i].root.0 == at;
        let replayed = j < replay.len() && replay[j].root.0 == at;
        let record = if stored && available(prior[i], all) { Some(prior[i]) }
            else if replayed { Some(replay[j].recorded()) }
            else { None };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost earlier = out@;
            let ghost held = aside;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            advance(prior@, i as int, cut, at);
            advance(replay@, j as int, cut, at);
            assert(record == winner(prior@, all, replay@, at));
        }
        if let Some(record) = record {
            let requested = wanted.contains(&at);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq(wanted, &at, requested); }
            if requested {
                out.push(record);
                aside = None;
            } else {
                aside = Some(record);
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            decide(prior@, all, replay@, wanted@, earlier, held, cut, at, out@, aside);
            cut = at as int + 1;
        }
        if stored { i += 1; }
        if replayed { j += 1; }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost earlier = out@;
        let ghost held = aside;
    }
    if let Some(record) = aside { out.push(record); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { finish(prior@, all, replay@, wanted@, earlier, held, cut, out@); }
    out
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
proof fn answered(
    prior: Seq<RegisteredEntry>, all: bool, history: Seq<CoveredRoot>,
    wanted: Set<u64>, out: Seq<RegisteredEntry>, p: u64,
)
    requires selects(prior, all, history, wanted, out), wanted.contains(p),
    ensures lookup(out, p) == winner(prior, all, history, p),
{}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires btree_set_inv(old(wanted)),
    ensures btree_set_inv(final(wanted)), final(wanted)@ == old(wanted)@.insert(at),
))]
fn request(wanted: &mut BTreeSet<u64>, at: u64) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { projection::key_order(); }
    let _added = wanted.insert(at);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq(old(wanted), wanted, at, _added); }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
// Two selections start from the same tagged value. Each can see a
// different replay, including entirely different control times.
pub(super) proof fn independent(
    prior: Seq<RegisteredEntry>, all: bool, wanted: Set<u64>,
    left: Seq<CoveredRoot>, right: Seq<CoveredRoot>, x: Seq<RegisteredEntry>, y: Seq<RegisteredEntry>,
)
    requires
        forall|p: u64| #[trigger] observed(lookup(left, p)) == #[trigger] observed(lookup(right, p)),
        selects(prior, all, left, wanted, x), selects(prior, all, right, wanted, y),
    ensures x == y,
{
    assert forall|p: u64| #[trigger] winner(prior, all, left, p) == #[trigger] winner(prior, all, right, p) by {
        assert(observed(lookup(left, p)) == observed(lookup(right, p)));
    }
    same_greatest(prior, all, left, prior, all, right);
    assert forall|p: u64| #[trigger] lookup(x, p) == #[trigger] lookup(y, p) by {
        assert(winner(prior, all, left, p) == winner(prior, all, right, p));
        assert(greatest(prior, all, left, p) == greatest(prior, all, right, p));
    }
    canonical(x, y);
}

pub(super) proof fn repeat(
    prior: Seq<RegisteredEntry>, all: bool, history: Seq<CoveredRoot>, wanted: Set<u64>,
    book: &RootRegister, recovered: Seq<CoveredRoot>, twice: Seq<RegisteredEntry>,
)
    requires
        book.consistent(),
        selects(prior, all, history, wanted, book.covered@),
        forall|p: u64| lookup(book.covered@, p).is_none() ==>
            #[trigger] observed(lookup(recovered, p)) == #[trigger] observed(lookup(history, p)),
        selects(book.covered@, true, recovered, wanted, twice),
    ensures twice == book.covered@,
{
    let once = book.covered@;
    // At occupied positions the register already wins the next edit.
    // At other positions only the catalog and its object constraint matter.
    assert forall|p: u64| #[trigger] winner(once, true, recovered, p) ==
        #[trigger] winner(once, true, history, p) by {
        if lookup(once, p).is_none() {
            assert(observed(lookup(recovered, p)) == observed(lookup(history, p)));
        }
    }
    same_greatest(once, true, recovered, once, true, history);
    assert forall|p: u64| #[trigger] lookup(once, p) == #[trigger] lookup(twice, p) by {
        assert(greatest(once, true, history, p) == greatest(prior, all, history, p));
        assert(greatest(once, true, recovered, p) == greatest(once, true, history, p));
        assert(winner(once, true, recovered, p) == winner(once, true, history, p));
    }
    canonical(once, twice);
}

// Two takeovers of one register with different epochs and demands. The
// histories already hold its installed seals. Whether the later writer
// starts from the original register or from the earlier writer's result
// changes nothing it stores.
pub(super) proof fn superseded(
    prior: Seq<RegisteredEntry>, left: Seq<CoveredRoot>, right: Seq<CoveredRoot>,
    early: Set<u64>, late: Set<u64>,
    first: Seq<RegisteredEntry>, second: Seq<RegisteredEntry>, direct: Seq<RegisteredEntry>,
)
    requires
        forall|p: u64| #[trigger] observed(lookup(left, p)) == #[trigger] observed(lookup(right, p)),
        forall|p: u64| #[trigger] offered(prior, false, p) is Some ==>
            observed(lookup(right, p)) == offered(prior, false, p),
        selects(prior, false, left, early, first),
        selects(first, false, right, late, second),
        selects(prior, false, right, late, direct),
    ensures second == direct,
{
    assert forall|p: u64| #[trigger] winner(first, false, right, p) == #[trigger] winner(prior, false, right, p) by {
        assert(observed(lookup(left, p)) == observed(lookup(right, p)));
        assert(offered(prior, false, p) is Some ==> observed(lookup(right, p)) == offered(prior, false, p));
        assert(winner(prior, false, left, p) == winner(prior, false, right, p));
        assert(lookup(first, p) == if early.contains(p) || greatest(prior, false, left, p) {
            winner(prior, false, left, p)
        } else { None });
    }
    same_greatest(first, false, right, prior, false, right);
    assert forall|p: u64| #[trigger] lookup(second, p) == #[trigger] lookup(direct, p) by {
        assert(greatest(first, false, right, p) == greatest(prior, false, right, p));
        assert(winner(first, false, right, p) == winner(prior, false, right, p));
    }
    canonical(second, direct);
}

pub(super) open spec fn demands(
    required: Set<u64>, newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
) -> Set<u64> {
    let first = match newest { Some(root) => required.insert(root.0), None => required };
    match staging { Some(root) => first.insert(root.0), None => first }
}

pub(super) open spec fn reply(
    prior: Seq<RegisteredEntry>, all: bool, history: Seq<CoveredRoot>, newest: Option<RegisteredRoot>,
) -> Option<RegisteredRoot> {
    match newest {
        Some(root) => match winner(prior, all, history, root.0) {
            Some(record) => Some(record.root),
            None => None,
        },
        None => None,
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl RootRegister {
    /// Select from the register actually observed for this edit. A
    /// requested position can be consumed only once, including on replay.
    /// The newest cut stands if the replay carries every entry a takeover drops.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            self.consistent(), self.epoch <= epoch,
            coverage::ordered(history.covered@), btree_set_inv(required),
        ensures
            out.0.epoch == epoch, out.0.consistent(),
            selects(self.covered@, self.epoch == epoch, history.covered@,
                demands(required@, newest, staging), out.0.covered@),
            out.1 == reply(self.covered@, self.epoch == epoch, history.covered@, newest),
            out.1 == match newest { Some(root) => out.0.occupant(root.0), None => None },
            out.0.settled_holds(required@, newest, staging),
            self.epoch == epoch && self.covered@ == out.0.covered@ && self.settled_holds(required@, newest, staging)
                ==> out.0.pending@ == self.pending@,
            forall|r: RegisteredRoot| #[trigger] out.0.withheld(r) ==
                (((self.epoch == epoch && self.withheld(r) && required@.contains(r.0))
                    || newest == Some(r) || staging == Some(r)) && out.0.lookup(r).is_none()),
            carried(self.covered@, self.epoch == epoch, history.covered@)
                ==> reaches(self.covered@, out.0.covered@),
    ))]
    pub(super) fn for_writer(
        &self, epoch: u64, history: &RootHistory, newest: Option<RegisteredRoot>,
        staging: Option<RegisteredRoot>, required: &BTreeSet<u64>,
    ) -> (Self, Option<RegisteredRoot>) {
        let same_epoch = self.epoch == epoch;
        let mut bases = required.clone();
        if let Some(root) = newest { request(&mut bases, root.0); }
        if let Some(root) = staging { request(&mut bases, root.0); }
        let covered = retain(&self.covered, same_epoch, history.winners(), &bases);
        let (next, answer) = self.writer_roots(epoch, covered, newest, staging, required);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(same_epoch == (self.epoch == epoch));
            let targets = demands(required@, newest, staging);
            if let Some(root) = newest {
                assert(targets.contains(root.0));
                answered(self.covered@, same_epoch, history.covered@, targets, next.covered@, root.0);
                next.winner_record(root.0);
            }
            if carried(self.covered@, same_epoch, history.covered@) {
                retained(self.covered@, same_epoch, history.covered@, targets, next.covered@);
            }
        }
        (next, answer)
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn positions(records: Seq<RegisteredEntry>) -> Seq<u64> {
    records.map(|_i: int, record: RegisteredEntry| record.root.0)
}

pub(super) open spec fn maximum(cuts: Seq<u64>, at: u64) -> bool {
    cuts.contains(at) && forall|p: u64| p > at ==> !(#[trigger] cuts.contains(p))
}

// A competitor need only answer whether each requested cut is present
// and which cut is newest. Its list may be unordered or have duplicates.
pub(super) open spec fn same_positions(a: Seq<u64>, requested: Set<u64>, b: Seq<u64>) -> bool {
    &&& forall|p: u64| requested.contains(p) ==> #[trigger] a.contains(p) == #[trigger] b.contains(p)
    &&& forall|p: u64| #[trigger] maximum(a, p) == #[trigger] maximum(b, p)
}

pub(super) proof fn least_positions(
    prior: Seq<RegisteredEntry>, all: bool, history: Seq<CoveredRoot>, requested: Set<u64>,
    records: Seq<RegisteredEntry>, other: Seq<u64>,
)
    requires
        selects(prior, all, history, requested, records),
        same_positions(positions(records), requested, other),
    ensures
        records.len() <= other.len(),
        positions(records).to_set().subset_of(other.to_set()),
        records.len() == other.len() ==> positions(records).to_set() == other.to_set() && other.no_duplicates(),
{
    let cuts = positions(records);
    assert forall|i: int, j: int| 0 <= i < j < cuts.len() implies #[trigger] cuts[i] != #[trigger] cuts[j] by {
        assert(records[i].root.0 != records[j].root.0);
    }
    assert(cuts.no_duplicates());
    cuts.unique_seq_to_set();
    cuts.to_set_ensures();
    other.to_set_ensures();
    other.lemma_cardinality_of_set();
    assert forall|p: u64| #[trigger] cuts.to_set().contains(p) implies other.to_set().contains(p) by {
        assert(cuts.contains(p));
        if !requested.contains(p) {
            let i = choose|i: int| 0 <= i < cuts.len() && cuts[i] == p;
            found(records, p, i);
            assert(greatest(prior, all, history, p));
            assert forall|q: u64| q > p implies !(#[trigger] cuts.contains(q)) by {
                if cuts.contains(q) {
                    let j = choose|j: int| 0 <= j < cuts.len() && cuts[j] == q;
                    found(records, q, j);
                    assert(winner(prior, all, history, q).is_none());
                    assert(lookup(records, q).is_none());
                }
            }
            assert(maximum(cuts, p));
            assert(maximum(other, p));
        }
        assert(other.contains(p));
    }
    vstd::set_lib::lemma_len_subset(cuts.to_set(), other.to_set());
    if records.len() == other.len() {
        vstd::set_lib::lemma_subset_equality(cuts.to_set(), other.to_set());
        other.lemma_no_dup_set_cardinality();
    }
}
}
