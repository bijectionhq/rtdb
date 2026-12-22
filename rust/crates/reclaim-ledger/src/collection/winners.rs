//! Consume each requested cut once. Register winners precede replay.
//! Delayed writers preserve old coverage within their epoch. A successor
//! carries only installed seals independently of its replayed history.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

use super::register::{CoveredRoot, ImageConstraint, RegisteredEntry, RegisteredRoot, RootRegister};
#[cfg(not(verus_keep_ghost))]
use crate::root_history::RootHistory;
#[cfg(verus_keep_ghost)]
use super::{boundary::positioned, coverage::{self, RootHistory}, projection};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

#[cfg(verus_keep_ghost)]
verus! {
use super::coverage::{holds, lookup};
use super::register::observed;

type Project<T> = spec_fn(T) -> RegisteredEntry;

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

// Lookup is independent of storage order as soon as positions are unique.
proof fn extend(s: Seq<RegisteredEntry>, record: RegisteredEntry)
    requires positioned(s), record.admissible(), lookup(s, record.root.0).is_none(),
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
        #[trigger] t[i].root.0 != #[trigger] t[j].root.0 by {
        if j == s.len() { assert(!holds(s, at, i)); }
        else { assert(s[i].root.0 != s[j].root.0); }
    }
    assert forall|p: u64| #[trigger] lookup(t, p) ==
        if p == at { Some(record) } else { lookup(s, p) } by {
        if p == at { found(t, p, s.len() as int); }
        else if lookup(s, p).is_some() {
            let i = choose|i: int| holds(s, p, i);
            found(t, p, i);
        } else {
            assert forall|i: int| !holds(t, p, i) by {
                if 0 <= i < s.len() { assert(!holds(s, p, i)); }
            }
        }
    }
}

spec fn choose_record(all: bool, requested: Set<u64>) -> spec_fn(RegisteredEntry) -> bool {
    |r: RegisteredEntry| eligible(r, all) && requested.contains(r.root.0)
}

spec fn consumed(
    s: Seq<RegisteredEntry>, all: bool, requested: Set<u64>, base: Seq<RegisteredEntry>,
    remaining: Set<u64>, out: Seq<RegisteredEntry>,
) -> bool {
    &&& positioned(out)
    &&& out == base + s.filter(choose_record(all, requested))
    &&& forall|p: u64| #[trigger] remaining.contains(p) ==
        (requested.contains(p) && offered(s, all, p).is_none())
    &&& forall|p: u64| #[trigger] lookup(out, p) ==
        if requested.contains(p) { offered(s, all, p) } else { lookup(base, p) }
}

proof fn consume_step(
    s: Seq<RegisteredEntry>, all: bool, record: RegisteredEntry, requested: Set<u64>, base: Seq<RegisteredEntry>,
    remaining: Set<u64>, out: Seq<RegisteredEntry>, next: Set<u64>, result: Seq<RegisteredEntry>,
)
    requires
        positioned(s), positioned(s.push(record)),
        consumed(s, all, requested, base, remaining, out),
        next == if eligible(record, all) { remaining.remove(record.root.0) } else { remaining },
        result == if eligible(record, all) && remaining.contains(record.root.0) { out.push(record) } else { out },
    ensures consumed(s.push(record), all, requested, base, next, result),
{
    let at = record.root.0;
    assert forall|i: int| !holds(s, at, i) by {
        if 0 <= i < s.len() {
            assert(s.push(record)[i].root.0 != s.push(record)[s.len() as int].root.0);
        }
    }
    assert(s.push(record)[s.len() as int].admissible());
    extend(s, record);
    assert(remaining.contains(at) == requested.contains(at));
    s.lemma_filter_push(record, choose_record(all, requested));
    if eligible(record, all) && remaining.contains(at) {
        extend(out, record);
        assert(base + s.push(record).filter(choose_record(all, requested)) =~= result);
    }
    assert forall|p: u64| #[trigger] next.contains(p) ==
        (requested.contains(p) && offered(s.push(record), all, p).is_none()) by {
        assert(remaining.contains(p) == (requested.contains(p) && offered(s, all, p).is_none()));
    }
    assert forall|p: u64| #[trigger] lookup(result, p) ==
        if requested.contains(p) { offered(s.push(record), all, p) } else { lookup(base, p) } by {
        assert(lookup(out, p) == if requested.contains(p) { offered(s, all, p) } else { lookup(base, p) });
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == eligible(record, all)))]
fn available(record: RegisteredEntry, all: bool) -> bool {
    all || matches!(record.evidence, ImageConstraint::Seal { .. })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == entry))]
fn retained(entry: RegisteredEntry) -> RegisteredEntry { entry }

// The unclaimed request positions are also the duplicate filter.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        forall|x: T| #[trigger] project.requires((x,)),
        forall|x: T, r: RegisteredEntry| #[trigger] project.ensures((x,), r) ==> r == view@(x),
        positioned(records@.map_values(view@)), positioned(old(out)@), btree_set_inv(old(wanted)),
        forall|p: u64| #[trigger] old(wanted)@.contains(p) ==> lookup(old(out)@, p).is_none(),
    ensures
        btree_set_inv(final(wanted)),
        consumed(records@.map_values(view@), all, old(wanted)@, old(out)@, final(wanted)@, final(out)@),
))]
fn consume<T: Copy, F: Fn(T) -> RegisteredEntry>(
    records: &[T], all: bool, wanted: &mut BTreeSet<u64>, out: &mut Vec<RegisteredEntry>, project: F,
    #[cfg(verus_keep_ghost)] view: Ghost<Project<T>>,
) {
    #[cfg(verus_keep_ghost)]
    proof! {
        projection::key_order();
        assert(records@.map_values(view@).take(0) =~= Seq::<RegisteredEntry>::empty());
        assert(records@.map_values(view@).take(0).filter(choose_record(all, wanted@)) =~= Seq::<RegisteredEntry>::empty());
        assert(out@ + Seq::<RegisteredEntry>::empty() =~= out@);
        assert forall|at: u64| #[trigger] lookup(records@.map_values(view@).take(0), at).is_none() by {}
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= records@.len(), positioned(records@.map_values(view@)),
            forall|x: T| #[trigger] project.requires((x,)),
            forall|x: T, r: RegisteredEntry| #[trigger] project.ensures((x,), r) ==> r == view@(x),
            btree_set_inv(wanted), obeys_cmp::<u64>(), obeys_cmp_concrete_eq::<u64>(),
            consumed(records@.map_values(view@).take(i as int), all, old(wanted)@, old(out)@, wanted@, out@),
        decreases records@.len() - i,
    ))]
    while i < records.len() {
        let record = project(records[i]);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = *wanted;
            let ghost previous = out@;
        }
        if available(record, all) {
            let claimed = wanted.remove(&record.root.0);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq(&before, wanted, &record.root.0, claimed);
            }
            if claimed { out.push(record); }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(records@.map_values(view@).take(i + 1) =~= records@.map_values(view@).take(i as int).push(record));
            assert(positioned(records@.map_values(view@).take(i as int)));
            assert(positioned(records@.map_values(view@).take(i + 1)));
            consume_step(records@.map_values(view@).take(i as int), all, record, old(wanted)@, old(out)@,
                before@, previous, wanted@, out@);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(records@.map_values(view@).take(i as int) =~= records@.map_values(view@)); }
}

#[cfg(verus_keep_ghost)]
verus! {
spec fn observations(records: Seq<CoveredRoot>) -> Seq<RegisteredEntry> {
    records.map_values(|r: CoveredRoot| r.observation())
}

proof fn observed_positions(s: Seq<CoveredRoot>)
    requires coverage::ordered(s),
    ensures positioned(observations(s)),
{
    let t = observations(s);
    assert forall|i: int| 0 <= i < t.len() implies #[trigger] t[i].admissible() by {
        assert(s[i].well_formed());
    }
    assert forall|i: int, j: int| 0 <= i < j < t.len() implies
        #[trigger] t[i].root.0 != #[trigger] t[j].root.0 by {
        assert(s[i].root.0 < s[j].root.0);
    }
}

proof fn observed_at(s: Seq<CoveredRoot>, at: u64)
    requires positioned(observations(s)),
    ensures lookup(observations(s), at) == observed(lookup(s, at)),
{
    let t = observations(s);
    if lookup(s, at).is_some() {
        let i = choose|i: int| holds(s, at, i);
        found(t, at, i);
    } else {
        assert forall|i: int| !holds(t, at, i) by {
            if 0 <= i < t.len() { assert(!holds(s, at, i)); }
        }
    }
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
}

// The hot projection is ordered. The prior register may be in any order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires positioned(prior@), coverage::ordered(replay@),
    ensures within(prior@, all, replay@, out),
))]
fn peak(prior: &[RegisteredEntry], all: bool, replay: &[CoveredRoot]) -> Option<u64> {
    let mut limit = match replay.last() {
        Some(record) => Some(record.root.0),
        None => None,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        if replay@.len() > 0 {
            let last = replay@.len() - 1;
            coverage::found(replay@, replay@[last].root.0, last);
            assert forall|i: int| 0 <= i < replay@.len() implies
                limit.is_some() && #[trigger] replay@[i].root.0 <= limit.unwrap() by {
                if i < last { assert(replay@[i].root.0 < replay@[last].root.0); }
            }
        }
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= prior@.len(), positioned(prior@),
            limit matches Some(at) ==> winner(prior@, all, replay@, at).is_some(),
            forall|j: int| 0 <= j < replay@.len() ==>
                limit.is_some() && #[trigger] replay@[j].root.0 <= limit.unwrap(),
            forall|j: int| 0 <= j < i && #[trigger] eligible(prior@[j], all) ==>
                limit.is_some() && prior@[j].root.0 <= limit.unwrap(),
        decreases prior@.len() - i,
    ))]
    while i < prior.len() {
        let record = prior[i];
        if available(record, all) && match limit { Some(top) => record.root.0 > top, None => true } {
            #[cfg(verus_keep_ghost)]
            proof! { found(prior@, record.root.0, i as int); }
            limit = Some(record.root.0);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|p: u64| #[trigger] winner(prior@, all, replay@, p).is_some() implies
            limit.is_some() && p <= limit.unwrap() by {
            if offered(prior@, all, p).is_some() {
                let j = choose|j: int| holds(prior@, p, j);
                assert(eligible(prior@[j], all));
            } else {
                let j = choose|j: int| holds(replay@, p, j);
                assert(replay@[j].root.0 == p);
            }
        }
    }
    limit
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn selects(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, requested: Set<u64>, out: Seq<RegisteredEntry>,
) -> bool {
    &&& positioned(out)
    &&& forall|p: u64| #[trigger] lookup(out, p) ==
        if requested.contains(p) || greatest(prior, all, replay, p) { winner(prior, all, replay, p) }
        else { None }
    &&& forall|p: u64| #[trigger] greatest(out, true, replay, p) == #[trigger] greatest(prior, all, replay, p)
    &&& all && (forall|p: u64| #[trigger] lookup(prior, p) == #[trigger] lookup(out, p)) ==> out == prior
}

proof fn keep_all(s: Seq<RegisteredEntry>, requested: Set<u64>)
    requires forall|i: int| 0 <= i < s.len() ==> requested.contains(#[trigger] s[i].root.0),
    ensures s.filter(choose_record(true, requested)) == s,
    decreases s.len(),
{
    if s.len() > 0 {
        keep_all(s.drop_last(), requested);
        assert(requested.contains(s[s.len() - 1].root.0));
        assert(s.drop_last().push(s.last()) =~= s);
        assert(choose_record(true, requested)(s.last()));
        s.drop_last().lemma_filter_push(s.last(), choose_record(true, requested));
    } else {
        assert(s.filter(choose_record(true, requested)) =~= s);
    }
}

// Keeping all existing positions leaves the ordered fields intact. Any
// added suffix would have to repeat a position, contradicting validation.
proof fn unchanged(prior: Seq<RegisteredEntry>, requested: Set<u64>, suffix: Seq<RegisteredEntry>, out: Seq<RegisteredEntry>)
    requires
        positioned(prior), positioned(out),
        out == prior.filter(choose_record(true, requested)) + suffix,
        forall|p: u64| #[trigger] lookup(prior, p) == #[trigger] lookup(out, p),
        forall|p: u64| #[trigger] lookup(out, p).is_some() ==> requested.contains(p),
    ensures out == prior,
{
    assert forall|i: int| 0 <= i < prior.len() implies requested.contains(#[trigger] prior[i].root.0) by {
        found(prior, prior[i].root.0, i);
        assert(lookup(out, prior[i].root.0) == Some(prior[i]));
        assert(lookup(out, prior[i].root.0).is_some());
        assert(requested.contains(prior[i].root.0));
    }
    keep_all(prior, requested);
    if out.len() > prior.len() {
        let i = prior.len() as int;
        let p = out[i].root.0;
        found(out, p, i);
        assert(lookup(prior, p).is_some());
        let j = choose|j: int| holds(prior, p, j);
        assert(out[j] == prior[j]);
        assert(out[j].root.0 != out[i].root.0);
    }
    assert(out =~= prior);
}

proof fn joined(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, targets: Set<u64>,
    first: Seq<RegisteredEntry>, remaining: Set<u64>, out: Seq<RegisteredEntry>, unused: Set<u64>,
)
    requires
        coverage::ordered(replay),
        consumed(prior, all, targets, Seq::empty(), remaining, first),
        consumed(observations(replay), true, remaining, first, unused, out),
    ensures
        forall|p: u64| #[trigger] lookup(out, p) ==
            if targets.contains(p) { winner(prior, all, replay, p) } else { None },
{
    observed_positions(replay);
    assert forall|p: u64| #[trigger] lookup(out, p) ==
        if targets.contains(p) { winner(prior, all, replay, p) } else { None } by {
        observed_at(replay, p);
        assert(remaining.contains(p) == (targets.contains(p) && offered(prior, all, p).is_none()));
        assert(lookup(Seq::<RegisteredEntry>::empty(), p).is_none());
        assert(lookup(first, p) == if targets.contains(p) { offered(prior, all, p) } else { None });
    }
}

// The order of the stored vector matters to write suppression. A
// predecessor can already be in arbitrary order. Preserve eligible
// incumbents first and append still-needed observations in replay order.
spec fn merged(
    prior: Seq<RegisteredEntry>, all: bool, candidates: Seq<RegisteredEntry>,
    wanted: Set<u64>, latest: Option<u64>,
) -> Seq<RegisteredEntry> {
    let targets = match latest { Some(p) => wanted.insert(p), None => wanted };
    let remaining = targets.filter(|p: u64| offered(prior, all, p).is_none());
    prior.filter(choose_record(all, targets)) + candidates.filter(choose_record(true, remaining))
}

#[verifier::opaque]
spec fn materialized(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>,
    wanted: Set<u64>, out: Seq<RegisteredEntry>,
) -> bool {
    exists|latest: Option<u64>| #[trigger] within(prior, all, replay, latest) &&
        out == merged(prior, all, observations(replay), wanted, latest)
}

#[verifier::opaque]
pub(super) closed spec fn arranged(
    prior: Seq<RegisteredEntry>, all: bool, history: Seq<CoveredRoot>,
    wanted: Set<u64>, out: Seq<RegisteredEntry>,
) -> bool {
    exists|hot: Seq<CoveredRoot>| #[trigger] projection::projects(history, u64::MAX, wanted, hot)
        && materialized(prior, all, hot, wanted, out)
}

proof fn materialize(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, requested: Set<u64>,
    latest: Option<u64>, targets: Set<u64>, first: Seq<RegisteredEntry>, remaining: Set<u64>,
    out: Seq<RegisteredEntry>, unused: Set<u64>,
)
    requires
        within(prior, all, replay, latest),
        targets == match latest { Some(at) => requested.insert(at), None => requested },
        consumed(prior, all, targets, Seq::empty(), remaining, first),
        consumed(observations(replay), true, remaining, first, unused, out),
    ensures materialized(prior, all, replay, requested, out),
{
    reveal(materialized);
    assert(first =~= prior.filter(choose_record(all, targets)));
    assert(remaining =~= targets.filter(|p: u64| offered(prior, all, p).is_none()));
    assert(out == merged(prior, all, observations(replay), requested, latest));
}

proof fn arrange(
    prior: Seq<RegisteredEntry>, all: bool, history: Seq<CoveredRoot>, wanted: Set<u64>,
    hot: Seq<CoveredRoot>, out: Seq<RegisteredEntry>,
)
    requires
        projection::projects(history, u64::MAX, wanted, hot), materialized(prior, all, hot, wanted, out),
    ensures arranged(prior, all, history, wanted, out),
{
    reveal(arranged);
}

// Selecting every stored position again leaves the vector as it was.
proof fn stable(
    prior: Seq<RegisteredEntry>, replay: Seq<CoveredRoot>, targets: Set<u64>,
    first: Seq<RegisteredEntry>, remaining: Set<u64>, out: Seq<RegisteredEntry>, unused: Set<u64>,
)
    requires
        positioned(prior), positioned(out), coverage::ordered(replay),
        consumed(prior, true, targets, Seq::empty(), remaining, first),
        consumed(observations(replay), true, remaining, first, unused, out),
        forall|p: u64| #[trigger] lookup(prior, p) == #[trigger] lookup(out, p),
    ensures out == prior,
{
    assert forall|p: u64| #[trigger] lookup(out, p).is_some() implies targets.contains(p) by {
        joined(prior, true, replay, targets, first, remaining, out, unused);
    }
    assert(Seq::empty() + prior.filter(choose_record(true, targets)) =~=
        prior.filter(choose_record(true, targets)));
    unchanged(prior, targets, observations(replay).filter(choose_record(true, remaining)), out);
}

// The newest winner is the newest entry of the selection itself.
proof fn same_peak(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, targets: Set<u64>,
    latest: Option<u64>,
    first: Seq<RegisteredEntry>, remaining: Set<u64>, out: Seq<RegisteredEntry>, unused: Set<u64>,
)
    requires
        coverage::ordered(replay), within(prior, all, replay, latest),
        latest matches Some(top) ==> targets.contains(top),
        consumed(prior, all, targets, Seq::empty(), remaining, first),
        consumed(observations(replay), true, remaining, first, unused, out),
    ensures
        positioned(out),
        forall|p: u64| #[trigger] greatest(out, true, replay, p) == #[trigger] greatest(prior, all, replay, p),
{
    joined(prior, all, replay, targets, first, remaining, out, unused);
    if let Some(top) = latest {
        assert(winner(out, true, replay, top).is_some());
    }
    assert forall|p: u64| #[trigger] winner(out, true, replay, p).is_some() implies
        latest.is_some() && p <= latest.unwrap() by {
        assert(winner(prior, all, replay, p).is_some());
    }
    assert(within(out, true, replay, latest));
    assert forall|p: u64| #[trigger] greatest(out, true, replay, p) == #[trigger] greatest(prior, all, replay, p) by {
        last_peak(prior, all, replay, latest, p);
        last_peak(out, true, replay, latest, p);
    }
}

proof fn chosen(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, requested: Set<u64>,
    latest: Option<u64>, targets: Set<u64>,
    first: Seq<RegisteredEntry>, remaining: Set<u64>, out: Seq<RegisteredEntry>, unused: Set<u64>, p: u64,
)
    requires
        coverage::ordered(replay), within(prior, all, replay, latest),
        targets == match latest { Some(at) => requested.insert(at), None => requested },
        consumed(prior, all, targets, Seq::empty(), remaining, first),
        consumed(observations(replay), true, remaining, first, unused, out),
    ensures
        lookup(out, p) == if requested.contains(p) || greatest(prior, all, replay, p) {
            winner(prior, all, replay, p)
        } else { None },
{
    joined(prior, all, replay, targets, first, remaining, out, unused);
    last_peak(prior, all, replay, latest, p);
}

proof fn combined(
    prior: Seq<RegisteredEntry>, all: bool, replay: Seq<CoveredRoot>, requested: Set<u64>,
    latest: Option<u64>, targets: Set<u64>, first: Seq<RegisteredEntry>, remaining: Set<u64>,
    out: Seq<RegisteredEntry>, unused: Set<u64>,
)
    requires
        positioned(prior), coverage::ordered(replay), within(prior, all, replay, latest),
        targets == match latest { Some(at) => requested.insert(at), None => requested },
        consumed(prior, all, targets, Seq::empty(), remaining, first),
        consumed(observations(replay), true, remaining, first, unused, out),
    ensures selects(prior, all, replay, requested, out),
{
    hide(consumed);
    hide(within);
    hide(winner);
    hide(greatest);
    same_peak(prior, all, replay, targets, latest, first, remaining, out, unused);
    assert forall|p: u64| #[trigger] lookup(out, p) ==
        if requested.contains(p) || greatest(prior, all, replay, p) { winner(prior, all, replay, p) }
        else { None } by {
        chosen(prior, all, replay, requested, latest, targets, first, remaining, out, unused, p);
    }
    if all && (forall|p: u64| #[trigger] lookup(prior, p) == #[trigger] lookup(out, p)) {
        stable(prior, replay, targets, first, remaining, out, unused);
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires btree_set_inv(old(wanted)),
    ensures btree_set_inv(final(wanted)), final(wanted)@ == old(wanted)@.insert(at),
))]
fn request(wanted: &mut BTreeSet<u64>, at: u64) {
    #[cfg(verus_keep_ghost)]
    proof! { projection::key_order(); }
    let _added = wanted.insert(at);
    #[cfg(verus_keep_ghost)]
    proof! { lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq(old(wanted), wanted, at, _added); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires positioned(prior@), coverage::ordered(replay@), btree_set_inv(&wanted),
    ensures
        selects(prior@, all, replay@, wanted@, out@),
        materialized(prior@, all, replay@, wanted@, out@),
))]
fn retain(
    prior: &[RegisteredEntry], all: bool, replay: &[CoveredRoot], mut wanted: BTreeSet<u64>,
) -> Vec<RegisteredEntry> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost requested = wanted@; }
    let latest = peak(prior, all, replay);
    if let Some(at) = latest { request(&mut wanted, at); }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost targets = wanted@; }
    let mut out = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! { assert forall|p: u64| #[trigger] lookup(out@, p).is_none() by {} }
    #[cfg(verus_keep_ghost)]
    proof! { assert(prior@.map_values(|entry: RegisteredEntry| entry) =~= prior@); }
    consume(
        prior, all, &mut wanted, &mut out, retained,
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(|entry: RegisteredEntry| entry) },
    );
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost first = out@;
        let ghost remaining = wanted@;
    }
    #[cfg(verus_keep_ghost)]
    proof! { observed_positions(replay@); }
    consume(
        replay, true, &mut wanted, &mut out, CoveredRoot::recorded,
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(|record: CoveredRoot| record.observation()) },
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        materialize(prior@, all, replay@, requested, latest, targets, first, remaining, out@, wanted@);
        combined(prior@, all, replay@, requested, latest, targets, first, remaining, out@, wanted@);
    }
    out
}

#[cfg(verus_keep_ghost)]
verus! {
proof fn visible(s: Seq<CoveredRoot>, at: u64)
    requires coverage::ordered(s),
    ensures projection::visible(s, u64::MAX, at) == lookup(s, at),
{
    if lookup(s, at).is_some() {
        let i = choose|i: int| holds(s, at, i);
        assert(s[i].well_formed());
    }
}

proof fn last_record(s: Seq<CoveredRoot>, at: u64)
    requires coverage::ordered(s), lookup(s, at).is_some(),
    ensures exists|top: u64| top >= at && #[trigger] projection::latest(s, u64::MAX, top),
{
    let i = choose|i: int| holds(s, at, i);
    let last = s.len() - 1;
    let top = s[last].root.0;
    coverage::found(s, top, last);
    visible(s, top);
    if i < last { assert(s[i].root.0 < top); }
    assert forall|q: u64| q > top implies #[trigger] projection::visible(s, u64::MAX, q).is_none() by {
        if lookup(s, q).is_some() {
            let j = choose|j: int| holds(s, q, j);
            assert(j == last || s[j].root.0 < top);
        }
    }
    assert(projection::latest(s, u64::MAX, top));
}

proof fn projected(
    prior: Seq<RegisteredEntry>, all: bool, history: Seq<CoveredRoot>, wanted: Set<u64>, hot: Seq<CoveredRoot>, at: u64,
)
    requires coverage::ordered(history), projection::projects(history, u64::MAX, wanted, hot),
    ensures
        greatest(prior, all, history, at) == greatest(prior, all, hot, at),
        wanted.contains(at) || greatest(prior, all, history, at)
            ==> winner(prior, all, history, at) == winner(prior, all, hot, at),
{
    visible(history, at);
    if greatest(prior, all, history, at) {
        assert forall|p: u64| p > at implies #[trigger] projection::visible(history, u64::MAX, p).is_none() by {
            assert(winner(prior, all, history, p).is_none());
        }
        if lookup(history, at).is_some() { assert(projection::latest(history, u64::MAX, at)); }
        assert forall|p: u64| p > at implies #[trigger] winner(prior, all, hot, p).is_none() by {
            assert(winner(prior, all, history, p).is_none());
            assert(lookup(hot, p).is_none());
        }
    }
    if greatest(prior, all, hot, at) {
        assert forall|p: u64| p > at implies #[trigger] winner(prior, all, history, p).is_none() by {
            assert(winner(prior, all, hot, p).is_none());
            if lookup(history, p).is_some() {
                last_record(history, p);
                let top = choose|top: u64| top >= p && #[trigger] projection::latest(history, u64::MAX, top);
                assert(winner(prior, all, hot, top).is_none());
                assert(lookup(hot, top).is_some());
            }
        }
    }
}

proof fn answered(
    prior: Seq<RegisteredEntry>, all: bool, history: Seq<CoveredRoot>,
    wanted: Set<u64>, out: Seq<RegisteredEntry>, p: u64,
)
    requires selects(prior, all, history, wanted, out), wanted.contains(p),
    ensures lookup(out, p) == winner(prior, all, history, p),
{}

// Freezing first, then joining, makes exactly the same choices as
// retaining against the full hot history, including a delayed publication.
proof fn full_history(
    prior: Seq<RegisteredEntry>, all: bool, history: Seq<CoveredRoot>,
    wanted: Set<u64>, hot: Seq<CoveredRoot>, out: Seq<RegisteredEntry>,
)
    requires
        coverage::ordered(history), projection::projects(history, u64::MAX, wanted, hot),
        selects(prior, all, hot, wanted, out),
    ensures selects(prior, all, history, wanted, out),
{
    assert forall|p: u64| #[trigger] lookup(out, p) ==
        if wanted.contains(p) || greatest(prior, all, history, p) { winner(prior, all, history, p) }
        else { None } by {
        projected(prior, all, history, wanted, hot, p);
    }
    assert forall|p: u64| #[trigger] greatest(out, true, history, p) == #[trigger] greatest(prior, all, history, p) by {
        projected(prior, all, history, wanted, hot, p);
        projected(out, true, history, wanted, hot, p);
        assert(greatest(out, true, hot, p) == greatest(prior, all, hot, p));
    }
}

proof fn latest_in(
    a: Seq<CoveredRoot>, b: Seq<CoveredRoot>, p: u64,
)
    requires
        coverage::ordered(a), coverage::ordered(b),
        forall|q: u64| #[trigger] observed(lookup(a, q)) == #[trigger] observed(lookup(b, q)),
        projection::latest(a, u64::MAX, p),
    ensures projection::latest(b, u64::MAX, p),
{
    visible(a, p);
    visible(b, p);
    assert(observed(lookup(a, p)) == observed(lookup(b, p)));
    assert forall|q: u64| q > p implies #[trigger] projection::visible(b, u64::MAX, q).is_none() by {
        visible(a, q);
        visible(b, q);
        assert(projection::visible(a, u64::MAX, q).is_none());
        assert(observed(lookup(a, q)) == observed(lookup(b, q)));
    }
}

proof fn observed_inclusion(a: Seq<CoveredRoot>, b: Seq<CoveredRoot>)
    requires
        coverage::ordered(a), coverage::ordered(b),
        forall|p: u64| #[trigger] observed(lookup(a, p)) == #[trigger] observed(lookup(b, p)),
    ensures
        observations(a).len() <= observations(b).len(),
        observations(a).len() == observations(b).len() ==> observations(a) == observations(b),
{
    let left = observations(a);
    let right = observations(b);
    assert forall|i: int, j: int| 0 <= i < j < left.len() implies
        #[trigger] left[i].root.0 < #[trigger] left[j].root.0 by {
        assert(a[i].root.0 < a[j].root.0);
    }
    assert forall|i: int, j: int| 0 <= i < j < right.len() implies
        #[trigger] right[i].root.0 < #[trigger] right[j].root.0 by {
        assert(b[i].root.0 < b[j].root.0);
    }
    assert forall|i: int| 0 <= i < left.len() implies right.contains(#[trigger] left[i]) by {
        let p = a[i].root.0;
        coverage::found(a, p, i);
        assert(observed(lookup(a, p)) == observed(lookup(b, p)));
        let j = choose|j: int| holds(b, p, j);
        assert(left[i] == right[j]);
    }
    super::search::inclusion(left, right, |r: RegisteredEntry| r.root.0);
}

proof fn projected_observations(
    left: Seq<CoveredRoot>, right: Seq<CoveredRoot>, wanted: Set<u64>,
    a: Seq<CoveredRoot>, b: Seq<CoveredRoot>,
)
    requires
        coverage::ordered(left), coverage::ordered(right),
        forall|p: u64| #[trigger] observed(lookup(left, p)) == #[trigger] observed(lookup(right, p)),
        projection::projects(left, u64::MAX, wanted, a),
        projection::projects(right, u64::MAX, wanted, b),
    ensures
        forall|p: u64| #[trigger] observed(lookup(a, p)) == #[trigger] observed(lookup(b, p)),
        observations(a) == observations(b),
{
    assert forall|p: u64| #[trigger] observed(lookup(a, p)) == #[trigger] observed(lookup(b, p)) by {
        if projection::latest(left, u64::MAX, p) { latest_in(left, right, p); }
        if projection::latest(right, u64::MAX, p) { latest_in(right, left, p); }
        visible(left, p);
        visible(right, p);
        assert(observed(lookup(left, p)) == observed(lookup(right, p)));
    }
    observed_inclusion(a, b);
    observed_inclusion(b, a);
}

// Two selections start from the same tagged value. Each can see a
// different ordered replay, including entirely different control times.
pub(super) proof fn independent(
    prior: Seq<RegisteredEntry>, all: bool, wanted: Set<u64>,
    left: Seq<CoveredRoot>, right: Seq<CoveredRoot>, x: Seq<RegisteredEntry>, y: Seq<RegisteredEntry>,
)
    requires
        coverage::ordered(left), coverage::ordered(right),
        forall|p: u64| #[trigger] observed(lookup(left, p)) == #[trigger] observed(lookup(right, p)),
        arranged(prior, all, left, wanted, x), arranged(prior, all, right, wanted, y),
    ensures x == y,
{
    reveal(arranged);
    reveal(materialized);
    let a = choose|hot: Seq<CoveredRoot>| projection::projects(left, u64::MAX, wanted, hot)
        && materialized(prior, all, hot, wanted, x);
    let b = choose|hot: Seq<CoveredRoot>| projection::projects(right, u64::MAX, wanted, hot)
        && materialized(prior, all, hot, wanted, y);
    projected_observations(left, right, wanted, a, b);
    let l = choose|limit: Option<u64>| within(prior, all, a, limit) &&
        x == merged(prior, all, observations(a), wanted, limit);
    let r = choose|limit: Option<u64>| within(prior, all, b, limit) &&
        y == merged(prior, all, observations(b), wanted, limit);
    if let Some(p) = l {
        assert(observed(lookup(a, p)) == observed(lookup(b, p)));
        assert(winner(prior, all, b, p).is_some());
        assert(r.is_some() && p <= r.unwrap());
    }
    if let Some(p) = r {
        assert(observed(lookup(a, p)) == observed(lookup(b, p)));
        assert(winner(prior, all, a, p).is_some());
        assert(l.is_some() && p <= l.unwrap());
    }
    assert(l == r);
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
    assert forall|p: u64| #[trigger] lookup(once, p) == #[trigger] lookup(twice, p) by {
        assert(greatest(once, true, history, p) == greatest(prior, all, history, p));
        assert(greatest(once, true, recovered, p) == greatest(once, true, history, p)) by {
            assert(winner(once, true, recovered, p) == winner(once, true, history, p));
            if greatest(once, true, history, p) {
                assert forall|q: u64| q > p implies #[trigger] winner(once, true, recovered, q).is_none() by {
                    assert(winner(once, true, history, q).is_none());
                }
            }
            if greatest(once, true, recovered, p) {
                assert forall|q: u64| q > p implies #[trigger] winner(once, true, history, q).is_none() by {
                    assert(winner(once, true, recovered, q).is_none());
                }
            }
        }
    }
}
}

#[cfg(verus_keep_ghost)]
verus! {
// Two takeovers of one register with different epochs and demands. The
// histories already hold its installed seals. Whether the later writer
// starts from the original register or from the earlier writer's result
// changes no winner.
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
    ensures forall|p: u64| #[trigger] lookup(second, p) == #[trigger] lookup(direct, p),
{
    assert forall|p: u64| #[trigger] winner(first, false, right, p) == #[trigger] winner(prior, false, right, p) by {
        assert(observed(lookup(left, p)) == observed(lookup(right, p)));
        assert(winner(prior, false, left, p) == winner(prior, false, right, p)) by {
            assert(offered(prior, false, p) is Some ==> observed(lookup(right, p)) == offered(prior, false, p));
        }
        assert(lookup(first, p) == if early.contains(p) || greatest(prior, false, left, p) {
            winner(prior, false, left, p)
        } else { None });
        assert(offered(prior, false, p) is Some ==> observed(lookup(right, p)) == offered(prior, false, p));
    }
    assert forall|p: u64| #[trigger] greatest(first, false, right, p) == #[trigger] greatest(prior, false, right, p) by {
        if greatest(first, false, right, p) {
            assert forall|q: u64| q > p implies #[trigger] winner(prior, false, right, q).is_none() by {
                assert(winner(first, false, right, q) == winner(prior, false, right, q));
            }
        }
        if greatest(prior, false, right, p) {
            assert forall|q: u64| q > p implies #[trigger] winner(first, false, right, q).is_none() by {
                assert(winner(first, false, right, q) == winner(prior, false, right, q));
            }
        }
    }
    assert forall|p: u64| #[trigger] lookup(second, p) == #[trigger] lookup(direct, p) by {
        assert(greatest(first, false, right, p) == greatest(prior, false, right, p));
        assert(winner(first, false, right, p) == winner(prior, false, right, p));
    }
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootRegister {
    /// Select from the register actually observed for this edit. A
    /// requested position can be consumed only once, including on replay.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self.consistent(), self.epoch <= epoch,
            coverage::ordered(history.covered@), btree_set_inv(required),
        ensures
            self.advanced(out.0, epoch), out.0.consistent(),
            selects(self.covered@, self.epoch == epoch, history.covered@,
                demands(required@, newest, staging), out.0.covered@),
            arranged(self.covered@, self.epoch == epoch, history.covered@,
                demands(required@, newest, staging), out.0.covered@),
            out.1 == reply(self.covered@, self.epoch == epoch, history.covered@, newest),
            out.1 == match newest { Some(root) => out.0.occupant(root.0), None => None },
            out.0.settled_holds(required@, newest, staging),
            out.0.pending@ == self.holds_in_order(epoch, out.0.covered@, required@, newest, staging),
            self.epoch == epoch && self.covered@ == out.0.covered@ && self.settled_holds(required@, newest, staging)
                ==> out.0.pending@ == self.pending@,
            forall|r: RegisteredRoot| #[trigger] out.0.withheld(r) ==
                (((self.epoch == epoch && self.withheld(r) && required@.contains(r.0))
                    || newest == Some(r) || staging == Some(r)) && out.0.lookup(r).is_none()),
    ))]
    pub(super) fn for_writer(
        &self, epoch: u64, history: &RootHistory, newest: Option<RegisteredRoot>,
        staging: Option<RegisteredRoot>, required: &BTreeSet<u64>,
    ) -> (Self, Option<RegisteredRoot>) {
        let same_epoch = self.epoch == epoch;
        let mut bases = required.clone();
        if let Some(root) = newest { request(&mut bases, root.0); }
        if let Some(root) = staging { request(&mut bases, root.0); }
        let hot = history.projection(u64::MAX, &bases);
        let covered = retain(&self.covered, same_epoch, &hot, bases);
        let (next, answer) = self.writer_roots(epoch, covered, newest, staging, required);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(same_epoch == (self.epoch == epoch));
            let targets = demands(required@, newest, staging);
            full_history(self.covered@, same_epoch, history.covered@, targets, hot@, next.covered@);
            arrange(self.covered@, same_epoch, history.covered@, targets, hot@, next.covered@);
            if let Some(root) = newest {
                assert(targets.contains(root.0));
                answered(self.covered@, same_epoch, history.covered@, targets, next.covered@, root.0);
                next.winner_record(root.0);
            }
        }
        (next, answer)
    }
}

#[cfg(verus_keep_ghost)]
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
