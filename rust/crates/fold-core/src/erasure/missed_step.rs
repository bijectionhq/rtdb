//! Until when work may go on under older masks: no longer than the first deadline of an erase that they miss.
//!
//! Masks that hold a later erase of a row no longer show the ones before it. So a row stands for a span of admission times,
//! from the erase that the older masks hold ([`mark_span`]), and every erase recorded in the span counts ([`span_deadline`]).
//! One that no record names refuses. [`missed_spans`], [`earliest_of`] and [`earliest_in`] are the walks: an entry that one of
//! them passed over would let a read serve an erased row past the bound of its erase.
//!
//! Verus area `missed_erases`. That the map of the records is a map is its premise, as [`rtdb_value::keyed`] says.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_value::{keyed::Ascending, timestamp::Timestamp};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::keyed::{Ordered, Shown, between};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

use super::{join_step::note, mark_step::EraseMark};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::join_step::{at, met, one_more_is_met, pairs_walk, sound, walks};

/// A missed erase has no recorded deadline.
#[cfg(not(all(verus_keep_ghost, not(feature = "verus"))))]
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Unrecorded;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

#[derive(Clone, Copy)]
pub(super) struct Unrecorded;

}

/// The admission times of the erases that a row may miss: above the first, where there is one, and at or below the second.
pub(super) type Span = (Option<Timestamp>, Timestamp);

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

broadcast use {
    axiom_key_obeys_cmp_spec_meaning,
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

impl Ordered for Timestamp {
    open spec fn below(&self, other: &Self) -> bool { self.0 < other.0 }
}

pub(super) open spec fn within(span: Span, time: Timestamp) -> bool {
    (span.0 matches Some(after) ==> after.0 < time.0) && time.0 <= span.1.0
}

/// `kept` comes no later than `limit`, where there is one.
pub(super) open spec fn no_later(kept: Option<Timestamp>, limit: Option<Timestamp>) -> bool {
    limit matches Some(limit) ==> (kept matches Some(kept) && kept.0 <= limit.0)
}

/// The question has an answer for this entry, it does not refuse, and `kept` comes no later than the deadline that it gives.
pub(super) open spec fn respects<K, V, F: Fn(&K, &V) -> Result<Option<Timestamp>, Unrecorded>>(
    ask: F, key: K, value: V, kept: Option<Timestamp>,
) -> bool {
    exists|said: Option<Timestamp>| #[trigger] call_ensures(ask, (&key, &value), Ok::<Option<Timestamp>, Unrecorded>(said)) && no_later(kept, said)
}

/// The same of an entry of a list.
pub(super) open spec fn respects_one<B, F: Fn(&B) -> Result<Option<Timestamp>, Unrecorded>>(ask: F, entry: B, kept: Option<Timestamp>) -> bool {
    exists|said: Option<Timestamp>| #[trigger] call_ensures(ask, (&entry,), Ok::<Option<Timestamp>, Unrecorded>(said)) && no_later(kept, said)
}

/// The question has an answer for this entry, and the span that it gives is in the list.
pub(super) open spec fn lists<K, V, F: Fn(&K, &V) -> Option<Span>>(ask: F, key: K, value: V, spans: Map<Span, ()>) -> bool {
    exists|said: Option<Span>| #[trigger] call_ensures(ask, (&key, &value), said) && (said matches Some(span) ==> spans.contains_key(span))
}

proof fn an_earlier_one_respects_it_too<K, V, F: Fn(&K, &V) -> Result<Option<Timestamp>, Unrecorded>>(
    ask: F, key: K, value: V, was: Option<Timestamp>, now: Option<Timestamp>,
)
    requires respects(ask, key, value, was), no_later(now, was),
    ensures respects(ask, key, value, now),
{
    let said = choose|said: Option<Timestamp>| #[trigger] call_ensures(ask, (&key, &value), Ok::<Option<Timestamp>, Unrecorded>(said))
        && no_later(was, said);
    assert(call_ensures(ask, (&key, &value), Ok::<Option<Timestamp>, Unrecorded>(said)) && no_later(now, said));
}

proof fn an_earlier_one_respects_the_list_too<B, F: Fn(&B) -> Result<Option<Timestamp>, Unrecorded>>(
    ask: F, entry: B, was: Option<Timestamp>, now: Option<Timestamp>,
)
    requires respects_one(ask, entry, was), no_later(now, was),
    ensures respects_one(ask, entry, now),
{
    let said = choose|said: Option<Timestamp>| #[trigger] call_ensures(ask, (&entry,), Ok::<Option<Timestamp>, Unrecorded>(said))
        && no_later(was, said);
    assert(call_ensures(ask, (&entry,), Ok::<Option<Timestamp>, Unrecorded>(said)) && no_later(now, said));
}

proof fn a_longer_list_lists_it_too<K, V, F: Fn(&K, &V) -> Option<Span>>(ask: F, key: K, value: V, was: Map<Span, ()>, now: Map<Span, ()>)
    requires lists(ask, key, value, was), forall|span: Span| was.contains_key(span) ==> #[trigger] now.contains_key(span),
    ensures lists(ask, key, value, now),
{
    let said = choose|said: Option<Span>| #[trigger] call_ensures(ask, (&key, &value), said) && (said matches Some(span) ==> was.contains_key(span));
    assert(call_ensures(ask, (&key, &value), said) && (said matches Some(span) ==> now.contains_key(span)));
}

}

/// The earlier of two deadlines.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    no_later(out, one), no_later(out, other), out == one || out == other,
))]
fn earlier_of(one: Option<Timestamp>, other: Option<Timestamp>) -> Option<Timestamp> {
    match (one, other) {
        (Some(one), Some(other)) => if other.0 < one.0 { Some(other) } else { Some(one) },
        (None, other) => other,
        (one, None) => one,
    }
}

/// The erases that masks with the mark `held` may miss of a row that newer masks give the mark `ours`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out == match held {
        Some(held) => if held.reaches(ours.time, ours.version, ours.ordinal) { None } else { Some((Some(held.time), ours.time)) },
        None => Some((None::<Timestamp>, ours.time)),
    },
))]
pub(super) fn mark_span(ours: EraseMark, held: Option<EraseMark>) -> Option<Span> {
    match held {
        Some(held) => if held.covers(ours.time, ours.version, ours.ordinal) { None } else { Some((Some(held.time), ours.time)) },
        None => Some((None, ours.time)),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures !out))]
fn never(_ours: (), _held: ()) -> bool { false }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out))]
fn each(_time: &Timestamp, _until: &Timestamp) -> bool { true }

/// Lists the span of every entry that has one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires sound(old(spans)), sound(entries), forall|key: K, value: V| #[trigger] call_requires(span, (&key, &value)),
    ensures
        sound(final(spans)),
        forall|key: K| #[trigger] entries@.contains_key(key) ==> lists(span, key, entries@[key], final(spans)@),
        forall|other: Span| old(spans)@.contains_key(other) ==> #[trigger] final(spans)@.contains_key(other),
))]
pub(super) fn missed_spans<K: Ord, V, F: Fn(&K, &V) -> Option<Span>>(spans: &mut BTreeMap<Span, ()>, entries: &BTreeMap<K, V>, span: F) {
    let walk = entries.iter();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost all = walk.remaining(); let ghost before = spans@; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { pairs_walk(all, entries@); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            iter.seq() == all, walks(all, entries@), sound(&*spans),
            forall|key: K, value: V| #[trigger] call_requires(span, (&key, &value)),
            forall|key: K| #[trigger] met(all, iter.index@ as int, key) ==> lists(span, key, entries@[key], spans@),
            forall|other: Span| before.contains_key(other) ==> #[trigger] spans@.contains_key(other),
    ))]
    for (key, value) in walk {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost was = spans@; }
        let said = span(key, value);
        if let Some(found) = said { note(spans, found, (), never); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let upto = iter.index@ as int;
            one_more_is_met(all, upto);
            assert(*all[upto].0 == *key && entries@[*key] == *value);
            assert forall|other: Span| was.contains_key(other) implies #[trigger] spans@.contains_key(other) by {
                let _ = (at(was, other), at(spans@, other));
            }
            if said is Some { let _ = at(spans@, said->Some_0); }
            assert(call_ensures(span, (&*key, &*value), said));
            assert forall|other: K| #[trigger] met(all, upto + 1, other) implies lists(span, other, entries@[other], spans@) by {
                if met(all, upto, other) { a_longer_list_lists_it_too(span, other, entries@[other], was, spans@); }
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|key: K| #[trigger] entries@.contains_key(key) implies lists(span, key, entries@[key], spans@) by {
            assert(met(all, all.len() as int, key));
        }
    }
}

/// The earliest of `sofar` and of the deadlines that `deadline` gives the entries. An entry that it refuses refuses all.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires sound(entries), forall|key: K, value: V| #[trigger] call_requires(deadline, (&key, &value)),
    ensures
        out matches Ok(kept) ==> {
            &&& no_later(kept, sofar)
            &&& forall|key: K| #[trigger] entries@.contains_key(key) ==> respects(deadline, key, entries@[key], kept)
            &&& kept == sofar || exists|key: K| #[trigger] entries@.contains_key(key)
                && call_ensures(deadline, (&key, &entries@[key]), Ok::<Option<Timestamp>, Unrecorded>(kept))
        },
        out is Err ==> exists|key: K| #[trigger] entries@.contains_key(key)
            && call_ensures(deadline, (&key, &entries@[key]), Err::<Option<Timestamp>, Unrecorded>(Unrecorded)),
))]
pub(super) fn earliest_of<K: Ord, V, F: Fn(&K, &V) -> Result<Option<Timestamp>, Unrecorded>>(
    entries: &BTreeMap<K, V>, sofar: Option<Timestamp>, deadline: F,
) -> Result<Option<Timestamp>, Unrecorded> {
    let walk = entries.iter();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost all = walk.remaining(); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { pairs_walk(all, entries@); }
    let mut kept = sofar;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            iter.seq() == all, walks(all, entries@), no_later(kept, sofar),
            forall|key: K, value: V| #[trigger] call_requires(deadline, (&key, &value)),
            forall|key: K| #[trigger] met(all, iter.index@ as int, key) ==> respects(deadline, key, entries@[key], kept),
            kept == sofar || exists|key: K| #[trigger] entries@.contains_key(key)
                && call_ensures(deadline, (&key, &entries@[key]), Ok::<Option<Timestamp>, Unrecorded>(kept)),
    ))]
    for (key, value) in walk {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            one_more_is_met(all, iter.index@ as int);
            assert(*all[iter.index@ as int].0 == *key);
            assert(entries@.contains_key(*key) && entries@[*key] == *value);
        }
        let res = deadline(key, value);
        let said = match res {
            Ok(said) => said,
            Err(Unrecorded) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(res is Err);
                    let u: Unrecorded = res->Err_0;
                    assert(u == Unrecorded);
                    assert(res == Err::<Option<Timestamp>, Unrecorded>(Unrecorded));
                    assert(call_ensures(deadline, (&*key, &entries@[*key]), Err::<Option<Timestamp>, Unrecorded>(Unrecorded)));
                }
                return Err(Unrecorded);
            }
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost was = kept; }
        kept = earlier_of(kept, said);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let upto = iter.index@ as int;
            assert(respects(deadline, *key, *value, kept));
            assert forall|other: K| #[trigger] met(all, upto + 1, other) implies respects(deadline, other, entries@[other], kept) by {
                if met(all, upto, other) { an_earlier_one_respects_it_too(deadline, other, entries@[other], was, kept); }
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|key: K| #[trigger] entries@.contains_key(key) implies respects(deadline, key, entries@[key], kept) by {
            assert(met(all, all.len() as int, key));
        }
    }
    Ok(kept)
}

/// The same over a list.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|entry: B| #[trigger] call_requires(deadline, (&entry,)),
    ensures
        out matches Ok(kept) ==> {
            &&& forall|i: int| 0 <= i < entries@.len() ==> respects_one(deadline, #[trigger] entries@[i], kept)
            &&& kept is None || exists|i: int| 0 <= i < entries@.len()
                && call_ensures(deadline, (&#[trigger] entries@[i],), Ok::<Option<Timestamp>, Unrecorded>(kept))
        },
        out is Err ==> exists|i: int| 0 <= i < entries@.len()
            && call_ensures(deadline, (&#[trigger] entries@[i],), Err::<Option<Timestamp>, Unrecorded>(Unrecorded)),
))]
pub(super) fn earliest_in<B, F: Fn(&B) -> Result<Option<Timestamp>, Unrecorded>>(entries: &[B], deadline: F) -> Result<Option<Timestamp>, Unrecorded> {
    let mut kept: Option<Timestamp> = None;
    let mut next = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            next <= entries@.len(), forall|entry: B| #[trigger] call_requires(deadline, (&entry,)),
            forall|i: int| 0 <= i < next ==> respects_one(deadline, #[trigger] entries@[i], kept),
            kept is None || exists|i: int| 0 <= i < entries@.len()
                && call_ensures(deadline, (&#[trigger] entries@[i],), Ok::<Option<Timestamp>, Unrecorded>(kept)),
        decreases entries@.len() - next,
    ))]
    while next < entries.len() {
        let res = deadline(&entries[next]);
        let said = match res {
            Ok(said) => said,
            Err(Unrecorded) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(res is Err);
                    let u: Unrecorded = res->Err_0;
                    assert(u == Unrecorded);
                    assert(res == Err::<Option<Timestamp>, Unrecorded>(Unrecorded));
                    assert(call_ensures(deadline, (&entries@[next as int],), Err::<Option<Timestamp>, Unrecorded>(Unrecorded)));
                }
                return Err(Unrecorded);
            }
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost was = kept; }
        kept = earlier_of(kept, said);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(respects_one(deadline, entries@[next as int], kept));
            assert forall|i: int| 0 <= i < next + 1 implies respects_one(deadline, #[trigger] entries@[i], kept) by {
                if i < next { an_earlier_one_respects_the_list_too(deadline, entries@[i], was, kept); }
            }
        }
        next += 1;
    }
    Ok(kept)
}

/// The earliest deadline of an erase recorded in the span. The erase at its end must have a record.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Err <==> recorded.held(span.1) is None,
    out matches Ok(earliest) ==> {
        &&& forall|time: Timestamp| #![trigger recorded.held(time)] within(span, time) || time == span.1 ==> no_later(Some(earliest), recorded.held(time))
        &&& exists|time: Timestamp| #[trigger] recorded.held(time) == Some(earliest) && (within(span, time) || time == span.1)
    },
))]
pub(super) fn span_deadline<M: Ascending<Timestamp, Timestamp>>(recorded: &M, span: Span) -> Result<Timestamp, Unrecorded> {
    let (first, last) = span;
    let mut earliest = match recorded.get(&last) {
        Some(until) => *until,
        None => return Err(Unrecorded),
    };
    let mut after = first;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            span == (first, last), no_later(Some(earliest), recorded.held(last)), recorded.held(last) is Some,
            first matches Some(first) ==> (after matches Some(after) && first.0 <= after.0),
            forall|time: Timestamp| #![trigger recorded.held(time)] within(span, time) && !within((after, last), time)
                ==> no_later(Some(earliest), recorded.held(time)),
            exists|time: Timestamp| #[trigger] recorded.held(time) == Some(earliest) && (within(span, time) || time == last),
        decreases last.0 - (match after { Some(after) => after.0 as int, None => i64::MIN - 1 }),
    ))]
    loop {
        let from = match &after { Some(after) => Some(after), None => None };
        let (time, until) = match recorded.first_where(from, Some(&last), each) {
            Some((time, until)) => (*time, *until),
            None => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|other: Timestamp| #![trigger recorded.held(other)] within(span, other) || other == last
                        implies no_later(Some(earliest), recorded.held(other)) by {
                        assert(within((after, last), other) ==> between(from, Some(&last), other));
                    }
                }
                return Ok(earliest);
            }
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(within(span, time) && recorded.held(time) == Some(until));
            assert forall|other: Timestamp| #![trigger recorded.held(other)] within((after, last), other) && other.0 < time.0
                implies recorded.held(other) is None by {
                assert(between(from, Some(&last), other) && other.below(&time));
            }
        }
        if until.0 < earliest.0 { earliest = until; }
        after = Some(time);
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_span_takes_every_record_above_its_start_and_needs_the_one_at_its_end() {
        let recorded: BTreeMap<_, _> = [(10, 90), (20, 50), (30, 70), (40, 5)].map(|(t_e, until)| (Timestamp(t_e), Timestamp(until))).into();
        let deadline = |after: Option<i64>, last| span_deadline(&recorded, (after.map(Timestamp), Timestamp(last))).map(|until| until.0);
        assert_eq!((deadline(None, 30), deadline(Some(10), 30), deadline(Some(20), 30), deadline(Some(30), 30)), (Ok(50), Ok(50), Ok(70), Ok(70)));
        assert_eq!((deadline(None, 10), deadline(None, 40), deadline(None, 25)), (Ok(90), Ok(5), Err(Unrecorded)));
    }

    #[test]
    fn one_refused_entry_refuses_all() {
        let entries: BTreeMap<_, _> = [(1, 8), (2, 0), (3, 4)].into();
        let ask = |_: &i32, until: &i64| Ok((*until > 0).then_some(Timestamp(*until)));
        assert_eq!(earliest_of(&entries, Some(Timestamp(6)), ask), Ok(Some(Timestamp(4))));
        assert_eq!(earliest_of(&entries, None, |key, until| if *key == 2 { Err(Unrecorded) } else { ask(key, until) }), Err(Unrecorded));
        assert_eq!(earliest_in(&[7, 0, 5], |until| ask(&0, until)), Ok(Some(Timestamp(5))));
    }
}
