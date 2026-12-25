//! Until when a read may go on under masks that miss some erases.

use std::collections::BTreeMap;

use vstd::{
    laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::{btree::*, cmp::OrdSpec},
};

use crate::{
    id::Iid, iid_order::iids_are_ordered, join_step::{at, sound}, keyed::Ascending, mark_step::EraseMark,
    missed_step::{Span, Unrecorded, earliest_of, lists, mark_span, missed_spans, no_later, respects, span_deadline, within},
    timestamp::Timestamp, timestamp_order::times_are_ordered,
};

verus! {

broadcast use lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq;

/// Two spans that compare equal are one.
proof fn spans_are_ordered()
    ensures obeys_cmp::<Span>(), obeys_cmp_concrete_eq::<Span>(),
{
    broadcast use group_laws_cmp;
    times_are_ordered();
    assert(obeys_cmp::<Option<Timestamp>>());
    assert forall|a: Option<Timestamp>, b: Option<Timestamp>| (#[trigger] a.cmp_spec(&b) == std::cmp::Ordering::Equal) <==> a == b by {}
    assert forall|a: Span, b: Span| (#[trigger] a.cmp_spec(&b) == std::cmp::Ordering::Equal) <==> a == b by {
        assert((a.0.cmp_spec(&b.0) == std::cmp::Ordering::Equal) <==> a.0 == b.0);
        assert((a.1.cmp_spec(&b.1) == std::cmp::Ordering::Equal) <==> a.1 == b.1);
    }
}

/// A row that newer masks mark with `ours` misses the erase recorded at `time`, if older ones hold the mark `held`.
spec fn misses(ours: EraseMark, held: Option<EraseMark>, time: Timestamp) -> bool {
    match held {
        Some(held) => !held.reaches(ours.time, ours.version, ours.ordinal) && within((Some(held.time), ours.time), time),
        None => within((None, ours.time), time),
    }
}

/// MISSED-ERASES-1: whichever row it is, and whichever erase of its span, the work stops no later than the deadline that the
/// erase recorded. Where one has no record, the work is refused.
fn no_missed_erase_is_served_past_its_deadline<M: Ascending<Timestamp, Timestamp>>(
    ours: &BTreeMap<Iid, EraseMark>, held: &BTreeMap<Iid, EraseMark>, recorded: &M,
) -> (out: Result<Option<Timestamp>, Unrecorded>)
    requires btree_map_inv(ours), btree_map_inv(held),
    ensures out matches Ok(kept) ==> forall|iid: Iid, time: Timestamp| #![trigger ours@.contains_key(iid), recorded.held(time)]
        ours@.contains_key(iid) && misses(ours@[iid], at(held@, iid), time) ==> no_later(kept, recorded.held(time)),
{
    proof { iids_are_ordered(); spans_are_ordered(); }
    let mut spans: BTreeMap<Span, ()> = BTreeMap::new();
    let find = |iid: &Iid, mark: &EraseMark| -> (said: Option<Span>)
        ensures said == match at(held@, *iid) {
            Some(h) => if h.reaches(mark.time, mark.version, mark.ordinal) { None } else { Some((Some(h.time), mark.time)) },
            None => Some((None::<Timestamp>, mark.time)),
        }
    {
        let known = match held.get(iid) { Some(known) => Some(*known), None => None };
        mark_span(*mark, known)
    };
    missed_spans(&mut spans, ours, find);
    let ask = |span: &Span, _listed: &()| -> (said: Result<Option<Timestamp>, Unrecorded>)
        ensures said matches Ok(until) ==> until is Some
            && forall|time: Timestamp| #![trigger recorded.held(time)] within(*span, time) ==> no_later(until, recorded.held(time))
    {
        match span_deadline(recorded, *span) { Ok(until) => Ok(Some(until)), Err(Unrecorded) => Err(Unrecorded) }
    };
    let out = earliest_of(&spans, None, ask);
    proof {
        if out is Ok {
            let kept = out->Ok_0;
            assert forall|iid: Iid, time: Timestamp| #![trigger ours@.contains_key(iid), recorded.held(time)]
                ours@.contains_key(iid) && misses(ours@[iid], at(held@, iid), time) implies no_later(kept, recorded.held(time)) by {
                let mark = ours@[iid];
                assert(lists(find, iid, mark, spans@));
                let said = choose|said: Option<Span>| #[trigger] call_ensures(find, (&iid, &mark), said)
                    && (said matches Some(span) ==> spans@.contains_key(span));
                assert(misses(mark, at(held@, iid), time));
                assert(said is Some);
                let span = said->Some_0;
                assert(spans@.contains_key(span) && within(span, time));
                assert(respects(ask, span, spans@[span], kept));
            }
        }
    }
    out
}

/// MISSED-ERASES-2: masks that hold every mark of the newer ones stop nothing.
fn masks_that_miss_nothing_stop_nothing(mark: EraseMark, held: EraseMark) -> (out: Option<Span>)
    requires held.reaches(mark.time, mark.version, mark.ordinal),
    ensures out is None,
{
    mark_span(mark, Some(held))
}

}
