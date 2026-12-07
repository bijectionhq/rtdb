use crate::{producer, winner};
use vstd::prelude::*;

verus! {

/// Candidate fields from the one authenticated Root Store table. For the
/// ordinary branch-written event its own basis is its writing version.
pub(crate) struct IndexedEvent<'a> {
    pub generation: u64,
    pub version: u64,
    pub from: i64,
    pub to: i64,
    pub image: Option<&'a [u8]>,
    pub expires: Option<i64>,
}

pub(crate) struct IndexedKey<'a> {
    pub key: &'a [u8],
    pub events: &'a [IndexedEvent<'a>],
}

#[derive(Clone, Copy)]
pub(crate) struct HeldCut {
    pub incarnation: [u8; 16],
    pub generation: u64,
    pub position: u64,
    pub time: i64,
}

pub(crate) type EntryView = (Seq<u8>, Seq<u8>, u64);

pub(crate) open spec fn eligible(event: IndexedEvent<'_>, cut: HeldCut) -> bool {
    event.generation == cut.generation && event.version <= cut.position
        && event.from <= cut.time < event.to
}

pub(crate) open spec fn first_eligible(events: Seq<IndexedEvent<'_>>, cut: HeldCut, i: int) -> bool {
    &&& 0 <= i < events.len()
    &&& eligible(events[i], cut)
    &&& forall|j: int| 0 <= j < i ==> !eligible(#[trigger] events[j], cut)
}

pub(crate) open spec fn row_projection(
    key: Seq<u8>, event: IndexedEvent<'_>, cut: HeldCut,
) -> Option<EntryView> {
    match event.image {
        None => None,
        Some(value) => if event.expires.is_none() || cut.time < event.expires.unwrap() {
            Some((key, value@, event.version))
        } else {
            None
        },
    }
}

pub(crate) open spec fn original_row(
    key: Seq<u8>, events: Seq<IndexedEvent<'_>>, cut: HeldCut,
) -> Option<EntryView> {
    if exists|i: int| first_eligible(events, cut, i) {
        let i = choose|i: int| first_eligible(events, cut, i);
        row_projection(key, events[i], cut)
    } else {
        None
    }
}

spec fn candidate_matches(
    candidate: winner::Candidate<&IndexedEvent<'_>>, source: IndexedEvent<'_>, cut: HeldCut,
) -> bool {
    &&& candidate.generation == source.generation
    &&& candidate.basis_applies == (source.version <= cut.position)
    &&& candidate.lower == source.from
    &&& candidate.upper == source.to
    &&& candidate.image.is_some()
    &&& *candidate.image.unwrap() == source
}

pub(crate) open spec fn entry_view(entry: producer::VisibleEntry) -> EntryView {
    (entry.key@, entry.value@, entry.written)
}

proof fn same_first(events: Seq<IndexedEvent<'_>>, cut: HeldCut, left: int, right: int)
    requires first_eligible(events, cut, left), first_eligible(events, cut, right),
    ensures left == right,
{
    if left < right {
        assert(eligible(events[left], cut));
        assert(!eligible(events[left], cut));
    } else if right < left {
        assert(eligible(events[right], cut));
        assert(!eligible(events[right], cut));
    }
}

/// The selected production full-value projection copies every byte.
fn copy_bytes(bytes: &[u8]) -> (out: Vec<u8>)
    ensures out@ == bytes@,
{
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len()
        invariant i <= bytes@.len(), out@ == bytes@.take(i as int),
        decreases bytes@.len() - i,
    {
        out.push(bytes[i]);
        i += 1;
    }
    out
}

/// For a key in the supplied exact Root range, select its original visible
/// event from the authenticated reverse event order, then carry its full
/// binary image and original branch writing position.
pub(crate) fn original_at_held_cut(
    key: &[u8], events: &[IndexedEvent<'_>], cut: HeldCut,
) -> (out: Option<producer::VisibleEntry>)
    ensures
        match out {
            None => original_row(key@, events@, cut).is_none(),
            Some(entry) => original_row(key@, events@, cut) == Some(entry_view(entry)),
        },
{
    let mut candidates = Vec::new();
    let mut i = 0;
    while i < events.len()
        invariant
            0 <= i <= events@.len(),
            candidates@.len() == i,
            forall|j: int| 0 <= j < i ==> candidate_matches(#[trigger] candidates@[j], events@[j], cut),
        decreases events@.len() - i,
    {
        let event = &events[i];
        let candidate = winner::event_candidate(
            event.generation, event.version <= cut.position, event.from, event.to, event,
        );
        proof {
            assert(candidate_matches(candidate, events@[i as int], cut));
        }
        candidates.push(candidate);
        i += 1;
    }
    let ghost source = candidates@;
    let selected = winner::first_at(candidates.into_iter(), cut.generation, cut.time);
    proof {
        assert(winner::exact_winner(source, cut.generation, cut.time, selected));
        assert forall|j: int| 0 <= j < source.len() implies
            winner::applies(#[trigger] source[j], cut.generation, cut.time) == eligible(events@[j], cut) by {
            assert(candidate_matches(source[j], events@[j], cut));
        }
    }
    match selected {
        winner::Winner::NoMatch => {
            assert forall|j: int| 0 <= j < events@.len() implies !eligible(#[trigger] events@[j], cut) by {
                assert(!winner::applies(source[j], cut.generation, cut.time));
            }
            None
        },
        winner::Winner::Masked => {
            assert(false);
            None
        },
        winner::Winner::Visible(event) => {
            proof {
                let j = choose|j: int| 0 <= j < source.len()
                    && winner::applies(source[j], cut.generation, cut.time)
                    && (forall|k: int| 0 <= k < j ==> !winner::applies(#[trigger] source[k], cut.generation, cut.time))
                    && source[j].image == Some(event);
                assert(candidate_matches(source[j], events@[j], cut));
                assert(first_eligible(events@, cut, j)) by {
                    assert forall|k: int| 0 <= k < j implies !eligible(#[trigger] events@[k], cut) by {
                        assert(!winner::applies(source[k], cut.generation, cut.time));
                    }
                }
                let first = choose|i: int| first_eligible(events@, cut, i);
                same_first(events@, cut, j, first);
                assert(original_row(key@, events@, cut) == row_projection(key@, *event, cut));
            }
            let value = event.image?;
            if let Some(until) = event.expires {
                if cut.time >= until { return None; }
            }
            Some(producer::VisibleEntry { key: copy_bytes(key), value: copy_bytes(value), written: event.version })
        },
    }
}

pub(crate) open spec fn ordered_visible(
    rows: Seq<IndexedKey<'_>>, cut: HeldCut,
) -> Seq<EntryView>
    decreases rows.len(),
{
    if rows.len() == 0 { Seq::empty() } else {
        let row = rows.last();
        let preceding = ordered_visible(rows.drop_last(), cut);
        match original_row(row.key@, row.events@, cut) {
            None => preceding,
            Some(entry) => preceding.push(entry),
        }
    }
}

pub(crate) open spec fn entry_views(
    entries: Seq<Result<producer::VisibleEntry, ()>>,
) -> Seq<EntryView> {
    entries.map_values(|result: Result<producer::VisibleEntry, ()>| entry_view(result.unwrap()))
}

/// The source enumerator supplies every binary key in the original range
/// in strictly ascending BTree order, with its exact held event history.
/// This is the ordered full-value filter passed to the native collector.
pub(crate) fn keep_every_ordered_visible_row(
    rows: &[IndexedKey<'_>], cut: HeldCut,
) -> (out: Vec<Result<producer::VisibleEntry, ()>>)
    ensures
        entry_views(out@) == ordered_visible(rows@, cut),
        forall|i: int| 0 <= i < out@.len() ==> (#[trigger] out@[i]).is_ok(),
{
    let mut entries = Vec::new();
    let mut i = 0;
    while i < rows.len()
        invariant
            0 <= i <= rows@.len(),
            entry_views(entries@) == ordered_visible(rows@.take(i as int), cut),
            forall|j: int| 0 <= j < entries@.len() ==> (#[trigger] entries@[j]).is_ok(),
        decreases rows@.len() - i,
    {
        let row = &rows[i];
        let selected = original_at_held_cut(row.key, row.events, cut);
        proof {
            assert(rows@.take(i as int + 1).drop_last() =~= rows@.take(i as int));
            assert(rows@.take(i as int + 1).last() == *row);
        }
        let ghost prior = entries@;
        if let Some(entry) = selected {
            entries.push(Ok(entry));
            proof {
                assert(entry_views(entries@) =~= entry_views(prior).push(entry_view(entry)));
            }
        }
        i += 1;
    }
    proof { assert(rows@.take(i as int) =~= rows@); }
    entries
}

/// Binary IDs use unsigned lexicographic byte order.
pub(crate) open spec fn key_less(left: Seq<u8>, right: Seq<u8>) -> bool {
    ||| left.len() < right.len() && left == right.take(left.len() as int)
    ||| exists|i: int| 0 <= i < left.len() && i < right.len()
        && left.take(i) == right.take(i) && left[i] < right[i]
}

pub(crate) open spec fn in_ascending_range(
    key: Seq<u8>, start: Seq<u8>, end: Option<Seq<u8>>, after: Option<Seq<u8>>,
) -> bool {
    &&& !key_less(key, start)
    &&& end.is_none() || key_less(key, end.unwrap())
    &&& after.is_none() || key_less(after.unwrap(), key)
}

pub(crate) open spec fn ordered_in_range(
    rows: Seq<IndexedKey<'_>>, start: Seq<u8>, end: Option<Seq<u8>>, after: Option<Seq<u8>>,
) -> bool {
    &&& forall|i: int| 0 <= i < rows.len() ==>
        in_ascending_range((#[trigger] rows[i]).key@, start, end, after)
    &&& forall|i: int, j: int| 0 <= i < j < rows.len() ==>
        key_less((#[trigger] rows[i]).key@, (#[trigger] rows[j]).key@)
}

/// The complete ordered projection remains in the same original range,
/// strictly after its resume key, in exact native order.
pub(crate) proof fn visible_keys_keep_the_native_range_order(
    rows: Seq<IndexedKey<'_>>, cut: HeldCut, start: Seq<u8>,
    end: Option<Seq<u8>>, after: Option<Seq<u8>>,
)
    requires ordered_in_range(rows, start, end, after),
    ensures
        ({
            let entries = ordered_visible(rows, cut);
            &&& forall|i: int| 0 <= i < entries.len() ==>
                in_ascending_range((#[trigger] entries[i]).0, start, end, after)
                && exists|j: int| 0 <= j < rows.len() && entries[i].0 == (#[trigger] rows[j]).key@
            &&& forall|i: int, j: int| 0 <= i < j < entries.len() ==>
                key_less((#[trigger] entries[i]).0, (#[trigger] entries[j]).0)
        }),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let earlier = rows.drop_last();
        let prefix = ordered_visible(earlier, cut);
        let last = rows.last();
        let entries = ordered_visible(rows, cut);
        assert forall|i: int| 0 <= i < earlier.len() implies
            in_ascending_range((#[trigger] earlier[i]).key@, start, end, after) by {
            assert(earlier[i] == rows[i]);
        }
        assert forall|i: int, j: int| 0 <= i < j < earlier.len() implies
            key_less((#[trigger] earlier[i]).key@, (#[trigger] earlier[j]).key@) by {
            assert(earlier[i] == rows[i] && earlier[j] == rows[j]);
        }
        visible_keys_keep_the_native_range_order(earlier, cut, start, end, after);
        assert forall|i: int| 0 <= i < entries.len() implies
            in_ascending_range((#[trigger] entries[i]).0, start, end, after)
            && exists|j: int| 0 <= j < rows.len() && entries[i].0 == (#[trigger] rows[j]).key@ by {
            if i < prefix.len() {
                let j = choose|j: int| 0 <= j < earlier.len() && prefix[i].0 == (#[trigger] earlier[j]).key@;
                assert(entries[i] == prefix[i]);
                assert(earlier[j] == rows[j]);
            } else {
                assert(entries[i].0 == last.key@);
                assert(last == rows[rows.len() as int - 1]);
            }
        }
        assert forall|i: int, j: int| 0 <= i < j < entries.len() implies
            key_less((#[trigger] entries[i]).0, (#[trigger] entries[j]).0) by {
            assert(entries[i] == prefix[i]);
            if j < prefix.len() {
                assert(entries[j] == prefix[j]);
            } else {
                assert(entries[j].0 == last.key@);
                let k = choose|k: int| 0 <= k < earlier.len() && prefix[i].0 == (#[trigger] earlier[k]).key@;
                assert(earlier[k] == rows[k]);
                assert(last == rows[rows.len() as int - 1]);
            }
        }
    }
}

/// In one actual native bounded page, the visible Root input keeps the
/// exact logical sequence of the held cut. The native collector supplies
/// the exact prefix, with its own last key on a continued reply.
pub(crate) fn exact_visible_prefix_at_held_cut(
    rows: &[IndexedKey<'_>], cut: HeldCut, limit: usize, clock: i64,
    start: Ghost<Seq<u8>>, end: Ghost<Option<Seq<u8>>>, after: Ghost<Option<Seq<u8>>>,
) -> (out: producer::EventPage)
    requires
        0 < limit,
        ordered_in_range(rows@, start@, end@, after@),
    ensures
        out.header.at == cut.position,
        out.header.incarnation@ == cut.incarnation@,
        out.header.clock_micros == Some(clock),
        out.entries@.len() == if ordered_visible(rows@, cut).len() > limit {
            limit as nat
        } else {
            ordered_visible(rows@, cut).len()
        },
        forall|i: int| 0 <= i < out.entries@.len() ==>
            entry_view(#[trigger] out.entries@[i]) == ordered_visible(rows@, cut)[i],
        forall|i: int| 0 <= i < out.entries@.len() ==>
            in_ascending_range((#[trigger] out.entries@[i]).key@, start@, end@, after@),
        forall|i: int, j: int| 0 <= i < j < out.entries@.len() ==>
            key_less((#[trigger] out.entries@[i]).key@, (#[trigger] out.entries@[j]).key@),
        out.resume.is_some() == (ordered_visible(rows@, cut).len() > limit),
        out.resume.is_some() ==> out.resume.unwrap()@ == out.entries@[out.entries@.len() as int - 1].key@,
{
    let entries = keep_every_ordered_visible_row(rows, cut);
    let ghost full = entries@;
    let result = producer::exact_held_event_page(
        entries.into_iter(), limit, cut.incarnation, cut.position, cut.incarnation, cut.position, clock,
    ).unwrap();
    proof {
        visible_keys_keep_the_native_range_order(rows@, cut, start@, end@, after@);
        assert(producer::produced_complete_prefix(result, full, limit as nat));
        assert forall|i: int| 0 <= i < result.entries@.len() implies
            entry_view(#[trigger] result.entries@[i]) == ordered_visible(rows@, cut)[i] by {
            assert(full[i] == Ok(result.entries@[i]));
            assert(entry_views(full)[i] == entry_view(result.entries@[i]));
        }
    }
    result
}

/// A lawful future event shares the earlier record's valid interval.
/// Holding the original publication still observes its earlier fields.
pub(crate) fn retained_cut_keeps_original_visible_fields() {
    let held = HeldCut { incarnation: [7; 16], generation: 3, position: 11, time: 23 };
    let key = [0u8, 24, 1];
    let earlier_value = [50u8];
    let future_value = [60u8];
    let history = [
        IndexedEvent { generation: 3, version: 14, from: 20, to: 30, image: Some(&future_value), expires: None },
        IndexedEvent { generation: 3, version: 10, from: 20, to: 30, image: Some(&earlier_value), expires: None },
    ];
    proof {
        assert(first_eligible(history@, held, 1));
        let chosen = choose|i: int| first_eligible(history@, held, i);
        same_first(history@, held, chosen, 1);
        assert(original_row(key@, history@, held) == Some((key@, earlier_value@, 10u64)));
    }
    let row = original_at_held_cut(&key, &history, held).unwrap();
    let writing = row.written;
    let value = &row.value;
    assert(writing == 10);
    assert(value@ == earlier_value@);
}

} // verus!
