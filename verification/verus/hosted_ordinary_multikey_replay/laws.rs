use crate::{apply, finite, opening, producer, replacement, replay_order, visible, writer_fence};
use finite::AcceptedPut;
use opening::HistoricalCut;
use visible::{HeldCut, IndexedEvent, IndexedKey};
use vstd::prelude::*;

verus! {

pub(crate) struct KeyedEvent<'a> {
    pub key: &'a [u8],
    pub event: IndexedEvent<'a>,
}

pub(crate) open spec fn independent_prefix(
    items: Seq<AcceptedPut<'_>>, source: &HistoricalCut, database: [u8; 16], scope: [u8; 32],
    starting_lsn: u64, epoch: u64, initial: HeldCut,
) -> bool {
    &&& source.proof_stream == source.stream && source.proof_end == source.head
    &&& starting_lsn as int + items.len() == source.head as int
    &&& forall|i: int| 0 <= i < items.len() ==> (
        finite::same_source(&(#[trigger] items[i]), source, database, scope, items[i].write.key@)
        && finite::follows(&items[i], starting_lsn as int + i, 0,
            if i == 0 { epoch } else { items[i - 1].append.envelope_epoch },
            if i == 0 { initial } else { items[i - 1].receipt })
    )
}

pub(crate) open spec fn exact_chronological_pushes(
    out: Seq<KeyedEvent<'_>>, items: Seq<AcceptedPut<'_>>, starting_lsn: u64,
) -> bool {
    &&& out.len() <= items.len()
    &&& forall|i: int| 0 <= i < out.len() ==> (
        (#[trigger] out[i]).key@ == items[i].write.key@
        && apply::inserted_event(&items[i].write, items[i].receipt.generation, out[i].event)
        && out[i].event.version as int == starting_lsn as int + i + 1
    )
}

/// The native replay applies each authenticated ordinary effect to its own
/// key. The resulting records form the exact chronological append sequence
/// for the per-key BranchRows vectors.
pub(crate) fn apply_independent_prefix<'a>(
    items: &[AcceptedPut<'a>], source: &HistoricalCut, database: [u8; 16], scope: [u8; 32],
    starting_lsn: u64, epoch: u64, initial: HeldCut,
) -> (out: Vec<KeyedEvent<'a>>)
    requires independent_prefix(items@, source, database, scope, starting_lsn, epoch, initial),
    ensures
        out@.len() == items@.len(),
        exact_chronological_pushes(out@, items@, starting_lsn),
{
    let mut i = 0usize;
    let mut applied = starting_lsn;
    let mut previous_epoch = epoch;
    let mut previous_cut = initial;
    let mut placed = Vec::new();
    while i < items.len()
        invariant
            independent_prefix(items@, source, database, scope, starting_lsn, epoch, initial),
            0 <= i <= items@.len(),
            placed@.len() == i,
            applied as int == starting_lsn as int + i as int,
            exact_chronological_pushes(placed@, items@, starting_lsn),
            previous_epoch == (if i == 0 { epoch } else { items@[i as int - 1].append.envelope_epoch }),
            previous_cut == (if i == 0 { initial } else { items@[i as int - 1].receipt }),
        decreases items@.len() - i,
    {
        let item = &items[i];
        assert(*item == items@[i as int]);
        assert(finite::same_source(&items@[i as int], source, database, scope, item.write.key@));
        assert(finite::follows(&items@[i as int], applied as int, 0, previous_epoch, previous_cut));
        let event = finite::open_and_insert(
            item, source, database, scope, item.write.key, applied, previous_epoch, previous_cut, 0,
        );
        placed.push(KeyedEvent { key: item.write.key, event });
        applied = item.append.original.at;
        previous_epoch = item.append.envelope_epoch;
        previous_cut = item.receipt;
        match replay_order::after_page(applied, applied, source.head) {
            replay_order::PageProgress::Complete => assert(i as int + 1 == items@.len()),
            replay_order::PageProgress::Fetch(next) => {
                assert(next as int == applied as int + 1);
                assert(i as int + 1 < items@.len());
            },
            replay_order::PageProgress::Unavailable => assert(false),
        }
        i += 1;
    }
    assert(applied == source.head);
    placed
}

pub(crate) open spec fn exact_key_suffix(
    ordered: Seq<KeyedEvent<'_>>, key: Seq<u8>,
) -> Seq<IndexedEvent<'_>>
    decreases ordered.len(),
{
    if ordered.len() == 0 {
        Seq::empty()
    } else {
        let last = ordered.last();
        let earlier = exact_key_suffix(ordered.drop_last(), key);
        if last.key@ == key { earlier.push(last.event) } else { earlier }
    }
}

fn copy_event<'a>(event: &IndexedEvent<'a>) -> (out: IndexedEvent<'a>)
    ensures out == *event,
{
    IndexedEvent { generation: event.generation, version: event.version, from: event.from, to: event.to,
        image: event.image, expires: event.expires }
}

/// This is the finite projection of the native map update into one exact
/// key. Existing vectors remain independent under every other key's push.
pub(crate) fn pushes_at<'a>(ordered: &[KeyedEvent<'a>], key: &[u8]) -> (out: Vec<IndexedEvent<'a>>)
    ensures out@ == exact_key_suffix(ordered@, key@),
{
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < ordered.len()
        invariant
            0 <= i <= ordered@.len(),
            out@ == exact_key_suffix(ordered@.take(i as int), key@),
        decreases ordered@.len() - i,
    {
        let item = &ordered[i];
        let ghost prior = ordered@.take(i as int);
        let ghost grown = ordered@.take(i as int + 1);
        assert(grown.drop_last() =~= prior);
        assert(grown.last() == *item);
        if item.key == key {
            assert(item.key@ =~= key@);
            out.push(copy_event(&item.event));
        } else {
            assert(item.key@ != key@);
        }
        assert(out@ == exact_key_suffix(grown, key@));
        i += 1;
    }
    assert(ordered@.take(i as int) =~= ordered@);
    out
}

pub(crate) proof fn other_keys_leave_the_history_unchanged(ordered: Seq<KeyedEvent<'_>>, key: Seq<u8>)
    requires forall|i: int| 0 <= i < ordered.len() ==> (#[trigger] ordered[i]).key@ != key,
    ensures exact_key_suffix(ordered, key) == Seq::<IndexedEvent>::empty(),
    decreases ordered.len(),
{
    if ordered.len() != 0 {
        let earlier = ordered.drop_last();
        assert forall|i: int| 0 <= i < earlier.len() implies (#[trigger] earlier[i]).key@ != key by {
            assert(earlier[i] == ordered[i]);
        }
        other_keys_leave_the_history_unchanged(earlier, key);
        assert(ordered.last() == ordered[ordered.len() - 1]);
    }
}

pub(crate) proof fn first_new_key_has_one_original_push(ordered: Seq<KeyedEvent<'_>>, key: Seq<u8>)
    requires
        0 < ordered.len(),
        ordered[0].key@ == key,
        forall|i: int| 1 <= i < ordered.len() ==> (#[trigger] ordered[i]).key@ != key,
    ensures exact_key_suffix(ordered, key) == seq![ordered[0].event],
    decreases ordered.len(),
{
    if ordered.len() == 1 {
        assert(ordered.last() == ordered[0]);
        assert(ordered.drop_last() =~= Seq::<KeyedEvent>::empty());
        assert(exact_key_suffix(ordered.drop_last(), key) =~= Seq::<IndexedEvent>::empty());
        assert(Seq::<IndexedEvent>::empty().push(ordered[0].event) =~= seq![ordered[0].event]);
        assert(exact_key_suffix(ordered, key) == Seq::<IndexedEvent>::empty().push(ordered[0].event));
    } else {
        let earlier = ordered.drop_last();
        assert forall|i: int| 1 <= i < earlier.len() implies (#[trigger] earlier[i]).key@ != key by {
            assert(earlier[i] == ordered[i]);
        }
        assert(earlier[0] == ordered[0]);
        first_new_key_has_one_original_push(earlier, key);
        assert(ordered.last() == ordered[ordered.len() - 1]);
        assert(ordered.last().key@ != key);
        assert(exact_key_suffix(ordered, key) == exact_key_suffix(earlier, key));
    }
}

proof fn singleton_row(key: Seq<u8>, events: Seq<IndexedEvent<'_>>, cut: HeldCut)
    requires events.len() == 1,
    ensures visible::original_row(key, events, cut) == if visible::eligible(events[0], cut) {
        visible::row_projection(key, events[0], cut)
    } else { None },
{
    if visible::eligible(events[0], cut) {
        assert(visible::first_eligible(events, cut, 0));
        let selected = choose|i: int| visible::first_eligible(events, cut, i);
        assert(selected == 0);
    } else {
        assert forall|i: int| !visible::first_eligible(events, cut, i) by {
            if visible::first_eligible(events, cut, i) {
                assert(i == 0);
            }
        }
    }
}

proof fn final_ordinary_cut_is_certified_head(
    items: Seq<AcceptedPut<'_>>, source: &HistoricalCut, database: [u8; 16], scope: [u8; 32],
    starting_lsn: u64, epoch: u64, initial: HeldCut,
)
    requires
        0 < items.len(),
        independent_prefix(items, source, database, scope, starting_lsn, epoch, initial),
    ensures items.last().receipt.position == source.head,
{
    let last = items.len() - 1;
    assert(items[last] == items.last());
    assert(finite::same_source(&items[last], source, database, scope, items[last].write.key@));
    assert(finite::follows(&items[last], starting_lsn as int + last, 0,
        if last == 0 { epoch } else { items[last - 1].append.envelope_epoch },
        if last == 0 { initial } else { items[last - 1].receipt }));
}

pub(crate) struct RetainedPages {
    pub original: producer::EventPage,
    pub current: producer::EventPage,
}

/// At the original cut the new key is still ineligible. At the final cut
/// the real ascending collector emits the unchanged old receipt followed
/// by the successor's own untouched first event. Other committed keys in
/// this finite suffix are outside the supplied complete two-key range.
pub(crate) fn original_and_successor_pages(
    active: &replacement::ActiveSuccessor, database: [u8; 16], scope: [u8; 32],
    source: &HistoricalCut, journal_epoch: u64, writer: writer_fence::RequestedWriter, items: &[AcceptedPut<'_>],
    old_key: &[u8], new_key: &[u8], old_history: &[IndexedEvent<'_>],
    held: HeldCut, current: HeldCut, original_clock: i64, current_clock: i64,
    start: Ghost<Seq<u8>>, end: Ghost<Option<Seq<u8>>>,
) -> (out: RetainedPages)
    requires
        independent_prefix(items@, source, database, scope, active.claim_cut.position, journal_epoch, active.claim_cut),
        0 < items@.len(),
        active.confirmed.generation == active.claim_cut.position,
        writer_fence::admits_store_writer_spec(database@, Some(writer_fence::CurrentWriter {
            epoch: active.confirmed.epoch, writer: Some(active.confirmed.assignment),
            generation: active.confirmed.generation, claim: Some(active.confirmed.attempt),
        }), Some(writer)),
        held.incarnation@ == active.claim_cut.incarnation@,
        active.claim_cut.incarnation@ == database@,
        held.position <= active.closed.final_cut.position < active.claim_cut.position,
        current == items@.last().receipt,
        held.incarnation@ == current.incarnation@,
        held.generation == current.generation,
        finite::follows(&items@[0], active.claim_cut.position as int, 0, journal_epoch, active.claim_cut),
        items@[0].receipt.generation == current.generation,
        items@[0].receipt.time <= current.time < i64::MAX,
        items@[0].receipt.position <= current.position,
        items@[0].write.key@ == new_key@,
        forall|i: int| 0 <= i < items@.len() ==> (#[trigger] items@[i]).write.key@ != old_key@,
        forall|i: int| 1 <= i < items@.len() ==> (#[trigger] items@[i]).write.key@ != new_key@,
        old_history@.len() == 1,
        old_history@[0].generation == held.generation,
        old_history@[0].version == held.position,
        old_history@[0].from <= held.time < old_history@[0].to,
        old_history@[0].from <= current.time < old_history@[0].to,
        old_history@[0].version <= current.position,
        old_history@[0].image.is_some(), old_history@[0].expires.is_none(),
        visible::key_less(old_key@, new_key@),
        visible::in_ascending_range(old_key@, start@, end@, None),
        visible::in_ascending_range(new_key@, start@, end@, None),
        forall|i: int| 0 <= i < items@.len() && (#[trigger] items@[i]).write.key@ != new_key@ ==>
            !visible::in_ascending_range(items@[i].write.key@, start@, end@, None),
    ensures
        out.original.header.at == held.position,
        out.original.header.incarnation@ == held.incarnation@,
        out.original.header.clock_micros == Some(original_clock),
        out.original.entries@.len() == 1,
        out.original.resume.is_none(),
        visible::entry_view(out.original.entries@[0]) == (old_key@, old_history@[0].image.unwrap()@, held.position),
        out.current.header.at == current.position,
        out.current.header.at == source.head,
        out.current.header.clock_micros == Some(current_clock),
        out.current.header.incarnation@ == held.incarnation@,
        out.current.entries@.len() == 2,
        out.current.resume.is_none(),
        visible::entry_view(out.current.entries@[0]) == visible::entry_view(out.original.entries@[0]),
        visible::entry_view(out.current.entries@[1]) == (new_key@, items@[0].write.value@, items@[0].receipt.position),
        visible::key_less(out.current.entries@[0].key@, out.current.entries@[1].key@),
{
    let installed = writer_fence::CurrentWriter { epoch: active.confirmed.epoch,
        writer: Some(active.confirmed.assignment), generation: active.confirmed.generation,
        claim: Some(active.confirmed.attempt) };
    let admitted = writer_fence::admits_store_writer(&database, Some(installed), Some(writer));
    assert(admitted);
    let placed = apply_independent_prefix(items, source, database, scope, active.claim_cut.position, journal_epoch, active.claim_cut);
    proof {
        final_ordinary_cut_is_certified_head(items@, source, database, scope,
            active.claim_cut.position, journal_epoch, active.claim_cut);
        assert forall|i: int| 0 <= i < placed@.len() implies (#[trigger] placed@[i]).key@ != old_key@ by {
            assert(placed@[i].key@ == items@[i].write.key@);
        }
        other_keys_leave_the_history_unchanged(placed@, old_key@);
        assert forall|i: int| 1 <= i < placed@.len() implies (#[trigger] placed@[i]).key@ != new_key@ by {
            assert(placed@[i].key@ == items@[i].write.key@);
        }
        assert(placed@[0].key@ == new_key@);
        first_new_key_has_one_original_push(placed@, new_key@);
    }
    let old_pushes = pushes_at(&placed, old_key);
    assert(old_pushes@.len() == 0);
    let new_history = pushes_at(&placed, new_key);
    let rows = [IndexedKey { key: old_key, events: old_history },
        IndexedKey { key: new_key, events: &new_history }];
    proof {
        assert(new_history@ =~= seq![placed@[0].event]);
        assert(new_history@[0].version as int == active.claim_cut.position as int + 1);
        assert(new_history@[0].version == items@[0].receipt.position);
        assert(new_history@[0].from == items@[0].receipt.time);
        assert(new_history@[0].to == i64::MAX);
        assert(new_history@[0].generation == current.generation);
        assert(new_history@[0].image == Some(items@[0].write.value) && new_history@[0].expires.is_none());
        singleton_row(old_key@, old_history@, held);
        singleton_row(old_key@, old_history@, current);
        singleton_row(new_key@, new_history@, held);
        singleton_row(new_key@, new_history@, current);
        assert(visible::original_row(new_key@, new_history@, held).is_none());
        assert(visible::ordered_in_range(rows@, start@, end@, None)) by {
            assert forall|i: int| 0 <= i < rows@.len() implies
                visible::in_ascending_range((#[trigger] rows@[i]).key@, start@, end@, None) by {
                assert(i == 0 || i == 1);
            }
            assert forall|i: int, j: int| 0 <= i < j < rows@.len() implies
                visible::key_less((#[trigger] rows@[i]).key@, (#[trigger] rows@[j]).key@) by {
                assert(i == 0 && j == 1);
            }
        }
        let one = rows@.drop_last();
        assert(one.drop_last() =~= Seq::<IndexedKey>::empty());
        assert(one.last() == rows@[0] && rows@.last() == rows@[1]);
        reveal_with_fuel(visible::ordered_visible, 3);
        assert(visible::ordered_visible(rows@, held) =~= seq![(old_key@, old_history@[0].image.unwrap()@, held.position)]);
        assert(visible::ordered_visible(rows@, current) =~= seq![
            (old_key@, old_history@[0].image.unwrap()@, held.position),
            (new_key@, items@[0].write.value@, items@[0].receipt.position),
        ]);
    }
    let original = visible::exact_visible_prefix_at_held_cut(&rows, held, 2, original_clock, start, end, Ghost(None));
    let current = visible::exact_visible_prefix_at_held_cut(&rows, current, 2, current_clock, start, end, Ghost(None));
    RetainedPages { original, current }
}

pub(crate) fn independent_ordered_example_keeps_distinct_keys() {
    let old = [0u8, 41];
    let new = [0u8, 51];
    let extra = [0u8, 61];
    let first = [81u8, 0];
    let second = [82u8, 0];
    let records = [
        KeyedEvent { key: &new, event: IndexedEvent { generation: 1, version: 17,
            from: 30, to: i64::MAX, image: Some(&first), expires: None } },
        KeyedEvent { key: &extra, event: IndexedEvent { generation: 1, version: 18,
            from: 31, to: i64::MAX, image: Some(&second), expires: None } },
    ];
    proof {
        assert(old@[1] != new@[1] && old@[1] != extra@[1] && new@[1] != extra@[1]);
        assert forall|i: int| 0 <= i < records@.len() implies (#[trigger] records@[i]).key@ != old@ by {
            assert(i == 0 || i == 1);
        }
        other_keys_leave_the_history_unchanged(records@, old@);
        assert forall|i: int| 1 <= i < records@.len() implies (#[trigger] records@[i]).key@ != new@ by {
            assert(i == 1);
        }
        first_new_key_has_one_original_push(records@, new@);
    }
    let unchanged = pushes_at(&records, &old);
    let kept = pushes_at(&records, &new);
    assert(unchanged@.len() == 0 && kept@.len() == 1);
    assert(kept@[0].version == 17 && kept@[0].image.is_some() && kept@[0].image.unwrap()@ == first@);
}

}
