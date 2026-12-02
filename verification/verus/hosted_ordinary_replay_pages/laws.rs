use crate::{finite, multikey, opening, producer, range, replacement, visible, writer_fence};
use finite::AcceptedPut;
use multikey::KeyedEvent;
use opening::HistoricalCut;
use producer::EventPage;
use visible::{EntryView, HeldCut, IndexedEvent, IndexedKey};
use vstd::prelude::*;

verus! {

/// BranchIndex appends per-key events chronologically and the held selector
/// visits that vector in reverse before older checkpoint events.
pub(crate) open spec fn winner_history<'a>(
    events: Seq<KeyedEvent<'a>>, key: Seq<u8>, checkpoint: Seq<IndexedEvent<'a>>,
) -> Seq<IndexedEvent<'a>> {
    multikey::exact_key_suffix(events, key).reverse() + checkpoint
}

/// The actual BTree inventory and checkpoint histories are authenticated
/// inputs. Every enumerated binary key needs its own complete winning history.
pub(crate) open spec fn authentic_histories(
    rows: Seq<IndexedKey<'_>>, events: Seq<KeyedEvent<'_>>,
    checkpoint: Map<Seq<u8>, Seq<IndexedEvent<'_>>>,
) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> {
        let row = #[trigger] rows[i];
        let key = row.key@;
        row.events@ == winner_history(events, key,
            if checkpoint.dom().contains(key) { checkpoint[key] } else { Seq::empty() })
    }
}

/// Same inclusive start and exclusive end on each request. When present
/// the frontier names the original inventory key immediately before the
/// native BTree suffix. Earlier invisible keys may lie between output keys.
pub(crate) open spec fn frontier_at(
    rows: Seq<IndexedKey<'_>>, at: int, after: Option<Seq<u8>>,
) -> bool {
    0 <= at <= rows.len() && match after {
        Some(key) => 0 < at && key == rows[at - 1].key@,
        None => at == 0,
    }
}

pub(crate) open spec fn page_rows(page: EventPage) -> Seq<EntryView> {
    page.entries@.map_values(|entry: producer::VisibleEntry| visible::entry_view(entry))
}

pub(crate) open spec fn exact_page(
    page: EventPage, full: Seq<EntryView>, emitted: int, cut: HeldCut, limit: nat, clock: i64,
) -> bool {
    &&& 0 <= emitted <= full.len()
    &&& 0 < limit
    &&& page.header.at == cut.position
    &&& page.header.incarnation@ == cut.incarnation@
    &&& page.header.clock_micros == Some(clock)
    &&& page_rows(page).len() == if full.len() - emitted > limit {
        limit
    } else {
        (full.len() - emitted) as nat
    }
    &&& page_rows(page) == full.skip(emitted).take(page_rows(page).len() as int)
    &&& if full.len() - emitted > limit {
        page.resume.is_some()
        && page.resume.unwrap()@ == full[emitted + page_rows(page).len() as int - 1].0
    } else {
        page.resume.is_none()
    }
}

proof fn visible_splits_at_inventory_index(rows: Seq<IndexedKey<'_>>, at: int, cut: HeldCut)
    requires 0 <= at <= rows.len(),
    ensures
        visible::ordered_visible(rows, cut) == visible::ordered_visible(rows.take(at), cut)
            + visible::ordered_visible(rows.skip(at), cut),
    decreases rows.len(),
{
    if at == rows.len() {
        assert(rows.take(at) =~= rows);
        assert(rows.skip(at) =~= Seq::<IndexedKey<'_>>::empty());
    } else {
        let earlier = rows.drop_last();
        visible_splits_at_inventory_index(earlier, at, cut);
        assert(earlier.take(at) =~= rows.take(at));
        assert(rows.skip(at).drop_last() =~= earlier.skip(at));
        assert(rows.skip(at).last() == rows.last());
        let next = visible::original_row(rows.last().key@, rows.last().events@, cut);
        match next {
            Some(row) => {
                let left = visible::ordered_visible(rows.take(at), cut);
                let right = visible::ordered_visible(earlier.skip(at), cut);
                assert((left + right).push(row) =~= left + right.push(row));
            },
            None => {},
        }
    }
}

proof fn yielded_keys_keep_the_cursor_order(
    rows: Seq<IndexedKey<'_>>, offset: int, start: Seq<u8>, end: Option<Seq<u8>>, after: Option<Seq<u8>>,
)
    requires
        visible::ordered_in_range(rows, start, end, None),
        frontier_at(rows, offset, after),
    ensures
        visible::ordered_in_range(rows.skip(offset), start, end, after),
{
    let tail = rows.skip(offset);
    assert forall|i: int| 0 <= i < tail.len() implies
        visible::in_ascending_range((#[trigger] tail[i]).key@, start, end, after) by {
        assert(tail[i] == rows[offset + i]);
        assert(visible::in_ascending_range(rows[offset + i].key@, start, end, None));
        if after.is_some() {
            assert(after.unwrap() == rows[offset - 1].key@);
            assert(visible::key_less(rows[offset - 1].key@, rows[offset + i].key@));
        }
    }
    assert forall|i: int, j: int| 0 <= i < j < tail.len() implies
        visible::key_less((#[trigger] tail[i]).key@, (#[trigger] tail[j]).key@) by {
        assert(tail[i] == rows[offset + i] && tail[j] == rows[offset + j]);
    }
}

pub(crate) open spec fn bytes_of(value: Option<&[u8]>) -> Option<Seq<u8>> {
    match value {
        Some(bytes) => Some(bytes@),
        None => None,
    }
}

/// An authenticated same-hold rescan starts from the exact exclusive
/// source bound and runs the existing checked visible winner and collector.
pub(crate) fn read_exact_suffix(
    rows: &[IndexedKey<'_>], at: usize, cut: HeldCut, limit: usize, clock: i64,
    start: &[u8], end: Option<&[u8]>, after: Option<&[u8]>,
) -> (page: EventPage)
    requires
        0 < limit, frontier_at(rows@, at as int, bytes_of(after)),
        visible::ordered_in_range(rows@, start@, bytes_of(end), None),
    ensures
        exact_page(page, visible::ordered_visible(rows@, cut),
            visible::ordered_visible(rows@.take(at as int), cut).len() as int, cut, limit as nat, clock),
        forall|i: int| 0 <= i < page.entries@.len() ==>
            visible::in_ascending_range((#[trigger] page.entries@[i]).key@, start@, bytes_of(end), bytes_of(after)),
        forall|i: int, j: int| 0 <= i < j < page.entries@.len() ==>
            visible::key_less((#[trigger] page.entries@[i]).key@, (#[trigger] page.entries@[j]).key@),
        forall|i: int| 0 <= i < page.entries@.len() ==> (#[trigger] page.entries@[i]).written <= cut.position,
        page.resume.is_some() ==> page.entries@.len() > 0
            && page.resume.unwrap()@ == page.entries@[page.entries@.len() as int - 1].key@,
{
    if let Some(cursor) = after {
        proof {
            assert(cursor@ == rows@[at as int - 1].key@);
            assert(visible::in_ascending_range(cursor@, start@, bytes_of(end), None));
        }
        let bounds = producer::resume_after_original_key(start, end, cursor,
            true, true);
        assert(bounds.0 == range::LowerBound::Excluded(cursor));
        assert(bounds.1 == match end {
            Some(key) => range::UpperBound::Excluded(key),
            None => range::UpperBound::Unbounded,
        });
    }
    let tail = vstd::slice::slice_subrange(rows, at, rows.len());
    proof {
        yielded_keys_keep_the_cursor_order(rows@, at as int, start@, bytes_of(end), bytes_of(after));
        assert(tail@ =~= rows@.skip(at as int));
        visible_splits_at_inventory_index(rows@, at as int, cut);
    }
    let page = visible::exact_visible_prefix_at_held_cut(
        tail, cut, limit, clock, Ghost(start@), Ghost(bytes_of(end)), Ghost(bytes_of(after)),
    );
    proof {
        let full = visible::ordered_visible(rows@, cut);
        let before = visible::ordered_visible(rows@.take(at as int), cut);
        let after = visible::ordered_visible(tail@, cut);
        assert(full =~= before + after);
        assert(full.skip(before.len() as int) =~= after);
        assert(page_rows(page) =~= after.take(page_rows(page).len() as int));
        assert forall|i: int| 0 <= i < page.entries@.len() implies
            (#[trigger] page.entries@[i]).written <= cut.position by {
            visible_position_has_inventory_frontier(tail@, cut, i);
            assert(visible::entry_view(page.entries@[i]) == after[i]);
        }
        if page.resume.is_some() {
            let at = page_rows(page).len() as int - 1;
            assert(after[at] == full[before.len() as int + at]);
            assert(page_rows(page)[at] == visible::entry_view(page.entries@[at]));
        }
    }
    page
}

/// Every genuine successful page holds the original cut and contributes
/// precisely the next part of the one held projection. The supplied clocks
/// record each actual response independently.
pub(crate) open spec fn valid_transcript(
    pages: Seq<EventPage>, full: Seq<EntryView>, cut: HeldCut, limit: nat,
    clocks: Seq<i64>, emitted: int,
) -> bool
    decreases pages.len(),
{
    if pages.len() == 0 {
        false
    } else {
        let page = pages.first();
        &&& clocks.len() == pages.len()
        &&& exact_page(page, full, emitted, cut, limit, clocks.first())
        &&& if page.resume.is_some() {
            valid_transcript(pages.drop_first(), full, cut, limit,
                clocks.drop_first(), emitted + page_rows(page).len() as int)
        } else {
            pages.len() == 1
        }
    }
}

pub(crate) open spec fn entries_through(pages: Seq<EventPage>) -> Seq<EntryView>
    decreases pages.len(),
{
    if pages.len() == 0 {
        Seq::empty()
    } else {
        page_rows(pages.first()) + entries_through(pages.drop_first())
    }
}

/// Finitely many exact successful replies preserve all selected full
/// values and own writing versions in order, through the terminal reply.
pub(crate) proof fn complete_transcript_preserves_original_entries(
    pages: Seq<EventPage>, full: Seq<EntryView>, cut: HeldCut, limit: nat,
    clocks: Seq<i64>, emitted: int,
)
    requires valid_transcript(pages, full, cut, limit, clocks, emitted),
    ensures
        entries_through(pages) == full.skip(emitted),
        pages.last().resume.is_none(),
    decreases pages.len(),
{
    let page = pages.first();
    let count = page_rows(page).len() as int;
    let tail = pages.drop_first();
    let remaining = full.skip(emitted);
    reveal_with_fuel(entries_through, 2);
    assert(entries_through(pages) == page_rows(page) + entries_through(tail));
    assert(page_rows(page) == remaining.take(count));
    if page.resume.is_some() {
        complete_transcript_preserves_original_entries(tail, full, cut, limit,
            clocks.drop_first(), emitted + count);
        assert(0 < tail.len());
        assert(tail.last() == pages.last());
        assert(remaining.skip(count) =~= full.skip(emitted + count));
        assert(remaining.take(count) + remaining.skip(count) =~= remaining);
        assert(entries_through(pages) == remaining);
    } else {
        assert(tail.len() == 0);
        assert(remaining.take(count) =~= remaining);
        assert((remaining + Seq::<EntryView>::empty()) =~= remaining);
    }
}

/// A visible entry's exclusive cursor is the exact original enumerated
/// key, even when the inventory also contains invisible historical keys.
proof fn visible_position_has_inventory_frontier(
    rows: Seq<IndexedKey<'_>>, cut: HeldCut, i: int,
) -> (frontier: int)
    requires 0 <= i < visible::ordered_visible(rows, cut).len(),
    ensures
        0 < frontier <= rows.len(),
        rows[frontier - 1].key@ == visible::ordered_visible(rows, cut)[i].0,
        visible::ordered_visible(rows, cut)[i].2 <= cut.position,
        visible::ordered_visible(rows.take(frontier), cut).len() == i + 1,
    decreases rows.len(),
{
    let earlier = rows.drop_last();
    let prefix = visible::ordered_visible(earlier, cut);
    let full = visible::ordered_visible(rows, cut);
    assert(0 < rows.len());
    if i < prefix.len() {
        let frontier = visible_position_has_inventory_frontier(earlier, cut, i);
        assert(rows.take(frontier) =~= earlier.take(frontier));
        assert(rows[frontier - 1] == earlier[frontier - 1]);
        assert(full[i] == prefix[i]);
        frontier
    } else {
        let last = rows.last();
        let event = visible::original_row(last.key@, last.events@, cut);
        assert(event.is_some());
        assert(full == prefix.push(event.unwrap()));
        original_row_preserves_key_and_version(last, cut);
        assert(event.unwrap().0 == last.key@ && event.unwrap().2 <= cut.position);
        assert(i == prefix.len());
        assert(rows.take(rows.len() as int) =~= rows);
        rows.len() as int
    }
}

proof fn original_row_preserves_key_and_version(row: IndexedKey<'_>, cut: HeldCut)
    ensures
        ({
            let selected = visible::original_row(row.key@, row.events@, cut);
            selected.is_some() ==> selected.unwrap().0 == row.key@ && selected.unwrap().2 <= cut.position
        }),
{
    if visible::original_row(row.key@, row.events@, cut).is_some() {
        let i = choose |i: int| visible::first_eligible(row.events@, cut, i);
        assert(visible::eligible(row.events@[i], cut));
        assert(visible::original_row(row.key@, row.events@, cut)
            == visible::row_projection(row.key@, row.events@[i], cut));
    }
}

proof fn same_inventory_key_has_same_position(
    rows: Seq<IndexedKey<'_>>, start: Seq<u8>, end: Option<Seq<u8>>, p: int, q: int,
)
    requires
        visible::ordered_in_range(rows, start, end, None),
        0 <= p < rows.len(), 0 <= q < rows.len(),
        rows[p].key@ == rows[q].key@,
    ensures p == q,
{
    if p < q {
        let key = rows[p].key@;
        assert(visible::key_less(key, key));
    } else if q < p {
        let key = rows[q].key@;
        assert(visible::key_less(key, key));
    }
}

/// A repeated read opens exactly after the returned last original key.
/// Invisible rows do not shift the frontier in the visible stream.
pub(crate) proof fn next_cursor_is_exact_visible_progress(
    rows: Seq<IndexedKey<'_>>, cut: HeldCut, start: Seq<u8>, end: Option<Seq<u8>>,
    page: EventPage, emitted: int, next: int, limit: nat, clock: i64,
)
    requires
        visible::ordered_in_range(rows, start, end, None),
        exact_page(page, visible::ordered_visible(rows, cut), emitted, cut, limit, clock),
        page.resume.is_some(),
        frontier_at(rows, next, Some(page.resume.unwrap()@)),
    ensures
        visible::ordered_visible(rows.take(next), cut).len() == emitted + page_rows(page).len(),
{
    let full = visible::ordered_visible(rows, cut);
    let last = emitted + page_rows(page).len() as int - 1;
    assert(0 <= last < full.len());
    let frontier = visible_position_has_inventory_frontier(rows, cut, last);
    assert(rows[frontier - 1].key@ == rows[next - 1].key@);
    same_inventory_key_has_same_position(rows, start, end, frontier - 1, next - 1);
}

/// The observed source enumeration identifies each actual request
/// position. The next request receives the original returned cursor.
pub(crate) open spec fn source_transcript(
    pages: Seq<EventPage>, rows: Seq<IndexedKey<'_>>, positions: Seq<int>,
    cut: HeldCut, limit: nat, clocks: Seq<i64>, after: Option<Seq<u8>>,
) -> bool
    decreases pages.len(),
{
    if pages.len() == 0 {
        false
    } else {
        let page = pages.first();
        &&& clocks.len() == pages.len()
        &&& positions.len() == pages.len()
        &&& frontier_at(rows, positions.first(), after)
        &&& exact_page(page, visible::ordered_visible(rows, cut),
            visible::ordered_visible(rows.take(positions.first()), cut).len() as int, cut, limit, clocks.first())
        &&& if page.resume.is_some() {
            source_transcript(pages.drop_first(), rows, positions.drop_first(),
                cut, limit, clocks.drop_first(), Some(page.resume.unwrap()@))
        } else {
            pages.len() == 1
        }
    }
}

proof fn source_observations_compose(
    pages: Seq<EventPage>, rows: Seq<IndexedKey<'_>>, positions: Seq<int>,
    cut: HeldCut, limit: nat, clocks: Seq<i64>, after: Option<Seq<u8>>,
    start: Seq<u8>, end: Option<Seq<u8>>,
)
    requires
        visible::ordered_in_range(rows, start, end, None),
        source_transcript(pages, rows, positions, cut, limit, clocks, after),
    ensures
        valid_transcript(pages, visible::ordered_visible(rows, cut), cut, limit, clocks,
            visible::ordered_visible(rows.take(positions.first()), cut).len() as int),
    decreases pages.len(),
{
    let page = pages.first();
    if page.resume.is_some() {
        let tail = pages.drop_first();
        let next_positions = positions.drop_first();
        let next_clocks = clocks.drop_first();
        let cursor = Some(page.resume.unwrap()@);
        source_observations_compose(tail, rows, next_positions, cut, limit, next_clocks, cursor, start, end);
        let before = visible::ordered_visible(rows.take(positions.first()), cut).len() as int;
        reveal_with_fuel(source_transcript, 2);
        assert(0 < tail.len());
        assert(frontier_at(rows, next_positions.first(), cursor));
        next_cursor_is_exact_visible_progress(rows, cut, start, end,
            page, before, next_positions.first(), limit, clocks.first());
    }
}

/// Complete finite native source observations at one originally held cut
/// recover every visible original entry once with its own writing position.
pub(crate) proof fn complete_native_transcript(
    pages: Seq<EventPage>, rows: Seq<IndexedKey<'_>>, positions: Seq<int>,
    cut: HeldCut, limit: nat, clocks: Seq<i64>, start: Seq<u8>, end: Option<Seq<u8>>,
)
    requires
        visible::ordered_in_range(rows, start, end, None),
        source_transcript(pages, rows, positions, cut, limit, clocks, None),
    ensures
        entries_through(pages) == visible::ordered_visible(rows, cut),
        pages.last().resume.is_none(),
{
    source_observations_compose(pages, rows, positions, cut, limit, clocks, None, start, end);
    let full = visible::ordered_visible(rows, cut);
    assert(positions.first() == 0);
    assert(rows.take(0) =~= Seq::<IndexedKey<'_>>::empty());
    complete_transcript_preserves_original_entries(pages, full, cut, limit, clocks, 0);
    assert(full.skip(0) =~= full);
}

/// The typed original record supplies the full event fields used by the
/// current held winner. No separate abstract writing version is introduced.
pub(crate) open spec fn original_put<'a>(item: AcceptedPut<'a>) -> KeyedEvent<'a> {
    KeyedEvent { key: item.write.key, event: IndexedEvent {
        generation: item.receipt.generation, version: item.write.version,
        from: item.write.from, to: item.write.to, image: Some(item.write.value), expires: None,
    } }
}

pub(crate) open spec fn original_puts<'a>(items: Seq<AcceptedPut<'a>>) -> Seq<KeyedEvent<'a>> {
    items.map_values(|item: AcceptedPut<'a>| original_put(item))
}

proof fn replay_is_the_original_put_sequence(
    placed: Seq<KeyedEvent<'_>>, items: Seq<AcceptedPut<'_>>, start_lsn: u64,
)
    requires placed.len() == items.len(), multikey::exact_chronological_pushes(placed, items, start_lsn),
    ensures placed == original_puts(items),
{
    assert forall|i: int| 0 <= i < placed.len() implies #[trigger] placed[i] == original_puts(items)[i] by {
        let expected = original_put(items[i]);
        assert(original_puts(items)[i] == expected);
        assert(placed[i].key@ == expected.key@);
        assert(placed[i].event == expected.event);
        assert(placed[i].key == expected.key);
    }
    assert(placed =~= original_puts(items));
}

/// Same-incarnation authorized fixed-cut ordinary read. The supplied
/// native complete enumeration binds each key to that exact witnessed
/// replay result over its own original checkpoint history.
pub(crate) fn read_after_authorized_replacement<'a>(
    active: &replacement::ActiveSuccessor, database: [u8; 16], scope: [u8; 32],
    source: &HistoricalCut, journal_epoch: u64, writer: writer_fence::RequestedWriter,
    items: &[AcceptedPut<'a>], rows: &[IndexedKey<'a>],
    checkpoint: Ghost<Map<Seq<u8>, Seq<IndexedEvent<'a>>>>,
    at: usize, cut: HeldCut, limit: usize, clock: i64,
    start: &[u8], end: Option<&[u8]>, after: Option<&[u8]>,
) -> (page: EventPage)
    requires
        multikey::independent_prefix(items@, source, database, scope, active.claim_cut.position, journal_epoch, active.claim_cut),
        active.confirmed.generation == active.claim_cut.position,
        writer_fence::admits_store_writer_spec(database@, Some(writer_fence::CurrentWriter {
            epoch: active.confirmed.epoch, writer: Some(active.confirmed.assignment),
            generation: active.confirmed.generation, claim: Some(active.confirmed.attempt),
        }), Some(writer)),
        cut.incarnation@ == active.claim_cut.incarnation@,
        active.claim_cut.incarnation@ == database@,
        cut.position <= source.head,
        authentic_histories(rows@, original_puts(items@), checkpoint@),
        0 < limit, frontier_at(rows@, at as int, bytes_of(after)),
        visible::ordered_in_range(rows@, start@, bytes_of(end), None),
    ensures
        exact_page(page, visible::ordered_visible(rows@, cut),
            visible::ordered_visible(rows@.take(at as int), cut).len() as int, cut, limit as nat, clock),
        forall|i: int| 0 <= i < page.entries@.len() ==>
            visible::in_ascending_range((#[trigger] page.entries@[i]).key@, start@, bytes_of(end), bytes_of(after)),
        forall|i: int, j: int| 0 <= i < j < page.entries@.len() ==>
            visible::key_less((#[trigger] page.entries@[i]).key@, (#[trigger] page.entries@[j]).key@),
        forall|i: int| 0 <= i < page.entries@.len() ==> (#[trigger] page.entries@[i]).written <= cut.position,
        page.resume.is_some() ==> page.entries@.len() > 0
            && page.resume.unwrap()@ == page.entries@[page.entries@.len() as int - 1].key@,
{
    let installed = writer_fence::CurrentWriter {
        epoch: active.confirmed.epoch, writer: Some(active.confirmed.assignment),
        generation: active.confirmed.generation, claim: Some(active.confirmed.attempt),
    };
    let admitted = writer_fence::admits_store_writer(&database, Some(installed), Some(writer));
    assert(admitted);
    let placed = multikey::apply_independent_prefix(items, source, database, scope,
        active.claim_cut.position, journal_epoch, active.claim_cut);
    proof {
        replay_is_the_original_put_sequence(placed@, items@, active.claim_cut.position);
        assert(authentic_histories(rows@, placed@, checkpoint@));
    }
    read_exact_suffix(rows, at, cut, limit, clock, start, end, after)
}

} // verus!
