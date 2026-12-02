use crate::{apply, entry, opening, producer, record_frame, replay_order, visible};
use opening::{AcknowledgedAppend, AuthenticatedOpening, CertifiedLeaf, HistoricalCut, JournalRecord};
use visible::{HeldCut, IndexedEvent};
use vstd::prelude::*;

verus! {

/// One authenticated ordinary record and the matching positive Store Write
/// supplied by the actual typed Record and TransactionRecord decoders.
pub(crate) struct AcceptedPut<'a> {
    pub append: AcknowledgedAppend<'a>,
    pub leaf: CertifiedLeaf,
    pub reply: JournalRecord<'a>,
    pub opened: AuthenticatedOpening<'a>,
    pub packed_record: &'a [u8],
    pub decoded_position: u64,
    pub decoded_body: &'a [u8],
    pub write: apply::OrderedWrite<'a>,
    pub receipt: HeldCut,
}

pub(crate) open spec fn same_source(
    item: &AcceptedPut<'_>, cut: &HistoricalCut, database: [u8; 16], scope: [u8; 32], key: Seq<u8>,
) -> bool {
    &&& item.append.stream == cut.stream
    &&& item.append.database@ == database@
    &&& item.append.activation_scope@ == scope@
    &&& item.append.acknowledgement == item.append.original.at
    &&& 0 < cut.floor <= item.append.original.at <= cut.head
    &&& item.leaf.stream == cut.stream
    &&& item.leaf.at == item.append.original.at
    &&& item.leaf.digest@ == item.append.original.digest@
    &&& item.reply.at == item.append.original.at
    &&& item.reply.digest@ == item.leaf.digest@
    &&& (item.reply.digest@ == item.append.original.digest@ ==> item.reply.bytes@ == item.append.original.bytes@)
    &&& item.opened.database@ == item.append.database@
    &&& item.opened.at == item.append.original.at
    &&& item.opened.sealed@ == item.append.original.bytes@
    &&& item.opened.generation == item.append.generation
    &&& entry::decoded(Some(item.append.activation_scope), item.opened.plaintext@)
        == Ok((item.append.envelope_epoch, item.packed_record@))
    &&& (item.packed_record@.len() < 6
        || item.packed_record@.take(6) != record_frame::COMPRESSED_RECORD_HEADER@)
    &&& item.decoded_body@ == item.packed_record@
    &&& item.decoded_position == item.append.original.at
    &&& item.write.key@ == key
}

pub(crate) open spec fn follows(
    item: &AcceptedPut<'_>, at: int, offset: u64, previous_epoch: u64, previous_cut: HeldCut,
) -> bool {
    &&& item.append.original.at as int == at + 1
    &&& item.receipt.generation == previous_cut.generation
    &&& apply::exact_replay_coordinates(
        &item.write, at as u64, item.append.original.at, offset,
        previous_epoch, item.append.envelope_epoch, previous_cut, item.receipt,
    )
}

pub(crate) open spec fn prefix(
    items: Seq<AcceptedPut<'_>>, source: &HistoricalCut, database: [u8; 16], scope: [u8; 32], key: Seq<u8>,
    start: u64, epoch: u64, initial: HeldCut, offset: u64,
) -> bool {
    &&& source.proof_stream == source.stream && source.proof_end == source.head
    &&& start as int + items.len() == source.head as int
    &&& forall|i: int| 0 <= i < items.len() ==> (
        same_source(&(#[trigger] items[i]), source, database, scope, key)
        && follows(&items[i], start as int + i, offset,
            if i == 0 { epoch } else { items[i - 1].append.envelope_epoch },
            if i == 0 { initial } else { items[i - 1].receipt })
    )
}

pub(crate) fn open_and_insert<'a>(
    item: &AcceptedPut<'a>, source: &HistoricalCut, database: [u8; 16], scope: [u8; 32], key: &[u8],
    applied: u64, previous_epoch: u64, previous_cut: HeldCut, offset: u64,
) -> (out: IndexedEvent<'a>)
    requires
        source.proof_stream == source.stream && source.proof_end == source.head,
        same_source(item, source, database, scope, key@),
        follows(item, applied as int, offset, previous_epoch, previous_cut),
    ensures
        apply::inserted_event(&item.write, item.receipt.generation, out),
        out.version as int == offset as int + applied as int + 1,
{
    let at = item.append.original.at;
    let input = match opening::exact_original_record_for_replay(
        &item.append, source, applied, at, &item.leaf, &item.reply,
    ) {
        Some(input) => input,
        None => {
            assert(false);
            unreached()
        },
    };
    let decoded = opening::plain_original_decoder_body(
        &item.append, &input, &item.opened, item.opened.plaintext, item.packed_record,
    );
    assert(decoded.body@ == item.decoded_body@ && input.at == item.decoded_position);
    let Some(event) = apply::exact_ordered_event(
        &item.write, applied, input.at, offset, previous_epoch, decoded.epoch, previous_cut, item.receipt,
    ) else {
        assert(false);
        unreached()
    };
    event
}

pub(crate) struct AppliedPrefix<'a> {
    pub through: u64,
    pub events: Vec<IndexedEvent<'a>>,
}

pub(crate) open spec fn exact_insertions(
    events: Seq<IndexedEvent<'_>>, items: Seq<AcceptedPut<'_>>, origin: u64, offset: u64,
) -> bool {
    &&& events.len() <= items.len()
    &&& forall|i: int| 0 <= i < events.len() ==> (
        apply::inserted_event(&items[i].write, items[i].receipt.generation, #[trigger] events[i])
        && events[i].version as int == offset as int + origin as int + i + 1
    )
}

/// Walk every consecutive authenticated position exactly once. The Store
/// keeps each original event in chronological insertion order at this key.
pub(crate) fn apply_complete_prefix<'a>(
    items: &[AcceptedPut<'a>], source: &HistoricalCut, database: [u8; 16], scope: [u8; 32], key: &[u8],
    start: u64, epoch: u64, initial: HeldCut, offset: u64,
) -> (out: AppliedPrefix<'a>)
    requires prefix(items@, source, database, scope, key@, start, epoch, initial, offset),
    ensures
        out.through == source.head,
        out.events@.len() == items@.len(),
        exact_insertions(out.events@, items@, start, offset),
        forall|i: int, j: int| 0 <= i < j < out.events@.len() ==>
            (#[trigger] out.events@[i]).version < (#[trigger] out.events@[j]).version,
{
    let mut i = 0usize;
    let mut applied = start;
    let mut previous_epoch = epoch;
    let mut previous_cut = initial;
    let mut events = Vec::new();
    while i < items.len()
        invariant
            prefix(items@, source, database, scope, key@, start, epoch, initial, offset),
            0 <= i <= items@.len(),
            applied as int == start as int + i as int,
            events@.len() == i,
            exact_insertions(events@, items@, start, offset),
            previous_epoch == (if i == 0 { epoch } else { items@[i as int - 1].append.envelope_epoch }),
            previous_cut == (if i == 0 { initial } else { items@[i as int - 1].receipt }),
        decreases items@.len() - i,
    {
        let item = &items[i];
        assert(*item == items@[i as int]);
        assert(same_source(&items@[i as int], source, database, scope, key@));
        assert(follows(&items@[i as int], applied as int, offset, previous_epoch, previous_cut));
        assert(follows(item, applied as int, offset, previous_epoch, previous_cut));
        let event = open_and_insert(item, source, database, scope, key, applied, previous_epoch, previous_cut, offset);
        events.push(event);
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
    proof {
        assert forall|i: int, j: int| 0 <= i < j < events@.len() implies
            (#[trigger] events@[i]).version < (#[trigger] events@[j]).version by {
            assert(events@[i].version as int == offset as int + start as int + i + 1);
            assert(events@[j].version as int == offset as int + start as int + j + 1);
        }
    }
    AppliedPrefix { through: applied, events }
}

fn copy_event<'a>(event: &IndexedEvent<'a>) -> (out: IndexedEvent<'a>)
    ensures out == *event,
{
    IndexedEvent { generation: event.generation, version: event.version, from: event.from, to: event.to,
        image: event.image, expires: event.expires }
}

/// The BranchView visits the published per-key history in reverse. This is
/// the exact later suffix that comes before the original first replayed row.
pub(crate) fn reverse_later_events<'a>(
    events: &[IndexedEvent<'a>],
) -> (out: Vec<IndexedEvent<'a>>)
    requires 0 < events@.len(),
    ensures
        out@.len() + 1 == events@.len(),
        forall|i: int| 0 <= i < out@.len() ==> #[trigger] out@[i] == events@[events@.len() - 1 - i],
{
    let mut out = Vec::new();
    let mut pending = events.len();
    while pending > 1
        invariant
            1 <= pending <= events@.len(),
            out@.len() + pending == events@.len(),
            forall|i: int| 0 <= i < out@.len() ==> #[trigger] out@[i] == events@[events@.len() - 1 - i],
        decreases pending,
    {
        pending -= 1;
        out.push(copy_event(&events[pending]));
    }
    out
}

/// Return the exact first replayed row at its own original held cut after
/// the complete finite accepted same-key prefix has been applied.
pub(crate) fn first_held_row_after_prefix(
    items: &[AcceptedPut<'_>], source: &HistoricalCut, database: [u8; 16], scope: [u8; 32], key: &[u8],
    start: u64, epoch: u64, initial: HeldCut, offset: u64, earlier: &[IndexedEvent<'_>],
) -> (out: (u64, producer::VisibleEntry))
    requires
        0 < items@.len(),
        prefix(items@, source, database, scope, key@, start, epoch, initial, offset),
    ensures
        out.0 == source.head,
        visible::entry_view(out.1) == (key@, items@[0].write.value@, items@[0].receipt.position),
        out.1.written as int == offset as int + start as int + 1,
{
    let state = apply_complete_prefix(items, source, database, scope, key, start, epoch, initial, offset);
    let later = reverse_later_events(&state.events);
    let original = &items[0];
    let held = original.receipt;
    let first = copy_event(&state.events[0]);
    proof {
        assert(*original == items@[0]);
        assert(same_source(&items@[0], source, database, scope, key@));
        assert(original.write.key@ == key@);
        assert(follows(&items@[0], start as int, offset, epoch, initial));
        assert(follows(original, start as int, offset, epoch, initial));
        assert(apply::inserted_event(&original.write, held.generation, first));
        assert(first.version == held.position);
        assert forall|i: int| 0 <= i < later@.len() implies
            (#[trigger] later@[i]).version > held.position by {
            let at = state.events@.len() - 1 - i;
            assert(later@[i] == state.events@[at]);
            assert(0 < at < state.events@.len());
            assert(state.events@[at].version as int == offset as int + start as int + at + 1);
        }
    }
    let row = apply::visible_original_replayed_write(&original.write, held, first, &later, earlier);
    (state.through, row)
}

pub(crate) fn earlier_held_occurrence_survives_later_writes(
    items: &[AcceptedPut<'_>], source: &HistoricalCut, database: [u8; 16], scope: [u8; 32], key: &[u8],
    start: u64, epoch: u64, initial: HeldCut, offset: u64, earlier: &[IndexedEvent<'_>],
)
    requires
        2 <= items@.len(),
        prefix(items@, source, database, scope, key@, start, epoch, initial, offset),
        items@[0].write.value@ != items@[1].write.value@,
{
    let (applied, original) = first_held_row_after_prefix(items, source, database, scope, key, start, epoch, initial, offset, earlier);
    assert(applied == source.head);
    let version = original.written;
    let bytes = original.value.as_slice();
    assert(version == items@[0].receipt.position && bytes@ == items@[0].write.value@);
}

}
