use crate::{effect_key, producer, publication, replay_order, replayed_row, visible};
use visible::{HeldCut, IndexedEvent};
use vstd::prelude::*;

verus! {

/// Fields from the selected untimed, resolved Store Write effect and receipt.
/// The caller supplies the live Store table generation, the ordinary Branch
/// writing version and a full binary image without expiry.
pub(crate) struct OrderedWrite<'a> {
    pub branch: &'a str,
    pub schema: &'a str,
    pub relation: &'a str,
    pub incarnation: [u8; 16],
    pub version: u64,
    pub time: i64,
    pub from: i64,
    pub to: i64,
    pub key: &'a [u8],
    pub value: &'a [u8],
}

pub(crate) open spec fn inserted_event(
    write: &OrderedWrite<'_>, generation: u64, event: IndexedEvent<'_>,
) -> bool {
    &&& event.generation == generation
    &&& event.version == write.version
    &&& event.from == write.from
    &&& event.to == write.to
    &&& event.image == Some(write.value)
    &&& event.expires.is_none()
}

pub(crate) open spec fn exact_replay_coordinates(
    write: &OrderedWrite<'_>, prior_lsn: u64, entry_lsn: u64, offset: u64,
    current_epoch: u64, entry_epoch: u64, head: HeldCut, receipt: HeldCut,
) -> bool {
    &&& write.branch@ == "main"@
    &&& write.schema@ == effect_key::STORE_SCHEMA@
    &&& write.relation@ == effect_key::STORE_RELATION@
    &&& entry_lsn as int == prior_lsn as int + 1
    &&& current_epoch <= entry_epoch
    &&& receipt.position as int == offset as int + entry_lsn as int
    &&& head.incarnation@ == receipt.incarnation@
    &&& write.incarnation@ == receipt.incarnation@
    &&& write.version == receipt.position && write.time == receipt.time
    &&& head.position < receipt.position && head.time <= receipt.time
    &&& write.from == receipt.time && write.to == i64::MAX && receipt.time < i64::MAX
}

/// The original selected receipt and writing event follow the journal's
/// checked LSN-to-basis translation. This is the untimed one-effect path.
pub(crate) fn exact_ordered_event<'a>(
    write: &OrderedWrite<'a>, prior_lsn: u64, entry_lsn: u64, offset: u64,
    current_epoch: u64, entry_epoch: u64, head: HeldCut, receipt: HeldCut,
) -> (out: Option<IndexedEvent<'a>>)
    ensures
        out.is_some() <==> exact_replay_coordinates(write, prior_lsn, entry_lsn, offset,
            current_epoch, entry_epoch, head, receipt),
        out matches Some(event) ==> inserted_event(write, receipt.generation, event),
{
    let next = replay_order::following(prior_lsn)?;
    if !replay_order::admits_entry(next, entry_lsn, current_epoch, entry_epoch) {
        return None;
    }
    let position = offset.checked_add(entry_lsn)?;
    if publication::receipt_position(position, false) != Some(receipt.position)
        || head.incarnation.as_slice() != receipt.incarnation.as_slice()
        || write.incarnation.as_slice() != receipt.incarnation.as_slice()
        || write.version != receipt.position || write.time != receipt.time
        || head.position >= receipt.position || head.time > receipt.time
        || write.from != receipt.time || write.to != i64::MAX
        || !replayed_row::requires_check(true, write.from <= receipt.time && receipt.time < write.to,
            Some((false, false, false)))
    {
        return None;
    }
    let key = effect_key::select(effect_key::StoreEffectScope::Write(write.branch), "main",
        write.schema, write.relation, Some(write.key))?;
    assert(key == write.key);
    assert(entry_lsn as int == prior_lsn as int + 1);
    assert(receipt.position as int == offset as int + entry_lsn as int);
    assert(head.incarnation@ =~= receipt.incarnation@);
    assert(write.incarnation@ =~= receipt.incarnation@);
    assert(write.from <= receipt.time < write.to);
    Some(IndexedEvent {
        generation: receipt.generation, version: write.version, from: write.from, to: write.to,
        image: Some(write.value), expires: None,
    })
}

fn extend_with_history<'a>(
    out: &mut Vec<IndexedEvent<'a>>, records: &[IndexedEvent<'a>],
)
    ensures final(out)@ == old(out)@ + records@,
{
    let ghost prefix = out@;
    let mut i = 0;
    while i < records.len()
        invariant i <= records@.len(), out@ == prefix + records@.take(i as int),
        decreases records@.len() - i,
    {
        let event = &records[i];
        out.push(IndexedEvent {
            generation: event.generation, version: event.version, from: event.from, to: event.to,
            image: event.image, expires: event.expires,
        });
        i += 1;
    }
    assert(records@.take(records@.len() as int) =~= records@);
}

/// Native insertion appends to this key's history. The held reader reverses
/// that history, so a later prefix precedes this event and the old suffix.
pub(crate) fn rebuild_reverse_history<'a>(
    event: IndexedEvent<'a>, later: &[IndexedEvent<'a>], earlier: &[IndexedEvent<'a>],
) -> (out: Vec<IndexedEvent<'a>>)
    ensures out@ == later@ + seq![event] + earlier@,
{
    let mut out = Vec::new();
    extend_with_history(&mut out, later);
    assert(out@ =~= later@);
    out.push(event);
    assert(out@ =~= later@ + seq![event]);
    extend_with_history(&mut out, earlier);
    out
}

/// The published resolved event remains the first eligible event at the
/// original cut even after authentic later ordinary writes to this same key.
pub(crate) fn visible_original_replayed_write(
    write: &OrderedWrite<'_>, held: HeldCut, event: IndexedEvent<'_>,
    later: &[IndexedEvent<'_>], earlier: &[IndexedEvent<'_>],
) -> (out: producer::VisibleEntry)
    requires
        write.incarnation@ == held.incarnation@,
        write.version == held.position, write.time == held.time,
        write.from <= held.time < write.to,
        inserted_event(write, held.generation, event),
        forall|i: int| 0 <= i < later@.len() ==> (#[trigger] later@[i]).version > held.position,
    ensures
        visible::entry_view(out) == (write.key@, write.value@, write.version),
{
    let records = rebuild_reverse_history(event, later, earlier);
    proof {
        let k = later@.len() as int;
        assert(records@[k] == event);
        assert(visible::eligible(records@[k], held));
        assert forall|i: int| 0 <= i < k implies !visible::eligible(#[trigger] records@[i], held) by {
            assert(records@[i] == later@[i]);
        }
        assert(visible::first_eligible(records@, held, k));
        let selected = choose|i: int| visible::first_eligible(records@, held, i);
        if selected < k {
            assert(visible::eligible(records@[selected], held));
            assert(!visible::eligible(records@[selected], held));
        } else if k < selected {
            assert(!visible::eligible(records@[k], held));
        }
        assert(selected == k);
        assert(visible::original_row(write.key@, records@, held)
            == Some((write.key@, write.value@, write.version)));
    }
    match visible::original_at_held_cut(write.key, &records, held) {
        Some(entry) => entry,
        None => {
            assert(false);
            unreached()
        },
    }
}

/// The one-key reconstructed read and the actual committed-row check agree
/// on the original journal coordinates and full binary value.
pub(crate) fn apply_and_read_original_store_write(
    write: &OrderedWrite<'_>, prior_lsn: u64, entry_lsn: u64, offset: u64,
    current_epoch: u64, entry_epoch: u64, head: HeldCut, receipt: HeldCut,
    later: &[IndexedEvent<'_>], earlier: &[IndexedEvent<'_>],
) -> (out: Option<producer::VisibleEntry>)
    requires
        forall|i: int| 0 <= i < later@.len() ==> (#[trigger] later@[i]).version > receipt.position,
    ensures
        out.is_some() <==> exact_replay_coordinates(write, prior_lsn, entry_lsn, offset,
            current_epoch, entry_epoch, head, receipt),
        out matches Some(row) ==> visible::entry_view(row) == (write.key@, write.value@, write.version)
            && row.written == receipt.position && write.time == receipt.time
            && write.incarnation@ == receipt.incarnation@,
{
    let event = exact_ordered_event(write, prior_lsn, entry_lsn, offset, current_epoch, entry_epoch, head, receipt)?;
    let row = visible_original_replayed_write(write, receipt, event, later, earlier);
    let same = replayed_row::same_row(
        replayed_row::Row { key: write.key, value: Some(write.value), incarnation: write.incarnation,
            written: write.version, system_time: write.time },
        Some(replayed_row::Row { key: row.key.as_slice(), value: Some(row.value.as_slice()),
            incarnation: receipt.incarnation, written: row.written, system_time: receipt.time }),
    );
    assert(same);
    Some(row)
}

// The detached controls change only which lawful writing coordinates or
// image the witness presents to the actual committed-row equality check.
pub(crate) fn ordered_put_keeps_its_original_history_row() {
    let incarnation = [1u8; 16];
    let key = [9u8, 0u8, 6u8];
    let value = [4u8, 0u8, 8u8];
    let later_value = [4u8, 0u8, 7u8];
    let earlier_value = [4u8, 0u8, 6u8];
    let head = HeldCut { incarnation, generation: 3, position: 58, time: 95 };
    let receipt = HeldCut { incarnation, generation: 3, position: 61, time: 101 };
    let write = OrderedWrite {
        branch: "main", schema: "store", relation: "entries",
        incarnation, version: 61, time: 101, from: 101, to: i64::MAX, key: &key, value: &value,
    };
    let later = [IndexedEvent { generation: 3, version: 62, from: 102, to: i64::MAX,
        image: Some(&later_value), expires: None }];
    let earlier = [IndexedEvent { generation: 3, version: 58, from: 95, to: i64::MAX,
        image: Some(&earlier_value), expires: None }];
    assert(later@[0].version > receipt.position);
    let Some(out) = apply_and_read_original_store_write(&write, 10, 11, 50, 5, 5, head, receipt, &later, &earlier) else {
        assert(false);
        return;
    };
    let observed_version = out.written;
    let observed_value = out.value.as_slice();
    let same = replayed_row::same_row(
        replayed_row::Row { key: &key, value: Some(&value), incarnation, written: 61, system_time: 101 },
        Some(replayed_row::Row { key: out.key.as_slice(), value: Some(observed_value),
            incarnation, written: observed_version, system_time: receipt.time }),
    );
    assert(same);
}

}
