use crate::mask_step::{EventMask, Slot};
use crate::masked_row::{MaskedRow, masked_row};
use crate::time::EventOp;
use vstd::prelude::*;

verus! {

/// The stored projection agrees with disclosure of the logical operation.
/// A delete carrying its own units is unchanged, even for a restricted reader.
fn stored_disclosure<T, A>(op: EventOp, every_row: bool, mut held: T, mut admission: Option<A>, delete: T) {
    let ghost before = (held, admission);
    let shown = crate::read_op::told(op, every_row);
    crate::read_op::disclose(op, every_row, &mut held, &mut admission, delete);
    assert(shown != op ==> shown is Delete && held == delete && admission is None);
    assert(shown == op ==> held == before.0 && admission == before.1);
}

/// A malformed stored attachment cannot leave a put visible even when the ledger has no exact coordinate.
fn stored_attachment<E>(read: Result<bool, E>, slot: Option<Slot>) {
    let closed = crate::read_op::attachment_closed(read);
    let mask = EventMask::of(EventOp::Put, slot, closed);
    let shown = crate::read_op::operation(mask, EventOp::Put);
    assert(shown == Some(EventOp::Put) <==> slot is None && read == Ok(false));
    assert(read is Err && slot is None ==> shown == Some(EventOp::Redacted));
}

/// A whole-row erase suppresses all non-markers.
/// An exact erase or a closed unit removes the payload without exposing an older value.
fn version_slot_reaches_reader(op: EventOp, whole: bool, named: bool, closed: bool) {
    let slot = Slot::for_version(whole, !whole && named);
    let mask = EventMask::of(op, slot, closed);
    let shown = crate::read_op::operation(mask, op);
    assert(shown is None <==> whole && !(op is Erase));
    assert(shown == Some(EventOp::Erase) <==> op is Erase);
    assert(shown == Some(EventOp::Delete) <==> !whole && op is Delete);
    assert(shown == Some(EventOp::Put) <==> !whole && !named && !closed && op is Put);
    assert(shown == Some(EventOp::Redacted) <==> !whole && (op is Redacted || (op is Put && (named || closed))));
}

/// A visible marker can stop a read only when the mask left a put.
fn marked_after_mask(mask: EventMask, op: EventOp) -> (out: bool)
    ensures out <==> mask.leaves(op) == Some(EventOp::Put),
{
    let shown = crate::read_op::operation(mask, op);
    shown.is_some() && crate::evidence::keeps_mark(shown)
}

/// A retry without a damaged column in the requested projection cannot displace the first refusal.
fn projected_recovery<T, C, E>(event: T, damaged: Vec<C>, refusal: E) -> (out: Result<(T, Vec<C>, E), E>)
    ensures
        out is Err <==> damaged@.len() == 0,
        out matches Err(original) ==> original == refusal,
        out matches Ok((row, columns, original)) ==> row == event && columns@ == damaged@ && original == refusal,
{
    let columns = crate::evidence::projected(damaged);
    crate::evidence::recover(refusal, Some((event, columns)))
}

/// The operation that stands in the place of a row of `op`, where one stays.
pub(crate) open spec fn stands(row: MaskedRow, op: EventOp) -> Option<EventOp> {
    match row {
        MaskedRow::Kept => Some(op),
        MaskedRow::Erased => None,
        MaskedRow::Tombstone { redacted } => Some(if redacted { EventOp::Redacted } else { EventOp::Delete }),
        MaskedRow::Stripped { .. } => Some(EventOp::Delete),
    }
}

// LAW: for a mask that `EventMask::of` gives a version, the live index holds the operation that the mask leaves, as a rewritten
// file does.
pub(crate) fn the_live_index_holds_what_the_mask_leaves(op: EventOp, slot: Option<crate::mask_step::Slot>, closed: bool, carries: bool) {
    let mask = EventMask::of(op, slot, closed);
    let deletes = match op { EventOp::Delete => true, _ => false };
    let ghost left = mask.leaves(op);
    let row = masked_row(mask, deletes, carries);
    assert(stands(row, op) == left);
}

/// A limited reader cannot distinguish a redaction from a delete, even after an attachment match.
pub(crate) fn a_masked_read_discloses_only_the_permitted_operation(
    op: EventOp, slot: Option<crate::mask_step::Slot>, closed: bool, every_row: bool,
) {
    let ghost expected = crate::mask_step::reads(op, slot, closed);
    let found = crate::read_op::operation(EventMask::of(op, slot, closed), op);
    assert(found == expected);
    if let Some(held) = found {
        let shown = crate::read_op::told(held, every_row);
        assert(shown is Redacted <==> held is Redacted && every_row);
        assert(!every_row && held is Redacted ==> shown is Delete);
        assert(!(held is Redacted) ==> shown == held);
    }
}

/// A receipt can need put columns even without closed units. Its dependency
/// lookup uses the recorded version, including version zero. A coordinate
/// already masked never reopens columns or delete attachments.
fn receipt_attachments(
    op: EventOp, receipt: bool, recorded: u64, closures: bool, has_unit_columns: bool, masked: bool,
) {
    let needs = crate::event_step::needs_columns(receipt, closures);
    let version = crate::event_step::seen_of(receipt, recorded);
    let read = crate::read_op::attachments(op, masked, needs && has_unit_columns, closures);
    assert(masked ==> read is Skip);
    assert(read is Columns <==> op is Put && !masked && has_unit_columns && (closures || version is Some));
    assert(read is DeleteUnits <==> op is Delete && !masked && closures);
    assert(receipt ==> version == Some(recorded));
    assert(!receipt && !closures ==> read is Skip);
}

}
