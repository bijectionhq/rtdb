use crate::mask_step::EventMask;
use crate::masked_row::{MaskedRow, masked_row};
use crate::time::EventOp;
use vstd::prelude::*;

verus! {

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

}
