//! What a reader is told of a version that an erase took the content of.

#![allow(unexpected_cfgs)]

use rtdb_fold_core::erasure::{EventMask, Slot};
use rtdb_storage_encoding::time::EventOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The operation that a reader is told. A redaction has no label that could allow its disclosure, so only a reader of every
/// row of the table (`every_row`) hears of it, and anybody else hears of a delete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Redacted ==> every_row,
    op is Redacted ==> out is Redacted || out is Delete,
    op is Redacted && every_row ==> out is Redacted,
    !(op is Redacted) ==> out == op,
))]
pub(super) fn told(op: EventOp, every_row: bool) -> EventOp {
    match op {
        EventOp::Redacted => if every_row { EventOp::Redacted } else { EventOp::Delete },
        _ => op,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        *final(operation) == if op is Redacted && !every_row { delete } else { *old(operation) },
))]
pub(super) fn disclose<T>(op: EventOp, every_row: bool, operation: &mut T, delete: T) {
    if let (EventOp::Redacted, EventOp::Delete) = (op, told(op, every_row)) {
        *operation = delete;
    }
}

/// A stored attachment that fails to decode cannot authorize disclosure of its put.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> read == Ok(false),
))]
pub(super) fn attachment_closed<E>(read: Result<bool, E>) -> bool {
    match read { Ok(closed) => closed, Err(_) => true }
}

/// The same event coordinates survive either replacement, but none of the old operation does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    mask is Retain ==> out == Some(original),
    mask is Erase <==> out is None,
    mask is Delete ==> out == Some(delete),
    mask is Redact ==> out == Some(redacted),
))]
pub(super) fn stored_operation<T>(mask: EventMask, original: T, delete: T, redacted: T) -> Option<T> {
    match mask {
        EventMask::Retain => Some(original),
        EventMask::Erase => None,
        EventMask::Delete => Some(delete),
        EventMask::Redact => Some(redacted),
    }
}

/// Only a redacted put supplies its cells for recovering the removed row's name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if mask is Redact { put } else { None },
))]
pub(super) fn redacted_put<T>(mask: EventMask, put: Option<T>) -> Option<T> {
    match mask {
        EventMask::Redact => put,
        EventMask::Retain | EventMask::Erase | EventMask::Delete => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    recovered is Some ==> out == recovered,
    recovered is None ==> out == recorded,
))]
pub(super) fn feed_name<T>(recovered: Option<T>, recorded: Option<T>) -> Option<T> {
    match recovered {
        Some(key) => Some(key),
        None => recorded,
    }
}

/// Which attachments a row still needs after checking the exact coordinate.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Attachments { Skip, Columns, DeleteUnits }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Columns <==> op is Put && !masked && columns,
    out is DeleteUnits <==> op is Delete && !masked && closures,
    out is Skip <==> masked || (!(op is Put && columns) && !(op is Delete && closures)),
))]
pub(super) fn attachments(op: EventOp, masked: bool, columns: bool, closures: bool) -> Attachments {
    match op {
        EventOp::Put => if !masked && columns { Attachments::Columns } else { Attachments::Skip },
        EventOp::Delete => if super::event_step::opens_delete(masked, closures) { Attachments::DeleteUnits } else { Attachments::Skip },
        EventOp::Erase | EventOp::Redacted => Attachments::Skip,
    }
}

/// A reader and a rewrite resolve the same operation before disclosure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mask.leaves(op)))]
pub(super) fn operation(mask: EventMask, op: EventOp) -> Option<EventOp> {
    match mask {
        EventMask::Retain => Some(op),
        EventMask::Erase => None,
        EventMask::Delete => Some(EventOp::Delete),
        EventMask::Redact => Some(EventOp::Redacted),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> mask is Retain,
    out == Some(Slot::Erased) <==> mask is Erase,
    out == Some(Slot::Tombstone) <==> mask is Delete || mask is Redact,
))]
pub(super) fn slot(mask: EventMask) -> Option<Slot> {
    match mask {
        EventMask::Retain => None,
        EventMask::Erase => Some(Slot::Erased),
        EventMask::Delete | EventMask::Redact => Some(Slot::Tombstone),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_redacted_put_can_replace_the_recorded_feed_name() {
        for (mask, operation, name) in [
            (EventMask::Retain, Some(1), Some(4)),
            (EventMask::Erase, None, Some(4)),
            (EventMask::Delete, Some(2), Some(4)),
            (EventMask::Redact, Some(3), Some(5)),
        ] {
            assert_eq!(stored_operation(mask, 1, 2, 3), operation);
            assert_eq!(feed_name(redacted_put(mask, Some(5)), Some(4)), name);
            assert_eq!(feed_name(redacted_put(mask, None), Some(4)), Some(4));
        }
    }

    #[test]
    fn only_a_restricted_redaction_replaces_the_operation() {
        for op in [EventOp::Put, EventOp::Delete, EventOp::Erase, EventOp::Redacted] {
            for all in [true, false] {
                let mut held = 1;
                disclose(op, all, &mut held, 3);
                assert_eq!(held, if op == EventOp::Redacted && !all { 3 } else { 1 });
            }
        }
        assert!(attachment_closed(Err(())));
        assert!(attachment_closed::<()>(Ok(true)));
        assert!(!attachment_closed::<()>(Ok(false)));
    }

    #[test]
    fn exact_masks_skip_attachments_and_deletes_use_their_own_units() {
        for op in [EventOp::Put, EventOp::Delete, EventOp::Erase, EventOp::Redacted] {
            assert_eq!(attachments(op, true, true, true), Attachments::Skip);
        }
        assert_eq!(attachments(EventOp::Put, false, true, false), Attachments::Columns);
        assert_eq!(attachments(EventOp::Put, false, false, true), Attachments::Skip);
        assert_eq!(attachments(EventOp::Delete, false, false, true), Attachments::DeleteUnits);
        assert_eq!(attachments(EventOp::Delete, false, true, false), Attachments::Skip);
        assert_eq!(slot(EventMask::Erase), Some(Slot::Erased));
        assert_eq!(slot(EventMask::Redact), Some(Slot::Tombstone));
        assert_eq!(operation(EventMask::Redact, EventOp::Put), Some(EventOp::Redacted));
        assert_eq!(operation(EventMask::Erase, EventOp::Put), None);
    }

    #[test]
    fn only_a_reader_of_every_row_hears_of_a_redaction() {
        assert_eq!((told(EventOp::Redacted, true), told(EventOp::Redacted, false)), (EventOp::Redacted, EventOp::Delete));
        for op in [EventOp::Put, EventOp::Delete, EventOp::Erase] {
            assert_eq!((told(op, true), told(op, false)), (op, op));
        }
    }
}
