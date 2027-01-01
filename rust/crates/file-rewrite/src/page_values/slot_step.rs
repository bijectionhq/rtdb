//! Which slot a page patch leaves in place of one version.
//!
//! A slot has nothing of the document. A version that an erase names and that has nothing left to remove stays as it is, so a page
//! where that holds for every named version is not patched again. Verus area `page_slots`.
#![allow(unexpected_cfgs)]

use rtdb_fold_core::erasure::Slot;
use rtdb_storage_encoding::time::EventOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `named` is the slot that the erase gives the version, if it names it. `evidence` says that the version still stores whom it was
/// written or deleted by. An erase marker never does: it is written without.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some ==> out == named,
        out is None <==> named is None || op is Erase || (op is Delete && !evidence && named->Some_0 is Tombstone),
))]
pub(crate) fn slot_for(op: EventOp, named: Option<Slot>, evidence: bool) -> Option<Slot> {
    let bare = match (op, &named) {
        (EventOp::Erase, _) => true,
        // A delete is a tombstone already. Only the evidence it still stores is left to remove.
        (EventOp::Delete, Some(Slot::Tombstone)) => !evidence,
        _ => false,
    };
    if bare { None } else { named }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if hidden { Some(Slot::Erased) } else { None },
))]
pub(super) fn erase_slot(hidden: bool) -> Option<Slot> {
    if hidden { Some(Slot::Erased) } else { None }
}

/// Both slots clear identifying data. Only an erase replaces the valid-time interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 <==> kind is Some, out.1 <==> kind == Some(Slot::Erased),
))]
pub(super) fn slot_masks(kind: Option<Slot>) -> (bool, bool) {
    match kind {
        None => (false, false),
        Some(Slot::Tombstone) => (true, false),
        Some(Slot::Erased) => (true, true),
    }
}

/// A page without tombstones can be patched even when its schema has no delete leg.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the row index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|i: int| 0 <= i < slots@.len() && (#[trigger] slots@[i]) == Some(Slot::Tombstone),
))]
pub(super) fn needs_delete_leg(slots: &[Option<Slot>]) -> bool {
    let mut row = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= slots@.len(),
            forall|i: int| 0 <= i < row ==> (#[trigger] slots@[i]) != Some(Slot::Tombstone),
        decreases slots@.len() - row,
    ))]
    while row < slots.len() {
        if let Some(Slot::Tombstone) = slots[row] { return true; }
        row += 1;
    }
    false
}

/// Only a tombstone needs a delete leg. An unslotted row keeps its original leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires kind is None ==> call_requires(original, ()),
    ensures
        kind is None ==> out is Some && call_ensures(original, (), out->Some_0),
        kind == Some(Slot::Erased) ==> out == Some(erase),
        kind == Some(Slot::Tombstone) ==> out == delete,
))]
pub(super) fn operation_leg<F: FnOnce() -> i8>(kind: Option<Slot>, erase: i8, delete: Option<i8>, original: F) -> Option<i8> {
    match kind {
        None => Some(original()),
        Some(Slot::Erased) => Some(erase),
        Some(Slot::Tombstone) => delete,
    }
}

/// A null leg needs only a count. Its placeholder never reads the old payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires kind is None ==> call_requires(original, ()),
    ensures
        kind is None ==> call_ensures(original, (), out),
        kind is Some ==> out == Ok::<u32, E>(0),
))]
pub(super) fn operation_offset<E, F: FnOnce() -> Result<u32, E>>(kind: Option<Slot>, original: F) -> Result<u32, E> {
    match kind {
        None => original(),
        Some(_) => Ok(0),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(super) fn rewrite_required(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (field matches Some((_, true))),
        field matches Some((id, true)) ==> out == Some(id),
))]
pub(super) fn payload_free_leg(field: Option<(i8, bool)>) -> Option<i8> {
    match field {
        Some((id, true)) => Some(id),
        Some((_, false)) | None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_page_with_a_tombstone_needs_a_delete_leg() {
        assert!(!needs_delete_leg(&[]));
        assert!(!needs_delete_leg(&[None, Some(Slot::Erased)]));
        assert!(needs_delete_leg(&[None, Some(Slot::Erased), Some(Slot::Tombstone)]));
        assert!(needs_delete_leg(&[Some(Slot::Tombstone), None]));
    }

    #[test]
    fn only_retained_operations_read_their_stored_leg_and_offset() {
        assert_eq!(operation_leg(None, 4, Some(7), || 2), Some(2));
        assert_eq!(operation_offset(None, || Ok::<_, ()>(19)), Ok(19));
        assert_eq!(operation_offset(None, || Err(11)), Err(11));
        assert_eq!(operation_leg(Some(Slot::Erased), 4, None, || panic!()), Some(4));
        assert_eq!(operation_leg(Some(Slot::Tombstone), 4, Some(7), || panic!()), Some(7));
        assert_eq!(operation_leg(Some(Slot::Tombstone), 4, None, || panic!()), None);
        assert_eq!(operation_offset::<(), _>(Some(Slot::Erased), || panic!()), Ok(0));
        assert_eq!(operation_offset::<(), _>(Some(Slot::Tombstone), || panic!()), Ok(0));
    }

    #[test]
    fn a_version_with_nothing_left_to_remove_stays() {
        for named in [None, Some(Slot::Erased), Some(Slot::Tombstone)] {
            for evidence in [false, true] {
                assert_eq!(slot_for(EventOp::Erase, named, evidence), None);
                for op in [EventOp::Put, EventOp::Redacted] { assert_eq!(slot_for(op, named, evidence), named); }
            }
            assert_eq!(slot_for(EventOp::Delete, named, true), named);
        }
        assert_eq!(slot_for(EventOp::Delete, Some(Slot::Tombstone), false), None);
        assert_eq!(slot_for(EventOp::Delete, Some(Slot::Erased), false), Some(Slot::Erased));
    }
}
