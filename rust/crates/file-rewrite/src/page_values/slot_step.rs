//! Which slot a page patch leaves in place of one version.
//!
//! A slot has nothing of the document. A version that an erase names and that has nothing left to remove stays as it is, so a page
//! where that holds for every named version is not patched again. Verus area `page_slots`.
#![allow(unexpected_cfgs)]

use rtdb_fold_core::erasure::Slot;
use rtdb_value::time::EventOp;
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

#[cfg(test)]
mod tests {
    use super::*;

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
