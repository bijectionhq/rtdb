use crate::effect_kind::*;
use vstd::prelude::*;

verus! {

// Nothing changes a typed row unseen: its event owes the address, its ledger entry signs it, or the record is refused.
proof fn a_typed_change_is_signed_or_refused(kind: EffectKind, change: RowChange)
    requires change_of(kind) == Some(change),
    ensures
        owed(change, true, true) || kind is EraseVersions,
        unsigned(change, true) == (kind is Erase || kind is EraseIid),
{
}

// A delete at a place hides as little as one by id, and a suspended database refuses both.
proof fn a_placed_delete_is_a_row_write()
    ensures
        erasing(EffectKind::DeletePlaced) == erasing(EffectKind::Delete),
        !erasing(EffectKind::DeletePlaced),
        !passes_a_suspension(EffectKind::DeletePlaced),
        !passes_a_suspension(EffectKind::Delete),
{
}

// A suspended database records every erase, and nothing that writes a row for its own sake.
proof fn an_erase_passes_a_suspension(kind: EffectKind)
    ensures
        erasing(kind) ==> passes_a_suspension(kind),
        change_of(kind) == Some(RowChange::Slice) ==> !passes_a_suspension(kind),
{
}

// An erase names its rows or leaves them to other records, never both.
proof fn an_erase_names_its_rows_or_leaves_them(kind: EffectKind)
    requires erasing(kind),
    ensures unnamed(kind) != (change_of(kind) is Some),
{
}

} // verus!
