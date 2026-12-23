use crate::{advance_step::{Entry, advances_catalog, advances_domain, advances_erasure}, effect_kind::*};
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

// An effect that no epoch hears of changes no row, stages no erase and fixes no placement.
proof fn an_unheard_effect_changes_no_row(kind: EffectKind, marks: bool, keyed: bool)
    requires entry_of(kind, marks, keyed) is Keeps,
    ensures change_of(kind) is None, !erasing(kind), !(kind is Place),
{
}

// An effect stages a row where it changes one by an event, and a group count stages its own.
proof fn a_staged_row_is_a_change_or_a_count(kind: EffectKind)
    ensures stages(kind) == (kind is CountGroup || (change_of(kind) is Some && has_event(change_of(kind)->0))),
{
}

// A row that an effect changes is told to the whole domain of its table, or to erasure where the put closes a unit.
proof fn a_changed_row_is_told(kind: EffectKind, marks: bool, keyed: bool)
    requires change_of(kind) is Some,
    ensures ({
        let entry = entry_of(kind, marks, keyed);
        advances_domain(entry, false, false, false) || (kind is Put && marks && advances_erasure(entry, false))
    }),
{
}

// Whatever an effect changes beside rows is told: a closure or an erased version to erasure, a placement to the catalog.
proof fn a_ledger_change_is_told(kind: EffectKind, marks: bool, keyed: bool)
    ensures ({
        let (part, entry) = (ledger_of(kind, marks), entry_of(kind, marks, keyed));
        &&& (part is Closes || part is Versions) ==> advances_erasure(entry, false)
        &&& part is Places ==> advances_catalog(entry)
        &&& erasing(kind) ==> !(part is Keeps) || change_of(kind) == Some(RowChange::Row)
    }),
{
}

// Rows that an erase ends without a name are told to erasure, and a placement to the catalog.
proof fn an_unnamed_end_is_told(kind: EffectKind, marks: bool, keyed: bool)
    ensures
        erasing(kind) ==> advances_erasure(entry_of(kind, marks, keyed), false),
        kind is Place ==> advances_catalog(entry_of(kind, marks, keyed)),
{
}

} // verus!
