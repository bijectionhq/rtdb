//! A signed read identifies each selected table with one nonzero catalog OID.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) type Cut<'a> = (&'a [u8], Option<u64>, Option<i64>);

/// Reopening a selection preserves presence as well as value for both optional fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held.0@ =~= asked.0@ && held.1 == asked.1 && held.2 == asked.2),
))]
pub(super) fn same_cut(held: Cut<'_>, asked: Cut<'_>) -> bool {
    let position = match (held.1, asked.1) {
        (None, None) => true,
        (Some(left), Some(right)) => left == right,
        (None, Some(_)) | (Some(_), None) => false,
    };
    let time = match (held.2, asked.2) {
        (None, None) => true,
        (Some(left), Some(right)) => left == right,
        (None, Some(_)) | (Some(_), None) => false,
    };
    position && time && held.0 == asked.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (signed == computed),
))]
pub(super) fn attests(signed: [u8; 32], computed: [u8; 32]) -> bool {
    let same = signed == computed;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(signed =~= computed); } }
    same
}

/// Reusing an OID in another query is legal only for the same table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (oid > 0 && prior != Some(false)),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.catalogEntry
pub(super) fn oid_stands(oid: u32, prior: Option<bool>) -> bool {
    match prior {
        None | Some(true) => oid != 0,
        Some(false) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tables && ordered && row_cells == 0),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.queryShape
pub(super) fn binds(tables: bool, ordered: bool, row_cells: usize) -> bool {
    tables && ordered && row_cells == 0
}

/// Once each OID has one name, equality of the two cardinalities excludes aliases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (distinct_names == distinct_oids),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.catalogSize
pub(super) fn one_oid_each(distinct_names: usize, distinct_oids: usize) -> bool {
    distinct_oids == distinct_names
}
