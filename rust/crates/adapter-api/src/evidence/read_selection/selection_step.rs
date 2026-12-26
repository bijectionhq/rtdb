//! A signed read identifies each selected table with one nonzero catalog OID.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) type Cut<'a> = (&'a [u8], Option<u64>, Option<i64>);

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: placed_selection = RTDB.Read.SelectionBinding.sameCut
pub(super) open spec fn same_cut_spec(
    held: Seq<u8>, asked: Seq<u8>, stored: Option<u64>, requested: Option<u64>,
    signed_time: Option<i64>, asked_time: Option<i64>,
) -> bool {
    held == asked && stored == requested && signed_time == asked_time
}
}

/// Reopening a selection preserves presence as well as value for both optional fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == same_cut_spec(held.0@, asked.0@, held.1, asked.1, held.2, asked.2),
        out <==> (held.0@ =~= asked.0@ && held.1 == asked.1 && held.2 == asked.2),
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
    #[cfg(verus_keep_ghost)]
    proof! { if held.0@ =~= asked.0@ { assert(held.0@ == asked.0@); } }
    position && time && held.0 == asked.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (signed == computed),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.sameDigest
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

/// A matching first window cannot vouch for other windows in the same scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> windows@.len() == 1,
    out matches Some(window) ==> *window == windows@[0],
))]
#[allow(clippy::indexing_slicing, reason = "The sole window is indexed only at length one.")]
pub(super) fn sole_window<T>(windows: &[T]) -> Option<&T> {
    if windows.len() == 1 { Some(&windows[0]) } else { None }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BindingFault {
    Malformed,
    ScanWindow,
}

/// Malformed binding data takes precedence over a mismatch with the strict scan certificate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(BindingFault::Malformed) <==> (!tables || !ordered || row_cells != 0),
    out is Ok <==> (tables && ordered && row_cells == 0 && (
        (exact is None && !certified) || (exact == Some(true) && certified && queries == 1)
    )),
    out == Err(BindingFault::ScanWindow) <==> (tables && ordered && row_cells == 0 && (
        (exact is None && certified) || (exact is Some && (exact != Some(true) || !certified || queries != 1))
    )),
))]
pub(super) fn admit_binding(
    tables: bool, ordered: bool, row_cells: usize, exact: Option<bool>, certified: bool, queries: usize,
) -> Result<(), BindingFault> {
    if !binds(tables, ordered, row_cells) { return Err(BindingFault::Malformed); }
    if !super::pool_step::scan_window(exact, certified, queries) { return Err(BindingFault::ScanWindow); }
    Ok(())
}

/// Once each OID has one name, equality of the two cardinalities excludes aliases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (distinct_names == distinct_oids),
))]
// lean-link: placed_selection = RTDB.Read.SelectionBinding.catalogSize
pub(super) fn one_oid_each(distinct_names: usize, distinct_oids: usize) -> bool {
    distinct_oids == distinct_names
}
