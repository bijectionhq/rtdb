//! Markers and widening for erasure dependencies of a retained receipt.

#![allow(unexpected_cfgs)]

use super::dependency_step::Coverage;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
mod ext {
    use vstd::prelude::*;
    verus! {
    pub broadcast proof fn array32_eq_ext(a: &[u8; 32], b: &[u8; 32])
        ensures
            (#[trigger] <[u8; 32] as vstd::std_specs::cmp::PartialEqSpec<[u8; 32]>>::eq_spec(a, b))
                <==> (*a == *b),
    {
        if forall|i: int| 0 <= i < 32 ==> a@[i] == b@[i] {
            assert(*a =~= *b);
        }
    }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
broadcast use ext::array32_eq_ext;
}

#[derive(Clone, Copy)]
pub(super) enum Marker { Lineage, Unresolved, Withheld }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match marker { Marker::Lineage => 0u8, Marker::Unresolved => 3u8, Marker::Withheld => 4u8 },
))]
pub(super) fn marker_tag(marker: Marker) -> u8 {
    match marker { Marker::Lineage => 0, Marker::Unresolved => 3, Marker::Withheld => 4 }
}

/// Only a subject appends an IID to the table name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if subject { 1u8 } else { 2u8 }))]
pub(super) fn named_tag(subject: bool) -> u8 { if subject { 1 } else { 2 } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> *entry == *marker))]
pub(super) fn same_digest(entry: &[u8; 32], marker: &[u8; 32]) -> bool { *entry == *marker }

/// Withholding takes precedence even if two markers have the same digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if *entry == *withheld { Some(Marker::Withheld) }
           else if *entry == *unresolved { Some(Marker::Unresolved) }
           else if *entry == *lineage { Some(Marker::Lineage) }
           else { None },
))]
pub(super) fn identify(
    entry: &[u8; 32], withheld: &[u8; 32], unresolved: &[u8; 32], lineage: &[u8; 32],
) -> Option<Marker> {
    if same_digest(entry, withheld) { Some(Marker::Withheld) }
    else if same_digest(entry, unresolved) { Some(Marker::Unresolved) }
    else if same_digest(entry, lineage) { Some(Marker::Lineage) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> present != Some(true)))]
pub(super) fn insert_row(present: Option<bool>) -> bool { !matches!(present, Some(true)) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !present))]
pub(super) fn insert_table(present: bool) -> bool { !present }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (left || right)))]
pub(super) fn merge_scope(left: bool, right: bool) -> bool { left || right }

/// Saturation keeps a large batch above every representable listing bound below usize::MAX.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if before as int + rows as int <= usize::MAX {
        before as int + rows as int
    } else { usize::MAX as int },
))]
pub(super) fn count_rows(before: usize, rows: usize) -> usize { before.saturating_add(rows) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match coverage {
        Coverage::RowsOnly => None,
        Coverage::Lineage => Some(Marker::Lineage),
        Coverage::TablesAndUnresolved => Some(Marker::Unresolved),
    },
))]
pub(super) fn table_marker(coverage: &Coverage) -> Option<Marker> {
    match coverage {
        Coverage::RowsOnly => None,
        Coverage::Lineage => Some(Marker::Lineage),
        Coverage::TablesAndUnresolved => Some(Marker::Unresolved),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (*coverage is TablesAndUnresolved)))]
pub(super) fn names_tables(coverage: &Coverage) -> bool { matches!(coverage, Coverage::TablesAndUnresolved) }
