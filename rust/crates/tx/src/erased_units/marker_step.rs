//! Which table holds the erased-unit markers, and which units a decoded cell names.
//!
//! `verification/verus/w26_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `xt`.
pub(super) open spec fn names_reserved(schema: Seq<u8>) -> bool { schema =~= seq![120u8, 116u8] }

/// `erased_units`.
pub(super) open spec fn names_erased_units(table: Seq<u8>) -> bool {
    table =~= seq![101u8, 114u8, 97u8, 115u8, 101u8, 100u8, 95u8, 117u8, 110u8, 105u8, 116u8, 115u8]
}

/// The table of the markers.
pub(super) open spec fn names_markers(schema: Seq<u8>, table: Seq<u8>) -> bool {
    names_reserved(schema) && names_erased_units(table)
}

/// The units that a decoded cell names. A cell of another form names none.
pub(super) open spec fn named<T>(read: Option<Vec<T>>) -> Seq<T> {
    match read { Some(units) => units@, None => Seq::empty() }
}

}

/// Whether a schema is the reserved one, which no transaction writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_reserved(schema@)))]
pub(super) fn is_reserved_schema(schema: &[u8]) -> bool {
    schema.len() == 2 && schema[0] == 120 && schema[1] == 116
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_erased_units(table@)))]
pub(super) fn is_marker_name(table: &[u8]) -> bool {
    table.len() == 12 && table[0] == 101 && table[1] == 114 && table[2] == 97 && table[3] == 115 && table[4] == 101
        && table[5] == 100 && table[6] == 95 && table[7] == 117 && table[8] == 110 && table[9] == 105 && table[10] == 116
        && table[11] == 115
}

/// Whether a table holds the markers. A table of that name in another schema does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_markers(schema@, table@)))]
pub(super) fn is_marker(schema: &[u8], table: &[u8]) -> bool {
    is_reserved_schema(schema) && is_marker_name(table)
}

/// The units that a decoded cell names. An answer of none does not say that the row has no unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == named(read)))]
pub(super) fn listed_units<T>(read: Option<Vec<T>>) -> Vec<T> {
    match read {
        Some(units) => units,
        None => Vec::new(),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_bytes_are_those_of_the_marker_table_alone() {
        assert!(is_marker(b"xt", b"erased_units"));
        for (schema, table) in [("public", "erased_units"), ("xt", "erased_unit"), ("xt", "erased_unitz"), ("xt", ""), ("", "erased_units")] {
            assert!(!is_marker(schema.as_bytes(), table.as_bytes()), "{schema}.{table}");
        }
        assert_eq!(listed_units(Some(vec![2, 1, 2])), [2, 1, 2]);
        assert!(listed_units::<u8>(None).is_empty());
    }
}
