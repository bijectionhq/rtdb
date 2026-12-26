// What a writer and a reader of a column rely on.

use crate::{logical::ScalarType, scalar_table::*};
use crate::decimal_patch::{native, wire};
use crate::{declared::comparison, family::{Family, reads_back}};
use vstd::prelude::*;

verus! {

/// M59. A claim survives its three-byte encoding and the signed view that SQL opens for unsigned storage.
fn opening_a_scalar_preserves_its_claim(scalar: &ScalarType) {
    let declared = comparison(scalar);
    if let Some(signed) = signed_type(scalar) {
        let execution = comparison(&signed);
        assert(declared == Some(Family::Integer));
        assert(execution == declared);
    }
    if let Some(claim) = declared {
        let bytes = claim.code();
        let decoded = Family::of_code(bytes);
        proof { reads_back(claim); }
        assert(decoded == Some(claim));
    }
}

/// Converting the wire parameters to native storage and patching them back loses no signed value.
fn decimal_parameters_round_trip(p: i32, s: i32, width: u16) {
    let (precision, scale) = native(p, s);
    let a = match precision { Some(value) => value, None => p };
    let b = match scale { Some(value) => value, None => s };
    match wire(p, s, width, (a, b, width as i32)) {
        Some((restore_p, restore_s)) => {
            let full_p = match restore_p { Some(value) => value, None => a };
            let full_s = match restore_s { Some(value) => value, None => b };
            assert(full_p == p && full_s == s);
            assert((precision is Some) == (restore_p is Some));
            assert((scale is Some) == (restore_s is Some));
        },
        None => { assert(false); },
    }
}

/// SCALAR-TABLE-1. A column has one type: two types that the same column denotes, with the same zone, precision and scale
/// beside it, are one.
proof fn a_column_has_one_type(column: Stored, a: ScalarType, b: ScalarType, zone: Option<String>, parameters: Option<(i32, i32)>)
    requires
        denotes(column, a), denotes(column, b),
        beside(a, zone, parameters), beside(b, zone, parameters),
    ensures a == b,
{
}

/// SCALAR-TABLE-2. A type has one column.
proof fn a_type_has_one_column(a: Stored, b: Stored, scalar: ScalarType)
    requires denotes(a, scalar), denotes(b, scalar),
    ensures a == b,
{
}

/// Reader selection follows the logical type even when a numeric column carries an extension.
fn list_selection_follows_the_declared_type(column: Stored, zone: Option<String>, parameters: Option<(i32, i32)>) -> (reads: bool)
    ensures reads == (exists|s: ScalarType| #[trigger] denotes(column, s) && beside(s, zone, parameters) && list_readable(s)),
{
    let ghost own = zone;
    let Some(scalar) = scalar_of(column, zone, parameters) else { return false; };
    let reads = list_reader(&scalar);
    proof {
        assert(denotes(column, scalar));
        assert forall|s: ScalarType| #[trigger] denotes(column, s) && beside(s, own, parameters) implies s == scalar by {
            a_column_has_one_type(column, s, scalar, own, parameters);
        }
        assert(reads == list_readable(opened(scalar)));
    }
    reads
}

/// SCALAR-TABLE-3. A type that was written into a column is read back from it.
fn a_written_type_is_read_back(scalar: ScalarType, zone: Option<String>, parameters: Option<(i32, i32)>) -> (out: bool)
    requires beside(scalar, zone, parameters),
    ensures out,
{
    let Some(column) = stored(&scalar) else { return true; };
    let ghost own = zone;
    let back = scalar_of(column, zone, parameters);
    proof { if back is Some { a_column_has_one_type(column, scalar, back->0, own, parameters); } }
    assert(back == Some(scalar));
    true
}

}
