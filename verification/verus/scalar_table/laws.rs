// What a writer and a reader of a column rely on.

use crate::{logical::ScalarType, scalar_table::*};
use vstd::prelude::*;

verus! {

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
