//! Equal cells of one kind are equal keys.

use crate::binding::{agrees, physical};
use crate::column_type::ColumnKind;
use crate::key_kind::{keyed, of_type};
use crate::{WindowKeyLayout, layout_step::arrow_step, projection_step::layout_step};
use crate::rtdb_value::logical::ScalarType;
use crate::scalar_table::{as_read, plain};
use vstd::prelude::*;

verus! {

/// A declared scalar accepted for a physical column has the same reading, including the tick unit.
fn bound_reading(column: ColumnKind, declared: &ScalarType, Ghost(stored): Ghost<ScalarType>) -> (out: bool)
    requires plain(column, stored),
    ensures
        out <==> keyed(stored) is Some && keyed(stored) == keyed(*declared),
        out ==> as_read(stored) == as_read(*declared),
{
    match physical(column) {
        Some(Some(kind)) => {
            let accept = agrees(kind, of_type(declared));
            proof { if accept { one_kind_is_one_type(stored, *declared); } }
            accept
        },
        _ => false,
    }
}

/// For a plain scalar column, planning and execution agree on both eligibility and the exact window layout.
fn window_layout_agrees(column: ColumnKind, scalar: &ScalarType)
    -> (out: (Option<WindowKeyLayout>, Option<WindowKeyLayout>))
    requires plain(column, *scalar),
    ensures out.0 == out.1,
{
    (layout_step(scalar), arrow_step(column))
}

/// KEY-KIND-1. Two types of one kind are one type, but for the name of a time zone. An instant is the same in each zone.
pub proof fn one_kind_is_one_type(a: ScalarType, b: ScalarType)
    requires keyed(a) is Some, keyed(a) == keyed(b),
    ensures as_read(a) == as_read(b),
{
}

/// A sort cannot compare two scalar layouts as one kind unless their physical reads agree.
proof fn one_sort_kind_is_one_read(a: ScalarType, b: ScalarType)
    requires crate::sort_kind::sortable(a) is Some, crate::sort_kind::sortable(a) == crate::sort_kind::sortable(b),
    ensures as_read(a) == as_read(b),
{
    if keyed(a) is Some {
        one_kind_is_one_type(a, b);
    }
}

} // verus!
