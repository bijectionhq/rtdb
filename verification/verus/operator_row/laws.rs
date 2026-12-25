// What a plan and a page rely on.

use crate::{
    common_type::Number, coercion::Width, logical::ScalarType, operator_row::{agrees, column_of, kind_shown, planned},
    held::Shown, operator_type::Arithmetic, scalar_table::plain,
};
use vstd::prelude::*;

verus! {

pub open spec fn scalar_of(number: Number) -> ScalarType {
    match number {
        Number::Signed(Width::W8) => ScalarType::I8,
        Number::Signed(Width::W16) => ScalarType::I16,
        Number::Signed(Width::W32) => ScalarType::I32,
        Number::Signed(Width::W64) => ScalarType::I64,
        Number::Unsigned(Width::W8) => ScalarType::U8,
        Number::Unsigned(Width::W16) => ScalarType::U16,
        Number::Unsigned(Width::W32) => ScalarType::U32,
        Number::Unsigned(Width::W64) => ScalarType::U64,
        Number::Half => ScalarType::F16,
        Number::Real => ScalarType::F32,
        Number::Double => ScalarType::F64,
        Number::Decimal { precision, scale, bit_width } => ScalarType::Decimal { precision, scale, bit_width },
    }
}

/// OPERATOR-ROW-1. The column named for a type of numbers is the one that the table of columns gives that type.
proof fn a_column_of_numbers_has_their_type(number: Number)
    ensures
        column_of(number) is None <==> number is Decimal,
        column_of(number) matches Some(kind) ==> plain(kind, scalar_of(number)),
{
}

/// OPERATOR-ROW-2. A result that is no whole number has exactly the planned type.
proof fn only_an_integer_leaves_its_plan(op: Arithmetic, left: Shown, right: Shown, out: Shown)
    requires agrees(op, left, right, out), !(out is Signed),
    ensures planned(op, left, right) == kind_shown(out), kind_shown(out) is Some,
{
}

}
