// What the joined decimal type holds (`rtdb_value::logical::ScalarType::promote`).
use crate::decimal_join::joined;
use vstd::prelude::*;

verus! {

/// The joined type has at least the integer digits and the fraction digits of both, so it holds each of their values.
pub fn the_joined_type_holds_both(left: (i32, i32), right: (i32, i32)) -> (out: Option<(i32, i32)>)
    ensures
        out matches Some((precision, scale)) ==> {
            &&& scale >= left.1 && scale >= right.1
            &&& precision - scale >= left.0 - left.1 && precision - scale >= right.0 - right.1
        },
{
    joined(left, right)
}

}
