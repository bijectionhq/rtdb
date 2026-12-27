//! Field errors preserve field identity across changes of wire type.

use crate::proto_field_w44_step::number_of;
use vstd::prelude::*;

verus! {

proof fn changing_wire_type(first: u8, second: u8, field: int)
    requires
        0 <= first as int - 8 * field < 8,
        0 <= second as int - 8 * field < 8,
    ensures
        number_of(first) == field,
        number_of(second) == number_of(first),
{
}

proof fn advancing_one_field(first: u8, next: u8)
    requires next as int == first as int + 8,
    ensures number_of(next) == number_of(first) + 1,
{
}

}
