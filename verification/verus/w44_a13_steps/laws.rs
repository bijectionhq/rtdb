//! A change of payload leaves the type alone, while a change of signedness or date unit is visible.

use crate::held::Held;
use crate::logical::ScalarType;
use crate::value_w44_step::{integer, integer_width, plain, scalar};
use vstd::prelude::*;

verus! {

proof fn signedness_survives_projection(bits: u8, left: i64, right: u64)
    requires integer_width(bits),
    ensures
        plain(Held::Signed { bits, value: left }),
        plain(Held::Unsigned { bits, value: right }),
        scalar(Held::Signed { bits, value: left }) == Some(integer(bits, true)),
        scalar(Held::Unsigned { bits, value: right }) == Some(integer(bits, false)),
        scalar(Held::Signed { bits, value: left }) != scalar(Held::Unsigned { bits, value: right }),
{
}

proof fn calendar_and_physical_types_agree(day: i32, millis: i64)
    ensures
        scalar(Held::Date { day: day as i64, millis: false }) == scalar(Held::DateDay(day)),
        scalar(Held::Date { day: day as i64, millis: true }) == scalar(Held::DateMilli(millis)),
        scalar(Held::DateDay(day)) != scalar(Held::DateMilli(millis)),
{
}

proof fn decimal_payload_does_not_set_precision(a: &[u8], b: &[u8], precision: i32, scale: i32, bits: u16)
    ensures
        scalar(Held::Decimal { coefficient: a, precision, scale, bits })
            == scalar(Held::Decimal { coefficient: b, precision, scale, bits }),
        scalar(Held::Decimal { coefficient: a, precision, scale, bits })
            == Some(ScalarType::Decimal { precision, scale, bit_width: bits }),
{
}

}
