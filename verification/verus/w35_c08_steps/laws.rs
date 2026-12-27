//! Composition laws for the receipts of a cut, the settings of a statement and the rounding of a decimal.

use crate::{decimal_float_w35_step as rounding, historical_cut_w35_step as receipt, statement_settings_w35_step as settings};
use vstd::prelude::*;

verus! {

/// A frame answers for one version only.
proof fn one_frame_answers_for_one_version(one: u64, other: u64, version: u64)
    requires receipt::has_version(one, version), receipt::has_version(other, version),
    ensures one == other, one > 0,
{
}

/// A newly issued restore is also found by its position, and it is the first frame of its batch.
proof fn an_issued_restore_opens_its_segment(restore: bool, birth_batch: bool, index: u64, asked: u64, at: u64)
    requires receipt::issued(restore, receipt::alone(birth_batch, index), asked, at),
    ensures receipt::has_position(asked, at), birth_batch, index == 0,
{
}

/// A birth is no restore marker, so no request for an issued restore takes it.
proof fn a_birth_is_no_issued_restore(alone: bool, asked: u64, at: u64)
    ensures !receipt::issued(false, alone, asked, at),
{
}

/// Where the statement pins its clock, the clock that it would have observed changes nothing.
proof fn a_pinned_clock_ignores_the_fallback<T>(read: Option<T>, one: T, other: T, first: (T, bool), second: (T, bool))
    requires
        settings::pins(read, one, first),
        settings::pins(read, other, second),
        first.1,
    ensures first == second,
{
}

/// A statement that drops its token and one that names a token never look alike.
proof fn a_dropped_token_is_no_named_one<T>(text: Option<T>, named: T, dropped: Option<Option<T>>, kept: Option<Option<T>>)
    requires
        settings::asks(true, text, dropped),
        settings::asks(false, Some(named), kept),
    ensures dropped != kept, dropped is Some, kept is Some,
{
}

/// At the bounds that the scale and the coefficient have in binary64, a power of ten is only a divisor where the scale is
/// positive and the magnitude does not vanish, and only a factor where the product can be finite.
proof fn the_scale_bounds_the_power(zero: bool, scale: int, bits: int, out: rounding::Rounding)
    requires rounding::rounds(zero, scale < -308, scale <= 0, 3 * scale > bits + 1075, out),
    ensures
        out is Quotient ==> 0 < scale && 3 * scale <= bits + 1075,
        out is Whole ==> -308 <= scale <= 0,
{
}

/// The facts of a decimal leave one way to round it.
proof fn a_decimal_rounds_one_way(
    zero: bool, overflows: bool, whole: bool, underflows: bool, one: rounding::Rounding, other: rounding::Rounding,
)
    requires
        rounding::rounds(zero, overflows, whole, underflows, one),
        rounding::rounds(zero, overflows, whole, underflows, other),
    ensures one == other,
{
}

}
