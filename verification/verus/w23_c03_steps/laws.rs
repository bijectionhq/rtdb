//! Composition laws for the decisions used by the production callers.

use crate::{
    carry_step as carry, edn_step as edn, points_step as points, rollover_step as rollover, vector_step as vector,
};
use vstd::prelude::*;

verus! {

/// Four hexadecimal digits write one code unit, so reading them never runs out of bits.
proof fn four_digits_write_a_code_unit(one: int, two: int, three: int, four: int)
    requires 0 <= one < 16, 0 <= two < 16, 0 <= three < 16, 0 <= four < 16,
    ensures
        0 <= edn::with_digit(edn::with_digit(edn::with_digit(edn::with_digit(0, true, one), true, two), true, three), true, four)
            <= 0xffff,
{
}

/// Three octal digits fit one byte exactly if the first is at most 3.
proof fn three_octal_digits_fit_a_byte(one: int, two: int, three: int)
    requires 0 <= one < 8, 0 <= two < 8, 0 <= three < 8,
    ensures edn::with_digit(edn::with_digit(one, false, two), false, three) <= 0xff <==> one <= 3,
{
}

/// White space and a comma are no reader macros, so what separates two forms opens none.
proof fn a_comma_opens_no_form()
    ensures edn::is_separator(',', false), !edn::is_reader_macro(','),
{
}

/// One more zero behind the point raises the scale by one and is cut off again, so `1.0M` and `1.00M` have one power.
proof fn a_zero_behind_the_point_keeps_the_power(scale: int, zeroes: int)
    ensures edn::power_of(scale + 1, zeroes + 1) == edn::power_of(scale, zeroes),
{
}

/// A value that CloudWatch took is one that it takes unchanged.
proof fn a_clamped_value_stays(bits: u64, lowest: u64, highest: u64)
    requires 0 < lowest <= highest < points::SIGN,
    ensures ({
        let once = points::with_sign_of(bits, points::brought(points::size_of(bits), lowest, highest));
        points::with_sign_of(once, points::brought(points::size_of(once), lowest, highest)) == once
    }),
{
}

/// No value is sent as infinite, and a negative one stays negative or becomes zero.
proof fn a_clamped_value_is_finite_and_keeps_its_sign(bits: u64, lowest: u64, highest: u64)
    requires 0 < lowest <= highest < points::INFINITY,
    ensures ({
        let sent = points::with_sign_of(bits, points::brought(points::size_of(bits), lowest, highest));
        points::size_of(sent) < points::INFINITY && (sent != 0 ==> (sent >= points::SIGN <==> bits >= points::SIGN))
    }),
{
}

/// A recall that an index takes is a finite number without a sign.
proof fn a_recall_is_finite(bits: u64)
    requires 0 < bits <= vector::ONE,
    ensures points::size_of(bits) == bits, bits < points::INFINITY,
{
}

/// Every bound of a claim fits its byte.
proof fn a_row_bound_fits_its_byte(rows: usize)
    requires rows <= vector::MAX_BOUND,
    ensures (rows as u8) as int == rows as int,
{
}

/// Two observations leave the same highest total in either order.
proof fn observations_come_in_any_order(observed: u64, one: u64, other: u64)
    ensures
        rollover::larger(rollover::larger(observed, one), other) == rollover::larger(rollover::larger(observed, other), one),
{
}

/// A count is shown or goes on. Only a meter that does not keep drops one, and only in a step that no poll closed in time.
proof fn a_count_is_dropped_by_a_late_poll_alone<T>(carries: bool, keeps: bool, counted: T, empty: T)
    requires counted != empty,
    ensures
        (carry::shown_after(carries, counted, empty) == empty && carry::held_after(carries, keeps, counted, empty) == empty)
            <==> !carries && !keeps,
{
}

}
