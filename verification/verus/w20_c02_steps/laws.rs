//! Composition laws for the decisions used by the four production callers.

use vstd::prelude::*;

verus! {





/// The first byte of the filled number has the sign that its first digit had.
proof fn a_filled_coefficient_keeps_its_sign(held: Seq<u8>, start: int)
    requires held.len() == 32, 0 <= start <= 32,
    ensures decimal_step::filled(held, start, 0) >= 128 <==> decimal_step::sign_byte(held, start) >= 128,
{
}

/// No digit changes where the bytes before it are filled.
proof fn a_filled_coefficient_keeps_its_digits(held: Seq<u8>, start: int, at: int)
    requires held.len() == 32, 0 <= start <= at < 32,
    ensures decimal_step::filled(held, start, at) == held[at],
{
}

}
