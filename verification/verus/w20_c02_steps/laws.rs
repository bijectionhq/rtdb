//! Composition laws for the decisions used by the four production callers.

use crate::{decimal_step, units_step};
use vstd::prelude::*;

verus! {

spec fn any_closed<T>(units: Seq<T>, closed: spec_fn(T) -> bool) -> bool {
    exists|i: int| 0 <= i < units.len() && closed(#[trigger] units[i])
}

/// A page can name a closed attachment exactly when the catalog supplied it.
proof fn only_readable_units_can_close_a_page_row<T>(read: Option<Vec<T>>, closed: spec_fn(T) -> bool)
    ensures any_closed(units_step::evidence(read), closed) <==>
        (match read { Some(units) => any_closed(units@, closed), None => false }),
{
}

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
