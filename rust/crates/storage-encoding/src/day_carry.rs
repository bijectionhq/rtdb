//! The days and the rest of a day that an interval becomes in a qualifier which starts at DAY.
//!
//! The nanoseconds are cut to the last field, toward zero, and their full days go to the days. A negative interval becomes
//! the negative of what its size becomes. Verus area `interval_cut` checks the code and proves these laws.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::cut_tick::cut_of;
#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::cut_tick::{Cut, cut_tick};

/// The nanoseconds of a day.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const DAY: i64 = 86_400_000_000_000;

#[cfg(verus_keep_ghost)]
verus! {

/// The full days in `nanos`, toward zero.
pub open spec fn full_days(nanos: int) -> int { if nanos < 0 { -((-nanos) / (DAY as int)) } else { nanos / (DAY as int) } }

/// `days` with the full days of `nanos`, and what is left of `nanos`.
pub open spec fn carry(days: int, nanos: int) -> (int, int) { (days + full_days(nanos), nanos - full_days(nanos) * DAY) }

/// A cut toward zero stays between the value and zero.
proof fn a_cut_toward_zero_is_no_larger(nanos: int, tick: int)
    requires tick >= 1,
    ensures
        nanos < 0 ==> cut_of(nanos, tick, Cut::TowardZero) >= nanos,
        nanos >= 0 ==> cut_of(nanos, tick, Cut::TowardZero) >= 0,
{
    if nanos < 0 {
        let size = -nanos;
        lemma_fundamental_div_mod(size, tick);
        lemma_mod_pos_bound(size, tick);
        assert(size / tick * tick <= size) by (nonlinear_arith) requires size == tick * (size / tick) + size % tick, size % tick >= 0;
    } else {
        assert(nanos / tick >= 0) by (nonlinear_arith) requires nanos >= 0, tick >= 1;
        assert(nanos / tick * tick >= 0) by (nonlinear_arith) requires nanos / tick >= 0, tick >= 1;
    }
}

}

/// `days` and `nanos` cut toward zero to a multiple of `tick`, with full days carried over, or none where the days leave
/// the 32-bit range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires tick >= 1,
    ensures ({
        let whole = carry(days as int, cut_of(nanos as int, tick as int, Cut::TowardZero));
        match out {
            Some(held) => held.0 == whole.0 && held.1 == whole.1,
            None => !(i32::MIN <= whole.0 <= i32::MAX),
        }
    }),
))]
pub fn carried(days: i32, nanos: i64, tick: i64) -> Option<(i32, i64)> {
    #[cfg(verus_keep_ghost)]
    proof! { a_cut_toward_zero_is_no_larger(nanos as int, tick as int); }
    let cut = match cut_tick(nanos, tick, Cut::TowardZero) {
        Some(cut) => cut,
        None => return None,
    };
    // The size of the least value does not fit an i64.
    let size = if cut < 0 { -(cut + 1) as u64 + 1 } else { cut as u64 };
    let count = (size / 86_400_000_000_000) as i64;
    let full = if cut < 0 { -count } else { count };
    let all = days as i64 + full;
    if all < i32::MIN as i64 || all > i32::MAX as i64 { return None; }
    Some((all as i32, cut - full * DAY))
}

#[test]
fn full_days_go_to_the_days_and_a_sign_changes_nothing_else() {
    const HOUR: i64 = DAY / 24;
    for (days, nanos, tick, expected) in [
        (1, 30 * HOUR, HOUR, Some((2, 6 * HOUR))), (0, 24 * HOUR, HOUR, Some((1, 0))), (0, 24 * HOUR - 1, 1, Some((0, 24 * HOUR - 1))),
        (0, 24 * HOUR - 1, HOUR, Some((0, 23 * HOUR))), (0, 49 * HOUR + 1, DAY, Some((2, 0))), (3, 0, 1, Some((3, 0))),
        (i32::MAX, 48 * HOUR, 1, None), (i32::MAX, 23 * HOUR, 1, Some((i32::MAX, 23 * HOUR))),
    ] {
        assert_eq!(carried(days, nanos, tick), expected, "{days} {nanos}");
        assert_eq!(carried(-days, -nanos, tick), expected.map(|(days, nanos)| (-days, -nanos)), "-{days} -{nanos}");
    }
    assert_eq!(carried(0, i64::MIN, 1), Some((-106_751, i64::MIN + 106_751 * DAY)));
}
