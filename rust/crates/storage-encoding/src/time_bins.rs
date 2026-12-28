//! The bins of RANGE_BINS over a half-open range of instants, exact to the nanosecond.
//!
//! Verus area `time_bins` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::bin_start::bin_start;

#[cfg(verus_keep_ghost)]
verus! {

/// The instant `at` lies in the half-open range.
pub open spec fn within(at: int, from: int, to: int) -> bool { from <= at < to }

/// Past every count of nanoseconds that a 64-bit instant or duration states.
pub open spec fn instant(at: int) -> bool { -0x10_0000_0000_0000_0000_0000_0000 < at < 0x10_0000_0000_0000_0000_0000_0000 }

}

/// The start of the first bin and the number of bins. The first bin holds `lower`, the last one starts before `upper` and
/// ends at or after it, and every bin starts a whole number of widths from `origin`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        instant(lower as int), instant(upper as int), instant(width as int), instant(origin as int),
        lower < upper,
        1 <= width,
    ensures
        within(lower as int, out.0 as int, out.0 + width),
        (out.0 - origin) % (width as int) == 0,
        1 <= out.1 <= upper - out.0,
        out.0 + (out.1 - 1) * width < upper <= out.0 + out.1 * width,
))]
pub fn bins_over(lower: i128, upper: i128, width: i128, origin: i128) -> (i128, i128) {
    let first = bin_start(lower, origin, width);
    let whole = ((upper - 1 - first) as u128 / width as u128) as i128;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (apart, step, count) = (upper - 1 - first, width as int, whole as int);
        lemma_fundamental_div_mod(apart, step);
        lemma_mod_pos_bound(apart, step);
        assert((count + 1) * step == count * step + step) by (nonlinear_arith);
        assert(step * count == count * step) by (nonlinear_arith);
        assert(count <= count * step) by (nonlinear_arith) requires 0 <= count, 1 <= step;
    }
    (first, whole + 1)
}

/// The part of the range that one bin holds: the instants of the bin that the range holds too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        from < to, lower < upper,
        from < upper, lower < to,
    ensures
        out.0 < out.1,
        forall|at: int| #[trigger] within(at, out.0 as int, out.1 as int)
            <==> within(at, from as int, to as int) && within(at, lower as int, upper as int),
))]
pub fn covered(from: i128, to: i128, lower: i128, upper: i128) -> (i128, i128) {
    (if from < lower { lower } else { from }, if to < upper { to } else { upper })
}

#[test]
fn a_range_that_ends_inside_a_microsecond_has_its_last_bin() {
    // From 0 to 40.001 microseconds, in bins of 20 microseconds.
    assert_eq!(bins_over(0, 40_001, 20_000, 0), (0, 3));
    assert_eq!(covered(40_000, 60_000, 0, 40_001), (40_000, 40_001));
    assert_eq!(bins_over(0, 40_000, 20_000, 0), (0, 2));
    assert_eq!(bins_over(-1, 1, 20_000, 0), (-20_000, 2));
    assert_eq!(covered(-20_000, 0, -1, 1), (-1, 0));
}
