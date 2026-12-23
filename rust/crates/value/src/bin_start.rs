//! The start of the bin that holds an instant, where bins of one width run in both directions from an origin.
//!
//! Verus area `bin_start` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_multiples_basic, lemma_mod_pos_bound};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last instant at or before `source` that lies a whole number of strides from `origin`. A count of nanoseconds of
/// any 64-bit instant or duration is inside the bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(start =>
    requires
        -0x10_0000_0000_0000_0000_0000_0000 < source < 0x10_0000_0000_0000_0000_0000_0000,
        -0x10_0000_0000_0000_0000_0000_0000 < origin < 0x10_0000_0000_0000_0000_0000_0000,
        1 <= stride < 0x10_0000_0000_0000_0000_0000_0000,
    ensures
        start <= source < start + stride,
        (start - origin) % (stride as int) == 0,
))]
pub fn bin_start(source: i128, origin: i128, stride: i128) -> i128 {
    if source >= origin {
        let into = ((source - origin) as u128 % stride as u128) as i128;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (apart, step) = (source - origin, stride as int);
            lemma_fundamental_div_mod(apart, step);
            lemma_mod_pos_bound(apart, step);
            let count = apart / step;
            assert(source - into - origin == count * step) by (nonlinear_arith)
                requires apart == step * count + into, apart == source - origin;
            lemma_mod_multiples_basic(count, step);
        }
        return source - into;
    }
    let short = ((origin - source) as u128 % stride as u128) as i128;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (apart, step) = (origin - source, stride as int);
        lemma_fundamental_div_mod(apart, step);
        lemma_mod_pos_bound(apart, step);
        let count = apart / step;
        if short == 0 {
            assert(source - origin == (-count) * step) by (nonlinear_arith)
                requires apart == step * count + short, apart == origin - source, short == 0;
            lemma_mod_multiples_basic(-count, step);
        } else {
            assert(source - (step - short) - origin == (-count - 1) * step) by (nonlinear_arith)
                requires apart == step * count + short, apart == origin - source;
            lemma_mod_multiples_basic(-count - 1, step);
        }
    }
    if short == 0 { source } else { source - (stride - short) }
}

#[test]
fn a_bin_starts_at_or_before_its_instant_on_both_sides_of_the_origin() {
    for (source, origin, stride, start) in [
        (0, 0, 15, 0), (14, 0, 15, 0), (15, 0, 15, 15), (-1, 0, 15, -15), (-15, 0, 15, -15), (-16, 0, 15, -30),
        (3, 5, 10, -5), (5, 5, 10, 5), (7, 5, 1, 7),
        (i128::from(i64::MIN) * 1_000_000_000, 0, 1, i128::from(i64::MIN) * 1_000_000_000),
    ] {
        assert_eq!(bin_start(source, origin, stride), start, "{source} {origin} {stride}");
    }
}
