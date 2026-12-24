//! The tick that a time is cut off to, as an SQL cast to `TIMESTAMP(n)`, `TIME(n)` or `DURATION(n)` takes it.
//!
//! An instant goes to the last tick that is not after it, so no cast moves it past the end of a period that held it. A
//! duration goes toward zero. Verus area `cut_tick` checks the code and proves the laws of the contract.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_fundamental_div_mod_converse, lemma_mod_pos_bound};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a value between two ticks goes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Cut {
    /// To the tick before it.
    Before,
    /// To the tick nearer to zero.
    TowardZero,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The tick that `value` is cut off to.
pub open spec fn cut_of(value: int, tick: int, cut: Cut) -> int {
    if cut is TowardZero && value < 0 { -((-value) / tick * tick) } else { value / tick * tick }
}

} // verus!

/// `value` cut off to a multiple of `tick`, or none where that lies below the 64-bit range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires tick >= 1,
    ensures match out {
        Some(to) => to == cut_of(value as int, tick as int, cut),
        None => cut_of(value as int, tick as int, cut) < i64::MIN,
    },
))]
pub fn cut_tick(value: i64, tick: i64, cut: Cut) -> Option<i64> {
    if value >= 0 {
        let rest = (value as u64 % tick as u64) as i64;
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_fundamental_div_mod(value as int, tick as int);
            lemma_mod_pos_bound(value as int, tick as int);
            let count = value as int / tick as int;
            assert(count * tick == value - rest) by (nonlinear_arith) requires value == tick * count + rest;
        }
        return Some(value - rest);
    }
    // The size of the least value does not fit, so the size of the value above it is divided.
    let above = -(value + 1);
    let rest = (above as u64 % tick as u64) as i64;
    let short = tick - 1 - rest;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (size, step) = (-(value as int), tick as int);
        lemma_fundamental_div_mod(above as int, step);
        lemma_mod_pos_bound(above as int, step);
        let count = above as int / step;
        assert((-(count + 1)) * step == value - short) by (nonlinear_arith)
            requires above == step * count + rest, above == -(value + 1), short == step - 1 - rest;
        lemma_fundamental_div_mod_converse(value as int, step, -(count + 1), short as int);
        if short == 0 {
            assert((count + 1) * step == size) by (nonlinear_arith)
                requires above == step * count + rest, above == size - 1, rest == step - 1;
            lemma_fundamental_div_mod_converse(size, step, count + 1, 0);
        } else {
            assert(count * step == size - (rest + 1)) by (nonlinear_arith)
                requires above == step * count + rest, above == size - 1;
            lemma_fundamental_div_mod_converse(size, step, count, rest + 1);
        }
    }
    match cut {
        Cut::Before => value.checked_sub(short),
        Cut::TowardZero if short == 0 => Some(value),
        Cut::TowardZero => Some(value + rest + 1),
    }
}

#[test]
fn a_time_is_cut_off_to_its_tick() {
    for (value, tick, before, toward_zero) in [
        (1_234_567, 1_000, Some(1_234_000), 1_234_000), (-1, 1_000, Some(-1_000), 0), (-1_000, 1_000, Some(-1_000), -1_000),
        (-1_001, 1_000, Some(-2_000), -1_000), (0, 1_000, Some(0), 0), (-7, 1, Some(-7), -7), (i64::MAX, 1, Some(i64::MAX), i64::MAX),
        (i64::MIN, 1, Some(i64::MIN), i64::MIN), (i64::MIN, 1_000, None, i64::MIN + 808), (i64::MAX, 1_000, Some(i64::MAX - 807), i64::MAX - 807),
    ] {
        assert_eq!(cut_tick(value, tick, Cut::Before), before, "{value}");
        assert_eq!(cut_tick(value, tick, Cut::TowardZero), Some(toward_zero), "{value}");
    }
}
