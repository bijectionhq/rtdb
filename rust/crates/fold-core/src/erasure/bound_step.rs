//! Which bounds of an erase fit in one another. All durations are in nanoseconds.
//!
//! Verus area `bound_fit`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `asked` lies from `least` through `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (least <= asked <= most)))]
pub(super) fn within(asked: u128, least: u128, most: u128) -> bool { least <= asked && asked <= most }

/// Whether a wait, a rewrite and a window fit in `legal`, one after the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (inflight + rewrite + window <= legal)))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves both differences in range.")]
pub(super) fn fits(inflight: u128, rewrite: u128, window: u128, legal: u128) -> bool {
    inflight <= legal && rewrite <= legal - inflight && window <= legal - inflight - rewrite
}

/// Whether a regime may state these bounds: they fit, and neither the window nor the throughput is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (window > 0 && throughput > 0 && inflight + rewrite + window <= legal),
))]
pub(super) fn admits_regime(inflight: u128, rewrite: u128, window: u128, legal: u128, throughput: u64) -> bool {
    window > 0 && throughput > 0 && fits(inflight, rewrite, window, legal)
}
