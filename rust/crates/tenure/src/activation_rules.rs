#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (inspected == cover),
))]
pub(crate) fn at_inspected_head(inspected: u64, cover: u64) -> bool {
    inspected == cover
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (authorized && source == base),
))]
pub(crate) fn can_publish(authorized: bool, source: u64, base: u64) -> bool {
    authorized && source == base
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (requested_at <= now && (now as int) - (requested_at as int) < (window as int)),
))]
pub(crate) fn fresh(requested_at: u128, now: u128, window: u128) -> bool {
    match now.checked_sub(requested_at) {
        Some(age) => age < window,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rho < 1_000_000
        && observed <= now
        && window as int * (1_000_000 + rho as int) <= u128::MAX
        && (now as int - observed as int) * (1_000_000 - rho as int) <= u128::MAX
        && window as int * (1_000_000 + rho as int) <=
            (now as int - observed as int) * (1_000_000 - rho as int)),
))]
pub(crate) fn drained(observed: u128, now: u128, window: u128, rho: u32) -> bool {
    let ppm = 1_000_000_u128;
    let rho = rho as u128;
    if rho >= ppm {
        return false;
    }
    let Some(elapsed) = now.checked_sub(observed) else {
        return false;
    };
    let Some(lower_elapsed) = elapsed.checked_mul(ppm - rho) else {
        return false;
    };
    let Some(upper_window) = window.checked_mul(ppm + rho) else {
        return false;
    };
    lower_elapsed >= upper_window
}
