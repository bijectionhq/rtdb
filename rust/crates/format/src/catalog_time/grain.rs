//! A time as a multiple of a grain, or as an end of time.
//!
//! A bound that is widened outward stays a bound, so nothing that it covered is pruned. Two times between the same two
//! multiples widen to the same one, so the bound does not tell which of them it was. A grain that is not positive has no
//! multiples, and every time widens to an end of time. `verification/verus/catalog_grain` mounts this file.

#![allow(unexpected_cfgs)]

use crate::time_bounds::{Extremes, RowTimes};

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_multiples_basic}, prelude::*};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn coarse(micros: int, grain: int) -> bool {
    micros == i64::MIN || micros == i64::MAX || (grain > 0 && micros % grain == 0)
}

/// The greatest coarse time that is not after `micros`.
pub open spec fn is_floor(out: i64, micros: i64, grain: i64) -> bool {
    &&& out <= micros
    &&& coarse(out as int, grain as int)
    &&& forall|other: i64| #[trigger] coarse(other as int, grain as int) && other <= micros ==> other <= out
}

/// The least coarse time that is not before `micros`.
pub open spec fn is_ceil(out: i64, micros: i64, grain: i64) -> bool {
    &&& micros <= out
    &&& coarse(out as int, grain as int)
    &&& forall|other: i64| #[trigger] coarse(other as int, grain as int) && micros <= other ==> out <= other
}

pub open spec fn at_grain(bound: Option<i64>, grain: i64) -> bool {
    bound matches Some(t) ==> coarse(t as int, grain as int)
}

pub open spec fn widened(out: Extremes, input: Extremes, grain: i64) -> bool {
    &&& out.least is None <==> input.least is None
    &&& out.most is None <==> input.most is None
    &&& input.least matches Some(low) ==> (out.least matches Some(t) && is_floor(t, low, grain))
    &&& input.most matches Some(high) ==> (out.most matches Some(t) && is_ceil(t, high, grain))
}

pub open spec fn coarse_valid_times(times: RowTimes, grain: i64) -> bool {
    &&& at_grain(times.valid_from.least, grain)
    &&& at_grain(times.valid_from.most, grain)
    &&& at_grain(times.valid_to.least, grain)
    &&& at_grain(times.valid_to.most, grain)
}

/// The multiples on both sides of `micros`.
proof fn between_multiples(micros: int, grain: int)
    requires grain > 0,
    ensures
        0 <= micros % grain < grain,
        (micros - micros % grain) % grain == 0,
        (micros - micros % grain + grain) % grain == 0,
{
    let whole = micros / grain;
    lemma_fundamental_div_mod(micros, grain);
    lemma_mod_multiples_basic(whole, grain);
    lemma_mod_multiples_basic(whole + 1, grain);
    vstd::arithmetic::div_mod::lemma_mod_bound(micros, grain);
    assert(whole * grain == micros - micros % grain && (whole + 1) * grain == micros - micros % grain + grain) by (nonlinear_arith)
        requires micros == grain * whole + micros % grain;
}

/// No multiple lies between two neighbouring ones.
proof fn no_multiple_between(micros: int, grain: int, other: int)
    requires grain > 0, other % grain == 0,
    ensures other <= micros - micros % grain || other >= micros - micros % grain + grain,
{
    let (whole, count) = (micros / grain, other / grain);
    lemma_fundamental_div_mod(micros, grain);
    lemma_fundamental_div_mod(other, grain);
    if count <= whole {
        assert(grain * count <= grain * whole) by (nonlinear_arith) requires count <= whole, grain > 0;
    } else {
        assert(grain * count >= grain * whole + grain) by (nonlinear_arith) requires count >= whole + 1, grain > 0;
    }
}

}

/// Whether `micros` is a multiple of `grain` or an end of time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == coarse(micros as int, grain as int)))]
pub fn is_coarse(micros: i64, grain: i64) -> bool {
    if micros == i64::MIN || micros == i64::MAX { return true; }
    if grain <= 0 { return false; }
    match micros.checked_rem_euclid(grain) { Some(past) => past == 0, None => false }
}

/// The greatest multiple of `grain` that is not after `micros`, or `i64::MIN` where there is none. An end of time stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_floor(out, micros, grain)))]
pub fn floor(micros: i64, grain: i64) -> i64 {
    if is_coarse(micros, grain) { return micros; }
    if grain <= 0 { return i64::MIN; }
    #[cfg(verus_keep_ghost)]
    proof! {
        between_multiples(micros as int, grain as int);
        assert forall|other: i64| #[trigger] coarse(other as int, grain as int) && other <= micros && other != i64::MIN implies
            other <= micros - micros as int % grain as int by {
            no_multiple_between(micros as int, grain as int, other as int);
        }
    }
    let past = match micros.checked_rem_euclid(grain) { Some(past) => past, None => return i64::MIN };
    match micros.checked_sub(past) { Some(at) => at, None => i64::MIN }
}

/// The least multiple of `grain` that is not before `micros`, or `i64::MAX` where there is none. An end of time stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_ceil(out, micros, grain)))]
pub fn ceil(micros: i64, grain: i64) -> i64 {
    if is_coarse(micros, grain) { return micros; }
    if grain <= 0 { return i64::MAX; }
    #[cfg(verus_keep_ghost)]
    proof! {
        between_multiples(micros as int, grain as int);
        assert forall|other: i64| #[trigger] coarse(other as int, grain as int) && micros <= other && other != i64::MAX implies
            other >= micros - micros as int % grain as int + grain by {
            no_multiple_between(micros as int, grain as int, other as int);
        }
    }
    let past = match micros.checked_rem_euclid(grain) { Some(past) => past, None => return i64::MAX };
    match micros.checked_add(grain - past) { Some(at) => at, None => i64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    widened(out, input, grain),
    at_grain(out.least, grain), at_grain(out.most, grain),
    forall|time: i64| #[trigger] input.encloses(time) ==> out.encloses(time),
))]
fn widen(input: Extremes, grain: i64) -> Extremes {
    let least = match input.least { Some(low) => Some(floor(low, grain)), None => None };
    let most = match input.most { Some(high) => Some(ceil(high, grain)), None => None };
    Extremes { least, most }
}

/// Widen only the two writer-supplied axes. System times belong to the log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    widened(out.valid_from, times.valid_from, grain),
    widened(out.valid_to, times.valid_to, grain),
    out.system_from == times.system_from,
    coarse_valid_times(out, grain),
    forall|t: i64| #[trigger] times.valid_from.encloses(t) ==> out.valid_from.encloses(t),
    forall|t: i64| #[trigger] times.valid_to.encloses(t) ==> out.valid_to.encloses(t),
))]
pub(super) fn coarsen(times: RowTimes, grain: i64) -> RowTimes {
    RowTimes {
        valid_from: widen(times.valid_from, grain),
        valid_to: widen(times.valid_to, grain),
        system_from: times.system_from,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_grain(bound, grain)))]
fn bound_is_coarse(bound: Option<i64>, grain: i64) -> bool {
    match bound { Some(t) => is_coarse(t, grain), None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == coarse_valid_times(times, grain)))]
pub(super) fn all_coarse(times: RowTimes, grain: i64) -> bool {
    bound_is_coarse(times.valid_from.least, grain) && bound_is_coarse(times.valid_from.most, grain)
        && bound_is_coarse(times.valid_to.least, grain) && bound_is_coarse(times.valid_to.most, grain)
}
