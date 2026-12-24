//! The units that ticks count in, and the microsecond that holds a tick.
//!
//! `verification/verus/timestamp_floor` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum TimeUnit { Second, Millisecond, Microsecond, Nanosecond }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn units(unit: TimeUnit) -> int {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// `micros` is the last microsecond that is not after `ticks`.
pub open spec fn holds_tick(unit: TimeUnit, ticks: int, micros: int) -> bool {
    micros * units(unit) <= ticks * 1_000_000 < (micros + 1) * units(unit)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == units(unit)))]
pub(super) fn per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// The microsecond that holds a tick, before the epoch too, or nothing if it is out of range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(micros) ==> holds_tick(unit, ticks as int, micros as int),
    out is None ==> forall|micros: i64| !#[trigger] holds_tick(unit, ticks as int, micros as int),
))]
pub(super) fn floor_micros(unit: TimeUnit, ticks: i64) -> Option<i64> {
    match unit {
        TimeUnit::Second => ticks.checked_mul(1_000_000),
        TimeUnit::Millisecond => ticks.checked_mul(1_000),
        TimeUnit::Microsecond => Some(ticks),
        TimeUnit::Nanosecond => ticks.checked_div_euclid(1_000),
    }
}

/// The nanoseconds of a count of ticks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out * units(unit) == ticks * 1_000_000_000))]
pub(super) fn nanos(unit: TimeUnit, ticks: i64) -> i128 {
    let each: i128 = match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1 <= each <= 1_000_000_000 && each * units(unit) == 1_000_000_000);
        assert(-0x8000_0000_0000_0000 * 1_000_000_000 <= ticks * each <= 0x8000_0000_0000_0000 * 1_000_000_000) by (nonlinear_arith)
            requires 1 <= each <= 1_000_000_000, -0x8000_0000_0000_0000 <= ticks <= 0x8000_0000_0000_0000;
        assert((ticks * each) * units(unit) == ticks * (each * units(unit))) by (nonlinear_arith);
    }
    (ticks as i128) * each
}

#[cfg(test)]
#[test]
fn a_tick_is_in_the_microsecond_that_holds_it() {
    assert_eq!(floor_micros(TimeUnit::Nanosecond, 1_999), Some(1));
    assert_eq!(floor_micros(TimeUnit::Nanosecond, -1), Some(-1));
    assert_eq!(floor_micros(TimeUnit::Nanosecond, i64::MIN), Some(i64::MIN / 1_000 - 1));
    assert_eq!(floor_micros(TimeUnit::Microsecond, i64::MIN), Some(i64::MIN));
    assert_eq!(floor_micros(TimeUnit::Millisecond, -2), Some(-2_000));
    assert_eq!(floor_micros(TimeUnit::Second, i64::MAX), None);
}
