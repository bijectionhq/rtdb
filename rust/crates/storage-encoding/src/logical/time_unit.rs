//! The units that ticks count in, and the microsecond that holds a tick.
//!
//! The `timestamp_floor` and `time_order` areas mount this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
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

pub open spec fn rescaled(unit: TimeUnit, ticks: int, target: TimeUnit) -> int {
    let numerator = ticks * units(target);
    if numerator < 0 { -((-numerator) / units(unit)) } else { numerator / units(unit) }
}

pub open spec fn fits_ticks(count: int, out: Option<i64>) -> bool {
    match out {
        Some(value) => value == count,
        None => count < i64::MIN || count > i64::MAX,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TimeUnit {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == units(self)))]
    pub fn units_per_second(self) -> i64 {
        match self {
            TimeUnit::Second => 1,
            TimeUnit::Millisecond => 1_000,
            TimeUnit::Microsecond => 1_000_000,
            TimeUnit::Nanosecond => 1_000_000_000,
        }
    }

    /// The nanoseconds of a count of ticks.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out * units(self) == ticks * 1_000_000_000))]
    pub fn nanos(self, ticks: i64) -> i128 {
        let each: i128 = match self {
            TimeUnit::Second => 1_000_000_000,
            TimeUnit::Millisecond => 1_000_000,
            TimeUnit::Microsecond => 1_000,
            TimeUnit::Nanosecond => 1,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(1 <= each <= 1_000_000_000 && each * units(self) == 1_000_000_000);
            assert(-0x8000_0000_0000_0000 * 1_000_000_000 <= ticks * each <= 0x8000_0000_0000_0000 * 1_000_000_000) by (nonlinear_arith)
                requires 1 <= each <= 1_000_000_000, -0x8000_0000_0000_0000 <= ticks <= 0x8000_0000_0000_0000;
            assert((ticks * each) * units(self) == ticks * (each * units(self))) by (nonlinear_arith);
        }
        (ticks as i128) * each
    }
}

/// A change of precision truncates toward zero, including before the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fits_ticks(rescaled(unit, ticks as int, target), out),
))]
pub(super) fn rescale(unit: TimeUnit, ticks: i64, target: TimeUnit) -> Option<i64> {
    let multiplier = target.units_per_second() as i128;
    let divisor = unit.units_per_second() as i128;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1 <= divisor && 1 <= multiplier <= 1_000_000_000);
        assert(i128::MIN < ticks * multiplier <= i128::MAX) by (nonlinear_arith)
            requires i64::MIN <= ticks <= i64::MAX, 1 <= multiplier <= 1_000_000_000;
    }
    let numerator = (ticks as i128) * multiplier;
    let count = if numerator < 0 {
        #[cfg(verus_keep_ghost)]
        proof! { vstd::arithmetic::div_mod::lemma_div_pos_is_pos(-(numerator as int), divisor as int); }
        -((-numerator).checked_div_euclid(divisor)?)
    } else {
        numerator.checked_div_euclid(divisor)?
    };
    if count < i64::MIN as i128 || count > i64::MAX as i128 { None } else { Some(count as i64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fits_ticks(epoch_day * (86_400 * units(unit)), out),
))]
pub(super) fn midnight(unit: TimeUnit, epoch_day: i64) -> Option<i64> {
    epoch_day.checked_mul(86_400 * unit.units_per_second())
}

/// A zone transition is looked up at the containing second, even for a negative fraction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(second) && second == (ticks as int) / units(unit),
))]
pub(super) fn containing_second(unit: TimeUnit, ticks: i64) -> Option<i64> {
    ticks.checked_div_euclid(unit.units_per_second())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fits_ticks(ticks + east * units(unit), out),
))]
pub(super) fn shifted(unit: TimeUnit, ticks: i64, east: i32) -> Option<i64> {
    let rate = unit.units_per_second();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1 <= rate <= 1_000_000_000);
        assert(i64::MIN <= east * rate <= i64::MAX) by (nonlinear_arith)
            requires i32::MIN <= east <= i32::MAX, 1 <= rate <= 1_000_000_000;
    }
    ticks.checked_add((east as i64) * rate)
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

#[cfg(test)]
#[test]
fn one_second_at_every_precision_has_the_same_nanoseconds() {
    use TimeUnit::*;
    for unit in [Second, Millisecond, Microsecond, Nanosecond] {
        assert_eq!(unit.nanos(-unit.units_per_second()), -1_000_000_000);
    }
}

#[cfg(test)]
#[test]
fn tick_precision_and_zone_lookups_round_negative_fractions_differently() {
    use TimeUnit::{Millisecond, Nanosecond, Second};
    assert_eq!(rescale(Millisecond, -999, Second), Some(0));
    assert_eq!(containing_second(Millisecond, -999), Some(-1));
    assert_eq!(rescale(Nanosecond, i64::MIN, Nanosecond), Some(i64::MIN));
    assert_eq!(rescale(Second, i64::MAX, Millisecond), None);
    assert_eq!(midnight(Millisecond, -1), Some(-86_400_000));
    assert_eq!(midnight(Nanosecond, 106_752), None);
    assert_eq!(shifted(Millisecond, -999, 1), Some(1));
    assert_eq!(shifted(Second, i64::MIN, -1), None);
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
