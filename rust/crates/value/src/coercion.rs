//! What is refused when a number or a local time enters a type, and why.
//!
//! [`refusal`] is the one judge. A parameter, a cell of an Arrow batch, a native write, a cast of a value and a cast of a
//! column all ask it, so what one door refuses every door refuses, with the one code that [`Refusal::code`] gives. The
//! shell law `one-refusal` names the doors. `verification/verus/coercion` mounts this file.

#![allow(unexpected_cfgs)]

use crate::logical::TimeUnit;

#[cfg(verus_keep_ghost)]
use crate::calendar::in_calendar;
#[cfg(verus_keep_ghost)]
use crate::logical::units;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first second of the first day of the calendar, counted from 1970.
pub const LEAST_LOCAL_SECOND: i64 = -31_557_014_135_596_800;
/// The last second of the last day of the calendar.
pub const GREATEST_LOCAL_SECOND: i64 = 31_556_889_832_780_799;

/// The width of a signed integer type.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Width { W8, W16, W32, W64 }

/// What enters a type.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Entering {
    /// An integer that an integer type of `width` is to hold.
    Integer { value: i128, width: Width },
    /// A cell of an unsigned type, which SQL reads as the signed integer of its `width`.
    Unsigned { value: u64, width: Width },
    /// A timestamp without a zone.
    LocalTime { ticks: i64, unit: TimeUnit },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Refusal {
    Overflow,
    AboveSigned,
    OutsideCalendar,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn most(width: Width) -> int {
    match width {
        Width::W8 => 0x7f,
        Width::W16 => 0x7fff,
        Width::W32 => 0x7fff_ffff,
        Width::W64 => 0x7fff_ffff_ffff_ffff,
    }
}

pub open spec fn fits(value: int, width: Width) -> bool { -most(width) - 1 <= value <= most(width) }

/// The day of a local time, counted from 1970.
pub open spec fn local_day(ticks: int, unit: TimeUnit) -> int { ticks / units(unit) / 86_400 }

/// Why `entering` is refused, or nothing where it is admitted.
pub open spec fn refused(entering: Entering) -> Option<Refusal> {
    match entering {
        Entering::Integer { value, width } => if fits(value as int, width) { None } else { Some(Refusal::Overflow) },
        Entering::Unsigned { value, width } => if fits(value as int, width) { None } else { Some(Refusal::AboveSigned) },
        Entering::LocalTime { ticks, unit } =>
            if in_calendar(local_day(ticks as int, unit)) { None } else { Some(Refusal::OutsideCalendar) },
    }
}

/// Law COERCION-1. An unsigned cell is refused exactly where a cast of its number to the signed type is refused.
pub proof fn a_cell_is_refused_where_its_cast_is(value: u64, width: Width)
    ensures
        refused(Entering::Unsigned { value, width }) is Some
            <==> refused(Entering::Integer { value: value as i128, width }) is Some,
{
}

/// Law COERCION-2. A wider type refuses nothing that a narrower one admits.
pub proof fn a_wider_type_admits_more(value: i128, narrow: Width, wide: Width)
    requires most(narrow) <= most(wide), refused(Entering::Integer { value, width: narrow }) is None,
    ensures refused(Entering::Integer { value, width: wide }) is None,
{
}

/// Law COERCION-3. Two counts of one local time are admitted or refused together, whatever units they count in.
pub proof fn one_time_is_refused_in_every_unit(left: i64, unit: TimeUnit, right: i64, other: TimeUnit)
    requires left as int * units(other) == right as int * units(unit),
    ensures
        refused(Entering::LocalTime { ticks: left, unit }) == refused(Entering::LocalTime { ticks: right, unit: other }),
{
    let (l, u, r, o) = (left as int, units(unit), right as int, units(other));
    let (q, m) = (l / u, l % u);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(l, u);
    assert((r - q * o) * u == m * o) by (nonlinear_arith) requires l * o == r * u, l == u * q + m;
    assert(0 <= r - q * o < o) by (nonlinear_arith) requires (r - q * o) * u == m * o, 0 <= m < u, 0 < o;
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(r, o, q, r - q * o);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == most(width)))]
fn greatest(width: Width) -> i64 {
    match width {
        Width::W8 => 0x7f,
        Width::W16 => 0x7fff,
        Width::W32 => 0x7fff_ffff,
        Width::W64 => 0x7fff_ffff_ffff_ffff,
    }
}

/// Why `entering` is refused, or nothing where it is admitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == refused(entering)))]
pub fn refusal(entering: Entering) -> Option<Refusal> {
    match entering {
        Entering::Integer { value, width } => {
            let most = greatest(width) as i128;
            if value < -most - 1 || value > most { Some(Refusal::Overflow) } else { None }
        }
        Entering::Unsigned { value, width } => {
            if value > greatest(width) as u64 { Some(Refusal::AboveSigned) } else { None }
        }
        Entering::LocalTime { ticks, unit } => {
            // The calendar is longer than all the milliseconds that 64 bits count.
            #[cfg(verus_keep_ghost)]
            proof! {
                let t = ticks as int;
                assert(t / 1 == t);
                assert(-365_243_219_162 <= t / 1_000 / 86_400 <= 365_241_780_471);
                assert(-365_243_219_162 <= t / 1_000_000 / 86_400 <= 365_241_780_471);
                assert(-365_243_219_162 <= t / 1_000_000_000 / 86_400 <= 365_241_780_471);
            }
            match unit {
                TimeUnit::Second => {
                    if ticks < LEAST_LOCAL_SECOND || ticks > GREATEST_LOCAL_SECOND { Some(Refusal::OutsideCalendar) } else { None }
                }
                TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond => None,
            }
        }
    }
}

/// The integer in an unsigned type of `width`, or `None` where the type does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(held) ==> held == value && 0 <= value <= 2 * most(width) + 1,
    out is None ==> value < 0 || value > 2 * most(width) + 1,
))]
pub fn unsigned(value: i128, width: Width) -> Option<u64> {
    if 0 <= value && value <= greatest(width) as i128 * 2 + 1 { Some(value as u64) } else { None }
}

/// The integer in a type of `width`, or the refusal where the type does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(held) ==> held == value && fits(value as int, width),
    out matches Err(why) ==> refused(Entering::Integer { value, width }) == Some(why),
))]
pub fn narrowed(value: i128, width: Width) -> Result<i64, Refusal> {
    match refusal(Entering::Integer { value, width }) {
        None => Ok(value as i64),
        Some(why) => Err(why),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::calendar::CivilDateTime;

    #[test]
    fn a_local_time_is_admitted_exactly_where_the_calendar_has_its_day() {
        for ticks in [LEAST_LOCAL_SECOND - 1, LEAST_LOCAL_SECOND, 0, GREATEST_LOCAL_SECOND, GREATEST_LOCAL_SECOND + 1, i64::MIN, i64::MAX] {
            let refused = refusal(Entering::LocalTime { ticks, unit: TimeUnit::Second });
            let read = CivilDateTime::from_epoch_second(ticks, 0);
            assert_eq!(refused.is_some(), read.is_err(), "{ticks}");
            if let (Some(refused), Err(error)) = (refused, read) { assert_eq!(refused.code(), error.code); }
        }
        for unit in [TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
            for ticks in [i64::MIN, i64::MAX] {
                assert_eq!(refusal(Entering::LocalTime { ticks, unit }), None);
                CivilDateTime::from_epoch_second(ticks.div_euclid(unit.units_per_second()), 0).unwrap();
            }
        }
    }

    #[test]
    fn an_integer_is_admitted_exactly_where_its_type_holds_it() {
        for value in [i128::MIN, -129, -128, 0, 127, 128, 32_767, 32_768, 1 << 31, i128::from(i64::MAX), i128::from(i64::MAX) + 1, i128::MAX] {
            for (width, held) in [
                (Width::W8, i8::try_from(value).ok().map(i64::from)), (Width::W16, i16::try_from(value).ok().map(i64::from)),
                (Width::W32, i32::try_from(value).ok().map(i64::from)), (Width::W64, i64::try_from(value).ok()),
            ] {
                assert_eq!(narrowed(value, width).ok(), held, "{value} {width:?}");
            }
        }
    }
}
