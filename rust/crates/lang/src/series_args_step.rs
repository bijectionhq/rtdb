//! Argument positions, defaults, null propagation and checked temporary storage for series.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::logical::TimeUnit;

use crate::{date_shift::series_unit, series_step::{ZoneChoice, series_zone, signed_series}};

#[cfg(verus_keep_ghost)]
use crate::date_shift::tick;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Type derivation and evaluation read the same positions and default only absent arguments.
#[allow(clippy::indexing_slicing, reason = "The arity check and each optional position guard every read.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 2 <= args@.len() <= 4,
    out matches Some(parts) ==> *parts.0 == args@[0] && *parts.1 == args@[1]
        && *parts.2 == (if args@.len() > 2 { args@[2] } else { *step })
        && *parts.3 == (if args@.len() > 3 { args@[3] } else { *inclusive }),
))]
pub(crate) fn operands<'a, T>(
    args: &'a [T], step: &'a T, inclusive: &'a T,
) -> Option<(&'a T, &'a T, &'a T, &'a T)> {
    if args.len() < 2 || args.len() > 4 { return None; }
    let stride = if args.len() > 2 { &args[2] } else { step };
    let flag = if args.len() > 3 { &args[3] } else { inclusive };
    Some((&args[0], &args[1], stride, flag))
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Argument<T> { Null, Present(T), Mismatch }

/// During type derivation any null leg makes the whole combination null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Null <==> (start is Null || end is Null || step is Null || flag is Null),
    out is Present <==> (start is Present && end is Present && step is Present && flag is Present),
    out matches Argument::Present(values) ==> start == Argument::Present(values.0)
        && end == Argument::Present(values.1) && step == Argument::Present(values.2),
))]
pub(crate) fn typed_operands<T>(
    start: Argument<T>, end: Argument<T>, step: Argument<T>, flag: Argument<()>,
) -> Argument<(T, T, T)> {
    match (start, end, step, flag) {
        (Argument::Null, _, _, _) | (_, Argument::Null, _, _)
        | (_, _, Argument::Null, _) | (_, _, _, Argument::Null) => Argument::Null,
        (Argument::Present(a), Argument::Present(b), Argument::Present(s), Argument::Present(())) =>
            Argument::Present((a, b, s)),
        _ => Argument::Mismatch,
    }
}

/// The portions of a scalar type that determine the element of GENERATE_SERIES.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SeriesInput<'a> {
    Signed,
    Date,
    Timestamp(TimeUnit, Option<&'a str>),
    YearMonth,
    DayTime,
    MonthDayMicro,
    MonthDayNano,
    Other,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Member<'a> { Integer, Date, Timestamp(TimeUnit, Option<&'a str>), Mismatch }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn stride_resolution(step: SeriesInput<'_>) -> Option<TimeUnit> {
    match step {
        SeriesInput::YearMonth => Some(TimeUnit::Second),
        SeriesInput::DayTime => Some(TimeUnit::Millisecond),
        SeriesInput::MonthDayMicro => Some(TimeUnit::Microsecond),
        SeriesInput::MonthDayNano => Some(TimeUnit::Nanosecond),
        _ => None,
    }
}
}

use self::SeriesInput as I;

/// Both type inference and the row evaluator use the same clock, zone and date promotion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match (start, end, stride_resolution(step)) {
        (SeriesInput::Signed, SeriesInput::Signed, _) =>
            if step is Signed { out is Integer } else { out is Mismatch },
        (SeriesInput::Date, SeriesInput::Date, Some(unit)) =>
            if step is YearMonth { out is Date } else { out == Member::Timestamp(unit, None) },
        (SeriesInput::Timestamp(a, x), SeriesInput::Timestamp(b, y), Some(s)) =>
            if (x is Some) != (y is Some) { out is Mismatch }
            else {
                out matches Member::Timestamp(unit, zone)
                    && (unit == a || unit == b || unit == s)
                    && tick(unit) <= tick(a) && tick(unit) <= tick(b) && tick(unit) <= tick(s)
                    && match (x, y) {
                        (Some(left), Some(right)) =>
                            if left@ == right@ { zone == x } else { zone matches Some(name) && name@ == "UTC"@ },
                        _ => zone is None,
                    }
            },
        _ => out is Mismatch,
    },
))]
pub(crate) fn member<'a>(start: SeriesInput<'a>, end: SeriesInput<'a>, step: SeriesInput<'a>) -> Member<'a> {
    if signed_series(matches!(start, I::Signed), matches!(end, I::Signed), matches!(step, I::Signed)) {
        return Member::Integer;
    }
    let stride = match step {
        I::YearMonth => TimeUnit::Second,
        I::DayTime => TimeUnit::Millisecond,
        I::MonthDayMicro => TimeUnit::Microsecond,
        I::MonthDayNano => TimeUnit::Nanosecond,
        _ => return Member::Mismatch,
    };
    match (start, end) {
        (I::Date, I::Date) => match step {
            I::YearMonth => Member::Date,
            _ => Member::Timestamp(stride, None),
        },
        (I::Timestamp(a, x), I::Timestamp(b, y)) => {
            let same = match (x, y) {
                (Some(left), Some(right)) => left == right,
                _ => false,
            };
            let zone = match series_zone(x.is_some(), y.is_some(), same) {
                ZoneChoice::Incompatible => return Member::Mismatch,
                ZoneChoice::Keep => x,
                ZoneChoice::Utc => Some("UTC"),
            };
            Member::Timestamp(series_unit(a, b, stride), zone)
        }
        _ => Member::Mismatch,
    }
}

/// Execution validates the inclusive flag before propagating a missing endpoint or stride.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Mismatch <==> flag is Mismatch,
    out is Null <==> (flag is Null || (flag is Present && (start_null || end_null || step_null))),
    out is Present ==> out == flag,
))]
pub(crate) fn inclusive_flag(
    flag: Argument<bool>, start_null: bool, end_null: bool, step_null: bool,
) -> Argument<bool> {
    match flag {
        Argument::Present(value) => {
            if null_series(start_null, end_null, step_null) { Argument::Null } else { Argument::Present(value) }
        }
        Argument::Null => Argument::Null,
        Argument::Mismatch => Argument::Mismatch,
    }
}

/// The optional inclusive flag is checked separately, before evaluating the three operands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (start_null || end_null || step_null),
))]
pub(crate) fn null_series(start_null: bool, end_null: bool, step_null: bool) -> bool {
    start_null || end_null || step_null
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SeriesValue { Absent, Signed(i64), Other }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SeriesRoute {
    BadFlag,
    Null,
    Integer { start: i64, end: i64, step: i64, inclusive: bool },
    CheckTemporal { inclusive: bool },
}

/// A malformed flag wins over absent operands.
/// Only three present signed values may bypass temporal validation and its scratch charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match flag {
        Argument::Mismatch => out is BadFlag,
        Argument::Null => out is Null,
        Argument::Present(inclusive) => {
            if start is Absent || end is Absent || step is Absent { out is Null }
            else {
                match (start, end, step) {
                    (SeriesValue::Signed(a), SeriesValue::Signed(b), SeriesValue::Signed(s)) =>
                        out == (SeriesRoute::Integer { start: a, end: b, step: s, inclusive }),
                    _ => out == (SeriesRoute::CheckTemporal { inclusive }),
                }
            }
        }
    },
))]
pub(crate) fn series_route(
    start: SeriesValue, end: SeriesValue, step: SeriesValue, flag: Argument<bool>,
) -> SeriesRoute {
    let inclusive = match inclusive_flag(
        flag, matches!(start, SeriesValue::Absent), matches!(end, SeriesValue::Absent), matches!(step, SeriesValue::Absent),
    ) {
        Argument::Mismatch => return SeriesRoute::BadFlag,
        Argument::Null => return SeriesRoute::Null,
        Argument::Present(value) => value,
    };
    match (start, end, step) {
        (SeriesValue::Signed(start), SeriesValue::Signed(end), SeriesValue::Signed(step)) =>
            SeriesRoute::Integer { start, end, step, inclusive },
        _ => SeriesRoute::CheckTemporal { inclusive },
    }
}

/// Fold retained bytes into the scratch charge in argument order, refusing the first overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> held + retained <= usize::MAX,
    out matches Some(total) ==> total == held + retained,
))]
pub(crate) fn scratch_total(held: usize, retained: usize) -> Option<usize> {
    held.checked_add(retained)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_signed_triple_avoids_temporal_validation() {
        use SeriesValue::{Absent, Other, Signed};
        assert_eq!(series_route(Absent, Signed(1), Other, Argument::Mismatch), SeriesRoute::BadFlag);
        assert_eq!(series_route(Signed(2), Other, Absent, Argument::Present(true)), SeriesRoute::Null);
        assert_eq!(series_route(Signed(2), Other, Signed(-1), Argument::Present(true)),
            SeriesRoute::CheckTemporal { inclusive: true });
        assert_eq!(series_route(Signed(2), Signed(1), Signed(-1), Argument::Present(false)),
            SeriesRoute::Integer { start: 2, end: 1, step: -1, inclusive: false });
    }

    #[test]
    fn series_members_preserve_calendar_dates_precision_and_zone_agreement() {
        use TimeUnit::*;
        assert_eq!(member(I::Signed, I::Signed, I::Signed), Member::Integer);
        assert_eq!(member(I::Date, I::Date, I::YearMonth), Member::Date);
        assert_eq!(member(I::Date, I::Date, I::DayTime), Member::Timestamp(Millisecond, None));
        let local = I::Timestamp(Second, None);
        let paris = I::Timestamp(Millisecond, Some("Europe/Paris"));
        let tokyo = I::Timestamp(Nanosecond, Some("Asia/Tokyo"));
        assert_eq!(member(local, local, I::MonthDayNano), Member::Timestamp(Nanosecond, None));
        assert_eq!(member(paris, paris, I::MonthDayMicro), Member::Timestamp(Microsecond, Some("Europe/Paris")));
        assert_eq!(member(paris, tokyo, I::YearMonth), Member::Timestamp(Nanosecond, Some("UTC")));
        assert_eq!(member(tokyo, local, I::DayTime), Member::Mismatch);
        assert_eq!(member(I::Date, local, I::DayTime), Member::Mismatch);
        assert_eq!(member(I::Signed, I::Signed, I::Other), Member::Mismatch);
    }

    #[test]
    fn only_omitted_operands_receive_defaults() {
        assert_eq!(operands(&[4], &1, &0), None);
        assert_eq!(operands(&[4, 9], &1, &0), Some((&4, &9, &1, &0)));
        assert_eq!(operands(&[4, 9, 0], &1, &0), Some((&4, &9, &0, &0)));
        assert_eq!(operands(&[4, 9, 2, 1], &1, &0), Some((&4, &9, &2, &1)));
        assert_eq!(operands(&[4, 9, 2, 1, 0], &1, &0), None);
    }

    #[test]
    fn type_legs_propagate_null_while_execution_checks_the_flag_first() {
        use Argument::{Mismatch, Null, Present};
        assert_eq!(typed_operands(Present(9), Present(7), Present(2), Present(())), Present((9, 7, 2)));
        assert_eq!(typed_operands(Present(9), Mismatch, Present(2), Present(())), Mismatch);
        assert_eq!(typed_operands(Present(9), Null, Present(2), Mismatch), Null);
        assert_eq!(typed_operands(Present(9), Mismatch, Present(2), Null), Null);
        assert_eq!(inclusive_flag(Mismatch, false, true, false), Mismatch);
        assert_eq!(inclusive_flag(Null, false, false, false), Null);
        for flag in [true, false] {
            assert_eq!(inclusive_flag(Present(flag), false, false, false), Present(flag));
            assert_eq!(inclusive_flag(Present(flag), false, false, true), Null);
        }
    }

    #[test]
    fn a_missing_endpoint_or_step_propagates_before_type_dispatch() {
        assert!(!null_series(false, false, false));
        assert!(null_series(true, false, false));
        assert!(null_series(false, true, false));
        assert!(null_series(false, false, true));
    }

    #[test]
    fn retained_bytes_are_added_to_the_full_scratch_charge() {
        assert_eq!(scratch_total(512, 16), Some(528));
        assert_eq!(scratch_total(512, usize::MAX - 512), Some(usize::MAX));
        assert_eq!(scratch_total(512, usize::MAX - 511), None);
    }
}
