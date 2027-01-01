//! Pure interval-qualifier, precision-bound, decimal-cast, temporal-width, and comparison/equality
//! legality state machines carved from `lang::types`.

#![allow(unexpected_cfgs)]

use crate::interval_field::IntervalField;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MIN_LEADING_PRECISION: i64 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_LEADING_PRECISION: i64 = 8;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MIN_FRACTIONAL_PRECISION: i64 = 0;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_FRACTIONAL_PRECISION: i64 = 9;
#[cfg_attr(verus_keep_ghost, verus_verify)]
/// SQL type declarations allow wider decimals than the signed i128 coefficients of stored typed rows.
pub const MAX_SQL_DECIMAL_PRECISION: i64 = 64;

/// Validation outcome for an interval qualifier's `(start, end)` field pair.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IntervalUnitsVerdict {
    Valid,
    YearNeedsMonth,
    MonthCannotStart,
    EndNotLessSignificant,
}

/// Result interval storage unit for `IntervalQualifier::result_type`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IntervalResultUnit {
    YearMonth,
    MonthDayMicro,
    MonthDayNano,
}

/// Bounds check result for leading or fractional precision values.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrecisionVerdict {
    Valid,
    BelowMin,
    AboveMax,
}

/// Resolution result for `CastTarget::decimal`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DecimalCastVerdict {
    Default,
    UnsupportedPrecision,
    Overflow,
    Explicit { precision: i32, scale: i32, bit_width: u16 },
}

/// Scalar type class used by RTDB's comparison order matrix.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScalarCompareClass {
    Bool,
    Utf8,
    Keyword,
    Uuid,
    Uri,
    Binary,
    Time,
    Duration,
    Numeric,
    HalfFloat,
    Temporal,
    IntervalYM,
    IntervalDT,
    IntervalMDN,
    IntervalMDM,
    Other,
}

/// Legality verdict for comparing two scalar classes under RTDB's value order.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ComparePairVerdict {
    Ok,
    DifferentUnitIntervals,
    Incompatible,
}

/// Step decision while folding COALESCE argument types.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoalesceAction {
    SkipNothing,
    JoinAndStop,
    JoinAndContinue,
}

/// Final nullability wrap for `least_upper_bound`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LubFinalize {
    Nothing,
    Null,
    NonNull,
    Maybe,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn is_interval_class(c: ScalarCompareClass) -> bool {
    c is IntervalYM || c is IntervalDT || c is IntervalMDN || c is IntervalMDM
}

pub(crate) open spec fn unit_rank(u: IntervalField) -> int {
    match u {
        IntervalField::Year => 0,
        IntervalField::Month => 1,
        IntervalField::Day => 2,
        IntervalField::Hour => 3,
        IntervalField::Minute => 4,
        IntervalField::Second => 5,
    }
}

pub(crate) open spec fn valid_unit_pair(start: IntervalField, end: IntervalField) -> bool {
    match (start, end) {
        (IntervalField::Year, IntervalField::Month) => true,
        (IntervalField::Day, IntervalField::Hour)
        | (IntervalField::Day, IntervalField::Minute)
        | (IntervalField::Day, IntervalField::Second)
        | (IntervalField::Hour, IntervalField::Minute)
        | (IntervalField::Hour, IntervalField::Second)
        | (IntervalField::Minute, IntervalField::Second) => true,
        _ => false,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match field {
        IntervalField::Year => "YEAR"@,
        IntervalField::Month => "MONTH"@,
        IntervalField::Day => "DAY"@,
        IntervalField::Hour => "HOUR"@,
        IntervalField::Minute => "MINUTE"@,
        IntervalField::Second => "SECOND"@,
    },
))]
pub(crate) fn interval_name(field: IntervalField) -> &'static str {
    match field {
        IntervalField::Year => "YEAR",
        IntervalField::Month => "MONTH",
        IntervalField::Day => "DAY",
        IntervalField::Hour => "HOUR",
        IntervalField::Minute => "MINUTE",
        IntervalField::Second => "SECOND",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "YEAR"@ { Some(IntervalField::Year) }
        else if name@ == "MONTH"@ { Some(IntervalField::Month) }
        else if name@ == "DAY"@ { Some(IntervalField::Day) }
        else if name@ == "HOUR"@ { Some(IntervalField::Hour) }
        else if name@ == "MINUTE"@ { Some(IntervalField::Minute) }
        else if name@ == "SECOND"@ { Some(IntervalField::Second) }
        else { None },
))]
pub(crate) fn interval_named(name: &str) -> Option<IntervalField> {
    use IntervalField::{Day, Hour, Minute, Month, Second, Year};
    if name == interval_name(Year) { return Some(Year); }
    if name == interval_name(Month) { return Some(Month); }
    if name == interval_name(Day) { return Some(Day); }
    if name == interval_name(Hour) { return Some(Hour); }
    if name == interval_name(Minute) { return Some(Minute); }
    if name == interval_name(Second) { return Some(Second); }
    None
}

/// Whether an interval qualifier starting with `start` belongs to the Year-Month family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (start is Year || start is Month),
))]
pub(crate) fn interval_is_year_month(start: IntervalField) -> bool {
    match start {
        IntervalField::Year | IntervalField::Month => true,
        IntervalField::Day
        | IntervalField::Hour
        | IntervalField::Minute
        | IntervalField::Second => false,
    }
}

/// Validates an interval qualifier's `(start, end)` fields against SQL interval significance rules.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    end is None ==> out is Valid,
    (end matches Some(e) && valid_unit_pair(start, e)) ==> out is Valid,
    (end matches Some(e) && !valid_unit_pair(start, e) && start is Year) ==> out is YearNeedsMonth,
    (end matches Some(e) && !valid_unit_pair(start, e) && start is Month) ==> out is MonthCannotStart,
    (end matches Some(e) && !valid_unit_pair(start, e) && !(start is Year) && !(start is Month)) ==> out is EndNotLessSignificant,
))]
pub(crate) fn interval_units_verdict(
    start: IntervalField,
    end: Option<IntervalField>,
) -> IntervalUnitsVerdict {
    let e = match end {
        Some(e) => e,
        None => return IntervalUnitsVerdict::Valid,
    };
    let ok = match (start, e) {
        (IntervalField::Year, IntervalField::Month)
        | (IntervalField::Day, IntervalField::Hour | IntervalField::Minute | IntervalField::Second)
        | (IntervalField::Hour, IntervalField::Minute | IntervalField::Second)
        | (IntervalField::Minute, IntervalField::Second) => true,
        _ => false,
    };
    if ok {
        return IntervalUnitsVerdict::Valid;
    }
    match start {
        IntervalField::Year => IntervalUnitsVerdict::YearNeedsMonth,
        IntervalField::Month => IntervalUnitsVerdict::MonthCannotStart,
        IntervalField::Day
        | IntervalField::Hour
        | IntervalField::Minute
        | IntervalField::Second => IntervalUnitsVerdict::EndNotLessSignificant,
    }
}

/// Selects the Arrow interval storage unit for an `IntervalQualifier` cast.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is YearMonth <==> (start is Year || start is Month),
    out is MonthDayMicro <==> (!(start is Year || start is Month)
        && ((utf8 && end is None) || is_int || match fractional_precision { Some(p) => p <= 6, None => true })),
    out is MonthDayNano <==> (!(start is Year || start is Month)
        && (!utf8 || end is Some) && !is_int && (fractional_precision matches Some(p) && p > 6)),
))]
pub(crate) fn interval_result_unit(
    start: IntervalField,
    end: Option<IntervalField>,
    utf8: bool,
    is_int: bool,
    fractional_precision: Option<i64>,
) -> IntervalResultUnit {
    if interval_is_year_month(start) {
        return IntervalResultUnit::YearMonth;
    }
    let single_utf8 = utf8 && end.is_none();
    let frac_le_6 = match fractional_precision {
        Some(p) => p <= 6,
        None => true,
    };
    if single_utf8 || is_int || frac_le_6 {
        IntervalResultUnit::MonthDayMicro
    } else {
        IntervalResultUnit::MonthDayNano
    }
}

/// Validates leading interval precision in `1..=8`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is BelowMin <==> precision < MIN_LEADING_PRECISION,
    out is AboveMax <==> precision > MAX_LEADING_PRECISION,
    out is Valid <==> (MIN_LEADING_PRECISION <= precision && precision <= MAX_LEADING_PRECISION),
))]
pub(crate) fn leading_precision_verdict(precision: i64) -> PrecisionVerdict {
    if precision < MIN_LEADING_PRECISION {
        PrecisionVerdict::BelowMin
    } else if precision > MAX_LEADING_PRECISION {
        PrecisionVerdict::AboveMax
    } else {
        PrecisionVerdict::Valid
    }
}

/// Validates fractional seconds precision in `0..=9`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is BelowMin <==> precision < MIN_FRACTIONAL_PRECISION,
    out is AboveMax <==> precision > MAX_FRACTIONAL_PRECISION,
    out is Valid <==> (MIN_FRACTIONAL_PRECISION <= precision && precision <= MAX_FRACTIONAL_PRECISION),
))]
pub(crate) fn fractional_precision_verdict(precision: i64) -> PrecisionVerdict {
    if precision < MIN_FRACTIONAL_PRECISION {
        PrecisionVerdict::BelowMin
    } else if precision > MAX_FRACTIONAL_PRECISION {
        PrecisionVerdict::AboveMax
    } else {
        PrecisionVerdict::Valid
    }
}

/// Whether interval precision resolution consumes fractional precision before the interval-family check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (end_is_second || (start_is_second && is_utf8)),
))]
pub(crate) fn interval_consume_fraction_early(
    end_is_second: bool,
    start_is_second: bool,
    is_utf8: bool,
) -> bool {
    end_is_second || (start_is_second && is_utf8)
}

/// Whether interval precision resolution must consume fractional precision after the interval-family check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!year_month && (has_end || !is_utf8 || start_is_second) && !consumed_early),
))]
pub(crate) fn interval_needs_late_fraction(
    year_month: bool,
    has_end: bool,
    is_utf8: bool,
    start_is_second: bool,
    consumed_early: bool,
) -> bool {
    !year_month && (has_end || !is_utf8 || start_is_second) && !consumed_early
}

/// Whether a duration source is compatible with an interval qualifier target.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(is_duration && target_year_month),
))]
pub(crate) fn duration_to_interval_allowed(is_duration: bool, target_year_month: bool) -> bool {
    !(is_duration && target_year_month)
}

/// Whether a source interval family matches the qualifier's Year-Month flag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (target_year_month == source_year_month),
))]
pub(crate) fn interval_family_matches(target_year_month: bool, source_year_month: bool) -> bool {
    target_year_month == source_year_month
}

/// Validates and resolves `CastTarget::decimal(precision, scale)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Default <==> precision is None,
    precision matches Some(p) ==> {
        &&& (p > MAX_SQL_DECIMAL_PRECISION ==> out is UnsupportedPrecision)
        &&& (p <= MAX_SQL_DECIMAL_PRECISION && (
            p < i32::MIN as i64
            || match scale { Some(s) => s < i32::MIN as i64 || s > i32::MAX as i64, None => false }
        ) ==> out is Overflow)
        &&& (p <= MAX_SQL_DECIMAL_PRECISION && p >= i32::MIN as i64 && match scale { Some(s) => i32::MIN as i64 <= s && s <= i32::MAX as i64, None => true } ==> (
            out matches DecimalCastVerdict::Explicit { precision: ep, scale: es, bit_width }
            && ep as i64 == p
            && es as i64 == match scale { Some(s) => s, None => 0i64 }
            && bit_width == if p <= 32 { 128u16 } else { 256u16 }
        ))
    },
))]
pub(crate) fn decimal_cast_spec(
    precision: Option<i64>,
    scale: Option<i64>,
) -> DecimalCastVerdict {
    let p = match precision {
        Some(p) => p,
        None => return DecimalCastVerdict::Default,
    };
    if p > MAX_SQL_DECIMAL_PRECISION {
        return DecimalCastVerdict::UnsupportedPrecision;
    }
    if p < (i32::MIN as i64) {
        return DecimalCastVerdict::Overflow;
    }
    let s = match scale {
        Some(s) => s,
        None => 0i64,
    };
    if s < (i32::MIN as i64) || s > (i32::MAX as i64) {
        return DecimalCastVerdict::Overflow;
    }
    let ep = p as i32;
    let es = s as i32;
    let bit_width: u16 = if ep <= 32 { 128 } else { 256 };
    DecimalCastVerdict::Explicit {
        precision: ep,
        scale: es,
        bit_width,
    }
}

/// Returns the Arrow bit width (`32` for seconds/milliseconds, `64` for microseconds/nanoseconds) of a `Time` type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    is_sec_or_milli ==> out == 32u8,
    !is_sec_or_milli ==> out == 64u8,
))]
pub(crate) fn time_unit_bit_width(is_sec_or_milli: bool) -> u8 {
    if is_sec_or_milli { 32 } else { 64 }
}

/// Whether a deferred temporal precision can be inlined immediately because planning and execution agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(v) ==> (execution == Some(v) && planning == v),
    out is None <==> !(execution matches Some(v) && planning == v),
))]
pub(crate) fn deferred_precision_inline(planning: i64, execution: Option<i64>) -> Option<i64> {
    match execution {
        Some(exec) if planning == exec => Some(exec),
        _ => None,
    }
}

/// Decides RTDB's comparison legality for two non-null scalar type classes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> (
        (left is Bool && right is Bool)
        || (left is Utf8 && right is Utf8)
        || (left is Keyword && right is Keyword)
        || (left is Uuid && right is Uuid)
        || (left is Uri && right is Uri)
        || (left is Binary && right is Binary)
        || (left is Time && right is Time)
        || (left is Duration && right is Duration)
        || (left is Numeric && right is Numeric)
        || (left is Utf8 && right is Numeric)
        || (left is Numeric && right is Utf8)
        || (left is Temporal && right is Temporal)
        || (left is IntervalYM && right is IntervalYM)
        || (left is IntervalMDN && right is IntervalMDN)
        || (left is IntervalMDM && right is IntervalMDM)
    ),
    out is DifferentUnitIntervals <==> (
        is_interval_class(left)
        && is_interval_class(right)
        && !(left is IntervalYM && right is IntervalYM)
        && !(left is IntervalMDN && right is IntervalMDN)
        && !(left is IntervalMDM && right is IntervalMDM)
        && !(left is IntervalDT && right is IntervalDT)
    ),
    out is Incompatible <==> (!(out is Ok) && !(out is DifferentUnitIntervals)),
))]
pub(crate) fn comparable_pair_verdict(
    left: ScalarCompareClass,
    right: ScalarCompareClass,
) -> ComparePairVerdict {
    match (left, right) {
        (ScalarCompareClass::Bool, ScalarCompareClass::Bool)
        | (ScalarCompareClass::Utf8, ScalarCompareClass::Utf8)
        | (ScalarCompareClass::Keyword, ScalarCompareClass::Keyword)
        | (ScalarCompareClass::Uuid, ScalarCompareClass::Uuid)
        | (ScalarCompareClass::Uri, ScalarCompareClass::Uri)
        | (ScalarCompareClass::Binary, ScalarCompareClass::Binary)
        | (ScalarCompareClass::Time, ScalarCompareClass::Time)
        | (ScalarCompareClass::Duration, ScalarCompareClass::Duration)
        | (ScalarCompareClass::Numeric, ScalarCompareClass::Numeric)
        | (ScalarCompareClass::Utf8, ScalarCompareClass::Numeric)
        | (ScalarCompareClass::Numeric, ScalarCompareClass::Utf8)
        | (ScalarCompareClass::Temporal, ScalarCompareClass::Temporal)
        | (ScalarCompareClass::IntervalYM, ScalarCompareClass::IntervalYM)
        | (ScalarCompareClass::IntervalMDN, ScalarCompareClass::IntervalMDN)
        | (ScalarCompareClass::IntervalMDM, ScalarCompareClass::IntervalMDM) => {
            ComparePairVerdict::Ok
        }
        (ScalarCompareClass::IntervalDT, ScalarCompareClass::IntervalDT) => {
            ComparePairVerdict::Incompatible
        }
        (
            ScalarCompareClass::IntervalYM
            | ScalarCompareClass::IntervalDT
            | ScalarCompareClass::IntervalMDN
            | ScalarCompareClass::IntervalMDM,
            ScalarCompareClass::IntervalYM
            | ScalarCompareClass::IntervalDT
            | ScalarCompareClass::IntervalMDN
            | ScalarCompareClass::IntervalMDM,
        ) => ComparePairVerdict::DifferentUnitIntervals,
        _ => ComparePairVerdict::Incompatible,
    }
}

/// Whether an explicit scalar comparator mixes text and numeric operands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((left_is_utf8 && right_is_numeric) || (left_is_numeric && right_is_utf8)),
))]
pub(crate) fn scalar_comparison_mixes_text_and_number(
    left_is_utf8: bool,
    left_is_numeric: bool,
    right_is_utf8: bool,
    right_is_numeric: bool,
) -> bool {
    (left_is_utf8 && right_is_numeric) || (left_is_numeric && right_is_utf8)
}

/// Whether an ordered vector mixes text and numeric scalar legs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (has_utf8 && has_numeric),
))]
pub(crate) fn vector_order_mixes_text_and_number(has_utf8: bool, has_numeric: bool) -> bool {
    has_utf8 && has_numeric
}

/// Whether two logical types are both scalar/null/nothing and therefore satisfy equality immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (left_scalar_or_null && right_scalar_or_null),
))]
pub(crate) fn equality_short_circuit_ok(
    left_scalar_or_null: bool,
    right_scalar_or_null: bool,
) -> bool {
    left_scalar_or_null && right_scalar_or_null
}

/// Step decision for folding one argument into `try_coalesce_type`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is SkipNothing <==> is_nothing,
    out is JoinAndStop <==> (!is_nothing && !is_nullable),
    out is JoinAndContinue <==> (!is_nothing && is_nullable),
))]
pub(crate) fn coalesce_leg_action(is_nothing: bool, is_nullable: bool) -> CoalesceAction {
    if is_nothing {
        CoalesceAction::SkipNothing
    } else if !is_nullable {
        CoalesceAction::JoinAndStop
    } else {
        CoalesceAction::JoinAndContinue
    }
}

/// Final nullability state for `least_upper_bound`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> (!has_current && !nullable),
    out is Null <==> (!has_current && nullable),
    out is NonNull <==> (has_current && !nullable),
    out is Maybe <==> (has_current && nullable),
))]
pub(crate) fn lub_finalize_nullability(has_current: bool, nullable: bool) -> LubFinalize {
    match (has_current, nullable) {
        (false, false) => LubFinalize::Nothing,
        (false, true) => LubFinalize::Null,
        (true, false) => LubFinalize::NonNull,
        (true, true) => LubFinalize::Maybe,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(millis =>
    ensures !millis <==> (!left_millis && !right_millis),
))]
pub(crate) fn date_needs_millis(left_millis: bool, right_millis: bool) -> bool {
    left_millis || right_millis
}

#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures !refused <==> (!nullable_target && !identity),
))]
pub(crate) fn explicit_leg_refused(nullable_target: bool, identity: bool) -> bool {
    nullable_target || identity
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ComparisonRoute { Skip, Direct, Legs }

#[cfg_attr(verus_keep_ghost, verus_spec(route =>
    requires !(left_null && left_scalar), !(right_null && right_scalar),
    ensures
        route is Skip <==> (left_null || right_null),
        route is Direct <==> (left_scalar && right_scalar),
        route is Legs <==> (!left_null && !right_null && !(left_scalar && right_scalar)),
))]
pub(crate) fn comparison_route(
    left_null: bool, right_null: bool, left_scalar: bool, right_scalar: bool,
) -> ComparisonRoute {
    if left_null || right_null {
        ComparisonRoute::Skip
    } else if left_scalar && right_scalar {
        ComparisonRoute::Direct
    } else {
        ComparisonRoute::Legs
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(class =>
    requires !(numeric && temporal),
    ensures
        class is Numeric <==> numeric,
        class is Temporal <==> temporal,
        class is Other <==> (!numeric && !temporal),
))]
pub(crate) fn comparison_family(numeric: bool, temporal: bool) -> ScalarCompareClass {
    if numeric { ScalarCompareClass::Numeric }
    else if temporal { ScalarCompareClass::Temporal }
    else { ScalarCompareClass::Other }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn comparison_checks_only_present_pairs_and_date_join_keeps_milliseconds() {
    assert_eq!(comparison_route(true, false, false, true), ComparisonRoute::Skip);
    assert_eq!(comparison_route(false, false, true, true), ComparisonRoute::Direct);
    assert_eq!(comparison_route(false, false, true, false), ComparisonRoute::Legs);
    assert_eq!(comparison_family(true, false), ScalarCompareClass::Numeric);
    assert_eq!(comparison_family(false, true), ScalarCompareClass::Temporal);
    assert_eq!(comparison_family(false, false), ScalarCompareClass::Other);
    assert!(date_needs_millis(true, false));
    assert!(date_needs_millis(false, true));
    assert!(!date_needs_millis(false, false));
    assert!(explicit_leg_refused(false, true));
    assert!(explicit_leg_refused(true, false));
    assert!(!explicit_leg_refused(false, false));
}
