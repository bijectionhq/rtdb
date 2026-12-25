//! Pure interval-qualifier, precision-bound, decimal-cast, temporal-width, and comparison/equality
//! legality state machines carved from `lang::types`.

#![allow(unexpected_cfgs)]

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
pub(crate) const MAX_DECIMAL_PRECISION: i64 = 64;

/// Pure mirror of `IntervalField` for Verus verification.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IntervalUnitKind {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

/// Validation outcome for an interval qualifier's `(start, end)` field pair.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IntervalUnitsVerdict {
    Valid,
    YearNeedsMonth,
    MonthCannotStart,
    EndNotLessSignificant,
}

/// Result interval storage unit for `IntervalQualifier::result_type`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IntervalResultUnit {
    YearMonth,
    MonthDayMicro,
    MonthDayNano,
}

/// Bounds check result for leading or fractional precision values.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PrecisionVerdict {
    Valid,
    BelowMin,
    AboveMax,
}

/// Resolution result for `CastTarget::decimal`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DecimalCastVerdict {
    Default,
    UnsupportedPrecision,
    Overflow,
    Explicit { precision: i32, scale: i32, bit_width: u16 },
}

/// Scalar type class used by RTDB's comparison order matrix.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ComparePairVerdict {
    Ok,
    DifferentUnitIntervals,
    Incompatible,
}

/// Step decision while folding COALESCE argument types.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CoalesceAction {
    SkipNothing,
    JoinAndStop,
    JoinAndContinue,
}

/// Final nullability wrap for `least_upper_bound`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

pub(crate) open spec fn unit_rank(u: IntervalUnitKind) -> int {
    match u {
        IntervalUnitKind::Year => 0,
        IntervalUnitKind::Month => 1,
        IntervalUnitKind::Day => 2,
        IntervalUnitKind::Hour => 3,
        IntervalUnitKind::Minute => 4,
        IntervalUnitKind::Second => 5,
    }
}

pub(crate) open spec fn valid_unit_pair(start: IntervalUnitKind, end: IntervalUnitKind) -> bool {
    match (start, end) {
        (IntervalUnitKind::Year, IntervalUnitKind::Month) => true,
        (IntervalUnitKind::Day, IntervalUnitKind::Hour)
        | (IntervalUnitKind::Day, IntervalUnitKind::Minute)
        | (IntervalUnitKind::Day, IntervalUnitKind::Second)
        | (IntervalUnitKind::Hour, IntervalUnitKind::Minute)
        | (IntervalUnitKind::Hour, IntervalUnitKind::Second)
        | (IntervalUnitKind::Minute, IntervalUnitKind::Second) => true,
        _ => false,
    }
}

} // verus!

/// Whether an interval qualifier starting with `start` belongs to the Year-Month family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (start is Year || start is Month),
))]
pub(crate) fn interval_is_year_month(start: IntervalUnitKind) -> bool {
    match start {
        IntervalUnitKind::Year | IntervalUnitKind::Month => true,
        IntervalUnitKind::Day
        | IntervalUnitKind::Hour
        | IntervalUnitKind::Minute
        | IntervalUnitKind::Second => false,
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
    start: IntervalUnitKind,
    end: Option<IntervalUnitKind>,
) -> IntervalUnitsVerdict {
    let e = match end {
        Some(e) => e,
        None => return IntervalUnitsVerdict::Valid,
    };
    let ok = match (start, e) {
        (IntervalUnitKind::Year, IntervalUnitKind::Month)
        | (IntervalUnitKind::Day, IntervalUnitKind::Hour | IntervalUnitKind::Minute | IntervalUnitKind::Second)
        | (IntervalUnitKind::Hour, IntervalUnitKind::Minute | IntervalUnitKind::Second)
        | (IntervalUnitKind::Minute, IntervalUnitKind::Second) => true,
        _ => false,
    };
    if ok {
        return IntervalUnitsVerdict::Valid;
    }
    match start {
        IntervalUnitKind::Year => IntervalUnitsVerdict::YearNeedsMonth,
        IntervalUnitKind::Month => IntervalUnitsVerdict::MonthCannotStart,
        IntervalUnitKind::Day
        | IntervalUnitKind::Hour
        | IntervalUnitKind::Minute
        | IntervalUnitKind::Second => IntervalUnitsVerdict::EndNotLessSignificant,
    }
}

/// Selects the Arrow interval storage unit for an `IntervalQualifier` cast.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is YearMonth <==> year_month,
    out is MonthDayMicro <==> (!year_month && (single_utf8 || is_int || match fractional_precision { Some(p) => p <= 6, None => true })),
    out is MonthDayNano <==> (!year_month && !single_utf8 && !is_int && (fractional_precision matches Some(p) && p > 6)),
))]
pub(crate) fn interval_result_unit(
    year_month: bool,
    single_utf8: bool,
    is_int: bool,
    fractional_precision: Option<i64>,
) -> IntervalResultUnit {
    if year_month {
        return IntervalResultUnit::YearMonth;
    }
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
        &&& (p > MAX_DECIMAL_PRECISION ==> out is UnsupportedPrecision)
        &&& (p <= MAX_DECIMAL_PRECISION && (
            p < i32::MIN as i64
            || match scale { Some(s) => s < i32::MIN as i64 || s > i32::MAX as i64, None => false }
        ) ==> out is Overflow)
        &&& (p <= MAX_DECIMAL_PRECISION && p >= i32::MIN as i64 && match scale { Some(s) => i32::MIN as i64 <= s && s <= i32::MAX as i64, None => true } ==> (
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
    if p > MAX_DECIMAL_PRECISION {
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
