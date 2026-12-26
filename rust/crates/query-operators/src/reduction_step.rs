//! Pure verified decision steps and state machines for `query-operators::reduction`.
//!
//! Covers aggregate type/filter qualification, decimal digit matching, retained-value
//! byte bounds, linear-sum fraction reservation, square overflow/narrowing checks,
//! duration unit scaling, numeric SUM admission, variance divisors, percentile rank
//! guards, and the full SQL `SumFactory` input/output admission matrix.
//!
//! `verification/verus/w10_qqt_steps` mounts this file and `rust/crates/query-operators` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Action for reserving exact-fraction memory of a `LinearSum`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FractionChargeAction {
    KeepExisting,
    ReserveNew,
}

/// Output class for `ScalarAccumulator::add_numeric`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum NumericOutTag {
    Int32Or64,
    Float32Or64,
    Other,
}

/// Input type class for `validate_sum_factory`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SumInputClass {
    NullOrNothing,
    Integer,
    Float,
    Decimal,
    Duration,
    Other,
}

/// Output type class for `validate_sum_factory`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SumOutputClass {
    SmallInt,
    WideInt,
    Float,
    Decimal,
    Duration,
    UnionOrRee,
    Other,
}

/// Admission verdict for `validate_sum_factory`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SumFactoryVerdict {
    Admit,
    SmallIntUnsupported,
    UnsupportedDecimalInput,
    UnsupportedInput,
}

/// Whether an aggregate's `FILTER` clause applies to its output type (only in `Execution` mode).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_execution_mode && has_filter),
))]
pub fn is_filtered_execution(is_execution_mode: bool, has_filter: bool) -> bool {
    is_execution_mode && has_filter
}

/// Whether a decimal SUM output matches its declared plan field's scale and bit width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (output_scale == declared_scale && output_width == declared_width),
))]
pub fn with_digits_matches(
    output_scale: i32,
    output_width: u16,
    declared_scale: i32,
    declared_width: u16,
) -> bool {
    output_scale == declared_scale && output_width == declared_width
}

/// Computes `value_bytes + header_bytes` without overflow for retained aggregate state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == value_bytes as int + header_bytes as int,
        out is None ==> value_bytes as int + header_bytes as int > usize::MAX as int,
))]
pub fn retained_charge_bytes(value_bytes: usize, header_bytes: usize) -> Option<usize> {
    value_bytes.checked_add(header_bytes)
}

/// Decides whether `charge_fraction` must allocate a new reservation for exact floating state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (retained_bytes == 0usize || has_reservation) ==> (out is KeepExisting),
        (retained_bytes > 0usize && !has_reservation) ==> (out is ReserveNew),
))]
pub fn fraction_charge_action(retained_bytes: usize, has_reservation: bool) -> FractionChargeAction {
    if retained_bytes == 0 || has_reservation {
        FractionChargeAction::KeepExisting
    } else {
        FractionChargeAction::ReserveNew
    }
}

/// Whether a finite floating-point contributor overflowed when squared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (value_finite && !square_finite),
))]
pub fn float_square_overflows(value_finite: bool, square_finite: bool) -> bool {
    value_finite && !square_finite
}

/// Narrows an exact non-negative integer square `u128` to `i64` when it fits, else `None`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (square <= i64::MAX as u128) ==> (out == Some(square as i64)),
        (square > i64::MAX as u128) ==> (out is None),
))]
pub fn integer_square_fits_i64(square: u128) -> Option<i64> {
    if square <= i64::MAX as u128 {
        Some(square as i64)
    } else {
        None
    }
}

/// Scales an `i64` duration value by an exact unit ratio (`1..=1_000_000_000`) into `i128` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1i64 <= ratio && ratio <= 1_000_000_000i64,
    ensures out as int == (value as int) * (ratio as int),
))]
pub fn scale_duration_value(value: i64, ratio: i64) -> i128 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((i128::MIN as int) <= (value as int) * (ratio as int)
            && (value as int) * (ratio as int) <= (i128::MAX as int))
            by (nonlinear_arith)
            requires
                (i64::MIN as int) <= (value as int) && (value as int) <= (i64::MAX as int),
                1 <= (ratio as int) && (ratio as int) <= 1_000_000_000;
    }
    (value as i128) * (ratio as i128)
}

/// Whether `ScalarAccumulator::add_numeric` admits a contributor under its output class.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out_tag is Int32Or64) ==> (out <==> is_integer_input),
        (out_tag is Float32Or64) ==> out,
        (out_tag is Other) ==> !out,
))]
pub fn numeric_sum_admitted(out_tag: NumericOutTag, is_integer_input: bool) -> bool {
    match out_tag {
        NumericOutTag::Int32Or64 => is_integer_input,
        NumericOutTag::Float32Or64 => true,
        NumericOutTag::Other => false,
    }
}

/// Whether an average accumulator has seen at least one non-null contributor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count != 0i64,
))]
pub fn average_has_rows(count: i64) -> bool {
    count != 0
}

/// Computes the positive variance divisor `count - sample` once `has_variance(count, sample)` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (sample && count >= 2i64) || (!sample && count >= 1i64),
    ensures
        out >= 1i64,
        sample ==> out == count - 1i64,
        !sample ==> out == count,
))]
pub fn variance_divisor(count: i64, sample: bool) -> i64 {
    if sample {
        count - 1
    } else {
        count
    }
}

/// Whether a percentile request has at least one row and a fraction inside `[0.0, 1.0]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0usize && fraction_in_unit),
))]
pub fn percentile_request_valid(count: usize, fraction_in_unit: bool) -> bool {
    count > 0 && fraction_in_unit
}

/// Computes the upper row index `count - 1` for continuous percentile interpolation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count >= 1u64,
    ensures out == count - 1u64,
))]
pub fn continuous_index_max(count: u64) -> u64 {
    count - 1
}

/// Pure admission matrix for `validate_sum_factory` over scalar input and output type classes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (input is NullOrNothing && !(output is UnionOrRee)) ==> (out is Admit),
        (input is Integer && output is SmallInt) ==> (out is SmallIntUnsupported),
        (input is Integer && (output is WideInt || output is Float)) ==> (out is Admit),
        (input is Float && output is Float) ==> (out is Admit),
        (input is Decimal && (output is Float || output is Decimal)) ==> (out is Admit),
        (input is Duration && output is Duration && duration_order_ok) ==> (out is Admit),
        (!(
            (input is NullOrNothing && !(output is UnionOrRee))
            || (input is Integer && (output is SmallInt || output is WideInt || output is Float))
            || (input is Float && output is Float)
            || (input is Decimal && (output is Float || output is Decimal))
            || (input is Duration && output is Duration && duration_order_ok)
        ) && output is Decimal) ==> (out is UnsupportedDecimalInput),
        (!(
            (input is NullOrNothing && !(output is UnionOrRee))
            || (input is Integer && (output is SmallInt || output is WideInt || output is Float))
            || (input is Float && output is Float)
            || (input is Decimal && (output is Float || output is Decimal))
            || (input is Duration && output is Duration && duration_order_ok)
        ) && !(output is Decimal)) ==> (out is UnsupportedInput),
))]
pub fn judge_sum_factory(
    input: SumInputClass,
    output: SumOutputClass,
    duration_order_ok: bool,
) -> SumFactoryVerdict {
    match (input, output) {
        (SumInputClass::NullOrNothing, SumOutputClass::UnionOrRee) => {
            SumFactoryVerdict::UnsupportedInput
        }
        (SumInputClass::NullOrNothing, _) => SumFactoryVerdict::Admit,
        (SumInputClass::Integer, SumOutputClass::SmallInt) => {
            SumFactoryVerdict::SmallIntUnsupported
        }
        (SumInputClass::Integer, SumOutputClass::WideInt | SumOutputClass::Float) => {
            SumFactoryVerdict::Admit
        }
        (SumInputClass::Float, SumOutputClass::Float) => SumFactoryVerdict::Admit,
        (SumInputClass::Decimal, SumOutputClass::Float | SumOutputClass::Decimal) => {
            SumFactoryVerdict::Admit
        }
        (SumInputClass::Duration, SumOutputClass::Duration) if duration_order_ok => {
            SumFactoryVerdict::Admit
        }
        (_, SumOutputClass::Decimal) => SumFactoryVerdict::UnsupportedDecimalInput,
        _ => SumFactoryVerdict::UnsupportedInput,
    }
}
