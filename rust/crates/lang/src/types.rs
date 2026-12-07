//! Single source of type-promotion, temporal-unification, comparison/equality validation, and
//! cast/temporal-field vocabulary in `rtdb-lang` below `rtdb-plan` (Pass I §3.4, M17).

use rtdb_value::{
    error::{Anomaly, Result},
    logical::{IntervalUnit, ListKind, LogicalType, ScalarType, TimeUnit},
};
use serde::{Deserialize, Serialize};

/// Temporal field selector shared by `EXTRACT`, `DATE_TRUNC`, and `rtdb-plan`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TemporalField {
    Millennium,
    Century,
    Decade,
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
    Dow,
    Isodow,
    Doy,
    Epoch,
    Timezone,
    TimezoneHour,
    TimezoneMinute,
}

/// Explicit cast target type shared by `rtdb-lang::cast` and `rtdb-plan::Expr::Cast`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CastTarget {
    Logical(LogicalType),
    Varchar { max_len: Option<u32> },
    Char { len: Option<u32> },
    Timestamp { unit: TimeUnit, timezone: Option<String>, precision: Option<u8> },
    Time { unit: TimeUnit, precision: Option<u8> },
    Decimal { precision: i32, scale: i32, bit_width: u16 },
    RegClass,
    RegProc,
    Oid,
}

impl CastTarget {
    pub fn logical_type(&self) -> LogicalType {
        match self {
            Self::Logical(ty) => ty.clone(),
            Self::Varchar { .. } | Self::Char { .. } => LogicalType::Scalar(ScalarType::Utf8),
            Self::Timestamp { unit, timezone, .. } => LogicalType::Scalar(ScalarType::Timestamp {
                unit: *unit,
                timezone: timezone.clone(),
            }),
            Self::Time { unit, .. } => {
                let bit_width = match unit {
                    TimeUnit::Second | TimeUnit::Millisecond => 32,
                    TimeUnit::Microsecond | TimeUnit::Nanosecond => 64,
                };
                LogicalType::Scalar(ScalarType::Time { unit: *unit, bit_width })
            }
            Self::Decimal { precision, scale, bit_width } => LogicalType::Scalar(ScalarType::Decimal {
                precision: *precision,
                scale: *scale,
                bit_width: *bit_width,
            }),
            Self::RegClass => LogicalType::Scalar(ScalarType::RegClass),
            Self::RegProc => LogicalType::Scalar(ScalarType::RegProc),
            Self::Oid => LogicalType::Scalar(ScalarType::Oid),
        }
    }
}

pub fn is_null_only(ty: &LogicalType) -> bool {
    matches!(ty, LogicalType::Null | LogicalType::Nothing)
}

pub fn boolean_type(nullable: bool) -> LogicalType {
    let base = LogicalType::Scalar(ScalarType::Bool);
    if nullable { base.maybe() } else { base }
}

pub fn is_integer_scalar(ty: &ScalarType) -> bool {
    matches!(
        ty,
        ScalarType::I8
            | ScalarType::I16
            | ScalarType::I32
            | ScalarType::I64
            | ScalarType::U8
            | ScalarType::U16
            | ScalarType::U32
            | ScalarType::U64
    )
}

pub fn is_float_scalar(ty: &ScalarType) -> bool {
    matches!(ty, ScalarType::F16 | ScalarType::F32 | ScalarType::F64)
}

pub fn is_numeric_scalar(ty: &ScalarType) -> bool {
    is_integer_scalar(ty) || is_float_scalar(ty) || matches!(ty, ScalarType::Decimal { .. })
}

pub fn is_temporal_scalar(ty: &ScalarType) -> bool {
    matches!(
        ty,
        ScalarType::DateDay | ScalarType::DateMilli | ScalarType::Timestamp { .. }
    )
}

/// Numeric and temporal promotion of two scalar types (Pass I §3.4, M17).
pub fn promote_scalar(left: &ScalarType, right: &ScalarType) -> Option<ScalarType> {
    if left == right {
        return Some(left.clone());
    }
    if is_numeric_scalar(left) && is_numeric_scalar(right) {
        return promote_numeric_scalar(left, right);
    }
    if is_temporal_scalar(left) && is_temporal_scalar(right) {
        return unify_temporal(left, right);
    }
    match (left, right) {
        (ScalarType::Binary, ScalarType::FixedSizeBinary(_))
        | (ScalarType::FixedSizeBinary(_), ScalarType::Binary)
        | (ScalarType::FixedSizeBinary(_), ScalarType::FixedSizeBinary(_)) => Some(ScalarType::Binary),
        (ScalarType::Time { unit: a, .. }, ScalarType::Time { unit: b, .. }) => {
            let unit = finer_unit(*a, *b);
            let bit_width = if matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) { 32 } else { 64 };
            Some(ScalarType::Time { unit, bit_width })
        }
        (ScalarType::Duration(a), ScalarType::Duration(b)) => Some(ScalarType::Duration(finer_unit(*a, *b))),
        _ => None,
    }
}

fn promote_numeric_scalar(left: &ScalarType, right: &ScalarType) -> Option<ScalarType> {
    use ScalarType as S;
    if matches!(left, S::F64) || matches!(right, S::F64) {
        return Some(S::F64);
    }
    if matches!(left, S::F32) || matches!(right, S::F32) {
        return Some(if matches!(left, S::I64 | S::U64 | S::Decimal { .. })
            || matches!(right, S::I64 | S::U64 | S::Decimal { .. })
        {
            S::F64
        } else {
            S::F32
        });
    }
    if matches!(left, S::F16) || matches!(right, S::F16) {
        return Some(S::F32);
    }
    if let (
        S::Decimal { precision: lp, scale: ls, bit_width: lw },
        S::Decimal { precision: rp, scale: rs, bit_width: rw },
    ) = (left, right)
    {
        let scale = (*ls).max(*rs);
        let int_digits = (*lp - *ls).max(*rp - *rs);
        let bit_width = (*lw).max(*rw);
        let max_p = if bit_width <= 128 { 38 } else { 76 };
        let precision = (int_digits + scale).clamp(1, max_p);
        return Some(S::Decimal { precision, scale, bit_width });
    }
    if let S::Decimal { precision, scale, bit_width } = left {
        let p = (*precision).max(integer_decimal_digits(right) + (*scale).max(0));
        let max_p = if *bit_width <= 128 { 38 } else { 76 };
        return Some(S::Decimal { precision: p.min(max_p), scale: *scale, bit_width: *bit_width });
    }
    if let S::Decimal { precision, scale, bit_width } = right {
        let p = (*precision).max(integer_decimal_digits(left) + (*scale).max(0));
        let max_p = if *bit_width <= 128 { 38 } else { 76 };
        return Some(S::Decimal { precision: p.min(max_p), scale: *scale, bit_width: *bit_width });
    }
    // Integer + integer
    let rank = |ty: &S| match ty {
        S::I8 => (1, true),
        S::U8 => (1, false),
        S::I16 => (2, true),
        S::U16 => (2, false),
        S::I32 => (3, true),
        S::U32 => (3, false),
        S::I64 => (4, true),
        S::U64 => (4, false),
        _ => (0, true),
    };
    let (lr, ls) = rank(left);
    let (rr, rs) = rank(right);
    if ls == rs {
        Some(if lr >= rr { left.clone() } else { right.clone() })
    } else {
        // Mixed signed/unsigned widens to the next signed integer (or Decimal128 for u64 + signed).
        let max_r = lr.max(rr);
        match max_r {
            1 => Some(S::I16),
            2 => Some(S::I32),
            3 => Some(S::I64),
            _ => Some(S::Decimal { precision: 20, scale: 0, bit_width: 128 }),
        }
    }
}

fn integer_decimal_digits(ty: &ScalarType) -> i32 {
    match ty {
        ScalarType::I8 | ScalarType::U8 => 3,
        ScalarType::I16 | ScalarType::U16 => 5,
        ScalarType::I32 | ScalarType::U32 => 10,
        ScalarType::I64 | ScalarType::U64 => 20,
        _ => 0,
    }
}

fn finer_unit(a: TimeUnit, b: TimeUnit) -> TimeUnit {
    if a.units_per_second() >= b.units_per_second() { a } else { b }
}

/// Unifies two date/timestamp scalar types to their common temporal precision and timezone presence.
pub fn unify_temporal(left: &ScalarType, right: &ScalarType) -> Option<ScalarType> {
    use ScalarType as S;
    match (left, right) {
        (S::DateDay, S::DateDay) => Some(S::DateDay),
        (S::DateDay | S::DateMilli, S::DateDay | S::DateMilli) => Some(S::DateMilli),
        (
            S::Timestamp { unit: lu, timezone: ltz },
            S::Timestamp { unit: ru, timezone: rtz },
        ) => {
            let unit = finer_unit(*lu, *ru);
            let timezone = ltz.clone().or_else(|| rtz.clone());
            Some(S::Timestamp { unit, timezone })
        }
        (S::DateDay | S::DateMilli, S::Timestamp { unit, timezone })
        | (S::Timestamp { unit, timezone }, S::DateDay | S::DateMilli) => Some(S::Timestamp {
            unit: finer_unit(*unit, TimeUnit::Microsecond),
            timezone: timezone.clone(),
        }),
        _ => None,
    }
}

/// Numeric promotion over two logical types (handles `Maybe` and `Union` legs).
pub fn numeric_promotion(left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
    let mut results = Vec::new();
    for l in left.legs() {
        for r in right.legs() {
            match (&l, &r) {
                (LogicalType::Null, _) | (_, LogicalType::Null) => results.push(LogicalType::Null),
                (LogicalType::Scalar(ls), LogicalType::Scalar(rs)) => {
                    results.push(LogicalType::Scalar(promote_numeric_scalar(ls, rs)?));
                }
                _ => return None,
            }
        }
    }
    Some(LogicalType::join_all(&results))
}

/// Computes the least upper bound across a slice of logical types (Pass I §3.4, M17).
pub fn least_upper_bound(types: &[LogicalType]) -> Option<LogicalType> {
    let mut nullable = false;
    let mut current: Option<LogicalType> = None;
    for ty in types {
        for leg in ty.legs() {
            if leg == LogicalType::Null {
                nullable = true;
                continue;
            }
            current = match current {
                None => Some(leg),
                Some(acc) => Some(lub_nonnull(&acc, &leg)?),
            };
        }
    }
    match current {
        None => Some(if nullable { LogicalType::Null } else { LogicalType::Nothing }),
        Some(ty) => Some(if nullable { ty.maybe() } else { ty }),
    }
}

fn lub_nonnull(left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
    if left == right {
        return Some(left.clone());
    }
    match (left, right) {
        (LogicalType::Scalar(ls), LogicalType::Scalar(rs)) => {
            promote_scalar(ls, rs).map(LogicalType::Scalar)
        }
        (
            LogicalType::List { kind: lk, element: le },
            LogicalType::List { kind: rk, element: re },
        ) if lk == rk => {
            let elem = least_upper_bound(&[le.as_ref().clone(), re.as_ref().clone()])?;
            Some(LogicalType::List { kind: lk.clone(), element: Box::new(elem) })
        }
        _ => None,
    }
}

/// Validates that two logical types are comparable under RTDB's order (Pass I §3.4).
pub fn validate_comparison_types(left: &LogicalType, right: &LogicalType) -> Result<()> {
    for l in left.legs() {
        for r in right.legs() {
            if l == LogicalType::Null || r == LogicalType::Null {
                continue;
            }
            validate_comparable_pair(&l, &r)?;
        }
    }
    Ok(())
}

fn validate_comparable_pair(left: &LogicalType, right: &LogicalType) -> Result<()> {
    use ScalarType as S;
    let mismatch = || {
        Anomaly::incorrect(
            "xtdb.expression/function-type-mismatch",
            format!("Cannot compare incompatible types {left:?} and {right:?}"),
        )
    };
    let (LogicalType::Scalar(ls), LogicalType::Scalar(rs)) = (left, right) else {
        return Err(mismatch());
    };
    match (ls, rs) {
        (S::Bool, S::Bool)
        | (S::Utf8, S::Utf8)
        | (S::Keyword, S::Keyword)
        | (S::Uuid, S::Uuid)
        | (S::Binary | S::FixedSizeBinary(_), S::Binary | S::FixedSizeBinary(_))
        | (S::Time { .. }, S::Time { .. })
        | (S::Duration(_), S::Duration(_)) => Ok(()),
        (a, b) if is_numeric_scalar(a) && is_numeric_scalar(b) && !matches!(a, S::F16) && !matches!(b, S::F16) => {
            Ok(())
        }
        (a, b) if is_temporal_scalar(a) && is_temporal_scalar(b) => Ok(()),
        (S::Interval(IntervalUnit::YearMonth), S::Interval(IntervalUnit::YearMonth))
        | (S::Interval(IntervalUnit::MonthDayNano), S::Interval(IntervalUnit::MonthDayNano))
        | (S::IntervalMonthDayMicro, S::IntervalMonthDayMicro) => Ok(()),
        (S::Interval(IntervalUnit::DayTime), S::Interval(IntervalUnit::DayTime)) => Err(mismatch()),
        (
            S::Interval(_) | S::IntervalMonthDayMicro,
            S::Interval(_) | S::IntervalMonthDayMicro,
        ) => Err(Anomaly::incorrect(
            "xtdb.expression/cannot-compare-different-unit-intervals",
            "Cannot compare intervals with different units",
        )),
        _ => Err(mismatch()),
    }
}

/// Validates SQL equality legality across two logical types (refusing Set/Set equality).
pub fn validate_equality_types(left: &LogicalType, right: &LogicalType) -> Result<()> {
    for l in left.legs() {
        for r in right.legs() {
            if l == LogicalType::Null || r == LogicalType::Null {
                continue;
            }
            if matches!(l, LogicalType::List { kind: ListKind::Set, .. })
                && matches!(r, LogicalType::List { kind: ListKind::Set, .. })
            {
                return Err(Anomaly::incorrect(
                    "xtdb.expression/function-type-mismatch",
                    "Equality is not defined on Set values",
                ));
            }
            if let (
                LogicalType::List { element: le, .. },
                LogicalType::List { element: re, .. },
            ) = (&l, &r)
            {
                validate_equality_types(le, re)?;
            }
            if let (LogicalType::Struct(lf), LogicalType::Struct(rf)) = (&l, &r) {
                for (name, lt) in lf {
                    if let Some(rt) = rf.get(name) {
                        validate_equality_types(lt, rt)?;
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_promotion_and_least_upper_bound_widen_consistently() {
        assert_eq!(promote_scalar(&ScalarType::I32, &ScalarType::I64), Some(ScalarType::I64));
        assert_eq!(promote_scalar(&ScalarType::I64, &ScalarType::F64), Some(ScalarType::F64));
        assert_eq!(
            least_upper_bound(&[
                LogicalType::Scalar(ScalarType::I32),
                LogicalType::Scalar(ScalarType::I64).maybe(),
            ]),
            Some(LogicalType::Scalar(ScalarType::I64).maybe())
        );
    }

    #[test]
    fn comparison_validation_rejects_mixed_intervals_and_incompatible_pairs() {
        let ym = LogicalType::Scalar(ScalarType::Interval(IntervalUnit::YearMonth));
        let mdn = LogicalType::Scalar(ScalarType::Interval(IntervalUnit::MonthDayNano));
        assert_eq!(
            validate_comparison_types(&ym, &mdn).unwrap_err().code,
            "xtdb.expression/cannot-compare-different-unit-intervals"
        );
        assert!(validate_comparison_types(
            &LogicalType::Scalar(ScalarType::I64),
            &LogicalType::Scalar(ScalarType::Utf8),
        ).is_err());
    }
}
