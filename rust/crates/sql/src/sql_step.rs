//! Pure type-resolution, window-inheritance, expression-binding, batch-classification
//! and diagnostic decision steps for the SQL planner.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_lang::IntervalField;
use rtdb_sql_syntax::ast::{DateTimeField, DateTimeField as A};

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Extraction<T> { Named, Second, Epoch, MissingOffset, DateEpoch(T) }

/// Only offset parts inspect zone support. EPOCH reports the full offending date type.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        (field is TimezoneHour || field is TimezoneMinute) ==> call_requires(missing_offset, ()),
        field is Epoch ==> call_requires(date, ()),
    ensures
        out is Second <==> field is Second,
        (out is Epoch || out is DateEpoch) <==> field is Epoch,
        out is Epoch ==> call_ensures(date, (), None::<T>),
        out matches Extraction::DateEpoch(ty) ==> call_ensures(date, (), Some(ty)),
        out is MissingOffset ==> (field is TimezoneHour || field is TimezoneMinute)
            && call_ensures(missing_offset, (), true),
        out is Named && (field is TimezoneHour || field is TimezoneMinute)
            ==> call_ensures(missing_offset, (), false),
))]
pub(crate) fn extraction<T, Z: FnOnce() -> bool, D: FnOnce() -> Option<T>>(
    field: DateTimeField, missing_offset: Z, date: D,
) -> Extraction<T> {
    match field {
        A::TimezoneHour | A::TimezoneMinute => {
            if missing_offset() { Extraction::MissingOffset } else { Extraction::Named }
        }
        A::Second => Extraction::Second,
        A::Epoch => match date() {
            Some(ty) => Extraction::DateEpoch(ty),
            None => Extraction::Epoch,
        },
        _ => Extraction::Named,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn extraction_checks_only_the_requested_field_and_keeps_the_rejected_type() {
    let unused = || -> Option<u8> { panic!() };
    assert_eq!(extraction(A::TimezoneHour, || true, unused), Extraction::MissingOffset);
    assert_eq!(extraction(A::TimezoneMinute, || false, unused), Extraction::Named);
    assert_eq!(extraction(A::Second, || panic!(), unused), Extraction::Second);
    assert_eq!(extraction(A::Day, || panic!(), unused), Extraction::Named);
    assert_eq!(extraction(A::Epoch, || panic!(), || Some(8)), Extraction::DateEpoch(8));
    assert_eq!(extraction(A::Epoch, || panic!(), || None::<u8>), Extraction::Epoch);
}

/// Interval syntax accepts only the six fields with a place in a qualifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(IntervalField::Year)) <==> field is Year,
    (out == Some(IntervalField::Month)) <==> field is Month,
    (out == Some(IntervalField::Day)) <==> field is Day,
    (out == Some(IntervalField::Hour)) <==> field is Hour,
    (out == Some(IntervalField::Minute)) <==> field is Minute,
    (out == Some(IntervalField::Second)) <==> field is Second,
))]
pub(crate) fn qualifier_field(field: DateTimeField) -> Option<IntervalField> {
    match field {
        DateTimeField::Year => Some(IntervalField::Year),
        DateTimeField::Month => Some(IntervalField::Month),
        DateTimeField::Day => Some(IntervalField::Day),
        DateTimeField::Hour => Some(IntervalField::Hour),
        DateTimeField::Minute => Some(IntervalField::Minute),
        DateTimeField::Second => Some(IntervalField::Second),
        _ => None,
    }
}

/// EXTRACT and interval casts accept different subsets of the parsed field vocabulary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match field {
        DateTimeField::Year => out matches Some(s) && s@ == "YEAR"@,
        DateTimeField::Month => out matches Some(s) && s@ == "MONTH"@,
        DateTimeField::Day => out matches Some(s) && s@ == "DAY"@,
        DateTimeField::Hour => out matches Some(s) && s@ == "HOUR"@,
        DateTimeField::Minute => out matches Some(s) && s@ == "MINUTE"@,
        DateTimeField::Second => out matches Some(s) && s@ == "SECOND"@,
        DateTimeField::TimezoneHour => out matches Some(s) && s@ == "TIMEZONE_HOUR"@,
        DateTimeField::TimezoneMinute => out matches Some(s) && s@ == "TIMEZONE_MINUTE"@,
        DateTimeField::Dow => out matches Some(s) && s@ == "DOW"@,
        DateTimeField::Isodow => out matches Some(s) && s@ == "ISODOW"@,
        DateTimeField::Doy => out matches Some(s) && s@ == "DOY"@,
        DateTimeField::Week => out matches Some(s) && s@ == "WEEK"@,
        DateTimeField::Quarter => out matches Some(s) && s@ == "QUARTER"@,
        DateTimeField::Epoch => out matches Some(s) && s@ == "EPOCH"@,
        _ => out is None,
    },
))]
pub(crate) fn extract_name(field: DateTimeField) -> Option<&'static str> {
    Some(match field {
        A::Year => "YEAR",
        A::Month => "MONTH",
        A::Day => "DAY",
        A::Hour => "HOUR",
        A::Minute => "MINUTE",
        A::Second => "SECOND",
        A::TimezoneHour => "TIMEZONE_HOUR",
        A::TimezoneMinute => "TIMEZONE_MINUTE",
        A::Dow => "DOW",
        A::Isodow => "ISODOW",
        A::Doy => "DOY",
        A::Week => "WEEK",
        A::Quarter => "QUARTER",
        A::Epoch => "EPOCH",
        _ => return None,
    })
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn interval_fields_stop_at_seconds_and_extract_distinguishes_the_calendar_and_zone_parts() {
    assert_eq!(qualifier_field(A::Second), Some(IntervalField::Second));
    for (field, name) in [(A::Dow, "DOW"), (A::Isodow, "ISODOW"), (A::Doy, "DOY"),
        (A::TimezoneHour, "TIMEZONE_HOUR"), (A::TimezoneMinute, "TIMEZONE_MINUTE"), (A::Week, "WEEK")] {
        assert_eq!(qualifier_field(field), None);
        assert_eq!(extract_name(field), Some(name));
    }
    for field in [A::Timezone, A::Millennium, A::Century, A::Decade, A::Millisecond, A::Microsecond, A::Nanosecond] {
        assert_eq!(qualifier_field(field), None);
        assert_eq!(extract_name(field), None);
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_SQL_DECIMAL_PRECISION: u64 = 64;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_TEMPORAL_PRECISION: u64 = 9;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_SINGLE_PRECISION: u64 = 24;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_DOUBLE_PRECISION: u64 = 53;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const IN_LIST_INLINE_LIMIT: usize = 8;

/// Pure temporal precision resolution (`Microsecond` for `0..=6`, `Nanosecond` for `7..=9`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TemporalUnit {
    Microsecond,
    Nanosecond,
}

/// Pure validation verdict for a derived SQL window inheriting from a named base window.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DerivedWindowVerdict {
    Ok,
    HasPartitionBy,
    OverridesOrderBy,
    BaseHasFrame,
}

/// Pure validation verdict for `LEAD`/`LAG` argument count and null-treatment modifiers.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeadLagVerdict {
    BadArity,
    HasDefault,
    HasNullTreatment,
    Ok,
}

/// Pure argument-kind rule for `REGEXP_REPLACE` literal validation.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RegexpArgKind {
    StringOnly,
    IntegerOnly,
    Rejected,
}

/// Pure statement-count and `PREPARE` classification for extended SQL Parse requests.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExtendedShape<T> {
    Empty,
    Multiple,
    Ordinary(T),
    Prepare(T),
}

/// SQL grammar restrictions checked before resolving an overload.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScalarArity {
    Unary,
    Binary,
    TwoOrThree,
    RegexpReplace,
    Nonempty,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match rule {
        ScalarArity::Unary => count == 1,
        ScalarArity::Binary => count == 2,
        ScalarArity::TwoOrThree => count == 2 || count == 3,
        ScalarArity::RegexpReplace => 3 <= count && count <= 6,
        ScalarArity::Nonempty => count > 0,
    },
))]
pub(crate) fn accepts_arity(rule: ScalarArity, count: usize) -> bool {
    match rule {
        ScalarArity::Unary => count == 1,
        ScalarArity::Binary => count == 2,
        ScalarArity::TwoOrThree => count >= 2 && count <= 3,
        ScalarArity::RegexpReplace => count >= 3 && count <= 6,
        ScalarArity::Nonempty => count != 0,
    }
}

/// With no arguments only CURRENT_TIMESTAMP supplies its own precision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((first_unsigned is None && current_timestamp) || first_unsigned == Some(true)),
))]
pub(crate) fn temporal_call_precision_ok(current_timestamp: bool, first_unsigned: Option<bool>) -> bool {
    match first_unsigned {
        None => current_timestamp,
        Some(valid) => valid,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn scalar_grammar_checks_arity_and_precision_boundaries() {
    use ScalarArity::*;
    for count in 0..=7 {
        assert_eq!(accepts_arity(Unary, count), count == 1);
        assert_eq!(accepts_arity(Binary, count), count == 2);
        assert_eq!(accepts_arity(TwoOrThree, count), matches!(count, 2 | 3));
        assert_eq!(accepts_arity(RegexpReplace, count), (3..=6).contains(&count));
        assert_eq!(accepts_arity(Nonempty, count), count > 0);
    }
    let boundary = 1i128 << 63;
    assert_eq!(signed_i64_literal(boundary, true), Some(i64::MIN));
    assert_eq!(signed_i64_literal(boundary, false), None);
    assert_eq!(signed_i64_literal(-boundary, true), None);
    assert_eq!(signed_i64_literal(-boundary, false), Some(i64::MIN));
    assert_eq!(signed_i64_literal(i128::MIN, true), None);
    assert_eq!(signed_i64_literal(i128::MAX, false), None);
    assert_eq!(decimal_cast(Some(u64::MAX), Some(-1)), DecimalCast::NegativeScale);
    assert_eq!(decimal_cast(Some(u64::MAX), None), DecimalCast::UnsupportedPrecision(u64::MAX));
    assert_eq!(decimal_cast(Some(64), Some(0)), DecimalCast::Accepted(Some(64)));
    assert_eq!(decimal_cast(None, None), DecimalCast::Accepted(None));
    assert!(temporal_call_precision_ok(true, None));
    assert!(!temporal_call_precision_ok(false, None));
    assert!(!temporal_call_precision_ok(true, Some(false)));
    assert!(temporal_call_precision_ok(false, Some(true)));
}

/// Whether `prepare_in` received exactly one SQL statement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 1))]
pub(crate) fn single_prepared_statement_ok(count: usize) -> bool {
    count == 1
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DecimalIssue { Precision(u64), NegativeScale, ScaleOverflow }

/// A declaration checks precision before scale and defaults bare DECIMAL to (64, 9).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((p, s, bw)) ==> (0 <= p && p <= 64 && 0 <= s
        && bw == if p <= 32 { 128u16 } else { 256u16 }),
    out matches Ok((p, _, _)) ==> p as int == match precision {
        Some(declared) => declared as int,
        None => 64int,
    },
    out matches Ok((_, s, _)) ==> s as int == match scale {
        Some(declared) => declared as int,
        None => if precision is None { 9int } else { 0int },
    },
    out is Err <==> (
        match precision { Some(p) => p > MAX_SQL_DECIMAL_PRECISION, None => false }
        || match scale { Some(s) => s < 0 || s > i32::MAX as i64, None => false }
    ),
    out matches Err(DecimalIssue::Precision(p)) ==> precision == Some(p) && p > MAX_SQL_DECIMAL_PRECISION,
    out == Err(DecimalIssue::NegativeScale) <==> (!(precision matches Some(p) && p > MAX_SQL_DECIMAL_PRECISION)
        && (scale matches Some(s) && s < 0)),
    out == Err(DecimalIssue::ScaleOverflow) <==> (!(precision matches Some(p) && p > MAX_SQL_DECIMAL_PRECISION)
        && (scale matches Some(s) && s > i32::MAX as i64)),
))]
pub(crate) fn sql_decimal_spec(
    precision: Option<u64>,
    scale: Option<i64>,
) -> Result<(i32, i32, u16), DecimalIssue> {
    let (p, s) = match (precision, scale) {
        (None, None) => (64u64, 9i64),
        (Some(p), None) => (p, 0i64),
        (Some(p), Some(s)) => (p, s),
        (None, Some(s)) => (64u64, s),
    };
    if p > MAX_SQL_DECIMAL_PRECISION { return Err(DecimalIssue::Precision(p)); }
    if s < 0 { return Err(DecimalIssue::NegativeScale); }
    if s > i32::MAX as i64 { return Err(DecimalIssue::ScaleOverflow); }
    let bit_width: u16 = if p <= 32 { 128 } else { 256 };
    Ok((p as i32, s as i32, bit_width))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FloatWidth { Single, Double }

/// FLOAT(p) takes the narrowest IEEE width with `p` binary digits, and a bare FLOAT is a double. The refused precision is
/// returned as written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Ok(FloatWidth::Single) <==> (precision matches Some(p) && 1 <= p && p <= MAX_SINGLE_PRECISION),
    out == Ok(FloatWidth::Double) <==> (precision is None
        || (precision matches Some(p) && MAX_SINGLE_PRECISION < p && p <= MAX_DOUBLE_PRECISION)),
    out is Err <==> (precision matches Some(p) && (p == 0 || p > MAX_DOUBLE_PRECISION)),
    out matches Err(p) ==> precision == Some(p),
))]
pub(crate) fn float_width(precision: Option<u64>) -> Result<FloatWidth, u64> {
    match precision {
        Some(p) if p == 0 || p > MAX_DOUBLE_PRECISION => Err(p),
        Some(p) if p <= MAX_SINGLE_PRECISION => Ok(FloatWidth::Single),
        _ => Ok(FloatWidth::Double),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DecimalCast {
    NegativeScale,
    UnsupportedPrecision(u64),
    Accepted(Option<i64>),
}

/// A negative scale takes precedence even if the precision would overflow the signed cast.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NegativeScale <==> (scale matches Some(s) && s < 0),
    out is UnsupportedPrecision <==> (!(scale matches Some(s) && s < 0)
        && (precision matches Some(p) && p > MAX_SQL_DECIMAL_PRECISION)),
    out matches DecimalCast::UnsupportedPrecision(p) ==> precision == Some(p),
    out is Accepted <==> (match precision { Some(p) => p <= MAX_SQL_DECIMAL_PRECISION, None => true }
        && match scale { Some(s) => s >= 0, None => true }),
    out matches DecimalCast::Accepted(None) ==> precision is None,
    out matches DecimalCast::Accepted(Some(n)) ==> (precision matches Some(p) && n as int == p as int),
))]
pub(crate) fn decimal_cast(precision: Option<u64>, scale: Option<i64>) -> DecimalCast {
    if let Some(s) = scale {
        if s < 0 { return DecimalCast::NegativeScale; }
    }
    match precision {
        Some(p) if p > MAX_SQL_DECIMAL_PRECISION => DecimalCast::UnsupportedPrecision(p),
        Some(p) => DecimalCast::Accepted(Some(p as i64)),
        None => DecimalCast::Accepted(None),
    }
}

/// Resolves a SQL temporal type's fractional precision into its Arrow time unit, rejecting `> 9`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (precision matches Some(p) && p > MAX_TEMPORAL_PRECISION),
    out == Some(TemporalUnit::Nanosecond) <==> (precision matches Some(p) && 7 <= p && p <= MAX_TEMPORAL_PRECISION),
    out == Some(TemporalUnit::Microsecond) <==> (precision is None || (precision matches Some(p) && p <= 6)),
))]
pub(crate) fn temporal_precision_unit(precision: Option<u64>) -> Option<TemporalUnit> {
    match precision {
        Some(p) if p > MAX_TEMPORAL_PRECISION => None,
        Some(p) if p >= 7 => Some(TemporalUnit::Nanosecond),
        _ => Some(TemporalUnit::Microsecond),
    }
}

/// Picks the cast temporal storage unit (`Nanosecond` for precision `> 6`, else `Microsecond`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nanosecond <==> (precision matches Some(p) && p > 6),
    out is Microsecond <==> !(precision matches Some(p) && p > 6),
))]
pub(crate) fn cast_precision_unit(precision: Option<u64>) -> TemporalUnit {
    match precision {
        Some(p) if p > 6 => TemporalUnit::Nanosecond,
        _ => TemporalUnit::Microsecond,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TemporalSyntax { Time(bool), Timestamp(bool), Duration }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeclaredTemporal {
    ZonedTime, ExcessPrecision, Time(TemporalUnit), Local(TemporalUnit), Utc(TemporalUnit), Duration(TemporalUnit),
}

/// TIME WITH TIME ZONE is rejected even when its precision is also invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if syntax == TemporalSyntax::Time(true) { DeclaredTemporal::ZonedTime }
    else if precision matches Some(p) && p > MAX_TEMPORAL_PRECISION { DeclaredTemporal::ExcessPrecision }
    else {
        let unit = if precision matches Some(p) && p >= 7 { TemporalUnit::Nanosecond } else { TemporalUnit::Microsecond };
        match syntax {
            TemporalSyntax::Time(_) => DeclaredTemporal::Time(unit),
            TemporalSyntax::Timestamp(true) => DeclaredTemporal::Utc(unit),
            TemporalSyntax::Timestamp(false) => DeclaredTemporal::Local(unit),
            TemporalSyntax::Duration => DeclaredTemporal::Duration(unit),
        }
    },
))]
pub(crate) fn declared_temporal(syntax: TemporalSyntax, precision: Option<u64>) -> DeclaredTemporal {
    use DeclaredTemporal as D;
    match (syntax, temporal_precision_unit(precision)) {
        (TemporalSyntax::Time(true), _) => D::ZonedTime,
        (_, None) => D::ExcessPrecision,
        (TemporalSyntax::Time(false), Some(unit)) => D::Time(unit),
        (TemporalSyntax::Timestamp(true), Some(unit)) => D::Utc(unit),
        (TemporalSyntax::Timestamp(false), Some(unit)) => D::Local(unit),
        (TemporalSyntax::Duration, Some(unit)) => D::Duration(unit),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CustomType<'a> { Text, Row, Unknown(&'a str), Qualified }

/// Only a single normalized identifier can designate a built-in text alias.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match name {
        None => CustomType::Qualified,
        Some(word) => if word@ == "bpchar"@ || word@ == "name"@ { CustomType::Text }
            else if word@ == "row"@ { CustomType::Row }
            else { CustomType::Unknown(word) },
    },
))]
pub(crate) fn custom_type(name: Option<&str>) -> CustomType<'_> {
    let Some(word) = name else { return CustomType::Qualified };
    if word == "bpchar" || word == "name" { return CustomType::Text; }
    if word == "row" { return CustomType::Row; }
    CustomType::Unknown(word)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn declarations_preserve_error_priority_and_storage() {
    use DeclaredTemporal as D;
    use TemporalSyntax::{Time, Timestamp, Duration};
    use TemporalUnit::{Microsecond, Nanosecond};
    assert_eq!(float_width(None), Ok(FloatWidth::Double));
    assert_eq!(float_width(Some(0)), Err(0));
    assert_eq!(float_width(Some(1)), Ok(FloatWidth::Single));
    assert_eq!(float_width(Some(24)), Ok(FloatWidth::Single));
    assert_eq!(float_width(Some(25)), Ok(FloatWidth::Double));
    assert_eq!(float_width(Some(53)), Ok(FloatWidth::Double));
    assert_eq!(float_width(Some(54)), Err(54));
    assert_eq!(sql_decimal_spec(Some(65), Some(-1)), Err(DecimalIssue::Precision(65)));
    assert_eq!(sql_decimal_spec(Some(64), Some(-1)), Err(DecimalIssue::NegativeScale));
    assert_eq!(sql_decimal_spec(None, Some(i64::MAX)), Err(DecimalIssue::ScaleOverflow));
    assert_eq!(sql_decimal_spec(Some(33), None), Ok((33, 0, 256)));
    assert_eq!(declared_temporal(Time(true), Some(10)), D::ZonedTime);
    assert_eq!(declared_temporal(Time(false), Some(10)), D::ExcessPrecision);
    assert_eq!(declared_temporal(Time(false), None), D::Time(Microsecond));
    assert_eq!(declared_temporal(Timestamp(false), Some(6)), D::Local(Microsecond));
    assert_eq!(declared_temporal(Timestamp(true), Some(7)), D::Utc(Nanosecond));
    assert_eq!(declared_temporal(Duration, Some(9)), D::Duration(Nanosecond));
    assert_eq!(custom_type(None), CustomType::Qualified);
    assert_eq!(custom_type(Some("row")), CustomType::Row);
    assert_eq!(custom_type(Some("bpchar")), CustomType::Text);
    assert_eq!(custom_type(Some("name")), CustomType::Text);
    assert_eq!(custom_type(Some("Name")), CustomType::Unknown("Name"));
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TemporalTarget<T> { Time, Local, Session, Explicit(T), Duration }

/// Both zoned spellings yield a timestamp. An explicit zone overrides the session only there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == match syntax {
        TemporalSyntax::Time(false) => TemporalTarget::Time,
        TemporalSyntax::Timestamp(false) => TemporalTarget::Local,
        TemporalSyntax::Duration => TemporalTarget::Duration,
        TemporalSyntax::Time(true) | TemporalSyntax::Timestamp(true) => match zone {
            None => TemporalTarget::Session,
            Some(name) => TemporalTarget::Explicit(name),
        },
    },
    out.1 is Nanosecond <==> (precision matches Some(n) && n > 6),
    out.1 is Microsecond <==> (precision is None || (precision matches Some(n) && n <= 6)),
))]
pub(crate) fn temporal_target<T>(
    syntax: TemporalSyntax, precision: Option<u64>, zone: Option<T>,
) -> (TemporalTarget<T>, TemporalUnit) {
    use TemporalTarget as Target;
    let target = match syntax {
        TemporalSyntax::Time(false) => Target::Time,
        TemporalSyntax::Timestamp(false) => Target::Local,
        TemporalSyntax::Duration => Target::Duration,
        TemporalSyntax::Time(true) | TemporalSyntax::Timestamp(true) => match zone {
            Some(name) => Target::Explicit(name),
            None => Target::Session,
        },
    };
    (target, cast_precision_unit(precision))
}

/// Whether an interval cast qualifier with an explicit fractional precision includes a `SECOND` field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!has_precision || start_is_second || end_is_second),
))]
pub(crate) fn interval_precision_allowed(
    has_precision: bool,
    start_is_second: bool,
    end_is_second: bool,
) -> bool {
    !has_precision || start_is_second || end_is_second
}

/// Qualified interval casts default to six fractional digits. An explicit zero stays zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match written {
        None => Some(6u64),
        Some(n) => if start_second || end_second { Some(n) } else { None },
    },
))]
pub(crate) fn interval_digits(written: Option<u64>, start_second: bool, end_second: bool) -> Option<u64> {
    if !interval_precision_allowed(written.is_some(), start_second, end_second) {
        return None;
    }
    match written {
        Some(n) => Some(n),
        None => Some(6),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn temporal_targets_preserve_written_zones_only_for_zoned_casts() {
    use TemporalSyntax::*;
    use TemporalTarget as Target;
    use TemporalUnit::*;
    for kind in [Time(true), Timestamp(true)] {
        assert_eq!(temporal_target::<u8>(kind, None, None), (Target::Session, Microsecond));
        assert_eq!(temporal_target(kind, Some(7), Some(4)), (Target::Explicit(4), Nanosecond));
    }
    assert_eq!(temporal_target(Time(false), Some(6), Some(4)), (Target::Time, Microsecond));
    assert_eq!(temporal_target(Timestamp(false), Some(9), Some(4)), (Target::Local, Nanosecond));
    assert_eq!(temporal_target(Duration, Some(0), Some(4)), (Target::Duration, Microsecond));
    assert_eq!(interval_digits(None, false, false), Some(6));
    assert_eq!(interval_digits(Some(0), false, false), None);
    assert_eq!(interval_digits(Some(0), true, false), Some(0));
    assert_eq!(interval_digits(Some(u64::MAX), false, true), Some(u64::MAX));
}

/// Whether a SQL `OVERLAPS` call has at least two period operands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> period_count >= 2))]
pub(crate) fn overlaps_arity_valid(period_count: usize) -> bool {
    period_count >= 2
}

/// Validates SQL window inheritance rules against a named base window specification.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is HasPartitionBy <==> has_partition_by,
    out is OverridesOrderBy <==> (!has_partition_by && has_order_by && base_has_order_by),
    out is BaseHasFrame <==> (!has_partition_by && !(has_order_by && base_has_order_by) && base_has_frame),
    out is Ok <==> (!has_partition_by && !(has_order_by && base_has_order_by) && !base_has_frame),
))]
pub(crate) fn derived_window_valid(
    has_partition_by: bool,
    has_order_by: bool,
    base_has_order_by: bool,
    base_has_frame: bool,
) -> DerivedWindowVerdict {
    if has_partition_by {
        DerivedWindowVerdict::HasPartitionBy
    } else if has_order_by && base_has_order_by {
        DerivedWindowVerdict::OverridesOrderBy
    } else if base_has_frame {
        DerivedWindowVerdict::BaseHasFrame
    } else {
        DerivedWindowVerdict::Ok
    }
}

/// Whether two bound window groups share the same partition and sort specification and can be coalesced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_partition && same_order_len && all_orders_match && all_keys_match),
))]
pub(crate) fn window_append_compatible(
    same_partition: bool,
    same_order_len: bool,
    all_orders_match: bool,
    all_keys_match: bool,
) -> bool {
    same_partition && same_order_len && all_orders_match && all_keys_match
}

/// Validates `LEAD`/`LAG` argument count (`1..=3`, with `3` rejected as unsupported default) and null treatment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is BadArity <==> (arg_count == 0 || arg_count > 3),
    out is HasDefault <==> arg_count == 3,
    out is HasNullTreatment <==> ((arg_count == 1 || arg_count == 2) && has_null_treatment),
    out is Ok <==> ((arg_count == 1 || arg_count == 2) && !has_null_treatment),
))]
pub(crate) fn lead_lag_arity_verdict(arg_count: usize, has_null_treatment: bool) -> LeadLagVerdict {
    if arg_count == 0 || arg_count > 3 {
        LeadLagVerdict::BadArity
    } else if arg_count == 3 {
        LeadLagVerdict::HasDefault
    } else if has_null_treatment {
        LeadLagVerdict::HasNullTreatment
    } else {
        LeadLagVerdict::Ok
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction { Lead, Lag }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WindowKind { RowNumber, Offset(Direction), Unsupported }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WindowCall<T> {
    RowNumber,
    Offset { direction: Direction, value: T, offset: Option<T> },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WindowRefusal { Wildcard, RowNumberArguments, BadArity, HasDefault, HasNullTreatment, Unsupported }

/// COUNT(*) is recognized grammar even though aggregate windows are unsupported.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match value {
        Some(expr) => Ok(expr),
        None => if count { Err(WindowRefusal::Unsupported) } else { Err(WindowRefusal::Wildcard) },
    },
))]
pub(crate) fn window_argument<T>(value: Option<T>, count: bool) -> Result<T, WindowRefusal> {
    match value {
        Some(expr) => Ok(expr),
        None if count => Err(WindowRefusal::Unsupported),
        None => Err(WindowRefusal::Wildcard),
    }
}

/// Keep the value and optional offset in their original positions.
/// A third argument takes diagnostic priority over null treatment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match kind {
        WindowKind::RowNumber => if args@.len() == 0 && !treatment {
            Ok(WindowCall::RowNumber)
        } else {
            Err(WindowRefusal::RowNumberArguments)
        },
        WindowKind::Unsupported => Err(WindowRefusal::Unsupported),
        WindowKind::Offset(direction) =>
            if args@.len() == 0 || args@.len() > 3 { Err(WindowRefusal::BadArity) }
            else if args@.len() == 3 { Err(WindowRefusal::HasDefault) }
            else if treatment { Err(WindowRefusal::HasNullTreatment) }
            else { Ok(WindowCall::Offset {
                direction,
                value: args@[0],
                offset: if args@.len() == 1 { None } else { Some(args@[1]) },
            }) },
    },
))]
#[allow(clippy::indexing_slicing, reason = "The arity verdict admits one or two arguments and the second is read only at two.")]
pub(crate) fn window_call<T: Copy>(kind: WindowKind, args: &[T], treatment: bool) -> Result<WindowCall<T>, WindowRefusal> {
    match kind {
        WindowKind::RowNumber => {
            if args.is_empty() && !treatment { Ok(WindowCall::RowNumber) }
            else { Err(WindowRefusal::RowNumberArguments) }
        }
        WindowKind::Unsupported => Err(WindowRefusal::Unsupported),
        WindowKind::Offset(direction) => match lead_lag_arity_verdict(args.len(), treatment) {
            LeadLagVerdict::BadArity => Err(WindowRefusal::BadArity),
            LeadLagVerdict::HasDefault => Err(WindowRefusal::HasDefault),
            LeadLagVerdict::HasNullTreatment => Err(WindowRefusal::HasNullTreatment),
            LeadLagVerdict::Ok => {
                let offset = if args.len() == 2 { Some(args[1]) } else { None };
                Ok(WindowCall::Offset { direction, value: args[0], offset })
            }
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OrderRefusal { Ordinal, Subquery }

/// Window keys never refer to output positions and use the same null placement rules as ordinary sorts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if ordinal { Err(OrderRefusal::Ordinal) }
        else if subquery { Err(OrderRefusal::Subquery) }
        else { Ok((direction == Some(true), placement == Some(true) || (placement is None && direction == Some(true)))) },
))]
pub(crate) fn window_order(
    ordinal: bool, subquery: bool, direction: Option<bool>, placement: Option<bool>,
) -> Result<(bool, bool), OrderRefusal> {
    if ordinal { return Err(OrderRefusal::Ordinal); }
    if subquery { return Err(OrderRefusal::Subquery); }
    Ok(sort_flags(direction, placement))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn window_calls_preserve_payloads_and_prioritize_syntax_errors() {
    use WindowKind::*;
    assert_eq!(window_argument::<u8>(None, true), Err(WindowRefusal::Unsupported));
    assert_eq!(window_argument::<u8>(None, false), Err(WindowRefusal::Wildcard));
    assert_eq!(window_argument(Some(7), true), Ok(7));
    assert_eq!(window_call::<u8>(RowNumber, &[], false), Ok(WindowCall::RowNumber));
    assert_eq!(window_call(RowNumber, &[1], false), Err(WindowRefusal::RowNumberArguments));
    assert_eq!(window_call::<u8>(RowNumber, &[], true), Err(WindowRefusal::RowNumberArguments));
    assert_eq!(window_call(Unsupported, &[1], true), Err(WindowRefusal::Unsupported));
    for direction in [Direction::Lead, Direction::Lag] {
        let kind = Offset(direction);
        assert_eq!(window_call::<u8>(kind, &[], true), Err(WindowRefusal::BadArity));
        assert_eq!(window_call(kind, &[7], false), Ok(WindowCall::Offset { direction, value: 7, offset: None }));
        assert_eq!(window_call(kind, &[7, 0], false), Ok(WindowCall::Offset { direction, value: 7, offset: Some(0) }));
        assert_eq!(window_call(kind, &[7, 1], true), Err(WindowRefusal::HasNullTreatment));
        assert_eq!(window_call(kind, &[7, 1, 2], true), Err(WindowRefusal::HasDefault));
        assert_eq!(window_call(kind, &[7, 1, 2, 3], true), Err(WindowRefusal::BadArity));
    }
    assert_eq!(window_order(true, true, None, None), Err(OrderRefusal::Ordinal));
    assert_eq!(window_order(false, true, None, None), Err(OrderRefusal::Subquery));
    assert_eq!(window_order(false, false, Some(true), None), Ok((true, true)));
    assert_eq!(window_order(false, false, Some(true), Some(false)), Ok((true, false)));
}

/// A LEAD or LAG offset must fit a signed position even when the partition is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (offset <= 9223372036854775807),
))]
// lean-link: window_target = RTDB.Query.Aggregates.offsetFits
pub(crate) fn offset_fits(offset: u64) -> bool {
    offset <= i64::MAX as u64
}

/// Omission advances by one, while an explicit zero reads the current row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match written {
        None => Some(1u64),
        Some(n) => if n <= i64::MAX { Some(n) } else { None },
    },
))]
pub(crate) fn window_offset(written: Option<u64>) -> Option<u64> {
    match written {
        None => Some(1),
        Some(n) => if offset_fits(n) { Some(n) } else { None },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn omitted_zero_and_unrepresentable_offsets_are_distinct() {
    assert_eq!(window_offset(None), Some(1));
    assert_eq!(window_offset(Some(0)), Some(0));
    let last = i64::MAX as u64;
    assert_eq!(window_offset(Some(last)), Some(last));
    assert_eq!(window_offset(Some(last + 1)), None);
    assert_eq!(window_offset(Some(u64::MAX)), None);
}

/// Converts a 1-based SQL parameter index (`$1`, `$2`, ...) to its 0-based slot index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(z) ==> (index matches Some(one) && one >= 1 && z == one - 1),
    out is None <==> (index is None || index == Some(0usize)),
))]
pub(crate) fn parameter_one_based_to_zero_based(index: Option<usize>) -> Option<usize> {
    match index {
        Some(one) if one >= 1 => Some(one - 1),
        _ => None,
    }
}

/// Look up the declaration at the slot used by the plan.
/// An undeclared parameter keeps the slot and takes the untyped marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|slot: usize| #[trigger] call_requires(declared, (slot,)),
    ensures
        out is None <==> (index is None || index == Some(0usize)),
        out matches Some((slot, ty)) ==> (index matches Some(one) && one == slot + 1)
            && (call_ensures(declared, (slot,), Some(ty))
                || (ty == untyped && call_ensures(declared, (slot,), None::<T>))),
))]
pub(crate) fn parameter_binding_step<T, F: FnOnce(usize) -> Option<T>>(
    index: Option<usize>, declared: F, untyped: T,
) -> Option<(usize, T)> {
    let slot = parameter_one_based_to_zero_based(index)?;
    let ty = match declared(slot) {
        Some(ty) => ty,
        None => untyped,
    };
    Some((slot, ty))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn parameters_read_their_zero_based_slot_only_after_validation() {
    for index in [None, Some(0)] {
        assert_eq!(parameter_binding_step(index, |_| panic!(), 0), None);
    }
    assert_eq!(parameter_binding_step(Some(1), |i| [7, 9].get(i).copied(), 0), Some((0, 7)));
    assert_eq!(parameter_binding_step(Some(2), |i| [7, 9].get(i).copied(), 0), Some((1, 9)));
    assert_eq!(parameter_binding_step(Some(3), |i| [7, 9].get(i).copied(), 0), Some((2, 0)));
}

/// Only this exact token after a minus bypasses the positive i64 parser.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> digits@ == "9223372036854775808"@,
))]
pub(crate) fn minimum_magnitude(digits: &str) -> bool {
    digits == "9223372036854775808"
}

/// Only unary minus can absorb the one magnitude outside the positive i64 range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match digits {
        Some(token) if minus && token@ == "9223372036854775808"@ => Some(i64::MIN),
        _ => None,
    },
))]
pub(crate) fn minimum_literal_step(minus: bool, digits: Option<&str>) -> Option<i64> {
    let token = digits?;
    if minus && minimum_magnitude(token) { Some(i64::MIN) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_minus_can_absorb_the_unsigned_minimum_token() {
    let token = Some("9223372036854775808");
    assert_eq!(minimum_literal_step(true, token), Some(i64::MIN));
    assert_eq!(minimum_literal_step(false, token), None);
    assert_eq!(minimum_literal_step(true, Some("9223372036854775807")), None);
    assert_eq!(minimum_literal_step(true, None), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_the_unsigned_magnitude_of_the_signed_minimum_is_special() {
    assert!(minimum_magnitude("9223372036854775808"));
    assert!(!minimum_magnitude("9223372036854775807"));
    assert!(!minimum_magnitude("9223372036854775809"));
    assert!(!minimum_magnitude("09223372036854775808"));
    assert!(!minimum_magnitude("-9223372036854775808"));
}

/// Whether a SQL binary hex literal has an even number of hex characters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> len % 2 == 0))]
pub(crate) fn hex_literal_len_valid(len: usize) -> bool {
    len % 2 == 0
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn hex_value(byte: u8) -> int {
    if 48 <= byte <= 57 { byte - 48 }
    else if 65 <= byte <= 70 { byte - 55 }
    else if 97 <= byte <= 102 { byte - 87 }
    else { -1 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> hex_value(byte) >= 0,
    out matches Some(value) ==> value == hex_value(byte) && value < 16,
))]
fn hex_digit_step(byte: u8) -> Option<u8> {
    if b'0' <= byte && byte <= b'9' {
        Some(byte - b'0')
    } else if b'A' <= byte && byte <= b'F' {
        Some(byte - b'A' + 10)
    } else if b'a' <= byte && byte <= b'f' {
        Some(byte - b'a' + 10)
    } else {
        None
    }
}

/// Each pair is an unsigned radix-16 integer, so a leading plus takes the high digit's place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (high == b'+' || hex_value(high) >= 0) && hex_value(low) >= 0,
    out matches Some(value) ==> value == (if high == b'+' { 0 } else { 16 * hex_value(high) }) + hex_value(low),
))]
pub(crate) fn hex_pair_step(high: u8, low: u8) -> Option<u8> {
    let upper = if high == b'+' { 0 } else { hex_digit_step(high)? };
    let lower = hex_digit_step(low)?;
    Some(upper * 16 + lower)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn binary_pairs_agree_with_unsigned_radix_parsing_for_every_byte_pair() {
    for pair in 0..=u16::MAX {
        let bytes = pair.to_be_bytes();
        let expected = std::str::from_utf8(&bytes).ok().and_then(|text| u8::from_str_radix(text, 16).ok());
        assert_eq!(hex_pair_step(bytes[0], bytes[1]), expected, "{bytes:?}");
    }
}

/// Whether SQL arithmetic operands require widening `REAL` (`F32`) to `DOUBLE` (`F64`) when mixed with an integer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((left_real && right_int) || (left_int && right_real)),
))]
pub(crate) fn arithmetic_needs_real_widening(
    left_real: bool,
    left_int: bool,
    right_real: bool,
    right_int: bool,
) -> bool {
    (left_real && right_int) || (left_int && right_real)
}

/// Widen just the REAL-bearing sides when either can meet an integer on the other side.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> (left_real && (right_int || (left_int && right_real))),
    out.1 <==> (right_real && (left_int || (right_int && left_real))),
))]
pub(crate) fn widening_step(left_real: bool, left_int: bool, right_real: bool, right_int: bool) -> (bool, bool) {
    if arithmetic_needs_real_widening(left_real, left_int, right_real, right_int) {
        (left_real, right_real)
    } else {
        (false, false)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn mixed_arithmetic_widens_each_real_bearing_side() {
    assert_eq!(widening_step(true, false, false, true), (true, false));
    assert_eq!(widening_step(false, true, true, false), (false, true));
    assert_eq!(widening_step(true, true, true, false), (true, true));
    assert_eq!(widening_step(true, false, true, false), (false, false));
    assert_eq!(widening_step(false, true, false, true), (false, false));
}

/// Apply the sign before narrowing so the magnitude of i64::MIN is legal only under minus.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> n as int == if negative { -(value as int) } else { value as int },
    out is None <==> (if negative {
        value < -(i64::MAX as int) || value > -(i64::MIN as int)
    } else {
        value < i64::MIN as int || value > i64::MAX as int
    }),
))]
pub(crate) fn signed_i64_literal(value: i128, negative: bool) -> Option<i64> {
    if negative {
        if value < -(i64::MAX as i128) || value > -(i64::MIN as i128) {
            return None;
        }
        Some((-value) as i64)
    } else if value < i64::MIN as i128 || value > i64::MAX as i128 {
        None
    } else {
        Some(value as i64)
    }
}

/// An even, nonempty chain still negates its operand once before restoring the sign.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IndexSigns { Bare, Odd, Even }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Even <==> signs is Odd,
    out is Odd <==> !(signs is Odd),
))]
pub(crate) fn with_minus(signs: IndexSigns) -> IndexSigns {
    match signs {
        IndexSigns::Odd => IndexSigns::Even,
        IndexSigns::Bare | IndexSigns::Even => IndexSigns::Odd,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (value == i64::MIN && !(signs is Bare)),
    out matches Some(index) ==> index as int == if signs is Odd { -(value as int) } else { value as int },
))]
pub(crate) fn signed_index(signs: IndexSigns, value: i64) -> Option<i64> {
    match signs {
        IndexSigns::Bare => Some(value),
        IndexSigns::Odd => signed_i64_literal(value as i128, true),
        IndexSigns::Even => if value == i64::MIN { None } else { Some(value) },
    }
}

/// An immediately following magnitude of 2^63 consumes this minus as part of the literal.
/// Only outer signs remain to be applied to that value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> immediate_minimum,
    out matches Some(next) ==> (next is Even <==> signs is Odd),
    out matches Some(next) ==> (next is Odd <==> !(signs is Odd)),
))]
pub(crate) fn path_minus(signs: IndexSigns, immediate_minimum: bool) -> Option<IndexSigns> {
    if immediate_minimum { None } else { Some(with_minus(signs)) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PathStep<T> { Field(T), Index(i64) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PathRefusal { NonLiteral, Overflow }

/// A field takes no minus, even a pair that would cancel on an integer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match literal {
        None => Err(PathRefusal::NonLiteral),
        Some(PathStep::Field(name)) => if signs is Bare {
            Ok(PathStep::Field(name))
        } else {
            Err(PathRefusal::NonLiteral)
        },
        Some(PathStep::Index(n)) => if n == i64::MIN && !(signs is Bare) {
            Err(PathRefusal::Overflow)
        } else if signs is Odd {
            Ok(PathStep::Index((-(n as int)) as i64))
        } else {
            Ok(PathStep::Index(n))
        },
    },
))]
pub(crate) fn signed_path<T>(signs: IndexSigns, literal: Option<PathStep<T>>) -> Result<PathStep<T>, PathRefusal> {
    match literal {
        Some(PathStep::Field(name)) if matches!(signs, IndexSigns::Bare) => Ok(PathStep::Field(name)),
        Some(PathStep::Index(n)) => match signed_index(signs, n) {
            Some(index) => Ok(PathStep::Index(index)),
            None => Err(PathRefusal::Overflow),
        },
        Some(PathStep::Field(_)) | None => Err(PathRefusal::NonLiteral),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn json_signs_preserve_only_bare_fields_and_report_integer_overflow_separately() {
    use IndexSigns::*;
    use PathRefusal::*;
    use PathStep::*;
    assert_eq!(signed_path(Bare, Some(Field("Key"))), Ok(Field("Key")));
    assert!(matches!(path_minus(Bare, false), Some(Odd)));
    assert!(matches!(path_minus(Odd, false), Some(Even)));
    assert!(path_minus(Even, true).is_none());
    for signs in [Odd, Even] {
        assert_eq!(signed_path(signs, Some(Field("Key"))), Err(NonLiteral));
        assert_eq!(signed_path::<()>(signs, Some(Index(i64::MIN))), Err(Overflow));
    }
    assert_eq!(signed_path::<()>(Bare, None), Err(NonLiteral));
    assert_eq!(signed_path::<()>(Odd, Some(Index(7))), Ok(Index(-7)));
    assert_eq!(signed_path::<()>(Even, Some(Index(7))), Ok(Index(7)));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_intermediate_index_overflow_survives_an_even_number_of_signs() {
    let bare = IndexSigns::Bare;
    let odd = with_minus(bare);
    let even = with_minus(odd);
    assert_eq!(signed_index(bare, i64::MIN), Some(i64::MIN));
    assert_eq!(signed_index(odd, i64::MIN), None);
    assert_eq!(signed_index(even, i64::MIN), None);
    assert_eq!(signed_index(even, i64::MAX), Some(i64::MAX));
    assert_eq!(signed_index(with_minus(even), i64::MAX), Some(-i64::MAX));
}

/// Whether two operands can pair distinct byte-buffer kinds (`Utf8=1`, `Keyword=2`, `Uuid=4`, `Binary=8`).
/// Unknown (`Nothing`) types may take any kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (left_unknown && right_unknown) ==> out,
    (left_unknown && !right_unknown) ==> (out <==> right_mask != 0),
    (!left_unknown && right_unknown) ==> (out <==> left_mask != 0),
    (!left_unknown && !right_unknown) ==> (out <==> (
        ((left_mask & 1u8) != 0 && (right_mask & 14u8) != 0)
        || ((left_mask & 2u8) != 0 && (right_mask & 13u8) != 0)
        || ((left_mask & 4u8) != 0 && (right_mask & 11u8) != 0)
        || ((left_mask & 8u8) != 0 && (right_mask & 7u8) != 0)
    )),
))]
pub(crate) fn mixes_byte_kind_masks(
    left_unknown: bool,
    left_mask: u8,
    right_unknown: bool,
    right_mask: u8,
) -> bool {
    if left_unknown && right_unknown {
        true
    } else if left_unknown {
        right_mask != 0
    } else if right_unknown {
        left_mask != 0
    } else {
        ((left_mask & 1u8) != 0 && (right_mask & 14u8) != 0)
            || ((left_mask & 2u8) != 0 && (right_mask & 13u8) != 0)
            || ((left_mask & 4u8) != 0 && (right_mask & 11u8) != 0)
            || ((left_mask & 8u8) != 0 && (right_mask & 7u8) != 0)
    }
}

/// Determines which literal kind is permitted at argument `index` of a `REGEXP_REPLACE` call of length `arity`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is StringOnly <==> (!is_negative && (index <= 2 || (arity > 0 && index == arity - 1 && arity != 5))),
    out is IntegerOnly <==> (!(!is_negative && (index <= 2 || (arity > 0 && index == arity - 1 && arity != 5))) && index > 2 && index < 5),
    out is Rejected <==> (!(!is_negative && (index <= 2 || (arity > 0 && index == arity - 1 && arity != 5))) && !(index > 2 && index < 5)),
))]
pub(crate) fn regexp_replace_arg_kind(
    index: usize,
    arity: usize,
    is_negative: bool,
) -> RegexpArgKind {
    if !is_negative && (index <= 2 || (arity > 0 && index == arity - 1 && arity != 5)) {
        RegexpArgKind::StringOnly
    } else if index > 2 && index < 5 {
        RegexpArgKind::IntegerOnly
    } else {
        RegexpArgKind::Rejected
    }
}

/// Whether an `IN (...)` list lowers via a subquery rather than inline comparisons.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (len > IN_LIST_INLINE_LIMIT || any_row_constructor),
))]
pub(crate) fn in_list_uses_subquery(len: usize, any_row_constructor: bool) -> bool {
    len > IN_LIST_INLINE_LIMIT || any_row_constructor
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SubquerySite {
    Direct,
    List { len: usize, has_row: bool },
    Other,
}

/// Inline lists still need a walk of their children.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(descend, ()),
    ensures match site {
        SubquerySite::Direct => out,
        SubquerySite::List { len, has_row } => if len > IN_LIST_INLINE_LIMIT || has_row {
            out
        } else {
            call_ensures(descend, (), out)
        },
        SubquerySite::Other => call_ensures(descend, (), out),
    },
))]
pub(crate) fn subquery_step<F: FnOnce() -> bool>(site: SubquerySite, descend: F) -> bool {
    match site {
        SubquerySite::Direct => true,
        SubquerySite::List { len, has_row } => in_list_uses_subquery(len, has_row) || descend(),
        SubquerySite::Other => descend(),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ListRefusal { Subquery, Window, Aggregate }

/// Descendant subqueries take precedence over a disallowed call at the root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !subquery && !window ==> call_requires(aggregate, ()),
    ensures match out {
        Err(ListRefusal::Subquery) => subquery,
        Err(ListRefusal::Window) => !subquery && window,
        Err(ListRefusal::Aggregate) => !subquery && !window && call_ensures(aggregate, (), true),
        Ok(()) => !subquery && !window && call_ensures(aggregate, (), false),
    },
))]
pub(crate) fn in_list_item_step<F: FnOnce() -> bool>(
    subquery: bool, window: bool, aggregate: F,
) -> Result<(), ListRefusal> {
    if subquery { return Err(ListRefusal::Subquery); }
    if window { return Err(ListRefusal::Window); }
    if aggregate() { return Err(ListRefusal::Aggregate); }
    Ok(())
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn subquery_walk_checks_inline_children_and_stops_at_relational_forms() {
    use SubquerySite::*;
    assert!(subquery_step(Direct, || panic!()));
    assert!(subquery_step(List { len: 9, has_row: false }, || panic!()));
    assert!(subquery_step(List { len: 1, has_row: true }, || panic!()));
    for nested in [false, true] {
        assert_eq!(subquery_step(List { len: 8, has_row: false }, || nested), nested);
        assert_eq!(subquery_step(Other, || nested), nested);
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn in_list_rejects_subqueries_before_windows_before_aggregates() {
    use ListRefusal::*;
    assert!(matches!(in_list_item_step(true, true, || panic!()), Err(Subquery)));
    assert!(matches!(in_list_item_step(false, true, || panic!()), Err(Window)));
    assert!(matches!(in_list_item_step(false, false, || true), Err(Aggregate)));
    assert!(in_list_item_step(false, false, || false).is_ok());
}

/// Only a single nonempty statement carries a range into the extended-protocol parser.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match first {
        None => ExtendedShape::Empty,
        Some((range, prepare)) => if has_second { ExtendedShape::Multiple }
            else if prepare { ExtendedShape::Prepare(range) }
            else { ExtendedShape::Ordinary(range) },
    },
))]
pub(crate) fn extended_batch_shape<T>(first: Option<(T, bool)>, has_second: bool) -> ExtendedShape<T> {
    match first {
        None => ExtendedShape::Empty,
        Some(_) if has_second => ExtendedShape::Multiple,
        Some((range, true)) => ExtendedShape::Prepare(range),
        Some((range, false)) => ExtendedShape::Ordinary(range),
    }
}

/// Simple batches permit a single trailing delimiter and require a body before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (tokens == 0 || (trailing && tokens == 1)),
    out matches Some(n) ==> (0 < n <= tokens && n + (if trailing { 1int } else { 0int }) == tokens),
))]
pub(crate) fn batch_body(tokens: usize, trailing: bool) -> Option<usize> {
    if tokens == 0 || (trailing && tokens == 1) {
        None
    } else if trailing {
        Some(tokens - 1)
    } else {
        Some(tokens)
    }
}

/// Advance over one nonempty range and, only between ranges, its separator.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (len > 0 && start + len <= tokens),
    out matches Some(next) ==> (start < next <= tokens),
    out matches Some(next) ==> next == start + len + (if start + len < tokens { 1int } else { 0int }),
))]
pub(crate) fn batch_advance(start: usize, len: usize, tokens: usize) -> Option<usize> {
    if len == 0 || start > tokens || len > tokens - start {
        return None;
    }
    let end = start + len;
    Some(if end == tokens { end } else { end + 1 })
}

/// One statement consumes a nonempty token range and reserves exactly its source span.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (len > 0 && cursor + len <= tokens && start <= end <= source),
    out matches Some((bytes, next)) ==> (
        start + bytes == end && bytes <= source && cursor < next <= tokens
        && next == cursor + len + (if cursor + len < tokens { 1int } else { 0int })
    ),
))]
pub(crate) fn batch_range(
    cursor: usize, len: usize, tokens: usize, start: usize, end: usize, source: usize,
) -> Option<(usize, usize)> {
    if start > end || end > source {
        return None;
    }
    match batch_advance(cursor, len, tokens) {
        Some(next) => Some((end - start, next)),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn extended_ranges_preserve_the_only_statement_and_simple_ranges_stop_at_the_end() {
    use ExtendedShape::*;
    assert_eq!(extended_batch_shape::<u8>(None, false), Empty);
    assert_eq!(extended_batch_shape(Some((7, false)), false), Ordinary(7));
    assert_eq!(extended_batch_shape(Some((7, true)), false), Prepare(7));
    assert_eq!(extended_batch_shape(Some((7, true)), true), Multiple);
    assert_eq!(batch_body(0, false), None);
    assert_eq!(batch_body(1, true), None);
    assert_eq!(batch_body(4, true), Some(3));
    assert_eq!(batch_body(3, false), Some(3));
    assert_eq!(batch_advance(0, 1, 3), Some(2));
    assert_eq!(batch_advance(2, 1, 3), Some(3));
    assert_eq!(batch_advance(2, 0, 3), None);
    assert_eq!(batch_advance(usize::MAX - 1, 1, usize::MAX), Some(usize::MAX));
    assert_eq!(batch_advance(usize::MAX, 1, usize::MAX), None);
}

/// The immediate child has its own layer exactly when another PREPARE follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> current_layer + 1 < total_layers,
    out matches Some(layer) ==> (layer == current_layer + 1 && layer < total_layers),
))]
pub(crate) fn prepare_child_layer(current_layer: usize, total_layers: usize) -> Option<usize> {
    if current_layer < usize::MAX && current_layer + 1 < total_layers {
        Some(current_layer + 1)
    } else {
        None
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn each_batch_range_charges_its_own_bytes_and_prepare_steps_exactly_one_layer() {
    assert_eq!(batch_range(0, 2, 5, 3, 10, 21), Some((7, 3)));
    assert_eq!(batch_range(3, 2, 5, 13, 21, 21), Some((8, 5)));
    assert_eq!(batch_range(3, 3, 5, 13, 21, 21), None);
    assert_eq!(batch_range(0, 2, 5, 10, 3, 21), None);
    assert_eq!(batch_range(0, 2, 5, 3, 22, 21), None);
    assert_eq!(batch_range(0, 1, 1, 0, usize::MAX, usize::MAX), Some((usize::MAX, 1)));
    assert_eq!(prepare_child_layer(0, 3), Some(1));
    assert_eq!(prepare_child_layer(1, 3), Some(2));
    assert_eq!(prepare_child_layer(2, 3), None);
    assert_eq!(prepare_child_layer(usize::MAX, usize::MAX), None);
}

/// Resolves the fractional second precision of a qualified SQL `INTERVAL` literal, defaulting to `6`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (start_is_second && !has_trailing && leading_prec is Some && frac_prec is None) ==> out == leading_prec,
    (leading_prec is None && frac_prec is Some) ==> out == frac_prec,
    (leading_prec is None && frac_prec is None) ==> out == Some(6u64),
    (leading_prec is Some && !(start_is_second && !has_trailing && frac_prec is None)) ==> out is None,
))]
pub(crate) fn interval_literal_fractional(
    start_is_second: bool,
    has_trailing: bool,
    leading_prec: Option<u64>,
    frac_prec: Option<u64>,
) -> Option<u64> {
    match (start_is_second, has_trailing, leading_prec, frac_prec) {
        (true, false, Some(p), None) => Some(p),
        (_, _, None, Some(p)) => Some(p),
        (_, _, None, None) => Some(6),
        _ => None,
    }
}

/// Whether a terminal error bypasses accumulated SQL planning diagnostics.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (has_terminal && (!terminal_is_caller_error || terminal_stands_alone)),
))]
pub(crate) fn report_bypassed(
    has_terminal: bool,
    terminal_is_caller_error: bool,
    terminal_stands_alone: bool,
) -> bool {
    has_terminal && (!terminal_is_caller_error || terminal_stands_alone)
}

/// An ordinal indexes the visible output, even when binding earlier keys added hidden fields.
/// Only an expression without an ordinal may continue to ordinary name resolution.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match position {
        None => out == Ok::<Option<&T>, usize>(None),
        Some(i) => match out {
            Ok(Some(field)) => i < fields@.len() && *field == fields@[i as int],
            Ok(None) => false,
            Err(index) => i >= fields@.len() && index == i,
        },
    },
))]
pub(crate) fn order_field_step<T>(position: Option<usize>, fields: &[T]) -> Result<Option<&T>, usize> {
    match position {
        None => Ok(None),
        Some(i) if i < fields.len() => Ok(Some(&fields[i])),
        Some(i) => Err(i),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_out_of_range_order_key_never_falls_back_to_an_expression() {
    let fields = [7, 11];
    assert_eq!(order_field_step(None, &fields), Ok(None));
    assert_eq!(order_field_step(Some(0), &fields), Ok(Some(&7)));
    assert_eq!(order_field_step(Some(1), &fields), Ok(Some(&11)));
    assert_eq!(order_field_step(Some(2), &fields), Err(2));
    assert_eq!(order_field_step(Some(usize::MAX), &fields), Err(usize::MAX));
    assert_eq!(order_field_step::<u8>(Some(0), &[]), Err(0));
}

/// SQL orders ascending by default. An explicit NULLS clause overrides either direction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> direction == Some(true),
    out.1 <==> (placement == Some(true) || (placement is None && out.0)),
))]
pub(crate) fn sort_flags(direction: Option<bool>, placement: Option<bool>) -> (bool, bool) {
    let descending = match direction {
        Some(value) => value,
        None => false,
    };
    let nulls_first = match placement {
        Some(first) => first,
        None => descending,
    };
    (descending, nulls_first)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn explicit_null_placement_overrides_both_sort_directions() {
    for direction in [None, Some(false), Some(true)] {
        let descending = direction == Some(true);
        assert_eq!(sort_flags(direction, None), (descending, descending));
        assert_eq!(sort_flags(direction, Some(false)), (descending, false));
        assert_eq!(sort_flags(direction, Some(true)), (descending, true));
    }
}

/// Classification before Rust parses the payload. A point needs digits on both sides.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NumericShape {
    Integer,
    Float,
    MissingDigits,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is MissingDigits <==> (leading_point || trailing_point || point_before_exponent),
    out is Float <==> (!leading_point && !trailing_point && !point_before_exponent && has_marker),
    out is Integer <==> (!leading_point && !trailing_point && !point_before_exponent && !has_marker),
))]
pub(crate) fn numeric_shape(
    leading_point: bool,
    trailing_point: bool,
    point_before_exponent: bool,
    has_marker: bool,
) -> NumericShape {
    if leading_point || trailing_point || point_before_exponent {
        NumericShape::MissingDigits
    } else if has_marker {
        NumericShape::Float
    } else {
        NumericShape::Integer
    }
}

/// Only unquoted, recognized single-part names belong to the window grammar.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!quoted && (implemented || reference || aggregate)),
))]
pub(crate) fn window_name_allowed(quoted: bool, implemented: bool, reference: bool, aggregate: bool) -> bool {
    !quoted && (implemented || reference || aggregate)
}

/// Frames take diagnostic priority over call modifiers, then argument modifiers.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WindowModifiers {
    Plain,
    Frame,
    UnsupportedCall,
    InvalidCall,
    UnsupportedArguments,
    InvalidArguments,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Frame <==> frame,
    out is UnsupportedCall <==> (!frame && aggregate && (filter || within_group)),
    out is InvalidCall <==> (!frame && !aggregate && (filter || within_group)),
    out is UnsupportedArguments <==> (
        !frame && !filter && !within_group && aggregate && (distinct || units || ordered)
    ),
    out is InvalidArguments <==> (
        !frame && !filter && !within_group && !aggregate && (distinct || units || ordered)
    ),
    out is Plain <==> (!frame && !filter && !within_group && !distinct && !units && !ordered),
))]
pub(crate) fn window_modifiers(
    aggregate: bool,
    frame: bool,
    filter: bool,
    within_group: bool,
    distinct: bool,
    units: bool,
    ordered: bool,
) -> WindowModifiers {
    if frame {
        WindowModifiers::Frame
    } else if filter || within_group {
        if aggregate { WindowModifiers::UnsupportedCall } else { WindowModifiers::InvalidCall }
    } else if distinct || units || ordered {
        if aggregate { WindowModifiers::UnsupportedArguments } else { WindowModifiers::InvalidArguments }
    } else {
        WindowModifiers::Plain
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn window_refusals_preserve_priority_and_grammar_class() {
    use WindowModifiers::*;
    assert!(!window_name_allowed(true, true, false, false));
    assert!(!window_name_allowed(false, false, false, false));
    assert!(window_name_allowed(false, false, true, false));
    assert_eq!(window_modifiers(true, true, true, true, true, true, true), Frame);
    assert_eq!(window_modifiers(true, false, true, false, true, false, false), UnsupportedCall);
    assert_eq!(window_modifiers(false, false, false, true, false, false, true), InvalidCall);
    assert_eq!(window_modifiers(true, false, false, false, false, true, false), UnsupportedArguments);
    assert_eq!(window_modifiers(false, false, false, false, false, false, true), InvalidArguments);
    assert_eq!(window_modifiers(false, false, false, false, false, false, false), Plain);
}

/// Only a single identifier can name a custom SQL scalar.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> parts@.len() == 1,
    out matches Some(part) ==> parts@.len() == 1 && *part == parts@[0],
))]
pub(crate) fn type_name_step<T>(parts: &[T]) -> Option<&T> {
    if parts.len() == 1 { Some(&parts[0]) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_custom_type_requires_exactly_one_identifier() {
    assert_eq!(type_name_step::<u8>(&[]), None);
    assert_eq!(type_name_step(&[7]), Some(&7));
    assert_eq!(type_name_step(&[7, 8]), None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is RowNumber <==> name@ == "row_number"@,
    (out == WindowKind::Offset(Direction::Lead)) <==> name@ == "lead"@,
    (out == WindowKind::Offset(Direction::Lag)) <==> name@ == "lag"@,
    out is Unsupported <==> name@ != "row_number"@ && name@ != "lead"@ && name@ != "lag"@,
))]
pub(crate) fn window_kind(name: &str) -> WindowKind {
    if name == "row_number" { WindowKind::RowNumber }
    else if name == "lead" { WindowKind::Offset(Direction::Lead) }
    else if name == "lag" { WindowKind::Offset(Direction::Lag) }
    else { WindowKind::Unsupported }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (descending == other_descending && first == other_first),
))]
pub(crate) fn same_sort_flags(descending: bool, first: bool, other_descending: bool, other_first: bool) -> bool {
    descending == other_descending && first == other_first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if local.len() == 0 { inherited } else { local },
))]
pub(crate) fn inherited_order<'a, T>(local: &'a [T], inherited: &'a [T]) -> &'a [T] {
    if local.is_empty() { inherited } else { local }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ModifierIssue { Unsupported(&'static str), Invalid(&'static str) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match modifiers {
        WindowModifiers::Plain => None,
        WindowModifiers::Frame => Some(ModifierIssue::Unsupported("Window frames are unsupported")),
        WindowModifiers::UnsupportedCall => Some(ModifierIssue::Unsupported("Window function modifiers")),
        WindowModifiers::UnsupportedArguments => Some(ModifierIssue::Unsupported("Window argument modifiers")),
        WindowModifiers::InvalidCall => Some(ModifierIssue::Invalid("Window function modifiers")),
        WindowModifiers::InvalidArguments => Some(ModifierIssue::Invalid("Window argument modifiers")),
    },
))]
pub(crate) fn modifier_issue(modifiers: WindowModifiers) -> Option<ModifierIssue> {
    use ModifierIssue::{Invalid, Unsupported};
    match modifiers {
        WindowModifiers::Plain => None,
        WindowModifiers::Frame => Some(Unsupported("Window frames are unsupported")),
        WindowModifiers::UnsupportedCall => Some(Unsupported("Window function modifiers")),
        WindowModifiers::UnsupportedArguments => Some(Unsupported("Window argument modifiers")),
        WindowModifiers::InvalidCall => Some(Invalid("Window function modifiers")),
        WindowModifiers::InvalidArguments => Some(Invalid("Window argument modifiers")),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WindowDiagnostic {
    Grammar(&'static str),
    Named,
    Unsupported,
    DefaultExpression,
    NullTreatment,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Named <==> refusal is RowNumberArguments,
    out is Unsupported <==> refusal is Unsupported,
    out is DefaultExpression <==> refusal is HasDefault,
    out is NullTreatment <==> refusal is HasNullTreatment,
    out matches WindowDiagnostic::Grammar(message) ==> message@ == if refusal is Wildcard {
        "A named or wildcard window function argument"@
    } else { "LEAD/LAG without one to three arguments"@ },
))]
pub(crate) fn window_diagnostic(refusal: WindowRefusal) -> WindowDiagnostic {
    match refusal {
        WindowRefusal::Wildcard => WindowDiagnostic::Grammar("A named or wildcard window function argument"),
        WindowRefusal::BadArity => WindowDiagnostic::Grammar("LEAD/LAG without one to three arguments"),
        WindowRefusal::RowNumberArguments => WindowDiagnostic::Named,
        WindowRefusal::Unsupported => WindowDiagnostic::Unsupported,
        WindowRefusal::HasDefault => WindowDiagnostic::DefaultExpression,
        WindowRefusal::HasNullTreatment => WindowDiagnostic::NullTreatment,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartitionIssue<E> { Syntax, Binding(E), NotColumn }

/// Never bind a partition key whose syntax is already inadmissible.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires reference ==> call_requires(bind, ()),
    ensures
        (out == Err(PartitionIssue::Syntax)) <==> !reference,
        out matches Ok(id) ==> call_ensures(bind, (), Ok::<Option<T>, E>(Some(id))),
        out matches Err(PartitionIssue::Binding(e)) ==> call_ensures(bind, (), Err::<Option<T>, E>(e)),
        out == Err(PartitionIssue::NotColumn) ==> call_ensures(bind, (), Ok::<Option<T>, E>(None)),
))]
pub(crate) fn partition_key<T, E, F: FnOnce() -> Result<Option<T>, E>>(
    reference: bool, bind: F,
) -> Result<T, PartitionIssue<E>> {
    if !reference { return Err(PartitionIssue::Syntax); }
    match bind() {
        Ok(Some(id)) => Ok(id),
        Ok(None) => Err(PartitionIssue::NotColumn),
        Err(e) => Err(PartitionIssue::Binding(e)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if text { "#>>"@ } else { "#>"@ },
))]
pub(crate) fn path_operator(text: bool) -> &'static str {
    if text { "#>>" } else { "#>" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (keyword matches Some(word) && word@ == "PREPARE"@),
))]
pub(crate) fn starts_prepare(keyword: Option<&str>) -> bool {
    match keyword {
        Some(word) => word == "PREPARE",
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if eof && count > 0 { (count - 1) as usize } else { count },
))]
pub(crate) fn before_eof(count: usize, eof: bool) -> usize {
    if eof && count > 0 { count - 1 } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (first, last) {
        (Some(start), Some(end)) => Some((start, end)),
        _ => None,
    },
))]
pub(crate) fn statement_bounds(first: Option<usize>, last: Option<usize>) -> Option<(usize, usize)> {
    match first {
        Some(start) => match last {
            Some(end) => Some((start, end)),
            None => None,
        },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match parsed { Ok(value) => value, Err(_) => null },
))]
pub(crate) fn admitted_value<T, E>(parsed: Result<T, E>, null: T) -> T {
    match parsed {
        Ok(value) => value,
        Err(_) => null,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_span && same_kind),
))]
pub(crate) fn same_literal(same_span: bool, same_kind: bool) -> bool {
    same_span && same_kind
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match cause { Some(message) => message@, None => "null"@ },
))]
pub(crate) fn parse_message(cause: Option<&str>) -> &str {
    match cause {
        Some(message) => message,
        None => "null",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !bypass && count > 0,
))]
pub(crate) fn emit_diagnostics(bypass: bool, count: usize) -> bool {
    !bypass && count > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> shape is Integer,
    out matches Some(token) ==> token == digits,
))]
pub(crate) fn ordinal_digits(shape: NumericShape, digits: &str) -> Option<&str> {
    match shape {
        NumericShape::Integer => Some(digits),
        NumericShape::Float | NumericShape::MissingDigits => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        shape is Integer ==> call_requires(integer, ()),
        shape is Float ==> call_requires(float, ()),
        shape is MissingDigits ==> call_requires(missing, ()),
    ensures
        shape is Integer ==> call_ensures(integer, (), out),
        shape is Float ==> call_ensures(float, (), out),
        shape is MissingDigits ==> call_ensures(missing, (), out),
))]
pub(crate) fn parse_numeric<T, I: FnOnce() -> T, F: FnOnce() -> T, M: FnOnce() -> T>(
    shape: NumericShape, integer: I, float: F, missing: M,
) -> T {
    match shape {
        NumericShape::Integer => integer(),
        NumericShape::Float => float(),
        NumericShape::MissingDigits => missing(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if precision is None && !zoned { Some(kind) } else { None },
))]
pub(crate) fn plain_temporal<T>(precision: Option<u64>, zoned: bool, kind: T) -> Option<T> {
    if precision.is_none() && !zoned { Some(kind) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn window_selection_preserves_inheritance_and_error_priority() {
    assert_eq!(window_kind("lead"), WindowKind::Offset(Direction::Lead));
    assert_eq!(window_kind("lag"), WindowKind::Offset(Direction::Lag));
    assert_eq!(window_kind("LEAD"), WindowKind::Unsupported);
    assert_eq!(inherited_order(&[], &[1]), &[1]);
    assert_eq!(inherited_order(&[2], &[1]), &[2]);
    assert!(!same_sort_flags(true, false, true, true));
    assert_eq!(partition_key(false, || Ok::<_, u8>(Some(1))), Err(PartitionIssue::Syntax));
    assert_eq!(partition_key(true, || Err::<Option<u8>, _>(7)), Err(PartitionIssue::Binding(7)));
    assert_eq!(partition_key(true, || Ok::<Option<u8>, u8>(None)), Err(PartitionIssue::NotColumn));
    assert_eq!(modifier_issue(WindowModifiers::InvalidCall), Some(ModifierIssue::Invalid("Window function modifiers")));
    assert_eq!(window_diagnostic(WindowRefusal::HasDefault), WindowDiagnostic::DefaultExpression);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn batch_bounds_and_literal_diagnostics_preserve_source_distinctions() {
    assert_eq!(before_eof(0, true), 0);
    assert_eq!(before_eof(2, true), 1);
    assert_eq!(before_eof(2, false), 2);
    assert!(starts_prepare(Some("PREPARE")));
    assert!(!starts_prepare(None));
    assert_eq!(statement_bounds(Some(3), Some(8)), Some((3, 8)));
    assert_eq!(statement_bounds(None, None), None);
    assert_eq!(ordinal_digits(NumericShape::Float, "1e2"), None);
    assert_eq!(parse_numeric(NumericShape::Integer, || 1, || 2, || 3), 1);
    assert_eq!(path_operator(true), "#>>");
    assert_eq!(plain_temporal(Some(0), false, 1), None);
    assert_eq!(plain_temporal(None, true, 1), None);
    assert!(!same_literal(true, false));
    assert_eq!(admitted_value(Err("invalid"), 0), 0);
    assert_eq!(parse_message(None), "null");
    assert!(!emit_diagnostics(true, 1));
    assert!(emit_diagnostics(false, 1));
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TemporalStorage {
    Time(TemporalUnit),
    Duration(TemporalUnit),
    Timestamp(TemporalUnit, Option<&'static str>),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeclarationIssue { ZonedTime, Precision }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match declaration {
        DeclaredTemporal::ZonedTime => Err(DeclarationIssue::ZonedTime),
        DeclaredTemporal::ExcessPrecision => Err(DeclarationIssue::Precision),
        DeclaredTemporal::Time(unit) => Ok(TemporalStorage::Time(unit)),
        DeclaredTemporal::Duration(unit) => Ok(TemporalStorage::Duration(unit)),
        DeclaredTemporal::Local(unit) => Ok(TemporalStorage::Timestamp(unit, None)),
        DeclaredTemporal::Utc(unit) => Ok(TemporalStorage::Timestamp(unit, Some("UTC"))),
    },
))]
pub(crate) fn temporal_storage(declaration: DeclaredTemporal) -> Result<TemporalStorage, DeclarationIssue> {
    use DeclaredTemporal as D;
    match declaration {
        D::ZonedTime => Err(DeclarationIssue::ZonedTime),
        D::ExcessPrecision => Err(DeclarationIssue::Precision),
        D::Time(unit) => Ok(TemporalStorage::Time(unit)),
        D::Duration(unit) => Ok(TemporalStorage::Duration(unit)),
        D::Local(unit) => Ok(TemporalStorage::Timestamp(unit, None)),
        D::Utc(unit) => Ok(TemporalStorage::Timestamp(unit, Some("UTC"))),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires target matches TemporalTarget::Explicit(zone) ==> call_requires(explicit, (zone,)),
    ensures
        target is Time ==> out == time,
        target is Duration ==> out == duration,
        target is Local ==> out == local,
        target is Session ==> out == session,
        target matches TemporalTarget::Explicit(zone) ==> call_ensures(explicit, (zone,), out),
))]
pub(crate) fn cast_storage<T, Z, F: FnOnce(Z) -> T>(
    target: TemporalTarget<Z>, time: T, duration: T, local: T, session: T, explicit: F,
) -> T {
    match target {
        TemporalTarget::Time => time,
        TemporalTarget::Duration => duration,
        TemporalTarget::Local => local,
        TemporalTarget::Session => session,
        TemporalTarget::Explicit(zone) => explicit(zone),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn temporal_declarations_and_casts_keep_local_and_session_zones_distinct() {
    let unit = TemporalUnit::Microsecond;
    assert_eq!(temporal_storage(DeclaredTemporal::Utc(unit)), Ok(TemporalStorage::Timestamp(unit, Some("UTC"))));
    assert_eq!(temporal_storage(DeclaredTemporal::Local(unit)), Ok(TemporalStorage::Timestamp(unit, None)));
    assert_eq!(cast_storage(TemporalTarget::Session, 1, 2, 3, 4, |zone: u8| zone), 4);
    assert_eq!(cast_storage(TemporalTarget::Explicit(5), 1, 2, 3, 4, |zone| zone), 5);
}
