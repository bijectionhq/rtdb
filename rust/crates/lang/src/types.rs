//! Single source of type-promotion, temporal-unification, comparison/equality validation, and
//! cast/temporal-field vocabulary in `rtdb-lang` below `rtdb-plan` (Pass I §3.4, M17).

use {rtdb_scalar::arithmetic::Arithmetic, rtdb_storage_encoding::{
    coercion::Width,
    logical::{IntervalUnit, ListKind, LogicalType, ScalarType, TimeUnit},
}, rtdb_value::{
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
}};
use serde::{Deserialize, Serialize};

use crate::common_type::{CommonZone, Number, common_number, common_zone, finer_unit};
pub use crate::interval_field::IntervalField;
use crate::operator_type::{Kind, Operator, Span, operator_of};
use crate::types_step::{
    self, CoalesceAction, ComparePairVerdict, DecimalCastVerdict, IntervalResultUnit,
    IntervalUnitsVerdict, LubFinalize, PrecisionVerdict, ScalarCompareClass,
};

/// Only reachable COALESCE arguments contribute result types.
/// An unbound parameter cannot rule out later arguments.
pub fn try_coalesce_type<E>(
    types: impl IntoIterator<Item = std::result::Result<LogicalType, E>>,
) -> std::result::Result<LogicalType, E> {
    let mut result = LogicalType::Nothing;
    for ty in types {
        let ty = ty?;
        match types_step::coalesce_leg_action(ty == LogicalType::Nothing, ty.nullable()) {
            CoalesceAction::SkipNothing => continue,
            CoalesceAction::JoinAndStop => {
                join_nonnull_legs(&mut result, &ty);
                return Ok(result);
            }
            CoalesceAction::JoinAndContinue => join_nonnull_legs(&mut result, &ty),
        }
    }
    Ok(result.maybe())
}

fn join_nonnull_legs(result: &mut LogicalType, ty: &LogicalType) {
    for leg in ty.legs() {
        if leg != LogicalType::Null { *result = result.join(&leg); }
    }
}

pub fn coalesce_type(types: impl IntoIterator<Item = LogicalType>) -> LogicalType {
    let Ok(result) = try_coalesce_type(types.into_iter().map(Ok::<_, std::convert::Infallible>));
    result
}

/// Zone metadata for a cast target.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CastTimezone {
    Local,
    Session,
    Explicit(String),
}

impl IntervalField {
    pub fn name(self) -> &'static str {
        types_step::interval_name(self)
    }

    pub fn parse(name: &str) -> Result<Self> {
        types_step::interval_named(name).ok_or_else(|| {
            Anomaly::from_code(crate::errors::INVALID_INTERVAL_UNITS, format!("Unknown interval field: {name}"))
        })
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn interval_fields_round_trip_only_their_exact_sql_names() {
    use IntervalField::{Day, Hour, Minute, Month, Second, Year};
    for (field, name) in [
        (Year, "YEAR"), (Month, "MONTH"), (Day, "DAY"),
        (Hour, "HOUR"), (Minute, "MINUTE"), (Second, "SECOND"),
    ] {
        assert_eq!(field.name(), name);
        assert_eq!(IntervalField::parse(name).unwrap(), field);
    }
    for name in ["", "year", " HOURS", "DAY ", "SECONDS", "MILLISECOND"] {
        assert_eq!(IntervalField::parse(name).unwrap_err().code, crate::errors::INVALID_INTERVAL_UNITS);
    }
}

/// SQL interval qualifier metadata for interval casts and constructors.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IntervalQualifier {
    pub start: IntervalField,
    pub end: Option<IntervalField>,
    pub leading_precision: Option<i64>,
    pub fractional_precision: Option<i64>,
}

impl IntervalQualifier {
    pub fn year_month(&self) -> bool {
        types_step::interval_is_year_month(self.start)
    }

    pub(crate) fn result_unit(&self, source: &LogicalType) -> IntervalResultUnit {
        let is_int = matches!(source, LogicalType::Scalar(s) if is_integer_scalar(s));
        let utf8 = matches!(source, LogicalType::Scalar(ScalarType::Utf8));
        types_step::interval_result_unit(self.start, self.end, utf8, is_int, self.fractional_precision)
    }

    pub fn result_type(&self, source: &LogicalType) -> LogicalType {
        let scalar = match self.result_unit(source) {
            IntervalResultUnit::YearMonth => ScalarType::Interval(IntervalUnit::YearMonth),
            IntervalResultUnit::MonthDayMicro => ScalarType::IntervalMonthDayMicro,
            IntervalResultUnit::MonthDayNano => ScalarType::Interval(IntervalUnit::MonthDayNano),
        };
        LogicalType::Scalar(scalar)
    }

    pub fn validate_units(&self) -> Result<()> {
        let message = match types_step::interval_units_verdict(self.start, self.end) {
            IntervalUnitsVerdict::Valid => return Ok(()),
            IntervalUnitsVerdict::YearNeedsMonth => "If YEAR specified as the interval start field, MONTH must be the end field.",
            IntervalUnitsVerdict::MonthCannotStart => "MONTH is not permitted as the interval start field.",
            IntervalUnitsVerdict::EndNotLessSignificant => "Interval end field must have less significance than the start field.",
        };
        self.invalid_units(message)
    }

    fn invalid_units(&self, message: &'static str) -> Result<()> {
        let end_name = self.end.map_or("", IntervalField::name);
        Err(Anomaly::from_code(crate::errors::INVALID_INTERVAL_UNITS, message)
            .with_context("start-unit", self.start.name().into())
            .with_context("end-unit", end_name.into()))
    }

    pub fn validate_source(&self, source: &LogicalType) -> Result<()> {
        for leg in source.legs() {
            if !matches!(leg, LogicalType::Null | LogicalType::Nothing) {
                self.clone().resolve_precisions(&leg, |part| Ok(match part {
                    IntervalPrecision::Leading => self.leading_precision,
                    IntervalPrecision::Fractional => self.fractional_precision,
                }))?;
            }
        }
        Ok(())
    }

    fn resolve_precisions(
        &mut self, leg: &LogicalType, mut option: impl FnMut(IntervalPrecision) -> Result<Option<i64>>,
    ) -> Result<()> {
        if matches!(leg, LogicalType::Scalar(s) if is_integer_scalar(s)) {
            return self.reject_multi_field_int_cast();
        }
        self.require_duration_compatibility(leg)?;
        let text = matches!(leg, LogicalType::Scalar(ScalarType::Utf8));
        self.resolve_units_and_leading(text, &mut option)?;
        self.resolve_fractional_precision(leg, text, &mut option)
    }

    fn resolve_units_and_leading(
        &mut self, text: bool, option: &mut impl FnMut(IntervalPrecision) -> Result<Option<i64>>,
    ) -> Result<()> {
        if text { self.validate_units()?; }
        self.resolve_leading_precision(option)?;
        if !text { self.validate_units()?; }
        Ok(())
    }

    fn resolve_fractional_precision(
        &mut self, leg: &LogicalType, text: bool, option: &mut impl FnMut(IntervalPrecision) -> Result<Option<i64>>,
    ) -> Result<()> {
        let early = types_step::interval_consume_fraction_early(
            self.end == Some(IntervalField::Second), self.start == IntervalField::Second, text,
        );
        if early {
            let fraction = option(IntervalPrecision::Fractional)?.ok_or_else(missing_interval_fraction)?;
            fractional_precision(fraction, true)?;
            self.fractional_precision = Some(fraction);
        }
        self.check_interval_family(leg)?;
        if types_step::interval_needs_late_fraction(
            self.year_month(), self.end.is_some(), text, self.start == IntervalField::Second, early,
        ) {
            self.fractional_precision = Some(option(IntervalPrecision::Fractional)?.ok_or_else(missing_interval_fraction)?);
        }
        Ok(())
    }

    fn reject_multi_field_int_cast(&self) -> Result<()> {
        if let Some(end) = self.end {
            return Err(Anomaly::from_code(
                crate::errors::ATTEMPTING_TO_CAST_INT_TO_MULTI_FIELD_INTERVAL,
                "Cannot cast integer to a multi field interval",
            )
            .with_context("start-field", self.start.name().into())
            .with_context("end-field", end.name().into()));
        }
        Ok(())
    }

    fn resolve_leading_precision(
        &mut self, option: &mut impl FnMut(IntervalPrecision) -> Result<Option<i64>>,
    ) -> Result<()> {
        let leading = option(IntervalPrecision::Leading)?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::INVALID_INTERVAL_PRECISION, "Interval cast requires leading-precision")
        })?;
        let message = match types_step::leading_precision_verdict(leading) {
            PrecisionVerdict::Valid => {
                self.leading_precision = Some(leading);
                return Ok(());
            }
            PrecisionVerdict::BelowMin => "The minimum leading field precision is 1.",
            PrecisionVerdict::AboveMax => "The maximum leading field precision is 8.",
        };
        Err(Anomaly::from_code(crate::errors::INVALID_INTERVAL_PRECISION, message).with_context("precision", leading.into()))
    }

    fn check_interval_family(&self, leg: &LogicalType) -> Result<()> {
        let source_ym = match leg {
            LogicalType::Scalar(ScalarType::Interval(IntervalUnit::YearMonth)) => true,
            LogicalType::Scalar(ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro) => false,
            _ => return Ok(()),
        };
        if types_step::interval_family_matches(self.year_month(), source_ym) { return Ok(()); }
        Self::family_error(source_ym)
    }

    fn family_error(source_ym: bool) -> Result<()> {
        let message = if source_ym {
            "Cannot cast a Year-Month interval with a non Year-Month interval qualifier"
        } else {
            "Cannot cast a non Year-Month interval with a Year-Month interval qualifier"
        };
        Err(Anomaly::from_code(crate::errors::UNSUPPORTED_CAST, message))
    }

    fn require_duration_compatibility(&self, leg: &LogicalType) -> Result<()> {
        if !types_step::duration_to_interval_allowed(
            matches!(leg, LogicalType::Scalar(ScalarType::Duration(_))),
            self.year_month(),
        ) {
            return Err(Anomaly::from_code(crate::errors::INVALID_CAST, "Cannot cast a duration to a year-month interval"));
        }
        Ok(())
    }
}

enum IntervalPrecision { Leading, Fractional }

fn missing_interval_fraction() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_INTERVAL_FRACTIONAL_PRECISION, "Interval cast requires fractional-precision")
}

/// The written XTQL qualifier field, before any source consumes it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IntervalFieldInput {
    Name(String),
    Malformed,
}

impl IntervalFieldInput {
    pub fn resolve(&self) -> Result<IntervalField> {
        match self {
            Self::Name(name) => IntervalField::parse(name),
            Self::Malformed => Err(Self::malformed()),
        }
    }

    fn malformed() -> Anomaly {
        Anomaly::from_code(MALFORMED_XTQL_CAST, "Interval qualifier fields require strings")
    }
}

/// XTQL interval options are consumed in the order required by each source.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DeferredInterval {
    pub start: Option<IntervalFieldInput>,
    pub end: Option<IntervalFieldInput>,
    pub leading: Option<DeferredPrecision>,
    pub fractional: Option<DeferredPrecision>,
}

impl DeferredInterval {
    pub(crate) fn resolve(&self, source: &LogicalType) -> Result<IntervalQualifier> {
        let start = self.start.as_ref().ok_or_else(IntervalFieldInput::malformed)?.resolve()?;
        let mut qualifier = IntervalQualifier { start, end: None, leading_precision: None, fractional_precision: None };
        qualifier.require_duration_compatibility(source)?;
        qualifier.end = self.end.as_ref().map(IntervalFieldInput::resolve).transpose()?;
        qualifier.resolve_precisions(source, |part| match part {
            IntervalPrecision::Leading => self.leading.map(DeferredPrecision::planning).transpose(),
            IntervalPrecision::Fractional => self.fractional.map(DeferredPrecision::planning).transpose(),
        })?;
        Ok(qualifier)
    }

    fn result_type(&self, source: &LogicalType) -> LogicalType {
        match self.resolve(source) {
            Ok(qualifier) => qualifier.result_type(source),
            Err(_) => LogicalType::Scalar(ScalarType::IntervalMonthDayMicro),
        }
    }

    fn retained_bytes(&self) -> Result<usize> {
        [&self.start, &self.end].into_iter().try_fold(0usize, |size, field| match field {
            Some(IntervalFieldInput::Name(name)) => size.checked_add(name.capacity()).ok_or_else(|| {
                Anomaly::from_code(crate::errors::ALLOCATION_OVERFLOW, "Interval qualifier exceeds addressable memory")
            }),
            _ => Ok(size),
        })
    }
}

/// Checks a fractional-second precision in 0..=9.
pub fn fractional_precision(precision: i64, interval: bool) -> Result<u32> {
    let message = match types_step::fractional_precision_verdict(precision) {
        PrecisionVerdict::Valid => return Ok(precision as u32),
        PrecisionVerdict::BelowMin => "The minimum fractional seconds precision is 0.",
        PrecisionVerdict::AboveMax => "The maximum fractional seconds precision is 9.",
    };
    let code = if interval {
        crate::errors::INVALID_INTERVAL_FRACTIONAL_PRECISION
    } else {
        crate::errors::INVALID_FRACTIONAL_PRECISION
    };
    Err(Anomaly::from_code(code, message).with_context("fractional-precision", precision.into()))
}

/// Default decimal type when precision is unspecified.
pub fn default_decimal_type() -> LogicalType {
    LogicalType::Scalar(ScalarType::Decimal {
        precision: 64,
        scale: 9,
        bit_width: 256,
    })
}

/// A temporal precision that the source type may leave unused. The binding
/// rule inspects the numeric option as a machine long, while the temporal
/// conversion takes a checked long.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DeferredPrecision {
    Number { planning: i64, execution: Option<i64> },
    Malformed,
}

pub const MALFORMED_XTQL_CAST: rtdb_value::error::Code = rtdb_value::error::Code::new(
    "xtql/malformed-cast",
    rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid),
);

impl DeferredPrecision {
    pub(crate) fn planning(self) -> Result<i64> {
        match self {
            Self::Number { planning, .. } => Ok(planning),
            Self::Malformed => Err(Self::malformed()),
        }
    }

    pub fn execution(self) -> Result<i64> {
        match self {
            Self::Number { execution: Some(value), .. } => Ok(value),
            Self::Number { execution: None, .. } => Err(Anomaly::from_code(
                crate::errors::INVALID_FRACTIONAL_PRECISION, "Cast precision exceeds the signed 64-bit range",
            )),
            Self::Malformed => Err(Self::malformed()),
        }
    }

    fn malformed() -> Anomaly {
        Anomaly::from_code(MALFORMED_XTQL_CAST, "Cast numeric option requires a number")
    }
}

/// A signed integer type as the target of an SQL cast. The nearest integer is taken, where XTQL cuts the fraction off.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SqlInteger {
    I8,
    I16,
    I32,
    I64,
}

impl SqlInteger {
    pub fn scalar_type(self) -> ScalarType {
        match self {
            Self::I8 => ScalarType::I8,
            Self::I16 => ScalarType::I16,
            Self::I32 => ScalarType::I32,
            Self::I64 => ScalarType::I64,
        }
    }
}

/// Whether a value of type `ty` can hold a table or a function. Its text is the name that the catalog of a node gives it, so what
/// it says depends on the node that is asked.
pub fn names_object(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Scalar(ScalarType::RegClass | ScalarType::RegProc) => true,
        LogicalType::List { element, .. } | LogicalType::Maybe(element)
        | LogicalType::RunEndEncoded { value: element, .. } => names_object(element),
        other => composite_names_object(other),
    }
}

fn composite_names_object(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Struct(fields) => fields.iter().any(|(_, ty)| names_object(ty)),
        LogicalType::Union(legs) => legs.iter().any(names_object),
        _ => false,
    }
}

/// Explicit cast target type shared by `rtdb-lang::cast`, `rtdb-plan::Expr::Cast`, SQL, and XTQL.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CastTarget {
    Logical(LogicalType),
    DecimalDefault,
    Decimal { precision: i32, scale: i32, bit_width: u16 },
    Timestamp { unit: TimeUnit, timezone: CastTimezone, precision: Option<i64> },
    Time { unit: TimeUnit, precision: Option<i64> },
    Duration { unit: TimeUnit, precision: Option<i64> },
    IntervalDefault,
    Interval(IntervalQualifier),
    List(Box<CastTarget>),
    RegClass,
    RegProc,
    Oid,
    /// A written logical target whose nullability or run-end layout can refuse an identity cast.
    ExplicitLogical(LogicalType),
    WithTemporalPrecision { target: Box<CastTarget>, precision: DeferredPrecision },
    DeferredInterval(DeferredInterval),
    SqlInteger(SqlInteger),
    /// REAL as the target of an SQL cast. A value outside its range is refused, where XTQL gives an infinity or zero.
    SqlReal,
    /// Text as the target of an SQL cast. An infinity is `Infinity` or `-Infinity`, where XTQL writes `inf` or `-inf`.
    SqlText,
    /// A temporal target of an SQL cast with its `n` digits of a second. They apply to every source, where XTQL applies
    /// them to a text alone.
    SqlTemporal { target: Box<CastTarget>, digits: u32 },
}

impl CastTarget {
    /// Normalizes a fixed logical type into the canonical [`CastTarget`] representation.
    pub fn fixed(data_type: LogicalType) -> Self {
        match data_type {
            LogicalType::Scalar(scalar) => Self::fixed_scalar(scalar),
            LogicalType::List { kind: ListKind::List, element } => Self::List(Box::new(Self::fixed(*element))),
            other => Self::Logical(other),
        }
    }

    fn unsupported_precision(precision: Option<i64>) -> Anomaly {
        Anomaly::from_code(crate::errors::UNSUPPORTED_PRECISION,
            format!("Unsupported precision: {}", precision.map_or(0, |p| p)))
    }

    fn fixed_scalar(scalar: ScalarType) -> Self {
        match scalar {
            ScalarType::RegClass => Self::RegClass,
            ScalarType::RegProc => Self::RegProc,
            ScalarType::Oid => Self::Oid,
            ScalarType::Decimal { precision, scale, bit_width } => Self::Decimal { precision, scale, bit_width },
            other => Self::fixed_temporal_scalar(other),
        }
    }

    fn fixed_temporal_scalar(scalar: ScalarType) -> Self {
        match scalar {
            ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro => Self::IntervalDefault,
            ScalarType::Timestamp { unit, timezone } => Self::fixed_timestamp(unit, timezone),
            ScalarType::Time { unit, .. } => Self::Time { unit, precision: None },
            ScalarType::Duration(unit) => Self::Duration { unit, precision: None },
            other => Self::Logical(LogicalType::Scalar(other)),
        }
    }

    fn fixed_timestamp(unit: TimeUnit, timezone: Option<String>) -> Self {
        let timezone = match timezone {
            Some(z) => CastTimezone::Explicit(z),
            None => CastTimezone::Local,
        };
        Self::Timestamp { unit, timezone, precision: None }
    }

    /// The target of an SQL cast to `data_type`, also where a client declares the type of a parameter.
    pub fn sql(data_type: LogicalType) -> Self {
        match data_type {
            LogicalType::Maybe(inner) => Self::sql(*inner),
            LogicalType::Scalar(scalar) => Self::sql_scalar(scalar),
            LogicalType::List { kind: ListKind::List, element } => Self::List(Box::new(Self::sql(*element))),
            other => Self::fixed(other),
        }
    }

    fn sql_scalar(scalar: ScalarType) -> Self {
        match scalar {
            ScalarType::I8 => Self::SqlInteger(SqlInteger::I8),
            ScalarType::I16 => Self::SqlInteger(SqlInteger::I16),
            ScalarType::I32 => Self::SqlInteger(SqlInteger::I32),
            ScalarType::I64 => Self::SqlInteger(SqlInteger::I64),
            other => Self::sql_non_integer(other),
        }
    }

    fn sql_non_integer(scalar: ScalarType) -> Self {
        match scalar {
            ScalarType::F32 => Self::SqlReal,
            ScalarType::Utf8 => Self::SqlText,
            other => Self::fixed_scalar(other),
        }
    }

    /// The temporal target of an SQL cast. `digits` is what [`fractional_precision`] admits.
    pub fn sql_temporal(target: Self, digits: Option<u32>) -> Self {
        match digits {
            Some(digits) => Self::SqlTemporal { target: Box::new(target), digits },
            None => target,
        }
    }

    /// Whether this target has a table or a function in it ([`names_object`]).
    pub fn names_object(&self) -> bool {
        // Every target is named, so that a new one that holds another has to say so here.
        match self {
            Self::RegClass | Self::RegProc => true,
            Self::Logical(ty) | Self::ExplicitLogical(ty) => names_object(ty),
            Self::List(target) | Self::WithTemporalPrecision { target, .. } | Self::SqlTemporal { target, .. } => target.names_object(),
            Self::DecimalDefault | Self::Decimal { .. } | Self::Timestamp { .. }
            | Self::Time { .. } | Self::Duration { .. } | Self::IntervalDefault | Self::Interval(_) | Self::Oid
            | Self::DeferredInterval(_) | Self::SqlInteger(_) | Self::SqlReal | Self::SqlText => false,
        }
    }

    /// Whether an SQL cast to this target reads the zone of the session.
    pub fn reads_session_zone(&self) -> bool {
        match self {
            Self::Timestamp { timezone: CastTimezone::Session, .. } => true,
            Self::SqlTemporal { target, .. } => target.reads_session_zone(),
            _ => false,
        }
    }

    /// Constructs a decimal cast target, checking RTDB's 64-digit precision limit.
    pub fn decimal(precision: Option<i64>, scale: Option<i64>) -> Result<Self> {
        match types_step::decimal_cast_spec(precision, scale) {
            DecimalCastVerdict::Default => Ok(Self::DecimalDefault),
            DecimalCastVerdict::UnsupportedPrecision => Err(Self::unsupported_precision(precision)),
            DecimalCastVerdict::Overflow => Err(Anomaly::from_code(
                OVERFLOW_ERROR,
                "Decimal precision or scale exceeds signed 32 bits",
            )),
            DecimalCastVerdict::Explicit { precision, scale, bit_width } => {
                Ok(Self::Decimal { precision, scale, bit_width })
            }
        }
    }

    /// Binds a `CastTimezone::Session` target to an explicit zone string.
    pub fn bind_timezone(&self, timezone: &str) -> Self {
        match self {
            Self::Timestamp { unit, timezone: CastTimezone::Session, precision } => Self::Timestamp {
                unit: *unit, timezone: CastTimezone::Explicit(timezone.to_owned()), precision: *precision,
            },
            Self::List(element) => Self::List(Box::new(element.bind_timezone(timezone))),
            other => other.bind_precision_timezone(timezone),
        }
    }

    fn bind_precision_timezone(&self, timezone: &str) -> Self {
        match self {
            Self::WithTemporalPrecision { target, precision } => Self::WithTemporalPrecision {
                target: Box::new(target.bind_timezone(timezone)), precision: *precision,
            },
            Self::SqlTemporal { target, digits } => Self::SqlTemporal {
                target: Box::new(target.bind_timezone(timezone)), digits: *digits,
            },
            other => other.clone(),
        }
    }

    pub fn logical_type(&self) -> LogicalType {
        match self {
            Self::Logical(ty) => ty.clone(),
            Self::ExplicitLogical(ty) => ty.unencoded(),
            Self::WithTemporalPrecision { target, .. } | Self::SqlTemporal { target, .. } => target.logical_type(),
            Self::List(element) => LogicalType::list(element.logical_type()),
            _ => self.qualified_logical_type(),
        }
    }

    fn qualified_logical_type(&self) -> LogicalType {
        match self {
            Self::Interval(q) => q.result_type(&LogicalType::Scalar(ScalarType::Utf8)),
            Self::DeferredInterval(q) => q.result_type(&LogicalType::Scalar(ScalarType::Utf8)),
            _ => self.scalar_logical_type(),
        }
    }

    fn scalar_logical_type(&self) -> LogicalType {
        match self {
            Self::SqlInteger(integer) => LogicalType::Scalar(integer.scalar_type()),
            Self::SqlReal => LogicalType::Scalar(ScalarType::F32),
            Self::SqlText => LogicalType::Scalar(ScalarType::Utf8),
            _ => self.storage_logical_type(),
        }
    }

    fn storage_logical_type(&self) -> LogicalType {
        match self {
            Self::DecimalDefault => default_decimal_type(),
            Self::Decimal { precision, scale, bit_width } => LogicalType::Scalar(ScalarType::Decimal {
                precision: *precision, scale: *scale, bit_width: *bit_width,
            }),
            _ => self.catalog_or_temporal_logical_type(),
        }
    }

    fn catalog_or_temporal_logical_type(&self) -> LogicalType {
        match self {
            Self::RegClass => LogicalType::Scalar(ScalarType::RegClass),
            Self::RegProc => LogicalType::Scalar(ScalarType::RegProc),
            Self::Oid => LogicalType::Scalar(ScalarType::Oid),
            _ => self.temporal_logical_type(),
        }
    }

    fn temporal_logical_type(&self) -> LogicalType {
        match self {
            Self::Timestamp { unit, timezone, .. } => LogicalType::Scalar(ScalarType::Timestamp {
                unit: *unit, timezone: cast_timezone_string(timezone),
            }),
            Self::Time { unit, .. } => LogicalType::Scalar(time_scalar(*unit)),
            Self::Duration { unit, .. } => LogicalType::Scalar(ScalarType::Duration(*unit)),
            _ => LogicalType::Scalar(ScalarType::IntervalMonthDayMicro),
        }
    }

    /// Computes each source leg's result type, preserving nullability, decimal defaults, and interval units.
    pub fn result_type(&self, source: &LogicalType) -> LogicalType {
        if *source == LogicalType::Nothing {
            return LogicalType::Nothing;
        }
        let results: Vec<LogicalType> = source.legs().into_iter().map(|leg| self.result_leg_type(leg)).collect();
        LogicalType::join_all(&results)
    }

    fn result_leg_type(&self, leg: LogicalType) -> LogicalType {
        if leg == LogicalType::Null { return leg; }
        match self {
            Self::DecimalDefault => decimal_default_leg(leg),
            Self::List(element) => LogicalType::list(element.result_type(&list_cast_inner_source(leg))),
            _ => self.interval_result_leg(leg),
        }
    }

    fn interval_result_leg(&self, leg: LogicalType) -> LogicalType {
        match self {
            Self::Interval(q) => q.result_type(&leg),
            Self::DeferredInterval(q) => q.result_type(&leg),
            Self::IntervalDefault => interval_default_leg(leg),
            _ => self.logical_type(),
        }
    }

    /// Validates source-leg precision and temporal/interval compatibility.
    pub fn validate_source(&self, source: &LogicalType) -> Result<()> {
        match self {
            Self::Time { precision, .. } => self.validate_time_source(source, *precision),
            Self::Timestamp { precision, .. } => validate_timestamp_source(source, *precision),
            Self::Duration { precision, .. } => validate_duration_source(source, *precision),
            Self::SqlTemporal { target, .. } => target.validate_source(source),
            _ => self.validate_composite_or_deferred_source(source),
        }
    }

    fn validate_composite_or_deferred_source(&self, source: &LogicalType) -> Result<()> {
        match self {
            Self::Interval(q) => q.validate_source(source),
            Self::DeferredInterval(q) => validate_deferred_interval_source(q, source),
            Self::WithTemporalPrecision { target, precision } => validate_deferred_precision_source(target, *precision, source),
            _ => self.validate_structural_source(source),
        }
    }

    fn validate_structural_source(&self, source: &LogicalType) -> Result<()> {
        match self {
            Self::ExplicitLogical(written) => validate_explicit_logical_source(written, source),
            Self::List(element) => validate_list_source(element, source),
            _ => Ok(()),
        }
    }

    fn validate_time_source(&self, source: &LogicalType, precision: Option<i64>) -> Result<()> {
        for leg in source.legs() {
            match (&leg, precision) {
                (LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli), _) => {
                    return Err(Anomaly::from_code(crate::errors::CAST_ERROR, format!("Unsupported cast: {leg:?} -> {:?}", self.logical_type())));
                }
                (LogicalType::Scalar(ScalarType::Utf8), Some(p)) => { fractional_precision(p, false)?; }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn consumes_temporal_precision(&self, source: &LogicalType) -> bool {
        matches!(source, LogicalType::Scalar(ScalarType::Utf8))
            || matches!((self, source), (Self::Duration { .. }, LogicalType::Scalar(
                ScalarType::Interval(IntervalUnit::MonthDayNano) | ScalarType::IntervalMonthDayMicro
            )))
    }

    pub fn with_deferred_temporal_precision(self, precision: DeferredPrecision) -> Result<Self> {
        if let DeferredPrecision::Number { planning, execution } = precision
            && let Some(exec) = types_step::deferred_precision_inline(planning, execution)
        {
            return self.with_precision(exec);
        }
        Ok(Self::WithTemporalPrecision { target: Box::new(self), precision })
    }

    pub(crate) fn with_precision(&self, precision: i64) -> Result<Self> {
        Ok(match self {
            Self::Time { unit, .. } => Self::Time { unit: *unit, precision: Some(precision) },
            Self::Timestamp { unit, timezone, .. } => Self::Timestamp {
                unit: *unit, timezone: timezone.clone(), precision: Some(precision),
            },
            Self::Duration { unit, .. } => Self::Duration { unit: *unit, precision: Some(precision) },
            _ => return Err(Anomaly::from_code(crate::errors::INVALID_CAST, "Temporal precision requires a temporal target")),
        })
    }

    pub fn retained_bytes(&self) -> Result<usize> {
        let extra = self.retained_payload()?;
        std::mem::size_of::<Self>().checked_add(extra).ok_or_else(|| {
            Anomaly::from_code(crate::errors::ALLOCATION_OVERFLOW, "CastTarget exceeds addressable memory")
        })
    }

    fn retained_payload(&self) -> Result<usize> {
        match self {
            Self::Logical(ty) | Self::ExplicitLogical(ty) => ty.retained_bytes(),
            Self::DeferredInterval(q) => q.retained_bytes(),
            Self::Timestamp { timezone: CastTimezone::Explicit(z), .. } => Ok(z.capacity()),
            Self::List(inner) | Self::WithTemporalPrecision { target: inner, .. }
            | Self::SqlTemporal { target: inner, .. } => inner.retained_bytes(),
            _ => Ok(0),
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

pub fn is_signed_integer(ty: &LogicalType) -> bool {
    matches!(ty, LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64))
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

/// The type that two scalar types compute in, the same in either order, or none ([`crate::common_type`]).
pub fn promote_scalar(left: &ScalarType, right: &ScalarType) -> Option<ScalarType> {
    if left == right { return Some(left.clone()); }
    if let (Some(l), Some(r)) = (number_of(left), number_of(right)) {
        return common_number(l, r).map(scalar_of);
    }
    if is_temporal_scalar(left) && is_temporal_scalar(right) {
        return unify_temporal(left, right);
    }
    promote_non_numeric_scalar(left, right)
}

fn time_scalar(unit: TimeUnit) -> ScalarType {
    let bit_width = types_step::time_unit_bit_width(matches!(unit, TimeUnit::Second | TimeUnit::Millisecond));
    ScalarType::Time { unit, bit_width }
}

fn promote_non_numeric_scalar(left: &ScalarType, right: &ScalarType) -> Option<ScalarType> {
    match (left, right) {
        (ScalarType::Binary, ScalarType::FixedSizeBinary(_))
        | (ScalarType::FixedSizeBinary(_), ScalarType::Binary)
        | (ScalarType::FixedSizeBinary(_), ScalarType::FixedSizeBinary(_)) => Some(ScalarType::Binary),
        (ScalarType::Time { unit: a, .. }, ScalarType::Time { unit: b, .. }) => {
            let unit = finer_unit(*a, *b);
            Some(time_scalar(unit))
        }
        (ScalarType::Duration(a), ScalarType::Duration(b)) => Some(ScalarType::Duration(finer_unit(*a, *b))),
        _ => None,
    }
}

pub(crate) fn number_of(ty: &ScalarType) -> Option<Number> {
    integer_number_of(ty).or_else(|| float_or_decimal_number_of(ty))
}

fn integer_number_of(ty: &ScalarType) -> Option<Number> {
    signed_number_of(ty).or_else(|| unsigned_number_of(ty))
}

fn signed_number_of(ty: &ScalarType) -> Option<Number> {
    use ScalarType as S;
    Some(match ty {
        S::I8 => Number::Signed(Width::W8),
        S::I16 => Number::Signed(Width::W16),
        S::I32 => Number::Signed(Width::W32),
        S::I64 => Number::Signed(Width::W64),
        _ => return None,
    })
}

fn unsigned_number_of(ty: &ScalarType) -> Option<Number> {
    use ScalarType as S;
    Some(match ty {
        S::U8 => Number::Unsigned(Width::W8),
        S::U16 => Number::Unsigned(Width::W16),
        S::U32 => Number::Unsigned(Width::W32),
        S::U64 => Number::Unsigned(Width::W64),
        _ => return None,
    })
}

fn float_or_decimal_number_of(ty: &ScalarType) -> Option<Number> {
    use ScalarType as S;
    Some(match ty {
        S::F16 => Number::Half,
        S::F32 => Number::Real,
        S::F64 => Number::Double,
        S::Decimal { precision, scale, bit_width } => Number::Decimal { precision: *precision, scale: *scale, bit_width: *bit_width },
        _ => return None,
    })
}

fn scalar_of(number: Number) -> ScalarType {
    match number {
        Number::Signed(width) => signed_scalar_of(width),
        Number::Unsigned(width) => unsigned_scalar_of(width),
        Number::Half => ScalarType::F16,
        Number::Real | Number::Double => float_scalar(number == Number::Real),
        Number::Decimal { precision, scale, bit_width } => ScalarType::Decimal { precision, scale, bit_width },
    }
}

fn float_scalar(single: bool) -> ScalarType {
    if single { ScalarType::F32 } else { ScalarType::F64 }
}

fn signed_scalar_of(width: Width) -> ScalarType {
    match width {
        Width::W8 => ScalarType::I8,
        Width::W16 => ScalarType::I16,
        Width::W32 => ScalarType::I32,
        Width::W64 => ScalarType::I64,
    }
}

fn unsigned_scalar_of(width: Width) -> ScalarType {
    match width {
        Width::W8 => ScalarType::U8,
        Width::W16 => ScalarType::U16,
        Width::W32 => ScalarType::U32,
        Width::W64 => ScalarType::U64,
    }
}

/// Unifies two date/timestamp scalar types to their common temporal precision and timezone presence.
pub fn unify_temporal(left: &ScalarType, right: &ScalarType) -> Option<ScalarType> {
    use ScalarType as S;
    match (left, right) {
        (S::DateDay | S::DateMilli, S::DateDay | S::DateMilli) => Some(joined_date(left, right)),
        (
            S::Timestamp { unit: lu, timezone: ltz },
            S::Timestamp { unit: ru, timezone: rtz },
        ) => {
            let unit = finer_unit(*lu, *ru);
            let timezone = joined_timezone(ltz, rtz);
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

fn joined_date(left: &ScalarType, right: &ScalarType) -> ScalarType {
    if types_step::date_needs_millis(*left == ScalarType::DateMilli, *right == ScalarType::DateMilli) {
        ScalarType::DateMilli
    } else {
        ScalarType::DateDay
    }
}

fn joined_timezone(left: &Option<String>, right: &Option<String>) -> Option<String> {
    match common_zone(left.is_some(), right.is_some(), left == right) {
        CommonZone::Local => None,
        CommonZone::Named => left.clone().or_else(|| right.clone()),
        CommonZone::Utc => Some("Z".to_owned()),
    }
}

fn kind_of(ty: &ScalarType) -> Option<Kind> {
    temporal_kind_of(ty).or_else(|| number_of(ty).map(Kind::Number))
}

fn temporal_kind_of(ty: &ScalarType) -> Option<Kind> {
    use ScalarType as S;
    Some(match ty {
        S::DateDay | S::DateMilli => Kind::Date,
        S::Timestamp { unit, timezone } => Kind::Timestamp { unit: *unit, zoned: timezone.is_some() },
        S::Time { unit, .. } => Kind::Time(*unit),
        S::Duration(unit) => Kind::Duration(*unit),
        other => return interval_kind_of(other),
    })
}

fn interval_kind_of(ty: &ScalarType) -> Option<Kind> {
    use ScalarType as S;
    Some(match ty {
        S::Interval(IntervalUnit::YearMonth) => Kind::Interval(Span::Months),
        S::Interval(IntervalUnit::DayTime) => Kind::Interval(Span::Days),
        S::Interval(IntervalUnit::MonthDayNano) => Kind::Interval(Span::Nano),
        S::IntervalMonthDayMicro => Kind::Interval(Span::Micro),
        _ => return None,
    })
}

fn cast_timezone_string(timezone: &CastTimezone) -> Option<String> {
    match timezone {
        CastTimezone::Local => None,
        CastTimezone::Session => Some("UTC".to_owned()),
        CastTimezone::Explicit(z) => Some(z.clone()),
    }
}

fn decimal_default_leg(leg: LogicalType) -> LogicalType {
    if matches!(leg, LogicalType::Scalar(ScalarType::Decimal { .. })) { leg } else { default_decimal_type() }
}

fn interval_default_leg(leg: LogicalType) -> LogicalType {
    match leg {
        LogicalType::Scalar(ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro) => leg,
        LogicalType::Scalar(ScalarType::Duration(TimeUnit::Nanosecond)) => {
            LogicalType::Scalar(ScalarType::Interval(IntervalUnit::MonthDayNano))
        }
        _ => LogicalType::Scalar(ScalarType::IntervalMonthDayMicro),
    }
}

fn list_cast_inner_source(leg: LogicalType) -> LogicalType {
    match leg {
        LogicalType::List { element, .. } => *element,
        LogicalType::Scalar(ScalarType::Utf8) => LogicalType::Scalar(ScalarType::Utf8).maybe(),
        _ => LogicalType::Nothing,
    }
}

fn validate_timestamp_source(source: &LogicalType, precision: Option<i64>) -> Result<()> {
    for leg in source.legs() {
        if matches!(leg, LogicalType::Scalar(ScalarType::Utf8)) && let Some(p) = precision {
            fractional_precision(p, false)?;
        }
    }
    Ok(())
}

fn validate_duration_source(source: &LogicalType, precision: Option<i64>) -> Result<()> {
    for leg in source.legs() {
        reject_unsupported_duration_interval(&leg)?;
        if matches!(leg, LogicalType::Scalar(ScalarType::Utf8 | ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro))
            && let Some(p) = precision
        {
            fractional_precision(p, false)?;
        }
    }
    Ok(())
}

fn reject_unsupported_duration_interval(leg: &LogicalType) -> Result<()> {
    let LogicalType::Scalar(ScalarType::Interval(unit @ (IntervalUnit::YearMonth | IntervalUnit::DayTime))) = leg else {
        return Ok(());
    };
    let name = if *unit == IntervalUnit::YearMonth { "year-month" } else { "day-time" };
    Err(Anomaly::from_code(crate::errors::INVALID_CAST, format!("Cannot cast a {name} interval to a duration"))
        .with_context("interval-unit", name.into()))
}

fn validate_deferred_interval_source(q: &DeferredInterval, source: &LogicalType) -> Result<()> {
    for leg in source.legs() {
        if !matches!(leg, LogicalType::Null | LogicalType::Nothing) {
            q.resolve(&leg)?;
        }
    }
    Ok(())
}

fn validate_deferred_precision_source(target: &CastTarget, precision: DeferredPrecision, source: &LogicalType) -> Result<()> {
    target.validate_source(source)?;
    if source.legs().iter().any(|leg| target.consumes_temporal_precision(leg)) {
        fractional_precision(precision.planning()?, false)?;
    }
    Ok(())
}

fn validate_explicit_logical_source(written: &LogicalType, source: &LogicalType) -> Result<()> {
    let target = written.unencoded();
    for leg in source.legs().into_iter().filter(|leg| *leg != LogicalType::Null) {
        if types_step::explicit_leg_refused(matches!(target, LogicalType::Maybe(_)), leg == target) {
            return Err(Anomaly::from_code(crate::errors::CAST_ERROR, format!("Unsupported cast: {leg:?} -> {written:?}")));
        }
    }
    Ok(())
}

fn validate_text_elements(element: &CastTarget) -> Result<()> {
    if matches!(element, CastTarget::Logical(LogicalType::Maybe(_))) {
        return Err(Anomaly::from_code(crate::errors::CAST_ERROR, "A text array requires a concrete element cast"));
    }
    element.validate_source(&LogicalType::Scalar(ScalarType::Utf8).maybe())
}

fn validate_list_source(element: &CastTarget, source: &LogicalType) -> Result<()> {
    for leg in source.legs() {
        match leg {
            LogicalType::List { kind: ListKind::List, element: inner } => element.validate_source(&inner)?,
            LogicalType::Scalar(ScalarType::Utf8) => validate_text_elements(element)?,
            _ => (),
        }
    }
    Ok(())
}

/// The type of `left op right`, or none where nothing computes it ([`crate::operator_type`]).
pub fn arithmetic_scalar(op: Arithmetic, left: &ScalarType, right: &ScalarType) -> Option<ScalarType> {
    let Operator { gives, .. } = operator_of(op, kind_of(left)?, kind_of(right)?)?;
    scalar_given(gives, [left, right].into_iter().find_map(|side| match side {
        ScalarType::Timestamp { timezone, .. } => timezone.as_deref(),
        _ => None,
    }))
}

/// The type that the table names. `zone` is the zone of the timestamp among the operands.
pub(crate) fn scalar_given(gives: Kind, zone: Option<&str>) -> Option<ScalarType> {
    use ScalarType as S;
    Some(match gives {
        Kind::Number(number) => scalar_of(number),
        Kind::Timestamp { unit, .. } => S::Timestamp { unit, timezone: zone.map(str::to_owned) },
        Kind::Duration(unit) => S::Duration(unit),
        Kind::Interval(span) => interval_scalar(span),
        // No operator gives one.
        Kind::Date | Kind::Time(_) => return None,
    })
}

fn interval_scalar(span: Span) -> ScalarType {
    match span {
        Span::Months => ScalarType::Interval(IntervalUnit::YearMonth),
        Span::Days => ScalarType::Interval(IntervalUnit::DayTime),
        Span::Nano => ScalarType::Interval(IntervalUnit::MonthDayNano),
        Span::Micro => ScalarType::IntervalMonthDayMicro,
    }
}

/// The type of an operator over two logical types, leg by leg, as a plan gives it.
pub(crate) fn arithmetic_result(op: Arithmetic, args: &[LogicalType]) -> Result<LogicalType> {
    let refused = || Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "The operator does not take these types");
    let [left, right] = args else { return Err(refused()); };
    if args.contains(&LogicalType::Nothing) { return Ok(LogicalType::Nothing); }
    arithmetic_legs(op, left, right).ok_or_else(refused)
}

fn arithmetic_legs(op: Arithmetic, left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
    let mut results = Vec::new();
    for left in left.legs() {
        for right in right.legs() {
            results.push(arithmetic_leg(op, &left, &right)?);
        }
    }
    Some(LogicalType::join_all(&results))
}

fn arithmetic_leg(op: Arithmetic, left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
    match (left, right) {
        (LogicalType::Null, _) | (_, LogicalType::Null) => Some(LogicalType::Null),
        (LogicalType::Scalar(left), LogicalType::Scalar(right)) => arithmetic_scalar(op, left, right).map(LogicalType::Scalar),
        _ => None,
    }
}

/// Computes the least upper bound across a slice of logical types (Pass I §3.4, M17).
pub fn least_upper_bound(types: &[LogicalType]) -> Option<LogicalType> {
    let mut nullable = false;
    let mut current: Option<LogicalType> = None;
    for ty in types {
        lub_fold_type(&mut current, &mut nullable, ty)?;
    }
    finish_lub(current, nullable)
}

fn finish_lub(current: Option<LogicalType>, nullable: bool) -> Option<LogicalType> {
    Some(match types_step::lub_finalize_nullability(current.is_some(), nullable) {
        LubFinalize::Nothing => LogicalType::Nothing,
        LubFinalize::Null => LogicalType::Null,
        LubFinalize::NonNull => current?,
        LubFinalize::Maybe => current?.maybe(),
    })
}

fn lub_fold_type(current: &mut Option<LogicalType>, nullable: &mut bool, ty: &LogicalType) -> Option<()> {
    match ty {
        LogicalType::Nothing => Some(()),
        LogicalType::Null => { *nullable = true; Some(()) }
        LogicalType::Scalar(_) => lub_merge_nonnull(current, ty),
        LogicalType::Maybe(inner) => lub_fold_maybe(current, nullable, ty, inner),
        _ => lub_fold_legs(current, nullable, ty),
    }
}

fn lub_fold_maybe(current: &mut Option<LogicalType>, nullable: &mut bool, ty: &LogicalType, inner: &LogicalType) -> Option<()> {
    if matches!(inner, LogicalType::Scalar(_)) {
        *nullable = true;
        lub_merge_nonnull(current, inner)
    } else {
        lub_fold_legs(current, nullable, ty)
    }
}

fn lub_fold_legs(current: &mut Option<LogicalType>, nullable: &mut bool, ty: &LogicalType) -> Option<()> {
    for leg in ty.legs() {
        if leg == LogicalType::Null {
            *nullable = true;
            continue;
        }
        lub_merge_nonnull(current, &leg)?;
    }
    Some(())
}

fn lub_merge_nonnull(current: &mut Option<LogicalType>, leg: &LogicalType) -> Option<()> {
    *current = match current.take() {
        None => Some(leg.clone()),
        Some(acc) if &acc == leg => Some(acc),
        Some(acc) => Some(lub_nonnull(&acc, leg)?),
    };
    Some(())
}

fn lub_nonnull(left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
    match (left, right) {
        (LogicalType::Scalar(ls), LogicalType::Scalar(rs)) => promote_scalar(ls, rs).map(LogicalType::Scalar),
        (LogicalType::List { kind: lk, element: le }, LogicalType::List { kind: rk, element: re }) if lk == rk =>
            least_upper_bound(&[le.as_ref().clone(), re.as_ref().clone()])
                .map(|elem| LogicalType::List { kind: lk.clone(), element: Box::new(elem) }),
        _ => None,
    }
}

/// Validates that two logical types are comparable under RTDB's order (Pass I §3.4).
pub fn validate_comparison_types(left: &LogicalType, right: &LogicalType) -> Result<()> {
    validate_comparison_pairs(left, right, validate_comparable_pair)
}

fn validate_vector_order_family(ty: &LogicalType) -> Result<()> {
    if types_step::vector_order_mixes_text_and_number(
        ty.contains_scalar(&ScalarType::Utf8),
        ty.any_scalar_leg(is_numeric_scalar),
    ) {
        return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "An ordered vector cannot mix text and numbers"));
    }
    Ok(())
}

fn mixed_text_number(left: &LogicalType, right: &LogicalType) -> bool {
    let (LogicalType::Scalar(ls), LogicalType::Scalar(rs)) = (left, right) else { return false; };
    types_step::scalar_comparison_mixes_text_and_number(
        matches!(ls, ScalarType::Utf8), is_numeric_scalar(ls),
        matches!(rs, ScalarType::Utf8), is_numeric_scalar(rs),
    )
}

/// Validates the operands of an explicit scalar comparator.
pub(crate) fn validate_scalar_comparison_types(left: &LogicalType, right: &LogicalType) -> Result<()> {
    validate_comparison_pairs(left, right, |left, right| {
        if mixed_text_number(left, right) {
            return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "A scalar comparator cannot mix text and numbers"));
        }
        validate_comparable_pair(left, right)
    })
}

/// Validates the percentile's declared ranking type even when the group has no rows.
pub fn validate_percentile_order_types(ty: &LogicalType) -> Result<()> {
    validate_vector_order_family(ty)?;
    validate_comparison_types(ty, ty)
}

/// Validates the possible types of a sort key.
pub fn validate_sort_key_types(ty: &LogicalType) -> Result<()> {
    validate_vector_order_family(ty)?;
    validate_comparison_types(ty, ty)
}

/// Validates an ordered predicate, including mixed byte-buffer operands.
pub fn validate_predicate_comparison_types(left: &LogicalType, right: &LogicalType) -> Result<()> {
    let byte_buffer = |ty: &LogicalType| matches!(ty, LogicalType::Scalar(
        ScalarType::Utf8 | ScalarType::Keyword | ScalarType::Uuid | ScalarType::Binary | ScalarType::FixedSizeBinary(_)
    ));
    validate_comparison_pairs(left, right, |left, right| {
        if byte_buffer(left) && byte_buffer(right) { Ok(()) }
        else { validate_comparable_pair(left, right) }
    })
}

fn validate_comparison_pairs(
    left: &LogicalType,
    right: &LogicalType,
    validate: impl Fn(&LogicalType, &LogicalType) -> Result<()>,
) -> Result<()> {
    use types_step::ComparisonRoute;
    match types_step::comparison_route(
        is_null_only(left), is_null_only(right),
        matches!(left, LogicalType::Scalar(_)), matches!(right, LogicalType::Scalar(_)),
    ) {
        ComparisonRoute::Skip => Ok(()),
        ComparisonRoute::Direct => validate(left, right),
        ComparisonRoute::Legs => validate_comparison_leg_pairs(left, right, &validate),
    }
}

fn validate_comparison_leg_pairs(
    left: &LogicalType,
    right: &LogicalType,
    validate: &impl Fn(&LogicalType, &LogicalType) -> Result<()>,
) -> Result<()> {
    for l in left.legs() {
        if l == LogicalType::Null { continue; }
        for r in right.legs() {
            if r != LogicalType::Null { validate(&l, &r)?; }
        }
    }
    Ok(())
}

fn scalar_compare_class(ty: &ScalarType) -> ScalarCompareClass {
    match ty {
        ScalarType::Bool => ScalarCompareClass::Bool,
        ScalarType::Utf8 => ScalarCompareClass::Utf8,
        ScalarType::F16 => ScalarCompareClass::HalfFloat,
        _ => named_compare_class(ty),
    }
}

fn named_compare_class(ty: &ScalarType) -> ScalarCompareClass {
    match ty {
        ScalarType::Keyword => ScalarCompareClass::Keyword,
        ScalarType::Uuid => ScalarCompareClass::Uuid,
        ScalarType::Uri => ScalarCompareClass::Uri,
        ScalarType::Binary | ScalarType::FixedSizeBinary(_) => ScalarCompareClass::Binary,
        _ => scalar_compare_temporal_or_numeric(ty),
    }
}

fn scalar_compare_temporal_or_numeric(ty: &ScalarType) -> ScalarCompareClass {
    match ty {
        ScalarType::Time { .. } => ScalarCompareClass::Time,
        ScalarType::Duration(_) => ScalarCompareClass::Duration,
        ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro => scalar_compare_interval_class(ty),
        _ => types_step::comparison_family(is_numeric_scalar(ty), is_temporal_scalar(ty)),
    }
}

fn scalar_compare_interval_class(ty: &ScalarType) -> ScalarCompareClass {
    match ty {
        ScalarType::Interval(IntervalUnit::YearMonth) => ScalarCompareClass::IntervalYM,
        ScalarType::Interval(IntervalUnit::DayTime) => ScalarCompareClass::IntervalDT,
        ScalarType::Interval(IntervalUnit::MonthDayNano) => ScalarCompareClass::IntervalMDN,
        ScalarType::IntervalMonthDayMicro => ScalarCompareClass::IntervalMDM,
        _ => ScalarCompareClass::Other,
    }
}

fn validate_comparable_pair(left: &LogicalType, right: &LogicalType) -> Result<()> {
    let mismatch = || {
        Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("Cannot compare incompatible types {left:?} and {right:?}"))
    };
    let (LogicalType::Scalar(ls), LogicalType::Scalar(rs)) = (left, right) else {
        return Err(mismatch());
    };
    match types_step::comparable_pair_verdict(scalar_compare_class(ls), scalar_compare_class(rs)) {
        ComparePairVerdict::Ok => Ok(()),
        ComparePairVerdict::DifferentUnitIntervals => Err(Anomaly::from_code(
            crate::errors::CANNOT_COMPARE_DIFFERENT_UNIT_INTERVALS,
            "Cannot compare intervals with different units",
        )),
        ComparePairVerdict::Incompatible => Err(mismatch()),
    }
}

fn is_scalar_or_null(ty: &LogicalType) -> bool {
    use LogicalType as L;
    match ty {
        L::Scalar(_) | L::Null | L::Nothing => true,
        L::Maybe(value) | L::RunEndEncoded { value, .. } => is_scalar_or_null(value),
        L::Union(legs) => legs.iter().all(is_scalar_or_null),
        L::List { .. } | L::Struct(_) => false,
    }
}

/// Validates SQL equality legality across two logical types (refusing Set/Set equality).
pub fn validate_equality_types(left: &LogicalType, right: &LogicalType) -> Result<()> {
    if types_step::equality_short_circuit_ok(is_scalar_or_null(left), is_scalar_or_null(right)) {
        return Ok(());
    }
    validate_comparison_leg_pairs(left, right, &validate_equality_pair)
}

fn validate_equality_pair(l: &LogicalType, r: &LogicalType) -> Result<()> {
    use LogicalType::{List, Struct};
    match (l, r) {
        (List { kind: ListKind::Set, .. }, List { kind: ListKind::Set, .. }) =>
            Err(Anomaly::from_code(crate::errors::SET_EQUALITY, "Equality is not defined on Set values")),
        (List { element: le, .. }, List { element: re, .. }) => validate_equality_types(le, re),
        (Struct(lf), Struct(rf)) => validate_struct_equality(lf, rf),
        _ => Ok(()),
    }
}

fn validate_struct_equality(
    lf: &rtdb_storage_encoding::ordered::StructFields<LogicalType>,
    rf: &rtdb_storage_encoding::ordered::StructFields<LogicalType>,
) -> Result<()> {
    for (name, lt) in lf {
        if let Some(rt) = rf.get(name) { validate_equality_types(lt, rt)?; }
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
    fn a_common_decimal_type_keeps_every_digit_or_there_is_none() {
        let decimal = |precision, scale, bit_width| ScalarType::Decimal { precision, scale, bit_width };
        for (left, right, common) in [
            (decimal(38, 0, 128), decimal(38, 30, 128), Some(decimal(68, 30, 256))),
            (decimal(38, 30, 128), ScalarType::I64, Some(decimal(50, 30, 256))),
            (ScalarType::I32, decimal(10, 2, 128), Some(decimal(12, 2, 64))),
            (decimal(3, -2, 128), ScalarType::I8, Some(decimal(5, 0, 32))),
            (decimal(32, 0, 128), decimal(32, i32::MAX, 128), None),
            (decimal(32, i32::MAX, 128), ScalarType::I64, None),
            (decimal(1, i32::MIN, 128), decimal(1, 0, 128), None),
            (decimal(32, -100, 128), decimal(32, 100, 128), Some(decimal(232, 100, 256))),
            (decimal(i32::MAX, 0, 256), decimal(1, 1, 32), None),
            (decimal(i32::MAX, 1, 256), decimal(1, 1, 32), Some(decimal(i32::MAX, 1, 256))),
        ] {
            assert_eq!(promote_scalar(&left, &right), common, "{left:?} {right:?}");
            assert_eq!(promote_scalar(&right, &left), common, "{right:?} {left:?}");
        }
        assert_eq!(promote_scalar(&decimal(38, 30, 128), &ScalarType::F32), Some(ScalarType::F64));
    }

    /// (Unrun.)
    #[test]
    fn a_common_type_is_the_same_in_either_order() {
        use ScalarType as S;
        let at = |unit, zone: Option<&str>| S::Timestamp { unit, timezone: zone.map(str::to_owned) };
        let second = |zone| at(TimeUnit::Second, zone);
        let decimal = |precision, scale, bit_width| S::Decimal { precision, scale, bit_width };
        for (left, right, common) in [
            (second(Some("Europe/Paris")), at(TimeUnit::Millisecond, Some("Asia/Tokyo")), Some(at(TimeUnit::Millisecond, Some("Z")))),
            (second(Some("Europe/Paris")), at(TimeUnit::Millisecond, Some("Europe/Paris")), Some(at(TimeUnit::Millisecond, Some("Europe/Paris")))),
            (second(Some("Europe/Paris")), second(None), Some(second(Some("Europe/Paris")))),
            (S::DateDay, second(None), Some(at(TimeUnit::Microsecond, None))),
            (S::I16, S::I64, Some(S::I64)),
            (S::I16, S::U8, Some(S::I16)),
            (S::I8, S::U8, Some(S::I16)),
            (S::I64, S::U64, Some(decimal(20, 0, 128))),
            (S::I32, S::F32, Some(S::F32)),
            (S::I64, S::F32, Some(S::F64)),
            (S::I64, S::F16, Some(S::F64)),
            (S::I32, S::F16, Some(S::F32)),
            (S::I64, S::Utf8, None),
        ] {
            assert_eq!(promote_scalar(&left, &right), common, "{left:?} {right:?}");
            assert_eq!(promote_scalar(&right, &left), common, "{right:?} {left:?}");
        }
    }

    #[test]
    fn comparison_validation_distinguishes_scalar_order_from_heterogeneous_order() {
        let ym = LogicalType::Scalar(ScalarType::Interval(IntervalUnit::YearMonth));
        let mdn = LogicalType::Scalar(ScalarType::Interval(IntervalUnit::MonthDayNano));
        assert_eq!(
            validate_comparison_types(&ym, &mdn).unwrap_err().code.name,
            "rtdb.lang/cannot-compare-different-unit-intervals"
        );
        let number = LogicalType::Scalar(ScalarType::I64);
        let text = LogicalType::Scalar(ScalarType::Utf8);
        assert!(validate_comparison_types(&number, &text).is_ok());
        assert!(validate_scalar_comparison_types(&number, &text).is_err());
    }
}
