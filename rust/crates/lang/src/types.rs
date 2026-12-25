//! Single source of type-promotion, temporal-unification, comparison/equality validation, and
//! cast/temporal-field vocabulary in `rtdb-lang` below `rtdb-plan` (Pass I §3.4, M17).

use rtdb_value::{
    coercion::Width,
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    logical::{IntervalUnit, ListKind, LogicalType, ScalarType, TimeUnit},
};
use serde::{Deserialize, Serialize};

use crate::common_type::{CommonZone, Number, common_number, common_zone, finer_unit};
use crate::operator_type::{Arithmetic, Kind, Operator, Span, operator_of};

/// Only reachable COALESCE arguments contribute result types.
/// An unbound parameter cannot rule out later arguments.
pub fn try_coalesce_type<E>(
    types: impl IntoIterator<Item = std::result::Result<LogicalType, E>>,
) -> std::result::Result<LogicalType, E> {
    let mut result = LogicalType::Nothing;
    for ty in types {
        let ty = ty?;
        if ty == LogicalType::Nothing { continue; }
        for leg in ty.legs() {
            if leg != LogicalType::Null { result = result.join(&leg); }
        }
        if !ty.nullable() { return Ok(result); }
    }
    Ok(result.maybe())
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

/// SQL interval qualifier field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IntervalField {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

impl IntervalField {
    pub fn name(self) -> &'static str {
        match self {
            Self::Year => "YEAR",
            Self::Month => "MONTH",
            Self::Day => "DAY",
            Self::Hour => "HOUR",
            Self::Minute => "MINUTE",
            Self::Second => "SECOND",
        }
    }

    pub fn parse(name: &str) -> Result<Self> {
        match name {
            "YEAR" => Ok(Self::Year),
            "MONTH" => Ok(Self::Month),
            "DAY" => Ok(Self::Day),
            "HOUR" => Ok(Self::Hour),
            "MINUTE" => Ok(Self::Minute),
            "SECOND" => Ok(Self::Second),
            _ => Err(Anomaly::from_code(crate::errors::INVALID_INTERVAL_UNITS, format!("Unknown interval field: {name}"))),
        }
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
        matches!(self.start, IntervalField::Year | IntervalField::Month)
    }

    pub fn result_type(&self, source: &LogicalType) -> LogicalType {
        let is_int = matches!(
            source,
            LogicalType::Scalar(
                ScalarType::I8
                    | ScalarType::I16
                    | ScalarType::I32
                    | ScalarType::I64
                    | ScalarType::U8
                    | ScalarType::U16
                    | ScalarType::U32
                    | ScalarType::U64
            )
        );
        let scalar = if self.year_month() {
            ScalarType::Interval(IntervalUnit::YearMonth)
        } else if (self.end.is_none() && matches!(source, LogicalType::Scalar(ScalarType::Utf8)))
            || is_int
            || self.fractional_precision.unwrap_or(0) <= 6
        {
            ScalarType::IntervalMonthDayMicro
        } else {
            ScalarType::Interval(IntervalUnit::MonthDayNano)
        };
        LogicalType::Scalar(scalar)
    }

    pub fn validate_units(&self) -> Result<()> {
        use IntervalField as F;
        let Some(end) = self.end else { return Ok(()); };
        let valid = matches!(
            (self.start, end),
            (F::Year, F::Month)
                | (F::Day, F::Hour | F::Minute | F::Second)
                | (F::Hour, F::Minute | F::Second)
                | (F::Minute, F::Second)
        );
        if valid {
            return Ok(());
        }
        let message = match self.start {
            F::Year => "If YEAR specified as the interval start field, MONTH must be the end field.",
            F::Month => "MONTH is not permitted as the interval start field.",
            _ => "Interval end field must have less significance than the start field.",
        };
        Err(Anomaly::from_code(crate::errors::INVALID_INTERVAL_UNITS, message)
            .with_context("start-unit", self.start.name().into())
            .with_context("end-unit", end.name().into()))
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
        use IntervalField as F;
        if matches!(leg, LogicalType::Scalar(
            ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
                | ScalarType::U8 | ScalarType::U16 | ScalarType::U32 | ScalarType::U64
        )) {
            if let Some(end) = self.end {
                return Err(Anomaly::from_code(crate::errors::ATTEMPTING_TO_CAST_INT_TO_MULTI_FIELD_INTERVAL, "Cannot cast integer to a multi field interval")
                    .with_context("start-field", self.start.name().into())
                    .with_context("end-field", end.name().into()));
            }
            return Ok(());
        }
        self.require_duration_compatibility(leg)?;
        let text = matches!(leg, LogicalType::Scalar(ScalarType::Utf8));
        if text { self.validate_units()?; }
        let leading = option(IntervalPrecision::Leading)?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::INVALID_INTERVAL_PRECISION, "Interval cast requires leading-precision")
        })?;
        if !(1..=8).contains(&leading) {
            return Err(Anomaly::from_code(crate::errors::INVALID_INTERVAL_PRECISION, if leading < 1 {
                    "The minimum leading field precision is 1."
                } else {
                    "The maximum leading field precision is 8."
                })
            .with_context("precision", leading.into()));
        }
        self.leading_precision = Some(leading);
        if !text { self.validate_units()?; }
        let consume_fraction_before_family_check = self.end == Some(F::Second) || self.start == F::Second && text;
        if consume_fraction_before_family_check {
            let fraction = option(IntervalPrecision::Fractional)?.ok_or_else(missing_interval_fraction)?;
            fractional_precision(fraction, true)?;
            self.fractional_precision = Some(fraction);
        }
        if matches!(leg, LogicalType::Scalar(ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro)) {
            let source_ym = matches!(leg, LogicalType::Scalar(ScalarType::Interval(IntervalUnit::YearMonth)));
            if self.year_month() != source_ym {
                return Err(Anomaly::from_code(crate::errors::UNSUPPORTED_CAST, if source_ym {
                    "Cannot cast a Year-Month interval with a non Year-Month interval qualifier"
                } else {
                    "Cannot cast a non Year-Month interval with a Year-Month interval qualifier"
                }));
            }
        }
        let needs_fraction = !self.year_month() && (self.end.is_some() || !text || self.start == F::Second);
        if needs_fraction && !consume_fraction_before_family_check {
            self.fractional_precision = Some(option(IntervalPrecision::Fractional)?.ok_or_else(missing_interval_fraction)?);
        }
        Ok(())
    }

    fn require_duration_compatibility(&self, leg: &LogicalType) -> Result<()> {
        if matches!(leg, LogicalType::Scalar(ScalarType::Duration(_))) && self.year_month() {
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
    if !(0..=9).contains(&precision) {
        return Err(Anomaly::from_code(
            if interval {
                crate::errors::INVALID_INTERVAL_FRACTIONAL_PRECISION
            } else {
                crate::errors::INVALID_FRACTIONAL_PRECISION
            },
            if precision < 0 {
                "The minimum fractional seconds precision is 0."
            } else {
                "The maximum fractional seconds precision is 9."
            },
        )
        .with_context("fractional-precision", precision.into()));
    }
    Ok(precision as u32)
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
        LogicalType::Nothing | LogicalType::Null => false,
        LogicalType::Scalar(scalar) => matches!(scalar, ScalarType::RegClass | ScalarType::RegProc),
        LogicalType::List { element, .. } => names_object(element),
        LogicalType::Struct(fields) => fields.iter().any(|(_, ty)| names_object(ty)),
        LogicalType::Maybe(value) | LogicalType::RunEndEncoded { value, .. } => names_object(value),
        LogicalType::Union(legs) => legs.iter().any(names_object),
    }
}

/// Explicit cast target type shared by `rtdb-lang::cast`, `rtdb-plan::Expr::Cast`, SQL, and XTQL.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CastTarget {
    Logical(LogicalType),
    DecimalDefault,
    Decimal { precision: i32, scale: i32, bit_width: u16 },
    Varchar { max_len: Option<u32> },
    Char { len: Option<u32> },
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
            LogicalType::Scalar(ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro) => {
                Self::IntervalDefault
            }
            LogicalType::Scalar(ScalarType::RegClass) => Self::RegClass,
            LogicalType::Scalar(ScalarType::RegProc) => Self::RegProc,
            LogicalType::Scalar(ScalarType::Oid) => Self::Oid,
            LogicalType::Scalar(ScalarType::Decimal {
                precision,
                scale,
                bit_width,
            }) => Self::Decimal {
                precision,
                scale,
                bit_width,
            },
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) => Self::Timestamp {
                unit,
                timezone: match timezone {
                    Some(z) => CastTimezone::Explicit(z),
                    None => CastTimezone::Local,
                },
                precision: None,
            },
            LogicalType::Scalar(ScalarType::Time { unit, .. }) => Self::Time {
                unit,
                precision: None,
            },
            LogicalType::Scalar(ScalarType::Duration(unit)) => Self::Duration {
                unit,
                precision: None,
            },
            LogicalType::List {
                kind: ListKind::List,
                element,
            } => Self::List(Box::new(Self::fixed(*element))),
            other => Self::Logical(other),
        }
    }

    /// The target of an SQL cast to `data_type`, also where a client declares the type of a parameter.
    pub fn sql(data_type: LogicalType) -> Self {
        match data_type {
            LogicalType::Maybe(inner) => Self::sql(*inner),
            LogicalType::Scalar(ScalarType::I8) => Self::SqlInteger(SqlInteger::I8),
            LogicalType::Scalar(ScalarType::I16) => Self::SqlInteger(SqlInteger::I16),
            LogicalType::Scalar(ScalarType::I32) => Self::SqlInteger(SqlInteger::I32),
            LogicalType::Scalar(ScalarType::I64) => Self::SqlInteger(SqlInteger::I64),
            LogicalType::Scalar(ScalarType::F32) => Self::SqlReal,
            LogicalType::Scalar(ScalarType::Utf8) => Self::SqlText,
            LogicalType::List { kind: ListKind::List, element } => Self::List(Box::new(Self::sql(*element))),
            other => Self::fixed(other),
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
            Self::DecimalDefault | Self::Decimal { .. } | Self::Varchar { .. } | Self::Char { .. } | Self::Timestamp { .. }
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
        let Some(precision) = precision else {
            return Ok(Self::DecimalDefault);
        };
        if precision > 64 {
            return Err(Anomaly::from_code(crate::errors::UNSUPPORTED_PRECISION, format!("Unsupported precision: {precision}")));
        }
        let precision = i32::try_from(precision).map_err(|_| {
            Anomaly::from_code(OVERFLOW_ERROR, "Decimal precision exceeds signed 32 bits")
        })?;
        let scale = i32::try_from(scale.unwrap_or(0)).map_err(|_| {
            Anomaly::from_code(OVERFLOW_ERROR, "Decimal scale exceeds signed 32 bits")
        })?;
        Ok(Self::Decimal {
            precision,
            scale,
            bit_width: if precision <= 32 { 128 } else { 256 },
        })
    }

    /// Binds a `CastTimezone::Session` target to an explicit zone string.
    pub fn bind_timezone(&self, timezone: &str) -> Self {
        match self {
            Self::Timestamp {
                unit,
                timezone: CastTimezone::Session,
                precision,
            } => Self::Timestamp {
                unit: *unit,
                timezone: CastTimezone::Explicit(timezone.to_owned()),
                precision: *precision,
            },
            Self::List(element) => Self::List(Box::new(element.bind_timezone(timezone))),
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
            Self::SqlInteger(integer) => LogicalType::Scalar(integer.scalar_type()),
            Self::SqlReal => LogicalType::Scalar(ScalarType::F32),
            Self::ExplicitLogical(ty) => ty.unencoded(),
            Self::WithTemporalPrecision { target, .. } | Self::SqlTemporal { target, .. } => target.logical_type(),
            Self::DecimalDefault => default_decimal_type(),
            Self::Decimal {
                precision,
                scale,
                bit_width,
                ..
            } => LogicalType::Scalar(ScalarType::Decimal {
                precision: *precision,
                scale: *scale,
                bit_width: *bit_width,
            }),
            Self::Varchar { .. } | Self::Char { .. } | Self::SqlText => LogicalType::Scalar(ScalarType::Utf8),
            Self::Timestamp { unit, timezone, .. } => LogicalType::Scalar(ScalarType::Timestamp {
                unit: *unit,
                timezone: match timezone {
                    CastTimezone::Local => None,
                    CastTimezone::Session => Some("UTC".to_owned()),
                    CastTimezone::Explicit(z) => Some(z.clone()),
                },
            }),
            Self::Time { unit, .. } => {
                let bit_width = match unit {
                    TimeUnit::Second | TimeUnit::Millisecond => 32,
                    TimeUnit::Microsecond | TimeUnit::Nanosecond => 64,
                };
                LogicalType::Scalar(ScalarType::Time {
                    unit: *unit,
                    bit_width,
                })
            }
            Self::Duration { unit, .. } => LogicalType::Scalar(ScalarType::Duration(*unit)),
            Self::IntervalDefault => LogicalType::Scalar(ScalarType::IntervalMonthDayMicro),
            Self::Interval(q) => q.result_type(&LogicalType::Scalar(ScalarType::Utf8)),
            Self::DeferredInterval(q) => q.result_type(&LogicalType::Scalar(ScalarType::Utf8)),
            Self::List(element) => LogicalType::list(element.logical_type()),
            Self::RegClass => LogicalType::Scalar(ScalarType::RegClass),
            Self::RegProc => LogicalType::Scalar(ScalarType::RegProc),
            Self::Oid => LogicalType::Scalar(ScalarType::Oid),
        }
    }

    /// Computes each source leg's result type, preserving nullability, decimal defaults, and interval units.
    pub fn result_type(&self, source: &LogicalType) -> LogicalType {
        if *source == LogicalType::Nothing {
            return LogicalType::Nothing;
        }
        let results: Vec<LogicalType> = source
            .legs()
            .into_iter()
            .map(|leg| {
                if leg == LogicalType::Null {
                    return leg;
                }
                match self {
                    Self::DecimalDefault => {
                        if matches!(leg, LogicalType::Scalar(ScalarType::Decimal { .. })) {
                            leg
                        } else {
                            default_decimal_type()
                        }
                    }
                    Self::Interval(q) => q.result_type(&leg),
                    Self::DeferredInterval(q) => q.result_type(&leg),
                    Self::IntervalDefault => match leg {
                        LogicalType::Scalar(
                            ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro,
                        ) => leg,
                        LogicalType::Scalar(ScalarType::Duration(TimeUnit::Nanosecond)) => {
                            LogicalType::Scalar(ScalarType::Interval(IntervalUnit::MonthDayNano))
                        }
                        _ => LogicalType::Scalar(ScalarType::IntervalMonthDayMicro),
                    },
                    Self::List(element) => {
                        let inner_src = match leg {
                            LogicalType::List { element, .. } => *element,
                            LogicalType::Scalar(ScalarType::Utf8) => {
                                LogicalType::Scalar(ScalarType::Utf8).maybe()
                            }
                            _ => LogicalType::Nothing,
                        };
                        LogicalType::list(element.result_type(&inner_src))
                    }
                    _ => self.logical_type(),
                }
            })
            .collect();
        LogicalType::join_all(&results)
    }

    /// Validates source-leg precision and temporal/interval compatibility.
    pub fn validate_source(&self, source: &LogicalType) -> Result<()> {
        match self {
            Self::Time { precision, .. } => {
                for leg in source.legs() {
                    if matches!(leg, LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli)) {
                        return Err(Anomaly::from_code(crate::errors::CAST_ERROR, format!("Unsupported cast: {leg:?} -> {:?}", self.logical_type())));
                    }
                    if matches!(leg, LogicalType::Scalar(ScalarType::Utf8)) {
                        if let Some(p) = precision {
                            fractional_precision(*p, false)?;
                        }
                    }
                }
                Ok(())
            }
            Self::Timestamp { precision, .. } => {
                for leg in source.legs() {
                    if matches!(leg, LogicalType::Scalar(ScalarType::Utf8)) {
                        if let Some(p) = precision {
                            fractional_precision(*p, false)?;
                        }
                    }
                }
                Ok(())
            }
            Self::Duration { precision, .. } => {
                for leg in source.legs() {
                    if let LogicalType::Scalar(ScalarType::Interval(
                        unit @ (IntervalUnit::YearMonth | IntervalUnit::DayTime),
                    )) = leg
                    {
                        let name = if unit == IntervalUnit::YearMonth {
                            "year-month"
                        } else {
                            "day-time"
                        };
                        return Err(Anomaly::from_code(crate::errors::INVALID_CAST, format!("Cannot cast a {name} interval to a duration"))
                        .with_context("interval-unit", name.into()));
                    }
                    if matches!(
                        leg,
                        LogicalType::Scalar(
                            ScalarType::Utf8
                                | ScalarType::Interval(_)
                                | ScalarType::IntervalMonthDayMicro
                        )
                    ) {
                        if let Some(p) = precision {
                            fractional_precision(*p, false)?;
                        }
                    }
                }
                Ok(())
            }
            Self::SqlTemporal { target, .. } => target.validate_source(source),
            Self::Interval(q) => q.validate_source(source),
            Self::DeferredInterval(q) => {
                for leg in source.legs() {
                    if !matches!(leg, LogicalType::Null | LogicalType::Nothing) {
                        q.resolve(&leg)?;
                    }
                }
                Ok(())
            },
            Self::WithTemporalPrecision { target, precision } => {
                target.validate_source(source)?;
                if source.legs().iter().any(|leg| target.consumes_temporal_precision(leg)) {
                    fractional_precision(precision.planning()?, false)?;
                }
                Ok(())
            },
            Self::ExplicitLogical(written) => {
                let target = written.unencoded();
                for leg in source.legs().into_iter().filter(|leg| *leg != LogicalType::Null) {
                    if matches!(target, LogicalType::Maybe(_)) || leg == target {
                        return Err(Anomaly::from_code(crate::errors::CAST_ERROR, format!("Unsupported cast: {leg:?} -> {written:?}")));
                    }
                }
                Ok(())
            }
            Self::List(element) => {
                for leg in source.legs() {
                    match leg {
                        LogicalType::List {
                            kind: ListKind::List,
                            element: inner,
                        } => element.validate_source(&inner)?,
                        LogicalType::Scalar(ScalarType::Utf8) => {
                            if matches!(element.as_ref(), Self::Logical(LogicalType::Maybe(_))) {
                                return Err(Anomaly::from_code(crate::errors::CAST_ERROR, "A text array requires a concrete element cast"));
                            }
                            element.validate_source(&LogicalType::Scalar(ScalarType::Utf8).maybe())?
                        }
                        _ => (),
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn consumes_temporal_precision(&self, source: &LogicalType) -> bool {
        matches!(source, LogicalType::Scalar(ScalarType::Utf8))
            || matches!((self, source), (Self::Duration { .. }, LogicalType::Scalar(
                ScalarType::Interval(IntervalUnit::MonthDayNano) | ScalarType::IntervalMonthDayMicro
            )))
    }

    pub fn with_deferred_temporal_precision(self, precision: DeferredPrecision) -> Result<Self> {
        match precision {
            DeferredPrecision::Number { planning, execution: Some(execution) } if planning == execution => {
                self.with_precision(execution)
            },
            _ => Ok(Self::WithTemporalPrecision { target: Box::new(self), precision }),
        }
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
        let base = std::mem::size_of::<Self>();
        let extra = match self {
            Self::Logical(ty) | Self::ExplicitLogical(ty) => ty.retained_bytes()?,
            Self::DeferredInterval(q) => q.retained_bytes()?,
            Self::Timestamp {
                timezone: CastTimezone::Explicit(z),
                ..
            } => z.capacity(),
            Self::List(inner) | Self::WithTemporalPrecision { target: inner, .. } | Self::SqlTemporal { target: inner, .. } => inner.retained_bytes()?,
            _ => 0,
        };
        base.checked_add(extra).ok_or_else(|| {
            Anomaly::from_code(crate::errors::ALLOCATION_OVERFLOW, "CastTarget exceeds addressable memory")
        })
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
    if left == right {
        return Some(left.clone());
    }
    if let (Some(left), Some(right)) = (number_of(left), number_of(right)) {
        return common_number(left, right).map(scalar_of);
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

pub(crate) fn number_of(ty: &ScalarType) -> Option<Number> {
    use ScalarType as S;
    Some(match ty {
        S::I8 => Number::Signed(Width::W8),
        S::I16 => Number::Signed(Width::W16),
        S::I32 => Number::Signed(Width::W32),
        S::I64 => Number::Signed(Width::W64),
        S::U8 => Number::Unsigned(Width::W8),
        S::U16 => Number::Unsigned(Width::W16),
        S::U32 => Number::Unsigned(Width::W32),
        S::U64 => Number::Unsigned(Width::W64),
        S::F16 => Number::Half,
        S::F32 => Number::Real,
        S::F64 => Number::Double,
        S::Decimal { precision, scale, bit_width } => Number::Decimal { precision: *precision, scale: *scale, bit_width: *bit_width },
        _ => return None,
    })
}

fn scalar_of(number: Number) -> ScalarType {
    use ScalarType as S;
    match number {
        Number::Signed(Width::W8) => S::I8,
        Number::Signed(Width::W16) => S::I16,
        Number::Signed(Width::W32) => S::I32,
        Number::Signed(Width::W64) => S::I64,
        Number::Unsigned(Width::W8) => S::U8,
        Number::Unsigned(Width::W16) => S::U16,
        Number::Unsigned(Width::W32) => S::U32,
        Number::Unsigned(Width::W64) => S::U64,
        Number::Half => S::F16,
        Number::Real => S::F32,
        Number::Double => S::F64,
        Number::Decimal { precision, scale, bit_width } => S::Decimal { precision, scale, bit_width },
    }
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
            let timezone = match common_zone(ltz.is_some(), rtz.is_some(), ltz == rtz) {
                CommonZone::Local => None,
                CommonZone::Named => ltz.clone().or_else(|| rtz.clone()),
                CommonZone::Utc => Some("Z".to_owned()),
            };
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

fn kind_of(ty: &ScalarType) -> Option<Kind> {
    use ScalarType as S;
    Some(match ty {
        S::DateDay | S::DateMilli => Kind::Date,
        S::Timestamp { unit, timezone } => Kind::Timestamp { unit: *unit, zoned: timezone.is_some() },
        S::Time { unit, .. } => Kind::Time(*unit),
        S::Duration(unit) => Kind::Duration(*unit),
        S::Interval(IntervalUnit::YearMonth) => Kind::Interval(Span::Months),
        S::Interval(IntervalUnit::DayTime) => Kind::Interval(Span::Days),
        S::Interval(IntervalUnit::MonthDayNano) => Kind::Interval(Span::Nano),
        S::IntervalMonthDayMicro => Kind::Interval(Span::Micro),
        _ => Kind::Number(number_of(ty)?),
    })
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
        Kind::Interval(Span::Months) => S::Interval(IntervalUnit::YearMonth),
        Kind::Interval(Span::Days) => S::Interval(IntervalUnit::DayTime),
        Kind::Interval(Span::Nano) => S::Interval(IntervalUnit::MonthDayNano),
        Kind::Interval(Span::Micro) => S::IntervalMonthDayMicro,
        // No operator gives one.
        Kind::Date | Kind::Time(_) => return None,
    })
}

/// The type of an operator over two logical types, leg by leg, as a plan gives it.
pub(crate) fn arithmetic_result(op: Arithmetic, args: &[LogicalType]) -> Result<LogicalType> {
    let refused = || Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "The operator does not take these types");
    let [left, right] = args else { return Err(refused()); };
    if args.contains(&LogicalType::Nothing) { return Ok(LogicalType::Nothing); }
    let mut results = Vec::new();
    for left in left.legs() {
        for right in right.legs() {
            results.push(match (&left, &right) {
                (LogicalType::Null, _) | (_, LogicalType::Null) => LogicalType::Null,
                (LogicalType::Scalar(left), LogicalType::Scalar(right)) =>
                    LogicalType::Scalar(arithmetic_scalar(op, left, right).ok_or_else(refused)?),
                _ => return Err(refused()),
            });
        }
    }
    Ok(LogicalType::join_all(&results))
}

/// Computes the least upper bound across a slice of logical types (Pass I §3.4, M17).
pub fn least_upper_bound(types: &[LogicalType]) -> Option<LogicalType> {
    let mut nullable = false;
    let mut current: Option<LogicalType> = None;
    for ty in types {
        match ty {
            LogicalType::Nothing => continue,
            LogicalType::Null => {
                nullable = true;
                continue;
            }
            LogicalType::Scalar(_) => {
                current = match current {
                    None => Some(ty.clone()),
                    Some(acc) => Some(lub_nonnull(&acc, ty)?),
                };
                continue;
            }
            LogicalType::Maybe(inner) if matches!(inner.as_ref(), LogicalType::Scalar(_)) => {
                nullable = true;
                current = match current {
                    None => Some(inner.as_ref().clone()),
                    Some(acc) => Some(lub_nonnull(&acc, inner)?),
                };
                continue;
            }
            _ => {}
        }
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
    validate_comparison_pairs(left, right, validate_comparable_pair)
}

fn validate_vector_order_family(ty: &LogicalType) -> Result<()> {
    if ty.contains_scalar(&ScalarType::Utf8) && ty.any_scalar_leg(is_numeric_scalar) {
        return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "An ordered vector cannot mix text and numbers"));
    }
    Ok(())
}

/// Validates the operands of an explicit scalar comparator.
pub(crate) fn validate_scalar_comparison_types(left: &LogicalType, right: &LogicalType) -> Result<()> {
    validate_comparison_pairs(left, right, |left, right| {
        use ScalarType as S;
        match (left, right) {
            (LogicalType::Scalar(S::Uri), LogicalType::Scalar(S::Uri)) => Ok(()),
            (LogicalType::Scalar(S::Utf8), LogicalType::Scalar(numeric))
            | (LogicalType::Scalar(numeric), LogicalType::Scalar(S::Utf8)) if is_numeric_scalar(numeric) => {
                Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "A scalar comparator cannot mix text and numbers"))
            }
            _ => validate_comparable_pair(left, right),
        }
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
    if matches!(left, LogicalType::Null | LogicalType::Nothing)
        || matches!(right, LogicalType::Null | LogicalType::Nothing)
    {
        return Ok(());
    }
    if matches!(left, LogicalType::Scalar(_)) && matches!(right, LogicalType::Scalar(_)) {
        return validate(left, right);
    }
    for l in left.legs() {
        for r in right.legs() {
            if l == LogicalType::Null || r == LogicalType::Null {
                continue;
            }
            validate(&l, &r)?;
        }
    }
    Ok(())
}

fn validate_comparable_pair(left: &LogicalType, right: &LogicalType) -> Result<()> {
    use ScalarType as S;
    let mismatch = || {
        Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("Cannot compare incompatible types {left:?} and {right:?}"))
    };
    let (LogicalType::Scalar(ls), LogicalType::Scalar(rs)) = (left, right) else {
        return Err(mismatch());
    };
    match (ls, rs) {
        (S::Bool, S::Bool)
        | (S::Utf8, S::Utf8)
        | (S::Keyword, S::Keyword)
        | (S::Uuid, S::Uuid)
        // By their normal form, as they are equal.
        | (S::Uri, S::Uri)
        | (S::Binary | S::FixedSizeBinary(_), S::Binary | S::FixedSizeBinary(_))
        | (S::Time { .. }, S::Time { .. })
        | (S::Duration(_), S::Duration(_)) => Ok(()),
        (a, b) if is_numeric_scalar(a) && is_numeric_scalar(b) && !matches!(a, S::F16) && !matches!(b, S::F16) => {
            Ok(())
        }
        // Numbers and text have independent positions in the generic value order.
        (S::Utf8, numeric) | (numeric, S::Utf8)
            if is_numeric_scalar(numeric) && !matches!(numeric, S::F16) => Ok(()),
        (a, b) if is_temporal_scalar(a) && is_temporal_scalar(b) => Ok(()),
        (S::Interval(IntervalUnit::YearMonth), S::Interval(IntervalUnit::YearMonth))
        | (S::Interval(IntervalUnit::MonthDayNano), S::Interval(IntervalUnit::MonthDayNano))
        | (S::IntervalMonthDayMicro, S::IntervalMonthDayMicro) => Ok(()),
        (S::Interval(IntervalUnit::DayTime), S::Interval(IntervalUnit::DayTime)) => Err(mismatch()),
        (
            S::Interval(_) | S::IntervalMonthDayMicro,
            S::Interval(_) | S::IntervalMonthDayMicro,
        ) => Err(Anomaly::from_code(crate::errors::CANNOT_COMPARE_DIFFERENT_UNIT_INTERVALS, "Cannot compare intervals with different units")),
        _ => Err(mismatch()),
    }
}

/// Validates SQL equality legality across two logical types (refusing Set/Set equality).
pub fn validate_equality_types(left: &LogicalType, right: &LogicalType) -> Result<()> {
    if matches!(left, LogicalType::Scalar(_) | LogicalType::Null | LogicalType::Nothing)
        && matches!(right, LogicalType::Scalar(_) | LogicalType::Null | LogicalType::Nothing)
    {
        return Ok(());
    }
    for l in left.legs() {
        for r in right.legs() {
            if l == LogicalType::Null || r == LogicalType::Null {
                continue;
            }
            if matches!(l, LogicalType::List { kind: ListKind::Set, .. })
                && matches!(r, LogicalType::List { kind: ListKind::Set, .. })
            {
                return Err(Anomaly::from_code(crate::errors::SET_EQUALITY, "Equality is not defined on Set values"));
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
