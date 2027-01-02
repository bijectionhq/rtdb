//! The PostgreSQL types: their catalog fields, their names, and the logical types that they carry.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pg_type_step;

use {rtdb_value::error::{Anomaly, Result}, crate::logical::{ListKind, LogicalType, ScalarType, TimeUnit}};
pub use pg_type_step::PgType;

use rtdb_value::errors::UNSUPPORTED_NUMERIC_WIDTH;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PgTypeDescriptor {
    pub name: &'static str,
    pub oid: i32,
    pub length: i16,
    pub category: char,
    pub send: &'static str,
    pub receive: &'static str,
    pub array_oid: Option<i32>,
    pub element_oid: Option<i32>,
    pub input: Option<&'static str>,
    pub output: Option<&'static str>,
}

impl PgType {
    pub const ALL: &'static [Self] = &[
        Self::Int8, Self::Int4, Self::Int2, Self::Float4, Self::Float8, Self::Bool, Self::Text,
        Self::VarChar, Self::Numeric, Self::Timestamp, Self::TimestampTz, Self::Date, Self::Time,
        Self::Interval, Self::Duration, Self::TsTzRange, Self::Bytes, Self::Int4s, Self::Int8s,
        Self::Texts, Self::Uuid, Self::Keyword, Self::Oid, Self::RegClass, Self::RegProc,
        Self::Json, Self::Jsonb, Self::Transit, Self::Float4s, Self::Float8s,
    ];

    pub fn descriptor(self) -> PgTypeDescriptor {
        let (name, oid, length, category, send, receive) = pg_type_step::catalog_fields(self);
        let element_oid = pg_type_step::element_oid(oid);
        let (input, output) = pg_type_step::array_io(element_oid.is_some(), self == Self::Uuid);
        PgTypeDescriptor {
            name, oid, length, category, send, receive,
            array_oid: pg_type_step::array_oid(oid, self == Self::Null),
            element_oid, input, output,
        }
    }

    /// OID zero is the untyped protocol parameter; unknown OIDs remain absent.
    pub fn from_oid(oid: i32) -> Option<Self> {
        if pg_type_step::untyped_oid(oid) { return Some(Self::Default); }
        Self::ALL.iter().copied().find(|ty| ty.descriptor().oid == oid)
    }

    /// The declared Arrow parameter type; JSON and Transit decode to value-dependent types.
    pub fn logical_type(self) -> Option<LogicalType> {
        match self {
            Self::Null => Some(LogicalType::Null),
            Self::Json | Self::JsonLd | Self::Jsonb | Self::Transit => None,
            Self::TsTzRange => Some(LogicalType::List {
                kind: ListKind::TimestampTzRange, element: Box::new(Self::TimestampTz.logical_type()?),
            }),
            Self::Float4s | Self::Float8s | Self::Texts | Self::Int4s | Self::Int8s => {
                let element = pg_type_step::array_member(self)?;
                Some(LogicalType::list(element.logical_type()?.maybe()))
            }
            Self::Default | Self::Text | Self::VarChar | Self::Int8 | Self::Int4 | Self::Int2
            | Self::Float4 | Self::Float8 | Self::Bool | Self::Numeric | Self::Timestamp
            | Self::TimestampTz | Self::Date | Self::Time | Self::Interval | Self::Duration
            | Self::Bytes | Self::Uuid | Self::Keyword | Self::Oid | Self::RegClass | Self::RegProc =>
                Some(LogicalType::Scalar(self.scalar_type())),
        }
    }

    fn scalar_type(self) -> ScalarType {
        use ScalarType as S;
        match self {
            Self::Int8 => S::I64, Self::Int4 => S::I32, Self::Int2 => S::I16,
            Self::Float4 => S::F32, Self::Float8 => S::F64,
            Self::Numeric => S::Decimal { precision: 32, scale: 0, bit_width: 128 },
            other => other.non_numeric_type(),
        }
    }

    fn non_numeric_type(self) -> ScalarType {
        use ScalarType as S;
        match self {
            Self::Timestamp => S::Timestamp { unit: TimeUnit::Microsecond, timezone: None },
            Self::TimestampTz => S::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) },
            Self::Date => S::DateDay, Self::Time => S::Time { unit: TimeUnit::Microsecond, bit_width: 64 },
            Self::Interval => S::IntervalMonthDayMicro, Self::Duration => S::Duration(TimeUnit::Microsecond),
            other => other.plain_type(),
        }
    }

    fn plain_type(self) -> ScalarType {
        use ScalarType as S;
        match self {
            Self::Bytes => S::Binary, Self::Bool => S::Bool,
            Self::Uuid => S::Uuid, Self::Keyword => S::Keyword, Self::Oid => S::Oid,
            Self::RegClass => S::RegClass, Self::RegProc => S::RegProc,
            _ => S::Utf8,
        }
    }

    /// Map union legs independently and widen mixed widths within a numeric family.
    pub fn from_logical(ty: &LogicalType) -> Result<Self> {
        use LogicalType as L;
        Ok(match ty {
            L::Nothing | L::Null => Self::Null,
            L::Maybe(value) | L::RunEndEncoded { value, .. } => return Self::from_logical(value),
            L::Union(legs) => {
                // Even after a conflict, later legs can fail with an unsupported width.
                let mut result = Self::Null;
                for leg in legs {
                    result = result.merge_leg(Self::from_logical(leg)?);
                }
                result
            }
            L::Scalar(scalar) => return Self::from_scalar(scalar),
            L::List { kind: ListKind::TimestampTzRange, .. } => Self::TsTzRange,
            L::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } => Self::from_element(element),
            L::List { .. } | L::Struct(_) => Self::Default,
        })
    }

    fn merge_leg(self, other: Self) -> Self {
        if self == Self::Null { return other; }
        if other == Self::Null || self == other { return self; }
        let wide = pg_type_step::widening(self);
        if wide == pg_type_step::widening(other) { wide } else { Self::Default }
    }

    fn from_element(element: &LogicalType) -> Self {
        use LogicalType as L;
        use ScalarType as S;
        match element {
            L::Maybe(value) | L::RunEndEncoded { value, .. } => Self::from_element(value),
            L::Scalar(S::I32 | S::U32) => Self::Int4s,
            L::Scalar(S::I64 | S::U64) => Self::Int8s,
            L::Scalar(S::Utf8) => Self::Texts,
            L::Scalar(S::F32) => Self::Float4s,
            L::Scalar(S::F64) => Self::Float8s,
            // Encoded versions of the same element can collapse to one width.
            L::Union(_) => match &element.unencoded() {
                L::Union(legs) if legs.iter().all(|leg| matches!(leg, L::Null | L::Scalar(S::F32 | S::F64))) => Self::Float8s,
                L::Union(_) => Self::Default,
                single => Self::from_element(single),
            },
            _ => Self::Default,
        }
    }

    fn from_scalar(scalar: &ScalarType) -> Result<Self> {
        use ScalarType as S;
        Ok(match scalar {
            S::I16 | S::U16 => Self::Int2, S::I32 | S::U32 => Self::Int4, S::I64 | S::U64 => Self::Int8,
            S::F32 => Self::Float4, S::F64 => Self::Float8, S::Decimal { .. } => Self::Numeric,
            S::I8 | S::U8 | S::F16 => return Err(Anomaly::from_code(UNSUPPORTED_NUMERIC_WIDTH, "PostgreSQL has no mapping for this numeric width")),
            S::Utf8 | S::Binary | S::FixedSizeBinary(_) | S::Bool | S::DateDay | S::DateMilli
            | S::Time { .. } | S::Timestamp { .. } | S::Interval(_) | S::IntervalMonthDayMicro
            | S::Duration(_) | S::Uuid | S::Keyword | S::Oid | S::RegClass | S::RegProc | S::Uri =>
                Self::from_non_numeric(scalar),
        })
    }

    fn from_non_numeric(scalar: &ScalarType) -> Self {
        use ScalarType as S;
        match scalar {
            S::DateDay | S::DateMilli => Self::Date,
            S::Time { .. } => Self::Time, S::Timestamp { timezone: None, .. } => Self::Timestamp,
            S::Timestamp { .. } => Self::TimestampTz, S::Interval(_) | S::IntervalMonthDayMicro => Self::Interval,
            S::Duration(_) => Self::Duration,
            other => Self::from_plain(other),
        }
    }

    fn from_plain(scalar: &ScalarType) -> Self {
        use ScalarType as S;
        match scalar {
            S::Utf8 => Self::Text, S::Binary | S::FixedSizeBinary(_) => Self::Bytes, S::Bool => Self::Bool,
            S::Uuid => Self::Uuid, S::Keyword => Self::Keyword, S::Oid => Self::Oid,
            S::RegClass => Self::RegClass, S::RegProc => Self::RegProc,
            _ => Self::Default,
        }
    }

    pub fn format_name(self) -> &'static str {
        pg_type_step::display_name(self, self.descriptor().name)
    }

    pub fn data_type(self) -> &'static str {
        match self {
            Self::Int4s | Self::Int8s | Self::Texts | Self::Float4s | Self::Float8s => "ARRAY",
            Self::Default | Self::Duration | Self::Keyword | Self::Transit => "USER-DEFINED",
            _ => self.format_name(),
        }
    }

    pub fn format_type(self, modifier: i32) -> String {
        if modifier < 0 { return self.format_name().into(); }
        match self {
            Self::VarChar => pg_type_step::varchar_length(modifier)
                .map_or_else(|| self.format_name().into(), |n| format!("character varying({n})")),
            Self::Numeric => pg_type_step::pg_numeric_modifier_parts(modifier)
                .map_or_else(|| self.format_name().into(), |(precision, scale)| format!("numeric({precision},{scale})")),
            other => other.format_temporal(modifier),
        }
    }

    fn format_temporal(self, modifier: i32) -> String {
        match self {
            Self::Timestamp => format!("timestamp({modifier}) without time zone"),
            Self::TimestampTz => format!("timestamp({modifier}) with time zone"),
            Self::Time => format!("time({modifier}) without time zone"),
            Self::Interval => pg_type_step::interval_precision(modifier)
                .map_or_else(|| self.format_name().into(), |n| format!("interval({n})")),
            _ => self.format_name().into(),
        }
    }

    /// PostgreSQL Bind accepts a resolved null or an untyped prepared column.
    /// An empty Arrow list also preserves a prepared PostgreSQL array signature.
    pub fn accepts_result(self, actual: &LogicalType) -> Result<bool> {
        let resolved = Self::from_logical(actual)?;
        let actual = match actual { LogicalType::Maybe(value) => value.as_ref(), value => value };
        let empty = matches!(actual, LogicalType::List { kind: ListKind::List, element }
            if matches!(element.as_ref(), LogicalType::Null | LogicalType::Nothing));
        Ok(pg_type_step::accepts_bind(self == Self::Default, resolved == Self::Null, resolved == self,
            self.descriptor().category == 'A', empty))
    }
}
