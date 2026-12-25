//! Single immutable `FunctionCatalog` and closed callable identities for SQL and XTQL
//! (Pass I §3.2, M4, M6, M7, M8, M9, M12a).
//!
//! - Separate closed identities per callable kind (`ScalarId`, `AggregateId`, `WindowId`,
//!   `TableFnId`), each with an `Extension(ExtensionFnId)` variant.
//! - `Nameable::{Named { canonical, aliases }, SyntaxOnly}` guarantees every nameable callable has
//!   a canonical spelling.
//! - `Body::{Compute, Effect}` ensures a scalar def's overloads are all `Compute` or all `Effect`,
//!   so a union-typed call can never mix kernels and effects (M12a).
//! - `FunctionCatalog` is assembled once by the host from builtins and extensions (clashes are
//!   assembly errors) and resolves names surface-free to `Resolved::{Scalar, Aggregate, Window, Table}`.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    value::Value,
};
use serde::{Deserialize, Serialize};

use crate::aggregate::AggregateDef;
use crate::kernel::{ArgumentOrder, ArrayAccess, EvaluationPolicy, Kernel, LiteralNull, OperandAccess};
use crate::overload_choice::{Fit, choose};
use crate::types::{is_integer_scalar, is_numeric_scalar, is_temporal_scalar, least_upper_bound};
use crate::volatility::Volatility;

/// Stable host-assigned identity for an extension callable supplied through pass A's seam.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ExtensionFnId(pub u64);

/// Built-in effect kind awaited by operators through pass G's effect port (Pass I M12a).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum BuiltinEffect {
    Sleep,
}

/// Stable identity for an effect overload executed through pass G's `execute(EffectId, args)` port.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum EffectId {
    Builtin(BuiltinEffect),
    Extension(ExtensionFnId),
}

/// Closed identity for every scalar callable (builtins + host extensions).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ScalarId {
    // Arithmetic & math
    Add, Sub, Mul, Div, Mod, Negate,
    Abs, Ceil, Floor, Round, Power, Sqrt, Exp, Ln, Log, Log10,
    Sin, Cos, Tan, Asin, Acos, Atan, Sinh, Cosh, Tanh,
    Greatest, Least, Double, MetaDouble, RealAsDouble, DoubleAsReal,
    SqlSqrt, SqlExp, SqlLn, SqlLog10, SqlLog, SqlPower, SqlSin, SqlCos, SqlTan, SqlAsin, SqlAcos, SqlRound,
    // Comparison & predicates
    Eq, NotEq, Lt, LtEq, Gt, GtEq, StrictEq, SameValue, NullEq, DistinctFrom,
    Compare, CompareNullsFirst, CompareNullsLast, SqlCompare, IdEqAny,
    IsNull, IsTrue, IsFalse, Not,
    Boolean, BooleanPred, NilPred, NumberPred, IntegerPred, FloatPred, KeywordPred, ListPred, MapPred, FalsePred,
    TruePred, StringPred, UuidPred, SetPred,
    // Bitwise
    BitAnd, BitOr, BitXor, BitNot, BitShiftLeft, BitShiftRight,
    // String & regex
    Concat, Length, OctetLength, Lower, Upper, Trim, Ltrim, Rtrim,
    Substring, Overlay, DefaultOverlayLength, Position, OctetPosition, Replace, SqlReplace, SqlOverlay, Reverse, SplitPart, StringToArray,
    Format, QuoteIdent, ParseIdent, Like, Ilike, LikeRegex, RegexpReplace, Str, SqlFormat, SqlStr,
    // Temporal
    CurrentTimestamp, CurrentDate, CurrentTime, CurrentTimezone,
    LocalDate, LocalTime, LocalTimestamp,
    DateTrunc, DateBin, Extract, SqlSecond, SqlEpoch, Age, RangeBins, EpochNanosBe, AtTimeZone,
    // Period
    Period, PeriodLower, PeriodUpper, LowerInf, UpperInf,
    PeriodContains, PeriodEquals, PeriodOverlaps,
    PeriodStrictlyContains, PeriodStrictlyOverlaps,
    PeriodPrecedes, PeriodStrictlyPrecedes, PeriodImmediatelyPrecedes,
    PeriodSucceeds, PeriodStrictlySucceeds, PeriodImmediatelySucceeds,
    PeriodLags, PeriodStrictlyLags, PeriodImmediatelyLags,
    PeriodLeads, PeriodStrictlyLeads, PeriodImmediatelyLeads,
    // Collection, URI, Keyword, Patch, Series, Row-numbering
    Nth, GetField, Cardinality, ArrayLength, ArrayLower, ArrayUpper, SqlArrayLength, SqlArrayLower, SqlArrayUpper, TrimArray, SqlTrimArray, Set,
    Coalesce, Nullif,
    Keyword, LocalName, Namespace,
    UriScheme, UriUserInfo, UriHost, UriPort, UriPath, UriQuery, UriFragment,
    Patch, EntitySortKey, GenerateSeries, IntegerSeriesCardinality, IntegerSeriesNth, RowNumber, LocalRowNumber,
    // Session / catalog info
    CurrentUser, CurrentDatabase, CurrentSchema, CurrentSchemas, CurrentSetting,
    Version, XtVersion, SnapshotToken,
    FormatType, ColDescription, PgIndexamHasProperty,
    PgGetExpr, PgGetIndexdef, PgGetUserbyid, PgTableIsVisible,
    HasTablePrivilege, HasSchemaPrivilege, HasAnyColumnPrivilege,
    // Search & vector
    Match, SearchScore, SearchLength, SearchTokenCount, SearchTerms, SearchTermMatches, SearchCorpusFingerprint, RankAdmittedCount,
    CosineDistance, CosineDistanceF32,
    // Spatial (pure rtdb-geometry)
    SpatialMatch, SpatialDistance,
    StContains, StIntersects, StWithin, StDistance, StArea, StLength, StAsText, StGeomFromText,
    // Volatile & effects
    Random, GenRandomUuid,
    Sleep,
    // Host extension
    Extension(ExtensionFnId),
}

impl ScalarId {
    /// The comparisons by name, whose overloads are immutable although a date or a local timestamp beside an instant is
    /// placed in the session zone, and DATE_BIN, which measures from its origin in that zone where one of both has none.
    /// Their immutability keeps a write's claims narrow; no value of theirs holds in another session.
    pub fn compares_in_session_zone(self) -> bool {
        matches!(self, Self::NullEq | Self::DistinctFrom | Self::Compare | Self::CompareNullsFirst | Self::CompareNullsLast
            | Self::SqlCompare | Self::IdEqAny | Self::Greatest | Self::Least | Self::Nullif | Self::DateBin)
    }

    pub fn is_bitwise(self) -> bool {
        matches!(self, Self::BitAnd | Self::BitOr | Self::BitXor | Self::BitNot
            | Self::BitShiftLeft | Self::BitShiftRight)
    }

    /// Canonical spelling used by EXPLAIN and diagnostics (no stored spelling on plans, Pass I M9).
    pub fn canonical_name(self) -> &'static str {
        use ScalarId as S;
        match self {
            S::Add => "+", S::Sub => "-", S::Mul => "*", S::Div => "/", S::Mod => "mod", S::Negate => "-",
            S::Abs => "abs", S::Ceil => "ceil", S::Floor => "floor", S::Round => "round",
            S::Power => "power", S::Sqrt => "sqrt", S::Exp => "exp", S::Ln => "ln", S::Log => "log", S::Log10 => "log10",
            S::Sin => "sin", S::Cos => "cos", S::Tan => "tan", S::Asin => "asin", S::Acos => "acos", S::Atan => "atan",
            S::Sinh => "sinh", S::Cosh => "cosh", S::Tanh => "tanh",
            S::Greatest => "greatest", S::Least => "least", S::Double => "double", S::MetaDouble => "_meta_double",
            S::RealAsDouble => "_real_as_double", S::DoubleAsReal => "_double_as_real",
            S::SqlSqrt => "_sql_sqrt", S::SqlExp => "_sql_exp", S::SqlLn => "_sql_ln", S::SqlLog10 => "_sql_log10",
            S::SqlLog => "_sql_log", S::SqlPower => "_sql_power", S::SqlSin => "_sql_sin", S::SqlCos => "_sql_cos",
            S::SqlTan => "_sql_tan", S::SqlAsin => "_sql_asin", S::SqlAcos => "_sql_acos", S::SqlRound => "_sql_round",
            S::Eq => "==", S::NotEq => "<>", S::Lt => "<", S::LtEq => "<=", S::Gt => ">", S::GtEq => ">=",
            S::StrictEq => "===", S::SameValue => "_same_value", S::NullEq => "null_eq", S::DistinctFrom => "distinct_from",
            S::Compare => "compare", S::CompareNullsFirst => "compare_nulls_first", S::CompareNullsLast => "compare_nulls_last",
            S::SqlCompare => "_sql_compare", S::IdEqAny => "_id_eq_any",
            S::IsNull => "is_null", S::IsTrue => "is_true", S::IsFalse => "is_false", S::Not => "not",
            S::Boolean => "boolean", S::BooleanPred => "boolean?", S::NilPred => "nil?", S::NumberPred => "number?",
            S::IntegerPred => "integer?", S::FloatPred => "float?", S::KeywordPred => "keyword?",
            S::ListPred => "list?", S::MapPred => "map?", S::FalsePred => "false?",
            S::TruePred => "true?", S::StringPred => "string?", S::UuidPred => "uuid?", S::SetPred => "set?",
            S::BitAnd => "bit_and", S::BitOr => "bit_or", S::BitXor => "bit_xor", S::BitNot => "bit_not",
            S::BitShiftLeft => "bit_shift_left", S::BitShiftRight => "bit_shift_right",
            S::Concat => "concat", S::Length => "character_length", S::OctetLength => "octet_length",
            S::Lower => "lower", S::Upper => "upper", S::Trim => "trim", S::Ltrim => "trim_leading", S::Rtrim => "trim_trailing",
            S::Substring => "substring", S::Overlay => "overlay", S::DefaultOverlayLength => "default_overlay_length",
            S::Position => "position", S::OctetPosition => "octet_position", S::Replace => "replace", S::SqlReplace => "_sql_replace", S::SqlOverlay => "_sql_overlay", S::Reverse => "reverse",
            S::SplitPart => "split_part", S::StringToArray => "string_to_array",
            S::Format => "format", S::QuoteIdent => "quote_ident", S::ParseIdent => "parse_ident",
            S::Like => "like", S::Ilike => "ilike", S::LikeRegex => "like_regex", S::RegexpReplace => "regexp_replace", S::Str => "str",
            S::SqlFormat => "_sql_format", S::SqlStr => "_sql_str",
            S::CurrentTimestamp => "current_timestamp", S::CurrentDate => "current_date", S::CurrentTime => "current_time",
            S::CurrentTimezone => "current_timezone", S::LocalDate => "local_date", S::LocalTime => "local_time", S::LocalTimestamp => "local_timestamp",
            S::DateTrunc => "date_trunc", S::DateBin => "date_bin",
            S::Extract => "extract", S::SqlSecond => "_sql_second", S::SqlEpoch => "_sql_epoch", S::Age => "age",
            S::RangeBins => "range_bins", S::EpochNanosBe => "epoch_nanos_be",
            S::AtTimeZone => "at_time_zone",
            S::Period => "period", S::PeriodLower => "lower", S::PeriodUpper => "upper", S::LowerInf => "lower_inf", S::UpperInf => "upper_inf",
            S::PeriodContains => "contains", S::PeriodEquals => "equals", S::PeriodOverlaps => "overlaps",
            S::PeriodStrictlyContains => "strictly_contains", S::PeriodStrictlyOverlaps => "strictly_overlaps",
            S::PeriodPrecedes => "precedes", S::PeriodStrictlyPrecedes => "strictly_precedes", S::PeriodImmediatelyPrecedes => "immediately_precedes",
            S::PeriodSucceeds => "succeeds", S::PeriodStrictlySucceeds => "strictly_succeeds", S::PeriodImmediatelySucceeds => "immediately_succeeds",
            S::PeriodLags => "lags", S::PeriodStrictlyLags => "strictly_lags", S::PeriodImmediatelyLags => "immediately_lags",
            S::PeriodLeads => "leads", S::PeriodStrictlyLeads => "strictly_leads", S::PeriodImmediatelyLeads => "immediately_leads",
            S::Nth => "nth", S::GetField => "get_field", S::Cardinality => "cardinality",
            S::ArrayLength => "array_length", S::ArrayLower => "array_lower", S::ArrayUpper => "array_upper",
            S::SqlArrayLength => "_sql_array_length", S::SqlArrayLower => "_sql_array_lower", S::SqlArrayUpper => "_sql_array_upper",
            S::TrimArray => "trim_array", S::SqlTrimArray => "_sql_trim_array", S::Set => "set", S::Coalesce => "coalesce", S::Nullif => "nullif",
            S::Keyword => "keyword", S::LocalName => "local_name", S::Namespace => "namespace",
            S::UriScheme => "uri_scheme", S::UriUserInfo => "uri_user_info", S::UriHost => "uri_host",
            S::UriPort => "uri_port", S::UriPath => "uri_path", S::UriQuery => "uri_query", S::UriFragment => "uri_fragment",
            S::Patch => "_patch", S::EntitySortKey => "entity_sort_key", S::GenerateSeries => "generate_series",
            S::IntegerSeriesCardinality => "_integer_series_cardinality", S::IntegerSeriesNth => "_integer_series_nth",
            S::RowNumber => "row_number", S::LocalRowNumber => "local_row_number",
            S::CurrentUser => "current_user", S::CurrentDatabase => "current_database", S::CurrentSchema => "current_schema",
            S::CurrentSchemas => "current_schemas", S::CurrentSetting => "current_setting",
            S::Version => "version", S::XtVersion => "xt.version", S::SnapshotToken => "snapshot_token",
            S::FormatType => "format_type", S::ColDescription => "col_description", S::PgIndexamHasProperty => "pg_indexam_has_property",
            S::PgGetExpr => "pg_get_expr", S::PgGetIndexdef => "pg_get_indexdef", S::PgGetUserbyid => "pg_get_userbyid",
            S::PgTableIsVisible => "pg_table_is_visible", S::HasTablePrivilege => "has_table_privilege",
            S::HasSchemaPrivilege => "has_schema_privilege", S::HasAnyColumnPrivilege => "has_any_column_privilege",
            S::Match => "match", S::SearchScore => "search_score", S::SearchLength => "search_length",
            S::SearchTokenCount => "search_token_count", S::SearchTerms => "search_terms",
            S::SearchTermMatches => "search_term_matches", S::SearchCorpusFingerprint => "search_corpus_fingerprint",
            S::RankAdmittedCount => "rank_admitted_count",
            S::CosineDistance => "cosine_distance", S::CosineDistanceF32 => "cosine_distance_f32",
            S::SpatialMatch => "spatial_match", S::SpatialDistance => "spatial_distance",
            S::StContains => "st_contains", S::StIntersects => "st_intersects", S::StWithin => "st_within",
            S::StDistance => "st_distance", S::StArea => "st_area", S::StLength => "st_length",
            S::StAsText => "st_astext", S::StGeomFromText => "st_geomfromtext",
            S::Random => "random", S::GenRandomUuid => "gen_random_uuid", S::Sleep => "sleep",
            S::Extension(_) => "extension",
        }
    }
}

/// Closed identity for every aggregate function (aliases resolve to these canonical ids).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum AggregateId {
    Count,
    CountStar,
    Sum,
    Avg,
    Min,
    Max,
    BoolAnd,
    BoolOr,
    ArrayAgg,
    StringAgg,
    VarPop,
    VarSamp,
    StddevPop,
    StddevSamp,
    PercentileCont,
    PercentileDisc,
    VecAgg,
    Extension(ExtensionFnId),
}

/// Closed identity for every window-only function (a window node holds `WindowId` or `AggregateId`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum WindowId {
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    CumeDist,
    Ntile,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    NthValue,
    Extension(ExtensionFnId),
}

/// Closed identity for every table-valued function (`range`/`generate_series` are table functions, M8).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TableFnId {
    Range,
    GenerateSeries,
    Unnest,
    Extension(ExtensionFnId),
}

/// Non-empty callable name list or syntax-only marker (Pass I §3.2, M6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Nameable {
    Named {
        canonical: &'static str,
        aliases: &'static [&'static str],
    },
    SyntaxOnly,
}

impl Nameable {
    pub const fn named(canonical: &'static str) -> Self {
        Self::Named { canonical, aliases: &[] }
    }

    pub const fn with_aliases(canonical: &'static str, aliases: &'static [&'static str]) -> Self {
        Self::Named { canonical, aliases }
    }

    pub const fn canonical(&self) -> Option<&'static str> {
        match self {
            Self::Named { canonical, .. } => Some(*canonical),
            Self::SyntaxOnly => None,
        }
    }

    pub fn all_names(&self) -> Vec<&'static str> {
        match self {
            Self::Named { canonical, aliases } => {
                let mut out = Vec::with_capacity(1 + aliases.len());
                out.push(*canonical);
                out.extend_from_slice(aliases);
                out
            }
            Self::SyntaxOnly => Vec::new(),
        }
    }
}

/// Type pattern matching one argument slot of an overload (includes `Null` replacing `UntypedNullsFirst`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypePattern {
    Any,
    Null,
    Bool,
    Int,
    SignedInt,
    Numeric,
    Decimal,
    Text,
    Binary,
    Date,
    Time,
    Timestamp,
    ZonedTimestamp,
    Temporal,
    Duration,
    Interval,
    Period,
    List,
    Struct,
    Uuid,
    Uri,
    Keyword,
    Oid,
    Exact(ScalarType),
}

impl TypePattern {
    pub fn matches(&self, ty: &LogicalType) -> bool {
        if matches!(self, Self::Any) {
            return true;
        }
        if matches!(ty, LogicalType::Null | LogicalType::Nothing) {
            return true;
        }
        let inner = match ty {
            LogicalType::Maybe(inner) => inner.as_ref(),
            other => other,
        };
        match (self, inner) {
            (Self::Null, LogicalType::Null | LogicalType::Nothing) => true,
            (Self::Bool, LogicalType::Scalar(ScalarType::Bool)) => true,
            (Self::Int, LogicalType::Scalar(s)) => is_integer_scalar(s),
            (Self::SignedInt, LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64)) => true,
            (Self::Numeric, LogicalType::Scalar(s)) => is_numeric_scalar(s),
            (Self::Decimal, LogicalType::Scalar(ScalarType::Decimal { .. })) => true,
            (Self::Text, LogicalType::Scalar(ScalarType::Utf8)) => true,
            (Self::Binary, LogicalType::Scalar(ScalarType::Binary | ScalarType::FixedSizeBinary(_))) => true,
            (Self::Date, LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli)) => true,
            (Self::Time, LogicalType::Scalar(ScalarType::Time { .. })) => true,
            (Self::Timestamp, LogicalType::Scalar(ScalarType::Timestamp { .. })) => true,
            (Self::ZonedTimestamp, LogicalType::Scalar(ScalarType::Timestamp { timezone: Some(_), .. })) => true,
            (Self::Temporal, LogicalType::Scalar(s)) => is_temporal_scalar(s),
            (Self::Duration, LogicalType::Scalar(ScalarType::Duration(_))) => true,
            (Self::Interval, LogicalType::Scalar(ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro)) => true,
            (Self::Period, LogicalType::List { kind: rtdb_value::logical::ListKind::TimestampTzRange, .. }) => true,
            (Self::List, LogicalType::List { .. }) => true,
            (Self::Struct, LogicalType::Struct(_)) => true,
            (Self::Uuid, LogicalType::Scalar(ScalarType::Uuid)) => true,
            (Self::Uri, LogicalType::Scalar(ScalarType::Uri)) => true,
            (Self::Keyword, LogicalType::Scalar(ScalarType::Keyword)) => true,
            (Self::Oid, LogicalType::Scalar(ScalarType::Oid | ScalarType::RegClass | ScalarType::RegProc)) => true,
            (Self::Exact(expected), LogicalType::Scalar(actual)) => expected == actual,
            _ => false,
        }
    }
}

/// Parameter arity and type pattern list for an overload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Params {
    Fixed(Vec<TypePattern>),
    Variadic { min: usize, pattern: TypePattern },
    /// Trailing arguments may be left out, and the kernel reads each one that is given.
    Optional { min: usize, max: usize, pattern: TypePattern },
}

impl Params {
    pub fn fixed<const N: usize>(patterns: [TypePattern; N]) -> Self {
        Self::Fixed(patterns.into())
    }

    pub fn matches(&self, args: &[LogicalType]) -> bool {
        self.matches_arity(args.len()) && match self {
            Self::Fixed(patterns) => args.iter().zip(patterns.iter()).all(|(arg, pat)| pat.matches(arg)),
            Self::Variadic { pattern, .. } | Self::Optional { pattern, .. } => args.iter().all(|arg| pattern.matches(arg)),
        }
    }

    pub fn matches_arity(&self, len: usize) -> bool {
        match self {
            Self::Fixed(patterns) => len == patterns.len(),
            Self::Variadic { min, .. } => len >= *min,
            Self::Optional { min, max, .. } => (*min..=*max).contains(&len),
        }
    }
}

/// Result-type derivation rule tied directly to the overload's kernel.
#[derive(Clone)]
pub enum ResultRule {
    Fixed(LogicalType),
    FixedNullable(LogicalType),
    SameAsArg(usize),
    PromoteArgs,
    /// The common type of the arguments that are not NULL alone, for a function that skips NULL.
    PromotePresent,
    Derived(fn(&[LogicalType]) -> Result<LogicalType>),
}

impl std::fmt::Debug for ResultRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fixed(ty) => f.debug_tuple("Fixed").field(ty).finish(),
            Self::FixedNullable(ty) => f.debug_tuple("FixedNullable").field(ty).finish(),
            Self::SameAsArg(idx) => f.debug_tuple("SameAsArg").field(idx).finish(),
            Self::PromoteArgs => f.write_str("PromoteArgs"),
            Self::PromotePresent => f.write_str("PromotePresent"),
            Self::Derived(_) => f.write_str("Derived"),
        }
    }
}

impl ResultRule {
    pub fn derive(&self, args: &[LogicalType]) -> Result<LogicalType> {
        let any_nullable = args.iter().any(LogicalType::nullable);
        match self {
            Self::Fixed(ty) => Ok(ty.clone()),
            Self::FixedNullable(ty) => {
                if args.contains(&LogicalType::Nothing) {
                    Ok(LogicalType::Nothing)
                } else if args.contains(&LogicalType::Null) {
                    Ok(LogicalType::Null)
                } else if any_nullable {
                    Ok(ty.clone().maybe())
                } else {
                    Ok(ty.clone())
                }
            }
            Self::SameAsArg(idx) => {
                if args.contains(&LogicalType::Nothing) {
                    Ok(LogicalType::Nothing)
                } else if args.contains(&LogicalType::Null) {
                    Ok(LogicalType::Null)
                } else {
                    let ty = args.get(*idx).cloned().ok_or_else(|| {
                        Anomaly::from_code(crate::errors::ARITY, "Argument index out of bounds for ResultRule")
                    })?;
                    Ok(if any_nullable { ty.maybe() } else { ty })
                }
            }
            Self::PromoteArgs => {
                if args.contains(&LogicalType::Nothing) {
                    Ok(LogicalType::Nothing)
                } else if args.contains(&LogicalType::Null) {
                    Ok(LogicalType::Null)
                } else {
                    least_upper_bound(args).ok_or_else(|| {
                        Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Incompatible argument types")
                    })
                }
            }
            Self::PromotePresent => {
                if args.contains(&LogicalType::Nothing) {
                    Ok(LogicalType::Nothing)
                } else if args.iter().all(|ty| *ty == LogicalType::Null) {
                    Ok(LogicalType::Null)
                } else {
                    least_upper_bound(args).ok_or_else(|| {
                        Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Incompatible argument types")
                    })
                }
            }
            Self::Derived(func) => func(args),
        }
    }
}

/// Stable index of an overload within its owning [`FunctionDef`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OverloadIndex(pub u16);

/// One compute overload carrying type patterns, result rule, kernel, and volatility.
#[derive(Clone, Debug)]
pub struct ComputeOverload {
    pub params: Params,
    pub result: ResultRule,
    pub kernel: Kernel,
    pub volatility: Volatility,
}

/// Signature of a suspending effect overload (has NO synchronous kernel, Pass I M12a).
#[derive(Clone, Debug)]
pub struct EffectSignature {
    pub id: EffectId,
    pub params: Params,
    pub result: ResultRule,
}

/// One effect overload.
#[derive(Clone, Debug)]
pub struct EffectOverload {
    pub signature: EffectSignature,
}

/// All overloads of a scalar def are either `Compute` or `Effect`, never mixed (Pass I M12a).
#[derive(Clone, Debug)]
pub enum Body {
    Compute(Vec<ComputeOverload>),
    Effect(Vec<EffectOverload>),
}

/// Single definition of a scalar callable (names + body of overloads).
#[derive(Clone, Debug)]
pub struct FunctionDef {
    pub id: ScalarId,
    pub names: Nameable,
    pub body: Body,
}

/// Single definition of a window-only callable.
#[derive(Clone, Debug)]
pub struct WindowDef {
    pub id: WindowId,
    pub names: Nameable,
    pub params: Params,
    pub result: ResultRule,
}

/// Single definition of a table-valued callable (`range`, `generate_series`, `unnest`, extensions).
#[derive(Clone, Debug)]
pub struct TableFnDef {
    pub id: TableFnId,
    pub names: Nameable,
    pub params: Params,
}

/// Surface-free resolution result from [`FunctionCatalog::resolve`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Resolved {
    Scalar(ScalarId),
    Aggregate(AggregateId),
    Window(WindowId),
    Table(TableFnId),
}

/// Plan-stored handle identifying a selected compute overload (no spelling stored, Pass I M9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ComputeHandle {
    pub scalar: ScalarId,
    pub overload: OverloadIndex,
    pub volatility: Volatility,
    /// Whether the overload has a value for every argument that it admits ([`Kernel::is_total`]).
    pub total: bool,
}

/// Plan-stored handle identifying a selected effect overload for a hoisted plan `Effect` node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EffectHandle {
    pub scalar: ScalarId,
    pub overload: OverloadIndex,
    pub effect: EffectId,
}

/// Compute-only dispatch stored on `rtdb-plan::Expr::Call` (effects are unrepresentable here, M12a).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ComputeDispatch {
    Single(ComputeHandle),
    PerLeg(Vec<(Vec<LogicalType>, ComputeHandle)>),
}

impl ComputeDispatch {
    pub fn volatility(&self) -> Volatility {
        match self {
            Self::Single(h) => h.volatility,
            Self::PerLeg(legs) => legs
                .iter()
                .fold(Volatility::Immutable, |acc, (_, h)| acc.combine(h.volatility)),
        }
    }

    /// Whether each overload that a row can select has a value for every argument that it admits.
    pub fn is_total(&self) -> bool {
        match self {
            Self::Single(handle) => handle.total,
            Self::PerLeg(legs) => legs.iter().all(|(_, handle)| handle.total),
        }
    }

    /// The argument and operand contract shared by all legs of a compute dispatch.
    pub fn evaluation_policy(&self) -> EvaluationPolicy {
        use ScalarId as S;

        let scalar = self.scalar_id();
        let mut policy = EvaluationPolicy::default();
        policy.order = match scalar {
            S::Round => ArgumentOrder::FiniteFirst,
            S::Log | S::SqlLog => ArgumentOrder::PresentSecond,
            S::DateBin => ArgumentOrder::IntervalOriginSource,
            S::Age => ArgumentOrder::DeferNonNullCast,
            _ => ArgumentOrder::Eager,
        };
        policy.literal_null = match scalar {
            S::Compare | S::Power | S::SqlPower | S::Log | S::SqlLog | S::Substring | S::Replace | S::SqlReplace
            | S::Like | S::Ilike => LiteralNull::SelectBeforeFirst,
            // A NULL delimiter splits into characters, and a NULL null string stands for none.
            S::FormatType | S::StringToArray => LiteralNull::SelectBeforePrefix(1),
            S::Mod => LiteralNull::SelectAll,
            scalar if scalar.is_bitwise() => LiteralNull::SkipAll,
            _ => LiteralNull::Kernel,
        };
        policy.access = match scalar {
            S::ColDescription | S::PgIndexamHasProperty => OperandAccess::AlwaysNull,
            S::MetaDouble => OperandAccess::NumericType,
            S::DistinctFrom => OperandAccess::NullEquality,
            S::CompareNullsFirst => OperandAccess::NullOrdering { first: true },
            S::CompareNullsLast => OperandAccess::NullOrdering { first: false },
            S::Nullif => OperandAccess::NullIf,
            S::LikeRegex => OperandAccess::RegexPatternFirst,
            S::EntitySortKey => OperandAccess::ParameterEntityId,
            S::Patch => OperandAccess::PatchFields,
            S::TrimArray => OperandAccess::Array(ArrayAccess::Trim),
            S::SqlTrimArray => OperandAccess::Array(ArrayAccess::SqlTrim),
            S::Cardinality => OperandAccess::Array(ArrayAccess::Cardinality),
            S::ArrayLength => OperandAccess::Array(ArrayAccess::Length),
            S::ArrayLower => OperandAccess::Array(ArrayAccess::Lower),
            S::ArrayUpper => OperandAccess::Array(ArrayAccess::Upper),
            S::SqlArrayLength | S::SqlArrayUpper => OperandAccess::Array(ArrayAccess::SqlUpper),
            S::SqlArrayLower => OperandAccess::Array(ArrayAccess::SqlLower),
            S::Nth => OperandAccess::Array(ArrayAccess::Element),
            _ => OperandAccess::Values,
        };
        policy
    }

    #[allow(clippy::indexing_slicing, reason = "Overload selection makes at least one entry for each union call.")]
    pub fn scalar_id(&self) -> ScalarId {
        match self {
            Self::Single(h) => h.scalar,
            Self::PerLeg(legs) => legs[0].1.scalar,
        }
    }
}

/// Effect-only dispatch stored on `rtdb-plan`'s hoisted `Effect` plan node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectDispatch {
    Single(EffectHandle),
    PerLeg(Vec<(Vec<LogicalType>, EffectHandle)>),
}

/// Result of overload selection at bind time: either a compute expression or a hoisted effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Selected {
    Compute {
        dispatch: ComputeDispatch,
        result_type: LogicalType,
    },
    Effect {
        dispatch: EffectDispatch,
        result_type: LogicalType,
    },
}

/// Immutable catalog of all builtins and assembled host extensions, shared read-only by SQL and XTQL.
#[derive(Clone)]
pub struct FunctionCatalog {
    by_name: BTreeMap<String, Resolved>,
    scalars: BTreeMap<ScalarId, FunctionDef>,
    defer_bind_fold: BTreeSet<ScalarId>,
    /// The names of the functions that draw a value ([`Volatility::Volatile`]).
    drawing: Vec<&'static str>,
    aggregates: BTreeMap<AggregateId, AggregateDef>,
    windows: BTreeMap<WindowId, WindowDef>,
    tables: BTreeMap<TableFnId, TableFnDef>,
}

impl FunctionCatalog {
    /// Builds the catalog containing all built-in RTDB callables (used directly in crate tests).
    #[allow(clippy::expect_used, reason = "The built-in names are fixed in this crate, and a clash must stop the start.")]
    pub fn builtins() -> Self {
        FunctionCatalogBuilder::with_builtins()
            .build()
            .expect("built-in RTDB function catalog has no name clashes")
    }

    /// Returns a process-wide immutable reference to the built-in RTDB function catalog.
    pub fn shared_builtins() -> &'static Self {
        static BUILTINS: std::sync::OnceLock<FunctionCatalog> = std::sync::OnceLock::new();
        BUILTINS.get_or_init(Self::builtins)
    }

    /// Surface-free name lookup (expects already-canonical lowercase snake_case spelling).
    pub fn resolve(&self, name: &str) -> Option<Resolved> {
        self.by_name.get(name).copied()
    }

    /// Whether a statement of this text may draw a value. No is certain: a call of a volatile function writes its name, and the
    /// text of an inline XTQL query may write it with escapes. Yes may be wrong, as for a string that holds such a name.
    pub fn may_draw(&self, text: &str) -> bool {
        self.drawing.iter().copied().chain(["xtql"])
            .any(|name| text.as_bytes().windows(name.len()).any(|part| part.eq_ignore_ascii_case(name.as_bytes())))
    }

    /// Whether folding may descend into this callable and evaluate its literal operands.
    pub fn permits_bind_fold(&self, id: ScalarId) -> bool {
        !self.defer_bind_fold.contains(&id)
    }

    pub fn scalar(&self, id: ScalarId) -> Option<&FunctionDef> {
        self.scalars.get(&id)
    }

    pub fn aggregate(&self, id: AggregateId) -> Option<&AggregateDef> {
        self.aggregates.get(&id)
    }

    pub fn window(&self, id: WindowId) -> Option<&WindowDef> {
        self.windows.get(&id)
    }

    /// Looks up the concrete [`ComputeOverload`] for a plan-stored [`ComputeHandle`].
    pub fn compute_overload(&self, handle: ComputeHandle) -> Result<&ComputeOverload> {
        let def = self.scalars.get(&handle.scalar).ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNKNOWN_SCALAR, format!("Missing scalar def {:?}", handle.scalar))
        })?;
        match &def.body {
            Body::Compute(overloads) => overloads.get(usize::from(handle.overload.0)).ok_or_else(|| {
                Anomaly::from_code(crate::errors::UNKNOWN_OVERLOAD, "Overload index out of bounds")
            }),
            Body::Effect(_) => Err(Anomaly::from_code(crate::errors::EFFECT_AS_COMPUTE, "Effect callable cannot be dispatched as compute")),
        }
    }

    /// The overload of a plan-stored [`EffectHandle`].
    fn effect_overload(&self, handle: EffectHandle) -> Result<&EffectOverload> {
        let overload = self.scalars.get(&handle.scalar).and_then(|def| match &def.body {
            Body::Effect(overloads) => overloads.get(usize::from(handle.overload.0)),
            Body::Compute(_) => None,
        });
        overload.ok_or_else(|| Anomaly::from_code(crate::errors::UNKNOWN_OVERLOAD, "Overload index out of bounds"))
    }

    /// The overload for a row of a call whose argument has several types. A row whose values none takes is refused.
    pub fn compute_leg(&self, legs: &[(Vec<LogicalType>, ComputeHandle)], args: &[Value]) -> Result<ComputeHandle> {
        row_leg(legs, args, |handle| Ok((handle.overload, &self.compute_overload(handle)?.params)))
    }

    /// As [`Self::compute_leg`], for an effect.
    pub fn effect_leg(&self, legs: &[(Vec<LogicalType>, EffectHandle)], args: &[Value]) -> Result<EffectHandle> {
        row_leg(legs, args, |handle| Ok((handle.overload, &self.effect_overload(handle)?.signature.params)))
    }

    /// Every scalar function.
    #[cfg(test)]
    pub(crate) fn scalar_defs(&self) -> impl Iterator<Item = &FunctionDef> { self.scalars.values() }

    /// Selects the overload(s) for `id` given argument logical types, handling union-typed arguments
    /// via `PerLeg` dispatch (Pass I §3.2, M4, M12a).
    pub fn select_scalar(&self, id: ScalarId, arg_types: &[LogicalType]) -> Result<Selected> {
        let def = self.scalars.get(&id).ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNKNOWN_FUNCTION, format!("Unknown function {:?}", id))
        })?;
        let has_union = arg_types.iter().any(|t| matches!(t, LogicalType::Union(_)));

        match &def.body {
            Body::Compute(overloads) => {
                if !has_union {
                    let (idx, ov) = find_compute_overload(def, overloads, arg_types)?;
                    let result_type = ov.result.derive(arg_types)?;
                    return Ok(Selected::Compute {
                        dispatch: ComputeDispatch::Single(ComputeHandle {
                            scalar: id,
                            overload: OverloadIndex(idx as u16),
                            volatility: ov.volatility,
                            total: ov.kernel.is_total(),
                        }),
                        result_type,
                    });
                }
                let combos = union_combinations(arg_types);
                let mut entries = Vec::with_capacity(combos.len());
                let mut results = Vec::with_capacity(combos.len());
                for combo in combos {
                    let (idx, ov) = find_compute_overload(def, overloads, &combo)?;
                    results.push(ov.result.derive(&combo)?);
                    entries.push((
                        combo,
                        ComputeHandle {
                            scalar: id,
                            overload: OverloadIndex(idx as u16),
                            volatility: ov.volatility,
                            total: ov.kernel.is_total(),
                        },
                    ));
                }
                Ok(Selected::Compute {
                    dispatch: ComputeDispatch::PerLeg(entries),
                    result_type: LogicalType::join_all(&results),
                })
            }
            Body::Effect(overloads) => {
                if !has_union {
                    let (idx, ov) = find_effect_overload(def, overloads, arg_types)?;
                    let result_type = ov.signature.result.derive(arg_types)?;
                    return Ok(Selected::Effect {
                        dispatch: EffectDispatch::Single(EffectHandle {
                            scalar: id,
                            overload: OverloadIndex(idx as u16),
                            effect: ov.signature.id,
                        }),
                        result_type,
                    });
                }
                let combos = union_combinations(arg_types);
                let mut entries = Vec::with_capacity(combos.len());
                let mut results = Vec::with_capacity(combos.len());
                for combo in combos {
                    let (idx, ov) = find_effect_overload(def, overloads, &combo)?;
                    results.push(ov.signature.result.derive(&combo)?);
                    entries.push((
                        combo,
                        EffectHandle {
                            scalar: id,
                            overload: OverloadIndex(idx as u16),
                            effect: ov.signature.id,
                        },
                    ));
                }
                Ok(Selected::Effect {
                    dispatch: EffectDispatch::PerLeg(entries),
                    result_type: LogicalType::join_all(&results),
                })
            }
        }
    }

    /// Produces a filtered view of this catalog for per-database enablement (Pass I M7).
    pub fn filtered(&self, allow: impl Fn(Resolved) -> bool) -> Self {
        let mut by_name = BTreeMap::new();
        for (name, &resolved) in &self.by_name {
            if allow(resolved) {
                by_name.insert(name.clone(), resolved);
            }
        }
        let drawing = self.drawing.iter().copied()
            .filter(|name| by_name.contains_key(&name.to_ascii_lowercase()))
            .collect();
        Self {
            by_name,
            scalars: self.scalars.clone(),
            defer_bind_fold: self.defer_bind_fold.clone(),
            drawing,
            aggregates: self.aggregates.clone(),
            windows: self.windows.clone(),
            tables: self.tables.clone(),
        }
    }
}

fn find_compute_overload<'a>(
    def: &FunctionDef,
    overloads: &'a [ComputeOverload],
    args: &[LogicalType],
) -> Result<(usize, &'a ComputeOverload)> {
    overloads
        .iter()
        .enumerate()
        .find(|(_, ov)| ov.params.matches(args))
        .ok_or_else(|| {
            let arity_mismatch = def.id != ScalarId::LikeRegex
                && overloads.iter().all(|ov| !ov.params.matches_arity(args.len()));
            let code = if arity_mismatch {
                crate::errors::INVALID_FUNCTION_ARITY
            } else {
                crate::errors::FUNCTION_TYPE_MISMATCH
            };
            Anomaly::from_code(
                code,
                format!(
                    "No matching overload for {} with {} argument(s): {:?}",
                    def.names.canonical().unwrap_or_else(|| def.id.canonical_name().trim_start_matches("_sql_")),
                    args.len(),
                    args
                ),
            )
        })
}

/// The type of a value can differ from its planned type: arithmetic widens a decimal, and a list has the type of its own
/// elements. Such a row takes an overload that admits its own types.
fn row_leg<'a, H: Copy>(
    legs: &[(Vec<LogicalType>, H)], args: &[Value], overload: impl Fn(H) -> Result<(OverloadIndex, &'a Params)>,
) -> Result<H> {
    let actual: Vec<LogicalType> = args.iter().map(Value::logical_type).collect();
    let planned = |types: &[LogicalType]| types.len() == actual.len() && types.iter().zip(&actual).all(|(expected, got)| {
        matches!(got, LogicalType::Null | LogicalType::Nothing)
            || expected.legs().contains(got)
            // An integer can have another width than the planned one, and the legs of integers share one kernel.
            || crate::is_signed_integer(got) && expected.legs().iter().any(crate::is_signed_integer)
    });
    let mut fits = Vec::with_capacity(legs.len());
    for (types, handle) in legs {
        if planned(types) { fits.push(Fit::Planned); break; }
        let (index, params) = overload(*handle)?;
        fits.push(if params.matches(&actual) { Fit::Takes(index.0) } else { Fit::Refuses });
    }
    choose(&fits).and_then(|at| legs.get(at)).map(|(_, handle)| *handle).ok_or_else(|| {
        Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "No overload of the function takes the types of this row's arguments")
    })
}

fn find_effect_overload<'a>(
    def: &FunctionDef,
    overloads: &'a [EffectOverload],
    args: &[LogicalType],
) -> Result<(usize, &'a EffectOverload)> {
    overloads
        .iter()
        .enumerate()
        .find(|(_, ov)| ov.signature.params.matches(args))
        .ok_or_else(|| {
            Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!(
                    "No matching effect overload for {} with {} argument(s): {:?}",
                    def.names.canonical().unwrap_or("<effect>"),
                    args.len(),
                    args
                ))
        })
}

fn union_combinations(arg_types: &[LogicalType]) -> Vec<Vec<LogicalType>> {
    let mut combos = vec![Vec::with_capacity(arg_types.len())];
    for ty in arg_types {
        let legs: Vec<LogicalType> = ty.legs().into_iter().collect();
        let legs = if legs.is_empty() { vec![LogicalType::Null] } else { legs };
        let mut next = Vec::with_capacity(combos.len() * legs.len());
        for prefix in &combos {
            for leg in &legs {
                let mut extended = prefix.clone();
                extended.push(leg.clone());
                next.push(extended);
            }
        }
        combos = next;
    }
    combos
}

/// Host-assembly builder for [`FunctionCatalog`], rejecting duplicate names as assembly errors (M7).
#[derive(Default)]
pub struct FunctionCatalogBuilder {
    scalars: Vec<FunctionDef>,
    defer_bind_fold: BTreeSet<ScalarId>,
    aggregates: Vec<AggregateDef>,
    windows: Vec<WindowDef>,
    tables: Vec<TableFnDef>,
}

impl FunctionCatalogBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_builtins() -> Self {
        Self {
            scalars: crate::functions::builtin_scalars(),
            defer_bind_fold: BTreeSet::from([
                ScalarId::LikeRegex, ScalarId::RegexpReplace,
            ]),
            aggregates: crate::aggregate::builtin_aggregates(),
            windows: crate::functions::builtin_windows(),
            tables: crate::functions::builtin_table_fns(),
        }
    }

    pub fn add_scalar(mut self, def: FunctionDef) -> Self {
        self.scalars.push(def);
        self
    }

    /// Binds a side-index plug-in's concrete row-local scalar definition at host assembly,
    /// replacing any placeholder entry with the same [`ScalarId`] while still rejecting name clashes
    /// across distinct callables during [`Self::build`] (Pass K §2, K-14, K-31).
    pub fn register_plugin_scalar(mut self, def: FunctionDef) -> Self {
        self.scalars.retain(|existing| existing.id != def.id);
        self.scalars.push(def);
        self
    }

    pub fn register_plugin_scalars(
        mut self,
        defs: impl IntoIterator<Item = FunctionDef>,
    ) -> Self {
        for def in defs {
            self = self.register_plugin_scalar(def);
        }
        self
    }

    pub fn build(self) -> Result<FunctionCatalog> {
        let mut by_name = BTreeMap::new();
        let mut drawing = Vec::new();
        let mut scalars = BTreeMap::new();
        let mut aggregates = BTreeMap::new();
        let mut windows = BTreeMap::new();
        let mut tables = BTreeMap::new();

        let mut register_names = |names: &Nameable, resolved: Resolved| -> Result<()> {
            for name in names.all_names() {
                let key = name.to_ascii_lowercase();
                if let Some(existing) = by_name.insert(key.clone(), resolved) {
                    return Err(Anomaly::from_code(crate::errors::CATALOG_NAME_CLASH, format!("Duplicate callable name '{key}' ({existing:?} vs {resolved:?})")));
                }
            }
            Ok(())
        };

        for def in self.scalars {
            let id = def.id;
            register_names(&def.names, Resolved::Scalar(id))?;
            if matches!(&def.body, Body::Compute(overloads) if overloads.iter().any(|overload| overload.volatility.is_volatile())) {
                drawing.extend(def.names.all_names());
            }
            if scalars.insert(id, def).is_some() {
                return Err(Anomaly::from_code(crate::errors::CATALOG_ID_CLASH, format!("Duplicate scalar id {id:?}")));
            }
        }
        for def in self.aggregates {
            let id = def.id;
            register_names(&def.names, Resolved::Aggregate(id))?;
            if aggregates.insert(id, def).is_some() {
                return Err(Anomaly::from_code(crate::errors::CATALOG_ID_CLASH, format!("Duplicate aggregate id {id:?}")));
            }
        }
        for def in self.windows {
            let id = def.id;
            register_names(&def.names, Resolved::Window(id))?;
            if windows.insert(id, def).is_some() {
                return Err(Anomaly::from_code(crate::errors::CATALOG_ID_CLASH, format!("Duplicate window id {id:?}")));
            }
        }
        for def in self.tables {
            let id = def.id;
            register_names(&def.names, Resolved::Table(id))?;
            if tables.insert(id, def).is_some() {
                return Err(Anomaly::from_code(crate::errors::CATALOG_ID_CLASH, format!("Duplicate table function id {id:?}")));
            }
        }

        Ok(FunctionCatalog {
            by_name,
            scalars,
            defer_bind_fold: self.defer_bind_fold,
            drawing,
            aggregates,
            windows,
            tables,
        })
    }
}
