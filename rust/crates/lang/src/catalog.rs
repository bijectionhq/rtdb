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
use crate::catalog_step;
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
        for &(id, name) in SCALAR_CANONICAL_NAMES {
            if id == self {
                return name;
            }
        }
        "extension"
    }
}

const SCALAR_CANONICAL_NAMES: &[(ScalarId, &str)] = &[
    (ScalarId::Add, "+"), (ScalarId::Sub, "-"), (ScalarId::Mul, "*"), (ScalarId::Div, "/"), (ScalarId::Mod, "mod"), (ScalarId::Negate, "-"),
    (ScalarId::Abs, "abs"), (ScalarId::Ceil, "ceil"), (ScalarId::Floor, "floor"), (ScalarId::Round, "round"),
    (ScalarId::Power, "power"), (ScalarId::Sqrt, "sqrt"), (ScalarId::Exp, "exp"), (ScalarId::Ln, "ln"), (ScalarId::Log, "log"), (ScalarId::Log10, "log10"),
    (ScalarId::Sin, "sin"), (ScalarId::Cos, "cos"), (ScalarId::Tan, "tan"), (ScalarId::Asin, "asin"), (ScalarId::Acos, "acos"), (ScalarId::Atan, "atan"),
    (ScalarId::Sinh, "sinh"), (ScalarId::Cosh, "cosh"), (ScalarId::Tanh, "tanh"),
    (ScalarId::Greatest, "greatest"), (ScalarId::Least, "least"), (ScalarId::Double, "double"), (ScalarId::MetaDouble, "_meta_double"),
    (ScalarId::RealAsDouble, "_real_as_double"), (ScalarId::DoubleAsReal, "_double_as_real"),
    (ScalarId::SqlSqrt, "_sql_sqrt"), (ScalarId::SqlExp, "_sql_exp"), (ScalarId::SqlLn, "_sql_ln"), (ScalarId::SqlLog10, "_sql_log10"),
    (ScalarId::SqlLog, "_sql_log"), (ScalarId::SqlPower, "_sql_power"), (ScalarId::SqlSin, "_sql_sin"), (ScalarId::SqlCos, "_sql_cos"),
    (ScalarId::SqlTan, "_sql_tan"), (ScalarId::SqlAsin, "_sql_asin"), (ScalarId::SqlAcos, "_sql_acos"), (ScalarId::SqlRound, "_sql_round"),
    (ScalarId::Eq, "=="), (ScalarId::NotEq, "<>"), (ScalarId::Lt, "<"), (ScalarId::LtEq, "<="), (ScalarId::Gt, ">"), (ScalarId::GtEq, ">="),
    (ScalarId::StrictEq, "==="), (ScalarId::SameValue, "_same_value"), (ScalarId::NullEq, "null_eq"), (ScalarId::DistinctFrom, "distinct_from"),
    (ScalarId::Compare, "compare"), (ScalarId::CompareNullsFirst, "compare_nulls_first"), (ScalarId::CompareNullsLast, "compare_nulls_last"),
    (ScalarId::SqlCompare, "_sql_compare"), (ScalarId::IdEqAny, "_id_eq_any"),
    (ScalarId::IsNull, "is_null"), (ScalarId::IsTrue, "is_true"), (ScalarId::IsFalse, "is_false"), (ScalarId::Not, "not"),
    (ScalarId::Boolean, "boolean"), (ScalarId::BooleanPred, "boolean?"), (ScalarId::NilPred, "nil?"), (ScalarId::NumberPred, "number?"),
    (ScalarId::IntegerPred, "integer?"), (ScalarId::FloatPred, "float?"), (ScalarId::KeywordPred, "keyword?"),
    (ScalarId::ListPred, "list?"), (ScalarId::MapPred, "map?"), (ScalarId::FalsePred, "false?"),
    (ScalarId::TruePred, "true?"), (ScalarId::StringPred, "string?"), (ScalarId::UuidPred, "uuid?"), (ScalarId::SetPred, "set?"),
    (ScalarId::BitAnd, "bit_and"), (ScalarId::BitOr, "bit_or"), (ScalarId::BitXor, "bit_xor"), (ScalarId::BitNot, "bit_not"),
    (ScalarId::BitShiftLeft, "bit_shift_left"), (ScalarId::BitShiftRight, "bit_shift_right"),
    (ScalarId::Concat, "concat"), (ScalarId::Length, "character_length"), (ScalarId::OctetLength, "octet_length"),
    (ScalarId::Lower, "lower"), (ScalarId::Upper, "upper"), (ScalarId::Trim, "trim"), (ScalarId::Ltrim, "trim_leading"), (ScalarId::Rtrim, "trim_trailing"),
    (ScalarId::Substring, "substring"), (ScalarId::Overlay, "overlay"), (ScalarId::DefaultOverlayLength, "default_overlay_length"),
    (ScalarId::Position, "position"), (ScalarId::OctetPosition, "octet_position"), (ScalarId::Replace, "replace"), (ScalarId::SqlReplace, "_sql_replace"), (ScalarId::SqlOverlay, "_sql_overlay"), (ScalarId::Reverse, "reverse"),
    (ScalarId::SplitPart, "split_part"), (ScalarId::StringToArray, "string_to_array"),
    (ScalarId::Format, "format"), (ScalarId::QuoteIdent, "quote_ident"), (ScalarId::ParseIdent, "parse_ident"),
    (ScalarId::Like, "like"), (ScalarId::Ilike, "ilike"), (ScalarId::LikeRegex, "like_regex"), (ScalarId::RegexpReplace, "regexp_replace"), (ScalarId::Str, "str"),
    (ScalarId::SqlFormat, "_sql_format"), (ScalarId::SqlStr, "_sql_str"),
    (ScalarId::CurrentTimestamp, "current_timestamp"), (ScalarId::CurrentDate, "current_date"), (ScalarId::CurrentTime, "current_time"),
    (ScalarId::CurrentTimezone, "current_timezone"), (ScalarId::LocalDate, "local_date"), (ScalarId::LocalTime, "local_time"), (ScalarId::LocalTimestamp, "local_timestamp"),
    (ScalarId::DateTrunc, "date_trunc"), (ScalarId::DateBin, "date_bin"),
    (ScalarId::Extract, "extract"), (ScalarId::SqlSecond, "_sql_second"), (ScalarId::SqlEpoch, "_sql_epoch"), (ScalarId::Age, "age"),
    (ScalarId::RangeBins, "range_bins"), (ScalarId::EpochNanosBe, "epoch_nanos_be"),
    (ScalarId::AtTimeZone, "at_time_zone"),
    (ScalarId::Period, "period"), (ScalarId::PeriodLower, "lower"), (ScalarId::PeriodUpper, "upper"), (ScalarId::LowerInf, "lower_inf"), (ScalarId::UpperInf, "upper_inf"),
    (ScalarId::PeriodContains, "contains"), (ScalarId::PeriodEquals, "equals"), (ScalarId::PeriodOverlaps, "overlaps"),
    (ScalarId::PeriodStrictlyContains, "strictly_contains"), (ScalarId::PeriodStrictlyOverlaps, "strictly_overlaps"),
    (ScalarId::PeriodPrecedes, "precedes"), (ScalarId::PeriodStrictlyPrecedes, "strictly_precedes"), (ScalarId::PeriodImmediatelyPrecedes, "immediately_precedes"),
    (ScalarId::PeriodSucceeds, "succeeds"), (ScalarId::PeriodStrictlySucceeds, "strictly_succeeds"), (ScalarId::PeriodImmediatelySucceeds, "immediately_succeeds"),
    (ScalarId::PeriodLags, "lags"), (ScalarId::PeriodStrictlyLags, "strictly_lags"), (ScalarId::PeriodImmediatelyLags, "immediately_lags"),
    (ScalarId::PeriodLeads, "leads"), (ScalarId::PeriodStrictlyLeads, "strictly_leads"), (ScalarId::PeriodImmediatelyLeads, "immediately_leads"),
    (ScalarId::Nth, "nth"), (ScalarId::GetField, "get_field"), (ScalarId::Cardinality, "cardinality"),
    (ScalarId::ArrayLength, "array_length"), (ScalarId::ArrayLower, "array_lower"), (ScalarId::ArrayUpper, "array_upper"),
    (ScalarId::SqlArrayLength, "_sql_array_length"), (ScalarId::SqlArrayLower, "_sql_array_lower"), (ScalarId::SqlArrayUpper, "_sql_array_upper"),
    (ScalarId::TrimArray, "trim_array"), (ScalarId::SqlTrimArray, "_sql_trim_array"), (ScalarId::Set, "set"), (ScalarId::Coalesce, "coalesce"), (ScalarId::Nullif, "nullif"),
    (ScalarId::Keyword, "keyword"), (ScalarId::LocalName, "local_name"), (ScalarId::Namespace, "namespace"),
    (ScalarId::UriScheme, "uri_scheme"), (ScalarId::UriUserInfo, "uri_user_info"), (ScalarId::UriHost, "uri_host"),
    (ScalarId::UriPort, "uri_port"), (ScalarId::UriPath, "uri_path"), (ScalarId::UriQuery, "uri_query"), (ScalarId::UriFragment, "uri_fragment"),
    (ScalarId::Patch, "_patch"), (ScalarId::EntitySortKey, "entity_sort_key"), (ScalarId::GenerateSeries, "generate_series"),
    (ScalarId::IntegerSeriesCardinality, "_integer_series_cardinality"), (ScalarId::IntegerSeriesNth, "_integer_series_nth"),
    (ScalarId::RowNumber, "row_number"), (ScalarId::LocalRowNumber, "local_row_number"),
    (ScalarId::CurrentUser, "current_user"), (ScalarId::CurrentDatabase, "current_database"), (ScalarId::CurrentSchema, "current_schema"),
    (ScalarId::CurrentSchemas, "current_schemas"), (ScalarId::CurrentSetting, "current_setting"),
    (ScalarId::Version, "version"), (ScalarId::XtVersion, "xt.version"), (ScalarId::SnapshotToken, "snapshot_token"),
    (ScalarId::FormatType, "format_type"), (ScalarId::ColDescription, "col_description"), (ScalarId::PgIndexamHasProperty, "pg_indexam_has_property"),
    (ScalarId::PgGetExpr, "pg_get_expr"), (ScalarId::PgGetIndexdef, "pg_get_indexdef"), (ScalarId::PgGetUserbyid, "pg_get_userbyid"),
    (ScalarId::PgTableIsVisible, "pg_table_is_visible"), (ScalarId::HasTablePrivilege, "has_table_privilege"),
    (ScalarId::HasSchemaPrivilege, "has_schema_privilege"), (ScalarId::HasAnyColumnPrivilege, "has_any_column_privilege"),
    (ScalarId::Match, "match"), (ScalarId::SearchScore, "search_score"), (ScalarId::SearchLength, "search_length"),
    (ScalarId::SearchTokenCount, "search_token_count"), (ScalarId::SearchTerms, "search_terms"),
    (ScalarId::SearchTermMatches, "search_term_matches"), (ScalarId::SearchCorpusFingerprint, "search_corpus_fingerprint"),
    (ScalarId::RankAdmittedCount, "rank_admitted_count"),
    (ScalarId::CosineDistance, "cosine_distance"), (ScalarId::CosineDistanceF32, "cosine_distance_f32"),
    (ScalarId::SpatialMatch, "spatial_match"), (ScalarId::SpatialDistance, "spatial_distance"),
    (ScalarId::StContains, "st_contains"), (ScalarId::StIntersects, "st_intersects"), (ScalarId::StWithin, "st_within"),
    (ScalarId::StDistance, "st_distance"), (ScalarId::StArea, "st_area"), (ScalarId::StLength, "st_length"),
    (ScalarId::StAsText, "st_astext"), (ScalarId::StGeomFromText, "st_geomfromtext"),
    (ScalarId::Random, "random"), (ScalarId::GenRandomUuid, "gen_random_uuid"), (ScalarId::Sleep, "sleep"),
];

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
                let cap = catalog_step::all_names_capacity(aliases.len()).unwrap_or(aliases.len());
                let mut out = Vec::with_capacity(cap);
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
        if matches!(self, Self::Any) || matches!(ty, LogicalType::Null | LogicalType::Nothing) {
            return true;
        }
        self.matches_inner(match ty {
            LogicalType::Maybe(inner) => inner.as_ref(),
            other => other,
        })
    }

    fn matches_inner(&self, inner: &LogicalType) -> bool {
        match inner {
            LogicalType::Scalar(scalar) => self.matches_scalar(scalar),
            LogicalType::List { kind, .. } => self.matches_list(kind),
            LogicalType::Struct(_) => matches!(self, Self::Struct),
            LogicalType::Null | LogicalType::Nothing => matches!(self, Self::Null),
            _ => false,
        }
    }

    fn matches_list(&self, kind: &rtdb_value::logical::ListKind) -> bool {
        match (self, kind) {
            (Self::Period, rtdb_value::logical::ListKind::TimestampTzRange) => true,
            (Self::List, _) => true,
            _ => false,
        }
    }

    fn matches_scalar(&self, scalar: &ScalarType) -> bool {
        self.matches_numeric_scalar(scalar)
            || self.matches_text_or_time_scalar(scalar)
            || self.matches_duration_scalar(scalar)
            || self.matches_named_scalar(scalar)
    }

    fn matches_numeric_scalar(&self, scalar: &ScalarType) -> bool {
        match (self, scalar) {
            (Self::Bool, ScalarType::Bool) => true,
            (Self::Int, s) => is_integer_scalar(s),
            (Self::SignedInt, ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => true,
            (Self::Numeric, s) => is_numeric_scalar(s),
            (Self::Decimal, ScalarType::Decimal { .. }) => true,
            _ => false,
        }
    }

    fn matches_text_or_time_scalar(&self, scalar: &ScalarType) -> bool {
        match (self, scalar) {
            (Self::Text, ScalarType::Utf8) => true,
            (Self::Binary, ScalarType::Binary | ScalarType::FixedSizeBinary(_)) => true,
            (Self::Date, ScalarType::DateDay | ScalarType::DateMilli) => true,
            (Self::Time, ScalarType::Time { .. }) => true,
            (Self::Timestamp, ScalarType::Timestamp { .. }) => true,
            (Self::ZonedTimestamp, ScalarType::Timestamp { timezone: Some(_), .. }) => true,
            _ => false,
        }
    }

    fn matches_duration_scalar(&self, scalar: &ScalarType) -> bool {
        match (self, scalar) {
            (Self::Temporal, s) => is_temporal_scalar(s),
            (Self::Duration, ScalarType::Duration(_)) => true,
            (Self::Interval, ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro) => true,
            _ => false,
        }
    }

    fn matches_named_scalar(&self, scalar: &ScalarType) -> bool {
        match (self, scalar) {
            (Self::Uuid, ScalarType::Uuid) => true,
            (Self::Uri, ScalarType::Uri) => true,
            (Self::Keyword, ScalarType::Keyword) => true,
            (Self::Oid, ScalarType::Oid | ScalarType::RegClass | ScalarType::RegProc) => true,
            (Self::Exact(expected), actual) => expected == actual,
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
        let arity = match self {
            Self::Fixed(patterns) => catalog_step::ParamsArity::Fixed(patterns.len()),
            Self::Variadic { min, .. } => catalog_step::ParamsArity::Variadic { min: *min },
            Self::Optional { min, max, .. } => catalog_step::ParamsArity::Optional { min: *min, max: *max },
        };
        catalog_step::params_arity_matches(arity, len)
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
            Self::FixedNullable(ty) => derive_fixed_nullable(ty, args, any_nullable),
            Self::SameAsArg(idx) => derive_same_as_arg(*idx, args, any_nullable),
            Self::PromoteArgs => derive_promote_args(args),
            Self::PromotePresent => derive_promote_present(args),
            Self::Derived(func) => func(args),
        }
    }
}

fn derive_fixed_nullable(ty: &LogicalType, args: &[LogicalType], any_nullable: bool) -> Result<LogicalType> {
    let action = catalog_step::fixed_nullable_action(
        args.contains(&LogicalType::Nothing),
        args.contains(&LogicalType::Null),
        any_nullable,
    );
    Ok(match action {
        catalog_step::FixedNullableAction::ReturnNothing => LogicalType::Nothing,
        catalog_step::FixedNullableAction::ReturnNull => LogicalType::Null,
        catalog_step::FixedNullableAction::ReturnMaybe => ty.clone().maybe(),
        catalog_step::FixedNullableAction::ReturnExact => ty.clone(),
    })
}

fn derive_same_as_arg(idx: usize, args: &[LogicalType], any_nullable: bool) -> Result<LogicalType> {
    let action = catalog_step::same_as_arg_action(
        args.contains(&LogicalType::Nothing),
        args.contains(&LogicalType::Null),
        any_nullable,
    );
    match action {
        catalog_step::SameAsArgAction::ReturnNothing => Ok(LogicalType::Nothing),
        catalog_step::SameAsArgAction::ReturnNull => Ok(LogicalType::Null),
        catalog_step::SameAsArgAction::ReturnArgMaybe => Ok(arg_at(args, idx)?.maybe()),
        catalog_step::SameAsArgAction::ReturnArgExact => arg_at(args, idx),
    }
}

fn arg_at(args: &[LogicalType], idx: usize) -> Result<LogicalType> {
    args.get(idx).cloned().ok_or_else(|| {
        Anomaly::from_code(crate::errors::ARITY, "Argument index out of bounds for ResultRule")
    })
}

fn derive_promote_args(args: &[LogicalType]) -> Result<LogicalType> {
    let action = catalog_step::promote_args_action(
        args.contains(&LogicalType::Nothing),
        args.contains(&LogicalType::Null),
    );
    apply_promote_action(action, args)
}

fn derive_promote_present(args: &[LogicalType]) -> Result<LogicalType> {
    let action = catalog_step::promote_present_action(
        args.contains(&LogicalType::Nothing),
        args.iter().all(|ty| *ty == LogicalType::Null),
    );
    apply_promote_action(action, args)
}

fn apply_promote_action(action: catalog_step::PromoteAction, args: &[LogicalType]) -> Result<LogicalType> {
    match action {
        catalog_step::PromoteAction::ReturnNothing => Ok(LogicalType::Nothing),
        catalog_step::PromoteAction::ReturnNull => Ok(LogicalType::Null),
        catalog_step::PromoteAction::Promote => least_upper_bound(args).ok_or_else(|| {
            Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Incompatible argument types")
        }),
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
        let scalar = self.scalar_id();
        let mut policy = EvaluationPolicy::default();
        policy.order = scalar_argument_order(scalar);
        policy.literal_null = scalar_literal_null(scalar);
        policy.access = scalar_operand_access(scalar);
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
        let shape = catalog_step::dispatch_shape(arg_types.iter().any(|t| matches!(t, LogicalType::Union(_))));
        match &def.body {
            Body::Compute(overloads) => select_compute_scalar(def, overloads, arg_types, shape),
            Body::Effect(overloads) => select_effect_scalar(def, overloads, arg_types, shape),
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

fn scalar_argument_order(scalar: ScalarId) -> ArgumentOrder {
    match scalar {
        ScalarId::Round => ArgumentOrder::FiniteFirst,
        ScalarId::Log | ScalarId::SqlLog => ArgumentOrder::PresentSecond,
        ScalarId::DateBin => ArgumentOrder::IntervalOriginSource,
        ScalarId::Age => ArgumentOrder::DeferNonNullCast,
        _ => ArgumentOrder::Eager,
    }
}

fn scalar_literal_null(scalar: ScalarId) -> LiteralNull {
    match scalar {
        ScalarId::Compare | ScalarId::Power | ScalarId::SqlPower | ScalarId::Log | ScalarId::SqlLog
        | ScalarId::Substring | ScalarId::Replace | ScalarId::SqlReplace | ScalarId::Like | ScalarId::Ilike => {
            LiteralNull::SelectBeforeFirst
        }
        // A NULL delimiter splits into characters, and a NULL null string stands for none.
        ScalarId::FormatType | ScalarId::StringToArray => LiteralNull::SelectBeforePrefix(1),
        ScalarId::Mod => LiteralNull::SelectAll,
        scalar if scalar.is_bitwise() => LiteralNull::SkipAll,
        _ => LiteralNull::Kernel,
    }
}

fn scalar_operand_access(scalar: ScalarId) -> OperandAccess {
    if let Some(array) = scalar_array_access(scalar) {
        return OperandAccess::Array(array);
    }
    if let Some(cmp) = scalar_comparison_access(scalar) {
        return cmp;
    }
    match scalar {
        ScalarId::ColDescription | ScalarId::PgIndexamHasProperty => OperandAccess::AlwaysNull,
        ScalarId::MetaDouble => OperandAccess::NumericType,
        ScalarId::LikeRegex => OperandAccess::RegexPatternFirst,
        ScalarId::EntitySortKey => OperandAccess::ParameterEntityId,
        ScalarId::Patch => OperandAccess::PatchFields,
        _ => OperandAccess::Values,
    }
}

fn scalar_comparison_access(scalar: ScalarId) -> Option<OperandAccess> {
    Some(match scalar {
        ScalarId::DistinctFrom => OperandAccess::NullEquality,
        ScalarId::CompareNullsFirst => OperandAccess::NullOrdering { first: true },
        ScalarId::CompareNullsLast => OperandAccess::NullOrdering { first: false },
        ScalarId::Nullif => OperandAccess::NullIf,
        _ => return None,
    })
}

fn scalar_array_access(scalar: ScalarId) -> Option<ArrayAccess> {
    if let Some(bound) = scalar_array_bound_access(scalar) {
        return Some(bound);
    }
    Some(match scalar {
        ScalarId::TrimArray => ArrayAccess::Trim,
        ScalarId::SqlTrimArray => ArrayAccess::SqlTrim,
        ScalarId::Cardinality => ArrayAccess::Cardinality,
        ScalarId::Nth => ArrayAccess::Element,
        _ => return None,
    })
}

fn scalar_array_bound_access(scalar: ScalarId) -> Option<ArrayAccess> {
    Some(match scalar {
        ScalarId::ArrayLength => ArrayAccess::Length,
        ScalarId::ArrayLower => ArrayAccess::Lower,
        ScalarId::ArrayUpper => ArrayAccess::Upper,
        ScalarId::SqlArrayLength | ScalarId::SqlArrayUpper => ArrayAccess::SqlUpper,
        ScalarId::SqlArrayLower => ArrayAccess::SqlLower,
        _ => return None,
    })
}

fn checked_overload_index(idx: usize) -> Result<OverloadIndex> {
    catalog_step::overload_index_u16(idx).map(OverloadIndex).ok_or_else(|| {
        Anomaly::from_code(crate::errors::UNKNOWN_OVERLOAD, "Overload index out of bounds")
    })
}

fn select_compute_scalar(
    def: &FunctionDef,
    overloads: &[ComputeOverload],
    arg_types: &[LogicalType],
    shape: catalog_step::DispatchShape,
) -> Result<Selected> {
    if matches!(shape, catalog_step::DispatchShape::Single) {
        let (idx, ov) = find_compute_overload(def, overloads, arg_types)?;
        let handle = ComputeHandle {
            scalar: def.id, overload: checked_overload_index(idx)?, volatility: ov.volatility, total: ov.kernel.is_total(),
        };
        return Ok(Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type: ov.result.derive(arg_types)? });
    }
    let combos = union_combinations(arg_types);
    let (mut entries, mut results) = (Vec::with_capacity(combos.len()), Vec::with_capacity(combos.len()));
    for combo in combos {
        let (idx, ov) = find_compute_overload(def, overloads, &combo)?;
        results.push(ov.result.derive(&combo)?);
        let handle = ComputeHandle {
            scalar: def.id, overload: checked_overload_index(idx)?, volatility: ov.volatility, total: ov.kernel.is_total(),
        };
        entries.push((combo, handle));
    }
    Ok(Selected::Compute { dispatch: ComputeDispatch::PerLeg(entries), result_type: LogicalType::join_all(&results) })
}

fn select_effect_scalar(
    def: &FunctionDef,
    overloads: &[EffectOverload],
    arg_types: &[LogicalType],
    shape: catalog_step::DispatchShape,
) -> Result<Selected> {
    if matches!(shape, catalog_step::DispatchShape::Single) {
        let (idx, ov) = find_effect_overload(def, overloads, arg_types)?;
        let handle = EffectHandle {
            scalar: def.id, overload: checked_overload_index(idx)?, effect: ov.signature.id,
        };
        return Ok(Selected::Effect { dispatch: EffectDispatch::Single(handle), result_type: ov.signature.result.derive(arg_types)? });
    }
    let combos = union_combinations(arg_types);
    let (mut entries, mut results) = (Vec::with_capacity(combos.len()), Vec::with_capacity(combos.len()));
    for combo in combos {
        let (idx, ov) = find_effect_overload(def, overloads, &combo)?;
        results.push(ov.signature.result.derive(&combo)?);
        let handle = EffectHandle {
            scalar: def.id, overload: checked_overload_index(idx)?, effect: ov.signature.id,
        };
        entries.push((combo, handle));
    }
    Ok(Selected::Effect { dispatch: EffectDispatch::PerLeg(entries), result_type: LogicalType::join_all(&results) })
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
            let all_mismatch = overloads.iter().all(|ov| !ov.params.matches_arity(args.len()));
            let arity_mismatch = catalog_step::compute_mismatch_is_arity_error(def.id == ScalarId::LikeRegex, all_mismatch);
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

fn planned_leg_matches(types: &[LogicalType], actual: &[LogicalType]) -> bool {
    let all_fit = types.iter().zip(actual).all(|(expected, got)| {
        let legs = expected.legs();
        catalog_step::planned_leg_arg_fits(
            matches!(got, LogicalType::Null | LogicalType::Nothing),
            legs.contains(got),
            crate::is_signed_integer(got),
            legs.iter().any(crate::is_signed_integer),
        )
    });
    catalog_step::planned_leg_matches_row(types.len(), actual.len(), all_fit)
}

/// The type of a value can differ from its planned type: arithmetic widens a decimal, and a list has the type of its own
/// elements. Such a row takes an overload that admits its own types.
fn row_leg<'a, H: Copy>(
    legs: &[(Vec<LogicalType>, H)], args: &[Value], overload: impl Fn(H) -> Result<(OverloadIndex, &'a Params)>,
) -> Result<H> {
    let actual: Vec<LogicalType> = args.iter().map(Value::logical_type).collect();
    let mut fits = Vec::with_capacity(legs.len());
    for (types, handle) in legs {
        if planned_leg_matches(types, &actual) { fits.push(Fit::Planned); break; }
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
        let cap = catalog_step::union_combo_next_capacity(combos.len(), legs.len()).unwrap_or(0);
        let mut next = Vec::with_capacity(cap);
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
        let scalars = build_scalars(self.scalars, &mut by_name, &mut drawing)?;
        let aggregates = build_aggregates(self.aggregates, &mut by_name)?;
        let windows = build_windows(self.windows, &mut by_name)?;
        let tables = build_tables(self.tables, &mut by_name)?;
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

fn register_callable_names(
    by_name: &mut BTreeMap<String, Resolved>,
    names: &Nameable,
    resolved: Resolved,
) -> Result<()> {
    for name in names.all_names() {
        let key = name.to_ascii_lowercase();
        if let Some(existing) = by_name.insert(key.clone(), resolved) {
            return Err(Anomaly::from_code(
                crate::errors::CATALOG_NAME_CLASH,
                format!("Duplicate callable name '{key}' ({existing:?} vs {resolved:?})"),
            ));
        }
    }
    Ok(())
}

fn build_scalars(
    defs: Vec<FunctionDef>,
    by_name: &mut BTreeMap<String, Resolved>,
    drawing: &mut Vec<&'static str>,
) -> Result<BTreeMap<ScalarId, FunctionDef>> {
    let mut scalars = BTreeMap::new();
    for def in defs {
        let id = def.id;
        register_callable_names(by_name, &def.names, Resolved::Scalar(id))?;
        if matches!(&def.body, Body::Compute(overloads) if overloads.iter().any(|overload| overload.volatility.is_volatile())) {
            drawing.extend(def.names.all_names());
        }
        if scalars.insert(id, def).is_some() {
            return Err(Anomaly::from_code(crate::errors::CATALOG_ID_CLASH, format!("Duplicate scalar id {id:?}")));
        }
    }
    Ok(scalars)
}

fn build_aggregates(
    defs: Vec<AggregateDef>,
    by_name: &mut BTreeMap<String, Resolved>,
) -> Result<BTreeMap<AggregateId, AggregateDef>> {
    let mut aggregates = BTreeMap::new();
    for def in defs {
        let id = def.id;
        register_callable_names(by_name, &def.names, Resolved::Aggregate(id))?;
        if aggregates.insert(id, def).is_some() {
            return Err(Anomaly::from_code(crate::errors::CATALOG_ID_CLASH, format!("Duplicate aggregate id {id:?}")));
        }
    }
    Ok(aggregates)
}

fn build_windows(
    defs: Vec<WindowDef>,
    by_name: &mut BTreeMap<String, Resolved>,
) -> Result<BTreeMap<WindowId, WindowDef>> {
    let mut windows = BTreeMap::new();
    for def in defs {
        let id = def.id;
        register_callable_names(by_name, &def.names, Resolved::Window(id))?;
        if windows.insert(id, def).is_some() {
            return Err(Anomaly::from_code(crate::errors::CATALOG_ID_CLASH, format!("Duplicate window id {id:?}")));
        }
    }
    Ok(windows)
}

fn build_tables(
    defs: Vec<TableFnDef>,
    by_name: &mut BTreeMap<String, Resolved>,
) -> Result<BTreeMap<TableFnId, TableFnDef>> {
    let mut tables = BTreeMap::new();
    for def in defs {
        let id = def.id;
        register_callable_names(by_name, &def.names, Resolved::Table(id))?;
        if tables.insert(id, def).is_some() {
            return Err(Anomaly::from_code(crate::errors::CATALOG_ID_CLASH, format!("Duplicate table function id {id:?}")));
        }
    }
    Ok(tables)
}
