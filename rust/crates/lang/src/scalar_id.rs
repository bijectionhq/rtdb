//! Identities shared by the function catalog, SQL binding and constant folding.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Stable host-assigned identity for an extension callable supplied through pass A's seam.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct ExtensionFnId(pub u64);

/// Closed identity for every scalar callable (builtins + host extensions).
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
    StCoveredBy, StCovers, StTouches, StCrosses, StOverlaps, StEquals, StDWithin,
    StCentroid, StEnvelope, StGeomFromWkb, StAsWkb, StDisjoint, StPerimeter,
    StGeomFromGeoJson, StAsGeoJson, StMakePoint, StMakeEnvelope, StX, StY, StIsEmpty, StGeometryType,
    StXMin, StYMin, StXMax, StYMax, StNumGeometries, StGeometryN, StNPoints,
    StBuffer, StBoundary, StIntersection, StUnion, StDifference, StSymDifference,
    StRelate, StAzimuth, StProject, StPointOnSurface, StConvexHull,
    StLineInterpolatePoint, StLineLocatePoint, StMakeLine,
    // Volatile & effects
    Random, GenRandomUuid,
    Sleep,
    // Host extension
    Extension(ExtensionFnId),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ScalarId {
    /// Named comparisons and DATE_BIN can consult the session zone when a local time meets an instant.
    /// Their immutable overloads keep write claims narrow, but a folded value cannot cross sessions.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (self is NullEq || self is DistinctFrom || self is Compare || self is CompareNullsFirst
            || self is CompareNullsLast || self is SqlCompare || self is IdEqAny || self is Greatest
            || self is Least || self is Nullif || self is DateBin),
    ))]
    pub fn compares_in_session_zone(self) -> bool {
        matches!(self, Self::NullEq | Self::DistinctFrom | Self::Compare | Self::CompareNullsFirst | Self::CompareNullsLast
            | Self::SqlCompare | Self::IdEqAny | Self::Greatest | Self::Least | Self::Nullif | Self::DateBin)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (self is BitAnd || self is BitOr || self is BitXor || self is BitNot
            || self is BitShiftLeft || self is BitShiftRight),
    ))]
    pub fn is_bitwise(self) -> bool {
        matches!(self, Self::BitAnd | Self::BitOr | Self::BitXor | Self::BitNot
            | Self::BitShiftLeft | Self::BitShiftRight)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn session_dependent_comparisons_and_operator_only_calls_keep_their_own_identities() {
    assert!(ScalarId::DateBin.compares_in_session_zone());
    assert!(ScalarId::CompareNullsLast.compares_in_session_zone());
    assert!(!ScalarId::DateTrunc.compares_in_session_zone());
    assert!(ScalarId::BitShiftRight.is_bitwise());
    assert!(!ScalarId::Not.is_bitwise());
    let extension = ScalarId::Extension(ExtensionFnId(u64::MAX));
    assert!(!extension.is_bitwise());
    assert!(!extension.compares_in_session_zone());
}
