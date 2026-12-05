use std::{borrow::Cow, fmt, sync::Arc};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

macro_rules! builtins {
    ($($id:ident => $name:literal $([$($alias:literal),+])?),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum BuiltinFunction { $($id),+ }

        impl BuiltinFunction {
            pub fn resolve(name: &str) -> Option<Self> {
                match &*canonical_function_name(name) {
                    $($name $( $(| $alias)+ )? => Some(Self::$id),)+
                    _ => None,
                }
            }

            pub fn name(self) -> &'static str {
                match self { $(Self::$id => $name),+ }
            }
        }
    };
}

builtins! {
    StrictEq => "===",
    IdEqAny => "_id_eq_any",
    MetaDouble => "_meta_double",
    Patch => "_patch",
    Abs => "abs",
    Acos => "acos",
    Age => "age",
    ApproximateNearest => "approximate_nearest",
    ArrayLength => "array_length",
    ArrayLower => "array_lower",
    ArrayUpper => "array_upper",
    Asin => "asin",
    Atan => "atan",
    BitAnd => "bit_and",
    BitNot => "bit_not",
    BitOr => "bit_or",
    BitShiftLeft => "bit_shift_left",
    BitShiftRight => "bit_shift_right",
    BitXor => "bit_xor",
    Boolean => "boolean",
    BooleanQuestion => "boolean?",
    Cardinality => "cardinality",
    Ceil => "ceil",
    Ceiling => "ceiling",
    CharLength => "char_length",
    CharacterLength => "character_length",
    Coalesce => "coalesce",
    ColDescription => "col_description",
    Compare => "compare",
    CompareNullsFirst => "compare_nulls_first",
    CompareNullsLast => "compare_nulls_last",
    Concat => "concat",
    Contains => "contains",
    ContainsQuestion => "contains?",
    Cos => "cos",
    Cosh => "cosh",
    CosineDistance => "cosine_distance",
    CosineDistanceF32 => "cosine_distance_f32",
    CurrentDatabase => "current_database",
    CurrentDate => "current_date",
    CurrentSchema => "current_schema",
    CurrentSchemas => "current_schemas",
    CurrentSetting => "current_setting",
    CurrentTime => "current_time",
    CurrentTimestamp => "current_timestamp" ["now"],
    CurrentTimezone => "current_timezone",
    CurrentUser => "current_user",
    DateBin => "date_bin",
    DateTrunc => "date_trunc",
    DefaultOverlayLength => "default_overlay_length",
    DistinctFrom => "distinct_from",
    Double => "double",
    EntitySortKey => "entity_sort_key",
    EpochNanosBe => "epoch_nanos_be",
    Equals => "equals",
    EqualsQuestion => "equals?",
    Exp => "exp",
    Extract => "extract",
    FalseQuestion => "false?",
    FloatQuestion => "float?",
    Floor => "floor",
    Format => "format",
    FormatType => "format_type",
    GenRandomUuid => "gen_random_uuid",
    GenerateSeries => "generate_series",
    GetField => "get_field",
    Greatest => "greatest",
    Ilike => "ilike",
    ImmediatelyLags => "immediately_lags",
    ImmediatelyLagsQuestion => "immediately_lags?",
    ImmediatelyLeads => "immediately_leads",
    ImmediatelyLeadsQuestion => "immediately_leads?",
    ImmediatelyPrecedes => "immediately_precedes",
    ImmediatelyPrecedesQuestion => "immediately_precedes?",
    ImmediatelySucceeds => "immediately_succeeds",
    ImmediatelySucceedsQuestion => "immediately_succeeds?",
    IntegerQuestion => "integer?",
    IsFalse => "is_false",
    IsNull => "is_null",
    IsTrue => "is_true",
    Keyword => "keyword",
    KeywordQuestion => "keyword?",
    Lags => "lags",
    LagsQuestion => "lags?",
    Leads => "leads",
    LeadsQuestion => "leads?",
    Least => "least",
    Length => "length",
    Like => "like",
    LikeRegex => "like_regex",
    ListQuestion => "list?",
    Ln => "ln",
    LocalDate => "local_date" ["localdate"],
    LocalName => "local_name",
    LocalRowNumber => "local_row_number",
    LocalTime => "local_time" ["localtime"],
    LocalTimestamp => "local_timestamp" ["localtimestamp"],
    Log => "log",
    Log10 => "log10",
    Lower => "lower",
    LowerInf => "lower_inf",
    MapQuestion => "map?",
    Match => "match",
    Mod => "mod",
    MultiFieldInterval => "multi_field_interval",
    Namespace => "namespace",
    NilQuestion => "nil?",
    Nth => "nth",
    NullEq => "null_eq",
    Nullif => "nullif",
    NumberQuestion => "number?",
    OctetLength => "octet_length",
    OctetPosition => "octet_position",
    Overlaps => "overlaps",
    OverlapsQuestion => "overlaps?",
    Overlay => "overlay",
    ParseIdent => "parse_ident",
    Period => "period",
    PgIndexamHasProperty => "pg_indexam_has_property",
    Position => "position",
    Power => "power",
    Precedes => "precedes",
    PrecedesQuestion => "precedes?",
    QuoteIdent => "quote_ident",
    Random => "random",
    RangeBins => "range_bins",
    RankAdmittedCount => "rank_admitted_count",
    RegexpReplace => "regexp_replace",
    Replace => "replace",
    Reverse => "reverse",
    Round => "round",
    RowNumber => "row_number",
    SearchCorpusFingerprint => "search_corpus_fingerprint",
    SearchLength => "search_length",
    SearchScore => "search_score",
    SearchTermMatches => "search_term_matches",
    SearchTerms => "search_terms",
    SearchTokenCount => "search_token_count",
    Set => "set",
    SetQuestion => "set?",
    Sin => "sin",
    SingleFieldInterval => "single_field_interval",
    Sinh => "sinh",
    Sleep => "sleep",
    SnapshotToken => "snapshot_token",
    SpatialDistance => "spatial_distance",
    SpatialMatch => "spatial_match",
    Sqrt => "sqrt",
    Str => "str",
    StrictlyContains => "strictly_contains",
    StrictlyContainsQuestion => "strictly_contains?",
    StrictlyLags => "strictly_lags",
    StrictlyLagsQuestion => "strictly_lags?",
    StrictlyLeads => "strictly_leads",
    StrictlyLeadsQuestion => "strictly_leads?",
    StrictlyOverlaps => "strictly_overlaps",
    StrictlyOverlapsQuestion => "strictly_overlaps?",
    StrictlyPrecedes => "strictly_precedes",
    StrictlyPrecedesQuestion => "strictly_precedes?",
    StrictlySucceeds => "strictly_succeeds",
    StrictlySucceedsQuestion => "strictly_succeeds?",
    StringQuestion => "string?",
    StringToArray => "string_to_array",
    Substring => "substring",
    Succeeds => "succeeds",
    SucceedsQuestion => "succeeds?",
    Tan => "tan",
    Tanh => "tanh",
    Trim => "trim",
    TrimArray => "trim_array",
    TrimLeading => "trim_leading",
    TrimTrailing => "trim_trailing",
    TrueQuestion => "true?",
    Upper => "upper",
    UpperInf => "upper_inf",
    UriFragment => "uri_fragment",
    UriHost => "uri_host",
    UriPath => "uri_path",
    UriPort => "uri_port",
    UriQuery => "uri_query",
    UriScheme => "uri_scheme",
    UriUserInfo => "uri_user_info",
    UuidQuestion => "uuid?",
    Version => "version",
    XtVersion => "xt.version",
}

impl fmt::Display for BuiltinFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.name()) }
}

pub fn canonical_function_name(name: &str) -> Cow<'_, str> {
    if name.bytes().all(|byte| byte.is_ascii() && !byte.is_ascii_uppercase() && byte != b'-') { return Cow::Borrowed(name); }
    Cow::Owned(name.to_lowercase().replace('-', "_"))
}

/// A known identity is copyable. A separately stored spelling is needed for aliases and unknown names in diagnostics and EXPLAIN.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FunctionId(Spelling);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Spelling {
    Builtin(BuiltinFunction),
    Alias { function: BuiltinFunction, spelling: Arc<str> },
    Other(Arc<str>),
}

impl FunctionId {
    pub fn builtin(&self) -> Option<BuiltinFunction> {
        match &self.0 {
            Spelling::Builtin(function) | Spelling::Alias { function, .. } => Some(*function),
            Spelling::Other(_) => None,
        }
    }

    pub fn is(&self, function: BuiltinFunction) -> bool { self.builtin() == Some(function) }

    pub fn spelling(&self) -> &str {
        match &self.0 {
            Spelling::Builtin(function) => function.name(),
            Spelling::Alias { spelling, .. } | Spelling::Other(spelling) => spelling,
        }
    }

    pub fn with_hyphenated_spelling(&self) -> Self {
        match self.builtin() {
            Some(function) => Self(Spelling::Alias { function, spelling: Arc::from(function.name().replace('_', "-")) }),
            None => self.clone(),
        }
    }

    pub fn canonical(&self) -> Cow<'_, str> {
        match self.builtin() {
            Some(function) => Cow::Borrowed(function.name()),
            None => canonical_function_name(self.spelling()),
        }
    }
}

impl From<BuiltinFunction> for FunctionId {
    fn from(function: BuiltinFunction) -> Self { Self(Spelling::Builtin(function)) }
}

impl From<&str> for FunctionId {
    fn from(name: &str) -> Self {
        Self(match BuiltinFunction::resolve(name) {
            Some(function) if function.name() == name => Spelling::Builtin(function),
            Some(function) => Spelling::Alias { function, spelling: Arc::from(name) },
            None => Spelling::Other(Arc::from(name)),
        })
    }
}

impl From<String> for FunctionId {
    fn from(name: String) -> Self { Self::from(name.as_str()) }
}

impl fmt::Display for FunctionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.spelling()) }
}

impl Serialize for FunctionId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.spelling())
    }
}

impl<'de> Deserialize<'de> for FunctionId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::from)
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::Expr;

    #[test]
    fn signatures_follow_the_bound_identity_and_literal_metadata() {
        use rtdb_value::{logical::{LogicalType as L, ScalarType as S, TimeUnit}, value::Value};

        let clock = FunctionId::from("NOW");
        let precision = Expr::Literal(Value::I32(9));
        let timestamp = |unit| L::Scalar(S::Timestamp { unit, timezone: Some("UTC".into()) });
        assert_eq!(clock.signature(&[L::Scalar(S::I32)]).unwrap(), timestamp(TimeUnit::Microsecond));
        assert_eq!(clock.signature_with_args(&[precision]).unwrap(), timestamp(TimeUnit::Nanosecond));

        let distance = FunctionId::from("SPATIAL-DISTANCE");
        assert_eq!(distance.signature(&[L::Null, L::Null, L::Null, L::Null]).unwrap(), L::Scalar(S::F64).maybe());
        assert_eq!(distance.signature(&[L::Null, L::Null, L::Null]).unwrap_err().code, "xtdb/invalid-function-arity");
    }

    #[test]
    fn search_score_signature_rejects_the_gap_between_its_overloads() {
        use rtdb_value::logical::{LogicalType as L, ScalarType as S};

        let score = FunctionId::from(BuiltinFunction::SearchScore);
        for count in [2, 3, 5, 6] {
            assert!(BuiltinFunction::SearchScore.validate_arity(count).is_ok());
            assert_eq!(score.signature(&vec![L::Scalar(S::Utf8); count]).unwrap(), L::Scalar(S::F64));
        }
        assert_eq!(score.signature(&[L::Null, L::Null, L::Null, L::Null]).unwrap_err().code, "xtdb/invalid-function-arity");
    }

    #[test]
    fn aliases_bind_to_the_same_function_and_keep_their_serialized_spelling() {
        for (spelling, builtin) in [
            ("approximate_nearest", Some(BuiltinFunction::ApproximateNearest)),
            ("APPROXIMATE-NEAREST", Some(BuiltinFunction::ApproximateNearest)),
            ("NOW", Some(BuiltinFunction::CurrentTimestamp)),
            ("custom-function", None),
        ] {
            let call = FunctionId::from(spelling);
            assert_eq!(call.builtin(), builtin);
            let wire = serde_json::to_string(&call).unwrap();
            assert_eq!(wire, serde_json::to_string(spelling).unwrap());
            assert_eq!(serde_json::from_str::<FunctionId>(&wire).unwrap(), call);
        }
    }
}
