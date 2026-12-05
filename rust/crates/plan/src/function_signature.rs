use crate::expr::{decimal_scale_error, is_null_only};
use crate::{BinaryOp, BuiltinFunction as B, Expr, FunctionId, UnaryOp};
use rtdb_value::{error::{Anomaly, Result}, logical::{ListKind, LogicalType as L, ScalarType as S, TimeUnit}, ordered::StructFields, value::Value};

enum Arity {
    Exact(usize),
    Between(usize, usize),
    AtLeast(usize),
    OneOf(&'static [usize]),
}

impl Arity {
    fn accepts(&self, count: usize) -> bool {
        match *self {
            Self::Exact(expected) => count == expected,
            Self::Between(min, max) => (min..=max).contains(&count),
            Self::AtLeast(min) => count >= min,
            Self::OneOf(counts) => counts.contains(&count),
        }
    }
}

type Infer = fn(B, &[L]) -> Result<L>;
type Refine = fn(B, &[Expr], &[L], L) -> Result<L>;

enum ArgumentAdmission {
    ArityFirst,
    UntypedNullsFirst,
}

struct Signature {
    arity: Arity,
    admission: ArgumentAdmission,
    infer: Infer,
    refine: Option<Refine>,
}

impl Signature {
    fn new(arity: Arity, infer: Infer) -> Self {
        Self { arity, admission: ArgumentAdmission::ArityFirst, infer, refine: None }
    }

    fn with_untyped_nulls_first(self) -> Self {
        Self { admission: ArgumentAdmission::UntypedNullsFirst, ..self }
    }

    fn with_literals(self, refine: Refine) -> Self {
        Self { refine: Some(refine), ..self }
    }

    fn return_type(&self, function: B, arguments: &[L]) -> Result<L> {
        if let ArgumentAdmission::UntypedNullsFirst = self.admission
            && let Some(data_type) = untyped_null_type(arguments)
        {
            return Ok(data_type);
        }
        if !self.arity.accepts(arguments.len()) {
            return Err(function.arity_error(arguments.len()));
        }
        (self.infer)(function, arguments)
    }
}

impl FunctionId {
    pub fn signature(&self, arguments: &[L]) -> Result<L> {
        match self.builtin() {
            Some(function) => function.signature(arguments),
            None => unregistered_signature(&self.canonical(), arguments),
        }
    }

    pub fn signature_with_args(&self, arguments: &[Expr]) -> Result<L> {
        match self.builtin() {
            Some(function) => function.signature_with_args(arguments),
            None => {
                let types = arguments.iter().map(Expr::data_type).collect::<Vec<_>>();
                unregistered_signature(&self.canonical(), &types)
            }
        }
    }
}

impl B {
    pub fn signature(self, arguments: &[L]) -> Result<L> {
        let Some(signature) = self.scalar_signature() else {
            return unregistered_signature(self.name(), arguments);
        };
        signature.return_type(self, arguments)
    }

    pub fn signature_with_args(self, arguments: &[Expr]) -> Result<L> {
        let types = arguments.iter().map(Expr::data_type).collect::<Vec<_>>();
        let Some(signature) = self.scalar_signature() else {
            return unregistered_signature(self.name(), &types);
        };
        let base = signature.return_type(self, &types)?;
        match signature.refine {
            Some(refine) => refine(self, arguments, &types, base),
            None => Ok(base),
        }
    }

    pub fn validate_arity(self, count: usize) -> Result<()> {
        match self.scalar_signature() {
            Some(signature) if signature.arity.accepts(count) => Ok(()),
            Some(_) => Err(self.arity_error(count)),
            None => Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", format!("{self} has no scalar signature"))),
        }
    }

    fn scalar_signature(self) -> Option<Signature> {
        use Arity::{AtLeast, Between, Exact, OneOf};
        use B::*;
        let signature = Signature::new;
        Some(match self {
            Compare | CompareNullsFirst | CompareNullsLast => signature(Exact(2), crate::comparison::compare_type),
            Contains | ContainsQuestion | StrictlyContains | StrictlyContainsQuestion | Overlaps | OverlapsQuestion
            | StrictlyOverlaps | StrictlyOverlapsQuestion | Equals | EqualsQuestion
            | Precedes | PrecedesQuestion | StrictlyPrecedes | StrictlyPrecedesQuestion | ImmediatelyPrecedes | ImmediatelyPrecedesQuestion
            | Succeeds | SucceedsQuestion | StrictlySucceeds | StrictlySucceedsQuestion | ImmediatelySucceeds | ImmediatelySucceedsQuestion
            | Leads | LeadsQuestion | StrictlyLeads | StrictlyLeadsQuestion | ImmediatelyLeads | ImmediatelyLeadsQuestion
            | Lags | LagsQuestion | StrictlyLags | StrictlyLagsQuestion | ImmediatelyLags | ImmediatelyLagsQuestion =>
                signature(Exact(2), crate::period::binary_predicate_type),
            LowerInf | UpperInf => signature(Exact(1), crate::period::bound_infinite_type),
            SearchScore => signature(OneOf(&[2, 3, 5, 6]), crate::search::search_type),
            Match | SearchTermMatches => signature(Between(2, 3), crate::search::search_type),
            SearchLength | SearchTokenCount | SearchTerms => signature(Between(1, 2), crate::search::search_type),
            SearchCorpusFingerprint => signature(Exact(2), crate::search::search_type),
            CosineDistance | CosineDistanceF32 => signature(Exact(2), |_, _| Ok(L::Scalar(S::F64).maybe())),
            EntitySortKey => signature(Exact(1), |_, _| Ok(L::Scalar(S::Binary).maybe())),
            RankAdmittedCount => signature(Exact(2), |_, _| Ok(L::Scalar(S::I64))),
            SpatialMatch => signature(Between(4, 5), |_, _| Ok(L::Scalar(S::Bool).maybe())),
            SpatialDistance => signature(Between(4, 6), |_, _| Ok(L::Scalar(S::F64).maybe())),
            ApproximateNearest => signature(Exact(3), |_, _| Ok(L::Scalar(S::Bool))),
            Str => signature(AtLeast(0), |_, _| Ok(L::Scalar(S::Utf8))),
            Concat => signature(AtLeast(2), crate::string::concat_type),
            Format => signature(AtLeast(1), crate::string::format_type),
            Trim | TrimLeading | TrimTrailing => signature(Between(1, 2), crate::string::string_type),
            Substring => signature(Between(2, 3), crate::string::string_type),
            Overlay => signature(Exact(4), crate::string::string_type),
            Replace => signature(Exact(3), crate::string::string_type),
            RegexpReplace => signature(Between(3, 4), crate::string::string_type),
            Position | OctetPosition | StringToArray | Like | Ilike => signature(Exact(2), crate::string::string_type),
            Reverse | QuoteIdent | ParseIdent | CharacterLength | OctetLength | DefaultOverlayLength =>
                signature(Exact(1), crate::string::string_type),
            LikeRegex => signature(Exact(3), crate::regex::like_regex_type).with_untyped_nulls_first(),
            CurrentUser | CurrentDatabase | CurrentSchema | Version | XtVersion =>
                signature(Exact(0), |_, _| Ok(L::Scalar(S::Utf8))),
            CurrentSchemas => signature(Exact(1), |function, args| {
                crate::session_info::setting_type(function, args, S::Bool, L::list(L::Scalar(S::Utf8)))
            }),
            CurrentSetting => signature(Exact(1), |function, args| {
                crate::session_info::setting_type(function, args, S::Utf8, L::Scalar(S::Utf8))
            }),
            IdEqAny => signature(Exact(2), crate::collection::id_eq_any_type),
            ArrayUpper | ArrayLower | ArrayLength | TrimArray | Nth => signature(Exact(2), crate::collection::array_type),
            BitNot => signature(Exact(1), crate::bitwise::bit_not_type),
            BitAnd | BitOr | BitXor | BitShiftLeft | BitShiftRight => signature(Exact(2), crate::bitwise::binary_type),
            GenerateSeries => signature(Between(3, 4), crate::series::series_type),
            CurrentTimestamp | CurrentTime | LocalTimestamp | LocalTime => signature(Between(0, 1), crate::temporal_functions::clock_signature)
                .with_literals(crate::temporal_functions::clock_with_literals),
            CurrentDate | CurrentTimezone | LocalDate => signature(Exact(0), crate::temporal_functions::clock_signature),
            Extract => signature(Exact(2), crate::temporal_functions::temporal_type)
                .with_literals(crate::temporal_functions::field_with_literals),
            DateTrunc => signature(Between(2, 3), crate::temporal_functions::temporal_type)
                .with_literals(crate::temporal_functions::field_with_literals),
            DateBin => signature(Between(2, 3), crate::temporal_functions::date_bin_type),
            Age => signature(Exact(2), crate::temporal_functions::temporal_type),
            RangeBins => signature(Between(3, 4), crate::temporal_functions::temporal_type),
            SingleFieldInterval => signature(Exact(4), crate::interval_constructor::interval_type)
                .with_literals(crate::interval_constructor::with_literals),
            MultiFieldInterval => signature(Exact(5), crate::interval_constructor::interval_type)
                .with_literals(crate::interval_constructor::with_literals),
            GetField => signature(Exact(1), |_, args| Ok(crate::field_type(&args[0], ""))),
            Patch => signature(Exact(2), |_, args| patch_type(args)),
            EpochNanosBe => signature(Exact(1), epoch_nanos_be),
            MetaDouble => signature(Exact(1), meta_double),
            DistinctFrom => signature(Exact(2), |_, args| {
                crate::validate_equality_types(&args[0], &args[1])?;
                Ok(Expr::binary(BinaryOp::IsDistinctFrom, Expr::Parameter { index: 0, data_type: args[0].clone() },
                    Expr::Parameter { index: 1, data_type: args[1].clone() }).data_type())
            }),
            UriScheme | UriUserInfo | UriHost | UriPort | UriPath | UriQuery | UriFragment => signature(Exact(1), uri_type),
            Log10 | Sinh | Cosh | Tanh | Double => signature(Exact(1), numeric_double_type),
            Mod => signature(Exact(2), mod_type),
            ColDescription | PgIndexamHasProperty => signature(Exact(2), pg_null_type),
            Lower | Upper => signature(Exact(1), lower_upper),
            FormatType => signature(Exact(2), format_type),
            Length | Cardinality => signature(Exact(1), |_, args| Ok(strict(L::Scalar(S::I32), args))),
            Abs => signature(Exact(1), |_, args| Ok(strict(L::join_all(args), args))),
            Floor | Ceil | Ceiling | Sqrt | Exp | Ln | Sin | Cos | Tan | Asin | Acos | Atan =>
                signature(Exact(1), |_, args| Ok(strict(L::Scalar(S::F64), args))),
            Round => signature(Between(1, 2), round_signature).with_literals(round_with_literals),
            Greatest | Least => signature(AtLeast(0), |_, args| {
                Ok(strict(if args.is_empty() { L::Null } else { L::join_all(args) }, args))
            }),
            Power | Log => signature(Exact(2), |_, args| Ok(strict(L::Scalar(S::F64), args))),
            Random => signature(Exact(0), |_, _| Ok(L::Scalar(S::F64))),
            Sleep => signature(Exact(1), sleep_type),
            SnapshotToken => signature(Exact(0), |_, _| Ok(L::Scalar(S::Utf8).maybe())),
            Keyword => signature(Exact(1), |_, args| Ok(strict(L::Scalar(S::Keyword), args))),
            Namespace => signature(Exact(1), |_, args| Ok(strict(L::Scalar(S::Utf8).maybe(), args))),
            LocalName => signature(Exact(1), |_, args| Ok(strict(L::Scalar(S::Utf8), args))),
            Boolean | TrueQuestion | FalseQuestion | NilQuestion | IsTrue | IsFalse | IsNull =>
                signature(Exact(1), |_, _| Ok(L::Scalar(S::Bool))),
            StrictEq => signature(Exact(2), |_, _| Ok(L::Scalar(S::Bool))),
            NullEq => signature(Exact(2), |_, args| {
                crate::validate_equality_types(&args[0], &args[1])?;
                Ok(L::Scalar(S::Bool))
            }),
            Nullif => signature(Exact(2), |_, args| {
                crate::validate_equality_types(&args[0], &args[1])?;
                Ok(args[0].clone().maybe())
            }),
            Coalesce => signature(AtLeast(0), |_, args| Ok(L::join_all(args))),
            Set => signature(AtLeast(0), |_, args| Ok(L::List { kind: ListKind::Set, element: Box::new(L::join_all(args)) })),
            Period => signature(Exact(2), period_type),
            BooleanQuestion | CharLength | FloatQuestion | GenRandomUuid | IntegerQuestion | KeywordQuestion
            | ListQuestion | LocalRowNumber | MapQuestion | NumberQuestion | RowNumber | SetQuestion | StringQuestion
            | UuidQuestion => return None,
        })
    }

    fn arity_error(self, count: usize) -> Anomaly {
        use B::*;
        let message = match self {
            Concat => return Anomaly::incorrect("xtdb.expression/arity-error", "Arity error, concat requires at least two arguments"),
            Format => return Anomaly::incorrect("xtdb.expression/arity-error", "Arity error, format requires at least one argument (the format string)"),
            LikeRegex => return Anomaly::incorrect("xtdb.expression/function-type-mismatch", "like_regex requires three UTF8 arguments"),
            ApproximateNearest => "approximate_nearest requires a column, a probe vector and a limit".into(),
            GenerateSeries => "generate_series requires three or four arguments".into(),
            EpochNanosBe => "EPOCH_NANOS_BE takes one timestamp".into(),
            GetField | EntitySortKey | MetaDouble => format!("{self} requires one argument"),
            Compare | CompareNullsFirst | CompareNullsLast | CosineDistance | CosineDistanceF32
            | RankAdmittedCount | DistinctFrom | IdEqAny => format!("{self} requires two arguments"),
            SpatialMatch | SpatialDistance | SingleFieldInterval | MultiFieldInterval
            | CurrentTimestamp | CurrentTime | CurrentDate | CurrentTimezone | LocalTimestamp | LocalTime | LocalDate
            | Extract | DateTrunc | Age | DateBin | RangeBins => format!("Wrong argument count for {self}"),
            _ => format!("Wrong argument count for {self}: {count}"),
        };
        Anomaly::incorrect("xtdb/invalid-function-arity", message)
    }
}

fn unregistered_signature(name: &str, arguments: &[L]) -> Result<L> {
    untyped_null_type(arguments).ok_or_else(||
        Anomaly::incorrect("xtdb.expression/function-type-mismatch", format!("{name} not applicable to argument types")))
}

fn untyped_null_type(arguments: &[L]) -> Option<L> {
    if arguments.iter().any(|ty| ty.legs().is_empty()) {
        Some(L::Nothing)
    } else if arguments.iter().any(is_null_only) {
        Some(L::Null)
    } else {
        None
    }
}

fn strict(ty: L, arguments: &[L]) -> L {
    if !arguments.iter().any(|ty| ty.legs().is_empty()) && arguments.iter().any(is_null_only) {
        L::Null
    } else if arguments.iter().any(L::nullable) {
        ty.maybe()
    } else {
        ty
    }
}

fn instant_type() -> L {
    L::Scalar(S::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) })
}

fn sleep_type(_: B, arguments: &[L]) -> Result<L> {
    if arguments[0].legs().iter().any(|ty| !matches!(ty, L::Nothing | L::Null | L::Scalar(S::Duration(_)))) {
        return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "sleep requires a duration"));
    }
    Ok(L::Null)
}

fn numeric(ty: &L) -> bool {
    matches!(ty, L::Scalar(S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 | S::F32 | S::F64 | S::Decimal { .. }))
}

fn numeric_double_type(function: B, arguments: &[L]) -> Result<L> {
    let mut output = L::Nothing;
    for argument in arguments[0].legs() {
        let ty = if argument == L::Null { L::Null }
            else if numeric(&argument) { L::Scalar(S::F64) }
            else { return Err(rtdb_value::type_edn::function_type_mismatch(function.name(), [&argument])); };
        output = output.join(&ty);
    }
    Ok(output)
}

fn mod_type(function: B, arguments: &[L]) -> Result<L> {
    let mut output = L::Nothing;
    for left in arguments[0].legs() {
        for right in arguments[1].legs() {
            let ty = if left == L::Null || right == L::Null { L::Null }
                else if numeric(&left) && numeric(&right) {
                    L::least_upper_bound(&[left.clone(), right]).ok_or_else(||
                        Anomaly::incorrect("xtdb.expression/function-type-mismatch", "Incomparable MOD types"))?
                } else { return Err(rtdb_value::type_edn::function_type_mismatch(function.name(), [&left, &right])); };
            output = output.join(&ty);
        }
    }
    Ok(output)
}

fn round_signature(_: B, arguments: &[L]) -> Result<L> {
    let ty = if arguments.len() == 2 && arguments.iter().all(|ty| !ty.legs().is_empty()) && arguments.iter().any(is_null_only) {
        L::Null
    } else {
        round_type(&arguments[0], None, arguments.len() == 2)?
    };
    Ok(strict(ty, arguments))
}

fn round_with_literals(_: B, arguments: &[Expr], types: &[L], result: L) -> Result<L> {
    if is_null_only(&result) { return Ok(result); }
    let source = &types[0];
    let constant_scale_input = source.legs().iter().find_map(|leg| match leg {
        L::Scalar(ScalarType::Decimal { .. }) => Some("DECIMAL"),
        L::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => Some("INTEGER"),
        _ => None,
    });
    let scale = if let (Some(input), [_, scale]) = (constant_scale_input, arguments) {
        let non_literal = || non_literal_round_scale(input);
        let value = match scale {
            Expr::Literal(Value::I8(value)) => i64::from(*value), Expr::Literal(Value::I16(value)) => i64::from(*value),
            Expr::Literal(Value::I32(value)) => i64::from(*value), Expr::Literal(Value::I64(value)) => *value,
            Expr::Unary { op: UnaryOp::Negate, expr } => match expr.as_ref() { Expr::Literal(Value::I64(value)) => value.checked_neg().ok_or_else(decimal_scale_error)?, _ => return Err(non_literal()) },
            _ => return Err(non_literal()),
        };
        Some(i32::try_from(value).map_err(|_| decimal_scale_error())?)
    } else { None };
    let result = round_type(source, scale, arguments.len() == 2)?;
    Ok(if types.iter().any(L::nullable) { result.maybe() } else { result })
}

fn epoch_nanos_be(_: B, arguments: &[L]) -> Result<L> {
    let timestamp = &arguments[0];
    let mut output = L::Nothing;
    for leg in timestamp.legs() {
        output = output.join(&match leg {
            L::Null => L::Null,
            L::Scalar(S::Timestamp { timezone: Some(_), .. }) => L::Scalar(S::Binary),
            other => return Err(rtdb_value::type_edn::function_type_mismatch("epoch_nanos_be", [&other])),
        });
    }
    Ok(output)
}

fn meta_double(_: B, arguments: &[L]) -> Result<L> {
    if arguments[0].legs().contains(&L::Scalar(S::F16)) { return Err(Anomaly::unsupported("rtdb/jvm-half-float", "The pinned JVM vector factory rejects half-precision floats")); }
    Ok(L::join_all(&arguments[0].legs().into_iter().map(|ty| match ty {
        L::Scalar(S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 | S::F32 | S::F64 | S::Decimal { .. }
            | S::DateDay | S::DateMilli | S::Timestamp { .. } | S::Time { .. } | S::Duration(_)) => L::Scalar(S::F64),
        _ => L::Null,
    }).collect::<Vec<_>>()))
}

fn uri_type(function: B, arguments: &[L]) -> Result<L> {
    let mut result = L::Nothing;
    for leg in arguments[0].legs() {
        result = result.join(&match leg {
            L::Null => L::Null,
            L::Scalar(S::Uri) => L::Scalar(if function == B::UriPort { S::I32 } else { S::Utf8 }).maybe(),
            _ => return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", format!("{function} requires a URI"))),
        });
    }
    Ok(result)
}

fn pg_null_type(function: B, arguments: &[L]) -> Result<L> {
    let signed = |ty: &L| matches!(ty, L::Scalar(S::I8 | S::I16 | S::I32 | S::I64));
    for first in arguments[0].legs() {
        for second in arguments[1].legs() {
            if first == L::Null || second == L::Null { continue; }
            let valid = if function == B::ColDescription { (signed(&first) || first == L::Scalar(S::Oid)) && signed(&second) }
                else { signed(&first) && second == L::Scalar(S::Utf8) };
            if !valid { return Err(rtdb_value::type_edn::function_type_mismatch(function.name(), [&first, &second])); }
        }
    }
    Ok(L::Null)
}

fn period_type(_: B, arguments: &[L]) -> Result<L> {
    let date_time = |ty: &L| matches!(ty, L::Scalar(S::DateDay | S::DateMilli | S::Timestamp { .. }));
    let type_name = |ty: &L| match ty {
        L::Null => "null".into(),
        L::Scalar(S::DateDay | S::DateMilli) => "date".into(),
        L::Scalar(S::Timestamp { timezone: Some(_), .. }) => "timestamp-tz".into(),
        L::Scalar(S::Timestamp { timezone: None, .. }) => "timestamp-local".into(),
        L::Scalar(scalar) => format!("{scalar:?}").to_lowercase(),
        other => format!("{other:?}").to_lowercase(),
    };
    for from in arguments[0].legs() {
        for to in arguments[1].legs() {
            let applicable = if from == L::Null {
                matches!(to, L::Null | L::Scalar(S::Timestamp { timezone: Some(_), .. }))
            } else {
                date_time(&from) && (to == L::Null || date_time(&to))
            };
            if !applicable {
                return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", format!("period not applicable to types {} and {}", type_name(&from), type_name(&to))));
            }
        }
    }
    Ok(L::List { kind: ListKind::TimestampTzRange, element: Box::new(instant_type()) })
}

fn format_type(_: B, arguments: &[L]) -> Result<L> {
    for (index, ty) in arguments.iter().enumerate() {
        if ty.legs().iter().any(|leg| !matches!(leg, L::Null | L::Scalar(S::I8 | S::I16 | S::I32 | S::I64)) && !(index == 0 && *leg == L::Scalar(S::Oid))) {
            return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "format_type requires an integer or OID and an integer modifier"));
        }
    }
    let ty = L::Scalar(S::Utf8);
    Ok(if arguments[0] == L::Null { L::Null } else if arguments[0].nullable() { ty.maybe() } else { ty })
}

fn lower_upper(function: B, arguments: &[L]) -> Result<L> {
    let mut outputs = Vec::new();
    for leg in arguments[0].legs() {
        outputs.push(match leg {
            L::List { kind: rtdb_value::logical::ListKind::TimestampTzRange, .. } => {
                let instant = instant_type();
                if function == B::Upper { instant.maybe() } else { instant }
            }
            L::Null => L::Null,
            L::Scalar(S::Utf8) => L::Scalar(S::Utf8),
            other => return Err(rtdb_value::type_edn::function_type_mismatch(function.name(), [&other])),
        });
    }
    Ok(strict(L::join_all(&outputs), arguments))
}

fn patch_type(arguments: &[L]) -> Result<L> {
    let mut results = Vec::new();
    for left in arguments[0].legs() {
        for right in arguments[1].legs() {
            let L::Struct(right) = right else {
                return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "_patch requires a struct on the right"));
            };
            let mut fields = match &left {
                L::Null => StructFields::new(),
                L::Struct(fields) => fields.clone(),
                _ => return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "_patch requires a struct or null on the left")),
            };
            for (name, right_type) in right {
                let field_type = if right_type.nullable() {
                    let mut legs = right_type.legs();
                    legs.remove(&L::Null);
                    legs.extend(fields.get(&name).unwrap_or(&L::Null).legs());
                    L::from_legs(legs)
                } else { right_type };
                fields.insert(name, field_type);
            }
            results.push(L::Struct(fields));
        }
    }
    Ok(L::join_all(&results))
}

fn round_type(source: &L, scale: Option<i32>, explicit: bool) -> Result<L> {
    if explicit && source.legs().iter().any(|leg| matches!(leg, L::Scalar(S::I8 | S::I16))) {
        return Err(Anomaly::unsupported("xtdb.expression/unsupported-round-type", "ROUND with a scale requires i32 or i64 integer input"));
    }
    let result = source.legs().into_iter().map(|leg| match leg {
        L::Scalar(S::Decimal { precision, bit_width, .. }) => L::Scalar(S::Decimal { precision, scale: scale.unwrap_or(0), bit_width }),
        L::Scalar(ty @ (S::I8 | S::I16 | S::I32 | S::I64)) => {
            if explicit { L::Scalar(S::Decimal { precision: if ty == S::I64 { 19 } else { 10 }, scale: scale.unwrap_or(0), bit_width: 128 }) } else { L::Scalar(ty) }
        }
        L::Null | L::Nothing => leg,
        _ => L::Scalar(S::F64),
    }).collect::<Vec<_>>();
    Ok(L::join_all(&result))
}

fn non_literal_round_scale(input: &str) -> Anomaly {
    Anomaly::unsupported("xtdb.expression/non-literal-scale", format!("ROUND({input}, INTEGER) with non-constant scale is not supported. Use ROUND(val::DOUBLE, scale) for dynamic scales."))
}
