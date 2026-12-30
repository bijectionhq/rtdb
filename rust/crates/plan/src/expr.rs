use crate::expr_step::{self, NullabilityOutcome, SeriesIndexRewrite, VisitStackPop, VisitStackPush};
use rtdb_lang::{ComputeDispatch, FunctionCatalog, Resolved, ScalarId, Selected};
use {
    rtdb_scalar::arithmetic::Arithmetic,
    rtdb_value::{error::{Anomaly, Result}, errors::OVERFLOW_ERROR},
    rtdb_scalar::truth::Relation,
    rtdb_storage_encoding::{order::PredicateOrder, ordered::OrderedSet, logical::{ListKind, LogicalType, ScalarType, TimeUnit}, value::Value},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ColumnId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceSpan { pub start: usize, pub end: usize }

pub use crate::binary_op::BinaryOp;

impl BinaryOp {
    /// The comparison that the operator is, or `None` for any other operator.
    pub fn relation(self) -> Option<Relation> {
        Some(match self {
            Self::Eq => Relation::Eq,
            Self::NotEq => Relation::NotEq,
            Self::Lt => Relation::Lt,
            Self::LtEq => Relation::LtEq,
            Self::Gt => Relation::Gt,
            Self::GtEq => Relation::GtEq,
            _ => return None,
        })
    }
}

impl From<Relation> for BinaryOp {
    fn from(relation: Relation) -> Self {
        match relation {
            Relation::Eq => Self::Eq,
            Relation::NotEq => Self::NotEq,
            Relation::Lt => Self::Lt,
            Relation::LtEq => Self::LtEq,
            Relation::Gt => Self::Gt,
            Relation::GtEq => Self::GtEq,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnaryOp { Negate, Not, BitNot, IsNull, IsNotNull, IsTrue, IsFalse, IsUnknown }

/// Index origin for list access. SQL array subscripts start at one;
/// JSON array operators and NTH start at zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubscriptBase { Zero, One }

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Expr {
    Literal(Value),
    Column { id: ColumnId, data_type: LogicalType },
    Parameter { index: usize, data_type: LogicalType },
    Correlated { depth: usize, id: ColumnId, data_type: LogicalType },
    Unary { op: UnaryOp, expr: Box<Expr> },
    Binary { op: BinaryOp, left: Box<Expr>, right: Box<Expr> },
    Call { dispatch: ComputeDispatch, args: Vec<Expr>, return_type: LogicalType },
    Cast { expr: Box<Expr>, plan: Box<rtdb_lang::CastPlan> },
    Case { branches: Vec<(Expr, Expr)>, otherwise: Box<Expr> },
    /// Evaluates the operand once before testing ordered equality alternatives, including a null operand.
    SimpleCase { operand: Box<Expr>, branches: Vec<(Expr, Expr)>, otherwise: Box<Expr> },
    /// Binds a complex operand once before short-circuiting the ordered bound checks.
    Between { operand: Box<Expr>,low: Box<Expr>,high: Box<Expr>,symmetric: bool, order: PredicateOrder },
    Coalesce(Vec<Expr>),
    Field { expr: Box<Expr>, name: String, data_type: LogicalType },
    Subscript { expr: Box<Expr>, index: Box<Expr>, base: SubscriptBase },
    List(Vec<Expr>),
    Struct(Vec<(String, Expr)>),
    /// Packs selected input columns without evaluating or rewriting their cells.
    /// Column IDs must exist in the input, and field names must be unique within the record.
    RowCopy(Vec<crate::Field>),
    In { expr: Box<Expr>, values: Vec<Expr>, negated: bool },
    Like { expr: Box<Expr>, pattern: Box<Expr>, escape: Option<char>, case_insensitive: bool, negated: bool },
    /// Keeps the source duration's signed-second range until a consumer demands an Arrow value.
    DurationLiteral(rtdb_storage_encoding::temporal_text::DurationLiteral),
}

impl Expr {
    fn eq_leaf(&self, other: &Self) -> Option<bool> {
        Some(match (self, other) {
            (Self::Literal(a), Self::Literal(b)) => a.is_same(b),
            (Self::Column { id: a, data_type: ta }, Self::Column { id: b, data_type: tb }) => (a, ta) == (b, tb),
            (Self::Parameter { index: a, data_type: ta }, Self::Parameter { index: b, data_type: tb }) => (a, ta) == (b, tb),
            (Self::Correlated { depth: da, id: a, data_type: ta }, Self::Correlated { depth: db, id: b, data_type: tb }) => (da, a, ta) == (db, b, tb),
            _ => return None,
        })
    }

    fn eq_op(&self, other: &Self) -> Option<bool> {
        Some(match (self, other) {
            (Self::Unary { op: a, expr: ea }, Self::Unary { op: b, expr: eb }) => (a, ea) == (b, eb),
            (Self::Binary { op: a, left: la, right: ra }, Self::Binary { op: b, left: lb, right: rb }) => (a, la, ra) == (b, lb, rb),
            (Self::Call { dispatch: a, args: aa, return_type: ta }, Self::Call { dispatch: b, args: ab, return_type: tb }) => (a, aa, ta) == (b, ab, tb),
            (Self::Cast { expr: a, plan: pa }, Self::Cast { expr: b, plan: pb }) => (a, pa) == (b, pb),
            _ => return None,
        })
    }

    fn eq_control(&self, other: &Self) -> Option<bool> {
        Some(match (self, other) {
            (Self::Case { branches: a, otherwise: oa }, Self::Case { branches: b, otherwise: ob }) => (a, oa) == (b, ob),
            (Self::SimpleCase { operand: xa, branches: a, otherwise: oa }, Self::SimpleCase { operand: xb, branches: b, otherwise: ob }) => (xa, a, oa) == (xb, b, ob),
            (Self::Between { operand: xa, low: la, high: ha, symmetric: sa, order: oa },
                Self::Between { operand: xb, low: lb, high: hb, symmetric: sb, order: ob }) => (xa, la, ha, sa, oa) == (xb, lb, hb, sb, ob),
            (Self::Coalesce(a), Self::Coalesce(b)) | (Self::List(a), Self::List(b)) => a == b,
            _ => return None,
        })
    }

    fn eq_composite_head(&self, other: &Self) -> Option<bool> {
        Some(match (self, other) {
            (Self::Field { expr: a, name: na, data_type: ta }, Self::Field { expr: b, name: nb, data_type: tb }) => (a, na, ta) == (b, nb, tb),
            (Self::Subscript { expr: a, index: ia, base: ba }, Self::Subscript { expr: b, index: ib, base: bb }) => (a, ia, ba) == (b, ib, bb),
            (Self::Struct(a), Self::Struct(b)) => a == b,
            (Self::RowCopy(a), Self::RowCopy(b)) => a == b,
            _ => return None,
        })
    }

    fn eq_composite(&self, other: &Self) -> bool {
        if let Some(equal) = self.eq_composite_head(other) { return equal; }
        match (self, other) {
            (Self::In { expr: a, values: va, negated: na }, Self::In { expr: b, values: vb, negated: nb }) => (a, va, na) == (b, vb, nb),
            (Self::Like { expr: a, pattern: pa, escape: ea, case_insensitive: ca, negated: na },
                Self::Like { expr: b, pattern: pb, escape: eb, case_insensitive: cb, negated: nb }) => (a, pa, ea, ca, na) == (b, pb, eb, cb, nb),
            (Self::DurationLiteral(a), Self::DurationLiteral(b)) => a == b,
            _ => false,
        }
    }
}

/// The one identity of expressions: the same operators over the same columns and parameters, with constants that nothing
/// tells apart ([`Value::is_same`]). Two equal expressions have the same value for every row, so a rule or the binder may put
/// one in the place of the other, and an expression equals its copy. The value of an equal one need not be the equal value:
/// `x * 0.0` and `x * -0.0` are two expressions.
impl PartialEq for Expr {
    fn eq(&self, other: &Self) -> bool {
        self.eq_leaf(other).or_else(|| self.eq_op(other)).or_else(|| self.eq_control(other)).unwrap_or_else(|| self.eq_composite(other))
    }
}

impl Eq for Expr {}

impl Expr {
    /// Builds a compute-only [`Expr::Call`] via the shared built-in [`FunctionCatalog`].
    /// Effect callables are refused here and must be hoisted into `RelationNode::Effect` (Pass I M12a).
    pub fn call(id: ScalarId, args: Vec<Expr>) -> Result<Self> {
        Self::call_with_catalog(FunctionCatalog::shared_builtins(), id, args)
    }

    fn series_arg_flags(arg: Option<&Expr>) -> (bool, bool) {
        match arg {
            Some(Self::Call { dispatch, return_type, .. }) if dispatch.scalar_id() == ScalarId::GenerateSeries => (
                return_type.legs().iter().all(|leg| match leg {
                    LogicalType::Null => true,
                    LogicalType::List { element, .. } => **element == LogicalType::Scalar(ScalarType::I64),
                    _ => false,
                }),
                *return_type == LogicalType::Nothing,
            ),
            _ => (false, true),
        }
    }

    fn normalize_series_call(id: &mut ScalarId, args: &mut Vec<Expr>) {
        let (is_i64_series, is_nothing_type) = Self::series_arg_flags(args.first());
        let rewrite = expr_step::series_index_rewrite(
            *id == ScalarId::Cardinality, *id == ScalarId::Nth, args.len(), is_i64_series, is_nothing_type,
        );
        if !matches!(rewrite, SeriesIndexRewrite::None)
            && let Some(Self::Call { args: series, .. }) = args.first_mut()
        {
            let mut series = std::mem::take(series);
            series.extend(args.drain(1..));
            *args = series;
            *id = match rewrite {
                SeriesIndexRewrite::Cardinality => ScalarId::IntegerSeriesCardinality,
                SeriesIndexRewrite::Nth | SeriesIndexRewrite::None => ScalarId::IntegerSeriesNth,
            };
        }
    }

    fn parse_clock_precision_unit(args: &[Expr]) -> Result<TimeUnit> {
        let [Self::Literal(precision)] = args else {
            return Err(Anomaly::from_code(crate::errors::TYPE_ERROR, "Clock precision requires an integer literal"));
        };
        let precision = rtdb_storage_encoding::numeric::integer(precision)
            .and_then(|value| i64::try_from(value).ok())
            .ok_or_else(|| Anomaly::from_code(crate::errors::TYPE_ERROR, "Clock precision requires an integer literal"))?;
        Ok(rtdb_lang::clock_unit(rtdb_lang::fractional_precision(precision, false)?))
    }

    fn clock_call_return_type(id: ScalarId, args: &[Expr], result_type: LogicalType) -> Result<LogicalType> {
        if !matches!(id, ScalarId::CurrentTimestamp | ScalarId::LocalTimestamp | ScalarId::CurrentTime | ScalarId::LocalTime) || args.is_empty() {
            return Ok(result_type);
        }
        let unit = Self::parse_clock_precision_unit(args)?;
        Ok(LogicalType::Scalar(match id {
            ScalarId::CurrentTimestamp => ScalarType::Timestamp { unit, timezone: Some("UTC".into()) },
            ScalarId::LocalTimestamp => ScalarType::Timestamp { unit, timezone: None },
            _ => ScalarType::Time { unit, bit_width: expr_step::clock_time_bit_width(matches!(unit, TimeUnit::Second | TimeUnit::Millisecond)) },
        }))
    }

    fn finish_extract_call(dispatch: ComputeDispatch, args: Vec<Expr>, arg_types: &[LogicalType], return_type: LogicalType) -> Result<Self> {
        let ([Self::Literal(Value::Utf8(field)), _], [_, source]) = (args.as_slice(), arg_types) else {
            return Err(Anomaly::from_code(crate::errors::TYPE_ERROR, "EXTRACT requires a field name literal"));
        };
        if field != &field.to_ascii_uppercase() {
            return Err(Anomaly::from_code(rtdb_lang::errors::INVALID_FIELD, "EXTRACT field names must be uppercase"));
        }
        let is_epoch = field == "EPOCH";
        let has_date_leg = source.legs().iter().any(|ty| matches!(ty, LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli)));
        if expr_step::extract_epoch_on_date_refused(is_epoch, has_date_leg) {
            return Err(Anomaly::from_code(rtdb_lang::errors::INVALID_FIELD, format!("EXTRACT {field} is unsupported for {source:?}")));
        }
        let is_nanosecond = matches!(field.as_str(), "NANOSECOND" | "NANOSECONDS");
        let call = Self::Call { dispatch, args, return_type };
        if expr_step::extract_casts_to_i32(is_epoch, is_nanosecond) {
            Self::cast(call, rtdb_lang::CastTarget::fixed(LogicalType::Scalar(ScalarType::I32)))
        } else {
            Ok(call)
        }
    }

    fn normalize_call_args(id: &mut ScalarId, args: &mut Vec<Expr>) -> Result<()> {
        let any_null = args.iter().any(|arg| matches!(arg, Self::Literal(Value::Null | Value::Undefined)));
        if expr_step::like_regex_needs_empty_flags(*id == ScalarId::LikeRegex, args.len(), any_null) {
            args.push(Self::Literal(Value::Utf8(String::new())));
        }
        Self::normalize_series_call(id, args);
        if matches!(*id, ScalarId::BitShiftLeft | ScalarId::BitShiftRight) && let [operand, _] = args.as_mut_slice() {
            *operand = shifted_operand(std::mem::replace(operand, Self::Literal(Value::Null)))?;
        }
        Ok(())
    }

    fn finish_compute_call(id: ScalarId, dispatch: ComputeDispatch, mut args: Vec<Expr>, arg_types: &[LogicalType], result_type: LogicalType) -> Result<Self> {
        if matches!(id, ScalarId::Round | ScalarId::SqlRound) && result_type != LogicalType::Null
            && let Some(source) = arg_types.first()
            && let Some(target) = Self::decimal_round_target(&args, source)?
        {
            return Self::cast(args.remove(0), target);
        }
        let return_type = Self::clock_call_return_type(id, &args, result_type)?;
        if id == ScalarId::Extract {
            return Self::finish_extract_call(dispatch, args, arg_types, return_type);
        }
        Ok(Self::Call { dispatch, args, return_type })
    }

    /// Builds a compute-only [`Expr::Call`] via an explicit [`FunctionCatalog`].
    pub fn call_with_catalog(catalog: &FunctionCatalog, mut id: ScalarId, mut args: Vec<Expr>) -> Result<Self> {
        Self::normalize_call_args(&mut id, &mut args)?;
        let arg_types: Vec<LogicalType> = args.iter().map(Self::data_type).collect();
        let Selected::Compute { dispatch, result_type } = catalog.select_scalar(id, &arg_types)? else {
            return Err(Anomaly::from_code(crate::errors::EFFECT_IN_EXPRESSION, format!("Effect callable '{}' cannot appear inside a scalar expression", id.canonical_name())));
        };
        Self::finish_compute_call(id, dispatch, args, &arg_types, result_type)
    }

    fn exact_round_leg_shape(leg: &LogicalType) -> Option<(bool, (i32, i32, u16))> {
        match leg {
            LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }) => Some((true, (*precision, *scale, *bit_width))),
            LogicalType::Scalar(ScalarType::I8) => expr_step::exact_integer_decimal_precision(8, true).map(|p| (false, (p, 0, 128))),
            LogicalType::Scalar(ScalarType::U8) => expr_step::exact_integer_decimal_precision(8, false).map(|p| (false, (p, 0, 128))),
            LogicalType::Scalar(ScalarType::I16) => expr_step::exact_integer_decimal_precision(16, true).map(|p| (false, (p, 0, 128))),
            LogicalType::Scalar(ScalarType::U16) => expr_step::exact_integer_decimal_precision(16, false).map(|p| (false, (p, 0, 128))),
            LogicalType::Scalar(ScalarType::I32) => expr_step::exact_integer_decimal_precision(32, true).map(|p| (false, (p, 0, 128))),
            other => Self::exact_round_wide_int_shape(other),
        }
    }

    fn exact_round_wide_int_shape(leg: &LogicalType) -> Option<(bool, (i32, i32, u16))> {
        match leg {
            LogicalType::Scalar(ScalarType::U32) => expr_step::exact_integer_decimal_precision(32, false).map(|p| (false, (p, 0, 128))),
            LogicalType::Scalar(ScalarType::I64) => expr_step::exact_integer_decimal_precision(64, true).map(|p| (false, (p, 0, 128))),
            LogicalType::Scalar(ScalarType::U64) => expr_step::exact_integer_decimal_precision(64, false).map(|p| (false, (p, 0, 128))),
            _ => None,
        }
    }

    fn decimal_round_scale(args: &[Self]) -> Result<i32> {
        let scale = match args {
            [_] => Some(0),
            [_, Self::Literal(scale)] => rtdb_storage_encoding::numeric::integer(scale),
            _ => None,
        };
        let scale = scale.ok_or_else(|| Anomaly::from_code(crate::errors::TYPE_ERROR,
            "ROUND of an exact number requires an integer literal scale"))?;
        i32::try_from(scale).map_err(|_| Anomaly::from_code(OVERFLOW_ERROR, "ROUND scale exceeds signed 32 bits"))
    }

    /// The decimal that a ROUND of exact numbers gives, as long as the longest of its types (`rounded_shape`). None where the catalogue names the type: for one decimal without a
    /// scale, and where the source can hold a DOUBLE.
    fn decimal_round_target(args: &[Self], source: &LogicalType) -> Result<Option<rtdb_lang::CastTarget>> {
        let mut shapes = Vec::new();
        let mut decimals = 0;
        for leg in source.legs().into_iter().filter(|leg| *leg != LogicalType::Null) {
            let Some((is_dec, shape)) = Self::exact_round_leg_shape(&leg) else { return Ok(None); };
            if is_dec { decimals += 1; }
            shapes.push(shape);
        }
        if !expr_step::decimal_round_needs_target(shapes.len(), args.len(), decimals) { return Ok(None); }
        let scale = Self::decimal_round_scale(args)?;
        let (mut precision, mut bit_width) = (0, 0);
        for (digits, from, width) in shapes {
            let shape = rtdb_scalar::decimal_shape::rounded_shape(digits, from, width, scale).ok_or_else(|| {
                Anomaly::from_code(rtdb_lang::errors::UNSUPPORTED_PRECISION,
                    format!("ROUND of a DECIMAL({digits}, {from}) to {scale} places needs more than 76 digits"))
            })?;
            (precision, bit_width) = (precision.max(shape.precision), bit_width.max(shape.bit_width));
        }
        Ok(Some(rtdb_lang::CastTarget::Decimal { precision, scale, bit_width }))
    }

    /// Resolves a canonical scalar name in the shared built-in catalog and builds a compute-only [`Expr::Call`].
    pub fn call_named(name: &str, args: Vec<Expr>) -> Result<Self> {
        let catalog = FunctionCatalog::shared_builtins();
        let lower = name.to_ascii_lowercase().replace('-', "_");
        let Some(Resolved::Scalar(id)) = catalog.resolve(&lower) else {
            return Err(Anomaly::from_code(rtdb_lang::errors::UNKNOWN_FUNCTION, format!("Unknown function: {name}")));
        };
        Self::call_with_catalog(catalog, id, args)
    }

    /// Constructs a validated [`Expr::Cast`] planned through [`rtdb_lang::CastPlan::plan`].
    pub fn cast(expr: Self, target: rtdb_lang::CastTarget) -> Result<Self> {
        let plan = rtdb_lang::CastPlan::plan(&expr.data_type(), &target)?;
        Ok(Self::Cast { expr: Box::new(expr), plan: Box::new(plan) })
    }

    /// Constructs an [`Expr::Cast`] deferring validation when source legs are unknown/parameters.
    pub fn cast_target(expr: Self, target: rtdb_lang::CastTarget) -> Self {
        let plan = rtdb_lang::CastPlan::deferred(&expr.data_type(), &target);
        Self::Cast { expr: Box::new(expr), plan: Box::new(plan) }
    }

    /// A cast as a statement writes it. One that the table of casts does not have is refused here, so that the binder can say
    /// where. What only a value or a parameter decides is refused when it runs.
    pub fn written_cast(expr: Self, target: rtdb_lang::CastTarget) -> Result<Self> {
        rtdb_lang::CastPlan::check_exists(&expr.data_type(), &target)?;
        Ok(Self::cast_target(expr, target))
    }

    /// Whether two evaluations can differ in one run. This is the one question that the rewrites ask: none copies, drops or
    /// merges such an expression, or moves it across a change of the rows. Each function states its volatility in its
    /// definition, which has no default, so a new one does not compile without it.
    pub fn is_volatile(&self) -> bool { self.volatility().is_volatile() }

    /// Reports the worst [`rtdb_lang::Volatility`] across this expression tree,
    /// derived solely from recorded [`ComputeDispatch`] and [`CastPlan`] metadata (Pass I §3.4, M12).
    pub fn volatility(&self) -> rtdb_lang::Volatility {
        let mut level = rtdb_lang::Volatility::Immutable;
        self.visit(&mut |expr| match expr {
            Self::Call { dispatch, .. } => level = level.combine(dispatch.volatility()),
            Self::Cast { plan, .. } => level = level.combine(plan.volatility()),
            _ => (),
        });
        level
    }
    /// A positional projection can copy this column without evaluating a scalar.
    pub fn direct_column_id(&self) -> Option<ColumnId> {
        match self {
            Self::Column { id, .. } => Some(*id),
            _ => None,
        }
    }

    pub fn column(id: ColumnId, data_type: LogicalType) -> Self { Self::Column { id, data_type } }

    /// `left op right` as a statement writes it. An operator that nothing computes for these types is refused here, so that the
    /// binder can say where, whether or not a row is NULL.
    pub fn operator(op: BinaryOp, left: Self, right: Self) -> Result<Self> {
        // A long chain of AND or OR would else compute its type once for each link.
        if is_catalogued(op) {
            check_operator(&BuiltinTypes::default(), op, &left.data_type(), &right.data_type())?;
        }
        let left = if matches!(op, BinaryOp::ShiftLeft | BinaryOp::ShiftRight) { shifted_operand(left)? } else { left };
        Ok(Self::binary(op, left, right))
    }

    /// `op expr` as a statement writes it, refused as in [`Self::operator`].
    pub fn unary_operator(op: UnaryOp, expr: Self) -> Result<Self> {
        if matches!(op, UnaryOp::Negate | UnaryOp::BitNot) { check_unary_operator(&BuiltinTypes::default(), op, &expr.data_type())?; }
        Ok(Self::unary(op, expr))
    }

    pub fn binary(op: BinaryOp, left: Self, right: Self) -> Self { Self::Binary { op, left: Box::new(left), right: Box::new(right) } }
    pub fn unary(op: UnaryOp, expr: Self) -> Self { Self::Unary { op, expr: Box::new(expr) } }

    /// Admit list access under the same argument rules as NTH.
    pub fn subscript(expr: Self, index: Self, base: SubscriptBase) -> Result<Self> {
        select_subscript(FunctionCatalog::shared_builtins(), &expr, &index)?;
        Ok(Self::Subscript { expr: Box::new(expr), index: Box::new(index), base })
    }

    /// The clauses joined by OR in their order, as a tree no deeper than it must be. `None` where there is no clause.
    pub fn any_of(clauses: Vec<Self>) -> Option<Self> {
        fn build(clauses: &mut std::vec::IntoIter<Expr>, count: usize) -> Option<Expr> {
            if count <= 1 { return clauses.next(); }
            let split = expr_step::any_of_split_left(count);
            let left = build(clauses, split)?;
            Some(Expr::binary(BinaryOp::Or, left, build(clauses, count - split)?))
        }
        let count = clauses.len();
        build(&mut clauses.into_iter(), count)
    }

    /// Lowers BETWEEN, retaining inline comparisons for literal and input references used by pruning.
    /// Complex operands are evaluated once. A bound is asked also for an operand that is NULL.
    /// It compares in the shared order; SQL names its own where two kinds of byte buffers can meet.
    pub fn between(operand: Self,low: Self,high: Self,symmetric: bool) -> Self {
        let inline = |expr: &Self| matches!(expr, Self::Literal(_) | Self::Column { .. }
            | Self::Parameter { .. } | Self::Correlated { .. });
        if !expr_step::between_inline_eligible(inline(&operand), inline(&low), inline(&high)) {
            return Self::Between { operand: Box::new(operand),low: Box::new(low),high: Box::new(high),symmetric,order: PredicateOrder::Shared };
        }
        let forward = Self::binary(BinaryOp::And,Self::binary(BinaryOp::GtEq,operand.clone(),low.clone()),Self::binary(BinaryOp::LtEq,operand.clone(),high.clone()));
        if symmetric { Self::binary(BinaryOp::Or,forward,Self::binary(BinaryOp::And,Self::binary(BinaryOp::GtEq,operand.clone(),high),Self::binary(BinaryOp::LtEq,operand,low))) }
        else { forward }
    }

    pub fn data_type(&self) -> LogicalType {
        self.data_type_with(&BuiltinTypes::default())
    }

    fn data_type_with(&self, builtins: &BuiltinTypes) -> LogicalType {
        stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || self.data_type_at(builtins))
    }

    fn unary_data_type(op: UnaryOp, expr: &Self, builtins: &BuiltinTypes) -> LogicalType {
        use UnaryOp as U;
        match op {
            U::IsNull | U::IsNotNull | U::IsTrue | U::IsFalse | U::IsUnknown => LogicalType::Scalar(ScalarType::Bool),
            U::Not => {
                let ty = expr.data_type_with(builtins);
                match expr_step::not_result_nullability(is_null_only(&ty), ty.nullable()) {
                    NullabilityOutcome::NullOnly => LogicalType::Null,
                    NullabilityOutcome::Bool { nullable } => boolean_type(nullable),
                }
            }
            U::BitNot => {
                match builtins.catalog().select_scalar(ScalarId::BitNot, &[expr.data_type_with(builtins)]) {
                    Ok(Selected::Compute { result_type, .. }) => result_type,
                    _ => LogicalType::Nothing,
                }
            }
            U::Negate => expr.data_type_with(builtins),
        }
    }

    fn distinct_from_data_type(left: &Self, right: &Self, builtins: &BuiltinTypes) -> LogicalType {
        let mut nullable = false;
        let right = right.data_type_with(builtins);
        for left in left.data_type_with(builtins).legs().into_iter().filter(|ty| *ty != LogicalType::Null) {
            for right in right.legs().into_iter().filter(|ty| *ty != LogicalType::Null) {
                nullable |= equality_nullable(&left, &right);
            }
        }
        boolean_type(nullable)
    }

    fn binary_cmp_type(left: &LogicalType, right: &LogicalType, nullable: bool) -> LogicalType {
        match expr_step::binary_comparison_result_nullability(is_null_only(left), is_null_only(right), nullable) {
            NullabilityOutcome::NullOnly => LogicalType::Null,
            NullabilityOutcome::Bool { nullable } => boolean_type(nullable),
        }
    }

    fn binary_arith_or_logic_type(op: BinaryOp, left: &Self, right: &Self, builtins: &BuiltinTypes) -> LogicalType {
        use BinaryOp as B;
        match op {
            B::And | B::Or => boolean_type(left.data_type_with(builtins).nullable() || right.data_type_with(builtins).nullable()),
            B::Concat => LogicalType::join_all(&concatenated(builtins, &left.data_type_with(builtins), &right.data_type_with(builtins)).0),
            other => {
                let (l, r) = (left.data_type_with(builtins), right.data_type_with(builtins));
                let result = arithmetic_type_with(builtins, other, &l, &r);
                if l.nullable() || r.nullable() { result.maybe() } else { result }
            }
        }
    }

    fn binary_data_type(op: BinaryOp, left: &Self, right: &Self, builtins: &BuiltinTypes) -> LogicalType {
        use BinaryOp as B;
        match op {
            B::IsDistinctFrom | B::IsNotDistinctFrom => Self::distinct_from_data_type(left, right, builtins),
            B::Eq | B::NotEq => { let (l, r) = (left.data_type_with(builtins), right.data_type_with(builtins)); Self::binary_cmp_type(&l, &r, equality_nullable(&l, &r)) }
            B::Lt | B::LtEq | B::Gt | B::GtEq => { let (l, r) = (left.data_type_with(builtins), right.data_type_with(builtins)); Self::binary_cmp_type(&l, &r, l.nullable() || r.nullable()) }
            other => Self::binary_arith_or_logic_type(other, left, right, builtins),
        }
    }

    fn composite_collection_type(&self, builtins: &BuiltinTypes) -> LogicalType {
        match self {
            Self::Coalesce(args) => rtdb_lang::types::coalesce_type(args.iter().map(|arg| arg.data_type_with(builtins))),
            Self::List(args) => LogicalType::list(LogicalType::join_all(&args.iter().map(|arg| arg.data_type_with(builtins)).collect::<Vec<_>>())),
            Self::Struct(fields) => LogicalType::Struct(fields.iter().map(|(name, expr)| (name.clone(), expr.data_type_with(builtins))).collect()),
            Self::RowCopy(fields) => LogicalType::Struct(fields.iter().map(|field| (field.name.clone(), field.data_type.clone())).collect()),
            _ => LogicalType::Nothing,
        }
    }

    fn composite_data_type(&self, builtins: &BuiltinTypes) -> LogicalType {
        match self {
            Self::In { expr, values, .. } => { let input = expr.data_type_with(builtins); boolean_type(values.iter().any(|v| equality_nullable(&input, &v.data_type_with(builtins)))) }
            Self::Like { expr, pattern, .. } => { let (l, r) = (expr.data_type_with(builtins), pattern.data_type_with(builtins)); Self::binary_cmp_type(&l, &r, l.nullable() || r.nullable()) }
            Self::Case { branches, otherwise } | Self::SimpleCase { branches, otherwise, .. } => {
                LogicalType::join_all(&branches.iter().map(|(_, v)| v.data_type_with(builtins)).chain([otherwise.data_type_with(builtins)]).collect::<Vec<_>>())
            }
            Self::Between { operand, low, high, .. } => boolean_type(operand.data_type_with(builtins).nullable() || low.data_type_with(builtins).nullable() || high.data_type_with(builtins).nullable()),
            other => other.composite_collection_type(builtins),
        }
    }

    fn leaf_data_type(&self) -> Option<LogicalType> {
        Some(match self {
            Self::Literal(value) => value.logical_type(),
            Self::DurationLiteral(duration) => LogicalType::Scalar(ScalarType::Duration(duration.unit())),
            Self::Column { data_type, .. } | Self::Parameter { data_type, .. } | Self::Correlated { data_type, .. } | Self::Field { data_type, .. } | Self::Call { return_type: data_type, .. } => data_type.clone(),
            Self::Cast { plan, .. } => plan.result_type().clone(),
            _ => return None,
        })
    }

    fn data_type_at(&self, builtins: &BuiltinTypes) -> LogicalType {
        if let Some(ty) = self.leaf_data_type() { return ty; }
        match self {
            Self::Subscript { expr, index, .. } => match select_subscript_with(builtins, expr, index) {
                Ok(Selected::Compute { result_type, .. }) => result_type,
                _ => LogicalType::Nothing,
            },
            Self::Unary { op, expr } => Self::unary_data_type(*op, expr, builtins),
            Self::Binary { op, left, right } => Self::binary_data_type(*op, left, right, builtins),
            other => other.composite_data_type(builtins),
        }
    }

    fn children_composite(&self) -> Vec<&Self> {
        match self {
            Self::SimpleCase { operand, branches, otherwise } => std::iter::once(operand.as_ref()).chain(branches.iter().flat_map(|(candidate, value)| [candidate, value])).chain([otherwise.as_ref()]).collect(),
            Self::Subscript { expr, index, .. } => vec![expr, index],
            Self::Struct(fields) => fields.iter().map(|(_, value)| value).collect(),
            Self::In { expr, values, .. } => std::iter::once(expr.as_ref()).chain(values).collect(),
            Self::Like { expr, pattern, .. } => vec![expr, pattern],
            _ => vec![],
        }
    }

    pub fn children(&self) -> Vec<&Self> {
        match self {
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::Field { expr, .. } => vec![expr],
            Self::Binary { left, right, .. } => vec![left, right],
            Self::Call { args, .. } | Self::Coalesce(args) | Self::List(args) => args.iter().collect(),
            Self::Case { branches, otherwise } => branches.iter().flat_map(|(condition, value)| [condition, value]).chain([otherwise.as_ref()]).collect(),
            Self::Between { operand, low, high, .. } => vec![operand, low, high],
            other => other.children_composite(),
        }
    }

    pub fn referenced_columns(&self) -> BTreeSet<ColumnId> {
        let mut columns = BTreeSet::new();
        self.visit(&mut |expr| { match expr {
            Self::Column { id, .. } => { columns.insert(*id); }
            Self::RowCopy(fields) => columns.extend(fields.iter().map(|field| field.id)),
            _ => {}
        } });
        columns
    }

    fn for_each_branch_child_rev<'a>(&'a self, f: &mut impl FnMut(&'a Self)) {
        match self {
            Self::Case { branches, otherwise } => {
                f(otherwise);
                for (condition, value) in branches.iter().rev() { f(value); f(condition); }
            }
            Self::Between { operand, low, high, .. } => { f(high); f(low); f(operand); }
            Self::SimpleCase { operand, branches, otherwise } => {
                f(otherwise);
                for (candidate, value) in branches.iter().rev() { f(value); f(candidate); }
                f(operand);
            }
            _ => self.for_each_composite_child_rev(f),
        }
    }

    fn for_each_composite_child_rev<'a>(&'a self, f: &mut impl FnMut(&'a Self)) {
        match self {
            Self::Subscript { expr, index, .. } => { f(index); f(expr); }
            Self::Struct(fields) => { for (_, value) in fields.iter().rev() { f(value); } }
            Self::In { expr, values, .. } => { for value in values.iter().rev() { f(value); } f(expr); }
            Self::Like { expr, pattern, .. } => { f(pattern); f(expr); }
            _ => {}
        }
    }

    fn for_each_child_rev<'a>(&'a self, f: &mut impl FnMut(&'a Self)) {
        match self {
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::Field { expr, .. } => f(expr),
            Self::Binary { left, right, .. } => { f(right); f(left); }
            Self::Call { args, .. } | Self::Coalesce(args) | Self::List(args) => { for arg in args.iter().rev() { f(arg); } }
            _ => self.for_each_branch_child_rev(f),
        }
    }

    /// Visits this expression and its subexpressions in pre-order, without recursing on the stack.
    #[allow(clippy::indexing_slicing, reason = "`len` counts the filled slots and never passes `INLINE`. This runs for every node of an expression.")]
    pub fn visit(&self, f: &mut impl FnMut(&Self)) {
        const INLINE: usize = 16;
        let mut stack: [Option<&Self>; INLINE] = [None; INLINE];
        let mut len = 1usize;
        stack[0] = Some(self);
        let mut spill: Vec<&Self> = Vec::new();
        while let Some(expression) = match expr_step::visit_pop_action(spill.is_empty(), len) {
            VisitStackPop::FromSpill => spill.pop(),
            VisitStackPop::FromInline { next_len } => {
                len = next_len;
                stack[len].take()
            }
            VisitStackPop::Done => None,
        } {
            f(expression);
            expression.for_each_child_rev(&mut |child| {
                match expr_step::visit_push_action(spill.is_empty(), len, INLINE) {
                    VisitStackPush::Inline { next_len } => {
                        stack[len] = Some(child);
                        len = next_len;
                    }
                    VisitStackPush::Spill => spill.push(child),
                }
            });
        }
    }

    fn rewrite_branch(&mut self, rewrite: &mut impl FnMut(&mut Self)) {
        match self {
            Self::Case { branches, otherwise } => {
                for (condition, value) in branches { condition.rewrite(rewrite); value.rewrite(rewrite); }
                otherwise.rewrite(rewrite);
            }
            Self::SimpleCase { operand, branches, otherwise } => {
                operand.rewrite(rewrite);
                for (candidate, value) in branches { candidate.rewrite(rewrite); value.rewrite(rewrite); }
                otherwise.rewrite(rewrite);
            }
            Self::Between { operand, low, high, .. } => {
                operand.rewrite(rewrite); low.rewrite(rewrite); high.rewrite(rewrite);
            }
            _ => self.rewrite_composite(rewrite),
        }
    }

    fn rewrite_composite(&mut self, rewrite: &mut impl FnMut(&mut Self)) {
        match self {
            Self::Subscript { expr, index, .. } => { expr.rewrite(rewrite); index.rewrite(rewrite); }
            Self::Struct(fields) => { for (_, value) in fields { value.rewrite(rewrite); } }
            Self::In { expr, values, .. } => { expr.rewrite(rewrite); for value in values { value.rewrite(rewrite); } }
            Self::Like { expr, pattern, .. } => { expr.rewrite(rewrite); pattern.rewrite(rewrite); }
            _ => {}
        }
    }

    /// Visits original subexpressions before applying each rewrite.
    /// A replacement expression is not traversed during the same pass.
    pub fn rewrite(&mut self, rewrite: &mut impl FnMut(&mut Self)) {
        match self {
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::Field { expr, .. } => expr.rewrite(rewrite),
            Self::Binary { left, right, .. } => { left.rewrite(rewrite); right.rewrite(rewrite); }
            Self::Call { args, .. } | Self::Coalesce(args) | Self::List(args) => { for arg in args { arg.rewrite(rewrite); } }
            _ => self.rewrite_branch(rewrite),
        }
        rewrite(self);
    }

    pub fn parameter_count(&self) -> usize {
        let mut count = 0;
        self.visit(&mut |expr| { if let Self::Parameter { index, .. } = expr { count = expr_step::parameter_count_after(count, *index); } });
        count
    }

    pub fn validate_columns(&self, columns: &BTreeSet<ColumnId>) -> Result<()> {
        self.validate_columns_with(|id| columns.contains(&id))
    }

    fn find_missing_column(&self, contains: &impl Fn(ColumnId) -> bool) -> Option<ColumnId> {
        let mut missing = None;
        self.visit(&mut |expr| {
            if missing.is_some() { return; }
            match expr {
                Self::Column { id, .. } if !contains(*id) => { missing = Some(*id); }
                Self::RowCopy(fields) => {
                    if let Some(field) = fields.iter().find(|field| !contains(field.id)) { missing = Some(field.id); }
                }
                _ => {}
            }
        });
        missing
    }

    fn validate_binary_node(op: BinaryOp, left: &Self, right: &Self, builtins: &BuiltinTypes) -> Result<()> {
        let is_order = matches!(op, BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq);
        if !is_order && !is_catalogued(op) { return Ok(()); }
        let (left, right) = (left.data_type_with(builtins), right.data_type_with(builtins));
        if is_order { rtdb_lang::validate_predicate_comparison_types(&left, &right)?; }
        check_operator(builtins, op, &left, &right)
    }

    fn validate_row_copy_names(fields: &[crate::Field]) -> Result<()> {
        let mut names = BTreeSet::new();
        if fields.iter().any(|field| !names.insert(&field.name)) {
            return Err(Anomaly::from_code(crate::errors::DUPLICATE_RECORD_FIELD, "Raw record fields must have unique names"));
        }
        Ok(())
    }

    fn validate_node_semantics(expr: &Self, builtins: &BuiltinTypes) -> Result<()> {
        match expr {
            Self::RowCopy(fields) => Self::validate_row_copy_names(fields),
            Self::Binary { op, left, right } => Self::validate_binary_node(*op, left, right, builtins),
            Self::Between { operand, low, high, .. } => {
                rtdb_lang::validate_predicate_comparison_types(&operand.data_type_with(builtins), &low.data_type_with(builtins))?;
                rtdb_lang::validate_predicate_comparison_types(&operand.data_type_with(builtins), &high.data_type_with(builtins))
            }
            Self::Unary { op: op @ (UnaryOp::BitNot | UnaryOp::Negate), expr } => check_unary_operator(builtins, *op, &expr.data_type_with(builtins)),
            Self::Like { expr, pattern, case_insensitive, .. } => {
                let id = if *case_insensitive { ScalarId::Ilike } else { ScalarId::Like };
                builtins.catalog().select_scalar(id, &[expr.data_type_with(builtins), pattern.data_type_with(builtins)]).map(drop)
            }
            Self::Subscript { expr, index, .. } => select_subscript_with(builtins, expr, index).map(drop),
            _ => Ok(()),
        }
    }

    pub fn validate_columns_with(&self, contains: impl Fn(ColumnId) -> bool) -> Result<()> {
        let builtins = &BuiltinTypes::default();
        validate_equality_expression_with(self, builtins)?;
        if let Some(missing) = self.find_missing_column(&contains) {
            return Err(Anomaly::from_code(crate::errors::UNBOUND_COLUMN, format!("Column {} is outside the input schema", missing.0)));
        }
        let mut failure = None;
        self.visit(&mut |expr| {
            if let Err(error) = Self::validate_node_semantics(expr, builtins) {
                failure = Some(error);
            }
        });
        failure.map_or(Ok(()), Err)
    }
}

#[derive(Default)]
struct BuiltinTypes {
    catalog: std::cell::OnceCell<&'static FunctionCatalog>,
}

impl BuiltinTypes {
    fn catalog(&self) -> &FunctionCatalog { self.catalog.get_or_init(FunctionCatalog::shared_builtins) }
}

fn select_subscript(catalog: &FunctionCatalog, source: &Expr, index: &Expr) -> Result<Selected> {
    let builtins = &BuiltinTypes::default();
    catalog.select_scalar(ScalarId::Nth, &[source.data_type_with(builtins), index.data_type_with(builtins)])
}

fn select_subscript_with(builtins: &BuiltinTypes, source: &Expr, index: &Expr) -> Result<Selected> {
    builtins.catalog().select_scalar(ScalarId::Nth, &[source.data_type_with(builtins), index.data_type_with(builtins)])
}

/// Validates equality operand types across every equality operator in `expr`.
pub fn validate_equality_expression(expr: &Expr) -> Result<()> {
    validate_equality_expression_with(expr, &BuiltinTypes::default())
}

fn validate_equality_list(base: &LogicalType, items: &[Expr], builtins: &BuiltinTypes) -> Result<()> {
    for item in items { rtdb_lang::validate_equality_types(base, &item.data_type_with(builtins))?; }
    Ok(())
}

fn validate_equality_call(dispatch: &ComputeDispatch, args: &[Expr], builtins: &BuiltinTypes) -> Result<()> {
    if matches!(dispatch.scalar_id(), ScalarId::NullEq | ScalarId::DistinctFrom | ScalarId::Nullif)
        && let [left, right] = args
    {
        rtdb_lang::validate_equality_types(&left.data_type_with(builtins), &right.data_type_with(builtins))?;
    }
    Ok(())
}

fn validate_equality_node(node: &Expr, builtins: &BuiltinTypes) -> Result<()> {
    match node {
        Expr::Binary { op: BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom, left, right } => {
            rtdb_lang::validate_equality_types(&left.data_type_with(builtins), &right.data_type_with(builtins))
        }
        Expr::SimpleCase { operand, branches, .. } => {
            let op_ty = operand.data_type_with(builtins);
            for (cand, _) in branches { rtdb_lang::validate_equality_types(&op_ty, &cand.data_type_with(builtins))?; }
            Ok(())
        }
        Expr::In { expr, values, .. } => validate_equality_list(&expr.data_type_with(builtins), values, builtins),
        Expr::Call { dispatch, args, .. } => validate_equality_call(dispatch, args, builtins),
        _ => Ok(()),
    }
}

fn validate_equality_expression_with(expr: &Expr, builtins: &BuiltinTypes) -> Result<()> {
    let mut failure = None;
    expr.visit(&mut |node| {
        if failure.is_none() && let Err(e) = validate_equality_node(node, builtins) {
            failure = Some(e);
        }
    });
    failure.map_or(Ok(()), Err)
}

/// Extracts the analyzer named by a search function call, defaulting to [`rtdb_text::Analyzer::Simple`].
pub fn call_analyzer(id: ScalarId, args: &[Expr]) -> Result<rtdb_text::Analyzer> {
    match rtdb_lang::analyzer_index(id, args.len()).map(|index| args.get(index)) {
        None => Ok(rtdb_text::Analyzer::Simple),
        Some(Some(Expr::Literal(Value::Utf8(analyzer)))) => rtdb_text::Analyzer::require(analyzer),
        Some(_) => Err(Anomaly::from_code(crate::errors::TYPE_ERROR, format!("The analyzer argument to `{}` must be a string literal", id.canonical_name()))),
    }
}

/// Wraps a `CURRENT_TIMESTAMP` expression in a zone cast when a timezone is bound.
pub fn bind_clock_timezone(expr: Expr, timezone: Option<&str>) -> Result<Expr> {
    let Expr::Call { dispatch, return_type, .. } = &expr else { return Ok(expr); };
    if dispatch.scalar_id() != ScalarId::CurrentTimestamp { return Ok(expr); }
    let LogicalType::Scalar(ScalarType::Timestamp { unit, .. }) = return_type else { return Ok(expr); };
    let zone = match timezone {
        Some(zone) => {
            rtdb_storage_encoding::zone::ZoneId::parse(zone)?;
            rtdb_lang::CastTimezone::Explicit(zone.into())
        }
        None => rtdb_lang::CastTimezone::Session,
    };
    let target = rtdb_lang::CastTarget::Timestamp { unit: *unit, timezone: zone, precision: None };
    Ok(Expr::cast_target(expr, target))
}

fn bitwise_scalar_id(op: BinaryOp) -> Option<ScalarId> {
    match op {
        BinaryOp::BitAnd => Some(ScalarId::BitAnd),
        BinaryOp::BitOr => Some(ScalarId::BitOr),
        BinaryOp::BitXor => Some(ScalarId::BitXor),
        BinaryOp::ShiftLeft => Some(ScalarId::BitShiftLeft),
        BinaryOp::ShiftRight => Some(ScalarId::BitShiftRight),
        _ => None,
    }
}

/// Returns a struct field's type, or Null for absent or unsupported fields.
/// Field spelling is used directly; callers perform their frontend's name normalization first.
pub fn field_type(source: &LogicalType, name: &str) -> LogicalType {
    LogicalType::join_all(&source.legs().into_iter().map(|ty| match ty {
        LogicalType::Struct(fields) => fields.get(name).cloned().unwrap_or(LogicalType::Null),
        _ => LogicalType::Null,
    }).collect::<Vec<_>>())
}

pub(crate) fn is_null_only(ty: &LogicalType) -> bool {
    ty.is_only_null()
}

pub(crate) fn decimal_scale_error() -> Anomaly { Anomaly::from_code(OVERFLOW_ERROR, "Decimal scale exceeds signed 32 bits") }

fn boolean_type(nullable: bool) -> LogicalType {
    let ty = LogicalType::Scalar(ScalarType::Bool);
    if nullable { ty.maybe() } else { ty }
}

/// The operator of arithmetic that this is, or none for another operator.
fn arithmetic_of(op: BinaryOp) -> Option<Arithmetic> {
    Some(match op {
        BinaryOp::Add => Arithmetic::Add,
        BinaryOp::Subtract => Arithmetic::Subtract,
        BinaryOp::Multiply => Arithmetic::Multiply,
        BinaryOp::Divide => Arithmetic::Divide,
        BinaryOp::Modulo => Arithmetic::Remainder,
        _ => return None,
    })
}

/// The operators whose kernel does not take every type.
fn is_catalogued(op: BinaryOp) -> bool { op == BinaryOp::Concat || arithmetic_of(op).is_some() || bitwise_scalar_id(op).is_some() }

/// The type of `left || right` for each pair of types that the catalogue has a kernel for, and the refusal of another pair.
fn concatenated(builtins: &BuiltinTypes, left: &LogicalType, right: &LogicalType) -> (Vec<LogicalType>, Option<Anomaly>) {
    let right_legs = right.legs();
    let (mut types, mut refused) = (Vec::new(), None);
    for left in left.legs() {
        for right in &right_legs {
            if left == LogicalType::Null || *right == LogicalType::Null {
                types.push(LogicalType::Null);
                continue;
            }
            match builtins.catalog().select_scalar(ScalarId::Concat, &[left.clone(), right.clone()]) {
                Ok(Selected::Compute { result_type, .. }) => types.push(result_type),
                Ok(Selected::Effect { .. }) => {}
                Err(error) => refused = Some(error),
            }
        }
    }
    (types, refused)
}

/// The left operand of a shift in its planned type. A shift counts within the bits of that type, and arithmetic can give a row
/// a longer integer, which would count within the bits of its own. So such an integer is an overflow here.
fn shifted_operand(operand: Expr) -> Result<Expr> {
    let skip = matches!(operand, Expr::Literal(_) | Expr::Parameter { .. } | Expr::Cast { .. });
    if skip { return Ok(operand); }
    let legs: Vec<_> = operand.data_type().legs().into_iter().filter(|leg| *leg != LogicalType::Null).collect();
    let is_narrow = matches!(legs.first(), Some(LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32)));
    if expr_step::shifted_operand_needs_cast(skip, legs.len(), is_narrow)
        && let Some(ty) = legs.into_iter().next()
    {
        return Expr::cast(operand, rtdb_lang::CastTarget::fixed(ty));
    }
    Ok(operand)
}

/// Refuses `||`, a bitwise operator or one of arithmetic that nothing computes for these types.
fn check_operator(builtins: &BuiltinTypes, op: BinaryOp, left: &LogicalType, right: &LogicalType) -> Result<()> {
    if let Some(op) = arithmetic_of(op) { return check_arithmetic(op, left, right); }
    if op == BinaryOp::Concat {
        let (types, refused) = concatenated(builtins, left, right);
        if expr_step::concat_all_refused(refused.is_some(), types.iter().all(|ty| *ty == LogicalType::Null))
            && let Some(refused) = refused
        {
            return Err(refused);
        }
        return Ok(());
    }
    let Some(id) = bitwise_scalar_id(op) else { return Ok(()); };
    builtins.catalog().select_scalar(id, &[left.clone(), right.clone()]).map(drop)
}

/// Refuses `-` where it computes no type of its operand but NULL, and `~` where it does not compute each of them.
fn check_unary_operator(builtins: &BuiltinTypes, op: UnaryOp, operand: &LogicalType) -> Result<()> {
    match op {
        UnaryOp::BitNot => builtins.catalog().select_scalar(ScalarId::BitNot, std::slice::from_ref(operand)).map(drop),
        UnaryOp::Negate => {
            let mut refused = None;
            for leg in operand.legs().into_iter().filter(|leg| *leg != LogicalType::Null) {
                match builtins.catalog().select_scalar(ScalarId::Negate, &[leg]) {
                    Ok(_) => return Ok(()),
                    Err(error) => refused = Some(error),
                }
            }
            refused.map_or(Ok(()), Err)
        }
        _ => Ok(()),
    }
}

enum ArithPairCheck { Skip, Computed, Refused }

fn check_arithmetic_pair(op: Arithmetic, left: &LogicalType, right: &LogicalType) -> Result<ArithPairCheck> {
    match (left, right) {
        (LogicalType::Null, _) | (_, LogicalType::Null) => Ok(ArithPairCheck::Skip),
        (LogicalType::Scalar(one), LogicalType::Scalar(other)) => {
            if rtdb_lang::arithmetic_scalar(op, one, other).is_some() {
                Ok(ArithPairCheck::Computed)
            } else if rtdb_lang::is_numeric_scalar(one) && rtdb_lang::is_numeric_scalar(other) {
                Err(decimal_scale_error())
            } else {
                Ok(ArithPairCheck::Refused)
            }
        }
        (LogicalType::List { kind: ListKind::TimestampTzRange, .. }, LogicalType::List { kind: ListKind::TimestampTzRange, .. })
            if op == Arithmetic::Multiply => Ok(ArithPairCheck::Computed),
        _ => Ok(ArithPairCheck::Refused),
    }
}

/// Refuses an operator that nothing computes for any row: no pair of types of its operands is in the table of
/// `rtdb_lang::arithmetic_scalar`, or a decimal and another exact number have no type for their result. An operand of an
/// unknown type or of NULL alone refuses nothing.
fn check_arithmetic(op: Arithmetic, left: &LogicalType, right: &LogicalType) -> Result<()> {
    let right_legs = right.legs();
    let (mut computed, mut refused) = (false, None);
    for left in left.legs() {
        for right in &right_legs {
            match check_arithmetic_pair(op, &left, right)? {
                ArithPairCheck::Skip => {}
                ArithPairCheck::Computed => computed = true,
                ArithPairCheck::Refused => refused = Some((left.clone(), right.clone())),
            }
        }
    }
    if expr_step::arithmetic_check_refused(refused.is_some(), computed)
        && let Some((left, right)) = refused
    {
        return Err(Anomaly::from_code(
            rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, format!("The operator {op:?} does not take {left:?} and {right:?}"),
        ));
    }
    Ok(())
}

fn composite_pair_nullable(left: &LogicalType, right: &LogicalType) -> bool {
    match (left, right) {
        (LogicalType::Struct(left), LogicalType::Struct(right)) => left.keys().eq(right.keys()),
        (LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List | rtdb_storage_encoding::logical::ListKind::FixedSizeList(_), .. },
         LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List | rtdb_storage_encoding::logical::ListKind::FixedSizeList(_), .. }) => true,
        _ => false,
    }
}

fn equality_nullable(left: &LogicalType, right: &LogicalType) -> bool {
    if left.nullable() || right.nullable() { return true; }
    if matches!(left, LogicalType::Scalar(_)) || matches!(right, LogicalType::Scalar(_)) {
        return false;
    }
    left.legs().iter().any(|l| right.legs().iter().any(|r| composite_pair_nullable(l, r)))
}

fn is_range_multiply(op: BinaryOp, left: &LogicalType, right: &LogicalType) -> bool {
    op == BinaryOp::Multiply
        && matches!(left, LogicalType::List { kind: ListKind::TimestampTzRange, .. })
        && matches!(right, LogicalType::List { kind: ListKind::TimestampTzRange, .. })
}

fn arithmetic_pair_type(op: BinaryOp, arithmetic: Option<Arithmetic>, left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
    if *left == LogicalType::Null || *right == LogicalType::Null { return Some(LogicalType::Null); }
    if is_range_multiply(op, left, right) { return Some(left.clone().maybe()); }
    if let (Some(op), LogicalType::Scalar(one), LogicalType::Scalar(other)) = (arithmetic, left, right) {
        return rtdb_lang::arithmetic_scalar(op, one, other).map(LogicalType::Scalar);
    }
    None
}

fn arithmetic_type_with(builtins: &BuiltinTypes, op: BinaryOp, left: &LogicalType, right: &LogicalType) -> LogicalType {
    if let Some(id) = bitwise_scalar_id(op) {
        return match builtins.catalog().select_scalar(id, &[left.clone(), right.clone()]) {
            Ok(Selected::Compute { result_type, .. }) => result_type,
            _ => LogicalType::Nothing,
        };
    }
    let arithmetic = arithmetic_of(op);
    let mut results = Vec::new();
    for left in left.legs() {
        for right in right.legs() {
            if let Some(ty) = arithmetic_pair_type(op, arithmetic, &left, &right) {
                results.push(ty);
            }
        }
    }
    LogicalType::join_all(&results)
}

/// The conjuncts of a condition in the order that they are written.
pub fn conjuncts(predicate: Expr) -> Vec<Expr> {
    let mut atoms = Vec::new();
    let mut pending = vec![predicate];
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::Binary { op: BinaryOp::And, left, right } => { pending.push(*right); pending.push(*left); }
            _ => atoms.push(expr),
        }
    }
    atoms
}
