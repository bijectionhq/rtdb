use crate::expr_step::{self, ArithPairCheck, NullabilityOutcome, VisitStackPop, VisitStackPush};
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

#[cfg(verus_keep_ghost)]
use vstd::prelude::verus_spec;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    op is Eq ==> out == Some(Relation::Eq),
    op is NotEq ==> out == Some(Relation::NotEq),
    op is Lt ==> out == Some(Relation::Lt),
    op is LtEq ==> out == Some(Relation::LtEq),
    op is Gt ==> out == Some(Relation::Gt),
    op is GtEq ==> out == Some(Relation::GtEq),
    out is Some <==> (op is Eq || op is NotEq || op is Lt || op is LtEq || op is Gt || op is GtEq),
))]
fn comparison_relation(op: BinaryOp) -> Option<Relation> {
    match op {
        BinaryOp::Eq => Some(Relation::Eq),
        BinaryOp::NotEq => Some(Relation::NotEq),
        BinaryOp::Lt => Some(Relation::Lt),
        BinaryOp::LtEq => Some(Relation::LtEq),
        BinaryOp::Gt => Some(Relation::Gt),
        BinaryOp::GtEq => Some(Relation::GtEq),
        BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Divide
        | BinaryOp::Modulo | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom
        | BinaryOp::And | BinaryOp::Or | BinaryOp::Concat | BinaryOp::BitAnd | BinaryOp::BitOr
        | BinaryOp::BitXor | BinaryOp::ShiftLeft | BinaryOp::ShiftRight => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    op is Add ==> out == Some(Arithmetic::Add),
    op is Subtract ==> out == Some(Arithmetic::Subtract),
    op is Multiply ==> out == Some(Arithmetic::Multiply),
    op is Divide ==> out == Some(Arithmetic::Divide),
    op is Modulo ==> out == Some(Arithmetic::Remainder),
    out is Some <==> (op is Add || op is Subtract || op is Multiply || op is Divide || op is Modulo),
))]
fn arithmetic_operator(op: BinaryOp) -> Option<Arithmetic> {
    match op {
        BinaryOp::Add => Some(Arithmetic::Add),
        BinaryOp::Subtract => Some(Arithmetic::Subtract),
        BinaryOp::Multiply => Some(Arithmetic::Multiply),
        BinaryOp::Divide => Some(Arithmetic::Divide),
        BinaryOp::Modulo => Some(Arithmetic::Remainder),
        BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt
        | BinaryOp::GtEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom
        | BinaryOp::And | BinaryOp::Or | BinaryOp::Concat | BinaryOp::BitAnd | BinaryOp::BitOr
        | BinaryOp::BitXor | BinaryOp::ShiftLeft | BinaryOp::ShiftRight => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    op is BitAnd ==> out == Some(ScalarId::BitAnd),
    op is BitOr ==> out == Some(ScalarId::BitOr),
    op is BitXor ==> out == Some(ScalarId::BitXor),
    op is ShiftLeft ==> out == Some(ScalarId::BitShiftLeft),
    op is ShiftRight ==> out == Some(ScalarId::BitShiftRight),
    out is Some <==> (op is BitAnd || op is BitOr || op is BitXor || op is ShiftLeft || op is ShiftRight),
))]
fn bitwise_operator(op: BinaryOp) -> Option<ScalarId> {
    match op {
        BinaryOp::BitAnd => Some(ScalarId::BitAnd),
        BinaryOp::BitOr => Some(ScalarId::BitOr),
        BinaryOp::BitXor => Some(ScalarId::BitXor),
        BinaryOp::ShiftLeft => Some(ScalarId::BitShiftLeft),
        BinaryOp::ShiftRight => Some(ScalarId::BitShiftRight),
        BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Divide
        | BinaryOp::Modulo | BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq
        | BinaryOp::Gt | BinaryOp::GtEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom
        | BinaryOp::And | BinaryOp::Or | BinaryOp::Concat => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    relation is Eq ==> out is Eq,
    relation is NotEq ==> out is NotEq,
    relation is Lt ==> out is Lt,
    relation is LtEq ==> out is LtEq,
    relation is Gt ==> out is Gt,
    relation is GtEq ==> out is GtEq,
))]
fn comparison_operator(relation: Relation) -> BinaryOp {
    match relation {
        Relation::Eq => BinaryOp::Eq,
        Relation::NotEq => BinaryOp::NotEq,
        Relation::Lt => BinaryOp::Lt,
        Relation::LtEq => BinaryOp::LtEq,
        Relation::Gt => BinaryOp::Gt,
        Relation::GtEq => BinaryOp::GtEq,
    }
}

impl BinaryOp {
    /// The comparison that the operator is, or `None` for any other operator.
    pub fn relation(self) -> Option<Relation> {
        comparison_relation(self)
    }
}

impl From<Relation> for BinaryOp {
    fn from(relation: Relation) -> Self {
        comparison_operator(relation)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
                return_type.all_legs_match(integer_series_leg),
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
        let target = expr_step::series_target(rewrite, ScalarId::IntegerSeriesCardinality, ScalarId::IntegerSeriesNth);
        if let (Some(target), Some(Self::Call { args: series, .. })) = (target, args.first_mut()) {
            let mut series = std::mem::take(series);
            series.extend(args.drain(1..));
            *args = series;
            *id = target;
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
        if !expr_step::clock_precision(
            !args.is_empty(), id == ScalarId::CurrentTimestamp, id == ScalarId::LocalTimestamp,
            id == ScalarId::CurrentTime, id == ScalarId::LocalTime,
        ) {
            return Ok(result_type);
        }
        let unit = Self::parse_clock_precision_unit(args)?;
        Ok(LogicalType::Scalar(match id {
            ScalarId::CurrentTimestamp => ScalarType::Timestamp { unit, timezone: Some("UTC".into()) },
            ScalarId::LocalTimestamp => ScalarType::Timestamp { unit, timezone: None },
            _ => ScalarType::Time { unit, bit_width: clock_width(unit) },
        }))
    }

    fn finish_extract_call(dispatch: ComputeDispatch, args: Vec<Expr>, arg_types: &[LogicalType], return_type: LogicalType) -> Result<Self> {
        let ([Self::Literal(Value::Utf8(field)), _], [_, source]) = (args.as_slice(), arg_types) else {
            return Err(Anomaly::from_code(crate::errors::TYPE_ERROR, "EXTRACT requires a field name literal"));
        };
        let narrow = extract_narrowing(field, source)?;
        let call = Self::Call { dispatch, args, return_type };
        if narrow {
            Self::cast(call, rtdb_lang::CastTarget::fixed(LogicalType::Scalar(ScalarType::I32)))
        } else {
            Ok(call)
        }
    }

    fn normalize_call_args(id: &mut ScalarId, args: &mut Vec<Expr>) -> Result<()> {
        let any_null = args.iter().any(null_literal);
        if expr_step::like_regex_needs_empty_flags(*id == ScalarId::LikeRegex, args.len(), any_null) {
            args.push(Self::Literal(Value::Utf8(String::new())));
        }
        Self::normalize_series_call(id, args);
        let shift = expr_step::normalize_shift(*id == ScalarId::BitShiftLeft, *id == ScalarId::BitShiftRight, args.len());
        if let (true, Some(operand)) = (shift, args.first_mut()) {
            *operand = shifted_operand(std::mem::replace(operand, Self::Literal(Value::Null)))?;
        }
        Ok(())
    }

    fn finish_compute_call(id: ScalarId, dispatch: ComputeDispatch, mut args: Vec<Expr>, arg_types: &[LogicalType], result_type: LogicalType) -> Result<Self> {
        let source = expr_step::round_source(id == ScalarId::Round, id == ScalarId::SqlRound, result_type == LogicalType::Null, arg_types.first());
        if let Some(target) = source.map(|ty| Self::decimal_round_target(&args, ty)).transpose()?.flatten() {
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
            LogicalType::Scalar(ScalarType::I8 | ScalarType::U8) => integer_round_shape(8, rtdb_lang::is_signed_integer(leg)),
            LogicalType::Scalar(ScalarType::I16 | ScalarType::U16) => integer_round_shape(16, rtdb_lang::is_signed_integer(leg)),
            LogicalType::Scalar(ScalarType::I32 | ScalarType::U32) => integer_round_shape(32, rtdb_lang::is_signed_integer(leg)),
            other => Self::exact_round_wide_int_shape(other),
        }
    }

    fn exact_round_wide_int_shape(leg: &LogicalType) -> Option<(bool, (i32, i32, u16))> {
        match leg {
            LogicalType::Scalar(ScalarType::I64) => integer_round_shape(64, true),
            LogicalType::Scalar(ScalarType::U64) => integer_round_shape(64, false),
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
        let Some((shapes, decimals)) = round_shapes(source) else { return Ok(None) };
        if !expr_step::decimal_round_needs_target(shapes.len(), args.len(), decimals) { return Ok(None); }
        let scale = Self::decimal_round_scale(args)?;
        let (mut precision, mut bit_width) = (0, 0);
        for (digits, from, width) in shapes {
            let shape = rtdb_scalar::decimal_shape::rounded_shape(digits, from, width, scale).ok_or_else(|| {
                Anomaly::from_code(rtdb_lang::errors::UNSUPPORTED_PRECISION,
                    format!("ROUND of a DECIMAL({digits}, {from}) to {scale} places needs more than 76 digits"))
            })?;
            (precision, bit_width) = expr_step::round_extent((precision, bit_width), (shape.precision, shape.bit_width));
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
                predicate_type(expr_step::not_result_nullability(is_null_only(&ty), ty.nullable()))
            }
            U::BitNot => selected_type(builtins.catalog().select_scalar(ScalarId::BitNot, &[expr.data_type_with(builtins)])),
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
        predicate_type(expr_step::binary_comparison_result_nullability(is_null_only(left), is_null_only(right), nullable))
    }

    fn binary_arith_or_logic_type(op: BinaryOp, left: &Self, right: &Self, builtins: &BuiltinTypes) -> LogicalType {
        use BinaryOp as B;
        match op {
            B::And | B::Or => boolean_type(expr_step::nullable_pair(left.data_type_with(builtins).nullable(), || right.data_type_with(builtins).nullable())),
            B::Concat => LogicalType::join_all(&concatenated(builtins, &left.data_type_with(builtins), &right.data_type_with(builtins)).0),
            other => {
                let (l, r) = (left.data_type_with(builtins), right.data_type_with(builtins));
                let result = arithmetic_type_with(builtins, other, &l, &r);
                if expr_step::propagates_null(l.nullable(), r.nullable()) { result.maybe() } else { result }
            }
        }
    }

    fn binary_data_type(op: BinaryOp, left: &Self, right: &Self, builtins: &BuiltinTypes) -> LogicalType {
        use BinaryOp as B;
        match op {
            B::IsDistinctFrom | B::IsNotDistinctFrom => Self::distinct_from_data_type(left, right, builtins),
            B::Eq | B::NotEq => { let (l, r) = (left.data_type_with(builtins), right.data_type_with(builtins)); Self::binary_cmp_type(&l, &r, equality_nullable(&l, &r)) }
            B::Lt | B::LtEq | B::Gt | B::GtEq => { let (l, r) = (left.data_type_with(builtins), right.data_type_with(builtins)); Self::binary_cmp_type(&l, &r, expr_step::propagates_null(l.nullable(), r.nullable())) }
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
            Self::In { expr, values, .. } => membership_type(expr, values, builtins),
            Self::Like { expr, pattern, .. } => { let (l, r) = (expr.data_type_with(builtins), pattern.data_type_with(builtins)); Self::binary_cmp_type(&l, &r, expr_step::propagates_null(l.nullable(), r.nullable())) }
            Self::Case { branches, otherwise } | Self::SimpleCase { branches, otherwise, .. } => {
                LogicalType::join_all(&branches.iter().map(|(_, v)| v.data_type_with(builtins)).chain([otherwise.data_type_with(builtins)]).collect::<Vec<_>>())
            }
            Self::Between { operand, low, high, .. } => between_type(operand, low, high, |expr| expr.data_type_with(builtins).nullable()),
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
            Self::Subscript { expr, index, .. } => selected_type(select_subscript_with(builtins, expr, index)),
            Self::Unary { op, expr } => Self::unary_data_type(*op, expr, builtins),
            Self::Binary { op, left, right } => Self::binary_data_type(*op, left, right, builtins),
            other => other.composite_data_type(builtins),
        }
    }

    fn children_composite(&self) -> Vec<&Self> {
        let mut children = Vec::new();
        self.for_each_branch_child_rev(&mut |child| children.push(child));
        children.reverse();
        children
    }

    pub fn children(&self) -> Vec<&Self> {
        match self {
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::Field { expr, .. } => vec![expr],
            Self::Binary { left, right, .. } => vec![left, right],
            Self::Call { args, .. } | Self::Coalesce(args) | Self::List(args) => args.iter().collect(),
            other => other.children_composite(),
        }
    }

    pub fn referenced_columns(&self) -> BTreeSet<ColumnId> {
        let mut columns = BTreeSet::new();
        self.visit_column_ids(false, &mut |id| { columns.insert(id); });
        columns
    }

    /// A raw row copy stores the fields it reads directly, without child column expressions.
    pub(crate) fn visit_column_ids(&self, include_correlated: bool, read: &mut impl FnMut(ColumnId)) {
        self.visit(&mut |expr| match expr {
            Self::Column { id, .. } | Self::Correlated { id, .. }
                if expr_step::visits_column(matches!(expr, Self::Correlated { .. }), include_correlated) => read(*id),
            Self::RowCopy(fields) => for field in fields { read(field.id); },
            _ => {}
        });
    }

    fn for_each_branch_child_rev<'a>(&'a self, f: &mut impl FnMut(&'a Self)) {
        match self {
            Self::Case { branches, otherwise } => case_children_rev(branches, otherwise, f),
            Self::SimpleCase { operand, branches, otherwise } => {
                case_children_rev(branches, otherwise, f);
                f(operand);
            }
            Self::Between { operand, low, high, .. } => {
                let (a, b, c) = expr_step::between_stack(operand, low, high);
                f(a); f(b); f(c);
            }
            _ => self.for_each_composite_child_rev(f),
        }
    }

    fn for_each_composite_child_rev<'a>(&'a self, f: &mut impl FnMut(&'a Self)) {
        match self {
            Self::Subscript { expr, index, .. } | Self::Like { expr, pattern: index, .. } => push_pair(expr, index, f),
            Self::Struct(fields) => fields.iter().rev().for_each(|(_, value)| f(value)),
            Self::In { expr, values, .. } => values.iter().rev().chain([expr.as_ref()]).for_each(f),
            _ => {}
        }
    }

    fn for_each_child_rev<'a>(&'a self, f: &mut impl FnMut(&'a Self)) {
        match self {
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::Field { expr, .. } => f(expr),
            Self::Binary { left, right, .. } => push_pair(left, right, f),
            Self::Call { args, .. } | Self::Coalesce(args) | Self::List(args) => { for arg in args.iter().rev() { f(arg); } }
            _ => self.for_each_branch_child_rev(f),
        }
    }

    /// Visits this expression and its subexpressions in pre-order, without recursing on the stack.
    pub fn visit(&self, f: &mut impl FnMut(&Self)) {
        let mut pending = PendingExpressions::default();
        let mut next = Some(self);
        while let Some(expression) = next {
            f(expression);
            expression.for_each_child_rev(&mut |child| pending.push_child(child));
            next = pending.pop_child();
        }
    }

    fn rewrite_branch(&mut self, rewrite: &mut impl FnMut(&mut Self)) {
        match self {
            Self::Case { branches, otherwise } => rewrite_case(branches, otherwise, rewrite),
            Self::SimpleCase { operand, branches, otherwise } => {
                operand.rewrite(rewrite);
                rewrite_case(branches, otherwise, rewrite);
            }
            Self::Between { operand, low, high, .. } => {
                operand.rewrite(rewrite); low.rewrite(rewrite); high.rewrite(rewrite);
            }
            _ => self.rewrite_composite(rewrite),
        }
    }

    fn rewrite_composite(&mut self, rewrite: &mut impl FnMut(&mut Self)) {
        match self {
            Self::Subscript { expr, index, .. } | Self::Like { expr, pattern: index, .. } => {
                expr.rewrite(rewrite); index.rewrite(rewrite);
            }
            Self::Struct(fields) => fields.iter_mut().for_each(|(_, value)| value.rewrite(rewrite)),
            Self::In { expr, values, .. } => std::iter::once(expr.as_mut()).chain(values).for_each(|v| v.rewrite(rewrite)),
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
            missing = expr_step::first_missing(missing, || missing_here(expr, contains));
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
            Self::Between { operand, low, high, .. } => validate_bounds(operand, low, high, builtins),
            Self::Unary { op: op @ (UnaryOp::BitNot | UnaryOp::Negate), expr } => check_unary_operator(builtins, *op, &expr.data_type_with(builtins)),
            other => validate_lookup(other, builtins),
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

fn validate_equality_list<'a>(base: &LogicalType, items: impl IntoIterator<Item = &'a Expr>, builtins: &BuiltinTypes) -> Result<()> {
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
        Expr::SimpleCase { operand, branches, .. } => validate_case_tests(operand, branches, builtins),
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
    let unit = match return_type {
        LogicalType::Scalar(ScalarType::Timestamp { unit, .. }) => Some(*unit),
        _ => None,
    };
    let Some(unit) = expr_step::clock_zone_unit(dispatch.scalar_id() == ScalarId::CurrentTimestamp, unit) else {
        return Ok(expr);
    };
    let zone = clock_timezone(timezone)?;
    let target = rtdb_lang::CastTarget::Timestamp { unit, timezone: zone, precision: None };
    Ok(Expr::cast_target(expr, target))
}

fn bitwise_scalar_id(op: BinaryOp) -> Option<ScalarId> {
    bitwise_operator(op)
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
    arithmetic_operator(op)
}

/// The operators whose kernel does not take every type.
fn is_catalogued(op: BinaryOp) -> bool { op == BinaryOp::Concat || arithmetic_of(op).is_some() || bitwise_scalar_id(op).is_some() }

/// The type of `left || right` for each pair of types that the catalogue has a kernel for, and the refusal of another pair.
fn concatenated(builtins: &BuiltinTypes, left: &LogicalType, right: &LogicalType) -> (Vec<LogicalType>, Option<Anomaly>) {
    let right_legs = right.legs();
    let (mut types, mut refused) = (Vec::new(), None);
    for left in left.legs() {
        for right in &right_legs {
            match concat_pair(builtins, &left, right) {
                Ok(ty) => types.extend(ty),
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
    let legs: Vec<_> = non_null_legs(&operand.data_type()).collect();
    let is_narrow = matches!(legs.first(), Some(LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32)));
    let count = legs.len();
    if let Some(ty) = expr_step::shift_target(legs.into_iter().next(), count, is_narrow) {
        return Expr::cast(operand, rtdb_lang::CastTarget::fixed(ty));
    }
    Ok(operand)
}

/// Refuses `||`, a bitwise operator or one of arithmetic that nothing computes for these types.
fn check_operator(builtins: &BuiltinTypes, op: BinaryOp, left: &LogicalType, right: &LogicalType) -> Result<()> {
    if let Some(op) = arithmetic_of(op) { return check_arithmetic(op, left, right); }
    if op == BinaryOp::Concat { return check_concat(builtins, left, right); }
    let Some(id) = bitwise_scalar_id(op) else { return Ok(()); };
    builtins.catalog().select_scalar(id, &[left.clone(), right.clone()]).map(drop)
}

/// Refuses `-` where it computes no type of its operand but NULL, and `~` where it does not compute each of them.
fn check_unary_operator(builtins: &BuiltinTypes, op: UnaryOp, operand: &LogicalType) -> Result<()> {
    match op {
        UnaryOp::BitNot => builtins.catalog().select_scalar(ScalarId::BitNot, std::slice::from_ref(operand)).map(drop),
        UnaryOp::Negate => check_negation(builtins, operand),
        UnaryOp::Not | UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::IsUnknown => Ok(()),
    }
}


fn check_arithmetic_pair(op: Arithmetic, left: &LogicalType, right: &LogicalType) -> Result<ArithPairCheck> {
    match (left, right) {
        (LogicalType::Null, _) | (_, LogicalType::Null) => Ok(ArithPairCheck::Skip),
        (LogicalType::Scalar(one), LogicalType::Scalar(other)) => check_scalar_pair(op, one, other),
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
    let mut state = (false, None);
    for left in left.legs() {
        for right in &right_legs {
            let check = check_arithmetic_pair(op, &left, right)?;
            state = expr_step::arithmetic_progress(state, check, || (left.clone(), right.clone()));
        }
    }
    match expr_step::arithmetic_failure(state.1, state.0) {
        Some((left, right)) => Err(Anomaly::from_code(
            rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, format!("The operator {op:?} does not take {left:?} and {right:?}"),
        )),
        None => Ok(()),
    }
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
    match expr_step::equality_nullability(
        left.nullable(), right.nullable(), matches!(left, LogicalType::Scalar(_)), matches!(right, LogicalType::Scalar(_)),
    ) {
        Some(nullable) => nullable,
        None => composite_equality_nullable(left, right),
    }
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
        return selected_type(builtins.catalog().select_scalar(id, &[left.clone(), right.clone()]));
    }
    let arithmetic = arithmetic_of(op);
    let mut results = Vec::new();
    for left in left.legs() {
        for right in right.legs() {
            results.extend(arithmetic_pair_type(op, arithmetic, &left, &right));
        }
    }
    LogicalType::join_all(&results)
}

/// Visit the leaves of a run of one operator in written order.
pub(crate) fn boolean_terms(expr: &Expr, split: BinaryOp) -> impl Iterator<Item = &Expr> {
    let mut pending = PendingExpressions::default();
    let mut next = Some(expr);
    std::iter::from_fn(move || {
        let mut term = next.take()?;
        while let Expr::Binary { op, left, right } = term {
            let Some((first, later)) = expr_step::boolean_step(*op == split, left.as_ref(), right.as_ref())
                else { break };
            pending.push_child(later);
            term = first;
        }
        next = pending.pop_child();
        Some(term)
    })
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

fn selected_type(selection: Result<Selected>) -> LogicalType {
    let computed = match selection {
        Ok(Selected::Compute { result_type, .. }) => Some(result_type),
        Ok(Selected::Effect { .. }) | Err(..) => None,
    };
    expr_step::compute_type(computed, LogicalType::Nothing)
}

fn non_null_legs(ty: &LogicalType) -> impl Iterator<Item = LogicalType> {
    ty.legs().into_iter().filter(|leg| *leg != LogicalType::Null)
}

fn composite_equality_nullable(left: &LogicalType, right: &LogicalType) -> bool {
    left.legs().iter().any(|l| right.legs().iter().any(|r| composite_pair_nullable(l, r)))
}

fn concat_pair(builtins: &BuiltinTypes, left: &LogicalType, right: &LogicalType) -> Result<Option<LogicalType>> {
    if expr_step::propagates_null(*left == LogicalType::Null, *right == LogicalType::Null) {
        return Ok(Some(LogicalType::Null));
    }
    match builtins.catalog().select_scalar(ScalarId::Concat, &[left.clone(), right.clone()])? {
        Selected::Compute { result_type, .. } => Ok(Some(result_type)),
        Selected::Effect { .. } => Ok(None),
    }
}

fn check_concat(builtins: &BuiltinTypes, left: &LogicalType, right: &LogicalType) -> Result<()> {
    let (types, refused) = concatenated(builtins, left, right);
    match expr_step::concat_failure(refused, types.iter().all(|ty| *ty == LogicalType::Null)) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn predicate_type(outcome: NullabilityOutcome) -> LogicalType {
    match outcome {
        NullabilityOutcome::NullOnly => LogicalType::Null,
        NullabilityOutcome::Bool { nullable } => boolean_type(nullable),
    }
}

fn check_negation(builtins: &BuiltinTypes, operand: &LogicalType) -> Result<()> {
    let mut refused = None;
    for leg in non_null_legs(operand) {
        match builtins.catalog().select_scalar(ScalarId::Negate, &[leg]) {
            Ok(_) => return Ok(()),
            Err(error) => refused = Some(error),
        }
    }
    expr_step::negation_result(refused)
}

fn check_scalar_pair(op: Arithmetic, one: &ScalarType, other: &ScalarType) -> Result<ArithPairCheck> {
    let computed = rtdb_lang::arithmetic_scalar(op, one, other).is_some();
    match expr_step::scalar_arithmetic(computed, rtdb_lang::is_numeric_scalar(one), rtdb_lang::is_numeric_scalar(other)) {
        Some(true) => Ok(ArithPairCheck::Computed),
        Some(false) => Ok(ArithPairCheck::Refused),
        None => Err(decimal_scale_error()),
    }
}

fn integer_series_leg(leg: &LogicalType) -> bool {
    let list = matches!(leg, LogicalType::List { element, .. } if **element == LogicalType::Scalar(ScalarType::I64));
    expr_step::integer_series_leg(*leg == LogicalType::Null, list)
}

fn null_literal(arg: &Expr) -> bool {
    matches!(arg, Expr::Literal(Value::Null | Value::Undefined))
}

fn clock_width(unit: TimeUnit) -> u8 {
    expr_step::clock_time_bit_width(matches!(unit, TimeUnit::Second | TimeUnit::Millisecond))
}

fn clock_timezone(timezone: Option<&str>) -> Result<rtdb_lang::CastTimezone> {
    match timezone {
        Some(zone) => {
            rtdb_storage_encoding::zone::ZoneId::parse(zone)?;
            Ok(rtdb_lang::CastTimezone::Explicit(zone.into()))
        }
        None => Ok(rtdb_lang::CastTimezone::Session),
    }
}

fn extract_narrowing(field: &str, source: &LogicalType) -> Result<bool> {
    if field != field.to_ascii_uppercase() {
        return Err(Anomaly::from_code(rtdb_lang::errors::INVALID_FIELD, "EXTRACT field names must be uppercase"));
    }
    let date = source.any_scalar_leg(|ty| matches!(ty, ScalarType::DateDay | ScalarType::DateMilli));
    let nanos = matches!(field, "NANOSECOND" | "NANOSECONDS");
    expr_step::extract_narrowing(field == "EPOCH", nanos, date).ok_or_else(||
        Anomaly::from_code(rtdb_lang::errors::INVALID_FIELD, format!("EXTRACT {field} is unsupported for {source:?}")))
}

fn push_pair<'a>(left: &'a Expr, right: &'a Expr, f: &mut impl FnMut(&'a Expr)) {
    let (first, second) = expr_step::stack_pair(left, right);
    f(first);
    f(second);
}

fn case_children_rev<'a>(branches: &'a [(Expr, Expr)], otherwise: &'a Expr, f: &mut impl FnMut(&'a Expr)) {
    f(otherwise);
    for (test, value) in branches.iter().rev() {
        push_pair(test, value, f);
    }
}

fn rewrite_case(branches: &mut [(Expr, Expr)], otherwise: &mut Expr, rewrite: &mut impl FnMut(&mut Expr)) {
    for (test, value) in branches {
        test.rewrite(rewrite);
        value.rewrite(rewrite);
    }
    otherwise.rewrite(rewrite);
}

#[derive(Default)]
struct PendingExpressions<'a> {
    stack: [Option<&'a Expr>; 16],
    len: usize,
    spill: Vec<&'a Expr>,
}

impl<'a> PendingExpressions<'a> {
    fn push_child(&mut self, child: &'a Expr) {
        let action = expr_step::visit_push_action(self.spill.is_empty(), self.len, self.stack.len());
        if let (VisitStackPush::Inline { next_len }, Some(slot)) = (action, self.stack.get_mut(self.len)) {
            *slot = Some(child);
            self.len = next_len;
        } else {
            self.spill.push(child);
        }
    }

    fn pop_child(&mut self) -> Option<&'a Expr> {
        match expr_step::visit_pop_action(self.spill.is_empty(), self.len) {
            VisitStackPop::FromSpill => self.spill.pop(),
            VisitStackPop::FromInline { next_len } => {
                self.len = next_len;
                self.stack.get_mut(next_len)?.take()
            }
            VisitStackPop::Done => None,
        }
    }
}

fn membership_type(expr: &Expr, values: &[Expr], builtins: &BuiltinTypes) -> LogicalType {
    let input = expr.data_type_with(builtins);
    boolean_type(values.iter().any(|v| equality_nullable(&input, &v.data_type_with(builtins))))
}

/// Resolve the choices in order, even after a comparison fails.
/// A choice that cannot be typed takes precedence over incompatibility with the input.
pub fn checked_membership_type(
    input: &LogicalType, choices: impl IntoIterator<Item = Result<LogicalType>>,
) -> Result<LogicalType> {
    let mut nullable = false;
    let mut failure = None;
    for choice in choices {
        let ty = choice?;
        if failure.is_some() { continue; }
        failure = rtdb_lang::validate_equality_types(input, &ty).err();
        if failure.is_none() && !nullable { nullable = equality_nullable(input, &ty); }
    }
    failure.map_or_else(|| Ok(boolean_type(nullable)), Err)
}

/// BETWEEN has a nullable result when its operand or either bound is nullable.
pub fn between_type<T>(operand: T, low: T, high: T, nullable: impl Fn(T) -> bool) -> LogicalType {
    boolean_type(expr_step::nullable_pair(nullable(operand), || expr_step::nullable_pair(nullable(low), || nullable(high))))
}

fn missing_here(expr: &Expr, contains: &impl Fn(ColumnId) -> bool) -> Option<ColumnId> {
    match expr {
        Expr::Column { id, .. } if !contains(*id) => Some(*id),
        Expr::RowCopy(fields) => fields.iter().find(|field| !contains(field.id)).map(|field| field.id),
        _ => None,
    }
}

fn integer_round_shape(bits: u8, signed: bool) -> Option<(bool, (i32, i32, u16))> {
    expr_step::exact_integer_decimal_precision(bits, signed).map(|p| (false, (p, 0, 128)))
}

fn round_shapes(source: &LogicalType) -> Option<(Vec<(i32, i32, u16)>, usize)> {
    let mut shapes = Vec::new();
    let mut decimals = 0;
    for leg in non_null_legs(source) {
        let (decimal, shape) = Expr::exact_round_leg_shape(&leg)?;
        decimals += usize::from(decimal);
        shapes.push(shape);
    }
    Some((shapes, decimals))
}

fn validate_lookup(expr: &Expr, builtins: &BuiltinTypes) -> Result<()> {
    match expr {
        Expr::Like { expr, pattern, case_insensitive, .. } => {
            let id = expr_step::pattern_operator(*case_insensitive, ScalarId::Like, ScalarId::Ilike);
            builtins.catalog().select_scalar(id, &[expr.data_type_with(builtins), pattern.data_type_with(builtins)]).map(drop)
        }
        Expr::Subscript { expr, index, .. } => select_subscript_with(builtins, expr, index).map(drop),
        _ => Ok(()),
    }
}

fn validate_bounds(operand: &Expr, low: &Expr, high: &Expr, builtins: &BuiltinTypes) -> Result<()> {
    let ty = operand.data_type_with(builtins);
    rtdb_lang::validate_predicate_comparison_types(&ty, &low.data_type_with(builtins))?;
    rtdb_lang::validate_predicate_comparison_types(&ty, &high.data_type_with(builtins))
}

fn validate_case_tests(operand: &Expr, branches: &[(Expr, Expr)], builtins: &BuiltinTypes) -> Result<()> {
    validate_equality_list(&operand.data_type_with(builtins), branches.iter().map(|(candidate, _)| candidate), builtins)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_visits_keep_row_copy_order_and_include_outer_references_on_request() {
        let field = |id| crate::Field {
            id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Nothing,
        };
        let expr = Expr::List(vec![
            field(1).expression(),
            Expr::Correlated { depth: 1, id: ColumnId(2), data_type: LogicalType::Nothing },
            Expr::RowCopy(vec![field(3), field(1)]),
        ]);
        let ids = |include_correlated| {
            let mut ids = Vec::new();
            expr.visit_column_ids(include_correlated, &mut |id| ids.push(id.0));
            ids
        };
        assert_eq!(ids(false), [1, 3, 1]);
        assert_eq!(ids(true), [1, 2, 3, 1]);
    }

    #[test]
    fn borrowed_terms_cross_the_inline_stack_in_order_and_stop_at_other_operators() {
        let mut leaves = (0..40).map(|i| Expr::Literal(Value::I64(i))).collect::<Vec<_>>();
        let pair = Expr::binary(BinaryOp::And, leaves[0].clone(), leaves[1].clone());
        leaves.insert(17, pair);
        let tree = leaves.iter().cloned().reduce(|a, b| Expr::binary(BinaryOp::Or, a, b)).unwrap();
        assert!(boolean_terms(&tree, BinaryOp::Or).eq(&leaves));
        assert!(boolean_terms(&tree, BinaryOp::And).eq([&tree]));
    }

    #[test]
    fn case_children_and_spilled_visit_preserve_written_order() {
        let parameter = |index| Expr::Parameter { index, data_type: LogicalType::Nothing };
        let mut case = Expr::SimpleCase {
            operand: Box::new(parameter(0)),
            branches: (0..10).map(|i| (parameter(2 * i + 1), parameter(2 * i + 2))).collect(),
            otherwise: Box::new(parameter(21)),
        };
        let expected = (0..22).collect::<Vec<_>>();
        let mut visited = Vec::new();
        case.visit(&mut |expr| {
            if let Expr::Parameter { index, .. } = expr { visited.push(*index); }
        });
        assert_eq!(visited, expected);
        assert!(case.children().into_iter().eq(expected.iter().map(|i| parameter(*i)).collect::<Vec<_>>().iter()));
        let mut rewritten = Vec::new();
        case.rewrite(&mut |expr| {
            if let Expr::Parameter { index, .. } = expr { rewritten.push(*index); }
        });
        assert_eq!(rewritten, expected);
    }

    #[test]
    fn comparison_operators_round_trip_without_including_distinctness() {
        for op in [BinaryOp::Eq, BinaryOp::NotEq, BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq] {
            assert_eq!(op.relation().map(BinaryOp::from), Some(op));
        }
        assert_eq!(BinaryOp::IsDistinctFrom.relation(), None);
        assert_eq!(arithmetic_of(BinaryOp::Modulo), Some(Arithmetic::Remainder));
        assert_eq!(bitwise_scalar_id(BinaryOp::ShiftRight), Some(ScalarId::BitShiftRight));
    }

    #[test]
    fn arithmetic_keeps_the_last_refusal_until_one_pair_computes() {
        let first = expr_step::arithmetic_progress((false, None), ArithPairCheck::Refused, || 1);
        let last = expr_step::arithmetic_progress(first, ArithPairCheck::Refused, || 2);
        assert_eq!(expr_step::arithmetic_failure(last.1, last.0), Some(2));
        let success = expr_step::arithmetic_progress(last, ArithPairCheck::Computed, || 3);
        let mixed = expr_step::arithmetic_progress(success, ArithPairCheck::Refused, || 4);
        assert_eq!(expr_step::arithmetic_failure(mixed.1, mixed.0), None);
    }

    #[test]
    fn extraction_distinguishes_epoch_dates_from_nanoseconds() {
        let date = LogicalType::Scalar(ScalarType::DateDay);
        assert!(extract_narrowing("EPOCH", &date).is_err());
        assert!(matches!(extract_narrowing("NANOSECONDS", &date), Ok(false)));
        assert!(matches!(extract_narrowing("DAY", &date), Ok(true)));
        assert!(extract_narrowing("day", &date).is_err());
    }
}
