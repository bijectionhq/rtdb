use rtdb_lang::{Arithmetic, ComputeDispatch, FunctionCatalog, Resolved, ScalarId, Selected};
use rtdb_value::{error::{Anomaly, Result}, errors::OVERFLOW_ERROR, order::PredicateOrder, ordered::OrderedSet, logical::{ListKind, LogicalType, ScalarType, TimeUnit}, truth::Relation, value::Value};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ColumnId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceSpan { pub start: usize, pub end: usize }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BinaryOp {
    Add, Subtract, Multiply, Divide, Modulo,
    Eq, NotEq, Lt, LtEq, Gt, GtEq, IsDistinctFrom, IsNotDistinctFrom,
    And, Or, Concat, BitAnd, BitOr, BitXor, ShiftLeft, ShiftRight,
}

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
    Cast { expr: Box<Expr>, plan: rtdb_lang::CastPlan },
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
    DurationLiteral(rtdb_value::temporal_text::DurationLiteral),
}

/// The one identity of expressions: the same operators over the same columns and parameters, with constants that nothing
/// tells apart ([`Value::is_same`]). Two equal expressions have the same value for every row, so a rule or the binder may put
/// one in the place of the other, and an expression equals its copy. The value of an equal one need not be the equal value:
/// `x * 0.0` and `x * -0.0` are two expressions.
impl PartialEq for Expr {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Literal(value), Self::Literal(same)) => value.is_same(same),
            (Self::Column { id, data_type }, Self::Column { id: same, data_type: ty }) => id == same && data_type == ty,
            (Self::Parameter { index, data_type }, Self::Parameter { index: same, data_type: ty }) => index == same && data_type == ty,
            (Self::Correlated { depth, id, data_type }, Self::Correlated { depth: level, id: same, data_type: ty }) =>
                depth == level && id == same && data_type == ty,
            (Self::Unary { op, expr }, Self::Unary { op: same, expr: operand }) => op == same && expr == operand,
            (Self::Binary { op, left, right }, Self::Binary { op: same, left: first, right: second }) =>
                op == same && left == first && right == second,
            (Self::Call { dispatch, args, return_type }, Self::Call { dispatch: same, args: operands, return_type: ty }) =>
                dispatch == same && args == operands && return_type == ty,
            (Self::Cast { expr, plan }, Self::Cast { expr: operand, plan: same }) => expr == operand && plan == same,
            (Self::Case { branches, otherwise }, Self::Case { branches: cases, otherwise: rest }) => branches == cases && otherwise == rest,
            (Self::SimpleCase { operand, branches, otherwise }, Self::SimpleCase { operand: same, branches: cases, otherwise: rest }) =>
                operand == same && branches == cases && otherwise == rest,
            (Self::Between { operand, low, high, symmetric, order },
                Self::Between { operand: same, low: from, high: to, symmetric: either, order: by }) =>
                operand == same && low == from && high == to && symmetric == either && order == by,
            (Self::Coalesce(items), Self::Coalesce(same)) | (Self::List(items), Self::List(same)) => items == same,
            (Self::Field { expr, name, data_type }, Self::Field { expr: operand, name: same, data_type: ty }) =>
                expr == operand && name == same && data_type == ty,
            (Self::Subscript { expr, index, base }, Self::Subscript { expr: operand, index: at, base: same }) =>
                expr == operand && index == at && base == same,
            (Self::Struct(fields), Self::Struct(same)) => fields == same,
            (Self::RowCopy(fields), Self::RowCopy(same)) => fields == same,
            (Self::In { expr, values, negated }, Self::In { expr: operand, values: candidates, negated: same }) =>
                expr == operand && values == candidates && negated == same,
            (Self::Like { expr, pattern, escape, case_insensitive, negated },
                Self::Like { expr: operand, pattern: text, escape: by, case_insensitive: any_case, negated: same }) =>
                expr == operand && pattern == text && escape == by && case_insensitive == any_case && negated == same,
            (Self::DurationLiteral(duration), Self::DurationLiteral(same)) => duration == same,
            // Each variant is named, so that a new one needs its own line above.
            (Self::Literal(_) | Self::Column { .. } | Self::Parameter { .. } | Self::Correlated { .. } | Self::Unary { .. }
                | Self::Binary { .. } | Self::Call { .. } | Self::Cast { .. } | Self::Case { .. } | Self::SimpleCase { .. }
                | Self::Between { .. } | Self::Coalesce(_) | Self::Field { .. } | Self::Subscript { .. } | Self::List(_)
                | Self::Struct(_) | Self::RowCopy(_) | Self::In { .. } | Self::Like { .. } | Self::DurationLiteral(_), _) => false,
        }
    }
}

impl Eq for Expr {}

impl Expr {
    /// Builds a compute-only [`Expr::Call`] via the shared built-in [`FunctionCatalog`].
    /// Effect callables are refused here and must be hoisted into `RelationNode::Effect` (Pass I M12a).
    pub fn call(id: ScalarId, args: Vec<Expr>) -> Result<Self> {
        Self::call_with_catalog(FunctionCatalog::shared_builtins(), id, args)
    }

    /// Builds a compute-only [`Expr::Call`] via an explicit [`FunctionCatalog`].
    pub fn call_with_catalog(catalog: &FunctionCatalog, mut id: ScalarId, mut args: Vec<Expr>) -> Result<Self> {
        if id == ScalarId::LikeRegex
            && args.len() == 2
            && args.iter().any(|arg| matches!(arg, Self::Literal(Value::Null | Value::Undefined)))
        {
            args.push(Self::Literal(Value::Utf8(String::new())));
        }
        let indexed = match (id, args.as_slice()) {
            (ScalarId::Cardinality, [series]) | (ScalarId::Nth, [series, _]) => {
                matches!(series, Self::Call { dispatch, return_type, .. }
                    if dispatch.scalar_id() == ScalarId::GenerateSeries
                        && return_type.legs().iter().all(|leg| match leg {
                            LogicalType::Null => true,
                            LogicalType::List { element, .. } => **element == LogicalType::Scalar(ScalarType::I64),
                            _ => false,
                        }) && *return_type != LogicalType::Nothing)
            }
            _ => false,
        };
        if indexed && let Some(Self::Call { args: series, .. }) = args.first_mut() {
            let mut series = std::mem::take(series);
            series.extend(args.drain(1..));
            args = series;
            id = match id {
                ScalarId::Cardinality => ScalarId::IntegerSeriesCardinality,
                _ => ScalarId::IntegerSeriesNth,
            };
        }
        if matches!(id, ScalarId::BitShiftLeft | ScalarId::BitShiftRight) && let [operand, _] = args.as_mut_slice() {
            *operand = shifted_operand(std::mem::replace(operand, Self::Literal(Value::Null)))?;
        }
        let arg_types: Vec<LogicalType> = args.iter().map(Self::data_type).collect();
        match catalog.select_scalar(id, &arg_types)? {
            Selected::Compute { dispatch, result_type } => {
                if matches!(id, ScalarId::Round | ScalarId::SqlRound) && result_type != LogicalType::Null
                    && let Some(source) = arg_types.first()
                    && let Some(target) = Self::decimal_round_target(&args, source)?
                {
                    return Self::cast(args.remove(0), target);
                }
                let return_type = if matches!(
                    id, ScalarId::CurrentTimestamp | ScalarId::LocalTimestamp | ScalarId::CurrentTime | ScalarId::LocalTime
                ) && !args.is_empty() {
                    let [Self::Literal(precision)] = args.as_slice() else {
                        return Err(Anomaly::from_code(crate::errors::TYPE_ERROR, "Clock precision requires an integer literal"));
                    };
                    let precision = rtdb_value::numeric::integer(precision)
                        .and_then(|value| i64::try_from(value).ok())
                        .ok_or_else(|| Anomaly::from_code(crate::errors::TYPE_ERROR, "Clock precision requires an integer literal"))?;
                    let unit = rtdb_lang::clock_unit(rtdb_lang::fractional_precision(precision, false)?);
                    LogicalType::Scalar(match id {
                        ScalarId::CurrentTimestamp => ScalarType::Timestamp { unit, timezone: Some("UTC".into()) },
                        ScalarId::LocalTimestamp => ScalarType::Timestamp { unit, timezone: None },
                        _ => {
                            let bit_width = if matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) { 32 } else { 64 };
                            ScalarType::Time { unit, bit_width }
                        }
                    })
                } else {
                    result_type
                };
                if id == ScalarId::Extract {
                    let ([Self::Literal(Value::Utf8(field)), _], [_, source]) = (args.as_slice(), arg_types.as_slice()) else {
                        return Err(Anomaly::from_code(crate::errors::TYPE_ERROR, "EXTRACT requires a field name literal"));
                    };
                    if field != &field.to_ascii_uppercase() {
                        return Err(Anomaly::from_code(rtdb_lang::errors::INVALID_FIELD, "EXTRACT field names must be uppercase"));
                    }
                    if field == "EPOCH" && source.legs().iter().any(|ty| {
                        matches!(ty, LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli))
                    }) {
                        return Err(Anomaly::from_code(rtdb_lang::errors::INVALID_FIELD,
                            format!("EXTRACT {field} is unsupported for {source:?}")));
                    }
                    if !matches!(field.as_str(), "EPOCH" | "NANOSECOND" | "NANOSECONDS") {
                        return Self::cast(
                            Self::Call { dispatch, args, return_type },
                            rtdb_lang::CastTarget::fixed(LogicalType::Scalar(ScalarType::I32)),
                        );
                    }
                }
                Ok(Self::Call { dispatch, args, return_type })
            },
            Selected::Effect { .. } => Err(Anomaly::from_code(crate::errors::EFFECT_IN_EXPRESSION, format!("Effect callable '{}' cannot appear inside a scalar expression", id.canonical_name()))),
        }
    }

    /// A fixed-scale decimal ROUND is the exact decimal rescaling operation.
    /// The decimal that a ROUND of exact numbers gives. None where the catalogue names the type: for one decimal without a
    /// scale, and where the source can hold a DOUBLE.
    fn decimal_round_target(args: &[Self], source: &LogicalType) -> Result<Option<rtdb_lang::CastTarget>> {
        let mut shapes = Vec::new();
        let mut decimals = 0;
        for leg in source.legs().into_iter().filter(|leg| *leg != LogicalType::Null) {
            shapes.push(match leg {
                LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }) => {
                    decimals += 1;
                    (precision, scale, bit_width)
                }
                LogicalType::Scalar(ScalarType::I8 | ScalarType::U8) => (3, 0, 128),
                LogicalType::Scalar(ScalarType::I16 | ScalarType::U16) => (5, 0, 128),
                LogicalType::Scalar(ScalarType::I32 | ScalarType::U32) => (10, 0, 128),
                LogicalType::Scalar(ScalarType::I64) => (19, 0, 128),
                LogicalType::Scalar(ScalarType::U64) => (20, 0, 128),
                _ => return Ok(None),
            });
        }
        if shapes.is_empty() || args.len() == 1 && decimals == shapes.len() { return Ok(None); }
        let scale = match args {
            [_] => Some(0),
            [_, Self::Literal(scale)] => rtdb_value::numeric::integer(scale),
            _ => None,
        };
        let scale = scale.ok_or_else(|| Anomaly::from_code(crate::errors::TYPE_ERROR,
            "ROUND of an exact number requires an integer literal scale"))?;
        let scale = i32::try_from(scale).map_err(|_| {
            Anomaly::from_code(OVERFLOW_ERROR, "ROUND scale exceeds signed 32 bits")
        })?;
        let (precision, bit_width) = match shapes.as_slice() {
            [(precision, _, bit_width)] => (*precision, *bit_width),
            // Room for the digits of each type before the point, and for the places of the result.
            _ => {
                let digits = shapes.iter()
                    .map(|(precision, from, _)| i64::from(*precision) + (i64::from(scale) - i64::from(*from)).max(0))
                    .max().unwrap_or(0).min(76);
                (digits as i32, if digits <= 38 { 128 } else { 256 })
            }
        };
        Ok(Some(rtdb_lang::CastTarget::Decimal {
            precision, scale, bit_width, rounding: rtdb_lang::DecimalRounding::HalfUp,
        }))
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
        Ok(Self::Cast { expr: Box::new(expr), plan })
    }

    /// Constructs an [`Expr::Cast`] deferring validation when source legs are unknown/parameters.
    pub fn cast_target(expr: Self, target: rtdb_lang::CastTarget) -> Self {
        let plan = rtdb_lang::CastPlan::deferred(&expr.data_type(), &target);
        Self::Cast { expr: Box::new(expr), plan }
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
            let left = build(clauses, count / 2)?;
            Some(Expr::binary(BinaryOp::Or, left, build(clauses, count - count / 2)?))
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
        if ![&operand, &low, &high].into_iter().all(inline) {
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

    fn data_type_at(&self, builtins: &BuiltinTypes) -> LogicalType {
        use BinaryOp as B;
        use UnaryOp as U;
        match self {
            Self::Literal(value) => value.logical_type(),
            Self::DurationLiteral(_) => LogicalType::Scalar(ScalarType::Duration(rtdb_value::logical::TimeUnit::Microsecond)),
            Self::Column { data_type, .. } | Self::Parameter { data_type, .. }
            | Self::Correlated { data_type, .. }
            | Self::Field { data_type, .. } => data_type.clone(),
            Self::Subscript { expr, index, .. } => {
                match select_subscript_with(builtins, expr, index) {
                    Ok(Selected::Compute { result_type, .. }) => result_type,
                    _ => LogicalType::Nothing,
                }
            }
            Self::Cast { plan, .. } => plan.result_type().clone(),
            Self::Call { return_type, .. } => return_type.clone(),
            Self::Unary { op: U::IsNull | U::IsNotNull | U::IsTrue | U::IsFalse | U::IsUnknown, .. } => LogicalType::Scalar(ScalarType::Bool),
            Self::Unary { op: U::Not, expr } => {
                let ty = expr.data_type_with(builtins);
                if is_null_only(&ty) { LogicalType::Null } else { boolean_type(ty.nullable()) }
            }
            Self::Unary { op: U::BitNot, expr } => {
                builtins.catalog()
                    .select_scalar(ScalarId::BitNot, &[expr.data_type_with(builtins)])
                    .ok()
                    .and_then(|s| match s { Selected::Compute { result_type, .. } => Some(result_type), _ => None })
                    .unwrap_or(LogicalType::Nothing)
            }
            Self::Unary { expr, .. } => expr.data_type_with(builtins),
            Self::Binary { op: B::IsDistinctFrom | B::IsNotDistinctFrom, left, right } => {
                let mut nullable = false;
                let right = right.data_type_with(builtins);
                for left in left.data_type_with(builtins).legs().into_iter().filter(|ty| *ty != LogicalType::Null) {
                    for right in right.legs().into_iter().filter(|ty| *ty != LogicalType::Null) {
                        nullable |= equality_nullable(&left, &right);
                    }
                }
                boolean_type(nullable)
            }
            Self::Binary { op: B::Eq | B::NotEq, left, right } => {
                let (left, right) = (left.data_type_with(builtins), right.data_type_with(builtins));
                if is_null_only(&left) || is_null_only(&right) { LogicalType::Null }
                else { boolean_type(equality_nullable(&left, &right)) }
            }
            Self::Binary { op: B::Lt | B::LtEq | B::Gt | B::GtEq, left, right } => {
                let (left, right) = (left.data_type_with(builtins), right.data_type_with(builtins));
                if is_null_only(&left) || is_null_only(&right) { LogicalType::Null }
                else { boolean_type(left.nullable() || right.nullable()) }
            }
            Self::Binary { op: B::And | B::Or, left, right } => boolean_type(left.data_type_with(builtins).nullable() || right.data_type_with(builtins).nullable()),
            Self::In { expr, values, .. } => {
                let input = expr.data_type_with(builtins);
                boolean_type(values.iter().any(|value| equality_nullable(&input, &value.data_type_with(builtins))))
            }
            Self::Like { expr, pattern, .. } => {
                let (l, r) = (expr.data_type_with(builtins), pattern.data_type_with(builtins));
                if is_null_only(&l) || is_null_only(&r) { LogicalType::Null }
                else { boolean_type(l.nullable() || r.nullable()) }
            }
            Self::Binary { op: B::Concat, left, right } =>
                LogicalType::join_all(&concatenated(builtins, &left.data_type_with(builtins), &right.data_type_with(builtins)).0),
            Self::Binary { op, left, right } => {
                let (left, right) = (left.data_type_with(builtins), right.data_type_with(builtins));
                let result = arithmetic_type_with(builtins, *op, &left, &right);
                if left.nullable() || right.nullable() { result.maybe() } else { result }
            }
            Self::Case { branches, otherwise } | Self::SimpleCase { branches, otherwise, .. } => {
                let types: Vec<_> = branches.iter().map(|(_, value)| value.data_type_with(builtins)).chain([otherwise.data_type_with(builtins)]).collect();
                LogicalType::join_all(&types)
            }
            Self::Between { operand,low,high,.. } => boolean_type(operand.data_type_with(builtins).nullable() || low.data_type_with(builtins).nullable() || high.data_type_with(builtins).nullable()),
            Self::Coalesce(args) => rtdb_lang::types::coalesce_type(args.iter().map(|arg| arg.data_type_with(builtins))),
            Self::List(args) => {
                let types: Vec<_> = args.iter().map(|arg| arg.data_type_with(builtins)).collect();
                LogicalType::list(LogicalType::join_all(&types))
            }
            Self::Struct(fields) => LogicalType::Struct(fields.iter().map(|(name, expr)| (name.clone(), expr.data_type_with(builtins))).collect()),
            Self::RowCopy(fields) => LogicalType::Struct(fields.iter().map(|field| (field.name.clone(), field.data_type.clone())).collect()),
        }
    }

    pub fn children(&self) -> Vec<&Self> {
        match self {
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::Field { expr, .. } => vec![expr],
            Self::Binary { left, right, .. } => vec![left, right],
            Self::Call { args, .. } | Self::Coalesce(args) | Self::List(args) => args.iter().collect(),
            Self::Case { branches, otherwise } => branches.iter().flat_map(|(condition, value)| [condition, value]).chain([otherwise.as_ref()]).collect(),
            Self::Between { operand,low,high,.. } => vec![operand,low,high],
            Self::SimpleCase { operand, branches, otherwise } => std::iter::once(operand.as_ref()).chain(branches.iter().flat_map(|(candidate, value)| [candidate, value])).chain([otherwise.as_ref()]).collect(),
            Self::Subscript { expr, index, .. } => vec![expr, index],
            Self::Struct(fields) => fields.iter().map(|(_, value)| value).collect(),
            Self::In { expr, values, .. } => std::iter::once(expr.as_ref()).chain(values).collect(),
            Self::Like { expr, pattern, .. } => vec![expr, pattern],
            Self::Literal(_) | Self::DurationLiteral(_) | Self::Column { .. } | Self::Parameter { .. } | Self::Correlated { .. } | Self::RowCopy(_) => vec![],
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

    fn for_each_child_rev<'a>(&'a self, f: &mut impl FnMut(&'a Self)) {
        match self {
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::Field { expr, .. } => f(expr),
            Self::Binary { left, right, .. } => {
                f(right);
                f(left);
            }
            Self::Call { args, .. } | Self::Coalesce(args) | Self::List(args) => {
                for arg in args.iter().rev() {
                    f(arg);
                }
            }
            Self::Case { branches, otherwise } => {
                f(otherwise);
                for (condition, value) in branches.iter().rev() {
                    f(value);
                    f(condition);
                }
            }
            Self::Between { operand, low, high, .. } => {
                f(high);
                f(low);
                f(operand);
            }
            Self::SimpleCase { operand, branches, otherwise } => {
                f(otherwise);
                for (candidate, value) in branches.iter().rev() {
                    f(value);
                    f(candidate);
                }
                f(operand);
            }
            Self::Subscript { expr, index, .. } => {
                f(index);
                f(expr);
            }
            Self::Struct(fields) => {
                for (_, value) in fields.iter().rev() {
                    f(value);
                }
            }
            Self::In { expr, values, .. } => {
                for value in values.iter().rev() {
                    f(value);
                }
                f(expr);
            }
            Self::Like { expr, pattern, .. } => {
                f(pattern);
                f(expr);
            }
            Self::Literal(_) | Self::DurationLiteral(_) | Self::Column { .. } | Self::Parameter { .. } | Self::Correlated { .. } | Self::RowCopy(_) => {}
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
        while let Some(expression) = if !spill.is_empty() {
            spill.pop()
        } else if len > 0 {
            len -= 1;
            stack[len].take()
        } else {
            None
        } {
            f(expression);
            expression.for_each_child_rev(&mut |child| {
                if spill.is_empty() && len < INLINE {
                    stack[len] = Some(child);
                    len += 1;
                } else {
                    spill.push(child);
                }
            });
        }
    }

    /// Visits original subexpressions before applying each rewrite.
    /// A replacement expression is not traversed during the same pass.
    pub fn rewrite(&mut self, rewrite: &mut impl FnMut(&mut Self)) {
        match self {
            Self::Unary { expr, .. } | Self::Cast { expr, .. } | Self::Field { expr, .. } => expr.rewrite(rewrite),
            Self::Binary { left, right, .. } => {
                left.rewrite(rewrite);
                right.rewrite(rewrite);
            }
            Self::Call { args, .. } | Self::Coalesce(args) | Self::List(args) => {
                for arg in args { arg.rewrite(rewrite); }
            }
            Self::Case { branches, otherwise } => {
                for (condition, value) in branches {
                    condition.rewrite(rewrite);
                    value.rewrite(rewrite);
                }
                otherwise.rewrite(rewrite);
            }
            Self::SimpleCase { operand, branches, otherwise } => {
                operand.rewrite(rewrite);
                for (candidate, value) in branches {
                    candidate.rewrite(rewrite);
                    value.rewrite(rewrite);
                }
                otherwise.rewrite(rewrite);
            }
            Self::Between { operand, low, high, .. } => {
                operand.rewrite(rewrite);
                low.rewrite(rewrite);
                high.rewrite(rewrite);
            }
            Self::Subscript { expr, index, .. } => {
                expr.rewrite(rewrite);
                index.rewrite(rewrite);
            }
            Self::Struct(fields) => {
                for (_, value) in fields { value.rewrite(rewrite); }
            }
            Self::In { expr, values, .. } => {
                expr.rewrite(rewrite);
                for value in values { value.rewrite(rewrite); }
            }
            Self::Like { expr, pattern, .. } => {
                expr.rewrite(rewrite);
                pattern.rewrite(rewrite);
            }
            Self::Literal(_) | Self::DurationLiteral(_) | Self::Column { .. } | Self::Parameter { .. } | Self::Correlated { .. } | Self::RowCopy(_) => {}
        }
        rewrite(self);
    }

    pub fn parameter_count(&self) -> usize {
        let mut count = 0;
        self.visit(&mut |expr| { if let Self::Parameter { index, .. } = expr { count = count.max(index.saturating_add(1)); } });
        count
    }

    pub fn validate_columns(&self, columns: &BTreeSet<ColumnId>) -> Result<()> {
        self.validate_columns_with(|id| columns.contains(&id))
    }

    pub fn validate_columns_with(&self, contains: impl Fn(ColumnId) -> bool) -> Result<()> {
        let builtins = &BuiltinTypes::default();
        validate_equality_expression_with(self, builtins)?;
        let mut missing: Option<ColumnId> = None;
        self.visit(&mut |expr| {
            if missing.is_some() {
                return;
            }
            match expr {
                Self::Column { id, .. } if !contains(*id) => {
                    missing = Some(*id);
                }
                Self::RowCopy(fields) => {
                    if let Some(field) = fields.iter().find(|field| !contains(field.id)) {
                        missing = Some(field.id);
                    }
                }
                _ => {}
            }
        });
        if let Some(missing) = missing {
            return Err(Anomaly::from_code(crate::errors::UNBOUND_COLUMN, format!("Column {} is outside the input schema", missing.0)));
        }
        let mut failure = None;
        self.visit(&mut |expr| {
            if let Self::RowCopy(fields) = expr {
                let mut names = BTreeSet::new();
                if fields.iter().any(|field| !names.insert(&field.name)) {
                    failure = Some(Anomaly::from_code(crate::errors::DUPLICATE_RECORD_FIELD, "Raw record fields must have unique names"));
                }
            }
            if let Self::Binary { op, left, right } = expr {
                let is_order = matches!(op, BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq);
                if is_order || is_catalogued(*op) {
                    let (left, right) = (left.data_type_with(builtins), right.data_type_with(builtins));
                    if is_order {
                        if let Err(error) = rtdb_lang::validate_predicate_comparison_types(&left, &right) {
                            failure = Some(error);
                        }
                    }
                    if let Err(error) = check_operator(builtins, *op, &left, &right) {
                        failure = Some(error);
                    }
                }
            }
            if let Self::Between { operand, low, high, .. } = expr {
                for bound in [low, high] {
                    if let Err(error) = rtdb_lang::validate_predicate_comparison_types(&operand.data_type_with(builtins), &bound.data_type_with(builtins)) {
                        failure = Some(error);
                    }
                }
            }
            if let Self::Unary { op: op @ (UnaryOp::BitNot | UnaryOp::Negate), expr } = expr
                && let Err(error) = check_unary_operator(builtins, *op, &expr.data_type_with(builtins))
            {
                failure = Some(error);
            }
            if let Self::Like { expr, pattern, case_insensitive, .. } = expr {
                let id = if *case_insensitive { ScalarId::Ilike } else { ScalarId::Like };
                if let Err(error) = builtins.catalog().select_scalar(id, &[expr.data_type_with(builtins), pattern.data_type_with(builtins)]) {
                    failure = Some(error);
                }
            }
            if let Self::Subscript { expr, index, .. } = expr {
                if let Err(error) = select_subscript_with(builtins, expr, index) {
                    failure = Some(error);
                }
            }
        });
        if let Some(error) = failure { return Err(error); }
        Ok(())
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

fn validate_equality_expression_with(expr: &Expr, builtins: &BuiltinTypes) -> Result<()> {
    let mut failure = None;
    expr.visit(&mut |node| {
        if failure.is_some() { return; }
        match node {
            Expr::Binary { op: BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom, left, right } => {
                if let Err(e) = rtdb_lang::validate_equality_types(&left.data_type_with(builtins), &right.data_type_with(builtins)) { failure = Some(e); }
            }
            Expr::SimpleCase { operand, branches, .. } => {
                let op_ty = operand.data_type_with(builtins);
                for (cand, _) in branches {
                    if let Err(e) = rtdb_lang::validate_equality_types(&op_ty, &cand.data_type_with(builtins)) { failure = Some(e); return; }
                }
            }
            Expr::In { expr, values, .. } => {
                let ty = expr.data_type_with(builtins);
                for v in values {
                    if let Err(e) = rtdb_lang::validate_equality_types(&ty, &v.data_type_with(builtins)) { failure = Some(e); return; }
                }
            }
            Expr::Call { dispatch, args, .. }
                if matches!(dispatch.scalar_id(), ScalarId::NullEq | ScalarId::DistinctFrom | ScalarId::Nullif) =>
            {
                if let [left, right] = args.as_slice()
                    && let Err(e) = rtdb_lang::validate_equality_types(&left.data_type_with(builtins), &right.data_type_with(builtins)) { failure = Some(e); }
            }
            _ => (),
        }
    });
    match failure {
        Some(err) => Err(err),
        None => Ok(()),
    }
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
            rtdb_value::zone::ZoneId::parse(zone)?;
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
    if matches!(operand, Expr::Literal(_) | Expr::Parameter { .. } | Expr::Cast { .. }) { return Ok(operand); }
    let mut legs = operand.data_type().legs().into_iter().filter(|leg| *leg != LogicalType::Null);
    match (legs.next(), legs.next()) {
        (Some(ty @ LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32)), None) =>
            Expr::cast(operand, rtdb_lang::CastTarget::fixed(ty)),
        _ => Ok(operand),
    }
}

/// Refuses `||`, a bitwise operator or one of arithmetic that nothing computes for these types.
fn check_operator(builtins: &BuiltinTypes, op: BinaryOp, left: &LogicalType, right: &LogicalType) -> Result<()> {
    if let Some(op) = arithmetic_of(op) { return check_arithmetic(op, left, right); }
    if op == BinaryOp::Concat {
        return match concatenated(builtins, left, right) {
            (types, Some(refused)) if types.iter().all(|ty| *ty == LogicalType::Null) => Err(refused),
            _ => Ok(()),
        };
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

/// Refuses an operator that nothing computes for any row: no pair of types of its operands is in the table of
/// `rtdb_lang::arithmetic_scalar`, or a decimal and another exact number have no type for their result. An operand of an
/// unknown type or of NULL alone refuses nothing.
fn check_arithmetic(op: Arithmetic, left: &LogicalType, right: &LogicalType) -> Result<()> {
    let right_legs = right.legs();
    let (mut computed, mut refused) = (false, None);
    for left in left.legs() {
        for right in &right_legs {
            match (&left, right) {
                (LogicalType::Null, _) | (_, LogicalType::Null) => {}
                (LogicalType::Scalar(one), LogicalType::Scalar(other)) => {
                    if rtdb_lang::arithmetic_scalar(op, one, other).is_some() {
                        computed = true;
                    } else if rtdb_lang::is_numeric_scalar(one) && rtdb_lang::is_numeric_scalar(other) {
                        return Err(decimal_scale_error());
                    } else {
                        refused = Some((left.clone(), right.clone()));
                    }
                }
                (LogicalType::List { kind: ListKind::TimestampTzRange, .. }, LogicalType::List { kind: ListKind::TimestampTzRange, .. })
                    if op == Arithmetic::Multiply => computed = true,
                _ => refused = Some((left.clone(), right.clone())),
            }
        }
    }
    match refused {
        Some((left, right)) if !computed => Err(Anomaly::from_code(
            rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, format!("The operator {op:?} does not take {left:?} and {right:?}"),
        )),
        _ => Ok(()),
    }
}

fn equality_nullable(left: &LogicalType, right: &LogicalType) -> bool {
    if left.nullable() || right.nullable() { return true; }
    if matches!(left, LogicalType::Scalar(_)) || matches!(right, LogicalType::Scalar(_)) {
        return false;
    }
    left.legs().iter().any(|left| right.legs().iter().any(|right| match (left, right) {
        (LogicalType::Struct(left), LogicalType::Struct(right)) => left.keys().eq(right.keys()),
        (LogicalType::List { kind: rtdb_value::logical::ListKind::List | rtdb_value::logical::ListKind::FixedSizeList(_), .. },
         LogicalType::List { kind: rtdb_value::logical::ListKind::List | rtdb_value::logical::ListKind::FixedSizeList(_), .. }) => true,
        _ => false,
    }))
}

fn arithmetic_type_with(builtins: &BuiltinTypes, op: BinaryOp, left: &LogicalType, right: &LogicalType) -> LogicalType {
    if let Some(id) = bitwise_scalar_id(op) {
        return builtins.catalog()
            .select_scalar(id, &[left.clone(), right.clone()])
            .ok()
            .and_then(|s| match s { Selected::Compute { result_type, .. } => Some(result_type), _ => None })
            .unwrap_or(LogicalType::Nothing);
    }
    let arithmetic = arithmetic_of(op);
    let mut results = Vec::new();
    for left in left.legs() {
        for right in right.legs() {
            if left == LogicalType::Null || right == LogicalType::Null {
                results.push(LogicalType::Null);
                continue;
            }
            if op == BinaryOp::Multiply
                && matches!(&left, LogicalType::List { kind: ListKind::TimestampTzRange, .. })
                && matches!(&right, LogicalType::List { kind: ListKind::TimestampTzRange, .. })
            {
                results.push(left.clone().maybe());
                continue;
            }
            // A row that holds a pair that nothing computes is refused, so the pair adds nothing to the type. `check_arithmetic`
            // refuses the operator where no other pair is left, and always where two numbers have no type for their result.
            if let (Some(op), LogicalType::Scalar(one), LogicalType::Scalar(other)) = (arithmetic, &left, &right)
                && let Some(result) = rtdb_lang::arithmetic_scalar(op, one, other)
            {
                results.push(LogicalType::Scalar(result));
            }
        }
    }
    LogicalType::join_all(&results)
}
