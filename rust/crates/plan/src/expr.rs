use crate::BuiltinFunction as B;
use rtdb_value::{error::{Anomaly, Result}, ordered::OrderedSet, logical::{LogicalType, ScalarType}, value::Value};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnaryOp { Negate, Not, BitNot, IsNull, IsNotNull, IsTrue, IsFalse, IsUnknown }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Expr {
    Literal(Value),
    Column { id: ColumnId, data_type: LogicalType },
    Parameter { index: usize, data_type: LogicalType },
    Correlated { depth: usize, id: ColumnId, data_type: LogicalType },
    Unary { op: UnaryOp, expr: Box<Expr> },
    Binary { op: BinaryOp, left: Box<Expr>, right: Box<Expr> },
    Call { name: crate::FunctionId, args: Vec<Expr>, return_type: LogicalType },
    Cast { expr: Box<Expr>, target: crate::CastTarget },
    Case { branches: Vec<(Expr, Expr)>, otherwise: Box<Expr> },
    /// Evaluates the operand once before testing ordered equality alternatives, including a null operand.
    SimpleCase { operand: Box<Expr>, branches: Vec<(Expr, Expr)>, otherwise: Box<Expr> },
    /// Binds a complex operand once before short-circuiting the ordered bound checks.
    Between { operand: Box<Expr>,low: Box<Expr>,high: Box<Expr>,symmetric: bool },
    Coalesce(Vec<Expr>),
    Field { expr: Box<Expr>, name: String, data_type: LogicalType },
    Subscript { expr: Box<Expr>, index: Box<Expr>, data_type: LogicalType },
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

impl Expr {
    pub fn call(name: crate::FunctionId, args: Vec<Expr>) -> Result<Self> {
        let return_type = name.signature_with_args(&args)?;
        Ok(Self::Call { name, args, return_type })
    }

    /// Reports the worst [`rtdb_lang::Volatility`] across this expression tree (Pass I §3.4).
    pub fn volatility(&self) -> rtdb_lang::Volatility {
        let mut level = rtdb_lang::Volatility::Immutable;
        self.visit(&mut |expr| match expr {
            Self::Call { name, .. } => {
                if matches!(name.builtin(), Some(crate::BuiltinFunction::Random | crate::BuiltinFunction::GenRandomUuid | crate::BuiltinFunction::Sleep)) {
                    level = level.combine(rtdb_lang::Volatility::Volatile);
                } else if crate::temporal_functions::clock(name) {
                    level = level.combine(rtdb_lang::Volatility::Stable);
                }
            }
            Self::Cast { expr, target } => {
                if target.requires_current_time(&expr.data_type()) {
                    level = level.combine(rtdb_lang::Volatility::Stable);
                }
            }
            _ => (),
        });
        level
    }

    /// Reports whether an evaluated branch can suspend; unused branches still determine this capability.
    pub fn requires_suspension(&self) -> bool {
        let mut required = false;
        self.visit(&mut |expr| { if let Self::Call { name, .. } = expr { required |= name.is(crate::BuiltinFunction::Sleep); } });
        required
    }
    /// Reports calls whose repeated evaluation can change their result or produce a delay.
    /// Submission-time expansion and independently evaluated pruning keys must not pre-evaluate these calls.
    pub fn is_volatile(&self) -> bool {
        let mut volatile = false;
        self.visit(&mut |expr| { if let Self::Call { name, .. } = expr { volatile |= matches!(name.builtin(), Some(crate::BuiltinFunction::Random | crate::BuiltinFunction::Sleep)); } });
        volatile
    }
    pub fn requires_current_time(&self) -> bool {
        let mut required = false;
        self.visit(&mut |expr| match expr {
            Self::Cast { expr, target } => required |= target.requires_current_time(&expr.data_type()),
            Self::Call { name, .. } => required |= crate::temporal_functions::clock(name),
            _ => (),
        });
        required
    }
    pub fn column(id: ColumnId, data_type: LogicalType) -> Self { Self::Column { id, data_type } }
    pub fn binary(op: BinaryOp, left: Self, right: Self) -> Self { Self::Binary { op, left: Box::new(left), right: Box::new(right) } }
    pub fn unary(op: UnaryOp, expr: Self) -> Self { Self::Unary { op, expr: Box::new(expr) } }

    /// Lowers BETWEEN, retaining inline comparisons for literal and input references used by pruning.
    /// Other operands are bound exactly once, including null-producing operands.
    pub fn between(operand: Self,low: Self,high: Self,symmetric: bool) -> Self {
        if !matches!(operand,Self::Literal(_) | Self::Column {..} | Self::Parameter {..} | Self::Correlated {..}) {
            return Self::Between { operand: Box::new(operand),low: Box::new(low),high: Box::new(high),symmetric };
        }
        let forward = Self::binary(BinaryOp::And,Self::binary(BinaryOp::GtEq,operand.clone(),low.clone()),Self::binary(BinaryOp::LtEq,operand.clone(),high.clone()));
        if symmetric { Self::binary(BinaryOp::Or,forward,Self::binary(BinaryOp::And,Self::binary(BinaryOp::GtEq,operand.clone(),high),Self::binary(BinaryOp::LtEq,operand,low))) }
        else { forward }
    }

    pub fn data_type(&self) -> LogicalType {
        stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || self.data_type_at())
    }
    fn data_type_at(&self) -> LogicalType {
        use BinaryOp as B;
        use UnaryOp as U;
        match self {
            Self::Literal(value) => value.logical_type(),
            Self::DurationLiteral(_) => LogicalType::Scalar(ScalarType::Duration(rtdb_value::logical::TimeUnit::Microsecond)),
            Self::Column { data_type, .. } | Self::Parameter { data_type, .. }
            | Self::Correlated { data_type, .. }
            | Self::Field { data_type, .. } => data_type.clone(),
            Self::Subscript { expr, index, .. } => crate::BuiltinFunction::Nth.signature(&[expr.data_type(), index.data_type()]).unwrap_or(LogicalType::Nothing),
            Self::Cast { expr, target } => target.result_type(&expr.data_type()),
            Self::Call { return_type, .. } => return_type.clone(),
            Self::Unary { op: U::IsNull | U::IsNotNull | U::IsTrue | U::IsFalse | U::IsUnknown, .. } => LogicalType::Scalar(ScalarType::Bool),
            Self::Unary { op: U::Not, expr } => {
                let ty = expr.data_type();
                if is_null_only(&ty) { LogicalType::Null } else { boolean_type(ty.nullable()) }
            }
            Self::Unary { op: U::BitNot, expr } => crate::BuiltinFunction::BitNot.signature(&[expr.data_type()]).unwrap_or(LogicalType::Nothing),
            Self::Unary { expr, .. } => expr.data_type(),
            Self::Binary { op: B::IsDistinctFrom | B::IsNotDistinctFrom, left, right } => {
                let mut nullable = false;
                for left in left.data_type().legs().into_iter().filter(|ty| *ty != LogicalType::Null) {
                    for right in right.data_type().legs().into_iter().filter(|ty| *ty != LogicalType::Null) {
                        nullable |= equality_nullable(&left, &right);
                    }
                }
                boolean_type(nullable)
            }
            Self::Binary { op: B::Eq | B::NotEq, left, right } => {
                let (left, right) = (left.data_type(), right.data_type());
                if is_null_only(&left) || is_null_only(&right) { LogicalType::Null }
                else { boolean_type(equality_nullable(&left, &right)) }
            }
            Self::Binary { op: B::Lt | B::LtEq | B::Gt | B::GtEq, left, right } => {
                let (left, right) = (left.data_type(), right.data_type());
                if is_null_only(&left) || is_null_only(&right) { LogicalType::Null }
                else { boolean_type(left.nullable() || right.nullable()) }
            }
            Self::Binary { op: B::And | B::Or, left, right } => boolean_type(left.data_type().nullable() || right.data_type().nullable()),
            Self::In { expr, values, .. } => boolean_type(values.iter().any(|value| equality_nullable(&expr.data_type(), &value.data_type()))),
            Self::Like { expr, pattern, case_insensitive,.. } => (if *case_insensitive { crate::BuiltinFunction::Ilike } else { crate::BuiltinFunction::Like }).signature(&[expr.data_type(),pattern.data_type()]).unwrap_or(LogicalType::Nothing),
            Self::Binary { op: B::Concat, left, right } => {
                let mut results = Vec::new();
                for left in left.data_type().legs() {
                    for right in right.data_type().legs() {
                        results.push(match (&left, &right) {
                            (LogicalType::Null, _) | (_, LogicalType::Null) => LogicalType::Null,
                            (LogicalType::Scalar(ScalarType::Binary), LogicalType::Scalar(ScalarType::Binary)) => LogicalType::Scalar(ScalarType::Binary),
                            (LogicalType::List { kind: rtdb_value::logical::ListKind::List, element: left }, LogicalType::List { kind: rtdb_value::logical::ListKind::List, element: right }) => LogicalType::list(left.join(right)),
                            _ => LogicalType::Scalar(ScalarType::Utf8),
                        });
                    }
                }
                LogicalType::join_all(&results)
            }
            Self::Binary { op, left, right } => {
                let types = [left.data_type(), right.data_type()];
                let result = arithmetic_type(*op, &types[0], &types[1]);
                if types.iter().any(LogicalType::nullable) { result.maybe() } else { result }
            }
            Self::Case { branches, otherwise } | Self::SimpleCase { branches, otherwise, .. } => {
                let types: Vec<_> = branches.iter().map(|(_, value)| value.data_type()).chain([otherwise.data_type()]).collect();
                LogicalType::join_all(&types)
            }
            Self::Between { operand,low,high,.. } => boolean_type(operand.data_type().nullable() || low.data_type().nullable() || high.data_type().nullable()),
            Self::Coalesce(args) => {
                let types: Vec<_> = args.iter().map(Self::data_type).collect();
                LogicalType::join_all(&types)
            }
            Self::List(args) => {
                let types: Vec<_> = args.iter().map(Self::data_type).collect();
                LogicalType::list(LogicalType::join_all(&types))
            }
            Self::Struct(fields) => LogicalType::Struct(fields.iter().map(|(name, expr)| (name.clone(), expr.data_type())).collect()),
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

    /// Visits this expression and its subexpressions in pre-order, without recursing on the stack.
    pub fn visit(&self, f: &mut impl FnMut(&Self)) {
        let mut pending = vec![self];
        while let Some(expression) = pending.pop() {
            f(expression);
            pending.extend(expression.children().into_iter().rev());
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
        crate::validate_equality_expression(self)?;
        if let Some(missing) = self.referenced_columns().difference(columns).next() {
            return Err(Anomaly::fault("rtdb.plan/unbound-column", format!("Column {} is outside the input schema", missing.0)));
        }
        let mut failure = None;
        self.visit(&mut |expr| {
            if let Self::RowCopy(fields) = expr {
                let mut names = BTreeSet::new();
                if fields.iter().any(|field| !names.insert(&field.name)) {
                    failure = Some(Anomaly::fault("rtdb.plan/duplicate-record-field", "Raw record fields must have unique names"));
                }
            }
            if let Self::Binary { op, left, right } = expr {
                if matches!(op,BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq) { if let Err(error) = crate::validate_ordered_predicate_types(&left.data_type(),&right.data_type()) { failure = Some(error); } }
                if let Some(function) = crate::bitwise::binary_function(*op) {
                    if let Err(error) = function.signature(&[left.data_type(), right.data_type()]) { failure = Some(error); }
                }
                for left in left.data_type().legs() { for right in right.data_type().legs() {
                    if let (LogicalType::Scalar(ScalarType::Decimal { scale: left, .. }), LogicalType::Scalar(ScalarType::Decimal { scale: right, .. })) = (&left, &right) {
                        if let Err(error) = decimal_arithmetic_scale(*op, *left, *right) { failure = Some(error); }
                    }
                } }
            }
            if let Self::Between { operand,low,high,.. } = expr {
                for bound in [low,high] { if let Err(error) = crate::validate_ordered_predicate_types(&operand.data_type(),&bound.data_type()) { failure = Some(error); } }
            }
            if let Self::Unary { op: UnaryOp::BitNot, expr } = expr {
                if let Err(error) = B::BitNot.signature(&[expr.data_type()]) { failure = Some(error); }
            }
            if let Self::Like { expr,pattern,case_insensitive,.. } = expr {
                if let Err(error) = (if *case_insensitive { B::Ilike } else { B::Like }).signature(&[expr.data_type(),pattern.data_type()]) { failure = Some(error); }
            }
            if let Self::Subscript { expr, index, .. } = expr {
                if let Err(error) = B::Nth.signature(&[expr.data_type(), index.data_type()]) { failure = Some(error); }
            }
            if let Self::Call { name, args, .. } = expr { if let Err(error) = name.signature_with_args(args) { failure = Some(error); } }
        });
        if let Some(error) = failure { return Err(error); }
        Ok(())
    }
}

/// Returns a struct field's type, nullable Transit for Transit objects, and Null for absent or unsupported fields.
/// Field spelling is used directly; callers perform their frontend's name normalization first.
pub fn field_type(source: &LogicalType, name: &str) -> LogicalType {
    LogicalType::join_all(&source.legs().into_iter().map(|ty| match ty {
        LogicalType::Struct(fields) => fields.get(name).cloned().unwrap_or(LogicalType::Null),
        LogicalType::Scalar(ScalarType::Transit) => LogicalType::Scalar(ScalarType::Transit).maybe(),
        _ => LogicalType::Null,
    }).collect::<Vec<_>>())
}

pub(crate) fn is_null_only(ty: &LogicalType) -> bool {
    *ty == LogicalType::Null || ty.legs() == OrderedSet::from([LogicalType::Null])
}

pub(crate) fn decimal_scale_error() -> Anomaly { Anomaly::incorrect("xtdb.expression/overflow-error", "Decimal scale exceeds signed 32 bits") }

fn boolean_type(nullable: bool) -> LogicalType {
    let ty = LogicalType::Scalar(ScalarType::Bool);
    if nullable { ty.maybe() } else { ty }
}

/// Returns the decimal arithmetic scale, rejecting results outside signed 32 bits before coefficient evaluation.
/// Multiplication uses `left + right`, division uses `max(6, left + right + 1)`, and other operators use `max(left, right)`.
pub fn decimal_arithmetic_scale(op: BinaryOp, left: i32, right: i32) -> Result<i32> {
    let scale = match op {
        BinaryOp::Multiply => i64::from(left) + i64::from(right),
        BinaryOp::Divide => 6.max(i64::from(left) + i64::from(right) + 1),
        _ => i64::from(left.max(right)),
    };
    i32::try_from(scale).map_err(|_| decimal_scale_error())
}

fn equality_nullable(left: &LogicalType, right: &LogicalType) -> bool {
    if left.nullable() || right.nullable() { return true; }
    left.legs().iter().any(|left| right.legs().iter().any(|right| match (left, right) {
        (LogicalType::Struct(left), LogicalType::Struct(right)) => left.keys().eq(right.keys()),
        (LogicalType::List { kind: rtdb_value::logical::ListKind::List | rtdb_value::logical::ListKind::FixedSizeList(_), .. },
         LogicalType::List { kind: rtdb_value::logical::ListKind::List | rtdb_value::logical::ListKind::FixedSizeList(_), .. }) => true,
        _ => false,
    }))
}

pub fn arithmetic_type(op: BinaryOp, left: &LogicalType, right: &LogicalType) -> LogicalType {
    if let Some(function) = crate::bitwise::binary_function(op) { return function.signature(&[left.clone(), right.clone()]).unwrap_or(LogicalType::Nothing); }
    let mut results = Vec::new();
    for left in left.legs() {
        for right in right.legs() {
            if left == LogicalType::Null || right == LogicalType::Null {
                results.push(LogicalType::Null);
                continue;
            }
            if op == BinaryOp::Multiply && crate::period::is_range(&left) && crate::period::is_range(&right) {
                results.push(left.clone().maybe());
                continue;
            }
            if let (LogicalType::Scalar(left), LogicalType::Scalar(right)) = (&left, &right) {
                if let Some(result) = crate::temporal_arithmetic_type(op, left, right) {
                    results.push(LogicalType::Scalar(result));
                    continue;
                }
            }
            let decimal_parts = |ty: &LogicalType| match ty {
                LogicalType::Scalar(ScalarType::Decimal { precision, scale, .. }) => Some((*precision, *scale)),
                LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => Some((32, 0)),
                _ => None,
            };
            let has_decimal = [&left, &right].iter().any(|ty| matches!(ty, LogicalType::Scalar(ScalarType::Decimal { .. })));
            let result = if op == BinaryOp::Modulo { LogicalType::least_upper_bound(&[left.clone(), right.clone()]) } else if has_decimal {
                if let (Some((lp, ls)), Some((rp, rs))) = (decimal_parts(&left), decimal_parts(&right)) {
                    let precision = if lp <= 32 && rp <= 32 { 32 } else { 64 };
                    decimal_arithmetic_scale(op, ls, rs).ok().map(|scale| LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width: if precision <= 32 { 128 } else { 256 } }))
                } else { LogicalType::least_upper_bound(&[left.clone(), right.clone()]) }
            } else { LogicalType::least_upper_bound(&[left.clone(), right.clone()]) };
            results.push(result.unwrap_or_else(|| left.join(&right)));
        }
    }
    LogicalType::join_all(&results)
}
