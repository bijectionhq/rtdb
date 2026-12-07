use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{
    AggregateExpr, AggregateFunction, BinaryOp, BuiltinFunction as B, CastTarget, Expr, Field, FunctionId,
    PercentileFraction, PercentileKind, Relation, Schema, SortExpr, SqlNotice, UnaryOp, Unresolved,
};
use rtdb_sql_syntax::{Span, ast};
use rtdb_value::{
    error::Result,
    logical::{LogicalType, ScalarType},
    value::Value,
};

use crate::PrepareOptions;
use crate::bind::{error, grammar_rejected, identifier, identifiers, ordinal, unsupported};
use crate::column_bindings::{ColumnBindings, HiddenColumn};
use crate::literal_admission::LiteralAdmission;
use crate::plan_ids::PlanIds;
use crate::planning_diagnostic::PlanningReport;
use crate::subquery::{ExpressionInput, ExpressionScope, SubqueryValue, negated_operator};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ReplacementKey {
    Expression(String),
    Aggregate(Span),
}
pub(crate) type Replacements = BTreeMap<ReplacementKey, Field>;

pub(crate) trait BindQuery<'input> {
    fn bind_query(&mut self, expressions: &mut ExpressionState<'input>, query: &ast::Query) -> Result<Arc<Relation>>;
}

pub(crate) struct ExpressionState<'a> {
    source: &'a str,
    cast_timezone: Option<&'a str>,
    options: &'a PrepareOptions,
    pub(crate) columns: ColumnBindings,
    pub(crate) ids: PlanIds,
    pub(crate) literals: LiteralAdmission,
    pub(crate) report: PlanningReport,
}

impl<'a> ExpressionState<'a> {
    pub(crate) fn new(
        source: &'a str,
        cast_timezone: Option<&'a str>,
        options: &'a PrepareOptions,
        next_parameter: usize,
    ) -> Self {
        Self {
            source,
            cast_timezone,
            options,
            columns: ColumnBindings::default(),
            ids: PlanIds::new(next_parameter),
            literals: LiteralAdmission::new(),
            report: PlanningReport::default(),
        }
    }

    pub(crate) fn source(&self) -> &'a str {
        self.source
    }
}

pub(crate) struct ExpressionBinder<'bind, 'input> {
    pub(crate) state: &'bind mut ExpressionState<'input>,
    queries: &'bind mut dyn BindQuery<'input>,
}

impl<'bind, 'input> ExpressionBinder<'bind, 'input> {
    pub(crate) fn new(state: &'bind mut ExpressionState<'input>, queries: &'bind mut dyn BindQuery<'input>) -> Self {
        Self { state, queries }
    }
}

impl ExpressionBinder<'_, '_> {
    pub(crate) fn bind_subquery(&mut self, query: &ast::Query) -> Result<Arc<Relation>> {
        self.queries.bind_query(self.state, query)
    }

    pub(crate) fn allocate_symbol(&mut self) -> Result<u64> {
        self.state.ids.allocate_symbol()
    }

    pub(crate) fn internal_field(&mut self, name: String, data_type: LogicalType) -> Result<Field> {
        let field = self.state.ids.field(name, None, data_type)?;
        self.state.columns.hide(field.id, HiddenColumn::Internal);
        Ok(field)
    }

    pub(crate) fn cast_target(&self, target: &ast::DataType) -> Result<CastTarget> {
        crate::types::cast_target(target, self.state.cast_timezone)
    }

    pub(crate) fn relational_sort_expr(
        &mut self,
        order: &ast::OrderByExpr,
        input: &mut Arc<Relation>,
        replacements: &Replacements,
    ) -> Result<SortExpr> {
        let expr = if let Some(index) = ordinal(&order.expr)? {
            input
                .schema()
                .fields()
                .get(index)
                .ok_or_else(|| error("ORDER BY position is out of range"))?
                .expression()
        } else {
            self.relational_expr(&order.expr, input, replacements)?
        };
        let descending = order.descending.unwrap_or(false);
        Ok(SortExpr { expr, descending, nulls_first: order.nulls_first.unwrap_or(descending) })
    }

    pub(crate) fn expr(&mut self, expression: &ast::Expr, schema: &Schema, replacements: &Replacements) -> Result<Expr> {
        self.expr_bound(expression, &mut ExpressionInput::Scalar(ExpressionScope::Columns(schema)), replacements)
    }

    pub(crate) fn relational_expr(
        &mut self,
        expression: &ast::Expr,
        input: &mut Arc<Relation>,
        replacements: &Replacements,
    ) -> Result<Expr> {
        self.expr_bound(expression, &mut ExpressionInput::Relational(input), replacements)
    }

    pub(crate) fn expr_bound(
        &mut self,
        expression: &ast::Expr,
        input: &mut ExpressionInput<'_>,
        replacements: &Replacements,
    ) -> Result<Expr> {
        stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || self.expr_inner(expression, input, replacements)).map_err(|anomaly| {
            if anomaly.context.contains_key("span") {
                anomaly
            } else {
                let span = expression.span;
                anomaly
                    .with_context("span", serde_json::json!({"start": span.start, "end": span.end}))
                    .with_context("position", serde_json::json!(span.start + 1))
            }
        })
    }

    fn expr_inner(
        &mut self,
        expression: &ast::Expr,
        input: &mut ExpressionInput<'_>,
        replacements: &Replacements,
    ) -> Result<Expr> {
        if matches!(expression.kind, ast::ExprKind::Call { .. }) {
            if let Some(field) = replacements.get(&ReplacementKey::Aggregate(expression.span)) {
                return Ok(field.expression());
            }
        }
        let key_text = expr_key(self.state.source, expression);
        if let Some(field) = replacements.get(&ReplacementKey::Expression(key_text)) {
            return Ok(field.expression());
        }
        let bound = match &expression.kind {
            ast::ExprKind::Subquery(query) => self.query_value(query, input, SubqueryValue::Scalar)?,
            ast::ExprKind::ArraySubquery(query) => self.query_value(query, input, SubqueryValue::Array)?,
            ast::ExprKind::NestOne(query) => self.query_value(query, input, SubqueryValue::NestOne)?,
            ast::ExprKind::NestMany(query) => self.query_value(query, input, SubqueryValue::NestMany)?,
            ast::ExprKind::Exists { subquery, negated } => {
                let expression = self.query_value(subquery, input, SubqueryValue::Exists)?;
                if *negated { Expr::unary(UnaryOp::Not, expression) } else { expression }
            }
            ast::ExprKind::InSubquery { expr, subquery, negated } => {
                self.quantified_subquery(expr, subquery, BinaryOp::Eq, *negated, input, replacements)?
            }
            ast::ExprKind::Quantified { left, op, all, right } => {
                let op = binary_operator(*op)?;
                negated_operator(op)?;
                if let ast::ExprKind::Subquery(query) = &right.kind {
                    self.quantified_subquery(
                        left,
                        query,
                        if *all { negated_operator(op)? } else { op },
                        *all,
                        input,
                        replacements,
                    )?
                } else {
                    self.quantified_array(left, right, op, *all, input, replacements)?
                }
            }
            ast::ExprKind::Niladic(niladic) => {
                if *niladic == ast::NiladicFunction::User {
                    let name = rtdb_plan::Identifier { text: "user".into(), quoted: false };
                    match input.scope().resolve(&mut self.state.columns, &mut self.state.ids, &[name])? {
                        Some(column) => column,
                        None => call(B::CurrentUser.into(), Vec::new())?,
                    }
                } else {
                    call(niladic_function(*niladic), Vec::new())?
                }
            }
            ast::ExprKind::Ident(name) => {
                let name = identifier(name);
                if let Some(function) = bare_scalar_name(&name, 1) {
                    call(function, Vec::new())?
                } else if let Some(constant) = catalog_constant(std::slice::from_ref(&name), None)? {
                    constant
                } else {
                    match input.scope().resolve(&mut self.state.columns, &mut self.state.ids, std::slice::from_ref(&name))? {
                        Some(column) => column,
                        None if name.normalized() == "user" => call(B::CurrentUser.into(), Vec::new())?,
                        None => self.state.report.missing_column(std::slice::from_ref(&name))?,
                    }
                }
            }
            ast::ExprKind::CompoundIdent(names) => {
                let names: Vec<_> = names.iter().map(identifier).collect();
                if let Some(function) = names.last().and_then(|name| bare_scalar_name(name, names.len())) {
                    call(function, Vec::new())?
                } else if let Some(constant) = catalog_constant(&names, None)? {
                    constant
                } else {
                    match input.scope().resolve(&mut self.state.columns, &mut self.state.ids, &names)? {
                        Some(column) => column,
                        None => self.state.report.missing_column(&names)?,
                    }
                }
            }
            ast::ExprKind::Parameter { index } => {
                let idx = index
                    .and_then(|one_based| one_based.checked_sub(1))
                    .ok_or_else(|| error("Invalid parameter index"))?;
                self.state.ids.parameter(
                    idx,
                    self.state
                        .options
                        .parameter_types
                        .get(&idx)
                        .cloned()
                        .unwrap_or(LogicalType::Nothing),
                )
            }
            ast::ExprKind::BinaryString { prefix, hex } => {
                if hex.len() % 2 != 0 {
                    return Err(error(format!(
                        "Cannot parse binary string expr: {prefix}('{hex}') - failed with message Odd number of characters."
                    )));
                }
                let bytes = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("validated hex digits"))
                    .collect();
                Expr::Literal(Value::Binary(bytes))
            }
            ast::ExprKind::Literal(lit) => match lit {
                ast::Literal::TypedString { data_type, value, value_span } => {
                    use crate::literal_admission::TemporalLiteralKind as Temporal;
                    match data_type {
                        ast::DataType::Date => {
                            Expr::Literal(self.state.literals.temporal(*value_span, Temporal::Date, value))
                        }
                        ast::DataType::Timestamp { precision: None, is_timestamptz: false, .. } => {
                            Expr::Literal(self.state.literals.temporal(*value_span, Temporal::Timestamp, value))
                        }
                        ast::DataType::Time { precision: None, with_time_zone: false } => {
                            let admitted = self.state.literals.temporal(*value_span, Temporal::Time, value);
                            Expr::Cast { expr: Box::new(Expr::Literal(admitted)), target: self.cast_target(data_type)? }
                        }
                        ast::DataType::Uuid => Expr::Cast {
                            expr: Box::new(Expr::Literal(Value::Utf8(value.clone()))),
                            target: self.cast_target(data_type)?,
                        },
                        ast::DataType::Uri => {
                            rtdb_value::uri::UriParts::parse(value).map_err(|failure| {
                                error(format!("Cannot parse uri: {}", failure.message.as_deref().unwrap_or("null")))
                            })?;
                            Expr::Literal(Value::Uri(value.clone()))
                        }
                        ast::DataType::Keyword => {
                            Expr::Literal(Value::Keyword(rtdb_value::id::Keyword::from_name(
                                value.strip_prefix(':').unwrap_or(value),
                            )))
                        }
                        ast::DataType::Duration(None) => Expr::DurationLiteral(
                            rtdb_value::temporal_text::DurationLiteral::parse(value).map_err(|message| {
                                error(format!("Cannot parse duration: {value} - failed with message {message}"))
                            })?,
                        ),
                        other => return Err(grammar_rejected(format!("Typed string literal {other:?}"))),
                    }
                }
                ast::Literal::Interval {
                    value,
                    value_span,
                    negative,
                    leading,
                    leading_precision,
                    trailing,
                    fractional_precision,
                } => self.state.literals.interval_literal(
                    value,
                    *value_span,
                    *negative,
                    *leading,
                    *leading_precision,
                    *trailing,
                    *fractional_precision,
                )?,
                other => Expr::Literal(crate::types::literal(other)?),
            },
            ast::ExprKind::Nested(expr) => self.expr_bound(expr, input, replacements)?,
            ast::ExprKind::Unary { op: ast::UnaryOp::Minus, expr }
                if matches!(
                    &expr.kind,
                    ast::ExprKind::Literal(ast::Literal::Number(value)) if value == "9223372036854775808"
                ) =>
            {
                Expr::Literal(Value::I64(i64::MIN))
            }
            ast::ExprKind::Unary { op, expr } => {
                let expr = self.expr_bound(expr, input, replacements)?;
                match op {
                    ast::UnaryOp::Plus => expr,
                    ast::UnaryOp::Minus => negated(expr),
                    ast::UnaryOp::Not => Expr::unary(UnaryOp::Not, expr),
                    ast::UnaryOp::BitNot => Expr::unary(UnaryOp::BitNot, expr),
                }
            }
            ast::ExprKind::Binary { left, op, right } => {
                if let Some(access) = crate::json_access::JsonAccess::operator(*op) {
                    let object = self.expr_bound(left, input, replacements)?;
                    self.expr_bound(right, input, replacements)?;
                    return access.lower(object, right);
                }
                let left = self.expr_bound(left, input, replacements)?;
                let right = self.expr_bound(right, input, replacements)?;
                match op {
                    ast::BinaryOp::RegexMatch => call(B::LikeRegex.into(), vec![left, right, Expr::Literal(Value::Utf8(String::new()))])?,
                    ast::BinaryOp::RegexIMatch => call(B::LikeRegex.into(), vec![left, right, Expr::Literal(Value::Utf8("i".into()))])?,
                    ast::BinaryOp::RegexNotMatch => Expr::unary(UnaryOp::Not, call(B::LikeRegex.into(), vec![left, right, Expr::Literal(Value::Utf8(String::new()))])?),
                    ast::BinaryOp::RegexNotIMatch => Expr::unary(UnaryOp::Not, call(B::LikeRegex.into(), vec![left, right, Expr::Literal(Value::Utf8("i".into()))])?),
                    other => Expr::binary(binary_operator(*other)?, left, right),
                }
            }
            ast::ExprKind::IsTest { expr, test } => {
                let expr = self.expr_bound(expr, input, replacements)?;
                match test {
                    ast::IsTest::Null => Expr::unary(UnaryOp::IsNull, expr),
                    ast::IsTest::NotNull => Expr::unary(UnaryOp::IsNotNull, expr),
                    ast::IsTest::True => Expr::unary(UnaryOp::IsTrue, expr),
                    ast::IsTest::NotTrue => Expr::unary(UnaryOp::Not, Expr::unary(UnaryOp::IsTrue, expr)),
                    ast::IsTest::False => Expr::unary(UnaryOp::IsFalse, expr),
                    ast::IsTest::NotFalse => Expr::unary(UnaryOp::Not, Expr::unary(UnaryOp::IsFalse, expr)),
                    ast::IsTest::Unknown => Expr::unary(UnaryOp::IsUnknown, expr),
                    ast::IsTest::NotUnknown => Expr::unary(UnaryOp::Not, Expr::unary(UnaryOp::IsUnknown, expr)),
                }
            }
            ast::ExprKind::IsDistinctFrom { left, right, negated } => {
                let op = if *negated { BinaryOp::IsNotDistinctFrom } else { BinaryOp::IsDistinctFrom };
                Expr::binary(op, self.expr_bound(left, input, replacements)?, self.expr_bound(right, input, replacements)?)
            }
            ast::ExprKind::Between { expr, low, high, negated, symmetric } => {
                let expr = self.expr_bound(expr, input, replacements)?;
                let low = self.expr_bound(low, input, replacements)?;
                let high = self.expr_bound(high, input, replacements)?;
                let predicate = Expr::between(expr, low, high, *symmetric);
                if *negated { Expr::unary(UnaryOp::Not, predicate) } else { predicate }
            }
            ast::ExprKind::InList { expr, list, negated } => {
                let needle = self.expr_bound(expr, input, replacements)?;
                let predicate = self.in_list(needle, list, input)?;
                if *negated { Expr::unary(UnaryOp::Not, predicate) } else { predicate }
            }
            ast::ExprKind::Like { expr, pattern, escape, case_insensitive, negated } => {
                let escape = escape
                    .as_ref()
                    .map(|e| self.expr_bound(e, input, replacements))
                    .transpose()?
                    .map(Box::new);
                Expr::Like {
                    expr: Box::new(self.expr_bound(expr, input, replacements)?),
                    pattern: Box::new(self.expr_bound(pattern, input, replacements)?),
                    escape,
                    case_insensitive: *case_insensitive,
                    negated: *negated,
                }
            }
            ast::ExprKind::LikeRegex { expr, pattern, flag, negated } => {
                let left = self.expr_bound(expr, input, replacements)?;
                let pat = self.expr_bound(pattern, input, replacements)?;
                let flags = match flag {
                    Some(f) => self.expr_bound(f, input, replacements)?,
                    None => Expr::Literal(Value::Utf8(String::new())),
                };
                let matched = call(B::LikeRegex.into(), vec![left, pat, flags])?;
                if *negated { Expr::unary(UnaryOp::Not, matched) } else { matched }
            }
            ast::ExprKind::PeriodPredicate { left, kind, right } => {
                let left = self.expr_bound(left, input, replacements)?;
                let right = self.expr_bound(right, input, replacements)?;
                crate::period::predicate(period_predicate_name(*kind), left, right)?
            }
            ast::ExprKind::Cast { expr, data_type } => Expr::Cast {
                expr: Box::new(self.expr_bound(expr, input, replacements)?),
                target: self.cast_target(data_type)?,
            },
            ast::ExprKind::AtTimeZone { expr, zone } => {
                let left = self.expr_bound(expr, input, replacements)?;
                let right = self.expr_bound(zone, input, replacements)?;
                call(B::AtTimeZone.into(), vec![left, right])?
            }
            ast::ExprKind::Case { operand, branches, otherwise } => {
                let operand = operand
                    .as_ref()
                    .map(|value| self.expr_bound(value, input, replacements))
                    .transpose()?;
                let branches = branches
                    .iter()
                    .map(|(cond, result)| {
                        let candidate = self.expr_bound(cond, input, replacements)?;
                        Ok((
                            if operand.is_some() { candidate } else { Expr::unary(UnaryOp::IsTrue, candidate) },
                            self.expr_bound(result, input, replacements)?,
                        ))
                    })
                    .collect::<Result<_>>()?;
                let otherwise = Box::new(
                    otherwise
                        .as_ref()
                        .map(|value| self.expr_bound(value, input, replacements))
                        .transpose()?
                        .unwrap_or(Expr::Literal(Value::Null)),
                );
                match operand {
                    Some(operand) => Expr::SimpleCase { operand: Box::new(operand), branches, otherwise },
                    None => Expr::Case { branches, otherwise },
                }
            }
            ast::ExprKind::Call { name: fn_name, distinct, args, units, order_by, within_group, filter, null_treatment, over } => {
                let raw_name = object_name_str(fn_name);
                if aggregate_function(&raw_name).is_some() || percentile_kind(&raw_name).is_some() {
                    return Err(error("Aggregates are not allowed in this context"));
                }
                if over.is_some() || filter.is_some() || !within_group.is_empty() || distinct.is_some() || !order_by.is_empty() {
                    return Err(grammar_rejected("A scalar function modifier"));
                }
                let _ = null_treatment;
                if units.is_none()
                    && let Some(constant) = catalog_constant(&identifiers(fn_name), Some(args))?
                {
                    return Ok(constant);
                }
                let scalar = scalar_name(fn_name, args)?;
                if units.is_some() && !scalar.is(B::CharacterLength) {
                    return Err(grammar_rejected("USING CHARACTERS/OCTETS outside CHARACTER_LENGTH"));
                }
                if matches!(scalar.builtin(), Some(B::DateBin | B::RangeBins))
                    && !matches!(
                        args.first(),
                        Some(ast::CallArg::Expr(ast::Expr { kind: ast::ExprKind::Literal(ast::Literal::Interval { .. }), .. }))
                    )
                {
                    return Err(error("Temporal bin functions require an interval literal stride"));
                }
                let bound_args = args
                    .iter()
                    .enumerate()
                    .map(|(index, arg)| match arg {
                        ast::CallArg::Expr(expr) => {
                            if scalar.is(B::DateTrunc) && index == 0 {
                                Ok(Expr::Literal(Value::Utf8(trunc_field(expr)?)))
                            } else {
                                self.expr_bound(expr, input, replacements)
                            }
                        }
                        ast::CallArg::Wildcard => Err(grammar_rejected("A named or wildcard scalar function argument")),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let scalar = match units {
                    Some(unit_ident) => {
                        if null_treatment.is_some() {
                            return Err(grammar_rejected("USING CHARACTERS/OCTETS with null treatment"));
                        }
                        ScalarName::Builtin(character_length_function(unit_ident)?.into())
                    }
                    None => scalar,
                };
                match scalar {
                    ScalarName::PgSleep | ScalarName::PgSleepFor => {
                        let source = bound_args.into_iter().next().expect("validated PG_SLEEP arity");
                        let target = CastTarget::Fixed(LogicalType::Scalar(ScalarType::Duration(
                            rtdb_value::logical::TimeUnit::Millisecond,
                        )));
                        call(B::Sleep.into(), vec![Expr::Cast { expr: Box::new(source), target }])?
                    }
                    ScalarName::Series(series) => self.series(series, bound_args)?,
                    ScalarName::Builtin(name) => match name.builtin() {
                        Some(B::Concat) => {
                            let mut parts = bound_args
                                .into_iter()
                                .map(|arg| {
                                    Ok(Expr::Coalesce(vec![
                                        call(B::Str.into(), vec![arg])?,
                                        Expr::Literal(Value::Utf8(String::new())),
                                    ]))
                                })
                                .collect::<Result<Vec<_>>>()?;
                            if parts.len() == 1 {
                                parts.pop().unwrap()
                            } else {
                                call(name, parts)?
                            }
                        }
                        Some(B::Coalesce) => Expr::Coalesce(bound_args),
                        Some(B::Overlaps) => crate::period::overlaps(bound_args)?,
                        Some(B::RangeBins) => {
                            let mut iter = bound_args.into_iter();
                            let stride = iter.next().expect("validated RANGE_BINS stride");
                            let period = iter.next().expect("validated RANGE_BINS period");
                            let mut lowered = vec![
                                stride,
                                call(B::Lower.into(), vec![period.clone()])?,
                                call(B::Upper.into(), vec![period])?,
                            ];
                            if let Some(origin) = iter.next() {
                                lowered.push(origin);
                            }
                            call(name, lowered)?
                        }
                        _ => call(name, bound_args)?,
                    },
                }
            }
            ast::ExprKind::Extract { field, expr } => call(
                B::Extract.into(),
                vec![
                    Expr::Literal(Value::Utf8(crate::types::extract_field_name(*field)?.into())),
                    self.expr_bound(expr, input, replacements)?,
                ],
            )?,
            ast::ExprKind::Array(elements) => Expr::List(
                elements
                    .iter()
                    .map(|expr| self.expr_bound(expr, input, replacements))
                    .collect::<Result<_>>()?,
            ),
            ast::ExprKind::Record(fields) => Expr::Struct(
                fields
                    .iter()
                    .map(|(k, v)| Ok((identifier(k).normalized(), self.expr_bound(v, input, replacements)?)))
                    .collect::<Result<_>>()?,
            ),
            ast::ExprKind::FieldAccess { expr, field } => {
                let target = self.expr_bound(expr, input, replacements)?;
                field_access(target, identifier(field).normalized())
            }
            ast::ExprKind::Subscript { expr, index } => {
                let target = self.expr_bound(expr, input, replacements)?;
                let idx = Expr::binary(
                    BinaryOp::Subtract,
                    self.expr_bound(index, input, replacements)?,
                    Expr::Literal(Value::I64(1)),
                );
                let data_type = rtdb_plan::BuiltinFunction::Nth.signature(&[target.data_type(), idx.data_type()])?;
                Expr::Subscript { expr: Box::new(target), index: Box::new(idx), data_type }
            }
            ast::ExprKind::Position { needle, haystack, units } => {
                let func = match units {
                    Some(u) => position_unit_function(u)?,
                    None => B::Position,
                };
                call(
                    func.into(),
                    vec![
                        self.expr_bound(needle, input, replacements)?,
                        self.expr_bound(haystack, input, replacements)?,
                    ],
                )?
            }
            ast::ExprKind::Substring { expr, from, length, .. } => {
                let Some(start) = from else {
                    return Err(grammar_rejected("SUBSTRING without a start position"));
                };
                let mut args = vec![
                    self.expr_bound(expr, input, replacements)?,
                    self.expr_bound(start, input, replacements)?,
                ];
                if let Some(length) = length {
                    args.push(self.expr_bound(length, input, replacements)?);
                }
                call(B::Substring.into(), args)?
            }
            ast::ExprKind::Overlay { expr, placing, from, length, .. } => {
                let target = self.expr_bound(expr, input, replacements)?;
                let repl = self.expr_bound(placing, input, replacements)?;
                let start = self.expr_bound(from, input, replacements)?;
                let len = match length {
                    Some(expr) => self.expr_bound(expr, input, replacements)?,
                    None => call(B::DefaultOverlayLength.into(), vec![repl.clone()])?,
                };
                call(B::Overlay.into(), vec![target, repl, start, len])?
            }
            ast::ExprKind::Trim { side, chars, expr } => {
                let mut args = vec![self.expr_bound(expr, input, replacements)?];
                args.push(match chars {
                    Some(what) => self.expr_bound(what, input, replacements)?,
                    None => Expr::Literal(Value::Utf8(" ".into())),
                });
                let name = match side {
                    ast::TrimSide::Leading => B::TrimLeading,
                    ast::TrimSide::Trailing => B::TrimTrailing,
                    ast::TrimSide::Both => B::Trim,
                };
                call(name.into(), args)?
            }
            ast::ExprKind::Period { from, to } => call(
                B::Period.into(),
                vec![
                    self.expr_bound(from, input, replacements)?,
                    self.expr_bound(to, input, replacements)?,
                ],
            )?,
            ast::ExprKind::Tuple(_) => return Err(grammar_rejected("Row tuple expression")),
        };
        rtdb_plan::bind_clock_timezone(bound, self.state.cast_timezone)
    }

    fn series(&self, series: Series, mut args: Vec<Expr>) -> Result<Expr> {
        let inclusive = match series {
            Series::Range => false,
            Series::GenerateSeries => !self.state.options.generate_series_end_exclusive,
        };
        if args.len() == 2 {
            args.push(Expr::Literal(Value::I64(1)));
        }
        args.push(Expr::Literal(Value::Bool(inclusive)));
        call(B::GenerateSeries.into(), args)
    }

    pub(crate) fn aggregate(&mut self, call_expr: &ast::Expr, input: &mut Arc<Relation>, index: usize) -> Result<AggregateExpr> {
        let ast::ExprKind::Call { name: fn_name, distinct, args, units, order_by, within_group, filter, null_treatment, over } =
            &call_expr.kind
        else {
            return Err(error("Expected an aggregate function call"));
        };
        if over.is_some() {
            return Err(unsupported("Aggregate window functions"));
        }
        if null_treatment.is_some() || units.is_some() {
            return Err(grammar_rejected("Aggregate null treatment"));
        }
        let raw_name = object_name_str(fn_name);
        if let Some(kind) = percentile_kind(&raw_name) {
            return self.percentile(distinct, args, order_by, within_group, filter.as_deref(), kind, input, index);
        }
        let mut kind = aggregate_function(&raw_name).ok_or_else(|| error("Unknown aggregate"))?;
        if !within_group.is_empty() {
            return Err(grammar_rejected("WITHIN GROUP outside PERCENTILE_CONT and PERCENTILE_DISC"));
        }
        let argument = match args.as_slice() {
            [ast::CallArg::Wildcard] if kind == AggregateFunction::Count => {
                kind = AggregateFunction::CountStar;
                None
            }
            [ast::CallArg::Expr(expr)] => Some(self.relational_expr(expr, input, &BTreeMap::new())?),
            _ => return Err(error("Aggregate requires one expression or COUNT(*)")),
        };
        let argument = argument
            .map(|expr| self.aggregate_input(input, expr, format!("_aggregate_in_{index}")))
            .transpose()?;
        let mut bound_order = Vec::new();
        if !order_by.is_empty() {
            if kind != AggregateFunction::ArrayAgg {
                return Err(grammar_rejected("An aggregate argument modifier"));
            }
            for o in order_by {
                bound_order.push(self.relational_sort_expr(o, input, &BTreeMap::new())?);
            }
        }
        if matches!(kind, AggregateFunction::ArrayAgg | AggregateFunction::CountStar) && distinct.is_some() {
            return Err(grammar_rejected("An aggregate set quantifier"));
        }
        let is_distinct = *distinct == Some(true);
        if is_distinct
            && !matches!(
                kind,
                AggregateFunction::Count
                    | AggregateFunction::Sum
                    | AggregateFunction::Average
                    | AggregateFunction::Min
                    | AggregateFunction::Max
                    | AggregateFunction::ArrayAgg
            )
        {
            return Err(unsupported("The aggregate factory does not support DISTINCT"));
        }
        for (order_index, order) in bound_order.iter_mut().enumerate() {
            order.expr = self.aggregate_input(input, order.expr.clone(), format!("_aggregate_sort_{index}_{order_index}"))?;
        }
        let argument_type = argument.as_ref().map(Expr::data_type).unwrap_or(LogicalType::Nothing);
        let data_type = aggregate_type(&kind, &argument_type)?;
        Ok(AggregateExpr {
            field: self.state.ids.field(format!("_aggregate_{index}"), None, data_type)?,
            function: kind,
            argument,
            distinct: is_distinct,
            filter: filter
                .as_ref()
                .map(|expr| self.relational_expr(expr, input, &BTreeMap::new()))
                .transpose()?,
            order_by: bound_order,
        })
    }

    fn aggregate_input(&mut self, input: &mut Arc<Relation>, expression: Expr, name: String) -> Result<Expr> {
        if matches!(expression, Expr::Column { .. }) {
            return Ok(expression);
        }
        let field = self.state.ids.field(name, None, expression.data_type())?;
        let mut projections = input
            .schema()
            .fields()
            .iter()
            .map(|field| rtdb_plan::NamedExpr { field: field.clone(), expr: field.expression() })
            .collect::<Vec<_>>();
        projections.push(rtdb_plan::NamedExpr { field: field.clone(), expr: expression });
        *input = Arc::new(Arc::clone(input).project(projections)?);
        Ok(field.expression())
    }

    #[allow(clippy::too_many_arguments)]
    fn percentile(
        &mut self,
        distinct: &Option<bool>,
        args: &[ast::CallArg],
        order_by: &[ast::OrderByExpr],
        within_group: &[ast::OrderByExpr],
        filter: Option<&ast::Expr>,
        kind: PercentileKind,
        input: &mut Arc<Relation>,
        index: usize,
    ) -> Result<AggregateExpr> {
        if distinct.is_some() || !order_by.is_empty() {
            return Err(error("Percentile does not accept argument modifiers"));
        }
        let [ast::CallArg::Expr(fraction)] = args else {
            return Err(error("Percentile requires one fraction"));
        };
        let numeric = |expr: &ast::Expr| matches!(expr.kind, ast::ExprKind::Literal(ast::Literal::Number(_)));
        let allowed = match &fraction.kind {
            ast::ExprKind::Literal(ast::Literal::Number(_)) | ast::ExprKind::Parameter { .. } => true,
            ast::ExprKind::Unary { op: ast::UnaryOp::Plus | ast::UnaryOp::Minus, expr } => numeric(expr),
            _ => false,
        };
        if !allowed {
            return Err(error("Percentile fraction must be a numeric literal or parameter"));
        }
        let fraction = self.expr(fraction, &Schema::default(), &BTreeMap::new())?;
        let fraction = match &fraction {
            Expr::Parameter { index, .. } => PercentileFraction::Parameter { index: *index },
            Expr::Literal(Value::I64(value)) => PercentileFraction::Integer(*value),
            Expr::Literal(Value::F64(value)) => PercentileFraction::Literal(*value),
            Expr::Unary { op: UnaryOp::Negate, expr } => match expr.as_ref() {
                Expr::Literal(Value::I64(value)) => PercentileFraction::Integer(
                    value.checked_neg().ok_or_else(|| error("Percentile fraction integer overflow"))?,
                ),
                Expr::Literal(Value::F64(value)) => PercentileFraction::Literal(-value),
                _ => return Err(error("Percentile fraction must be numeric")),
            },
            _ => return Err(error("Percentile fraction must be numeric")),
        };
        let [order] = within_group else {
            return Err(error("Percentile requires WITHIN GROUP with exactly one ORDER BY expression"));
        };
        let descending = order.descending.unwrap_or(false);
        let mut argument = self.relational_expr(&order.expr, input, &BTreeMap::new())?;
        if !matches!(argument, Expr::Column { .. }) {
            let field = self.state.ids.field(format!("_percentile_sort_{index}"), None, argument.data_type())?;
            let mut projections = input
                .schema()
                .fields()
                .iter()
                .map(|field| rtdb_plan::NamedExpr { field: field.clone(), expr: field.expression() })
                .collect::<Vec<_>>();
            projections.push(rtdb_plan::NamedExpr { field: field.clone(), expr: argument });
            *input = Arc::new(Arc::clone(input).project(projections)?);
            argument = field.expression();
        }
        let function_kind = AggregateFunction::Percentile { kind, fraction, descending };
        Ok(AggregateExpr {
            field: self
                .state
                .ids
                .field(format!("_aggregate_{index}"), None, aggregate_type(&function_kind, &argument.data_type())?)?,
            function: function_kind,
            argument: Some(argument),
            distinct: false,
            order_by: Vec::new(),
            filter: filter
                .map(|expr| self.relational_expr(expr, input, &BTreeMap::new()))
                .transpose()?,
        })
    }
}

pub(crate) fn expr_key(source: &str, expr: &ast::Expr) -> String {
    source
        .get(expr.span.start..expr.span.end)
        .unwrap_or("")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn object_name_str(name: &ast::ObjectName) -> String {
    name.parts
        .iter()
        .map(|p| if p.quoted { format!("\"{}\"", p.value) } else { p.value.clone() })
        .collect::<Vec<_>>()
        .join(".")
}

fn niladic_function(n: ast::NiladicFunction) -> FunctionId {
    match n {
        ast::NiladicFunction::CurrentCatalog | ast::NiladicFunction::CurrentDatabase => B::CurrentDatabase.into(),
        ast::NiladicFunction::CurrentDate => B::CurrentDate.into(),
        ast::NiladicFunction::CurrentSchema => B::CurrentSchema.into(),
        ast::NiladicFunction::CurrentTime => B::CurrentTime.into(),
        ast::NiladicFunction::CurrentTimestamp => B::CurrentTimestamp.into(),
        ast::NiladicFunction::CurrentUser | ast::NiladicFunction::SessionUser | ast::NiladicFunction::User => {
            B::CurrentUser.into()
        }
        ast::NiladicFunction::LocalDate => B::LocalDate.into(),
        ast::NiladicFunction::LocalTime => B::LocalTime.into(),
        ast::NiladicFunction::LocalTimestamp => B::LocalTimestamp.into(),
    }
}

fn period_predicate_name(kind: ast::PeriodPredicateKind) -> &'static str {
    use ast::PeriodPredicateKind as P;
    match kind {
        P::Contains => "contains",
        P::Equals => "equals",
        P::Overlaps => "overlaps",
        P::StrictlyContains => "strictly_contains",
        P::StrictlyOverlaps => "strictly_overlaps",
        P::Precedes => "precedes",
        P::StrictlyPrecedes => "strictly_precedes",
        P::ImmediatelyPrecedes => "immediately_precedes",
        P::Succeeds => "succeeds",
        P::StrictlySucceeds => "strictly_succeeds",
        P::ImmediatelySucceeds => "immediately_succeeds",
        P::Lags => "lags",
        P::StrictlyLags => "strictly_lags",
        P::ImmediatelyLags => "immediately_lags",
        P::Leads => "leads",
        P::StrictlyLeads => "strictly_leads",
        P::ImmediatelyLeads => "immediately_leads",
    }
}

fn trunc_field(expression: &ast::Expr) -> Result<String> {
    if let ast::ExprKind::Literal(ast::Literal::String(text)) = &expression.kind {
        return Ok(text.to_uppercase());
    }
    if let ast::ExprKind::Ident(ident) = &expression.kind {
        let field = ident.value.to_uppercase();
        if !ident.quoted
            && matches!(
                field.as_str(),
                "MILLENNIUM"
                    | "CENTURY"
                    | "DECADE"
                    | "YEAR"
                    | "QUARTER"
                    | "MONTH"
                    | "WEEK"
                    | "DAY"
                    | "HOUR"
                    | "MINUTE"
                    | "SECOND"
                    | "MILLISECOND"
                    | "MICROSECOND"
                    | "NANOSECOND"
            )
        {
            return Ok(field);
        }
    }
    Err(error("DATE_TRUNC requires a precision keyword or character string literal"))
}

fn aggregate_type(function: &AggregateFunction, argument: &LogicalType) -> Result<LogicalType> {
    use AggregateFunction as A;
    use LogicalType as T;
    use ScalarType as S;
    let promoted = || {
        T::least_upper_bound(std::slice::from_ref(argument))
            .ok_or_else(|| error(format!("Incomparable types in {function:?} aggregate: {argument:?}")))
    };
    Ok(match function {
        A::Count | A::CountStar => T::Scalar(S::I64),
        A::VariancePopulation | A::VarianceSample | A::StddevPopulation | A::StddevSample => T::Scalar(S::F64).maybe(),
        A::Every | A::Any => T::Scalar(S::Bool).maybe(),
        A::ArrayAgg => T::list(argument.clone()).maybe(),
        A::VecAgg => T::list(argument.clone()),
        A::Percentile { kind: PercentileKind::Continuous, .. } => T::Scalar(S::F64).maybe(),
        A::Percentile { kind: PercentileKind::Discrete, .. } => argument.clone().maybe(),
        A::Sum => promoted()?.maybe(),
        A::Average => match promoted()? {
            ty @ T::Scalar(S::Duration(_)) => ty.maybe(),
            T::Nothing
            | T::Null
            | T::Scalar(
                S::I8
                | S::I16
                | S::I32
                | S::I64
                | S::U8
                | S::U16
                | S::U32
                | S::U64
                | S::F16
                | S::F32
                | S::F64
                | S::Decimal { .. },
            ) => T::Scalar(S::F64).maybe(),
            _ => return Err(error(format!("Cannot compute AVERAGE over type {argument:?}"))),
        },
        A::Min | A::Max => T::least_upper_bound(std::slice::from_ref(argument))
            .unwrap_or_else(|| argument.clone())
            .maybe(),
    })
}

pub(crate) fn bare_scalar_name(name: &rtdb_plan::Identifier, parts: usize) -> Option<FunctionId> {
    if name.quoted {
        return None;
    }
    let function = name.text.to_ascii_lowercase();
    match function.as_str() {
        "current_catalog" if parts <= 2 => Some(B::CurrentDatabase.into()),
        "current_user" | "current_schema" if parts <= 2 => Some(function.into()),
        "current_timestamp"
        | "current_date"
        | "current_time"
        | "current_timezone"
        | "localtimestamp"
        | "localtime"
        | "localdate"
        | "local_timestamp"
        | "local_time"
        | "local_date"
        | "snapshot_token"
            if parts == 1 =>
        {
            Some(function.into())
        }
        _ => None,
    }
}

fn catalog_constant(names: &[rtdb_plan::Identifier], args: Option<&[ast::CallArg]>) -> Result<Option<Expr>> {
    let [.., last] = names else {
        return Ok(None);
    };
    if names.len() > 2 || last.quoted {
        return Ok(None);
    }
    let name = last.normalized();
    let expressions = args.map(|args| {
        args.iter()
            .map(|arg| match arg {
                ast::CallArg::Expr(expr) => Some(expr),
                ast::CallArg::Wildcard => None,
            })
            .collect::<Option<Vec<_>>>()
    });
    let count = match &expressions {
        None => None,
        Some(Some(expressions)) => Some(expressions.len()),
        Some(None) => return Err(error(format!("Invalid arguments to {name}"))),
    };
    let column = || {
        matches!(
            expressions.as_ref().and_then(Option::as_deref),
            Some([ast::Expr { kind: ast::ExprKind::Ident(_) | ast::ExprKind::CompoundIdent(_), .. }])
        )
    };
    let (value, valid) = match name.as_str() {
        "has_table_privilege" | "has_schema_privilege" | "has_any_column_privilege" if count.is_some() => {
            (Value::Bool(true), matches!(count, Some(2 | 3)))
        }
        "pg_table_is_visible" if count.is_some() => (Value::Bool(true), column()),
        "pg_get_userbyid" if count.is_some() => (Value::Utf8("xtdb".into()), column()),
        "pg_get_indexdef" if count.is_some() => (Value::Null, matches!(count, Some(1 | 3))),
        "pg_get_expr" => (Value::Null, matches!(count, None | Some(2 | 3))),
        "_pg_expandarray" => (Value::Null, matches!(count, None | Some(1))),
        _ => return Ok(None),
    };
    if !valid {
        return Err(error(format!("Invalid arguments to {name}")));
    }
    Ok(Some(Expr::Literal(value)))
}

pub(crate) fn retain_explain_projection_symbol(mut syntax: &ast::Expr, bound: &mut Expr) {
    while let ast::ExprKind::Nested(inner) = &syntax.kind {
        syntax = inner;
    }
    let (ast::ExprKind::Call { units, .. }, Expr::Call { name, .. }) = (&syntax.kind, bound) else {
        return;
    };
    match name.builtin() {
        Some(B::CharacterLength) => *name = name.with_hyphenated_spelling(),
        Some(B::OctetLength) if units.is_some() => *name = name.with_hyphenated_spelling(),
        _ => {}
    }
}

fn character_length_function(unit: &ast::Ident) -> Result<B> {
    match unit.value.as_str() {
        "CHARACTERS" => Ok(B::CharacterLength),
        "OCTETS" => Ok(B::OctetLength),
        other => Err(rtdb_value::error::Anomaly::incorrect(
            "xtdb.error/illegal-arg",
            format!("No matching clause: {other}"),
        )),
    }
}

fn position_unit_function(unit: &ast::Ident) -> Result<B> {
    match unit.value.as_str() {
        "CHARACTERS" => Ok(B::Position),
        "OCTETS" => Ok(B::OctetPosition),
        other => Err(rtdb_value::error::Anomaly::incorrect(
            "xtdb.error/illegal-arg",
            format!("No matching clause: {other}"),
        )),
    }
}

pub(crate) enum Series {
    Range,
    GenerateSeries,
}

pub(crate) enum ScalarName {
    Builtin(FunctionId),
    Series(Series),
    PgSleep,
    PgSleepFor,
}

impl ScalarName {
    pub(crate) fn builtin(&self) -> Option<B> {
        match self {
            Self::Builtin(function) => function.builtin(),
            Self::Series(_) | Self::PgSleep | Self::PgSleepFor => None,
        }
    }

    pub(crate) fn is(&self, function: B) -> bool {
        self.builtin() == Some(function)
    }

    pub(crate) fn spelling(&self) -> &str {
        match self {
            Self::Builtin(function) => function.spelling(),
            Self::Series(Series::Range) => "range",
            Self::Series(Series::GenerateSeries) => "generate_series",
            Self::PgSleep => "pg_sleep",
            Self::PgSleepFor => "pg_sleep_for",
        }
    }

    fn validate_arity(&self, count: usize) -> Result<()> {
        let name = self.spelling();
        match self {
            Self::Series(_) => {
                if (2..=3).contains(&count) {
                    Ok(())
                } else {
                    Err(error(format!("Function {name} requires two or three arguments")))
                }
            }
            Self::PgSleep | Self::PgSleepFor => B::Sleep
                .validate_arity(count)
                .map_err(|_| error(format!("Function {name} requires one argument"))),
            Self::Builtin(function) => {
                let Some(builtin) = function.builtin() else {
                    return Err(error(format!("Unknown function: {name}")));
                };
                match builtin {
                    B::RangeBins => B::RangeBins
                        .validate_arity(count + 1)
                        .map_err(|_| error("RANGE_BINS requires a stride, period and optional origin")),
                    B::Overlaps | B::RegexpReplace => Ok(()),
                    B::Coalesce if count == 0 => Err(grammar_rejected("COALESCE with no arguments")),
                    B::Concat | B::Str | B::Least | B::Greatest if count == 0 => {
                        Err(error(format!("Function {name} arity mismatch: expected at least 1 argument")))
                    }
                    B::Concat if count == 1 => Ok(()),
                    _ => builtin.validate_arity(count),
                }
            }
        }
    }
}

pub(crate) fn scalar_name(fn_name: &ast::ObjectName, args: &[ast::CallArg]) -> Result<ScalarName> {
    let names = identifiers(fn_name);
    let unknown = || {
        let name = names
            .last()
            .map(|name| name.normalized())
            .unwrap_or_else(|| object_name_str(fn_name));
        error(format!("Unknown function: {name}"))
    };
    if names.is_empty() || names.len() > 2 {
        return Err(unknown());
    }
    let last = names.last().unwrap();
    let spelling = last.normalized();
    let id = FunctionId::from(spelling.as_str());
    let builtin = id.builtin();
    let name = if builtin.is_some_and(|builtin| spelling == builtin.name() && generic_scalar(builtin)) {
        ScalarName::Builtin(id)
    } else {
        if last.quoted {
            return Err(unknown());
        }
        match spelling.as_str() {
            "version" if names.len() == 2 && names[0].normalized() == "xt" => ScalarName::Builtin(B::XtVersion.into()),
            "version" | "current_schema" | "current_schemas" => ScalarName::Builtin(id),
            "current_catalog" => ScalarName::Builtin(B::CurrentDatabase.into()),
            "range" => ScalarName::Series(Series::Range),
            "generate_series" => ScalarName::Series(Series::GenerateSeries),
            _ if names.len() != 1 => return Err(unknown()),
            "char_length" => ScalarName::Builtin(B::CharacterLength.into()),
            "tstzrange" => ScalarName::Builtin(B::Period.into()),
            "pg_sleep" => ScalarName::PgSleep,
            "pg_sleep_for" => ScalarName::PgSleepFor,
            "nullif"
            | "coalesce"
            | "character_length"
            | "period"
            | "substring"
            | "trim"
            | "overlay"
            | "replace"
            | "regexp_replace"
            | "uri_scheme"
            | "uri_user_info"
            | "uri_host"
            | "uri_port"
            | "uri_path"
            | "uri_query"
            | "uri_fragment"
            | "current_timestamp"
            | "now"
            | "current_date"
            | "current_time"
            | "current_timezone"
            | "localtime"
            | "localtimestamp"
            | "localdate"
            | "local_date"
            | "local_time"
            | "local_timestamp"
            | "snapshot_token"
            | "current_setting"
            | "date_trunc"
            | "date_bin"
            | "range_bins"
            | "overlaps"
            | "trim_array" => ScalarName::Builtin(id),
            _ => return Err(unknown()),
        }
    };
    if let Some(builtin) = name.builtin() {
        validate_temporal_function(builtin, args)?;
    }
    name.validate_arity(args.len())?;
    Ok(name)
}

fn validate_temporal_function(name: B, args: &[ast::CallArg]) -> Result<()> {
    let arg_expr = |idx: usize| match args.get(idx)? {
        ast::CallArg::Expr(e) => Some(e),
        ast::CallArg::Wildcard => None,
    };
    let is_precision = |e: &ast::Expr| {
        matches!(
            &e.kind,
            ast::ExprKind::Literal(ast::Literal::Number(text)) if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
        )
    };
    match name {
        B::CurrentTimestamp | B::CurrentTime | B::LocalTime | B::LocalTimestamp => {
            let empty_ok = name == B::CurrentTimestamp;
            if (args.is_empty() && !empty_ok) || (!args.is_empty() && !arg_expr(0).is_some_and(is_precision)) {
                return Err(error("Temporal precision requires an unsigned integer literal"));
            }
        }
        B::DateTrunc => {
            B::DateTrunc
                .validate_arity(args.len())
                .map_err(|_| error("DATE_TRUNC requires two or three arguments"))?;
            trunc_field(arg_expr(0).ok_or_else(|| error("Invalid DATE_TRUNC field"))?)?;
            if args.len() == 3
                && !matches!(
                    arg_expr(2).map(|e| &e.kind),
                    Some(ast::ExprKind::Literal(ast::Literal::String(_)))
                )
            {
                return Err(error("DATE_TRUNC timezone requires a character string literal"));
            }
        }
        _ => {}
    }
    Ok(())
}

fn generic_scalar(function: B) -> bool {
    use B::*;
    matches!(
        function,
        CurrentDatabase
            | OctetLength
            | Length
            | Cardinality
            | Abs
            | Log10
            | Ln
            | Exp
            | Sqrt
            | Floor
            | Ceil
            | Ceiling
            | Sin
            | Cos
            | Tan
            | Sinh
            | Cosh
            | Tanh
            | Asin
            | Acos
            | Atan
            | LowerInf
            | Lower
            | Upper
            | UpperInf
            | Namespace
            | LocalName
            | Reverse
            | QuoteIdent
            | ParseIdent
            | EpochNanosBe
            | EntitySortKey
            | SearchLength
            | SearchTerms
            | SearchTokenCount
            | SearchTermMatches
            | ArrayUpper
            | ArrayLower
            | ArrayLength
            | Mod
            | Log
            | Power
            | Age
            | StringToArray
            | ColDescription
            | PgIndexamHasProperty
            | FormatType
            | SearchCorpusFingerprint
            | CosineDistance
            | CosineDistanceF32
            | RankAdmittedCount
            | Match
            | SearchScore
            | SpatialMatch
            | SpatialDistance
            | ApproximateNearest
            | Round
            | Least
            | Greatest
            | Str
            | Format
            | Concat
    )
}

pub(crate) fn call(name: FunctionId, args: Vec<Expr>) -> Result<Expr> {
    rtdb_plan::call_analyzer(&name, &args)?;
    Expr::call(name, args)
}

fn negated(expr: Expr) -> Expr {
    match expr {
        Expr::Literal(Value::I64(value)) if value != i64::MIN => Expr::Literal(Value::I64(-value)),
        Expr::Literal(Value::F64(value)) => Expr::Literal(Value::F64(-value)),
        expr => Expr::unary(UnaryOp::Negate, expr),
    }
}

fn field_access(expr: Expr, name: String) -> Expr {
    let data_type = rtdb_plan::field_type(&expr.data_type(), &name);
    Expr::Field { expr: Box::new(expr), name, data_type }
}

pub(crate) fn binary_operator(operator: ast::BinaryOp) -> Result<BinaryOp> {
    use ast::BinaryOp as A;
    Ok(match operator {
        A::Add => BinaryOp::Add,
        A::Sub => BinaryOp::Subtract,
        A::Mul => BinaryOp::Multiply,
        A::Div => BinaryOp::Divide,
        A::Mod => BinaryOp::Modulo,
        A::Eq => BinaryOp::Eq,
        A::NotEq => BinaryOp::NotEq,
        A::Lt => BinaryOp::Lt,
        A::LtEq => BinaryOp::LtEq,
        A::Gt => BinaryOp::Gt,
        A::GtEq => BinaryOp::GtEq,
        A::And => BinaryOp::And,
        A::Or => BinaryOp::Or,
        A::Concat => BinaryOp::Concat,
        A::BitAnd => BinaryOp::BitAnd,
        A::BitOr => BinaryOp::BitOr,
        A::BitXor => BinaryOp::BitXor,
        A::ShiftLeft => BinaryOp::ShiftLeft,
        A::ShiftRight => BinaryOp::ShiftRight,
        other => return Err(grammar_rejected(format!("Binary operator {other:?}"))),
    })
}

fn aggregate_function(name: &str) -> Option<AggregateFunction> {
    Some(match name.to_lowercase().as_str() {
        "count" => AggregateFunction::Count,
        "sum" => AggregateFunction::Sum,
        "avg" => AggregateFunction::Average,
        "min" => AggregateFunction::Min,
        "max" => AggregateFunction::Max,
        "array_agg" => AggregateFunction::ArrayAgg,
        "every" | "bool_and" => AggregateFunction::Every,
        "bool_or" => AggregateFunction::Any,
        "var_pop" => AggregateFunction::VariancePopulation,
        "var_samp" => AggregateFunction::VarianceSample,
        "stddev_pop" => AggregateFunction::StddevPopulation,
        "stddev_samp" => AggregateFunction::StddevSample,
        _ => return None,
    })
}

fn percentile_kind(name: &str) -> Option<PercentileKind> {
    match name.to_lowercase().as_str() {
        "percentile_cont" => Some(PercentileKind::Continuous),
        "percentile_disc" => Some(PercentileKind::Discrete),
        _ => None,
    }
}

pub(crate) fn aggregate_notices(expr: &ast::Expr, output: &mut Vec<SqlNotice>) {
    if let ast::ExprKind::Call { name, within_group, .. } = &expr.kind {
        let raw = object_name_str(name);
        if percentile_kind(&raw).is_some() && within_group.iter().any(|order| order.nulls_first.is_some()) {
            output.push(SqlNotice {
                message: format!(
                    "NULL ordering is ignored for {} (nulls are excluded from ordered-set aggregates)",
                    raw.to_lowercase()
                ),
            });
        }
    }
    for child in children(expr) {
        aggregate_notices(child, output);
    }
}

pub(crate) fn aggregate_calls(expr: &ast::Expr, output: &mut Vec<(Span, ast::Expr)>) -> Result<()> {
    if let ast::ExprKind::InList { expr, .. } = &expr.kind {
        return aggregate_calls(expr, output);
    }
    if let ast::ExprKind::Call { name, over: None, .. } = &expr.kind {
        let raw = object_name_str(name);
        if aggregate_function(&raw).is_some() || percentile_kind(&raw).is_some() {
            output.push((expr.span, expr.clone()));
            return Ok(());
        }
    }
    for child in children(expr) {
        aggregate_calls(child, output)?;
    }
    Ok(())
}

pub(crate) fn window_calls(source: &str, expr: &ast::Expr, output: &mut Vec<(String, ast::Expr)>) {
    if let ast::ExprKind::InList { expr, .. } = &expr.kind {
        window_calls(source, expr, output);
        return;
    }
    if let ast::ExprKind::Call { over: Some(_), .. } = &expr.kind {
        output.push((expr_key(source, expr), expr.clone()));
        return;
    }
    for child in children(expr) {
        window_calls(source, child, output);
    }
}

pub(crate) fn validate_in_list_item(expr: &ast::Expr) -> Result<()> {
    if contains_subquery(expr) {
        return Err(error("Subqueries are not allowed in this context"));
    }
    if let ast::ExprKind::Call { name, over, .. } = &expr.kind {
        if over.is_some() {
            return Err(error("Window functions are not allowed in this context"));
        }
        let raw = object_name_str(name);
        if aggregate_function(&raw).is_some() || percentile_kind(&raw).is_some() {
            return Err(error("Aggregates are not allowed in this context"));
        }
    }
    for child in children(expr) {
        validate_in_list_item(child)?;
    }
    Ok(())
}

pub(crate) fn contains_subquery(expr: &ast::Expr) -> bool {
    matches!(
        expr.kind,
        ast::ExprKind::Subquery(_)
            | ast::ExprKind::Exists { .. }
            | ast::ExprKind::InSubquery { .. }
            | ast::ExprKind::Quantified { .. }
            | ast::ExprKind::ArraySubquery(_)
            | ast::ExprKind::NestOne(_)
            | ast::ExprKind::NestMany(_)
    ) || matches!(&expr.kind, ast::ExprKind::InList { list, .. } if list.len() > 8 || list.iter().any(row_constructor))
        || children(expr).into_iter().any(contains_subquery)
}

fn row_constructor(expr: &ast::Expr) -> bool {
    match &expr.kind {
        ast::ExprKind::Tuple(_) => true,
        ast::ExprKind::Call { name, .. } => {
            let names = identifiers(name);
            names.len() == 1 && !names[0].quoted && names[0].normalized() == "row"
        }
        _ => false,
    }
}

pub(crate) fn references_unqualified_names(expr: &ast::Expr, names: &std::collections::BTreeSet<String>) -> bool {
    matches!(&expr.kind, ast::ExprKind::Ident(name) if names.contains(&identifier(name).normalized()))
        || children(expr).into_iter().any(|expr| references_unqualified_names(expr, names))
}

pub(crate) fn reject_ambiguous_columns(expr: &ast::Expr, schema: &Schema) -> Result<()> {
    let names = match &expr.kind {
        ast::ExprKind::Ident(name) => Some(vec![identifier(name)]),
        ast::ExprKind::CompoundIdent(names) => Some(names.iter().map(identifier).collect()),
        _ => None,
    };
    if let Some(names) = names {
        if let Err(Unresolved::Ambiguous) = schema.lookup(&names) {
            return Err(Unresolved::Ambiguous.into_anomaly(&names));
        }
    }
    for child in children(expr) {
        reject_ambiguous_columns(child, schema)?;
    }
    Ok(())
}

pub(crate) fn children(expr: &ast::Expr) -> Vec<&ast::Expr> {
    match &expr.kind {
        ast::ExprKind::Nested(e)
        | ast::ExprKind::Unary { expr: e, .. }
        | ast::ExprKind::Cast { expr: e, .. }
        | ast::ExprKind::IsTest { expr: e, .. }
        | ast::ExprKind::Extract { expr: e, .. }
        | ast::ExprKind::FieldAccess { expr: e, .. }
        | ast::ExprKind::InSubquery { expr: e, .. } => vec![e],
        ast::ExprKind::Binary { left, right, .. }
        | ast::ExprKind::Quantified { left, right, .. }
        | ast::ExprKind::IsDistinctFrom { left, right, .. }
        | ast::ExprKind::PeriodPredicate { left, right, .. }
        | ast::ExprKind::AtTimeZone { expr: left, zone: right }
        | ast::ExprKind::Position { needle: left, haystack: right, .. }
        | ast::ExprKind::Subscript { expr: left, index: right }
        | ast::ExprKind::Period { from: left, to: right } => vec![left, right],
        ast::ExprKind::Between { expr, low, high, .. } => vec![expr, low, high],
        ast::ExprKind::InList { expr, list, .. } => std::iter::once(expr.as_ref()).chain(list).collect(),
        ast::ExprKind::Like { expr, pattern, escape, .. } => {
            [expr.as_ref(), pattern.as_ref()].into_iter().chain(escape.as_deref()).collect()
        }
        ast::ExprKind::LikeRegex { expr, pattern, flag, .. } => {
            [expr.as_ref(), pattern.as_ref()].into_iter().chain(flag.as_deref()).collect()
        }
        ast::ExprKind::Case { operand, branches, otherwise } => operand
            .as_deref()
            .into_iter()
            .chain(branches.iter().flat_map(|(c, r)| [c, r]))
            .chain(otherwise.as_deref())
            .collect(),
        ast::ExprKind::Call { args, .. } => args
            .iter()
            .filter_map(|arg| match arg {
                ast::CallArg::Expr(expr) => Some(expr),
                ast::CallArg::Wildcard => None,
            })
            .collect(),
        ast::ExprKind::Array(items) | ast::ExprKind::Tuple(items) => items.iter().collect(),
        ast::ExprKind::Record(fields) => fields.iter().map(|(_, v)| v).collect(),
        ast::ExprKind::Substring { expr, from, length, .. } => {
            std::iter::once(expr.as_ref()).chain(from.as_deref()).chain(length.as_deref()).collect()
        }
        ast::ExprKind::Overlay { expr, placing, from, length, .. } => {
            [expr.as_ref(), placing.as_ref(), from.as_ref()].into_iter().chain(length.as_deref()).collect()
        }
        ast::ExprKind::Trim { chars, expr, .. } => std::iter::once(expr.as_ref()).chain(chars.as_deref()).collect(),
        _ => Vec::new(),
    }
}
