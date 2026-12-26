use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{
    AggregateExpr, AggregateFunction, BinaryOp, CastTarget, Expr, Field, PercentileFraction,
    PercentileKind, Relation, ScalarId as B, Schema, SortExpr, SqlNotice, SubscriptBase, UnaryOp, Unresolved,
};
use rtdb_sql_syntax::{Lexer, Span, ast};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    order::PredicateOrder,
    value::Value,
};

use crate::PrepareOptions;
use crate::bind::{error, grammar_rejected, identifier, identifiers, ordinal, unsupported};
use crate::column_bindings::{ColumnBindings, HiddenColumn};
use crate::literal_admission::LiteralAdmission;
use crate::plan_ids::PlanIds;
use crate::planning_diagnostic::PlanningReport;
use crate::sql_step::{self, RegexpArgKind, ScalarArity, accepts_arity};
use crate::subquery::{ExpressionAttachment, ExpressionInput, ExpressionScope, SubqueryValue, negated_operator};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ReplacementKey {
    Expression(String),
    Aggregate(Span),
    Window(Span),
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

#[derive(Clone, Copy)]
pub(crate) enum EffectDemand {
    Scalar,
    Projection,
    Coalesce,
    NullOnly,
    ArrayShape,
}

pub(crate) struct ExpressionBinder<'bind, 'input> {
    pub(crate) state: &'bind mut ExpressionState<'input>,
    queries: &'bind mut dyn BindQuery<'input>,
    setting_metadata: bool,
    setting_effect_args: Vec<Expr>,
}

impl<'bind, 'input> ExpressionBinder<'bind, 'input> {
    pub(crate) fn new(state: &'bind mut ExpressionState<'input>, queries: &'bind mut dyn BindQuery<'input>) -> Self {
        Self { state, queries, setting_metadata: false, setting_effect_args: Vec::new() }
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
        self.expr_in(expression, ExpressionScope::Columns(schema), replacements)
    }

    pub(crate) fn expr_in(&mut self, expression: &ast::Expr, scope: ExpressionScope<'_>, replacements: &Replacements) -> Result<Expr> {
        self.expr_bound(expression, &mut ExpressionInput::Scalar(scope), replacements)
    }

    /// A complex query setting keeps its validated syntax, literals and parameter slots.
    pub(crate) fn setting_expr(&mut self, expression: &ast::Expr) -> Result<(Expr, Vec<Expr>)> {
        let mut binder = ExpressionBinder {
            state: &mut *self.state,
            queries: &mut *self.queries,
            setting_metadata: true,
            setting_effect_args: Vec::new(),
        };
        let bound = binder.expr(expression, &Schema::default(), &Replacements::new())?;
        Ok((bound, binder.setting_effect_args))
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
        self.expr_with_demand(expression, input, replacements, EffectDemand::Scalar)
    }

    pub(crate) fn projected_expr(
        &mut self,
        expression: &ast::Expr,
        input: &mut ExpressionInput<'_>,
        replacements: &Replacements,
    ) -> Result<Expr> {
        self.expr_with_demand(expression, input, replacements, EffectDemand::Projection)
    }

    pub(crate) fn expr_with_demand(
        &mut self,
        expression: &ast::Expr,
        input: &mut ExpressionInput<'_>,
        replacements: &Replacements,
        demand: EffectDemand,
    ) -> Result<Expr> {
        stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || self.expr_inner(expression, input, replacements, demand)).map_err(|anomaly| {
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
        demand: EffectDemand,
    ) -> Result<Expr> {
        if let ast::ExprKind::Call { over, .. } = &expression.kind {
            let key = if over.is_some() {
                ReplacementKey::Window(expression.span)
            } else {
                ReplacementKey::Aggregate(expression.span)
            };
            if let Some(field) = replacements.get(&key) {
                return Ok(field.expression());
            }
        }
        if !replacements.is_empty() {
            let key_text = expr_key(self.state.source, expression);
            if let Some(field) = replacements.get(&ReplacementKey::Expression(key_text)) {
                return Ok(field.expression());
            }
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
                        None => call(B::CurrentUser, Vec::new())?,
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
                        None if name.normalized() == "user" => call(B::CurrentUser, Vec::new())?,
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
                let idx = sql_step::parameter_one_based_to_zero_based(*index)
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
                if !sql_step::hex_literal_len_valid(hex.len()) {
                    return Err(error(format!(
                        "Cannot parse binary string expr: {prefix}('{hex}') - failed with message Odd number of characters."
                    )));
                }
                let bytes = hex
                    .as_bytes()
                    .chunks(2)
                    .map(|pair| {
                        std::str::from_utf8(pair)
                            .ok()
                            .and_then(|digits| u8::from_str_radix(digits, 16).ok())
                            .ok_or_else(|| error(format!("Cannot parse binary string expr: {prefix}('{hex}')")))
                    })
                    .collect::<Result<Vec<_>>>()?;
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
                            Expr::cast_target(Expr::Literal(admitted), self.cast_target(data_type)?)
                        }
                        ast::DataType::Uuid => Expr::cast_target(
                            Expr::Literal(Value::Utf8(value.clone())),
                            self.cast_target(data_type)?,
                        ),
                        ast::DataType::Uri => {
                            rtdb_value::uri::UriParts::parse(value).map_err(|failure| {
                                error(format!("Cannot parse uri: {}", failure.message.as_deref().unwrap_or("null")))
                            })?;
                            Expr::Literal(Value::Uri(value.clone()))
                        }
                        ast::DataType::Keyword => {
                            Expr::Literal(Value::Keyword(rtdb_value::id::Keyword::parse(value)?))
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
            ast::ExprKind::Nested(expr) => self.expr_with_demand(expr, input, replacements, demand)?,
            ast::ExprKind::Unary { op: ast::UnaryOp::Minus, expr }
                if matches!(
                    &expr.kind,
                    ast::ExprKind::Literal(ast::Literal::Number(value)) if value == "9223372036854775808"
                ) =>
            {
                Expr::Literal(Value::I64(i64::MIN))
            }
            ast::ExprKind::Unary { op, expr } => {
                let expr = self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?;
                match op {
                    ast::UnaryOp::Plus => expr,
                    ast::UnaryOp::Minus => negated(expr)?,
                    ast::UnaryOp::Not => Expr::unary(UnaryOp::Not, expr),
                    ast::UnaryOp::BitNot => Expr::unary_operator(UnaryOp::BitNot, expr)?,
                }
            }
            ast::ExprKind::Binary { left, op, right } => {
                if let Some(access) = crate::json_step::JsonAccess::operator(*op) {
                    let object = self.expr_bound(left, input, replacements)?;
                    self.expr_bound(right, input, replacements)?;
                    return access.lower(object, right);
                }
                let left = self.expr_bound(left, input, replacements)?;
                let right = self.expr_bound(right, input, replacements)?;
                match op {
                    ast::BinaryOp::RegexMatch => call(B::LikeRegex, vec![left, right, Expr::Literal(Value::Utf8(String::new()))])?,
                    ast::BinaryOp::RegexIMatch => call(B::LikeRegex, vec![left, right, Expr::Literal(Value::Utf8("i".into()))])?,
                    ast::BinaryOp::RegexNotMatch => Expr::unary(UnaryOp::Not, call(B::LikeRegex, vec![left, right, Expr::Literal(Value::Utf8(String::new()))])?),
                    ast::BinaryOp::RegexNotIMatch => Expr::unary(UnaryOp::Not, call(B::LikeRegex, vec![left, right, Expr::Literal(Value::Utf8("i".into()))])?),
                    other => {
                        let op = binary_operator(*other)?;
                        if op == BinaryOp::Concat {
                            reject_array_concat(&left.data_type(), &right.data_type())?;
                        }
                        if matches!(op, BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq) {
                            comparison(op, left, right)?
                        } else if matches!(op, BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Divide | BinaryOp::Modulo) {
                            let (left, right) = arithmetic_operands(left, right)?;
                            Expr::operator(op, left, right)?
                        } else {
                            Expr::operator(op, left, right)?
                        }
                    }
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
                let expr = self.expr_with_demand(expr, input, replacements, demand)?;
                let low = self.expr_bound(low, input, replacements)?;
                let high = self.expr_bound(high, input, replacements)?;
                let target = temporal_literal_target(&expr);
                let bound_target = temporal_literal_target(&low).or_else(|| temporal_literal_target(&high));
                let predicate = between(
                    cast_comparison_literal(expr, bound_target.as_ref()),
                    cast_comparison_literal(low, target.as_ref()),
                    cast_comparison_literal(high, target.as_ref()),
                    *symmetric,
                );
                if *negated { Expr::unary(UnaryOp::Not, predicate) } else { predicate }
            }
            ast::ExprKind::InList { expr, list, negated } => {
                let needle = self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?;
                let predicate = self.in_list(needle, list, input)?;
                if *negated { Expr::unary(UnaryOp::Not, predicate) } else { predicate }
            }
            ast::ExprKind::Like { expr, pattern, case_insensitive, negated, .. } => {
                Expr::Like {
                    expr: Box::new(self.expr_bound(expr, input, replacements)?),
                    pattern: Box::new(self.expr_bound(pattern, input, replacements)?),
                    escape: None,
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
                let matched = call(B::LikeRegex, vec![left, pat, flags])?;
                if *negated { Expr::unary(UnaryOp::Not, matched) } else { matched }
            }
            ast::ExprKind::PeriodPredicate { left, kind, right } => {
                let left = self.expr_bound(left, input, replacements)?;
                let right = self.expr_bound(right, input, replacements)?;
                call(period_predicate(*kind), vec![left, right])?
            }
            ast::ExprKind::Cast { expr, data_type } => Expr::written_cast(
                self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?,
                self.cast_target(data_type)?,
            )?,
            ast::ExprKind::AtTimeZone { expr, zone } => {
                let left = self.expr_bound(expr, input, replacements)?;
                let right = self.expr_bound(zone, input, replacements)?;
                call(B::AtTimeZone, vec![left, right])?
            }
            ast::ExprKind::Case { operand, branches, otherwise } => {
                let operand = operand
                    .as_ref()
                    .map(|value| self.expr_with_demand(value, input, replacements, demand))
                    .transpose()?;
                let target = operand.as_ref().and_then(temporal_literal_target);
                let mut can_reach = true;
                let branches = branches
                    .iter()
                    .map(|(cond, result)| {
                        let candidate = self.expr_bound(cond, input, replacements)?;
                        let never = operand.is_none() && matches!(candidate, Expr::Literal(Value::Bool(false) | Value::Null));
                        let demand = if can_reach && !never { EffectDemand::Scalar } else { EffectDemand::NullOnly };
                        if operand.is_none() && matches!(candidate, Expr::Literal(Value::Bool(true))) {
                            can_reach = false;
                        }
                        Ok((
                            if operand.is_some() {
                                cast_comparison_literal(candidate, target.as_ref())
                            } else {
                                Expr::unary(UnaryOp::IsTrue, candidate)
                            },
                            self.expr_with_demand(result, input, replacements, demand)?,
                        ))
                    })
                    .collect::<Result<_>>()?;
                let demand = if can_reach { EffectDemand::Scalar } else { EffectDemand::NullOnly };
                let otherwise = Box::new(
                    otherwise
                        .as_ref()
                        .map(|value| self.expr_with_demand(value, input, replacements, demand))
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
                if units.is_some() && !scalar.is(B::Length) {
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
                let mut can_reach = true;
                let mut bound_args = args
                    .iter()
                    .enumerate()
                    .map(|(index, arg)| match arg {
                        ast::CallArg::Expr(expr) => {
                            if scalar.is(B::RegexpReplace) && index > 0 {
                                regexp_replace_literal(expr, index, args.len())
                            } else if scalar.is(B::DateTrunc) && index == 0 {
                                Ok(Expr::Literal(Value::Utf8(trunc_field(expr)?)))
                            } else {
                                let demand = if index == 0 && matches!(scalar.builtin(), Some(B::ArrayLength | B::ArrayLower | B::ArrayUpper | B::Cardinality)) {
                                    EffectDemand::ArrayShape
                                } else if !can_reach
                                    || scalar.builtin().is_some_and(uri_component)
                                    || matches!(scalar.builtin(), Some(B::Mod | B::ColDescription | B::PgIndexamHasProperty
                                        | B::Abs | B::Length | B::CurrentSchemas | B::CurrentSetting | B::Greatest | B::Least))
                                {
                                    EffectDemand::NullOnly
                                } else if scalar.is(B::Coalesce) {
                                    match demand {
                                        EffectDemand::Projection => EffectDemand::Coalesce,
                                        demand => demand,
                                    }
                                } else if index == 0 && scalar.is(B::Nullif)
                                    || index > 0 && scalar.is(B::Format)
                                {
                                    match demand {
                                        EffectDemand::Coalesce => EffectDemand::Projection,
                                        demand => demand,
                                    }
                                } else {
                                    EffectDemand::Scalar
                                };
                                let value = self.expr_with_demand(expr, input, replacements, demand)?;
                                if scalar.is(B::Coalesce) && matches!(&value,
                                    Expr::Literal(value) if !matches!(value, Value::Null | Value::Undefined)
                                ) {
                                    can_reach = false;
                                }
                                Ok(value)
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
                        ScalarName::Builtin(character_length_function(unit_ident)?)
                    }
                    None => scalar,
                };
                // Without characters SQL strips spaces, as `TRIM(text)` does, and the shared function all white space.
                if let ScalarName::Builtin(B::Trim | B::Ltrim | B::Rtrim) = scalar && bound_args.len() == 1 {
                    bound_args.push(Expr::Literal(Value::Utf8(" ".into())));
                }
                match scalar {
                    ScalarName::PgSleep | ScalarName::PgSleepFor => {
                        let Some(source) = bound_args.into_iter().next() else {
                            return Err(error("PG_SLEEP requires one argument"));
                        };
                        let target = CastTarget::Duration {
                            unit: rtdb_value::logical::TimeUnit::Millisecond,
                            precision: None,
                        };
                        let source = Expr::written_cast(source, target)?;
                        let catalog = rtdb_lang::FunctionCatalog::shared_builtins();
                        let selected = catalog.select_scalar(B::Sleep, &[source.data_type()])?;
                        let args = vec![source];
                        let rtdb_lang::Selected::Effect { dispatch, result_type } = selected else {
                            return Err(error("SLEEP requires an effect callable"));
                        };
                        if self.setting_metadata {
                            self.setting_effect_args.extend(args);
                            return Ok(Expr::Literal(Value::Null));
                        }
                        match demand {
                            EffectDemand::Projection => {
                                let output = self.internal_field("_sleep".to_owned(), result_type)?;
                                let value = output.expression();
                                input.attach(ExpressionAttachment::Effect { dispatch, args, output })?;
                                value
                            }
                            EffectDemand::NullOnly | EffectDemand::Coalesce if result_type == LogicalType::Null => Expr::Literal(Value::Null),
                            _ => call(B::Sleep, args)?,
                        }
                    }
                    ScalarName::Series(series) => self.series(series, bound_args)?,
                    ScalarName::Builtin(id) => match id {
                        B::Concat => {
                            let parts = bound_args
                                .into_iter()
                                .map(|arg| {
                                    Ok(Expr::Coalesce(vec![
                                        call(B::SqlStr, vec![arg])?,
                                        Expr::Literal(Value::Utf8(String::new())),
                                    ]))
                                })
                                .collect::<Result<Vec<_>>>()?;
                            match <[Expr; 1]>::try_from(parts) {
                                Ok([only]) => only,
                                Err(parts) => call(id, parts)?,
                            }
                        }
                        B::Coalesce => Expr::Coalesce(bound_args),
                        B::Mod => match <[Expr; 2]>::try_from(bound_args) {
                            Ok([left, right]) => { let (left, right) = arithmetic_operands(left, right)?; call(id, vec![left, right])? }
                            Err(args) => call(id, args)?,
                        },
                        B::Nullif => nullif(bound_args)?,
                        B::PeriodOverlaps => crate::period::overlaps(bound_args)?,
                        B::RangeBins => {
                            let mut iter = bound_args.into_iter();
                            let (Some(stride), Some(period)) = (iter.next(), iter.next()) else {
                                return Err(error("RANGE_BINS requires a stride and a period"));
                            };
                            let mut lowered = vec![
                                stride,
                                call(B::Lower, vec![period.clone()])?,
                                call(B::Upper, vec![period])?,
                            ];
                            if let Some(origin) = iter.next() {
                                lowered.push(origin);
                            }
                            call(id, lowered)?
                        }
                        _ if self.setting_metadata => setting_call(sql_rule(id), bound_args)?,
                        _ => call(sql_rule(id), bound_args)?,
                    },
                }
            }
            ast::ExprKind::Extract { field, expr } => {
                let name = crate::types::extract_field_name(*field)?;
                let source = self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?;
                if matches!(field, ast::DateTimeField::TimezoneHour | ast::DateTimeField::TimezoneMinute)
                    && source.data_type().legs().iter().any(has_no_offset)
                {
                    return Err(Anomaly::from_code(
                        rtdb_lang::errors::INVALID_FIELD,
                        format!("EXTRACT {name} requires a timestamp with a time zone"),
                    ));
                }
                match field {
                    ast::DateTimeField::Second => call(B::SqlSecond, vec![source])?,
                    ast::DateTimeField::Epoch => {
                        let source_type = source.data_type();
                        if source_type.legs().iter().any(|leg| matches!(leg, LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli))) {
                            return Err(Anomaly::from_code(
                                rtdb_lang::errors::INVALID_FIELD,
                                format!("EXTRACT {name} is unsupported for {source_type:?}"),
                            ));
                        }
                        call(B::SqlEpoch, vec![source])?
                    }
                    _ => call(B::Extract, vec![Expr::Literal(Value::Utf8(name.into())), source])?,
                }
            }
            ast::ExprKind::Array(elements) => {
                let element_demand = if matches!(demand, EffectDemand::ArrayShape) { EffectDemand::NullOnly } else { EffectDemand::Scalar };
                Expr::List(elements.iter().map(|expr| self.expr_with_demand(expr, input, replacements, element_demand)).collect::<Result<_>>()?)
            }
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
                let index = self.expr_bound(index, input, replacements)?;
                Expr::subscript(target, index, SubscriptBase::One)?
            }
            ast::ExprKind::Position { needle, haystack, units } => {
                let needle = self.expr_bound(needle, input, replacements)?;
                let haystack = self.expr_bound(haystack, input, replacements)?;
                let func = match units {
                    Some(u) => position_unit_function(u)?,
                    None => B::Position,
                };
                call(func, vec![needle, haystack])?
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
                call(B::Substring, args)?
            }
            ast::ExprKind::Overlay { expr, placing, from, length, .. } => {
                let target = self.expr_bound(expr, input, replacements)?;
                let repl = self.expr_bound(placing, input, replacements)?;
                let start = self.expr_bound(from, input, replacements)?;
                let len = match length {
                    Some(expr) => self.expr_bound(expr, input, replacements)?,
                    None => call(B::DefaultOverlayLength, vec![repl.clone()])?,
                };
                call(B::SqlOverlay, vec![target, repl, start, len])?
            }
            ast::ExprKind::Trim { side, chars, expr } => {
                let mut args = vec![self.expr_bound(expr, input, replacements)?];
                args.push(match chars {
                    Some(what) => self.expr_bound(what, input, replacements)?,
                    None => Expr::Literal(Value::Utf8(" ".into())),
                });
                let name = match side {
                    ast::TrimSide::Leading => B::Ltrim,
                    ast::TrimSide::Trailing => B::Rtrim,
                    ast::TrimSide::Both => B::Trim,
                };
                call(name, args)?
            }
            ast::ExprKind::Period { from, to } => call(
                B::Period,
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
        call(B::GenerateSeries, args)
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
        let argument = if kind == AggregateFunction::SqlSum { argument.map(exact_sum_input) } else { argument };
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
                    | AggregateFunction::SqlSum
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

/// The tokens of an expression, one space apart, with each parameter as its index.
/// Two expressions share a key only if they have the same tokens, so white space inside a literal or a quoted name counts.
pub(crate) fn expr_key(source: &str, expr: &ast::Expr) -> String {
    let raw = expr.span.slice(source);
    let Ok(tokens) = Lexer::new(raw).token_spans() else { return raw.to_owned() };
    let mut parameters = BTreeMap::new();
    if raw.contains(['?', '$']) {
        let mut pending = vec![expr];
        while let Some(node) = pending.pop() {
            if let ast::ExprKind::Parameter { index: Some(index) } = node.kind {
                parameters.insert(node.span.start, index);
            } else {
                pending.extend(children(node));
            }
        }
    }
    let mut key = String::with_capacity(raw.len());
    for token in tokens {
        if !key.is_empty() {
            key.push(' ');
        }
        match parameters.get(&(expr.span.start + token.start)) {
            Some(index) => {
                key.push('$');
                key.push_str(&index.to_string());
            }
            None => key.push_str(token.slice(raw)),
        }
    }
    key
}

fn object_name_str(name: &ast::ObjectName) -> String {
    name.parts
        .iter()
        .map(|p| if p.quoted { format!("\"{}\"", p.value) } else { p.value.clone() })
        .collect::<Vec<_>>()
        .join(".")
}

fn niladic_function(n: ast::NiladicFunction) -> B {
    match n {
        ast::NiladicFunction::CurrentCatalog | ast::NiladicFunction::CurrentDatabase => B::CurrentDatabase,
        ast::NiladicFunction::CurrentDate => B::CurrentDate,
        ast::NiladicFunction::CurrentSchema => B::CurrentSchema,
        ast::NiladicFunction::CurrentTime => B::CurrentTime,
        ast::NiladicFunction::CurrentTimestamp => B::CurrentTimestamp,
        ast::NiladicFunction::CurrentUser | ast::NiladicFunction::SessionUser | ast::NiladicFunction::User => {
            B::CurrentUser
        }
        ast::NiladicFunction::LocalDate => B::LocalDate,
        ast::NiladicFunction::LocalTime => B::LocalTime,
        ast::NiladicFunction::LocalTimestamp => B::LocalTimestamp,
    }
}

/// The function that decides a predicate, which XTQL calls too.
fn period_predicate(kind: ast::PeriodPredicateKind) -> B {
    use ast::PeriodPredicateKind as P;
    match kind {
        P::Contains => B::PeriodContains,
        P::Equals => B::PeriodEquals,
        P::Overlaps => B::PeriodOverlaps,
        P::StrictlyContains => B::PeriodStrictlyContains,
        P::StrictlyOverlaps => B::PeriodStrictlyOverlaps,
        P::Precedes => B::PeriodPrecedes,
        P::StrictlyPrecedes => B::PeriodStrictlyPrecedes,
        P::ImmediatelyPrecedes => B::PeriodImmediatelyPrecedes,
        P::Succeeds => B::PeriodSucceeds,
        P::StrictlySucceeds => B::PeriodStrictlySucceeds,
        P::ImmediatelySucceeds => B::PeriodImmediatelySucceeds,
        P::Lags => B::PeriodLags,
        P::StrictlyLags => B::PeriodStrictlyLags,
        P::ImmediatelyLags => B::PeriodImmediatelyLags,
        P::Leads => B::PeriodLeads,
        P::StrictlyLeads => B::PeriodStrictlyLeads,
        P::ImmediatelyLeads => B::PeriodImmediatelyLeads,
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

/// The input of an SQL SUM. Decimals together with integers become one DECIMAL that holds every digit of both.
/// Where no DECIMAL of at most 64 digits does, the SUM refuses the input.
fn exact_sum_input(input: Expr) -> Expr {
    use rtdb_value::logical::ScalarType as S;
    let mut common: Option<S> = None;
    let (mut decimal, mut integer) = (false, false);
    for leg in &input.data_type().legs() {
        let scalar = match leg {
            LogicalType::Null => continue,
            LogicalType::Scalar(scalar) => scalar,
            _ => return input,
        };
        match scalar {
            S::Decimal { .. } => decimal = true,
            S::I8 | S::I16 | S::I32 | S::I64 => integer = true,
            _ => return input,
        }
        let Some(next) = common.as_ref().map_or_else(|| Some(scalar.clone()), |common| rtdb_lang::promote_scalar(common, scalar)) else { return input };
        common = Some(next);
    }
    if let (true, true, Some(S::Decimal { precision, scale, .. })) = (decimal, integer, common)
        && let Ok(target) = CastTarget::decimal(Some(precision.into()), Some(scale.into()))
    {
        return Expr::cast_target(input, target);
    }
    input
}

pub(crate) fn aggregate_type(function: &AggregateFunction, argument: &LogicalType) -> Result<LogicalType> {
    let output = rtdb_lang::aggregate::output_type_for(function.id(), argument, false, false)?;
    Ok(if *function == AggregateFunction::SqlSum { sum_type(output) } else { output })
}

/// The type of an SQL SUM. A total can have more digits than its input, so a decimal one declares every digit that its
/// width holds.
fn sum_type(output: LogicalType) -> LogicalType {
    use rtdb_value::logical::ScalarType as S;
    match output {
        LogicalType::Maybe(total) => sum_type(*total).maybe(),
        LogicalType::Scalar(S::Decimal { precision, scale, bit_width }) => {
            LogicalType::Scalar(S::Decimal { precision: rtdb_lang::aggregate_inputs::sum_digits(precision, bit_width), scale, bit_width })
        }
        output => output,
    }
}

pub(crate) fn bare_scalar_name(name: &rtdb_plan::Identifier, parts: usize) -> Option<B> {
    if name.quoted {
        return None;
    }
    let function = name.text.to_ascii_lowercase();
    match function.as_str() {
        "current_catalog" | "current_database" if parts <= 2 => Some(B::CurrentDatabase),
        "current_user" if parts <= 2 => Some(B::CurrentUser),
        "current_schema" if parts <= 2 => Some(B::CurrentSchema),
        "current_timestamp" | "now" if parts == 1 => Some(B::CurrentTimestamp),
        "current_date" if parts == 1 => Some(B::CurrentDate),
        "current_time" if parts == 1 => Some(B::CurrentTime),
        "current_timezone" if parts == 1 => Some(B::CurrentTimezone),
        "localtimestamp" | "local_timestamp" if parts == 1 => Some(B::LocalTimestamp),
        "localtime" | "local_time" if parts == 1 => Some(B::LocalTime),
        "localdate" | "local_date" if parts == 1 => Some(B::LocalDate),
        "snapshot_token" if parts == 1 => Some(B::SnapshotToken),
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
        "pg_get_userbyid" if count.is_some() => (Value::Utf8("rtdb".into()), column()),
        "pg_get_indexdef" if count.is_some() => (Value::Null, matches!(count, Some(1 | 3))),
        "pg_get_expr" => (Value::Null, matches!(count, None | Some(2 | 3))),
        // Advisory locks cannot be taken here, so none is left to give up. Poolers ask for it between two users.
        "pg_advisory_unlock_all" if count.is_some() => (Value::Null, count == Some(0)),
        "_pg_expandarray" => (Value::Null, matches!(count, None | Some(1))),
        _ => return Ok(None),
    };
    if !valid {
        return Err(error(format!("Invalid arguments to {name}")));
    }
    Ok(Some(Expr::Literal(value)))
}

fn reject_array_concat(left: &LogicalType, right: &LogicalType) -> Result<()> {
    use ScalarType as S;
    for operand in [left, right] {
        let LogicalType::List { kind: rtdb_value::logical::ListKind::List, element } = operand else { continue; };
        let element = match element.as_ref() {
            LogicalType::Scalar(S::I8) => "<Int(8, true)>".into(),
            LogicalType::Scalar(S::I16) => "<Int(16, true)>".into(),
            LogicalType::Scalar(S::I32) => "<Int(32, true)>".into(),
            LogicalType::Scalar(S::I64) => "<Int(64, true)>".into(),
            element => format!("<{}>", element.type_head()),
        };
        return Err(rtdb_value::error::Anomaly::from_code(crate::errors::ILLEGAL_ARG, format!("No matching clause: [<List> {element}]")));
    }
    Ok(())
}

fn character_length_function(unit: &ast::Ident) -> Result<B> {
    match unit.value.as_str() {
        "CHARACTERS" => Ok(B::Length),
        "OCTETS" => Ok(B::OctetLength),
        other => Err(rtdb_value::error::Anomaly::from_code(crate::errors::ILLEGAL_ARG, format!("No matching clause: {other}"))),
    }
}

fn position_unit_function(unit: &ast::Ident) -> Result<B> {
    match unit.value.as_str() {
        "CHARACTERS" => Ok(B::Position),
        "OCTETS" => Ok(B::OctetPosition),
        other => Err(rtdb_value::error::Anomaly::from_code(crate::errors::ILLEGAL_ARG, format!("No matching clause: {other}"))),
    }
}

pub(crate) enum Series {
    Range,
    GenerateSeries,
}

pub(crate) enum ScalarName {
    Builtin(B),
    Series(Series),
    PgSleep,
    PgSleepFor,
}

impl ScalarName {
    pub(crate) fn builtin(&self) -> Option<B> {
        match self {
            Self::Builtin(id) => Some(*id),
            Self::Series(_) | Self::PgSleep | Self::PgSleepFor => None,
        }
    }

    pub(crate) fn is(&self, function: B) -> bool {
        self.builtin() == Some(function)
    }

    pub(crate) fn spelling(&self) -> &'static str {
        match self {
            Self::Builtin(id) => id.canonical_name(),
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
                if accepts_arity(ScalarArity::TwoOrThree, count) {
                    Ok(())
                } else {
                    Err(error(format!("Function {name} requires two or three arguments")))
                }
            }
            Self::PgSleep | Self::PgSleepFor => {
                if accepts_arity(ScalarArity::Unary, count) {
                    Ok(())
                } else {
                    Err(error(format!("Function {name} requires one argument")))
                }
            }
            Self::Builtin(id) => match id {
                B::RangeBins => {
                    if accepts_arity(ScalarArity::TwoOrThree, count) {
                        Ok(())
                    } else {
                        Err(error("RANGE_BINS requires a stride, period and optional origin"))
                    }
                }
                B::RegexpReplace if !accepts_arity(ScalarArity::RegexpReplace, count) => {
                    Err(grammar_rejected("REGEXP_REPLACE argument count"))
                }
                B::PeriodOverlaps => Ok(()),
                B::Coalesce if !accepts_arity(ScalarArity::Nonempty, count) => Err(grammar_rejected("COALESCE with no arguments")),
                B::CosineDistance if !accepts_arity(ScalarArity::Binary, count) => Err(error("COSINE_DISTANCE requires two arguments")),
                B::Concat | B::Str | B::Least | B::Greatest if !accepts_arity(ScalarArity::Nonempty, count) => {
                    Err(error(format!("Function {name} arity mismatch: expected at least 1 argument")))
                }
                _ => Ok(()),
            },
        }
    }
}

fn uri_component(id: B) -> bool {
    matches!(id, B::UriScheme | B::UriUserInfo | B::UriHost | B::UriPort | B::UriPath | B::UriQuery | B::UriFragment)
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
    let ([last] | [_, last]) = names.as_slice() else {
        return Err(unknown());
    };
    let spelling = last.normalized();
    let catalog = rtdb_lang::FunctionCatalog::shared_builtins();
    let name = if spelling == "version" && matches!(names.as_slice(), [schema, _] if schema.normalized() == "xt") {
        ScalarName::Builtin(B::XtVersion)
    } else if spelling == "pg_sleep" && names.len() == 1 {
        ScalarName::PgSleep
    } else if spelling == "pg_sleep_for" && names.len() == 1 {
        ScalarName::PgSleepFor
    } else {
        match catalog.resolve(&spelling) {
            Some(rtdb_lang::Resolved::Table(rtdb_lang::TableFnId::Range)) if !last.quoted => ScalarName::Series(Series::Range),
            Some(rtdb_lang::Resolved::Table(rtdb_lang::TableFnId::GenerateSeries)) if !last.quoted => ScalarName::Series(Series::GenerateSeries),
            Some(rtdb_lang::Resolved::Scalar(id)) if !id.is_bitwise() => {
                if matches!(id,
                    B::CurrentUser | B::Like | B::Ilike | B::LikeRegex
                    | B::Double | B::MetaDouble | B::DistinctFrom | B::Compare | B::CompareNullsFirst
                    | B::CompareNullsLast | B::GetField | B::IsTrue | B::IsFalse | B::Sleep | B::Random
                    | B::PeriodContains | B::PeriodEquals | B::PeriodStrictlyContains | B::PeriodStrictlyOverlaps
                    | B::PeriodPrecedes | B::PeriodStrictlyPrecedes | B::PeriodImmediatelyPrecedes
                    | B::PeriodSucceeds | B::PeriodStrictlySucceeds | B::PeriodImmediatelySucceeds
                    | B::PeriodLeads | B::PeriodStrictlyLeads | B::PeriodImmediatelyLeads
                    | B::PeriodLags | B::PeriodStrictlyLags | B::PeriodImmediatelyLags
                ) || (last.quoted && (matches!(id, B::Coalesce | B::CurrentSchema | B::Length) || uri_component(id)))
                    || (names.len() == 2 && !matches!(id,
                        B::Version | B::CurrentSchema | B::CurrentSchemas | B::CurrentDatabase
                        | B::Abs | B::Log10 | B::Sinh | B::Cosh | B::Tanh | B::Mod
                        | B::FormatType | B::ColDescription | B::PgIndexamHasProperty
                    ))
                {
                    return Err(unknown());
                }
                ScalarName::Builtin(id)
            }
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
            let first_unsigned = args.first().map(|arg| matches!(arg, ast::CallArg::Expr(e) if is_precision(e)));
            if !sql_step::temporal_call_precision_ok(name == B::CurrentTimestamp, first_unsigned) {
                return Err(error("Temporal precision requires an unsigned integer literal"));
            }
        }
        B::DateTrunc => {
            if !accepts_arity(ScalarArity::TwoOrThree, args.len()) {
                return Err(error("DATE_TRUNC requires two or three arguments"));
            }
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

/// The function that SQL calls by a name whose shared function follows another rule than SQL.
fn sql_rule(id: B) -> B {
    match id {
        B::Sqrt => B::SqlSqrt,
        B::Exp => B::SqlExp,
        B::Ln => B::SqlLn,
        B::Log10 => B::SqlLog10,
        B::Log => B::SqlLog,
        B::Power => B::SqlPower,
        B::Sin => B::SqlSin,
        B::Cos => B::SqlCos,
        B::Tan => B::SqlTan,
        B::Asin => B::SqlAsin,
        B::Acos => B::SqlAcos,
        B::Round => B::SqlRound,
        B::ArrayLength => B::SqlArrayLength,
        B::ArrayLower => B::SqlArrayLower,
        B::ArrayUpper => B::SqlArrayUpper,
        B::TrimArray => B::SqlTrimArray,
        B::Replace => B::SqlReplace,
        B::Format => B::SqlFormat,
        B::Str => B::SqlStr,
        id => id,
    }
}

/// Whether a value of this type names no offset from UTC, so that its time zone fields do not exist.
fn has_no_offset(leg: &LogicalType) -> bool {
    matches!(leg, LogicalType::Scalar(
        ScalarType::DateDay | ScalarType::DateMilli | ScalarType::Timestamp { timezone: None, .. }
    ))
}

fn setting_call(id: B, args: Vec<Expr>) -> Result<Expr> {
    let catalog = rtdb_lang::FunctionCatalog::shared_builtins();
    let types = vec![LogicalType::Nothing; args.len()];
    let rtdb_lang::Selected::Compute { dispatch, result_type } = catalog.select_scalar(id, &types)? else {
        return Err(error("A query setting requires a scalar callable"));
    };
    Ok(Expr::Call { dispatch, args, return_type: result_type })
}

pub(crate) fn call(id: B, args: Vec<Expr>) -> Result<Expr> {
    rtdb_plan::call_analyzer(id, &args)?;
    Expr::call(id, args)
}

/// The operands of SQL `+ - * / %`. A REAL that can meet an integer is computed as a DOUBLE, because a REAL cannot hold
/// every INTEGER. The types of the two operands decide it, not the values of a row.
fn arithmetic_operands(left: Expr, right: Expr) -> Result<(Expr, Expr)> {
    use rtdb_value::logical::ScalarType as S;
    let holds = |expr: &Expr, wanted: fn(&S) -> bool| expr.data_type().legs().iter().any(|leg| matches!(leg, LogicalType::Scalar(scalar) if wanted(scalar)));
    let real: fn(&S) -> bool = |scalar| matches!(scalar, S::F32);
    let integer: fn(&S) -> bool = |scalar| matches!(scalar, S::I8 | S::I16 | S::I32 | S::I64);
    let ((left_real, left_integer), (right_real, right_integer)) = ((holds(&left, real), holds(&left, integer)), (holds(&right, real), holds(&right, integer)));
    if !sql_step::arithmetic_needs_real_widening(left_real, left_integer, right_real, right_integer) {
        return Ok((left, right));
    }
    let widened = |expr: Expr, is_real: bool| if is_real { call(B::RealAsDouble, vec![expr]) } else { Ok(expr) };
    Ok((widened(left, left_real)?, widened(right, right_real)?))
}

fn negated(expr: Expr) -> Result<Expr> {
    Ok(match expr {
        Expr::Literal(Value::I64(value)) => match sql_step::negate_i64_literal(value) {
            Some(neg) => Expr::Literal(Value::I64(neg)),
            None => Expr::unary_operator(UnaryOp::Negate, Expr::Literal(Value::I64(value)))?,
        },
        Expr::Literal(Value::F64(value)) => Expr::Literal(Value::F64(-value)),
        expr => Expr::unary_operator(UnaryOp::Negate, expr)?,
    })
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
        "sum" => AggregateFunction::SqlSum,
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

pub(crate) fn window_calls<'a>(expr: &'a ast::Expr, output: &mut Vec<&'a ast::Expr>) {
    if let ast::ExprKind::InList { expr, .. } = &expr.kind {
        window_calls(expr, output);
        return;
    }
    if let ast::ExprKind::Call { over: Some(_), .. } = &expr.kind {
        output.push(expr);
        return;
    }
    for child in children(expr) {
        window_calls(child, output);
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
    ) || matches!(&expr.kind, ast::ExprKind::InList { list, .. } if sql_step::in_list_uses_subquery(list.len(), list.iter().any(row_constructor)))
        || children(expr).into_iter().any(contains_subquery)
}

fn row_constructor(expr: &ast::Expr) -> bool {
    match &expr.kind {
        ast::ExprKind::Tuple(_) => true,
        ast::ExprKind::Call { name, .. } => {
            let names = identifiers(name);
            matches!(names.as_slice(), [name] if !name.quoted && name.normalized() == "row")
        }
        _ => false,
    }
}

pub(crate) fn references_unqualified_names(expr: &ast::Expr, names: &std::collections::BTreeSet<String>) -> bool {
    matches!(&expr.kind, ast::ExprKind::Ident(name) if names.contains(&identifier(name).normalized()))
        || children(expr).into_iter().any(|expr| references_unqualified_names(expr, names))
}

fn temporal_literal_target(expr: &Expr) -> Option<CastTarget> {
    let mut present = expr.data_type().legs().into_iter().filter(|leg| *leg != LogicalType::Null);
    let Some(LogicalType::Scalar(target)) = present.next() else { return None };
    if present.next().is_some() || !rtdb_lang::is_temporal_scalar(&target) {
        return None;
    }
    Some(CastTarget::fixed(LogicalType::Scalar(target)))
}

fn cast_comparison_literal(expr: Expr, target: Option<&CastTarget>) -> Expr {
    match (expr, target) {
        (literal @ Expr::Literal(Value::Utf8(_)), Some(target)) => Expr::cast_target(literal, target.clone()),
        (expr, _) => expr,
    }
}

/// Whether a value of `left` and one of `right` can be byte buffers of two kinds: text, keyword, UUID or binary.
/// SQL orders such a pair by its own rule ([`PredicateOrder::Sql`]). A value of unknown type can be of any kind.
fn mixes_byte_kinds(left: &LogicalType, right: &LogicalType) -> bool {
    let mask = |ty: &LogicalType| ty.legs().iter().fold(0u8, |bits, leg| bits | match leg {
        LogicalType::Scalar(ScalarType::Utf8) => 1u8,
        LogicalType::Scalar(ScalarType::Keyword) => 2u8,
        LogicalType::Scalar(ScalarType::Uuid) => 4u8,
        LogicalType::Scalar(ScalarType::Binary | ScalarType::FixedSizeBinary(_)) => 8u8,
        _ => 0u8,
    });
    sql_step::mixes_byte_kind_masks(*left == LogicalType::Nothing, mask(left), *right == LogicalType::Nothing, mask(right))
}

/// `left op right` for a comparison operator, in SQL's own order. Operands that share one kind keep the plain operator,
/// which scans and indexes read.
pub(crate) fn compared(op: BinaryOp, left: Expr, right: Expr) -> Result<Expr> {
    if matches!(op, BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq)
        && mixes_byte_kinds(&left.data_type(), &right.data_type())
    {
        return Ok(Expr::binary(op, call(B::SqlCompare, vec![left, right])?, Expr::Literal(Value::I32(0))));
    }
    Ok(Expr::binary(op, left, right))
}

fn between(operand: Expr, low: Expr, high: Expr, symmetric: bool) -> Expr {
    let subject = operand.data_type();
    if [&low, &high].into_iter().any(|bound| mixes_byte_kinds(&subject, &bound.data_type())) {
        return Expr::Between {
            operand: Box::new(operand), low: Box::new(low), high: Box::new(high), symmetric, order: PredicateOrder::Sql,
        };
    }
    Expr::between(operand, low, high, symmetric)
}

pub(crate) fn comparison(op: BinaryOp, left: Expr, right: Expr) -> Result<Expr> {
    let (left, right) = comparison_operands(left, right);
    compared(op, left, right)
}

/// The operands of a comparison, a text literal beside a date or a time as one.
pub(crate) fn comparison_operands(left: Expr, right: Expr) -> (Expr, Expr) {
    let left_target = temporal_literal_target(&left);
    let right_target = temporal_literal_target(&right);
    (cast_comparison_literal(left, right_target.as_ref()), cast_comparison_literal(right, left_target.as_ref()))
}

fn regexp_replace_literal(expr: &ast::Expr, index: usize, arity: usize) -> Result<Expr> {
    use ast::{ExprKind, Literal, UnaryOp};
    let (expr, negative) = match &expr.kind {
        ExprKind::Unary { op: UnaryOp::Minus, expr } => (expr.as_ref(), true),
        _ => (expr, false),
    };
    let parsed = match sql_step::regexp_replace_arg_kind(index, arity, negative) {
        RegexpArgKind::StringOnly => match &expr.kind {
            ExprKind::Literal(Literal::String(text)) => Some(Expr::Literal(Value::Utf8(text.clone()))),
            _ => None,
        },
        RegexpArgKind::IntegerOnly => parse_signed_i64_literal(expr, negative).map(|value| Expr::Literal(Value::I64(value))),
        RegexpArgKind::Rejected => None,
    };
    parsed.ok_or_else(|| grammar_rejected("REGEXP_REPLACE requires literal pattern, replacement, position and flags"))
}

fn parse_signed_i64_literal(expr: &ast::Expr, negative: bool) -> Option<i64> {
    let ast::ExprKind::Literal(ast::Literal::Number(number)) = &expr.kind else { return None };
    let value = number.parse::<i128>().ok()?;
    let signed = if negative { value.checked_neg()? } else { value };
    i64::try_from(signed).ok()
}

fn nullif(args: Vec<Expr>) -> Result<Expr> {
    let [left, right] = match <[Expr; 2]>::try_from(args) {
        Ok(operands) => operands,
        Err(args) => return call(B::Nullif, args),
    };
    let target = temporal_literal_target(&left);
    call(B::Nullif, vec![left, cast_comparison_literal(right, target.as_ref())])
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
        ast::ExprKind::Like { expr, pattern, .. } => vec![expr, pattern],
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
