use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{
    AggregateExpr, AggregateFunction, BinaryOp, CastTarget, Expr, Field, PercentileFraction,
    PercentileKind, Relation, ScalarId as B, Schema, SortExpr, SqlNotice, SubscriptBase, UnaryOp, Unresolved,
};
use rtdb_sql_syntax::{Lexer, Span, ast, ast::ExprKind as K};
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod call_step;
pub(crate) use call_step::{ScalarName, Series};
use call_step::{BindArgument, ScalarInputs, niladic_function, period_predicate, sql_rule};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod expression_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lowering_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sum_step;
use lowering_step::{Fraction, FractionVerdict, Operand, OperandVerdict, OrdinaryAggregate};
use expression_step::{
    self as step, AggregateCall, AggregateForm, CatalogAnswer, CatalogName, EffectDemand,
    Quantifier, SleepAnswer, SumInputs,
};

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

fn with_negation(expr: Expr, negated: bool) -> Expr {
    step::predicate(expr, negated, |value| Expr::unary(UnaryOp::Not, value))
}

fn is_test(expr: Expr, test: ast::IsTest) -> Expr {
    use call_step::TruthTest;
    let (test, negated) = call_step::truth_step(test);
    let op = match test {
        TruthTest::Null => UnaryOp::IsNull,
        TruthTest::NotNull => UnaryOp::IsNotNull,
        TruthTest::True => UnaryOp::IsTrue,
        TruthTest::False => UnaryOp::IsFalse,
        TruthTest::Unknown => UnaryOp::IsUnknown,
    };
    with_negation(Expr::unary(op, expr), negated)
}

fn scalar_unit<'a>(
    name: &ast::ObjectName, modified: bool, units: Option<&'a ast::Ident>, treatment: bool,
) -> Result<step::LengthUnit<&'a ast::Ident>> {
    let raw = object_name_str(name);
    let aggregate = aggregate_function(&raw).is_some() || percentile_kind(&raw).is_some();
    step::scalar_syntax(aggregate, modified, units, treatment).map_err(|refusal| match refusal {
        step::ScalarRefusal::Aggregate => error("Aggregates are not allowed in this context"),
        step::ScalarRefusal::Modifier => grammar_rejected("A scalar function modifier"),
    })
}

fn date_legs(source: &Expr) -> Option<LogicalType> {
    let ty = source.data_type();
    let has_date = ty.legs().iter().any(|leg| matches!(leg,
        LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli)
    ));
    has_date.then_some(ty)
}

fn binary_string(prefix: &str, hex: &str) -> Result<Expr> {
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
    Ok(Expr::Literal(Value::Binary(bytes)))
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
        let (descending, nulls_first) = crate::sql_step::sort_flags(order.descending, order.nulls_first);
        Ok(SortExpr { expr, descending, nulls_first })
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

    fn identifier_value(
        &mut self, names: &[rtdb_plan::Identifier], input: &ExpressionInput<'_>, user_fallback: bool,
    ) -> Result<Expr> {
        let bare = names.last().and_then(|name| bare_scalar_name(name, names.len()));
        step::name_binding(
            bare.map(|function| call(function, Vec::new())),
            || catalog_constant(names, None).transpose(),
            || match input.scope().resolve(&mut self.state.columns, &mut self.state.ids, names)? {
                Some(column) => Ok(column),
                None if user_fallback => call(B::CurrentUser, Vec::new()),
                None => self.state.report.missing_column(names),
            },
        )
    }

    fn expr_inner(
        &mut self,
        expression: &ast::Expr,
        input: &mut ExpressionInput<'_>,
        replacements: &Replacements,
        demand: EffectDemand,
    ) -> Result<Expr> {
        let occurrence = if let ast::ExprKind::Call { over, .. } = &expression.kind {
            let key = step::occurrence_step(
                over.is_some(), ReplacementKey::Window(expression.span), ReplacementKey::Aggregate(expression.span),
            );
            replacements.get(&key)
        } else {
            None
        };
        if let Some(field) = step::replacement(occurrence, !replacements.is_empty(), || {
            replacements.get(&ReplacementKey::Expression(expr_key(self.state.source, expression)))
        }) {
            return Ok(field.expression());
        }
        self.bind_form(&expression.kind, input, replacements, demand)
    }

    fn bind_form(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        let bound = match kind {
            K::Binary { left, op, right } => return self.binary_value(left, *op, right, input, replacements),
            K::Call { name, distinct, args, units, order_by, within_group, filter, null_treatment, over } => {
                let modified = step::is_modified(
                    over.is_some(), filter.is_some(), !within_group.is_empty(), distinct.is_some(), !order_by.is_empty(),
                );
                let unit = scalar_unit(name, modified, units.as_ref(), null_treatment.is_some())?;
                return self.scalar_value(name, args, unit, input, replacements, demand);
            }
            K::Subquery(_) | K::ArraySubquery(_) | K::NestOne(_) | K::NestMany(_)
            | K::Exists { .. } | K::InSubquery { .. } | K::Quantified { .. } | K::Niladic(_)
            | K::Ident(_) | K::CompoundIdent(_) | K::Parameter { .. } | K::BinaryString { .. }
            | K::Literal(_) | K::Nested(_) | K::Unary { .. } | K::IsTest { .. }
            | K::IsDistinctFrom { .. } | K::Between { .. } | K::InList { .. } | K::Like { .. }
            | K::LikeRegex { .. } | K::PeriodPredicate { .. } | K::Cast { .. } | K::AtTimeZone { .. }
            | K::Case { .. } | K::Extract { .. } | K::Array(_) | K::Record(_)
            | K::FieldAccess { .. } | K::Subscript { .. } | K::Position { .. } | K::Substring { .. }
            | K::Overlay { .. } | K::Trim { .. } | K::Period { .. } | K::Tuple(_) => {
                self.query_or_scalar(kind, input, replacements, demand)?
            }
        };
        rtdb_plan::bind_clock_timezone(bound, self.state.cast_timezone)
    }

    fn query_or_scalar(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Subquery(query) => self.query_value(query, input, SubqueryValue::Scalar)?,
            K::ArraySubquery(query) => self.query_value(query, input, SubqueryValue::Array)?,
            K::NestOne(query) => self.query_value(query, input, SubqueryValue::NestOne)?,
            K::NestMany(query) => self.query_value(query, input, SubqueryValue::NestMany)?,
            K::Exists { subquery, negated } => {
                let expression = self.query_value(subquery, input, SubqueryValue::Exists)?;
                with_negation(expression, *negated)
            }
            K::InSubquery { expr, subquery, negated } => {
                self.quantified_subquery(expr, subquery, BinaryOp::Eq, *negated, input, replacements)?
            }
            _ => return self.named_or_scalar(kind, input, replacements, demand),
        })
    }

    fn named_or_scalar(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Niladic(niladic) => {
                let column = call_step::user_column(*niladic, || {
                    let name = rtdb_plan::Identifier { text: "user".into(), quoted: false };
                    input.scope().resolve(&mut self.state.columns, &mut self.state.ids, &[name])
                })?;
                match column {
                    Some(column) => column,
                    None => call(niladic_function(*niladic), Vec::new())?,
                }
            }
            K::Ident(name) => {
                let name = identifier(name);
                self.identifier_value(std::slice::from_ref(&name), input, name.normalized() == "user")?
            }
            K::CompoundIdent(names) => {
                let names: Vec<_> = names.iter().map(identifier).collect();
                self.identifier_value(&names, input, false)?
            }
            _ => return self.literal_or_scalar(kind, input, replacements, demand),
        })
    }

    fn literal_or_scalar(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Parameter { index } => self.parameter_value(*index)?,
            K::BinaryString { prefix, hex } => binary_string(prefix, hex)?,
            K::Literal(lit) => self.literal_value(lit)?,
            K::Nested(expr) => self.expr_with_demand(expr, input, replacements, demand)?,
            K::Case { operand, branches, otherwise } => self.case_value(
                operand.as_deref(), branches, otherwise.as_deref(), input, replacements, demand,
            )?,
            _ => return self.predicate_value(kind, input, replacements, demand),
        })
    }

    fn parameter_value(&mut self, index: Option<usize>) -> Result<Expr> {
        let idx = sql_step::parameter_one_based_to_zero_based(index)
            .ok_or_else(|| error("Invalid parameter index"))?;
        Ok(self.state.ids.parameter(
            idx,
            self.state
                .options
                .parameter_types
                .get(&idx)
                .cloned()
                .unwrap_or(LogicalType::Nothing),
        ))
    }

    fn predicate_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Unary { op, expr } => self.unary_value(*op, expr, input, replacements)?,
            K::IsTest { expr, test } => is_test(self.expr_bound(expr, input, replacements)?, *test),
            K::IsDistinctFrom { left, right, negated } => {
                let op = crate::infix_step::distinct_operator(*negated);
                Expr::binary(op, self.expr_bound(left, input, replacements)?, self.expr_bound(right, input, replacements)?)
            }
            K::Quantified { left, op, all, right } => {
                let op = binary_operator(*op)?;
                let test = step::quantified_test(op, negated_operator(op)?, *all);
                if let K::Subquery(query) = &right.kind {
                    self.quantified_subquery(left, query, test.0, test.1, input, replacements)?
                } else {
                    self.quantified_array(left, right, test, input, replacements)?
                }
            }
            _ => return self.range_predicate(kind, input, replacements, demand),
        })
    }

    fn unary_value(
        &mut self, op: ast::UnaryOp, expr: &ast::Expr, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        if let (ast::UnaryOp::Minus, K::Literal(ast::Literal::Number(value))) = (op, &expr.kind)
            && sql_step::minimum_magnitude(value)
        {
            return Ok(Expr::Literal(Value::I64(i64::MIN)));
        }
        let expr = self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?;
        Ok(match op {
            ast::UnaryOp::Plus => expr,
            ast::UnaryOp::Minus => negated(expr)?,
            ast::UnaryOp::Not => Expr::unary(UnaryOp::Not, expr),
            ast::UnaryOp::BitNot => Expr::unary_operator(UnaryOp::BitNot, expr)?,
        })
    }

    fn range_predicate(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Between { expr, low, high, negated, symmetric } => {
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
                with_negation(predicate, *negated)
            }
            K::InList { expr, list, negated } => {
                let needle = self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?;
                let predicate = self.in_list(needle, list, input)?;
                with_negation(predicate, *negated)
            }
            _ => return self.pattern_value(kind, input, replacements, demand),
        })
    }

    fn pattern_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Like { expr, pattern, case_insensitive, negated, .. } => {
                Expr::Like {
                    expr: Box::new(self.expr_bound(expr, input, replacements)?),
                    pattern: Box::new(self.expr_bound(pattern, input, replacements)?),
                    escape: None,
                    case_insensitive: *case_insensitive,
                    negated: *negated,
                }
            }
            K::LikeRegex { expr, pattern, flag, negated } => {
                let left = self.expr_bound(expr, input, replacements)?;
                let pat = self.expr_bound(pattern, input, replacements)?;
                let flags = match flag {
                    Some(f) => self.expr_bound(f, input, replacements)?,
                    None => Expr::Literal(Value::Utf8(String::new())),
                };
                let matched = call(B::LikeRegex, vec![left, pat, flags])?;
                with_negation(matched, *negated)
            }
            K::PeriodPredicate { left, kind, right } => {
                let left = self.expr_bound(left, input, replacements)?;
                let right = self.expr_bound(right, input, replacements)?;
                call(period_predicate(*kind), vec![left, right])?
            }
            _ => return self.temporal_value(kind, input, replacements, demand),
        })
    }

    fn temporal_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Cast { expr, data_type } => Expr::written_cast(
                self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?,
                self.cast_target(data_type)?,
            )?,
            K::AtTimeZone { expr, zone } => {
                let left = self.expr_bound(expr, input, replacements)?;
                let right = self.expr_bound(zone, input, replacements)?;
                call(B::AtTimeZone, vec![left, right])?
            }
            K::Extract { field, expr } => self.extract_value(*field, expr, input, replacements)?,
            K::Period { from, to } => call(
                B::Period,
                vec![
                    self.expr_bound(from, input, replacements)?,
                    self.expr_bound(to, input, replacements)?,
                ],
            )?,
            _ => return self.collection_value(kind, input, replacements, demand),
        })
    }

    fn extract_value(
        &mut self, field: ast::DateTimeField, expr: &ast::Expr, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        use sql_step::Extraction;
        let name = crate::types::extract_field_name(field)?;
        let source = self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?;
        let missing_offset = || source.data_type().legs().iter().any(has_no_offset);
        Ok(match sql_step::extraction(field, missing_offset, || date_legs(&source)) {
            Extraction::MissingOffset => return Err(Anomaly::from_code(
                rtdb_lang::errors::INVALID_FIELD,
                format!("EXTRACT {name} requires a timestamp with a time zone"),
            )),
            Extraction::DateEpoch(ty) => return Err(Anomaly::from_code(
                rtdb_lang::errors::INVALID_FIELD,
                format!("EXTRACT {name} is unsupported for {ty:?}"),
            )),
            Extraction::Second => call(B::SqlSecond, vec![source])?,
            Extraction::Epoch => call(B::SqlEpoch, vec![source])?,
            Extraction::Named => call(B::Extract, vec![Expr::Literal(Value::Utf8(name.into())), source])?,
        })
    }

    fn collection_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Array(elements) => {
                let element_demand = step::element_demand(demand);
                Expr::List(elements.iter().map(|expr| self.expr_with_demand(expr, input, replacements, element_demand)).collect::<Result<_>>()?)
            }
            K::Record(fields) => Expr::Struct(
                fields
                    .iter()
                    .map(|(k, v)| Ok((identifier(k).normalized(), self.expr_bound(v, input, replacements)?)))
                    .collect::<Result<_>>()?,
            ),
            K::FieldAccess { expr, field } => {
                let target = self.expr_bound(expr, input, replacements)?;
                field_access(target, identifier(field).normalized())
            }
            K::Subscript { expr, index } => {
                let target = self.expr_bound(expr, input, replacements)?;
                let index = self.expr_bound(index, input, replacements)?;
                Expr::subscript(target, index, SubscriptBase::One)?
            }
            _ => return self.string_value(kind, input, replacements),
        })
    }

    fn trim_value(
        &mut self, side: ast::TrimSide, chars: Option<&ast::Expr>, expr: &ast::Expr, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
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
        call(name, args)
    }

    fn substring_value(
        &mut self, expr: &ast::Expr, from: Option<&ast::Expr>, length: Option<&ast::Expr>,
        input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        let start = from.ok_or_else(|| grammar_rejected("SUBSTRING without a start position"))?;
        let mut args = vec![self.expr_bound(expr, input, replacements)?, self.expr_bound(start, input, replacements)?];
        if let Some(length) = length {
            args.push(self.expr_bound(length, input, replacements)?);
        }
        call(B::Substring, args)
    }

    fn string_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Position { needle, haystack, units } => {
                let needle = self.expr_bound(needle, input, replacements)?;
                let haystack = self.expr_bound(haystack, input, replacements)?;
                let func = match units {
                    Some(u) => position_unit_function(u)?,
                    None => B::Position,
                };
                call(func, vec![needle, haystack])?
            }
            K::Substring { expr, from, length, .. } => self.substring_value(
                expr, from.as_deref(), length.as_deref(), input, replacements,
            )?,
            K::Overlay { expr, placing, from, length, .. } => {
                let target = self.expr_bound(expr, input, replacements)?;
                let repl = self.expr_bound(placing, input, replacements)?;
                let start = self.expr_bound(from, input, replacements)?;
                let len = match length {
                    Some(expr) => self.expr_bound(expr, input, replacements)?,
                    None => call(B::DefaultOverlayLength, vec![repl.clone()])?,
                };
                call(B::SqlOverlay, vec![target, repl, start, len])?
            }
            K::Trim { side, chars, expr } => self.trim_value(*side, chars.as_deref(), expr, input, replacements)?,
            // The only non-scalar form admitted by bind_form is a row tuple.
            _ => return Err(grammar_rejected("Row tuple expression")),
        })
    }

    fn binary_value(
        &mut self, left: &ast::Expr, op: ast::BinaryOp, right: &ast::Expr, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        use crate::infix_step::Lowering;
        let left = self.expr_bound(left, input, replacements)?;
        let rhs = self.expr_bound(right, input, replacements)?;
        let bound = match crate::infix_step::operator(op) {
            Lowering::Json(access) => {
                drop(rhs);
                return access.lower(left, right);
            }
            Lowering::Regex { insensitive, negated } => {
                let flags = Expr::Literal(Value::Utf8(crate::infix_step::regex_flags_step(insensitive).into()));
                let matched = call(B::LikeRegex, vec![left, rhs, flags])?;
                with_negation(matched, negated)
            }
            Lowering::Comparison(op) => comparison(op, left, rhs)?,
            Lowering::Arithmetic(op) => {
                let (left, rhs) = arithmetic_operands(left, rhs)?;
                Expr::operator(op, left, rhs)?
            }
            Lowering::Concat => {
                reject_array_concat(&left.data_type(), &rhs.data_type())?;
                Expr::operator(BinaryOp::Concat, left, rhs)?
            }
            Lowering::Direct(op) => Expr::operator(op, left, rhs)?,
        };
        rtdb_plan::bind_clock_timezone(bound, self.state.cast_timezone)
    }

    fn scalar_value(
        &mut self, fn_name: &ast::ObjectName, args: &[ast::CallArg], unit: step::LengthUnit<&ast::Ident>,
        input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        use step::LengthUnit;
        let explicit = !matches!(unit, LengthUnit::Default);
        if !explicit
            && let Some(constant) = catalog_constant(&identifiers(fn_name), Some(args))?
        {
            return Ok(constant);
        }
        let scalar = scalar_name(fn_name, args)?;
        let bound_args = self.scalar_arguments(
            &scalar, args, explicit, input, replacements, demand,
        )?;
        let scalar = match unit {
            LengthUnit::Default => scalar,
            LengthUnit::Written(name) => ScalarName::Builtin(character_length_function(name)?),
            LengthUnit::InvalidTreatment => return Err(grammar_rejected("USING CHARACTERS/OCTETS with null treatment")),
        };
        self.finish_call(scalar, bound_args, input, demand)
    }

    fn finish_call(
        &mut self, scalar: ScalarName, mut bound_args: Vec<Expr>, input: &mut ExpressionInput<'_>, demand: EffectDemand,
    ) -> Result<Expr> {
        if call_step::default_space(scalar.builtin(), bound_args.len()) {
            bound_args.push(Expr::Literal(Value::Utf8(" ".into())));
        }
        let bound = match scalar {
            ScalarName::PgSleep | ScalarName::PgSleepFor => return self.sleep_value(bound_args, input, demand),
            ScalarName::Series(series) => self.series(series, bound_args)?,
            ScalarName::Builtin(id) => self.builtin_value(id, bound_args)?,
        };
        rtdb_plan::bind_clock_timezone(bound, self.state.cast_timezone)
    }

    fn sleep_value(
        &mut self, bound_args: Vec<Expr>, input: &mut ExpressionInput<'_>, demand: EffectDemand,
    ) -> Result<Expr> {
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
        let bound = match step::sleep_answer(demand, self.setting_metadata, result_type == LogicalType::Null) {
            SleepAnswer::Metadata => {
                self.setting_effect_args.extend(args);
                return Ok(Expr::Literal(Value::Null));
            }
            SleepAnswer::Attach => {
                let output = self.internal_field("_sleep".to_owned(), result_type)?;
                let value = output.expression();
                input.attach(ExpressionAttachment::Effect { dispatch, args, output })?;
                value
            }
            SleepAnswer::Null => Expr::Literal(Value::Null),
            SleepAnswer::Call => call(B::Sleep, args)?,
        };
        rtdb_plan::bind_clock_timezone(bound, self.state.cast_timezone)
    }

    fn literal_value(&mut self, lit: &ast::Literal) -> Result<Expr> {
        Ok(match lit {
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
        })
    }

    fn case_value(
        &mut self, operand: Option<&ast::Expr>, branches: &[(ast::Expr, ast::Expr)], otherwise: Option<&ast::Expr>,
        input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        let operand = operand
            .map(|value| self.expr_with_demand(value, input, replacements, demand))
            .transpose()?;
        let target = operand.as_ref().and_then(temporal_literal_target);
        let mut can_reach = true;
        let branches = branches
            .iter()
            .map(|(cond, result)| {
                let candidate = self.expr_bound(cond, input, replacements)?;
                let literal = match &candidate {
                    Expr::Literal(Value::Bool(value)) => Some(*value),
                    Expr::Literal(Value::Null) => Some(false),
                    _ => None,
                };
                let (demand, remaining) = step::case_arm(can_reach, operand.is_some(), literal);
                can_reach = remaining;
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
        let demand = step::result_demand(can_reach, None);
        let otherwise = Box::new(
            otherwise
                .map(|value| self.expr_with_demand(value, input, replacements, demand))
                .transpose()?
                .unwrap_or(Expr::Literal(Value::Null)),
        );
        Ok(match operand {
            Some(operand) => Expr::SimpleCase { operand: Box::new(operand), branches, otherwise },
            None => Expr::Case { branches, otherwise },
        })
    }

    fn scalar_arguments(
        &mut self, scalar: &ScalarName, args: &[ast::CallArg], units: bool,
        input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Vec<Expr>> {
        let interval = matches!(args.first(),
            Some(ast::CallArg::Expr(ast::Expr { kind: ast::ExprKind::Literal(ast::Literal::Interval { .. }), .. }))
        );
        let usage = match call_step::scalar_inputs(scalar.builtin(), units, interval) {
            ScalarInputs::InvalidUnits => return Err(grammar_rejected("USING CHARACTERS/OCTETS outside CHARACTER_LENGTH")),
            ScalarInputs::InvalidStride => return Err(error("Temporal bin functions require an interval literal stride")),
            ScalarInputs::Bind(usage) => usage,
        };
        let mut can_reach = true;
        args
            .iter()
            .enumerate()
            .map(|(index, arg)| match arg {
                ast::CallArg::Expr(expr) => match call_step::bind_argument(scalar.builtin(), index) {
                    BindArgument::RegexpLiteral => regexp_replace_literal(expr, index, args.len()),
                    BindArgument::TruncationField => Ok(Expr::Literal(Value::Utf8(trunc_field(expr)?))),
                    BindArgument::Expression => {
                        let demand = step::argument_demand(demand, step::argument_rule(usage, index, can_reach));
                        let value = self.expr_with_demand(expr, input, replacements, demand)?;
                        let known_value = matches!(&value,
                            Expr::Literal(value) if !matches!(value, Value::Null | Value::Undefined)
                        );
                        can_reach = step::argument_suffix(usage, can_reach, known_value);
                        Ok(value)
                    }
                },
                ast::CallArg::Wildcard => Err(grammar_rejected("A named or wildcard scalar function argument")),
            })
            .collect()
    }

    fn builtin_value(&self, id: B, args: Vec<Expr>) -> Result<Expr> {
        use call_step::BuiltinForm;
        match call_step::builtin_form(id, self.setting_metadata) {
            BuiltinForm::Concat => {
                let parts = args.into_iter().map(|arg| {
                    Ok(Expr::Coalesce(vec![
                        call(B::SqlStr, vec![arg])?,
                        Expr::Literal(Value::Utf8(String::new())),
                    ]))
                }).collect::<Result<Vec<_>>>()?;
                match <[Expr; 1]>::try_from(parts) {
                    Ok([only]) => Ok(only),
                    Err(parts) => call(id, parts),
                }
            }
            BuiltinForm::Coalesce => Ok(Expr::Coalesce(args)),
            BuiltinForm::Mod => match <[Expr; 2]>::try_from(args) {
                Ok([left, right]) => {
                    let (left, right) = arithmetic_operands(left, right)?;
                    call(id, vec![left, right])
                }
                Err(args) => call(id, args),
            },
            BuiltinForm::Nullif => nullif(args),
            BuiltinForm::Overlaps => crate::period::overlaps(args),
            BuiltinForm::RangeBins => {
                let mut args = args.into_iter();
                let (Some(stride), Some(period)) = (args.next(), args.next()) else {
                    return Err(error("RANGE_BINS requires a stride and a period"));
                };
                let lower = call(B::Lower, vec![period.clone()])?;
                let upper = call(B::Upper, vec![period])?;
                call(id, call_step::range_arguments(stride, lower, upper, args.next()))
            }
            BuiltinForm::Setting => setting_call(sql_rule(id), args),
            BuiltinForm::Function => call(sql_rule(id), args),
        }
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
        match step::aggregate_call(over.is_some(), null_treatment.is_some(), units.is_some()) {
            AggregateCall::Window => return Err(unsupported("Aggregate window functions")),
            AggregateCall::InvalidTreatment => return Err(grammar_rejected("Aggregate null treatment")),
            AggregateCall::Ordinary => {}
        }
        let raw_name = object_name_str(fn_name);
        if let Some(kind) = percentile_kind(&raw_name) {
            return self.percentile(distinct, args, order_by, within_group, filter.as_deref(), kind, input, index);
        }
        let ordinary = aggregate_function(&raw_name).ok_or_else(|| error("Unknown aggregate"))?;
        let (kind, form, argument) = self.aggregate_argument(ordinary, args, !within_group.is_empty(), input, index)?;
        let (bound_order, is_distinct) = self.aggregate_order(form, order_by, *distinct, input, index)?;
        let argument_type = argument.as_ref().map_or(LogicalType::Nothing, Expr::data_type);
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

    fn aggregate_argument(
        &mut self,
        kind: OrdinaryAggregate,
        args: &[ast::CallArg],
        within_group: bool,
        input: &mut Arc<Relation>,
        index: usize,
    ) -> Result<(AggregateFunction, AggregateForm, Option<Expr>)> {
        let operand = match args {
            [ast::CallArg::Wildcard] => Operand::Star,
            [ast::CallArg::Expr(expr)] => Operand::Expression(expr),
            _ => Operand::OtherArity,
        };
        let (argument, form) = match lowering_step::aggregate_operand(kind, within_group, operand) {
            OperandVerdict::WithinGroup => return Err(grammar_rejected("WITHIN GROUP outside PERCENTILE_CONT and PERCENTILE_DISC")),
            OperandVerdict::Invalid => return Err(error("Aggregate requires one expression or COUNT(*)")),
            OperandVerdict::CountStar => return Ok((AggregateFunction::CountStar, AggregateForm::CountStar, None)),
            OperandVerdict::ExactSum(expr) => {
                let argument = self.relational_expr(expr, input, &BTreeMap::new())?;
                (exact_sum_input(argument), AggregateForm::SupportsDistinct)
            }
            OperandVerdict::Bind(expr, form) => (self.relational_expr(expr, input, &BTreeMap::new())?, form),
        };
        let argument = self.aggregate_input(input, argument, format!("_aggregate_in_{index}"))?;
        Ok((call_step::aggregate_operator(kind), form, Some(argument)))
    }

    fn aggregate_order(
        &mut self,
        form: AggregateForm,
        order_by: &[ast::OrderByExpr],
        distinct: Option<bool>,
        input: &mut Arc<Relation>,
        index: usize,
    ) -> Result<(Vec<SortExpr>, bool)> {
        if !step::aggregate_order_allowed(form, order_by.len()) {
            return Err(grammar_rejected("An aggregate argument modifier"));
        }
        let mut bound_order = Vec::new();
        for order in order_by {
            bound_order.push(self.relational_sort_expr(order, input, &BTreeMap::new())?);
        }
        let is_distinct = match step::quantifier(form, distinct) {
            Quantifier::All => false,
            Quantifier::Distinct => true,
            Quantifier::Invalid => return Err(grammar_rejected("An aggregate set quantifier")),
            Quantifier::Unsupported => return Err(unsupported("The aggregate factory does not support DISTINCT")),
        };
        for (order_index, order) in bound_order.iter_mut().enumerate() {
            order.expr = self.aggregate_input(input, order.expr.clone(), format!("_aggregate_sort_{index}_{order_index}"))?;
        }
        Ok((bound_order, is_distinct))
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
        let candidate = fraction_candidate(args);
        let fraction = match lowering_step::fraction_fits(distinct.is_some(), !order_by.is_empty(), candidate) {
            FractionVerdict::Modifiers => return Err(error("Percentile does not accept argument modifiers")),
            FractionVerdict::Arity => return Err(error("Percentile requires one fraction")),
            FractionVerdict::NonNumeric => return Err(error("Percentile fraction must be a numeric literal or parameter")),
            FractionVerdict::Bind(expr) => expr,
        };
        let fraction = self.expr(fraction, &Schema::default(), &BTreeMap::new())?;
        let fraction = percentile_fraction(&fraction)?;
        let order = lowering_step::percentile_order(within_group)
            .ok_or_else(|| error("Percentile requires WITHIN GROUP with exactly one ORDER BY expression"))?;
        let (descending, _) = sql_step::sort_flags(order.descending, order.nulls_first);
        let argument = self.relational_expr(&order.expr, input, &BTreeMap::new())?;
        let argument = self.aggregate_input(input, argument, format!("_percentile_sort_{index}"))?;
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

fn fraction_candidate(args: &[ast::CallArg]) -> Option<Fraction<&ast::Expr>> {
    let [ast::CallArg::Expr(expr)] = args else { return None };
    Some(match &expr.kind {
        ast::ExprKind::Literal(ast::Literal::Number(_)) => Fraction::Number(expr),
        ast::ExprKind::Parameter { .. } => Fraction::Parameter(expr),
        ast::ExprKind::Unary { op: ast::UnaryOp::Plus | ast::UnaryOp::Minus, expr: inner } => {
            Fraction::Signed(expr, matches!(inner.kind, ast::ExprKind::Literal(ast::Literal::Number(_))))
        }
        _ => Fraction::Other,
    })
}

fn percentile_fraction(fraction: &Expr) -> Result<PercentileFraction> {
    Ok(match fraction {
        Expr::Parameter { index, .. } => PercentileFraction::Parameter { index: *index },
        Expr::Literal(Value::I64(value)) => PercentileFraction::Integer(*value),
        Expr::Literal(Value::F64(value)) => PercentileFraction::Literal(*value),
        Expr::Unary { op: UnaryOp::Negate, expr } => match expr.as_ref() {
            Expr::Literal(Value::I64(value)) => PercentileFraction::Integer(
                sql_step::signed_i64_literal(i128::from(*value), true).ok_or_else(|| error("Percentile fraction integer overflow"))?,
            ),
            Expr::Literal(Value::F64(value)) => PercentileFraction::Literal(-value),
            _ => return Err(error("Percentile fraction must be numeric")),
        },
        _ => return Err(error("Percentile fraction must be numeric")),
    })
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
    for (ordinal, token) in tokens.into_iter().enumerate() {
        let slot = parameters.get(&(expr.span.start + token.start)).map(usize::to_string);
        key = step::key_token(key, ordinal, token.slice(raw), slot.as_deref());
    }
    key
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn expression_keys_use_absolute_slots_and_preserve_quoted_spaces() {
    let source = "    ? /* ? */ + 'a  b' + $02";
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut budget = rtdb_sql_syntax::ParseBudget::new(memory);
    let mut expression = rtdb_sql_syntax::parse_expr(source, &mut budget).unwrap();
    let ast::ExprKind::Binary { left, .. } = &mut expression.kind else { panic!() };
    let ast::ExprKind::Binary { left, .. } = &mut left.kind else { panic!() };
    let ast::ExprKind::Parameter { index } = &mut left.kind else { panic!() };
    *index = Some(7);
    assert_eq!(expr_key(source, &expression), "$7 + 'a  b' + $2");
}

fn object_name_str(name: &ast::ObjectName) -> String {
    name.parts
        .iter()
        .map(|p| if p.quoted { format!("\"{}\"", p.value) } else { p.value.clone() })
        .collect::<Vec<_>>()
        .join(".")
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
    let mut common: Option<(SumInputs, S)> = None;
    for leg in &input.data_type().legs() {
        let scalar = match leg {
            LogicalType::Null => continue,
            LogicalType::Scalar(scalar) => scalar,
            _ => return input,
        };
        let Some(inputs) = sum_step::include_scalar(common.as_ref().map(|(seen, _)| *seen), scalar) else {
            return input;
        };
        let promoted = match common {
            None => scalar.clone(),
            Some((_, prior)) => {
                let Some(promoted) = rtdb_lang::promote_scalar(&prior, scalar) else { return input };
                promoted
            }
        };
        common = Some((inputs, promoted));
    }
    let Some((inputs, promoted)) = common else { return input };
    if let Some((precision, scale)) = sum_step::cast_shape(inputs, &promoted)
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
    let (function, catalog) = match name.text.to_ascii_lowercase().as_str() {
        "current_catalog" | "current_database" => (B::CurrentDatabase, true),
        "current_user" => (B::CurrentUser, true),
        "current_schema" => (B::CurrentSchema, true),
        "current_timestamp" | "now" => (B::CurrentTimestamp, false),
        "current_date" => (B::CurrentDate, false),
        "current_time" => (B::CurrentTime, false),
        "current_timezone" => (B::CurrentTimezone, false),
        "localtimestamp" | "local_timestamp" => (B::LocalTimestamp, false),
        "localtime" | "local_time" => (B::LocalTime, false),
        "localdate" | "local_date" => (B::LocalDate, false),
        "snapshot_token" => (B::SnapshotToken, false),
        _ => return None,
    };
    step::bare_name_ok(name.quoted, parts, catalog).then_some(function)
}

fn catalog_constant(names: &[rtdb_plan::Identifier], args: Option<&[ast::CallArg]>) -> Result<Option<Expr>> {
    let [.., last] = names else {
        return Ok(None);
    };
    let name = last.normalized();
    let function = match name.as_str() {
        "pg_get_userbyid" => CatalogName::UserById,
        "pg_get_indexdef" => CatalogName::IndexDef,
        "pg_get_expr" => CatalogName::GetExpr,
        // Advisory locks cannot be taken here, so none is left to give up.
        "pg_advisory_unlock_all" => CatalogName::UnlockAll,
        "_pg_expandarray" => CatalogName::ExpandArray,
        _ => CatalogName::Other,
    };
    let wildcard = args.is_some_and(|args| args.iter().any(|arg| matches!(arg, ast::CallArg::Wildcard)));
    let column = matches!(
        args,
        Some([ast::CallArg::Expr(ast::Expr { kind: ast::ExprKind::Ident(_) | ast::ExprKind::CompoundIdent(_), .. })])
    );
    match step::constant_written(function, last.quoted, names.len(), args.map(<[_]>::len), wildcard, column) {
        CatalogAnswer::Unresolved => Ok(None),
        CatalogAnswer::Invalid => Err(error(format!("Invalid arguments to {name}"))),
        CatalogAnswer::User => Ok(Some(Expr::Literal(Value::Utf8("rtdb".into())))),
        CatalogAnswer::Null => Ok(Some(Expr::Literal(Value::Null))),
    }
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

impl ScalarName {
    pub(crate) fn builtin(&self) -> Option<B> {
        match self {
            Self::Builtin(id) => Some(*id),
            Self::Series(_) | Self::PgSleep | Self::PgSleepFor => None,
        }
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
            Self::Series(_) if !accepts_arity(ScalarArity::TwoOrThree, count) => {
                Err(error(format!("Function {name} requires two or three arguments")))
            }
            Self::PgSleep | Self::PgSleepFor if !accepts_arity(ScalarArity::Unary, count) => {
                Err(error(format!("Function {name} requires one argument")))
            }
            Self::Series(_) | Self::PgSleep | Self::PgSleepFor => Ok(()),
            Self::Builtin(id) => match id {
                B::RangeBins if !accepts_arity(ScalarArity::TwoOrThree, count) => {
                    Err(error("RANGE_BINS requires a stride, period and optional origin"))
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

pub(crate) fn scalar_name(fn_name: &ast::ObjectName, args: &[ast::CallArg]) -> Result<ScalarName> {
    let names = identifiers(fn_name);
    let unknown = || {
        let name = names
            .last()
            .map(|name| name.normalized())
            .unwrap_or_else(|| object_name_str(fn_name));
        error(format!("Unknown function: {name}"))
    };
    let last = names.last().ok_or_else(unknown)?;
    let spelling = last.normalized();
    let schema = match names.as_slice() { [schema, _] => Some(schema.normalized()), _ => None };
    let catalog = rtdb_lang::FunctionCatalog::shared_builtins();
    let name = call_step::call_name(
        names.len(), schema.as_deref(), &spelling, last.quoted, catalog.resolve(&spelling),
    ).ok_or_else(unknown)?;
    if let Some(builtin) = name.builtin() {
        validate_temporal_function(builtin, args)?;
    }
    name.validate_arity(args.len())?;
    Ok(name)
}

fn validate_temporal_function(name: B, args: &[ast::CallArg]) -> Result<()> {
    let is_precision = |e: &ast::Expr| {
        matches!(
            &e.kind,
            ast::ExprKind::Literal(ast::Literal::Number(text)) if step::precision_ok(text.as_bytes())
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
            let Some(ast::CallArg::Expr(field)) = args.first() else {
                return Err(error("Invalid DATE_TRUNC field"));
            };
            trunc_field(field)?;
            let zone = args.get(2).map(|arg| matches!(
                arg, ast::CallArg::Expr(ast::Expr { kind: ast::ExprKind::Literal(ast::Literal::String(_)), .. })
            ));
            if !lowering_step::zone_fits(zone) {
                return Err(error("DATE_TRUNC timezone requires a character string literal"));
            }
        }
        _ => {}
    }
    Ok(())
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
        Expr::Literal(Value::I64(value)) => match sql_step::signed_i64_literal(i128::from(value), true) {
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
    crate::infix_step::plan_operator(operator)
        .ok_or_else(|| grammar_rejected(format!("Binary operator {operator:?}")))
}

fn aggregate_function(name: &str) -> Option<OrdinaryAggregate> {
    lowering_step::aggregate_named(&name.to_lowercase())
}

fn percentile_kind(name: &str) -> Option<PercentileKind> {
    call_step::percentile_named(&name.to_lowercase())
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
    sql_step::signed_i64_literal(value, negative)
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
        ast::ExprKind::Like { expr, pattern, escape, .. } => {
            step::pattern_children(expr.as_ref(), pattern.as_ref(), step::PatternOption::Escape(escape.as_deref()))
        }
        ast::ExprKind::LikeRegex { expr, pattern, flag, .. } => {
            step::pattern_children(expr.as_ref(), pattern.as_ref(), step::PatternOption::Flag(flag.as_deref()))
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
        ast::ExprKind::Literal(_) | ast::ExprKind::BinaryString { .. } | ast::ExprKind::Ident(_)
        | ast::ExprKind::CompoundIdent(_) | ast::ExprKind::Parameter { .. } | ast::ExprKind::Niladic(_)
        | ast::ExprKind::ArraySubquery(_) | ast::ExprKind::Subquery(_) | ast::ExprKind::Exists { .. }
        | ast::ExprKind::NestOne(_) | ast::ExprKind::NestMany(_) => Vec::new(),
    }
}
