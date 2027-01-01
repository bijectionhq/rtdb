use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{
    AggregateExpr, AggregateFunction, BinaryOp, CastTarget, Expr, Field, PercentileFraction,
    PercentileKind, Relation, ScalarId as B, Schema, SortExpr, SqlNotice, SubscriptBase, UnaryOp, Unresolved,
};
use rtdb_sql_syntax::{Lexer, Span, ast, ast::ExprKind as K};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    order::PredicateOrder,
    value::Value,
}};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::PrepareOptions;
use crate::attachment::{ColumnOperation, ExpressionAttachment, ExpressionInput, ExpressionScope, Nesting, SubqueryValue, negated_operator};
use crate::column_bindings::{ColumnBindings, HiddenColumn};
use crate::errors::{error, grammar_rejected, identifier, identifiers, unsupported};
use crate::literal_admission::LiteralAdmission;
use crate::plan_ids::PlanIds;
use crate::planning_diagnostic::PlanningReport;
use crate::sql_step::{self, RegexpArgKind, ScalarArity, accepts_arity};
use crate::types::ordinal;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod call_step;
pub(crate) use call_step::{ScalarName, Series};
use call_step::{ArityCheck, BindArgument, ScalarInputs, StringMeasure, niladic_function, period_predicate, sql_rule};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod expression_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lowering_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sum_step;
use lowering_step::{Fraction, Operand, OrdinaryAggregate};
use expression_step::{
    self as step, AggregateCall, AggregateForm, EffectDemand, SleepAnswer, SumInputs,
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

fn duration_literal(value: &str) -> Result<Expr> {
    rtdb_storage_encoding::temporal_text::DurationLiteral::parse(value)
        .map(Expr::DurationLiteral)
        .map_err(|message| error(format!("Cannot parse duration: {value} - failed with message {message}")))
}

fn extract_call(name: &str, source: Expr, extraction: sql_step::Extraction<LogicalType>) -> Result<Expr> {
    use sql_step::Extraction;
    let invalid = |message| Anomaly::from_code(rtdb_lang::errors::INVALID_FIELD, message);
    match extraction {
        Extraction::MissingOffset => Err(invalid(format!("EXTRACT {name} requires a timestamp with a time zone"))),
        Extraction::DateEpoch(ty) => Err(invalid(format!("EXTRACT {name} is unsupported for {ty:?}"))),
        Extraction::Second => call(B::SqlSecond, vec![source]),
        Extraction::Epoch => call(B::SqlEpoch, vec![source]),
        Extraction::Named => call(B::Extract, vec![Expr::Literal(Value::Utf8(name.into())), source]),
    }
}

fn numeric_token(expr: &ast::Expr) -> Option<&str> {
    match &expr.kind {
        K::Literal(ast::Literal::Number(value)) => Some(value.as_str()),
        _ => None,
    }
}

fn known_argument(value: &Expr) -> bool {
    step::known_argument(
        matches!(value, Expr::Literal(_)),
        matches!(value, Expr::Literal(Value::Null)),
        matches!(value, Expr::Literal(Value::Undefined)),
    )
}

fn binary_operands(plan: crate::infix_step::OperandPlan, left: Expr, rhs: Expr) -> Result<Expr> {
    use crate::infix_step::OperandPlan;
    Ok(match plan {
        OperandPlan::Comparison(op) => comparison(op, left, rhs)?,
        OperandPlan::Arithmetic(op) => {
            let (left, rhs) = arithmetic_operands(left, rhs)?;
            Expr::operator(op, left, rhs)?
        }
        OperandPlan::Concat => {
            reject_array_concat(&left.data_type(), &rhs.data_type())?;
            Expr::operator(BinaryOp::Concat, left, rhs)?
        }
        OperandPlan::Direct(op) => Expr::operator(op, left, rhs)?,
    })
}

fn sleep_effect(bound_args: Vec<Expr>) -> Result<(Expr, rtdb_plan::EffectDispatch, LogicalType)> {
    let Some(source) = bound_args.into_iter().next() else {
        return Err(error("PG_SLEEP requires one argument"));
    };
    let target = CastTarget::Duration {
        unit: rtdb_storage_encoding::logical::TimeUnit::Millisecond,
        precision: None,
    };
    let source = Expr::written_cast(source, target)?;
    let catalog = rtdb_lang::FunctionCatalog::shared_builtins();
    let selected = catalog.select_scalar(B::Sleep, &[source.data_type()])?;
    let rtdb_lang::Selected::Effect { dispatch, result_type } = selected else {
        return Err(error("SLEEP requires an effect callable"));
    };
    Ok((source, dispatch, result_type))
}

fn keyword_literal(value: &str) -> Result<Expr> {
    let keyword = rtdb_storage_encoding::id::Keyword::parse(value)?;
    Ok(Expr::Literal(Value::Keyword(keyword)))
}

fn uri_literal(value: &str) -> Result<Expr> {
    rtdb_storage_encoding::uri::UriParts::parse(value).map_err(|failure| {
        error(format!("Cannot parse uri: {}", sql_step::parse_message(failure.message.as_deref())))
    })?;
    Ok(Expr::Literal(Value::Uri(value.to_owned())))
}

fn with_negation(expr: Expr, negated: bool) -> Expr {
    step::predicate(expr, negated, |value| Expr::unary(UnaryOp::Not, value))
}

fn is_test(expr: Expr, test: ast::IsTest) -> Expr {
    let (test, negated) = call_step::truth_step(test);
    let op = call_step::truth_operator(
        test, UnaryOp::IsNull, UnaryOp::IsNotNull, UnaryOp::IsTrue, UnaryOp::IsFalse, UnaryOp::IsUnknown,
    );
    with_negation(Expr::unary(op, expr), negated)
}

fn special_call(kind: call_step::SpecialCall, id: B, args: Vec<Expr>) -> Result<Expr> {
    use call_step::SpecialCall;
    match kind {
        SpecialCall::Concat => concat_value(id, args),
        SpecialCall::Coalesce => Ok(Expr::Coalesce(args)),
        SpecialCall::Mod => mod_value(id, args),
        SpecialCall::Nullif => nullif(args),
    }
}

fn concat_value(id: B, args: Vec<Expr>) -> Result<Expr> {
    let parts = args.into_iter().map(|arg| {
        Ok(Expr::Coalesce(vec![
            call(B::SqlStr, vec![arg])?,
            Expr::Literal(Value::Utf8(String::new())),
        ]))
    }).collect::<Result<Vec<_>>>()?;
    call_step::concat_step(parts, |parts| call(id, parts))
}

/// Both endpoints come from the same period. A missing operand precedes either accessor.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        (stride is None || period is None) ==> call_requires(missing, ()),
        (stride, period) matches (Some(_), Some(p)) ==> call_requires(lower, (&p,)) && call_requires(upper, (p,)),
    ensures match (stride, period) {
        (Some(s), Some(p)) => match out {
            Ok((kept, lo, hi)) => kept == s && call_ensures(lower, (&p,), Ok::<T, E>(lo))
                && call_ensures(upper, (p,), Ok::<T, E>(hi)),
            Err(error) => call_ensures(lower, (&p,), Err::<T, E>(error))
                || ((exists|lo: T| #[trigger] call_ensures(lower, (&p,), Ok::<T, E>(lo)))
                    && call_ensures(upper, (p,), Err::<T, E>(error))),
        },
        _ => out matches Err(error) && call_ensures(missing, (), error),
    },
))]
fn range_bounds_step<T, E, L, U, M>(
    stride: Option<T>, period: Option<T>, lower: L, upper: U, missing: M,
) -> std::result::Result<(T, T, T), E>
where
    L: FnOnce(&T) -> std::result::Result<T, E>,
    U: FnOnce(T) -> std::result::Result<T, E>,
    M: FnOnce() -> E,
{
    let (Some(stride), Some(period)) = (stride, period) else { return Err(missing()); };
    let lo = lower(&period)?;
    let hi = upper(period)?;
    Ok((stride, lo, hi))
}

fn range_bins_value(id: B, args: Vec<Expr>) -> Result<Expr> {
    let mut args = args.into_iter();
    let (stride, lower, upper) = range_bounds_step(
        args.next(), args.next(), |period| call(B::Lower, vec![period.clone()]), |period| call(B::Upper, vec![period]),
        || error("RANGE_BINS requires a stride and a period"),
    )?;
    call(id, call_step::range_arguments(stride, lower, upper, args.next()))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn range_bounds_preserve_stride_and_stop_at_the_first_refusal() {
    for operands in [(None, None), (Some(3), None), (None, Some(7))] {
        assert_eq!(range_bounds_step(operands.0, operands.1, |_| panic!(), |_| panic!(), || 1), Err(1));
    }
    assert_eq!(range_bounds_step(Some(3), Some(7), |p| Err(*p), |_| panic!(), || panic!()), Err(7));
    assert_eq!(range_bounds_step(Some(3), Some(7), |p| Ok(*p - 1), Err, || panic!()), Err(7));
    assert_eq!(range_bounds_step(Some(3), Some(7), |p| Ok(*p - 1), |p| Ok(p + 1), || 1), Ok((3, 6, 8)));
}

fn mod_value(id: B, args: Vec<Expr>) -> Result<Expr> {
    call(id, call_step::mod_step(args, arithmetic_operands)?)
}

/// TRIM characters and LIKE_REGEX flags default only when omitted.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        written matches Some(arg) ==> call_requires(bind, (arg,)),
        written is None ==> call_requires(default_text, ()),
    ensures match written {
        Some(arg) => call_ensures(bind, (arg,), out),
        None => match out {
            Ok(value) => call_ensures(default_text, (), value),
            Err(_) => false,
        },
    },
))]
fn text_argument_step<A, T, E, F: FnOnce(A) -> std::result::Result<T, E>, D: FnOnce() -> T>(
    written: Option<A>, bind: F, default_text: D,
) -> std::result::Result<T, E> {
    match written {
        Some(arg) => bind(arg),
        None => Ok(default_text()),
    }
}

/// SUBSTRING keeps the two required operands in order and has no implicit length.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length matches Some(n) ==> call_requires(bind, (n,)),
    ensures match out {
        Ok(args) => args@.len() >= 2 && args@[0] == target && args@[1] == start
            && match length {
                None => args@.len() == 2,
                Some(n) => args@.len() == 3 && call_ensures(bind, (n,), Ok::<T, E>(args@[2])),
            },
        Err(error) => match length {
            Some(n) => call_ensures(bind, (n,), Err::<T, E>(error)),
            None => false,
        },
    },
))]
fn substring_arguments_step<A, T, E, F: FnOnce(A) -> std::result::Result<T, E>>(
    target: T, start: T, length: Option<A>, bind: F,
) -> std::result::Result<Vec<T>, E> {
    let mut args = Vec::with_capacity(if length.is_some() { 3 } else { 2 });
    args.push(target);
    args.push(start);
    if let Some(n) = length {
        args.push(bind(n)?);
    }
    Ok(args)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn omitted_text_defaults_but_written_arguments_keep_their_errors() {
    assert_eq!(text_argument_step(None::<u8>, |_| -> std::result::Result<_, u8> { panic!() }, || " "), Ok(" "));
    assert_eq!(text_argument_step(Some(""), Ok::<_, u8>, || panic!()), Ok(""));
    assert_eq!(text_argument_step(Some(7), Err, || " "), Err(7));
    assert_eq!(substring_arguments_step(8, 2, None, Ok::<u8, u8>), Ok(vec![8, 2]));
    assert_eq!(substring_arguments_step(8, 2, Some(0), Ok::<_, u8>), Ok(vec![8, 2, 0]));
    assert_eq!(substring_arguments_step(8, 2, Some(7), Err), Err(7));
}

fn literal_guard(candidate: &Expr) -> Option<bool> {
    match candidate {
        Expr::Literal(Value::Bool(value)) => Some(*value),
        Expr::Literal(Value::Null) => Some(false),
        _ => None,
    }
}

/// A literal slot must never run the ordinary expression binder, which may attach effects.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(regexp, (arg,)),
        call_requires(field, (arg,)),
        call_requires(bind, (arg,)),
    ensures match slot {
        BindArgument::RegexpLiteral => call_ensures(regexp, (arg,), out),
        BindArgument::TruncationField => call_ensures(field, (arg,), out),
        BindArgument::Expression => call_ensures(bind, (arg,), out),
    },
))]
fn scalar_argument_step<A, T, R: FnOnce(A) -> T, F: FnOnce(A) -> T, D: FnOnce(A) -> T>(
    slot: BindArgument, arg: A, regexp: R, field: F, bind: D,
) -> T {
    match slot {
        BindArgument::RegexpLiteral => regexp(arg),
        BindArgument::TruncationField => field(arg),
        BindArgument::Expression => bind(arg),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn literal_slots_skip_ordinary_binding_and_preserve_decoder_errors() {
    use BindArgument::{Expression, RegexpLiteral, TruncationField};
    assert_eq!(scalar_argument_step(RegexpLiteral, 3, Err::<u8, _>, |_| panic!(), |_| panic!()), Err(3));
    assert_eq!(scalar_argument_step(TruncationField, 5, |_| panic!(), Err::<u8, _>, |_| panic!()), Err(5));
    assert_eq!(scalar_argument_step(Expression, 7, |_| panic!(), |_| panic!(), Ok::<_, u8>), Ok(7));
}

fn argument_usage(scalar: &ScalarName, args: &[ast::CallArg], units: bool) -> Result<step::ArgumentUse> {
    let interval = matches!(args.first(),
        Some(ast::CallArg::Expr(ast::Expr { kind: ast::ExprKind::Literal(ast::Literal::Interval { .. }), .. }))
    );
    Ok(match call_step::scalar_inputs(scalar.builtin(), units, interval) {
        ScalarInputs::InvalidUnits => return Err(grammar_rejected("USING CHARACTERS/OCTETS outside CHARACTER_LENGTH")),
        ScalarInputs::InvalidStride => return Err(error("Temporal bin functions require an interval literal stride")),
        ScalarInputs::Bind(usage) => usage,
    })
}

fn scalar_unit<'a>(
    name: &ast::ObjectName, arity: usize, modified: bool, units: Option<&'a ast::Ident>, treatment: bool,
) -> Result<step::LengthUnit<&'a ast::Ident>> {
    let raw = object_name_str(name);
    let aggregate = is_ordinary_aggregate_call(&raw, arity, modified);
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
    let (pairs, _) = hex.as_bytes().as_chunks::<2>();
    let bytes = pairs.iter()
        .map(|&[high, low]| {
            sql_step::hex_pair_step(high, low)
                .ok_or_else(|| error(format!("Cannot parse binary string expr: {prefix}('{hex}')")))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Expr::Literal(Value::Binary(bytes)))
}

pub(crate) fn order_column(expression: &ast::Expr, fields: &[Field]) -> Result<Option<Expr>> {
    let field = sql_step::order_field_step(ordinal(expression)?, fields)
        .map_err(|_| error("ORDER BY position is out of range"))?;
    Ok(field.map(Field::expression))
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
        column: Option<Expr>,
    ) -> Result<SortExpr> {
        let expr = step::bound_or_step(column, || self.relational_expr(&order.expr, input, &Replacements::new()))?;
        let (descending, nulls_first) = sql_step::sort_flags(order.descending, order.nulls_first);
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
            step::expression_error_step(anomaly.context.contains_key("span"), anomaly, |error| {
                let span = expression.span;
                error
                    .with_context("span", serde_json::json!({"start": span.start, "end": span.end}))
                    .with_context("position", serde_json::json!(span.start + 1))
            })
        })
    }

    fn identifier_value(
        &mut self, names: &[rtdb_plan::Identifier], input: &ExpressionInput<'_>, user_fallback: bool,
    ) -> Result<Expr> {
        let bare = names.last().and_then(|name| bare_scalar_name(name, names.len()));
        step::name_binding(
            bare.map(|function| call(function, Vec::new())),
            || catalog_constant(names, None).transpose(),
            || step::column_step(
                input.scope().resolve(&mut self.state.columns, &mut self.state.ids, names)?,
                user_fallback,
                || call(B::CurrentUser, Vec::new()),
                || self.state.report.missing_column(names),
            ),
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
        let field = step::replacement(occurrence, !replacements.is_empty(), || {
            replacements.get(&ReplacementKey::Expression(expr_key(self.state.source, expression)))
        });
        step::bound_or_step(field.map(Field::expression), || {
            self.bind_form(&expression.kind, input, replacements, demand)
        })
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
                let unit = scalar_unit(name, args.len(), modified, units.as_ref(), null_treatment.is_some())?;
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
            K::NestOne(query) => self.query_value(query, input, SubqueryValue::Nest(Nesting::One))?,
            K::NestMany(query) => self.query_value(query, input, SubqueryValue::Nest(Nesting::Many))?,
            _ => return self.query_predicate(kind, input, replacements, demand),
        })
    }

    fn query_predicate(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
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
                step::bound_or_step(column, || call(niladic_function(*niladic), Vec::new()))?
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
            _ => return self.compound_value(kind, input, replacements, demand),
        })
    }

    fn compound_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Unary { op, expr } => self.unary_value(*op, expr, input, replacements)?,
            K::Nested(expr) => self.expr_with_demand(expr, input, replacements, demand)?,
            K::Case { operand, branches, otherwise } => self.case_value(
                operand.as_deref(), branches, otherwise.as_deref(), input, replacements, demand,
            )?,
            _ => return self.predicate_value(kind, input, replacements, demand),
        })
    }

    fn parameter_value(&mut self, index: Option<usize>) -> Result<Expr> {
        let (slot, ty) = sql_step::parameter_binding_step(
            index, |slot| self.state.options.parameter_types.get(&slot).cloned(), LogicalType::Nothing,
        ).ok_or_else(|| error("Invalid parameter index"))?;
        Ok(self.state.ids.parameter(slot, ty))
    }

    fn predicate_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::IsTest { expr, test } => is_test(self.expr_bound(expr, input, replacements)?, *test),
            K::IsDistinctFrom { left, right, negated } => {
                let op = crate::infix_step::distinct_operator(*negated);
                Expr::binary(op, self.expr_bound(left, input, replacements)?, self.expr_bound(right, input, replacements)?)
            }
            K::Quantified { left, op, all, right } => {
                let op = binary_operator(*op)?;
                let test = step::quantified_test(op, negated_operator(op)?, *all);
                self.quantified_value(left, right, test, input, replacements)?
            }
            _ => return self.range_predicate(kind, input, replacements, demand),
        })
    }

    fn quantified_value(
        &mut self, left: &ast::Expr, right: &ast::Expr, test: (BinaryOp, bool),
        input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        match &right.kind {
            K::Subquery(query) => self.quantified_subquery(left, query, test.0, test.1, input, replacements),
            _ => self.quantified_array(left, right, test, input, replacements),
        }
    }

    fn unary_value(
        &mut self, op: ast::UnaryOp, expr: &ast::Expr, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        let digits = numeric_token(expr);
        let minimum = sql_step::minimum_literal_step(op == ast::UnaryOp::Minus, digits);
        step::bound_or_step(minimum.map(|n| Expr::Literal(Value::I64(n))), || {
            let expr = self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?;
            Ok(match op {
                ast::UnaryOp::Plus => expr,
                ast::UnaryOp::Minus => negated(expr)?,
                ast::UnaryOp::Not => Expr::unary(UnaryOp::Not, expr),
                ast::UnaryOp::BitNot => Expr::unary_operator(UnaryOp::BitNot, expr)?,
            })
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
                let bound_target = bound_target_step(temporal_literal_target(&low), || temporal_literal_target(&high));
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

    fn regex_call(
        &mut self, expr: &ast::Expr, pattern: &ast::Expr, flag: Option<&ast::Expr>,
        input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        let left = self.expr_bound(expr, input, replacements)?;
        let pattern = self.expr_bound(pattern, input, replacements)?;
        let flags = text_argument_step(
            flag, |f| self.expr_bound(f, input, replacements),
            || Expr::Literal(Value::Utf8(String::new())),
        )?;
        call(B::LikeRegex, vec![left, pattern, flags])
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
                let matched = self.regex_call(expr, pattern, flag.as_deref(), input, replacements)?;
                with_negation(matched, *negated)
            }
            K::PeriodPredicate { left, kind, right } =>
                self.pair_call(period_predicate(*kind), left, right, input, replacements)?,
            _ => return self.temporal_value(kind, input, replacements, demand),
        })
    }

    fn pair_call(
        &mut self, id: B, left: &ast::Expr, right: &ast::Expr, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        let left = self.expr_bound(left, input, replacements)?;
        let right = self.expr_bound(right, input, replacements)?;
        call(id, step::pair_arguments(left, right))
    }

    fn written_cast(
        &mut self, expr: &ast::Expr, data_type: &ast::DataType, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        let value = self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?;
        Expr::written_cast(value, self.cast_target(data_type)?)
    }

    fn temporal_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Cast { expr, data_type } => self.written_cast(expr, data_type, input, replacements)?,
            K::AtTimeZone { expr, zone } => self.pair_call(B::AtTimeZone, expr, zone, input, replacements)?,
            K::Extract { field, expr } => self.extract_value(*field, expr, input, replacements)?,
            K::Period { from, to } => self.pair_call(B::Period, from, to, input, replacements)?,
            _ => return self.collection_value(kind, input, replacements, demand),
        })
    }

    fn extract_value(
        &mut self, field: ast::DateTimeField, expr: &ast::Expr, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        let name = crate::types::extract_field_name(field)?;
        let source = self.expr_with_demand(expr, input, replacements, EffectDemand::NullOnly)?;
        let missing_offset = || source.data_type().legs().iter().any(has_no_offset);
        let extraction = sql_step::extraction(field, missing_offset, || date_legs(&source));
        extract_call(name, source, extraction)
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
            _ => return self.access_value(kind, input, replacements),
        })
    }

    fn access_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        Ok(match kind {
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
        let target = self.expr_bound(expr, input, replacements)?;
        let characters = text_argument_step(
            chars, |what| self.expr_bound(what, input, replacements),
            || Expr::Literal(Value::Utf8(" ".into())),
        )?;
        let name = match side {
            ast::TrimSide::Leading => B::Ltrim,
            ast::TrimSide::Trailing => B::Rtrim,
            ast::TrimSide::Both => B::Trim,
        };
        call(name, vec![target, characters])
    }

    fn substring_value(
        &mut self, expr: &ast::Expr, from: Option<&ast::Expr>, length: Option<&ast::Expr>,
        input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        let start = from.ok_or_else(|| grammar_rejected("SUBSTRING without a start position"))?;
        let target = self.expr_bound(expr, input, replacements)?;
        let start = self.expr_bound(start, input, replacements)?;
        let args = substring_arguments_step(target, start, length, |n| self.expr_bound(n, input, replacements))?;
        call(B::Substring, args)
    }

    fn string_value(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Position { needle, haystack, units } => {
                let needle = self.expr_bound(needle, input, replacements)?;
                let haystack = self.expr_bound(haystack, input, replacements)?;
                let unit = units.as_ref().map(|unit| unit.value.as_str());
                let func = string_function(StringMeasure::Position(unit))?;
                call(func, vec![needle, haystack])?
            }
            K::Substring { expr, from, length, .. } => self.substring_value(
                expr, from.as_deref(), length.as_deref(), input, replacements,
            )?,
            _ => return self.string_edit(kind, input, replacements),
        })
    }

    fn string_edit(
        &mut self, kind: &K, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        Ok(match kind {
            K::Overlay { expr, placing, from, length, .. } => {
                let target = self.expr_bound(expr, input, replacements)?;
                let repl = self.expr_bound(placing, input, replacements)?;
                let start = self.expr_bound(from, input, replacements)?;
                let length = length.as_ref().map(|expr| self.expr_bound(expr, input, replacements)).transpose()?;
                let args = call_step::overlay_arguments_step(target, repl, start, length, |replacement| {
                    call(B::DefaultOverlayLength, vec![replacement.clone()])
                })?;
                call(B::SqlOverlay, args)?
            }
            K::Trim { side, chars, expr } => self.trim_value(*side, chars.as_deref(), expr, input, replacements)?,
            // The only non-scalar form admitted by bind_form is a row tuple.
            _ => return Err(grammar_rejected("Row tuple expression")),
        })
    }

    fn binary_value(
        &mut self, left: &ast::Expr, op: ast::BinaryOp, right: &ast::Expr, input: &mut ExpressionInput<'_>, replacements: &Replacements,
    ) -> Result<Expr> {
        use crate::infix_step::BinaryPlan;
        let left = self.expr_bound(left, input, replacements)?;
        let rhs = self.expr_bound(right, input, replacements)?;
        let bound = match crate::infix_step::binary_plan(crate::infix_step::operator(op)) {
            BinaryPlan::Path(access) => {
                drop(rhs);
                return access.lower(left, right);
            }
            BinaryPlan::Regex { insensitive, negated } => {
                let flags = Expr::Literal(Value::Utf8(crate::infix_step::regex_flags_step(insensitive).into()));
                let matched = call(B::LikeRegex, vec![left, rhs, flags])?;
                with_negation(matched, negated)
            }
            BinaryPlan::Operands(plan) => binary_operands(plan, left, rhs)?,
        };
        rtdb_plan::bind_clock_timezone(bound, self.state.cast_timezone)
    }

    fn scalar_value(
        &mut self, fn_name: &ast::ObjectName, args: &[ast::CallArg], unit: step::LengthUnit<&ast::Ident>,
        input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Expr> {
        step::scalar_binding_step(
            unit, || catalog_constant(&identifiers(fn_name), Some(args)).transpose(),
            |unit, explicit| {
                let scalar = scalar_name(fn_name, args)?;
                let bound_args = self.scalar_arguments(&scalar, args, explicit, input, replacements, demand)?;
                let scalar = step::unit_function_step(
                    unit, scalar,
                    |name| string_function(StringMeasure::Length(&name.value)).map(ScalarName::Builtin),
                    || grammar_rejected("USING CHARACTERS/OCTETS with null treatment"),
                )?;
                self.finish_call(scalar, bound_args, input, demand)
            },
        )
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
        let (source, dispatch, result_type) = sleep_effect(bound_args)?;
        let args = vec![source];
        let bound = match step::sleep_answer(demand, self.setting_metadata, result_type == LogicalType::Null) {
            SleepAnswer::Metadata => {
                self.setting_effect_args.extend(args);
                return Ok(Expr::Literal(Value::Null));
            }
            SleepAnswer::Attach => {
                let output = self.internal_field("_sleep".to_owned(), result_type)?;
                let value = output.expression();
                let operation = ColumnOperation::Effect { dispatch, args };
                input.attach(ExpressionAttachment::Column { operation, output })?;
                value
            }
            SleepAnswer::Null => Expr::Literal(Value::Null),
            SleepAnswer::Call => call(B::Sleep, args)?,
        };
        rtdb_plan::bind_clock_timezone(bound, self.state.cast_timezone)
    }

    fn typed_literal(&mut self, data_type: &ast::DataType, value: &str, value_span: Span) -> Result<Expr> {
        use crate::literal_admission::{TemporalLiteralKind, temporal_kind};
        let Some(kind) = temporal_kind(data_type) else { return self.scalar_literal(data_type, value) };
        let literal = Expr::Literal(self.state.literals.temporal(value_span, kind, value));
        if kind == TemporalLiteralKind::Time {
            Ok(Expr::cast_target(literal, self.cast_target(data_type)?))
        } else {
            Ok(literal)
        }
    }

    fn scalar_literal(&self, data_type: &ast::DataType, value: &str) -> Result<Expr> {
        match data_type {
            ast::DataType::Uuid => Ok(Expr::cast_target(Expr::Literal(Value::Utf8(value.to_owned())), self.cast_target(data_type)?)),
            ast::DataType::Uri => uri_literal(value),
            ast::DataType::Keyword => keyword_literal(value),
            ast::DataType::Duration(None) => duration_literal(value),
            other => Err(grammar_rejected(format!("Typed string literal {other:?}"))),
        }
    }

    fn literal_value(&mut self, lit: &ast::Literal) -> Result<Expr> {
        Ok(match lit {
            ast::Literal::TypedString { data_type, value, value_span } => {
                self.typed_literal(data_type, value, *value_span)?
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
                let (demand, remaining) = step::case_arm(can_reach, operand.is_some(), literal_guard(&candidate));
                can_reach = remaining;
                let guard = step::case_guard_step(
                    operand.is_some(), candidate,
                    |value| cast_comparison_literal(value, target.as_ref()),
                    |value| Expr::unary(UnaryOp::IsTrue, value),
                );
                Ok((guard, self.expr_with_demand(result, input, replacements, demand)?))
            })
            .collect::<Result<_>>()?;
        let demand = step::result_demand(can_reach, None);
        let otherwise = step::case_else_step(otherwise, demand, Expr::Literal(Value::Null), |value, demand| {
            self.expr_with_demand(value, input, replacements, demand)
        })?;
        Ok(step::case_form_step(
            operand, branches, otherwise,
            |value, branches, fallback| Expr::SimpleCase { operand: Box::new(value), branches, otherwise: Box::new(fallback) },
            |branches, fallback| Expr::Case { branches, otherwise: Box::new(fallback) },
        ))
    }

    fn scalar_arguments(
        &mut self, scalar: &ScalarName, args: &[ast::CallArg], units: bool,
        input: &mut ExpressionInput<'_>, replacements: &Replacements, demand: EffectDemand,
    ) -> Result<Vec<Expr>> {
        let usage = argument_usage(scalar, args, units)?;
        let mut can_reach = true;
        args
            .iter()
            .enumerate()
            .map(|(index, arg)| match arg {
                ast::CallArg::Expr(expr) => scalar_argument_step(
                    call_step::bind_argument(scalar.builtin(), index), expr,
                    |expr| regexp_replace_literal(expr, index, args.len()),
                    |expr| Ok(Expr::Literal(Value::Utf8(trunc_field(expr)?))),
                    |expr| {
                        let demand = step::argument_demand(demand, step::argument_rule(usage, index, can_reach));
                        let value = self.expr_with_demand(expr, input, replacements, demand)?;
                        let known_value = known_argument(&value);
                        can_reach = step::argument_suffix(usage, can_reach, known_value);
                        Ok(value)
                    },
                ),
                ast::CallArg::Wildcard => Err(grammar_rejected("A named or wildcard scalar function argument")),
            })
            .collect()
    }

    fn builtin_value(&self, id: B, args: Vec<Expr>) -> Result<Expr> {
        use call_step::CallRoute;
        let form = call_step::builtin_form(id, self.setting_metadata);
        match call_step::call_route(form) {
            CallRoute::Special(kind) => special_call(kind, id, args),
            CallRoute::Overlaps => crate::period::overlaps(args),
            CallRoute::RangeBins => range_bins_value(id, args),
            CallRoute::Setting => setting_call(sql_rule(id), args),
            CallRoute::Function => call(sql_rule(id), args),
        }
    }

    fn series(&self, series: Series, mut args: Vec<Expr>) -> Result<Expr> {
        let (stride, inclusive) = call_step::series_step(
            series, args.len(), self.state.options.generate_series_end_exclusive,
        );
        args.extend(stride.map(|value| Expr::Literal(Value::I64(value))));
        args.push(Expr::Literal(Value::Bool(inclusive)));
        call(B::GenerateSeries, args)
    }

    pub(crate) fn aggregate(&mut self, call_expr: &ast::Expr, input: &mut Arc<Relation>, index: usize) -> Result<AggregateExpr> {
        let ast::ExprKind::Call { name: fn_name, distinct, args, units, order_by, within_group, filter, null_treatment, over } =
            &call_expr.kind
        else {
            return Err(error("Expected an aggregate function call"));
        };
        validate_aggregate(step::aggregate_call(over.is_some(), null_treatment.is_some(), units.is_some()))?;
        let raw_name = object_name_str(fn_name);
        if let Some(kind) = percentile_kind(&raw_name) {
            return self.percentile(distinct, args, order_by, within_group, filter.as_deref(), kind, input, index);
        }
        let ordinary = aggregate_function(&raw_name).ok_or_else(|| error("Unknown aggregate"))?;
        let (kind, form, argument) = self.aggregate_argument(ordinary, args, !within_group.is_empty(), !order_by.is_empty(), input, index)?;
        let (bound_order, is_distinct) = self.aggregate_order(form, order_by, *distinct, input, index)?;
        let argument_type = lowering_step::aggregate_input_step(argument.as_ref(), LogicalType::Nothing, Expr::data_type);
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
        ordered: bool,
        input: &mut Arc<Relation>,
        index: usize,
    ) -> Result<(AggregateFunction, AggregateForm, Option<Expr>)> {
        let operand = aggregate_operand(args);
        let verdict = lowering_step::aggregate_operand(kind, within_group, ordered, operand);
        let Some((expr, form, exact)) = lowering_step::aggregate_binding(verdict).map_err(operand_error)? else {
            return Ok((AggregateFunction::CountStar, AggregateForm::CountStar, None));
        };
        let argument = self.relational_expr(expr, input, &BTreeMap::new())?;
        let argument = if exact { exact_sum_input(argument) } else { argument };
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
            let column = order_column(&order.expr, input.schema().fields())?;
            bound_order.push(self.relational_sort_expr(order, input, column)?);
        }
        let is_distinct = step::distinct_flag(step::quantifier(form, distinct)).map_err(quantifier_error)?;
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
        let verdict = lowering_step::fraction_fits(distinct.is_some(), !order_by.is_empty(), candidate);
        let fraction = lowering_step::fraction_input(verdict).map_err(error)?;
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

fn quantifier_error(issue: step::QuantifierIssue) -> Anomaly {
    match issue {
        step::QuantifierIssue::Invalid => grammar_rejected("An aggregate set quantifier"),
        step::QuantifierIssue::Unsupported => unsupported("The aggregate factory does not support DISTINCT"),
    }
}

fn validate_aggregate(call: AggregateCall) -> Result<()> {
    match call {
        AggregateCall::Window => Err(unsupported("Aggregate window functions")),
        AggregateCall::InvalidTreatment => Err(grammar_rejected("Aggregate null treatment")),
        AggregateCall::Ordinary => Ok(()),
    }
}

fn aggregate_operand(args: &[ast::CallArg]) -> Operand<&ast::Expr> {
    match args {
        [ast::CallArg::Wildcard] => Operand::Star,
        [ast::CallArg::Expr(expr)] => Operand::Expression(expr),
        _ => Operand::OtherArity,
    }
}

fn operand_error(issue: lowering_step::OperandIssue) -> Anomaly {
    match issue {
        lowering_step::OperandIssue::WithinGroup => grammar_rejected("WITHIN GROUP outside PERCENTILE_CONT and PERCENTILE_DISC"),
        lowering_step::OperandIssue::Invalid => error("Aggregate requires one expression or COUNT(*)"),
    }
}

fn fraction_candidate(args: &[ast::CallArg]) -> Option<Fraction<&ast::Expr>> {
    let [ast::CallArg::Expr(expr)] = args else { return None };
    Some(fraction_syntax(expr))
}

fn fraction_syntax(expr: &ast::Expr) -> Fraction<&ast::Expr> {
    match &expr.kind {
        ast::ExprKind::Literal(ast::Literal::Number(_)) => Fraction::Number(expr),
        ast::ExprKind::Parameter { .. } => Fraction::Parameter(expr),
        ast::ExprKind::Unary { op: ast::UnaryOp::Plus | ast::UnaryOp::Minus, expr: inner } => {
            Fraction::Signed(expr, numeric_token(inner).is_some())
        }
        _ => Fraction::Other,
    }
}

fn percentile_fraction(fraction: &Expr) -> Result<PercentileFraction> {
    Ok(match fraction {
        Expr::Parameter { index, .. } => PercentileFraction::Parameter { index: *index },
        Expr::Literal(Value::I64(value)) => PercentileFraction::Integer(*value),
        Expr::Literal(Value::F64(value)) => PercentileFraction::Literal(*value),
        Expr::Unary { op: UnaryOp::Negate, expr } => return negative_fraction(expr),
        _ => return Err(error("Percentile fraction must be numeric")),
    })
}

fn negative_fraction(expr: &Expr) -> Result<PercentileFraction> {
    match expr {
        Expr::Literal(Value::I64(value)) => sql_step::signed_i64_literal(i128::from(*value), true)
            .map(PercentileFraction::Integer)
            .ok_or_else(|| error("Percentile fraction integer overflow")),
        Expr::Literal(Value::F64(value)) => Ok(PercentileFraction::Literal(-value)),
        _ => Err(error("Percentile fraction must be numeric")),
    }
}

fn parameter_slots(raw: &str, expr: &ast::Expr) -> BTreeMap<usize, usize> {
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
    parameters
}

/// The tokens of an expression, one space apart, with each parameter as its index.
/// Two expressions share a key only if they have the same tokens, so white space inside a literal or a quoted name counts.
pub(crate) fn expr_key(source: &str, expr: &ast::Expr) -> String {
    let raw = expr.span.slice(source);
    let Ok(tokens) = Lexer::new(raw).token_spans() else { return raw.to_owned() };
    let parameters = parameter_slots(raw, expr);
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

pub(crate) fn object_name_str(name: &ast::ObjectName) -> String {
    name.parts
        .iter()
        .map(|p| if p.quoted { format!("\"{}\"", p.value) } else { p.value.clone() })
        .collect::<Vec<_>>()
        .join(".")
}

fn trunc_field(expression: &ast::Expr) -> Result<String> {
    use lowering_step::TruncField;
    let invalid = || error("DATE_TRUNC requires a precision keyword or character string literal");
    let (field, syntax) = match &expression.kind {
        K::Literal(ast::Literal::String(text)) => (text.to_uppercase(), TruncField::Literal),
        K::Ident(ident) => (ident.value.to_uppercase(), TruncField::Identifier { quoted: ident.quoted }),
        _ => return Err(invalid()),
    };
    lowering_step::trunc_field_step(syntax, &field).then_some(field).ok_or_else(invalid)
}

fn sum_inputs(ty: LogicalType) -> Option<(SumInputs, ScalarType)> {
    use rtdb_storage_encoding::logical::ScalarType as S;
    let mut common: Option<(SumInputs, S)> = None;
    for leg in &ty.legs() {
        let scalar = match leg {
            LogicalType::Null => continue,
            LogicalType::Scalar(scalar) => scalar,
            _ => return None,
        };
        let inputs = sum_step::include_scalar(common.as_ref().map(|(seen, _)| *seen), scalar)?;
        let promoted = step::promote_input(common.map(|(_, prior)| prior), scalar.clone(), |prior, current| {
            rtdb_lang::promote_scalar(&prior, &current)
        })?;
        common = Some((inputs, promoted));
    }
    common
}

/// The input of an SQL SUM. Decimals together with integers become one DECIMAL that holds every digit of both.
/// Where no DECIMAL of at most 64 digits does, the SUM refuses the input.
fn exact_sum_input(input: Expr) -> Expr {
    let Some((inputs, promoted)) = sum_inputs(input.data_type()) else { return input };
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
    use rtdb_storage_encoding::logical::ScalarType as S;
    match output {
        LogicalType::Maybe(total) => sum_type(*total).maybe(),
        LogicalType::Scalar(S::Decimal { precision, scale, bit_width }) => {
            LogicalType::Scalar(S::Decimal { precision: rtdb_lang::aggregate_inputs::sum_digits(precision, bit_width), scale, bit_width })
        }
        output => output,
    }
}

pub(crate) fn bare_scalar_name(name: &rtdb_plan::Identifier, parts: usize) -> Option<B> {
    let (function, catalog) = call_step::bare_step(&name.text.to_ascii_lowercase())?;
    step::bare_name_ok(name.quoted, parts, catalog).then_some(function)
}

fn catalog_arguments(args: Option<&[ast::CallArg]>) -> (bool, bool) {
    let wildcard = args.is_some_and(|args| args.iter().any(|arg| matches!(arg, ast::CallArg::Wildcard)));
    let column = matches!(
        args,
        Some([ast::CallArg::Expr(ast::Expr { kind: ast::ExprKind::Ident(_) | ast::ExprKind::CompoundIdent(_), .. })])
    );
    (wildcard, column)
}

fn catalog_constant(names: &[rtdb_plan::Identifier], args: Option<&[ast::CallArg]>) -> Result<Option<Expr>> {
    let [.., last] = names else {
        return Ok(None);
    };
    let name = last.normalized();
    let function = step::catalog_step(&name);
    let (wildcard, column) = catalog_arguments(args);
    let answer = step::constant_written(function, last.quoted, names.len(), args.map(<[_]>::len), wildcard, column);
    let literal = step::catalog_literal(answer, Some("rtdb"), None)
        .map_err(|()| error(format!("Invalid arguments to {name}")))?;
    Ok(literal.map(|text| Expr::Literal(text.map_or(Value::Null, |name| Value::Utf8(name.into())))))
}

fn array_element_label(element: &LogicalType) -> String {
    let width = match element {
        LogicalType::Scalar(scalar) => sum_step::signed_width(scalar),
        _ => None,
    };
    width.map_or_else(|| format!("<{}>", element.type_head()), |bits| format!("<Int({bits}, true)>"))
}

fn reject_array_concat(left: &LogicalType, right: &LogicalType) -> Result<()> {
    for operand in [left, right] {
        let LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element } = operand else { continue; };
        let element = array_element_label(element);
        return Err(rtdb_value::error::Anomaly::from_code(crate::errors::ILLEGAL_ARG, format!("No matching clause: [<List> {element}]")));
    }
    Ok(())
}

fn string_function(measure: StringMeasure<'_>) -> Result<B> {
    call_step::string_unit_step(measure).map_err(|other| {
        Anomaly::from_code(crate::errors::ILLEGAL_ARG, format!("No matching clause: {other}"))
    })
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
        use call_step::ArityDiagnostic;
        arity_refusal_step(call_step::arity_step(self), count).map_err(|check| match call_step::arity_diagnostic(check) {
            ArityDiagnostic::Named(detail) => error(format!("Function {} {detail}", self.spelling())),
            ArityDiagnostic::Fixed(message) => error(message),
            ArityDiagnostic::Grammar(message) => grammar_rejected(message),
        })
    }
}

/// Catalog-only calls have no additional SQL grammar restriction.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match check {
        None => out == Ok(()),
        Some(form) => {
            let accepted = match form {
                ArityCheck::Series | ArityCheck::RangeBins => count == 2 || count == 3,
                ArityCheck::Sleep => count == 1,
                ArityCheck::RegexpReplace => 3 <= count && count <= 6,
                ArityCheck::Coalesce | ArityCheck::Nonempty => count > 0,
                ArityCheck::Distance => count == 2,
            };
            out == (if accepted { Ok(()) } else { Err(form) })
        },
    },
))]
fn arity_refusal_step(check: Option<ArityCheck>, count: usize) -> std::result::Result<(), ArityCheck> {
    let Some(form) = check else { return Ok(()); };
    let rule = match form {
        ArityCheck::Series | ArityCheck::RangeBins => ScalarArity::TwoOrThree,
        ArityCheck::Sleep => ScalarArity::Unary,
        ArityCheck::RegexpReplace => ScalarArity::RegexpReplace,
        ArityCheck::Coalesce | ArityCheck::Nonempty => ScalarArity::Nonempty,
        ArityCheck::Distance => ScalarArity::Binary,
    };
    if accepts_arity(rule, count) { Ok(()) } else { Err(form) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn scalar_arity_keeps_the_refused_form_and_defers_catalog_calls() {
    let check = |id, count| arity_refusal_step(call_step::arity_step(&ScalarName::Builtin(id)), count);
    assert!(check(B::PeriodOverlaps, 0).is_ok());
    assert!(matches!(check(B::Coalesce, 0), Err(ArityCheck::Coalesce)));
    assert!(matches!(check(B::Concat, 0), Err(ArityCheck::Nonempty)));
    assert!(matches!(check(B::CosineDistance, 1), Err(ArityCheck::Distance)));
    assert!(check(B::CosineDistance, 2).is_ok());
    assert!(check(B::RangeBins, 3).is_ok());
    assert!(matches!(check(B::RangeBins, 4), Err(ArityCheck::RangeBins)));
    assert!(check(B::RegexpReplace, 6).is_ok());
    assert!(matches!(check(B::RegexpReplace, 7), Err(ArityCheck::RegexpReplace)));
}

fn unknown_function(name: &ast::ObjectName, last: Option<&rtdb_plan::Identifier>) -> Anomaly {
    let spelling = last.map_or_else(|| object_name_str(name), |part| part.normalized());
    error(format!("Unknown function: {spelling}"))
}

pub(crate) fn scalar_name(fn_name: &ast::ObjectName, args: &[ast::CallArg]) -> Result<ScalarName> {
    let names = identifiers(fn_name);
    let unknown = || unknown_function(fn_name, names.last());
    let last = names.last().ok_or_else(unknown)?;
    let spelling = last.normalized();
    let schema = step::function_schema(&names).map(|schema| schema.normalized());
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

/// Check arity before the field and the field before the optional time zone.
#[allow(clippy::indexing_slicing, reason = "The accepted arities have a field and only the ternary form reads slot two.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        args@.len() != 2 && args@.len() != 3 ==> call_requires(arity, ()),
        args@.len() == 2 || args@.len() == 3 ==> call_requires(field, (&args@[0],)),
        args@.len() == 3 ==> call_requires(zone, (&args@[2],)) && call_requires(bad_zone, ()),
    ensures
        args@.len() != 2 && args@.len() != 3 ==> (out matches Err(e) && call_ensures(arity, (), e)),
        args@.len() == 2 ==> call_ensures(field, (&args@[0],), out),
        args@.len() == 3 ==> match out {
            Ok(()) => call_ensures(field, (&args@[0],), Ok::<(), E>(()))
                && call_ensures(zone, (&args@[2],), true),
            Err(e) => call_ensures(field, (&args@[0],), Err::<(), E>(e))
                || (call_ensures(field, (&args@[0],), Ok::<(), E>(()))
                    && call_ensures(zone, (&args@[2],), false) && call_ensures(bad_zone, (), e)),
        },
))]
fn date_trunc_step<
    T, E, F: FnOnce(&T) -> std::result::Result<(), E>, Z: FnOnce(&T) -> bool, A: FnOnce() -> E, R: FnOnce() -> E,
>(
    args: &[T], field: F, zone: Z, arity: A, bad_zone: R,
) -> std::result::Result<(), E> {
    if !accepts_arity(ScalarArity::TwoOrThree, args.len()) { return Err(arity()); }
    field(&args[0])?;
    let literal = if args.len() == 3 { Some(zone(&args[2])) } else { None };
    if !lowering_step::zone_fits(literal) { return Err(bad_zone()); }
    Ok(())
}

fn validate_date_trunc(args: &[ast::CallArg]) -> Result<()> {
    date_trunc_step(
        args,
        |arg| match arg {
            ast::CallArg::Expr(field) => trunc_field(field).map(drop),
            ast::CallArg::Wildcard => Err(error("Invalid DATE_TRUNC field")),
        },
        |arg| matches!(arg, ast::CallArg::Expr(ast::Expr { kind: K::Literal(ast::Literal::String(_)), .. })),
        || error("DATE_TRUNC requires two or three arguments"),
        || error("DATE_TRUNC timezone requires a character string literal"),
    )
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn date_trunc_reports_the_first_invalid_slot() {
    let check = |args: &[u8]| date_trunc_step(args,
        |n| if *n == 1 { Ok(()) } else { Err(*n) },
        |n| *n == 3, || 7, || 9,
    );
    assert_eq!(check(&[5]), Err(7));
    assert_eq!(check(&[5, 2, 0, 3]), Err(7));
    assert_eq!(date_trunc_step(&[5, 2, 0], |n| Err(*n), |_| panic!(), || 7, || 9), Err(5));
    assert_eq!(check(&[1, 2]), Ok(()));
    assert_eq!(check(&[1, 2, 0]), Err(9));
    assert_eq!(check(&[1, 2, 3]), Ok(()));
}

fn unsigned_precision(arg: &ast::CallArg) -> bool {
    argument_expr(arg).and_then(numeric_token).is_some_and(|text| step::precision_ok(text.as_bytes()))
}

fn validate_temporal_function(name: B, args: &[ast::CallArg]) -> Result<()> {
    use call_step::TemporalSyntax;
    match call_step::temporal_syntax_step(name) {
        TemporalSyntax::Precision { current_timestamp } => {
            let first_unsigned = args.first().map(unsigned_precision);
            if !sql_step::temporal_call_precision_ok(current_timestamp, first_unsigned) {
                return Err(error("Temporal precision requires an unsigned integer literal"));
            }
        }
        TemporalSyntax::DateTrunc => validate_date_trunc(args)?,
        TemporalSyntax::Ordinary => {}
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
    let kinds = |expr: &Expr| expr.data_type().legs().iter().fold((false, false), |seen, leg| match leg {
        LogicalType::Scalar(scalar) => sum_step::numeric_leg_step(seen, scalar),
        _ => seen,
    });
    let (left_real, left_int) = kinds(&left);
    let (right_real, right_int) = kinds(&right);
    let (widen_left, widen_right) = sql_step::widening_step(left_real, left_int, right_real, right_int);
    let convert = |expr| call(B::RealAsDouble, vec![expr]);
    Ok((step::widen_operand_step(left, widen_left, convert)?, step::widen_operand_step(right, widen_right, convert)?))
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

pub(crate) fn is_modified(over: bool, filter: bool, within_group: bool, quantified: bool, ordered: bool) -> bool {
    step::is_modified(over, filter, within_group, quantified, ordered)
}

/// Unmodified two-argument ST_Union and ST_MakeLine resolve to their binary scalars; one-argument or modified calls bind as aggregates.
pub(crate) fn is_ordinary_aggregate_call(raw_name: &str, arity: usize, modified: bool) -> bool {
    let name = raw_name.to_lowercase();
    lowering_step::aggregate_dispatch_step(
        lowering_step::aggregate_named(&name), call_step::percentile_named(&name).is_some(), arity, modified,
    )
}

fn percentile_kind(name: &str) -> Option<PercentileKind> {
    call_step::percentile_named(&name.to_lowercase())
}

impl crate::planning_diagnostic::PlanningReport {
    pub(crate) fn aggregate_notices(&mut self, expr: &ast::Expr) {
        aggregate_notices(expr, self.notices_mut());
    }
}

fn ignored_null_order(name: &str, orders: &[ast::OrderByExpr]) -> bool {
    let explicit = orders.iter().any(|order| order.nulls_first.is_some());
    step::ignored_null_order(percentile_kind(name).is_some(), explicit)
}

pub(crate) fn aggregate_notices(expr: &ast::Expr, output: &mut Vec<SqlNotice>) {
    if let ast::ExprKind::Call { name, within_group, .. } = &expr.kind {
        let raw = object_name_str(name);
        if ignored_null_order(&raw, within_group) {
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

pub(crate) fn aggregate_root(expr: &ast::Expr) -> bool {
    let ast::ExprKind::Call { name, distinct, args, order_by, within_group, filter, over: None, .. } = &expr.kind else {
        return false;
    };
    let modified = step::is_modified(false, filter.is_some(), !within_group.is_empty(), distinct.is_some(), !order_by.is_empty());
    is_ordinary_aggregate_call(&object_name_str(name), args.len(), modified)
}

pub(crate) fn aggregate_calls(expr: &ast::Expr, output: &mut Vec<(Span, ast::Expr)>) -> Result<()> {
    if let ast::ExprKind::InList { expr, .. } = &expr.kind {
        return aggregate_calls(expr, output);
    }
    if aggregate_root(expr) {
        output.push((expr.span, expr.clone()));
        return Ok(());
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

pub(crate) fn references_unqualified_names(expr: &ast::Expr, names: &std::collections::BTreeSet<String>) -> bool {
    matches!(&expr.kind, ast::ExprKind::Ident(name) if names.contains(&identifier(name).normalized()))
        || children(expr).into_iter().any(|expr| references_unqualified_names(expr, names))
}

fn temporal_literal_target(expr: &Expr) -> Option<CastTarget> {
    let mut present = expr.data_type().legs().into_iter().filter(|leg| *leg != LogicalType::Null);
    let Some(LogicalType::Scalar(target)) = present.next() else { return None };
    temporal_target_step(target, present.next().is_some(), rtdb_lang::is_temporal_scalar)
        .map(|scalar| CastTarget::fixed(LogicalType::Scalar(scalar)))
}

/// A second non-null leg makes the comparison target ambiguous.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !more ==> call_requires(temporal, (&first,)),
    ensures match out {
        Some(target) => !more && target == first && call_ensures(temporal, (&first,), true),
        None => more || call_ensures(temporal, (&first,), false),
    },
))]
fn temporal_target_step<T, F: FnOnce(&T) -> bool>(first: T, more: bool, temporal: F) -> Option<T> {
    if !more && temporal(&first) { Some(first) } else { None }
}

/// BETWEEN takes the first available target in written order.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low is None ==> call_requires(high, ()),
    ensures match low {
        Some(target) => out == Some(target),
        None => call_ensures(high, (), out),
    },
))]
fn bound_target_step<T, F: FnOnce() -> Option<T>>(low: Option<T>, high: F) -> Option<T> {
    match low {
        Some(target) => Some(target),
        None => high(),
    }
}

fn cast_comparison_literal(expr: Expr, target: Option<&CastTarget>) -> Expr {
    let text = matches!(&expr, Expr::Literal(Value::Utf8(_)));
    cast_literal_step(expr, text, target, |literal, ty| Expr::cast_target(literal, ty.clone()))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires target matches Some(ty) ==> (text ==> call_requires(cast, (expr, ty))),
    ensures match target {
        Some(ty) => if text { call_ensures(cast, (expr, ty), out) } else { out == expr },
        None => out == expr,
    },
))]
fn cast_literal_step<T, C, F: FnOnce(T, C) -> T>(expr: T, text: bool, target: Option<C>, cast: F) -> T {
    match target {
        Some(ty) if text => cast(expr, ty),
        _ => expr,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn comparison_casts_only_text_literals_beside_one_temporal_leg() {
    let date = LogicalType::Scalar(ScalarType::DateDay);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let column = |ty| Expr::column(rtdb_plan::ColumnId(1), ty);
    let literal = || Expr::Literal(Value::Utf8("2026-01-01".into()));
    let (left, right) = comparison_operands(literal(), column(date.clone().maybe()));
    assert!(matches!(left, Expr::Cast { .. }));
    assert!(matches!(right, Expr::Column { .. }));
    let (left, right) = comparison_operands(column(date.clone()), column(text.clone()));
    assert!(matches!((left, right), (Expr::Column { .. }, Expr::Column { .. })));
    let mixed = LogicalType::from_legs([date, text]);
    assert!(matches!(comparison_operands(column(mixed), literal()).1, Expr::Literal(Value::Utf8(_))));
    assert!(temporal_target_step(1, true, |_| panic!()).is_none());
    assert_eq!(bound_target_step(Some(1), || panic!()), Some(1));
    assert_eq!(bound_target_step(None, || Some(2)), Some(2));
    assert_eq!(bound_target_step(None::<u8>, || None), None);
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *scalar {
        ScalarType::Utf8 => 1u8,
        ScalarType::Keyword => 2u8,
        ScalarType::Uuid => 4u8,
        ScalarType::Binary | ScalarType::FixedSizeBinary(_) => 8u8,
        _ => 0u8,
    },
))]
fn byte_kind_step(scalar: &ScalarType) -> u8 {
    match scalar {
        ScalarType::Utf8 => 1,
        ScalarType::Keyword => 2,
        ScalarType::Uuid => 4,
        ScalarType::Binary | ScalarType::FixedSizeBinary(_) => 8,
        _ => 0,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn comparisons_share_one_binary_kind_but_distinguish_uuid_keyword_and_text() {
    use ScalarType as S;
    let types = [S::Utf8, S::Keyword, S::Uuid, S::Binary, S::FixedSizeBinary(16)];
    for left in &types {
        for right in &types {
            let binary = |ty: &S| matches!(ty, S::Binary | S::FixedSizeBinary(_));
            let mixed = left != right && !(binary(left) && binary(right));
            assert_eq!(mixes_byte_kinds(&LogicalType::Scalar(left.clone()), &LogicalType::Scalar(right.clone())), mixed);
        }
    }
    assert_eq!(byte_kind_step(&S::I64), 0);
}

/// Whether a value of `left` and one of `right` can be byte buffers of two kinds: text, keyword, UUID or binary.
/// SQL orders such a pair by its own rule ([`PredicateOrder::Sql`]). A value of unknown type can be of any kind.
fn mixes_byte_kinds(left: &LogicalType, right: &LogicalType) -> bool {
    let mask = |ty: &LogicalType| ty.legs().iter().fold(0u8, |bits, leg| match leg {
        LogicalType::Scalar(scalar) => bits | byte_kind_step(scalar),
        _ => bits,
    });
    sql_step::mixes_byte_kind_masks(*left == LogicalType::Nothing, mask(left), *right == LogicalType::Nothing, mask(right))
}

/// `left op right` for a comparison operator, in SQL's own order. Operands that share one kind keep the plain operator,
/// which scans and indexes read.
pub(crate) fn compared(op: BinaryOp, left: Expr, right: Expr) -> Result<Expr> {
    if crate::infix_step::comparison_order_step(op, || mixes_byte_kinds(&left.data_type(), &right.data_type())) {
        return Ok(Expr::binary(op, call(B::SqlCompare, vec![left, right])?, Expr::Literal(Value::I32(0))));
    }
    Ok(Expr::binary(op, left, right))
}

fn between(operand: Expr, low: Expr, high: Expr, symmetric: bool) -> Expr {
    let subject = operand.data_type();
    if crate::infix_step::between_order_step(
        mixes_byte_kinds(&subject, &low.data_type()), || mixes_byte_kinds(&subject, &high.data_type()),
    ) {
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

fn literal_sign(expr: &ast::Expr) -> (&ast::Expr, bool) {
    match &expr.kind {
        K::Unary { op: ast::UnaryOp::Minus, expr } => (expr.as_ref(), true),
        _ => (expr, false),
    }
}

fn regexp_replace_literal(expr: &ast::Expr, index: usize, arity: usize) -> Result<Expr> {
    use ast::{ExprKind, Literal};
    let (expr, negative) = literal_sign(expr);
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

/// NULLIF uses the first argument as the cast target and leaves other arities to the catalog.
#[allow(clippy::indexing_slicing, reason = "Removing the right operand of a pair leaves the first operand.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires args@.len() == 2 ==> call_requires(coerce, (&args@[0], args@[1])),
    ensures
        args@.len() != 2 ==> out == args,
        args@.len() == 2 ==> out@.len() == 2 && out@[0] == args@[0]
            && call_ensures(coerce, (&args@[0], args@[1]), out@[1]),
))]
fn nullif_arguments_step<T, F: FnOnce(&T, T) -> T>(mut args: Vec<T>, coerce: F) -> Vec<T> {
    if args.len() == 2 {
        let right = args.remove(1);
        let converted = coerce(&args[0], right);
        args.push(converted);
    }
    args
}

fn nullif(args: Vec<Expr>) -> Result<Expr> {
    call(B::Nullif, nullif_arguments_step(args, |left, right| {
        cast_comparison_literal(right, temporal_literal_target(left).as_ref())
    }))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn nullif_coerces_only_the_second_operand_of_a_pair() {
    assert_eq!(nullif_arguments_step(vec![2, 3], |a, b| *a * 10 + b), [2, 23]);
    for args in [vec![], vec![2], vec![2, 3, 5]] {
        assert_eq!(nullif_arguments_step(args.clone(), |_, _| panic!()), args);
    }
}

fn column_path(expr: &ast::Expr) -> Option<Vec<rtdb_plan::Identifier>> {
    match &expr.kind {
        ast::ExprKind::Ident(name) => Some(vec![identifier(name)]),
        ast::ExprKind::CompoundIdent(names) => Some(names.iter().map(identifier).collect()),
        _ => None,
    }
}

pub(crate) fn reject_ambiguous_columns(expr: &ast::Expr, schema: &Schema) -> Result<()> {
    let names = column_path(expr);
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
        K::Nested(e)
        | K::Unary { expr: e, .. }
        | K::Cast { expr: e, .. }
        | K::IsTest { expr: e, .. }
        | K::Extract { expr: e, .. }
        | K::FieldAccess { expr: e, .. }
        | K::InSubquery { expr: e, .. } => vec![e],
        K::Binary { left, right, .. }
        | K::Quantified { left, right, .. }
        | K::IsDistinctFrom { left, right, .. }
        | K::PeriodPredicate { left, right, .. }
        | K::AtTimeZone { expr: left, zone: right }
        | K::Position { needle: left, haystack: right, .. }
        | K::Subscript { expr: left, index: right }
        | K::Period { from: left, to: right } => vec![left, right],
        K::Between { .. } | K::InList { .. } | K::Like { .. } | K::LikeRegex { .. } | K::Case { .. } | K::Call { .. } | K::Array(_) | K::Tuple(_)
        | K::Record(_) | K::Substring { .. } | K::Overlay { .. } | K::Trim { .. }
        | K::Literal(_) | K::BinaryString { .. } | K::Ident(_)
        | K::CompoundIdent(_) | K::Parameter { .. } | K::Niladic(_)
        | K::ArraySubquery(_) | K::Subquery(_) | K::Exists { .. }
        | K::NestOne(_) | K::NestMany(_) => variable_children(&expr.kind),
    }
}

fn variable_children(kind: &K) -> Vec<&ast::Expr> {
    match kind {
        K::Between { expr, low, high, .. } => step::range_children(expr.as_ref(), low.as_ref(), high.as_ref()),
        K::InList { expr, list, .. } => std::iter::once(expr.as_ref()).chain(list).collect(),
        K::Array(items) | K::Tuple(items) => items.iter().collect(),
        K::Record(fields) => fields.iter().map(|(_, v)| v).collect(),
        other => call_children(other),
    }
}

fn argument_expr(arg: &ast::CallArg) -> Option<&ast::Expr> {
    match arg {
        ast::CallArg::Expr(expr) => Some(expr),
        ast::CallArg::Wildcard => None,
    }
}

fn call_children(kind: &K) -> Vec<&ast::Expr> {
    match kind {
        K::Case { operand, branches, otherwise } => operand
            .as_deref()
            .into_iter()
            .chain(branches.iter().flat_map(|(c, r)| [c, r]))
            .chain(otherwise.as_deref())
            .collect(),
        K::Call { args, .. } => args.iter().filter_map(argument_expr).collect(),
        other => string_children(other),
    }
}

fn string_children(kind: &K) -> Vec<&ast::Expr> {
    match kind {
        K::Like { expr, pattern, escape, .. } => {
            step::pattern_children(expr.as_ref(), pattern.as_ref(), step::PatternOption::Escape(escape.as_deref()))
        }
        K::LikeRegex { expr, pattern, flag, .. } => {
            step::pattern_children(expr.as_ref(), pattern.as_ref(), step::PatternOption::Flag(flag.as_deref()))
        }
        other => text_children(other),
    }
}

fn text_children(kind: &K) -> Vec<&ast::Expr> {
    match kind {
        K::Substring { expr, from, length, .. } => {
            std::iter::once(expr.as_ref()).chain(from.as_deref()).chain(length.as_deref()).collect()
        }
        K::Overlay { expr, placing, from, length, .. } => {
            [expr.as_ref(), placing.as_ref(), from.as_ref()].into_iter().chain(length.as_deref()).collect()
        }
        K::Trim { chars, expr, .. } => std::iter::once(expr.as_ref()).chain(chars.as_deref()).collect(),
        _ => Vec::new(),
    }
}
