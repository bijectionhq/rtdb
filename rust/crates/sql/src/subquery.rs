use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{
    AggregateExpr, AggregateFunction, ApplyKind, BinaryOp, Expr, Field, Identifier, JoinKind, NamedExpr, Relation,
    RelationNode, Schema, SetOperator, UnaryOp,
};
use rtdb_sql_syntax::ast;
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    order::OrderKey,
    value::Value,
    zone::ZoneId,
};

use crate::bind::{aggregate_relation, error};
use crate::column_bindings::{ColumnBindings, HiddenColumn};
use crate::expression::{EffectDemand, ExpressionBinder, Replacements};
use crate::plan_ids::PlanIds;

pub(crate) enum SubqueryValue {
    Scalar,
    Exists,
    Array,
    NestOne,
    NestMany,
}

#[derive(Clone, Copy)]
pub(crate) enum ExpressionScope<'a> {
    Columns(&'a Schema),
    Grouped { columns: &'a Schema, source: &'a Schema },
    TablePeriod,
}

impl ExpressionScope<'_> {
    /// The column a name refers to, or `None` when no visible scope has it.
    pub(crate) fn resolve(self, columns: &mut ColumnBindings, ids: &mut PlanIds, names: &[Identifier]) -> Result<Option<Expr>> {
        match self {
            Self::Columns(schema) => columns.resolve_column(names, schema, None, ids),
            Self::Grouped { columns: schema, source } => columns.resolve_column(names, schema, Some(source), ids),
            Self::TablePeriod => {
                let column = names.last().ok_or_else(|| error("Missing column reference"))?.normalized();
                Err(Anomaly::from_code(crate::errors::NO_COLUMN_REFS_ALLOWED, format!("No column reference allowed in table period specification: {column}")))
            }
        }
    }
}

pub(crate) enum ExpressionInput<'a> {
    Scalar(ExpressionScope<'a>),
    Relational(&'a mut Arc<Relation>),
    Grouped { input: &'a mut Arc<Relation>, source: &'a Schema },
    Deferred(&'a mut DeferredExpressionInput),
}

impl ExpressionInput<'_> {
    pub(crate) fn scope(&self) -> ExpressionScope<'_> {
        match self {
            Self::Scalar(scope) => *scope,
            Self::Relational(input) => ExpressionScope::Columns(input.schema()),
            Self::Grouped { input, source } => ExpressionScope::Grouped { columns: input.schema(), source },
            Self::Deferred(input) => ExpressionScope::Columns(&input.schema),
        }
    }

    pub(crate) fn relational_schema(&self) -> Result<&Schema> {
        match self {
            Self::Scalar(_) => Err(error("Subqueries are not allowed in this context")),
            Self::Relational(input) | Self::Grouped { input, .. } => Ok(input.schema()),
            Self::Deferred(input) => Ok(&input.schema),
        }
    }

    pub(crate) fn group_source(&self) -> Option<&Schema> {
        match self {
            Self::Grouped { source, .. } => Some(source),
            _ => None,
        }
    }

    pub(crate) fn attach(&mut self, attachment: ExpressionAttachment) -> Result<()> {
        match self {
            Self::Scalar(_) => Err(error("Subqueries are not allowed in this context")),
            Self::Relational(input) | Self::Grouped { input, .. } => {
                **input = attachment.bind(Arc::clone(input))?;
                Ok(())
            }
            Self::Deferred(input) => {
                input.schema = input.schema.concat(&attachment.output_schema()?)?;
                input.attachments.push(attachment);
                Ok(())
            }
        }
    }
}

pub(crate) struct DeferredExpressionInput {
    schema: Schema,
    attachments: Vec<ExpressionAttachment>,
}

impl DeferredExpressionInput {
    pub(crate) fn new(schema: Schema) -> Self {
        Self { schema, attachments: Vec::new() }
    }

    pub(crate) fn bind(self, input: Arc<Relation>) -> Result<Arc<Relation>> {
        self.attachments.into_iter().try_fold(input, |input, attachment| attachment.bind(input))
    }
}

pub(crate) enum ExpressionAttachment {
    Apply {
        dependent: Arc<Relation>,
        arguments: Vec<(usize, Expr)>,
        kind: ApplyKind,
        output: Field,
    },
    Materialize(NamedExpr),
    Effect { dispatch: rtdb_plan::EffectDispatch, args: Vec<Expr>, output: Field },
    Mark {
        dependent: Arc<Relation>,
        arguments: Vec<(usize, Expr)>,
        comparison: Expr,
        output: Field,
    },
    Filter(Expr),
    Window(crate::window::BoundWindow),
}

impl ExpressionAttachment {
    fn output_schema(&self) -> Result<Schema> {
        match self {
            Self::Apply { output, .. }
            | Self::Mark { output, .. }
            | Self::Effect { output, .. }
            | Self::Materialize(NamedExpr { field: output, .. }) => Schema::new(vec![output.clone()]),
            Self::Filter(_) => Ok(Schema::default()),
            Self::Window(window) => window.output_schema(),
        }
    }

    fn bind(self, input: Arc<Relation>) -> Result<Arc<Relation>> {
        let relation = match self {
            Self::Apply { dependent, arguments, kind, output } => {
                let schema = input.schema().concat(&Schema::new(vec![output.clone()])?)?;
                let node = if kind == ApplyKind::Scalar && arguments.is_empty() {
                    let [source] = dependent.schema().fields() else {
                        return Err(error("Scalar subquery requires a single column"));
                    };
                    let field = Field { data_type: source.data_type.clone(), ..output };
                    let expr = source.expression();
                    let right = Arc::new(dependent.project(vec![NamedExpr { field, expr }])?);
                    RelationNode::Join { left: input, right, kind: JoinKind::Single, condition: None }
                } else {
                    RelationNode::Apply { input, dependent, arguments, kind, output: Some(output) }
                };
                Relation::new(schema, node)?
            }
            Self::Materialize(expression) => {
                let mut expressions = input
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
                    .collect::<Vec<_>>();
                expressions.push(expression);
                input.project(expressions)?
            }
            Self::Mark { dependent, arguments, comparison, output } => {
                let schema = input.schema().concat(&Schema::new(vec![output.clone()])?)?;
                Relation::new(
                    schema,
                    RelationNode::Mark { input, dependent, arguments, condition: None, comparison, output },
                )?
            }
            Self::Effect { dispatch, args, output } => input.effect(dispatch, args, output)?,
            Self::Filter(predicate) => input.filter(predicate)?,
            Self::Window(window) => return window.bind(input),
        };
        Ok(Arc::new(relation))
    }
}

impl ExpressionBinder<'_, '_> {
    fn hidden_field(&mut self, data_type: LogicalType) -> Result<Field> {
        let mut field = self.state.ids.field("", None, data_type)?;
        field.name = format!("_sq_{}", field.id.0);
        self.state.columns.hide(field.id, HiddenColumn::Internal);
        Ok(field)
    }

    fn dependent(&mut self, query: &ast::Query, input: &ExpressionInput<'_>) -> Result<(Arc<Relation>, Vec<(usize, Expr)>)> {
        self.state.columns.push_correlated(input.relational_schema()?.clone(), input.group_source().cloned());
        let relation = self.bind_subquery(query);
        let arguments = self.state.columns.take_captures("Subquery correlation scope is unavailable")?;
        Ok((relation?, arguments))
    }

    pub(crate) fn query_value(&mut self, query: &ast::Query, input: &mut ExpressionInput<'_>, value: SubqueryValue) -> Result<Expr> {
        let (dependent, arguments) = self.dependent(query, input)?;
        let nest = match value {
            SubqueryValue::Exists => return self.apply_expression(input, existence_rows(dependent)?, arguments, ApplyKind::Exists),
            SubqueryValue::NestOne => Some(ApplyKind::Pull),
            SubqueryValue::NestMany => Some(ApplyKind::PullMany),
            SubqueryValue::Scalar | SubqueryValue::Array => None,
        };
        if let Some(kind) = nest {
            let document = LogicalType::Struct(
                dependent
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| (field.name.clone(), field.data_type.clone()))
                    .collect(),
            );
            let output = self.hidden_field(if kind == ApplyKind::PullMany {
                LogicalType::list(document).maybe()
            } else {
                document.maybe()
            })?;
            let expression = output.expression();
            input.attach(ExpressionAttachment::Apply { dependent, arguments, kind, output })?;
            return Ok(expression);
        }
        let [field] = dependent.schema().fields() else {
            return Err(error(format!(
                "Subquery arity error: expected a single column, got {}",
                dependent.schema().len()
            )));
        };
        let dependent = match value {
            SubqueryValue::Array => {
                let aggregate = AggregateExpr {
                    field: self.hidden_field(LogicalType::list(field.data_type.clone()))?,
                    function: AggregateFunction::VecAgg,
                    argument: Some(field.expression()),
                    distinct: false,
                    filter: None,
                    order_by: Vec::new(),
                };
                aggregate_relation(dependent, Vec::new(), vec![aggregate])?
            }
            _ => dependent,
        };
        self.apply_expression(input, dependent, arguments, ApplyKind::Scalar)
    }

    fn apply_expression(
        &mut self,
        input: &mut ExpressionInput<'_>,
        dependent: Arc<Relation>,
        arguments: Vec<(usize, Expr)>,
        kind: ApplyKind,
    ) -> Result<Expr> {
        let data_type = if kind == ApplyKind::Exists {
            LogicalType::Scalar(ScalarType::Bool)
        } else {
            let [column, ..] = dependent.schema().fields() else {
                return Err(error("Scalar subquery requires a single column"));
            };
            column.data_type.clone().maybe()
        };
        let output = self.hidden_field(data_type)?;
        let expression = output.expression();
        input.attach(ExpressionAttachment::Apply { dependent, arguments, kind, output })?;
        Ok(expression)
    }

    fn materialize(&mut self, expression: Expr, input: &mut ExpressionInput<'_>) -> Result<Field> {
        let field = self.hidden_field(expression.data_type())?;
        input.attach(ExpressionAttachment::Materialize(NamedExpr { field: field.clone(), expr: expression }))?;
        Ok(field)
    }

    pub(crate) fn in_list(&mut self, needle: Expr, values: &[ast::Expr], input: &mut ExpressionInput<'_>) -> Result<Expr> {
        if values.is_empty() {
            return Err(error("IN requires at least one candidate"));
        }
        for value in values {
            crate::expression::validate_in_list_item(value)?;
        }
        let constructors = values.iter().map(in_row).collect::<Result<Vec<_>>>()?;
        // A volatile needle has one value for the whole list.
        let scalar = values.len() <= 8 && constructors.iter().all(Option::is_none) && (values.len() == 1 || !needle.is_volatile());
        let point_list = !scalar
            && matches!(&needle, Expr::Column { id, .. } if input.relational_schema().ok()
                .and_then(|schema| schema.get(*id)).is_some_and(|field| field.name == "_id"))
            && values.iter().all(|value| matches!(value.kind, ast::ExprKind::Literal(_) | ast::ExprKind::Parameter { .. }));
        if scalar || point_list {
            let mut scalar = ExpressionInput::Scalar(input.scope());
            let mut matched = false;
            let values = values.iter().map(|value| {
                let demand = if matched { EffectDemand::NullOnly } else { EffectDemand::Scalar };
                let value = self.expr_with_demand(value, &mut scalar, &Replacements::new(), demand)?;
                if let (Expr::Literal(needle), Expr::Literal(candidate)) = (&needle, &value)
                    && needle.logical_type() == candidate.logical_type()
                    && let (Ok(needle), Ok(candidate)) = (OrderKey::from_value(needle, ZoneId::utc()),
                        OrderKey::from_value(candidate, ZoneId::utc()))
                {
                    matched |= needle.sql_eq(&candidate) == Some(true);
                }
                Ok(value)
            }).collect::<Result<Vec<_>>>()?;
            if point_list {
                return Ok(Expr::In { expr: Box::new(needle), values, negated: false });
            }
            return values
                .into_iter()
                .map(|value| crate::expression::comparison(BinaryOp::Eq, needle.clone(), value))
                .reduce(|left, right| Ok(Expr::binary(BinaryOp::Or, left?, right?)))
                .ok_or_else(|| error("IN requires at least one candidate"))?;
        }
        let constant = matches!(needle, Expr::Literal(_)).then(|| needle.clone());
        let needle = self.materialize(needle, input)?;
        self.state.columns.push_correlated(input.relational_schema()?.clone(), input.group_source().cloned());
        let unit = Arc::new(Relation::unit());
        let rows = values
            .iter()
            .zip(constructors)
            .map(|(value, constructor)| {
                let value = constructor.unwrap_or(value);
                let mut row = Arc::clone(&unit);
                let mut source = ExpressionInput::Relational(&mut row);
                let expr = self.projected_expr(value, &mut source, &Replacements::new())?;
                Ok((row, expr))
            })
            .collect::<Result<Vec<_>>>();
        let arguments = self.state.columns.take_captures("IN correlation scope is unavailable")?;
        let rows = rows?;
        if rows.iter().all(|(input, _)| Arc::ptr_eq(input, &unit)) {
            // A table of candidates computes each of them once and first, so one that fails would fail the list beside an
            // equal one. It also compares them as they stand. Where that is not the list written out, the list is written out.
            let needle = constant.unwrap_or_else(|| needle.expression());
            let written = rows.iter()
                .map(|(_, candidate)| crate::expression::comparison(BinaryOp::Eq, needle.clone(), candidate.clone()))
                .collect::<Result<Vec<_>>>()?;
            let as_table = rows.iter().zip(&written).all(|((_, candidate), written)|
                rtdb_plan::infallible(candidate) && !candidate.is_volatile() && *written == Expr::binary(BinaryOp::Eq, needle.clone(), candidate.clone()));
            if !as_table {
                let outer: BTreeMap<usize, Expr> = arguments.into_iter().collect();
                let equalities = written.into_iter().map(|mut equality| {
                    equality.rewrite(&mut |expression| if let Expr::Parameter { index, .. } = expression
                        && let Some(argument) = outer.get(index) { *expression = argument.clone(); });
                    equality
                }).collect();
                return Expr::any_of(equalities).ok_or_else(|| error("IN requires at least one candidate"));
            }
        }
        let candidate = self.hidden_field(LogicalType::join_all(
            &rows.iter().map(|(_, expr)| expr.data_type()).collect::<Vec<_>>(),
        ))?;
        let comparison = Expr::binary(BinaryOp::Eq, needle.expression(), candidate.expression());
        let schema = Schema::new(vec![candidate.clone()])?;
        let dependent = if rows.iter().all(|(input, _)| Arc::ptr_eq(input, &unit)) {
            let rows = rows.into_iter().map(|(_, expr)| vec![expr]).collect();
            Arc::new(Relation::new(schema, RelationNode::Values { rows })?)
        } else {
            // Construct each candidate in input order, including its owned effects.
            let mut rows = rows.into_iter();
            let project = |(input, expr): (Arc<Relation>, Expr)| {
                input.project(vec![NamedExpr { field: candidate.clone(), expr }]).map(Arc::new)
            };
            let first = project(rows.next().ok_or_else(|| error("IN requires at least one candidate"))?)?;
            rows.try_fold(first, |left, row| {
                let right = project(row)?;
                Relation::new(schema.clone(), RelationNode::Set { left, right, operator: SetOperator::Union, all: true })
                    .map(Arc::new)
            })?
        };
        let output = self.hidden_field(LogicalType::Scalar(ScalarType::Bool).maybe())?;
        let expression = output.expression();
        input.attach(ExpressionAttachment::Mark { dependent, arguments, comparison, output })?;
        Ok(expression)
    }

    pub(crate) fn quantified_subquery(
        &mut self,
        needle: &ast::Expr,
        query: &ast::Query,
        op: BinaryOp,
        negate: bool,
        input: &mut ExpressionInput<'_>,
        replacements: &Replacements,
    ) -> Result<Expr> {
        let needle = self.expr_bound(needle, input, replacements)?;
        let existing = match &needle {
            Expr::Column { id, .. } => input.relational_schema()?.get(*id).cloned(),
            _ => None,
        };
        let needle = match existing {
            Some(field) => field,
            None => self.materialize(needle, input)?,
        };
        let (dependent, mut arguments) = self.dependent(query, input)?;
        if arguments.is_empty() {
            let [candidate] = dependent.schema().fields() else {
                return Err(error(format!(
                    "Subquery arity error: expected a single column, got {}",
                    dependent.schema().len()
                )));
            };
            let comparison = crate::expression::compared(op, needle.expression(), candidate.expression())?;
            let output = self.hidden_field(LogicalType::Scalar(ScalarType::Bool).maybe())?;
            let result = output.expression();
            input.attach(ExpressionAttachment::Mark { dependent, arguments, comparison, output })?;
            return Ok(if negate { Expr::unary(UnaryOp::Not, result) } else { result });
        }
        let (needle, capture) = self.state.ids.parameter_capture(&needle)?;
        arguments.push(capture);
        self.quantified_result(needle, dependent, arguments, op, negate, input)
    }

    pub(crate) fn quantified_array(
        &mut self,
        needle: &ast::Expr,
        array: &ast::Expr,
        op: BinaryOp,
        all: bool,
        input: &mut ExpressionInput<'_>,
        replacements: &Replacements,
    ) -> Result<Expr> {
        let needle = self.expr_bound(needle, input, replacements)?;
        if !all
            && op == BinaryOp::Eq
            && matches!(array.kind, ast::ExprKind::Parameter { .. })
            && let Expr::Column { id, data_type } = &needle
            && matches!(data_type, LogicalType::Scalar(
                ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 | ScalarType::Utf8 | ScalarType::Keyword | ScalarType::Uuid
            ))
            && input
                .relational_schema()
                .ok()
                .and_then(|schema| schema.get(*id))
                .is_some_and(|field| field.name == "_id")
        {
            let args = vec![needle, self.expr_bound(array, input, replacements)?];
            return Expr::call(rtdb_plan::ScalarId::IdEqAny, args);
        }
        let needle = self.materialize(needle, input)?;
        let array = self.expr_bound(array, input, replacements)?;
        let array = self.materialize(array, input)?;
        let mut elements = Vec::new();
        for leg in array.data_type.legs() {
            match leg {
                LogicalType::List { element, .. } => elements.push(*element),
                LogicalType::Null | LogicalType::Nothing => {}
                _ => return Err(error("Quantified comparison requires an array or subquery")),
            }
        }
        let element = self.hidden_field(LogicalType::join_all(&elements).maybe())?;
        let (array, array_capture) = self.state.ids.parameter_capture(&array)?;
        let (needle, needle_capture) = self.state.ids.parameter_capture(&needle)?;
        let expr = Expr::Coalesce(vec![array, Expr::List(vec![Expr::Literal(Value::Null)])]);
        let dependent = Arc::new(Relation::new(
            Schema::new(vec![element.clone()])?,
            RelationNode::Unnest {
                input: Arc::new(Relation::unit()),
                expr,
                element,
                ordinality: None,
                outer: false,
            },
        )?);
        self.quantified_result(
            needle,
            dependent,
            vec![needle_capture, array_capture],
            if all { negated_operator(op)? } else { op },
            all,
            input,
        )
    }

    fn quantified_result(
        &mut self,
        needle: Expr,
        dependent: Arc<Relation>,
        arguments: Vec<(usize, Expr)>,
        op: BinaryOp,
        negate: bool,
        input: &mut ExpressionInput<'_>,
    ) -> Result<Expr> {
        let [candidate] = dependent.schema().fields() else {
            return Err(error(format!(
                "Subquery arity error: expected a single column, got {}",
                dependent.schema().len()
            )));
        };
        let comparison = crate::expression::compared(op, needle, candidate.expression())?;
        let comparison_field = self.hidden_field(comparison.data_type())?;
        let dependent = Arc::new(dependent.project(vec![NamedExpr { field: comparison_field.clone(), expr: comparison }])?);
        let true_count = self.hidden_field(LogicalType::Scalar(ScalarType::I64))?;
        let unknown_count = self.hidden_field(LogicalType::Scalar(ScalarType::I64))?;
        let (truth, unknown) = (true_count.expression(), unknown_count.expression());
        let count = |field, operation| AggregateExpr {
            field,
            function: AggregateFunction::CountStar,
            argument: None,
            distinct: false,
            filter: Some(Expr::unary(operation, comparison_field.expression())),
            order_by: Vec::new(),
        };
        let aggregates = vec![count(true_count, UnaryOp::IsTrue), count(unknown_count, UnaryOp::IsUnknown)];
        let schema = Schema::new(aggregates.iter().map(|aggregate| aggregate.field.clone()).collect())?;
        let dependent = Arc::new(Relation::new(
            schema,
            RelationNode::Aggregate { input: dependent, groups: Vec::new(), aggregates },
        )?);
        let field = self.hidden_field(LogicalType::Scalar(ScalarType::Bool).maybe())?;
        let expression = Expr::Case {
            branches: vec![
                (Expr::binary(BinaryOp::Gt, truth, Expr::Literal(Value::I64(0))), Expr::Literal(Value::Bool(true))),
                (Expr::binary(BinaryOp::Gt, unknown, Expr::Literal(Value::I64(0))), Expr::Literal(Value::Null)),
            ],
            otherwise: Box::new(Expr::Literal(Value::Bool(false))),
        };
        let dependent = Arc::new(dependent.project(vec![NamedExpr { field, expr: expression }])?);
        let result = self.apply_expression(input, dependent, arguments, ApplyKind::Scalar)?;
        Ok(if negate { Expr::unary(UnaryOp::Not, result) } else { result })
    }
}

fn in_row(value: &ast::Expr) -> Result<Option<&ast::Expr>> {
    let arity = |count| error(format!("Subquery arity error: expected a single column, got {count}"));
    match &value.kind {
        ast::ExprKind::Tuple(values) => match values.as_slice() {
            [value] => Ok(Some(value)),
            _ => Err(arity(values.len())),
        },
        ast::ExprKind::Call { name, distinct, args, units, order_by, within_group, filter, null_treatment, over } => {
            let names = crate::bind::identifiers(name);
            if !matches!(names.as_slice(), [name] if !name.quoted && name.normalized() == "row") {
                return Ok(None);
            }
            if over.is_some() || filter.is_some() || !within_group.is_empty() || null_treatment.is_some() {
                return Err(error("ROW constructor does not accept function modifiers"));
            }
            if distinct.is_some() || units.is_some() || !order_by.is_empty() {
                return Err(error("ROW constructor does not accept argument modifiers"));
            }
            let [argument] = args.as_slice() else {
                return Err(arity(args.len()));
            };
            match argument {
                ast::CallArg::Expr(expr) => Ok(Some(expr)),
                _ => Err(error("ROW constructor requires an expression")),
            }
        }
        _ => Ok(None),
    }
}

pub(crate) fn negated_operator(op: BinaryOp) -> Result<BinaryOp> {
    let relation = op.relation().ok_or_else(|| error("Quantified comparison requires a comparison operator"))?;
    Ok(rtdb_value::flat_truth::negated(relation).into())
}

fn existence_rows(relation: Arc<Relation>) -> Result<Arc<Relation>> {
    match relation.node() {
        RelationNode::Project { input, .. }
        | RelationNode::Rename { input, .. }
        | RelationNode::Sort { input, .. }
        | RelationNode::Mark { input, .. }
        | RelationNode::Join { left: input, kind: JoinKind::Single, condition: None, .. }
        | RelationNode::Apply {
            input,
            kind: ApplyKind::Scalar | ApplyKind::Exists | ApplyKind::Pull | ApplyKind::PullMany,
            ..
        } => existence_rows(Arc::clone(input)),
        RelationNode::Limit { input, offset, fetch } => {
            Ok(Arc::new(existence_rows(Arc::clone(input))?.limit(offset.clone(), fetch.clone())?))
        }
        RelationNode::Values { rows } => {
            Ok(Arc::new(Relation::new(Schema::default(), RelationNode::Values { rows: vec![Vec::new(); rows.len()] })?))
        }
        _ => Ok(relation),
    }
}
