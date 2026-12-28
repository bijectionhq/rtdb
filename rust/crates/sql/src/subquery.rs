use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{
    AggregateExpr, AggregateFunction, ApplyKind, BinaryOp, Expr, Field, Identifier, JoinKind, NamedExpr, Relation,
    RelationNode, Schema, SetOperator, UnaryOp,
};
use rtdb_sql_syntax::ast;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    order::OrderKey,
    value::Value,
    zone::ZoneId,
}};

use crate::bind::{aggregate_relation, error};
use crate::column_bindings::{ColumnBindings, HiddenColumn};
use crate::expression::{ExpressionBinder, Replacements, expression_step::EffectDemand};
use crate::plan_ids::PlanIds;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod subquery_step;
use subquery_step::{self as step, Clauses, Leg, Listed, Lookup, Modified};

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
            Self::Apply { dependent, arguments, kind, output } => applied(input, dependent, arguments, kind, output)?,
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

/// The input beside the answer of a dependent query: joined to it once, or applied to it for each row.
fn applied(
    input: Arc<Relation>, dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>, kind: ApplyKind, output: Field,
) -> Result<Relation> {
    let schema = input.schema().concat(&Schema::new(vec![output.clone()])?)?;
    let node = if step::joins_once(kind == ApplyKind::Scalar, arguments.len()) {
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
    Relation::new(schema, node)
}

fn arity(count: usize) -> Anomaly {
    error(format!("Subquery arity error: expected a single column, got {count}"))
}

fn single_column(relation: &Relation) -> Result<&Field> {
    let fields = relation.schema().fields();
    fields.first().filter(|_| step::is_single(fields.len())).ok_or_else(|| arity(fields.len()))
}

fn check_candidates(values: &[ast::Expr]) -> Result<()> {
    if values.is_empty() {
        return Err(error("IN requires at least one candidate"));
    }
    for value in values {
        crate::expression::validate_in_list_item(value)?;
    }
    Ok(())
}

/// Whether an expression is the `_id` column of the input.
fn is_key(needle: &Expr, input: &ExpressionInput<'_>) -> bool {
    let Expr::Column { id, .. } = needle else { return false };
    input.relational_schema().is_ok_and(|schema| schema.get(*id).is_some_and(|field| field.name == "_id"))
}

/// Whether an expression is a column of a type that a key index holds.
fn is_indexed(needle: &Expr) -> bool {
    matches!(needle, Expr::Column { data_type: LogicalType::Scalar(
        ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 | ScalarType::Utf8 | ScalarType::Keyword | ScalarType::Uuid
    ), .. })
}

/// Whether two literals of one type are equal, where that is known before the statement runs.
fn known_equal(needle: &Expr, candidate: &Expr) -> Option<bool> {
    let (Expr::Literal(needle), Expr::Literal(candidate)) = (needle, candidate) else { return None };
    if needle.logical_type() != candidate.logical_type() { return None; }
    let needle = OrderKey::from_value(needle, ZoneId::utc()).ok()?;
    let candidate = OrderKey::from_value(candidate, ZoneId::utc()).ok()?;
    needle.sql_eq(&candidate)
}

/// The OR of the equalities of a list, each candidate reading the outer row itself.
fn written_out(compared: Vec<(Expr, Expr)>, arguments: Vec<(usize, Expr)>) -> Result<Expr> {
    let outer: BTreeMap<usize, Expr> = arguments.into_iter().collect();
    let equalities = compared.into_iter().map(|(needle, mut candidate)| {
        candidate.rewrite(&mut |expression| if let Expr::Parameter { index, .. } = expression
            && let Some(argument) = outer.get(index) { *expression = argument.clone(); });
        Expr::binary(BinaryOp::Eq, needle, candidate)
    }).collect();
    Expr::any_of(equalities).ok_or_else(|| error("IN requires at least one candidate"))
}

/// The table of the candidates of a list. `plain` says that each of them stands on the unit relation.
fn candidate_table(candidate: &Field, rows: Vec<(Arc<Relation>, Expr)>, plain: bool) -> Result<Arc<Relation>> {
    let schema = Schema::new(vec![candidate.clone()])?;
    if plain {
        let rows = rows.into_iter().map(|(_, expr)| vec![expr]).collect();
        return Relation::new(schema, RelationNode::Values { rows }).map(Arc::new);
    }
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
    })
}

/// The type of the elements of an array.
fn element_type(array: &Expr) -> Result<LogicalType> {
    let mut elements = Vec::new();
    for leg in array.data_type().legs() {
        let null = matches!(leg, LogicalType::Null | LogicalType::Nothing);
        let element = if let LogicalType::List { element, .. } = leg { Some(*element) } else { None };
        match step::leg_of(element.is_some(), null) {
            Leg::Element => elements.extend(element),
            Leg::Nothing => {}
            Leg::Refused => return Err(error("Quantified comparison requires an array or subquery")),
        }
    }
    Ok(LogicalType::join_all(&elements).maybe())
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
        match value {
            SubqueryValue::Exists => self.apply_expression(input, existence_rows(dependent)?, arguments, ApplyKind::Exists),
            SubqueryValue::NestOne => self.nested(input, dependent, arguments, ApplyKind::Pull),
            SubqueryValue::NestMany => self.nested(input, dependent, arguments, ApplyKind::PullMany),
            SubqueryValue::Array => {
                let dependent = self.collected(dependent)?;
                self.apply_expression(input, dependent, arguments, ApplyKind::Scalar)
            }
            SubqueryValue::Scalar => {
                single_column(&dependent)?;
                self.apply_expression(input, dependent, arguments, ApplyKind::Scalar)
            }
        }
    }

    /// The rows of a dependent query as documents: one of them, or a list of all.
    fn nested(
        &mut self, input: &mut ExpressionInput<'_>, dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>, kind: ApplyKind,
    ) -> Result<Expr> {
        let document = LogicalType::Struct(
            dependent
                .schema()
                .fields()
                .iter()
                .map(|field| (field.name.clone(), field.data_type.clone()))
                .collect(),
        );
        let data_type = if kind == ApplyKind::PullMany { LogicalType::list(document) } else { document };
        let output = self.hidden_field(data_type.maybe())?;
        let expression = output.expression();
        input.attach(ExpressionAttachment::Apply { dependent, arguments, kind, output })?;
        Ok(expression)
    }

    /// The one column of a relation as an array of its rows.
    fn collected(&mut self, dependent: Arc<Relation>) -> Result<Arc<Relation>> {
        let field = single_column(&dependent)?;
        let aggregate = AggregateExpr {
            field: self.hidden_field(LogicalType::list(field.data_type.clone()))?,
            function: AggregateFunction::VecAgg,
            argument: Some(field.expression()),
            distinct: false,
            filter: None,
            order_by: Vec::new(),
        };
        aggregate_relation(dependent, Vec::new(), vec![aggregate])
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
        check_candidates(values)?;
        let constructors = values.iter().map(in_row).collect::<Result<Vec<_>>>()?;
        let constant = values.iter().all(|value| matches!(value.kind, ast::ExprKind::Literal(_) | ast::ExprKind::Parameter { .. }));
        let listed = step::listed(values.len(), constructors.iter().any(Option::is_some), is_key(&needle, input), constant);
        if listed == Listed::Table { return self.in_table(needle, values, constructors, input); }
        let values = self.scalar_candidates(&needle, values, input)?;
        // A volatile needle has one value for the whole list, and an OR would draw it for each candidate.
        if step::stands_once(listed == Listed::Points, values.len(), needle.is_volatile()) {
            let values = values.into_iter().map(|value| crate::expression::comparison_operands(needle.clone(), value).1).collect();
            return Ok(Expr::In { expr: Box::new(needle), values, negated: false });
        }
        values
            .into_iter()
            .map(|value| crate::expression::comparison(BinaryOp::Eq, needle.clone(), value))
            .reduce(|left, right| Ok(Expr::binary(BinaryOp::Or, left?, right?)))
            .ok_or_else(|| error("IN requires at least one candidate"))?
    }

    /// The candidates of a list without subqueries. Those behind one that is known to match run no effect.
    fn scalar_candidates(&mut self, needle: &Expr, values: &[ast::Expr], input: &ExpressionInput<'_>) -> Result<Vec<Expr>> {
        let mut scalar = ExpressionInput::Scalar(input.scope());
        let mut matched = false;
        values.iter().map(|value| {
            let demand = if matched { EffectDemand::NullOnly } else { EffectDemand::Scalar };
            let value = self.expr_with_demand(value, &mut scalar, &Replacements::new(), demand)?;
            matched = step::matched_by(matched, known_equal(needle, &value));
            Ok(value)
        }).collect()
    }

    /// Each candidate with the relation that it stands on, and what they read of the outer row.
    #[allow(clippy::type_complexity, reason = "The two lists are taken apart where they are made.")]
    fn in_rows(
        &mut self, values: &[ast::Expr], constructors: Vec<Option<&ast::Expr>>, unit: &Arc<Relation>, input: &ExpressionInput<'_>,
    ) -> Result<(Vec<(Arc<Relation>, Expr)>, Vec<(usize, Expr)>)> {
        self.state.columns.push_correlated(input.relational_schema()?.clone(), input.group_source().cloned());
        let rows = values
            .iter()
            .zip(constructors)
            .map(|(value, constructor)| {
                let value = constructor.unwrap_or(value);
                let mut row = Arc::clone(unit);
                let mut source = ExpressionInput::Relational(&mut row);
                let expr = self.projected_expr(value, &mut source, &Replacements::new())?;
                Ok((row, expr))
            })
            .collect::<Result<Vec<_>>>();
        let arguments = self.state.columns.take_captures("IN correlation scope is unavailable")?;
        Ok((rows?, arguments))
    }

    /// The needle marked against a table of the candidates, which computes each of them once.
    fn in_table(
        &mut self, needle: Expr, values: &[ast::Expr], constructors: Vec<Option<&ast::Expr>>, input: &mut ExpressionInput<'_>,
    ) -> Result<Expr> {
        let constant = matches!(needle, Expr::Literal(_)).then(|| needle.clone());
        let needle = self.materialize(needle, input)?;
        let unit = Arc::new(Relation::unit());
        let (rows, arguments) = self.in_rows(values, constructors, &unit, input)?;
        let written = match constant { Some(constant) => constant, None => needle.expression() };
        let plain = rows.iter().all(|(input, _)| Arc::ptr_eq(input, &unit));
        let (inputs, compared): (Vec<_>, Vec<_>) = rows.into_iter()
            .map(|(input, candidate)| (input, crate::expression::comparison_operands(written.clone(), candidate))).unzip();
        // The table compares every candidate with one needle. A list for which that is not the OR of its equalities is
        // written out: a candidate is volatile, or the needle is a text beside a date.
        let differs = compared.iter().any(|(needle, candidate)| candidate.is_volatile() || *needle != written);
        if step::writes_out(plain, differs) { return written_out(compared, arguments); }
        let rows = inputs.into_iter().zip(compared.into_iter().map(|(_, candidate)| candidate)).collect();
        self.marked(&needle, rows, arguments, plain, input)
    }

    /// The needle marked against the candidates in `rows`.
    fn marked(
        &mut self, needle: &Field, rows: Vec<(Arc<Relation>, Expr)>, arguments: Vec<(usize, Expr)>, plain: bool,
        input: &mut ExpressionInput<'_>,
    ) -> Result<Expr> {
        let candidate = self.hidden_field(LogicalType::join_all(
            &rows.iter().map(|(_, expr)| expr.data_type()).collect::<Vec<_>>(),
        ))?;
        let comparison = Expr::binary(BinaryOp::Eq, needle.expression(), candidate.expression());
        let dependent = candidate_table(&candidate, rows, plain)?;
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
        let (dependent, arguments) = self.dependent(query, input)?;
        self.quantified(needle.expression(), dependent, arguments, op, negate, input)
    }

    pub(crate) fn quantified_array(
        &mut self,
        needle: &ast::Expr,
        array: &ast::Expr,
        (comparison, all): (BinaryOp, bool),
        input: &mut ExpressionInput<'_>,
        replacements: &Replacements,
    ) -> Result<Expr> {
        let needle = self.expr_bound(needle, input, replacements)?;
        let lookup = Lookup {
            all, equality: comparison == BinaryOp::Eq, parameter: matches!(array.kind, ast::ExprKind::Parameter { .. }),
            key: is_key(&needle, input), indexed: is_indexed(&needle),
        };
        if step::looks_up(lookup) {
            let args = vec![needle, self.expr_bound(array, input, replacements)?];
            return Expr::call(rtdb_plan::ScalarId::IdEqAny, args);
        }
        let needle = self.materialize(needle, input)?;
        let array = self.expr_bound(array, input, replacements)?;
        let (array, arguments) = self.unnested_array(array, input)?;
        let element = self.hidden_field(element_type(&array)?)?;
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
        self.quantified(needle.expression(), dependent, arguments, comparison, all, input)
    }

    /// An array that is the same for every row is unnested once. Another one is unnested for each row, as an argument.
    fn unnested_array(&mut self, array: Expr, input: &mut ExpressionInput<'_>) -> Result<(Expr, Vec<(usize, Expr)>)> {
        let mut varies = array.is_volatile();
        array.visit(&mut |expression| varies |= matches!(expression, Expr::Column { .. } | Expr::Correlated { .. } | Expr::RowCopy(_)));
        if !varies { return Ok((array, Vec::new())); }
        let array = self.materialize(array, input)?;
        let (array, capture) = self.state.ids.parameter_capture(&array)?;
        Ok((array, vec![capture]))
    }

    /// `needle op ANY (dependent)` as the mark of its comparisons, and NOT of it where `negate`. The mark takes them one by
    /// one, so a comparison that is true wins over one that fails.
    fn quantified(
        &mut self,
        needle: Expr,
        dependent: Arc<Relation>,
        arguments: Vec<(usize, Expr)>,
        op: BinaryOp,
        negate: bool,
        input: &mut ExpressionInput<'_>,
    ) -> Result<Expr> {
        let candidate = single_column(&dependent)?;
        let comparison = crate::expression::compared(op, needle, candidate.expression())?;
        let output = self.hidden_field(LogicalType::Scalar(ScalarType::Bool).maybe())?;
        let result = output.expression();
        input.attach(ExpressionAttachment::Mark { dependent, arguments, comparison, output })?;
        Ok(if negate { Expr::unary(UnaryOp::Not, result) } else { result })
    }
}

/// The expression in a ROW constructor of one element, or `None` where the candidate is no constructor.
fn in_row(value: &ast::Expr) -> Result<Option<&ast::Expr>> {
    match &value.kind {
        ast::ExprKind::Tuple(values) => {
            values.first().filter(|_| step::is_single(values.len())).map(Some).ok_or_else(|| arity(values.len()))
        }
        ast::ExprKind::Call { name, distinct, args, units, order_by, within_group, filter, null_treatment, over } => {
            if !names_row(name) { return Ok(None); }
            row_argument(args, Clauses {
                over: over.is_some(), filter: filter.is_some(), within_group: !within_group.is_empty(),
                null_treatment: null_treatment.is_some(), distinct: distinct.is_some(), units: units.is_some(),
                order_by: !order_by.is_empty(),
            }).map(Some)
        }
        _ => Ok(None),
    }
}

pub(crate) fn names_row(name: &ast::ObjectName) -> bool {
    let names = crate::bind::identifiers(name);
    names.first().is_some_and(|name| step::constructs_row(names.len(), name.quoted, name.normalized() == "row"))
}

fn row_argument(args: &[ast::CallArg], clauses: Clauses) -> Result<&ast::Expr> {
    match step::modified(clauses) {
        Modified::Function => return Err(error("ROW constructor does not accept function modifiers")),
        Modified::Argument => return Err(error("ROW constructor does not accept argument modifiers")),
        Modified::Nothing => {}
    }
    match args.first().filter(|_| step::is_single(args.len())) {
        Some(ast::CallArg::Expr(expr)) => Ok(expr),
        Some(_) => Err(error("ROW constructor requires an expression")),
        None => Err(arity(args.len())),
    }
}

pub(crate) fn negated_operator(op: BinaryOp) -> Result<BinaryOp> {
    let relation = op.relation().ok_or_else(|| error("Quantified comparison requires a comparison operator"))?;
    Ok(rtdb_storage_encoding::flat_truth::negated(relation).into())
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
