//! Expression scope, attachment, window and aggregate-relation carriers shared across the SQL binder.

use std::sync::Arc;

use rtdb_plan::{
    AggregateExpr, ApplyKind, BinaryOp, ColumnId, Expr, Field, Identifier, JoinKind, NamedExpr, Relation,
    RelationNode, Schema, SortExpr, WindowExpr,
};
use rtdb_value::error::{Anomaly, Result};

use crate::column_bindings::ColumnBindings;
use crate::errors::error;
use crate::plan_ids::PlanIds;
use crate::sql_step;

pub(crate) struct BoundWindow {
    keys: Vec<NamedExpr>,
    partition_by: Vec<ColumnId>,
    order_by: Vec<SortExpr>,
    expressions: Vec<WindowExpr>,
}

impl BoundWindow {
    pub(crate) fn new(
        keys: Vec<NamedExpr>,
        partition_by: Vec<ColumnId>,
        order_by: Vec<SortExpr>,
        expressions: Vec<WindowExpr>,
    ) -> Self {
        Self { keys, partition_by, order_by, expressions }
    }

    pub(crate) fn try_append(&mut self, next: Self) -> std::result::Result<(), Self> {
        let same_partition = self.partition_by == next.partition_by;
        let same_order_len = self.order_by.len() == next.order_by.len();
        let all_orders_match = self.order_by.iter().zip(&next.order_by).all(|(left, right)| {
            sql_step::same_sort_flags(left.descending, left.nulls_first, right.descending, right.nulls_first)
        });
        let all_keys_match = self.keys.iter().zip(&next.keys).all(|(left, right)| left.expr == right.expr);
        if sql_step::window_append_compatible(same_partition, same_order_len, all_orders_match, all_keys_match) {
            self.expressions.extend(next.expressions);
            Ok(())
        } else {
            Err(next)
        }
    }

    pub(crate) fn output_schema(&self) -> Result<Schema> {
        Schema::new(
            self.keys
                .iter()
                .map(|key| key.field.clone())
                .chain(self.expressions.iter().map(|expression| expression.field.clone()))
                .collect(),
        )
    }

    pub(crate) fn bind(self, input: Arc<Relation>) -> Result<Arc<Relation>> {
        let input = if self.keys.is_empty() {
            input
        } else {
            Arc::new(input.extend(self.keys)?)
        };
        let output = Schema::new(self.expressions.iter().map(|expression| expression.field.clone()).collect())?;
        let schema = input.schema().concat(&output)?;
        Ok(Arc::new(Relation::new(
            schema,
            RelationNode::Window {
                input,
                partition_by: self.partition_by,
                order_by: self.order_by,
                expressions: self.expressions,
            },
        )?))
    }
}

pub(crate) enum Nesting { One, Many }

pub(crate) enum SubqueryValue {
    Scalar,
    Exists,
    Array,
    Nest(Nesting),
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

pub(crate) enum DependentOperation {
    SingleJoin,
    Apply { arguments: Vec<(usize, Expr)>, kind: ApplyKind },
    Mark { arguments: Vec<(usize, Expr)>, comparison: Expr },
}

impl DependentOperation {
    fn bind_dependent(self, input: Arc<Relation>, dependent: Arc<Relation>, output: Field) -> Result<Relation> {
        match self {
            Self::SingleJoin => single_join(input, dependent, output),
            Self::Apply { arguments, kind } => {
                let schema = appended_schema(&input, &output)?;
                Relation::new(schema, RelationNode::Apply { input, dependent, arguments, kind, output: Some(output) })
            }
            Self::Mark { arguments, comparison } => {
                let schema = appended_schema(&input, &output)?;
                Relation::new(schema, RelationNode::Mark { input, dependent, arguments, condition: None, comparison, output })
            }
        }
    }
}

pub(crate) enum ColumnOperation {
    Dependent { dependent: Arc<Relation>, operation: DependentOperation },
    Materialize(Expr),
    Effect { dispatch: rtdb_plan::EffectDispatch, args: Vec<Expr> },
}

impl ColumnOperation {
    fn bind_column(self, input: Arc<Relation>, output: Field) -> Result<Relation> {
        match self {
            Self::Dependent { dependent, operation } => operation.bind_dependent(input, dependent, output),
            Self::Materialize(expr) => materialized(input, NamedExpr { field: output, expr }),
            Self::Effect { dispatch, args } => input.effect(dispatch, args, output),
        }
    }
}

pub(crate) enum ExpressionAttachment {
    Column { operation: ColumnOperation, output: Field },
    Filter(Expr),
    Window(BoundWindow),
}

impl ExpressionAttachment {
    fn output_schema(&self) -> Result<Schema> {
        match self {
            Self::Column { output, .. } => Schema::new(vec![output.clone()]),
            Self::Filter(_) => Ok(Schema::default()),
            Self::Window(window) => window.output_schema(),
        }
    }

    fn bind(self, input: Arc<Relation>) -> Result<Arc<Relation>> {
        match self {
            Self::Column { operation, output } => operation.bind_column(input, output).map(Arc::new),
            Self::Filter(predicate) => input.filter(predicate).map(Arc::new),
            Self::Window(window) => window.bind(input),
        }
    }
}

/// The columns of the input with one more behind them.
fn appended_schema(input: &Relation, output: &Field) -> Result<Schema> {
    input.schema().concat(&Schema::new(vec![output.clone()])?)
}

/// The input beside the one row of a dependent query that reads nothing of it.
fn single_join(input: Arc<Relation>, dependent: Arc<Relation>, output: Field) -> Result<Relation> {
    let schema = appended_schema(&input, &output)?;
    let [source] = dependent.schema().fields() else {
        return Err(error("Scalar subquery requires a single column"));
    };
    let field = Field { data_type: source.data_type.clone(), ..output };
    let expr = source.expression();
    let right = Arc::new(dependent.project(vec![NamedExpr { field, expr }])?);
    Relation::new(schema, RelationNode::Join { left: input, right, kind: JoinKind::Single, condition: None })
}

/// The input with the value of one expression computed behind its columns.
fn materialized(input: Arc<Relation>, expression: NamedExpr) -> Result<Relation> {
    let mut expressions = input
        .schema()
        .fields()
        .iter()
        .map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
        .collect::<Vec<_>>();
    expressions.push(expression);
    input.project(expressions)
}

pub(crate) fn aggregate_relation(
    input: Arc<Relation>,
    groups: Vec<NamedExpr>,
    aggregates: Vec<AggregateExpr>,
) -> Result<Arc<Relation>> {
    let schema = Schema::new(
        groups
            .iter()
            .map(|group| group.field.clone())
            .chain(aggregates.iter().map(|aggregate| aggregate.field.clone()))
            .collect(),
    )?;
    Ok(Arc::new(Relation::new(schema, RelationNode::Aggregate { input, groups, aggregates })?))
}

pub(crate) fn negated_operator(op: BinaryOp) -> Result<BinaryOp> {
    let relation = op.relation().ok_or_else(|| error("Quantified comparison requires a comparison operator"))?;
    Ok(rtdb_storage_encoding::flat_truth::negated(relation).into())
}
