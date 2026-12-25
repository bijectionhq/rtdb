use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_plan::*;
use rtdb_sql_syntax::ast;
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    value::Value,
};

use crate::column_bindings::HiddenColumn;
use crate::expression::{BindQuery, ExpressionBinder, ExpressionState, ReplacementKey, Replacements, aggregate_type, expr_key};
use crate::plan_ids::TreeMeasure;
use crate::planning_diagnostic::PlanningDiagnostic;
use crate::subquery::{DeferredExpressionInput, ExpressionAttachment, ExpressionInput, ExpressionScope};

use super::{
    BindInput, aggregate_relation, error, grammar_records, grammar_rejected, identifier, identifiers, ordinal,
    unsupported,
};

#[derive(Clone, Debug, Default)]
pub(super) struct TemporalDefaults {
    pub(super) valid: Option<ast::TemporalSpec>,
    pub(super) system: Option<ast::TemporalSpec>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TablePurpose {
    Query,
    Mutation,
    Erase,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ListTableKind {
    Series,
    Unnest,
}

#[derive(Clone, Copy)]
enum RankedTable {
    Search,
    Nearest,
    Hybrid,
}

const HYBRID_RANK_CONSTANT: f64 = 60.0;

impl RankedTable {
    fn from_name(name: &ast::ObjectName) -> Option<Self> {
        let [ident] = name.parts.as_slice() else {
            return None;
        };
        if ident.quoted {
            return None;
        }
        match ident.value.to_ascii_lowercase().as_str() {
            "rtdb_search" => Some(Self::Search),
            "rtdb_nearest" => Some(Self::Nearest),
            "rtdb_hybrid" => Some(Self::Hybrid),
            _ => None,
        }
    }
}

/// Whether a table function of this name ranks the stored rows of a table. Every other one computes its rows from its
/// arguments.
pub(crate) fn ranks_stored_rows(name: &ast::ObjectName) -> bool {
    RankedTable::from_name(name).is_some()
}

#[derive(Clone)]
enum Cte {
    /// Every reader gets the definition itself, and what it holds.
    Inline(Arc<Relation>, TreeMeasure),
    Materialized(Arc<MaterializedBinding>),
}

struct SelectProjection<'a> {
    items: &'a [ast::SelectItem],
    group_by: &'a [ast::Expr],
    having: Option<&'a ast::Expr>,
    named_windows: &'a [ast::NamedWindow],
    distinct: bool,
}

pub(super) struct QueryBindings<'a> {
    input: BindInput<'a>,
    temporal_defaults: TemporalDefaults,
    ctes: BTreeMap<String, Cte>,
    /// The materialized definitions that something bound so far reads.
    referenced: BTreeSet<String>,
}

impl<'a> QueryBindings<'a> {
    pub(super) fn new(input: BindInput<'a>) -> Self {
        Self { input, temporal_defaults: TemporalDefaults::default(), ctes: BTreeMap::new(), referenced: BTreeSet::new() }
    }

    pub(super) fn set_temporal_defaults(&mut self, defaults: TemporalDefaults) {
        self.temporal_defaults = defaults;
    }
}

impl<'input> BindQuery<'input> for QueryBindings<'input> {
    fn bind_query(&mut self, expressions: &mut ExpressionState<'input>, query: &ast::Query) -> Result<Arc<Relation>> {
        QueryBinder::new(self, expressions).query(query)
    }
}

pub(super) struct QueryBinder<'bind, 'input> {
    queries: &'bind mut QueryBindings<'input>,
    expressions: &'bind mut ExpressionState<'input>,
}

impl<'bind, 'input> QueryBinder<'bind, 'input> {
    pub(super) fn new(queries: &'bind mut QueryBindings<'input>, expressions: &'bind mut ExpressionState<'input>) -> Self {
        Self { queries, expressions }
    }

    fn expression_binder(&mut self) -> ExpressionBinder<'_, 'input> {
        ExpressionBinder::new(self.expressions, self.queries)
    }

    fn from_scope<T>(
        &mut self,
        schema: Schema,
        bind: impl FnOnce(&mut Self, usize) -> Result<T>,
    ) -> Result<(T, Vec<(usize, Expr)>)> {
        let start = self.expressions.columns.outer_depth();
        self.expressions.columns.push_lateral(schema);
        let result = bind(self, start);
        let arguments = self.expressions.columns.take_captures("FROM correlation scope is unavailable")?;
        Ok((result?, arguments))
    }

    fn lateral_scope<T>(&mut self, start: usize, bind: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if start == self.expressions.columns.outer_depth() {
            return bind(self);
        }
        self.with_visible_outer_scopes(start, bind)
    }

    fn with_projection_scope<T>(&mut self, bind: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.with_visible_outer_scopes(self.expressions.columns.outer_depth(), bind)
    }

    fn with_visible_outer_scopes<T>(&mut self, start: usize, bind: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let previous = self.expressions.columns.show_outer_from(start);
        let result = bind(self);
        self.expressions.columns.restore_outer_visibility(previous);
        result
    }

    fn with_inferred_group_scope<T>(
        &mut self,
        source: &Schema,
        bind: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<(T, BTreeSet<ColumnId>)> {
        self.expressions.columns.push_inferred_group(source);
        let result = bind(self);
        let demand = self.expressions.columns.take_inferred_group_demand()?;
        Ok((result?, demand))
    }

    fn row_count(&mut self, expression: &ast::Expr) -> Result<Expr> {
        let valid = matches!(
            &expression.kind,
            ast::ExprKind::Parameter { .. }
                | ast::ExprKind::Literal(ast::Literal::Number(_))
        ) && match &expression.kind {
            ast::ExprKind::Literal(ast::Literal::Number(text)) => {
                !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
            }
            _ => true,
        };
        if !valid {
            return Err(error("LIMIT and OFFSET require an unsigned integer or parameter"));
        }
        self.expression_binder().expr(expression, &Schema::default(), &BTreeMap::new())
    }

    pub(super) fn inline_xtql(&mut self, xtql: &ast::EmbeddedXtql) -> Result<Arc<Relation>> {
        let inline = self
            .queries
            .input
            .inline_xtql
            .iter()
            .find(|inline| inline.span == xtql.span)
            .ok_or_else(|| error("Inline XTQL query was not resolved"))?;
        let arguments = inline
            .parameters
            .iter()
            .map(|index| {
                (
                    *index,
                    self.queries
                        .input
                        .options
                        .parameter_types
                        .get(index)
                        .cloned()
                        .unwrap_or(LogicalType::Nothing),
                )
            })
            .collect::<Vec<_>>();
        self.expressions
            .ids
            .compile_inline(
                self.queries.input.memory,
                &inline.query,
                self.queries.input.catalog,
                &arguments,
                &self.queries.input.options.default_timezone,
            )
            .map_err(|err| inline.error(err))
    }

    /// The rows of `records`, and for each row the fields that its record names.
    pub(super) fn record_values(
        &mut self, records: &[ast::Expr], columns: Vec<String>,
    ) -> Result<(Arc<Relation>, Vec<RecordFields>)> {
        let records = self.bind_records(records)?;
        let fields = records.iter().map(record_fields).collect::<Result<_>>()?;
        Ok((self.records(records, columns)?, fields))
    }

    fn bind_records(&mut self, records: &[ast::Expr]) -> Result<Vec<Expr>> {
        grammar_records(records)?;
        records
            .iter()
            .map(|expr| self.expression_binder().expr(expr, &Schema::default(), &BTreeMap::new()))
            .collect()
    }

    fn records_query(&mut self, records: &[ast::Expr]) -> Result<Arc<Relation>> {
        let records = self.bind_records(records)?;
        if records
            .iter()
            .any(|record| matches!(record, Expr::Parameter { data_type, .. } if data_type.legs().is_empty()))
        {
            return Err(Anomaly::from_code(crate::errors::RECORDS_PARAM_OUTSIDE_DML, "RECORDS ? not supported outside of DML"));
        }
        self.records(records, Vec::new())
    }

    fn records(&mut self, mut expressions: Vec<Expr>, mut order: Vec<String>) -> Result<Arc<Relation>> {
        let explicit = !order.is_empty();
        let mut types: BTreeMap<_, _> = order.iter().cloned().map(|name| (name, LogicalType::Nothing)).collect();
        if explicit {
            for expression in &mut expressions {
                if let Expr::Struct(entries) = expression {
                    entries.retain(|(name, _)| types.contains_key(name));
                }
            }
        }
        let mut register = |name: String, ty: LogicalType| match types.entry(name) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let joined = entry.get().join(&ty);
                entry.insert(joined);
            }
            std::collections::btree_map::Entry::Vacant(entry) if !explicit => {
                order.push(entry.key().clone());
                entry.insert(ty);
            }
            std::collections::btree_map::Entry::Vacant(_) => (),
        };
        for expression in &expressions {
            if let Expr::Struct(fields) = expression {
                for (name, value) in fields {
                    register(name.clone(), value.data_type());
                }
                continue;
            }
            for leg in expression.data_type().legs() {
                let LogicalType::Struct(fields) = leg else {
                    return Err(error("RECORDS requires document values"));
                };
                for (name, ty) in fields {
                    register(name, ty);
                }
            }
        }
        let fields = order
            .into_iter()
            .map(|name| {
                let ty = types.remove(&name).ok_or_else(|| error("A RECORDS column has no type"))?;
                self.expressions.ids.field(name, None, ty.maybe())
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = expressions
            .into_iter()
            .map(|expr| {
                fields
                    .iter()
                    .map(|field| Expr::Field {
                        expr: Box::new(expr.clone()),
                        name: field.name.clone(),
                        data_type: field.data_type.clone(),
                    })
                    .collect()
            })
            .collect();
        Ok(Arc::new(Relation::new(Schema::new(fields)?, RelationNode::Values { rows })?))
    }

    pub(super) fn query(&mut self, query: &ast::Query) -> Result<Arc<Relation>> { Ok(self.measured_query(query)?.0) }

    /// The relation of `query`, and what it holds. It stands beside the relation being bound.
    fn measured_query(&mut self, query: &ast::Query) -> Result<(Arc<Relation>, TreeMeasure)> {
        let before = self.expressions.ids.columns_so_far();
        let enclosing = self.expressions.ids.open_tree();
        let bound = self.query_tree(query);
        let levels = self.expressions.ids.open_tree();
        self.expressions.ids.close_tree(levels.max(enclosing));
        Ok((bound?, TreeMeasure { levels, columns: self.expressions.ids.columns_so_far() - before }))
    }

    fn query_tree(&mut self, query: &ast::Query) -> Result<Arc<Relation>> {
        let old_ctes = self.queries.ctes.clone();
        let mut bindings = Vec::new();
        if let Some(with) = &query.with {
            if with.recursive {
                return Err(Anomaly::from_code(crate::errors::RECURSIVE_CTES, "Recursive CTEs are not supported yet"));
            }
            for cte in &with.ctes {
                if !cte.columns.is_empty() {
                    return Err(unsupported("Column aliases are not supported yet"));
                }
                if cte.materialized == Some(false) {
                    return Err(grammar_rejected("AS NOT MATERIALIZED"));
                }
                let (input, measure) = self.measured_query(&cte.query)?;
                let name = identifier(&cte.alias).normalized();
                let symbol = self.expressions.ids.symbol(&name)?;
                // A definition that draws a value draws it once, however often it is read.
                let asked = cte.materialized == Some(true);
                let cte = if asked || input.is_volatile() {
                    let binding = Arc::new(MaterializedBinding { name: symbol, relation: input });
                    bindings.push((asked, Arc::clone(&binding)));
                    Cte::Materialized(binding)
                } else {
                    Cte::Inline(input, measure)
                };
                self.queries.ctes.insert(name, cte);
            }
        }
        let order_by_opt = (!query.order_by.is_empty()).then_some(query.order_by.as_slice());
        let integrated_order = matches!(query.body, ast::QueryBody::Select(_) | ast::QueryBody::FromPipeline(_));
        let mut input = match &query.body {
            ast::QueryBody::Select(select) => self.select(select, order_by_opt)?,
            ast::QueryBody::FromPipeline(pipeline) => self.from_pipeline(pipeline, order_by_opt)?,
            body => self.set_expr(body)?,
        };
        // The order and the limits, and a level for each definition that is read once.
        self.expressions.ids.levels(2 + bindings.len())?;
        if let Some(expressions) = order_by_opt.filter(|_| !integrated_order) {
            let fields = input.schema().fields().to_vec();
            let order = expressions
                .iter()
                .map(|order| {
                    if let Some(index) = ordinal(&order.expr)? {
                        let expr = fields
                            .get(index)
                            .ok_or_else(|| error("ORDER BY position is out of range"))?
                            .expression();
                        let descending = order.descending.unwrap_or(false);
                        Ok(SortExpr { expr, descending, nulls_first: order.nulls_first.unwrap_or(descending) })
                    } else {
                        self.expression_binder().relational_sort_expr(order, &mut input, &BTreeMap::new())
                    }
                })
                .collect::<Result<_>>()?;
            input = Arc::new(input.sort(order)?);
            if input.schema().len() != fields.len() {
                input = Arc::new(
                    input.project(
                        fields
                            .into_iter()
                            .map(|field| NamedExpr { expr: field.expression(), field })
                            .collect(),
                    )?,
                );
            }
        }
        let mut fetch = query.limit.as_ref().map(|expr| self.row_count(expr)).transpose()?;
        let offset = query.offset.as_ref().map(|expr| self.row_count(expr)).transpose()?;
        if let Some(value) = &query.fetch {
            if value.with_ties {
                return Err(grammar_rejected("FETCH WITH TIES"));
            }
            if fetch.is_some() {
                return Err(error("LIMIT and FETCH cannot both specify the row count"));
            }
            fetch = Some(
                value
                    .count
                    .as_ref()
                    .map(|expr| self.row_count(expr))
                    .transpose()?
                    .unwrap_or(Expr::Literal(Value::I64(1))),
            );
        }
        if offset.is_some() || fetch.is_some() {
            input = Arc::new(input.limit(offset, fetch)?);
        }
        for (asked, binding) in bindings.into_iter().rev() {
            if !asked && !self.queries.referenced.contains(&binding.name) { continue; }
            input = Arc::new(Relation::new(input.schema().clone(), RelationNode::Let { binding, body: input })?);
        }
        self.queries.ctes = old_ctes;
        Ok(input)
    }

    fn values(&mut self, rows: &[ast::ValuesRow]) -> Result<Arc<Relation>> {
        let prefix = self.expressions.ids.symbol("xt.values")?;
        let mut bound = Vec::new();
        for row in rows {
            let mut input = Arc::new(Relation::unit());
            let enclosing = self.expressions.ids.open_tree();
            let expressions = row
                .exprs()
                .iter()
                .map(|expr| self.expression_binder().relational_expr(expr, &mut input, &BTreeMap::new()))
                .collect::<Result<Vec<_>>>();
            self.expressions.ids.close_tree(enclosing);
            bound.push((input, expressions?));
        }
        let width = bound.first().map_or(0, |(_, row)| row.len());
        if let Some((_, row)) = bound.iter().find(|(_, row)| row.len() != width) {
            return Err(error(format!("Column count mismatch: expected {width}, given {}", row.len())));
        }
        let fields = (0..width)
            .map(|index| {
                let types = bound
                    .iter()
                    .map(|(_, row)| {
                        row.get(index).map(Expr::data_type).ok_or_else(|| error("A VALUES row is short of a column"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                self.expressions.ids.field(format!("_column_{}", index + 1), None, LogicalType::join_all(&types))
            })
            .collect::<Result<Vec<_>>>()?;
        let schema = Schema::new(fields.clone())?;
        if bound
            .iter()
            .all(|(input, _)| input.schema().is_empty() && matches!(input.node(), RelationNode::Values { rows } if rows == &vec![vec![]]))
        {
            let rows = bound.into_iter().map(|(_, row)| row).collect();
            return rename_source(Arc::new(Relation::new(schema, RelationNode::Values { rows })?), prefix);
        }
        let mut projected = Vec::with_capacity(bound.len());
        for (input, row) in bound {
            self.expressions.ids.columns(width)?;
            projected.push(Arc::new(
                input.project(
                    fields
                        .iter()
                        .cloned()
                        .zip(row)
                        .map(|(field, expr)| NamedExpr { field, expr })
                        .collect(),
                )?,
            ));
        }
        self.expressions.ids.levels(2 + projected.len().checked_ilog2().unwrap_or(0) as usize)?;
        let result = rtdb_xtql::union_all(&schema, projected)?;
        rename_source(result.unwrap_or_else(|| Arc::new(Relation::empty(schema))), prefix)
    }

    fn set_expr(&mut self, set: &ast::QueryBody) -> Result<Arc<Relation>> {
        match set {
            ast::QueryBody::Select(select) => self.select(select, None),
            ast::QueryBody::FromPipeline(pipeline) => self.from_pipeline(pipeline, None),
            ast::QueryBody::Parenthesized(query) => {
                if query.with.is_some() {
                    return Err(grammar_rejected("WITH inside a parenthesised query body"));
                }
                self.query(query)
            }
            ast::QueryBody::Values(values) => self.values(&values.rows),
            ast::QueryBody::Records(records) => self.records_query(records),
            ast::QueryBody::Xtql(xtql) => self.inline_xtql(xtql),
            ast::QueryBody::SetOperation { left, op, all, right, .. } => {
                // A chain of set operations nests to the left.
                let left = stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || self.set_expr(left))?;
                let enclosing = self.expressions.ids.open_tree();
                let right = self.set_expr(right);
                self.expressions.ids.close_tree(enclosing);
                let right = right?;
                self.expressions.ids.levels(1)?;
                self.expressions.ids.columns(left.schema().len())?;
                if left.schema().len() != right.schema().len() {
                    return Err(error("Set inputs have different column counts"));
                }
                let fields = left
                    .schema()
                    .fields()
                    .iter()
                    .zip(right.schema().fields())
                    .map(|(left, right)| {
                        self.expressions.ids.field(left.name.clone(), None, left.data_type.join(&right.data_type))
                    })
                    .collect::<Result<_>>()?;
                let operator = match op {
                    ast::SetOperator::Union => SetOperator::Union,
                    ast::SetOperator::Intersect => SetOperator::Intersect,
                    ast::SetOperator::Except => SetOperator::Except,
                };
                Ok(Arc::new(Relation::new(
                    Schema::new(fields)?,
                    RelationNode::Set { left, right, operator, all: *all },
                )?))
            }
        }
    }

    fn select(&mut self, select: &ast::Select, order_by: Option<&[ast::OrderByExpr]>) -> Result<Arc<Relation>> {
        let mut input = self.table_input(&select.from)?;
        if let Some(predicate) = &select.selection {
            input = self.bind_filter(input, predicate)?;
        }
        self.select_projection(
            input,
            SelectProjection {
                items: &select.projection,
                group_by: &select.group_by,
                having: select.having.as_ref(),
                named_windows: &select.named_windows,
                distinct: select.distinct,
            },
            order_by,
        )
    }

    fn from_pipeline(&mut self, pipeline: &ast::FromPipeline, order_by: Option<&[ast::OrderByExpr]>) -> Result<Arc<Relation>> {
        let input = self.table_input(&pipeline.from)?;
        let first_projection = pipeline.tails.iter().position(|tail| matches!(tail, ast::FromPipelineTail::Select(_)));
        if let Some(boundary) = first_projection.map(|index| index + 1).filter(|index| *index < pipeline.tails.len()) {
            let (initial, remaining) = pipeline.tails.split_at(boundary);
            let projected = self.bind_from_tails(input, initial, None)?;
            return self.with_projection_scope(|context| context.bind_from_tails(projected, remaining, order_by));
        }
        self.bind_from_tails(input, &pipeline.tails, order_by)
    }

    fn bind_from_tails(
        &mut self,
        mut input: Arc<Relation>,
        tails: &[ast::FromPipelineTail],
        order_by: Option<&[ast::OrderByExpr]>,
    ) -> Result<Arc<Relation>> {
        for (index, tail) in tails.iter().enumerate() {
            match tail {
                ast::FromPipelineTail::Where(predicate) => input = self.bind_filter(input, predicate)?,
                ast::FromPipelineTail::Select(select) => {
                    let last = index + 1 == tails.len();
                    input = self.select_projection(
                        input,
                        SelectProjection {
                            items: &select.projection,
                            group_by: &select.group_by,
                            having: select.having.as_ref(),
                            named_windows: &select.named_windows,
                            distinct: select.distinct,
                        },
                        if last { order_by } else { None },
                    )?;
                    if last {
                        return Ok(input);
                    }
                }
            }
        }
        let wildcard = [ast::SelectItem::Wildcard {
            qualifier: None,
            modifiers: ast::WildcardModifiers::default(),
            span: rtdb_sql_syntax::Span::empty(0),
        }];
        self.select_projection(
            input,
            SelectProjection { items: &wildcard, group_by: &[], having: None, named_windows: &[], distinct: false },
            order_by,
        )
    }

    fn table_input(&mut self, tables: &[ast::TableWithJoins]) -> Result<Arc<Relation>> {
        let mut input = Arc::new(Relation::unit());
        for (index, table) in tables.iter().enumerate() {
            let (right, arguments) = if index == 0 {
                (self.joined_table(table, self.expressions.columns.outer_depth())?, Vec::new())
            } else {
                self.from_scope(input.schema().clone(), |context, start| context.joined_table(table, start))?
            };
            self.expressions.ids.levels(1)?;
            self.expressions.ids.columns(input.schema().len() + right.schema().len())?;
            input = if arguments.is_empty()
                && input.schema().is_empty()
                && matches!(input.node(), RelationNode::Values { rows } if rows == &vec![vec![]])
            {
                right
            } else {
                self.cross_join_from(input, right, arguments)?
            };
        }
        Ok(input)
    }

    fn bind_filter(&mut self, mut input: Arc<Relation>, predicate: &ast::Expr) -> Result<Arc<Relation>> {
        self.expressions.ids.levels(1)?;
        let predicate = self.expression_binder().relational_expr(predicate, &mut input, &BTreeMap::new())?;
        Ok(Arc::new(input.filter(predicate)?))
    }

    pub(super) fn mutation_returning(
        &mut self,
        mut input: Arc<Relation>,
        items: &[ast::SelectItem],
        source_columns: BTreeSet<ColumnId>,
    ) -> Result<(Arc<Relation>, Option<rtdb_plan::Returning>)> {
        if items.is_empty() {
            return Ok((input, None));
        }
        for item in items {
            if let ast::SelectItem::Expr { expr, .. } = item {
                let mut aggregates = Vec::new();
                crate::expression::aggregate_calls(expr, &mut aggregates)?;
                let mut windows = Vec::new();
                crate::expression::window_calls(expr, &mut windows);
                if !aggregates.is_empty() || !windows.is_empty() {
                    return Err(error("RETURNING cannot contain an aggregate or window function at its outer level"));
                }
            }
        }
        let select = SelectProjection { items, group_by: &[], having: None, named_windows: &[], distinct: false };
        let (expressions, _) = self.select_outputs(
            &select, None, &mut ExpressionInput::Relational(&mut input), &mut BTreeMap::new(),
        )?;
        let schema = Schema::new(expressions.iter().map(|named| named.field.clone()).collect())?;
        let input = Arc::new(input.extend(expressions)?);
        Ok((input, Some(rtdb_plan::Returning { schema, source_columns })))
    }

    fn select_projection(
        &mut self,
        mut input: Arc<Relation>,
        select: SelectProjection<'_>,
        order_by: Option<&[ast::OrderByExpr]>,
    ) -> Result<Arc<Relation>> {
        // The groups, the columns kept for the order, the order, the output and its distinct rows.
        self.expressions.ids.levels(5)?;
        let projection = select.items;
        let groups = select.group_by;
        let empty_grouping_set = groups.iter().any(|group| matches!(&group.kind, ast::ExprKind::Tuple(elements) if elements.is_empty()));
        let groups = groups
            .iter()
            .filter(|group| !matches!(&group.kind, ast::ExprKind::Tuple(elements) if elements.is_empty()))
            .collect::<Vec<_>>();
        let mut aggregate_calls = Vec::new();
        for item in projection {
            if let ast::SelectItem::Expr { expr, .. } = item {
                crate::expression::aggregate_calls(expr, &mut aggregate_calls)?;
                self.expressions.report.aggregate_notices(expr);
            }
        }
        if let Some(having) = select.having {
            crate::expression::aggregate_calls(having, &mut aggregate_calls)?;
            self.expressions.report.aggregate_notices(having);
        }
        let definitions = crate::window::NamedWindows::resolve(select.named_windows)?;
        for call in crate::window::select_calls(projection, order_by) {
            definitions.aggregate_calls(call, &mut aggregate_calls)?;
        }
        let mut aggregate_spans = BTreeSet::new();
        aggregate_calls.retain(|(span, _)| aggregate_spans.insert(*span));
        let grouped = !aggregate_calls.is_empty() || select.having.is_some();
        let inferred_scope = (groups.is_empty() && !empty_grouping_set && grouped).then(|| input.schema().clone());
        let mut replacements = BTreeMap::new();
        let mut named_groups = Vec::new();
        let groups = groups
            .into_iter()
            .map(|group| match ordinal(group)? {
                Some(index) => projection_at(index, projection),
                None => Ok(alias_projection(group, projection, input.schema()).unwrap_or(group)),
            })
            .collect::<Result<Vec<_>>>()?;
        for (index, &group) in groups.iter().enumerate() {
            let key = expr_key(self.expressions.source(), group);
            let expr = self.expression_binder().relational_expr(group, &mut input, &BTreeMap::new())?;
            if let Some(existing) = named_groups.iter().find(|named: &&NamedExpr| named.expr == expr) {
                replacements.insert(ReplacementKey::Expression(key), existing.field.clone());
                continue;
            }
            let source = match &expr {
                Expr::Column { id, .. } => input.schema().get(*id),
                _ => None,
            };
            let label = implicit_expression_label(group, &expr, input.schema());
            let unnamed = label.is_none();
            let name = label.unwrap_or_else(|| format!("_column_{}", index + 1));
            let mut field = self.expressions.ids.field(name, None, expr.data_type())?;
            field.qualifier = source.and_then(|field| field.qualifier.clone());
            field.unnamed = unnamed;
            replacements.insert(ReplacementKey::Expression(key), field.clone());
            named_groups.push(NamedExpr { field, expr });
        }
        let position = |named: &NamedExpr| match &named.expr {
            Expr::Column { id, .. } => input.schema().fields().iter().position(|field| field.id == *id).unwrap_or(usize::MAX),
            _ => usize::MAX,
        };
        named_groups.sort_by_key(|named| position(named));
        let mut aggregates = Vec::new();
        for (key, function) in aggregate_calls {
            let aggregate = self.expression_binder().aggregate(&function, &mut input, aggregates.len())?;
            replacements.insert(ReplacementKey::Aggregate(key), aggregate.field.clone());
            aggregates.push(aggregate);
        }
        if inferred_scope.is_some() && aggregates.is_empty() {
            // HAVING alone groups too. The count gives its group a column, also over no rows.
            let function = AggregateFunction::CountStar;
            let data_type = aggregate_type(&function, &LogicalType::Nothing)?;
            let field = self.expressions.ids.field("_aggregate_0", None, data_type)?;
            aggregates.push(AggregateExpr { field, function, argument: None, distinct: false, filter: None, order_by: Vec::new() });
        }

        let grouped_source = (!named_groups.is_empty()).then(|| input.schema().clone());
        let (mut input, projected, names) = if let Some(source) = inferred_scope {
            let aggregate_fields = aggregates.iter().map(|aggregate| aggregate.field.clone()).collect();
            for aggregate in &aggregates {
                self.expressions.columns.hide(aggregate.field.id, HiddenColumn::Internal);
            }
            let mut deferred = DeferredExpressionInput::new(source.concat(&Schema::new(aggregate_fields)?)?);
            let ((projected, names), demand) = self.with_inferred_group_scope(&source, |context| {
                context.select_outputs(&select, order_by, &mut ExpressionInput::Deferred(&mut deferred), &mut replacements)
            })?;
            let keys = source
                .fields()
                .iter()
                .filter(|field| demand.contains(&field.id))
                .map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
                .collect();
            let grouped = aggregate_relation(input, keys, aggregates)?;
            (deferred.bind(grouped)?, projected, names)
        } else {
            if !named_groups.is_empty() || !aggregates.is_empty() || empty_grouping_set {
                input = aggregate_relation(input, named_groups, aggregates)?;
            }
            let mut expression_input = match &grouped_source {
                Some(source) => ExpressionInput::Grouped { input: &mut input, source },
                None => ExpressionInput::Relational(&mut input),
            };
            let (projected, names) = self.select_outputs(&select, order_by, &mut expression_input, &mut replacements)?;
            (input, projected, names)
        };
        let mut distinct = select.distinct;
        if let Some(expressions) = order_by {
            let fields = projected.iter().map(|projection| projection.field.clone()).collect::<Vec<_>>();
            let mut retained = input
                .schema()
                .fields()
                .iter()
                .map(|field| {
                    let mut output = field.clone();
                    if names.contains(&field.name) {
                        output.qualified_only = true;
                    }
                    NamedExpr { field: output, expr: field.expression() }
                })
                .collect::<Vec<_>>();
            retained.extend(projected);
            input = Arc::new(input.project(retained)?);
            let mut order_replacements = replacements.clone();
            for &group in &groups {
                if crate::expression::references_unqualified_names(group, &names) {
                    order_replacements.remove(&ReplacementKey::Expression(expr_key(self.expressions.source(), group)));
                }
            }
            let mut order = Vec::new();
            for expression in expressions {
                let mut aggregates = Vec::new();
                crate::expression::aggregate_calls(&expression.expr, &mut aggregates)?;
                if !aggregates.is_empty() {
                    return Err(error("Aggregate functions are not allowed directly in ORDER BY"));
                }
                let expr = if let Some(index) = ordinal(&expression.expr)? {
                    fields
                        .get(index)
                        .ok_or_else(|| error("ORDER BY position is out of range"))?
                        .expression()
                } else {
                    let mut expression_input = match &grouped_source {
                        Some(source) => ExpressionInput::Grouped { input: &mut input, source },
                        None => ExpressionInput::Relational(&mut input),
                    };
                    self.expression_binder().expr_bound(&expression.expr, &mut expression_input, &order_replacements)?
                };
                let descending = expression.descending.unwrap_or(false);
                order.push(SortExpr { expr, descending, nulls_first: expression.nulls_first.unwrap_or(descending) });
            }
            let order_uses_projection = order.iter().all(|sort| {
                matches!(&sort.expr, Expr::Column { id, .. } if fields.iter().any(|field| field.id == *id))
            });
            let output = fields
                .into_iter()
                .map(|field| NamedExpr { expr: field.expression(), field })
                .collect();
            if distinct && order_uses_projection {
                input = Arc::new(input.project(output)?);
                input = Arc::new(Relation::new(input.schema().clone(), RelationNode::Distinct { input })?);
                input = Arc::new(input.sort(order)?);
                distinct = false;
            } else {
                input = Arc::new(input.sort(order)?);
                input = Arc::new(input.project(output)?);
            }
        } else {
            input = Arc::new(input.project(projected)?);
        }
        if distinct {
            input = Arc::new(Relation::new(input.schema().clone(), RelationNode::Distinct { input })?);
        }
        if empty_grouping_set {
            return Err(Anomaly::from_code(crate::errors::INVALID_QUERY_PLAN, "internal error conforming query plan"));
        }
        Ok(input)
    }

    fn select_outputs(
        &mut self,
        select: &SelectProjection<'_>,
        order_by: Option<&[ast::OrderByExpr]>,
        input: &mut ExpressionInput<'_>,
        replacements: &mut Replacements,
    ) -> Result<(Vec<NamedExpr>, BTreeSet<String>)> {
        let projection = select.items;
        self.expressions.ids.columns(input.relational_schema()?.len() + projection.len())?;
        if let Some(having) = select.having {
            let predicate = self.expression_binder().expr_bound(having, input, replacements)?;
            input.attach(ExpressionAttachment::Filter(predicate), &mut self.expressions.ids)?;
        }
        let definitions = crate::window::NamedWindows::resolve(select.named_windows)?;
        let mut bound: Vec<crate::window::BoundWindow> = Vec::new();
        for function in crate::window::select_calls(projection, order_by) {
            let (field, window) =
                crate::window::bind_window(&mut self.expression_binder(), input, function, replacements, &definitions)?;
            replacements.insert(ReplacementKey::Window(function.span), field);
            match bound.last_mut() {
                Some(group) => {
                    if let Err(window) = group.try_append(window) {
                        bound.push(window);
                    }
                }
                None => bound.push(window),
            }
        }
        for window in bound {
            input.attach(ExpressionAttachment::Window(window), &mut self.expressions.ids)?;
        }
        let mut projected = Vec::new();
        for (index, item) in projection
            .iter()
            .filter(|item| !matches!(item, ast::SelectItem::Wildcard { qualifier: None, .. }))
            .enumerate()
        {
            match item {
                ast::SelectItem::Expr { expr, alias, .. } => {
                    let expression = self.expression_binder().projected_expr(expr, input, replacements)?;
                    let name = match alias {
                        Some(alias) => identifier(alias).normalized(),
                        None => implicit_expression_label(expr, &expression, input.relational_schema()?)
                            .unwrap_or_else(|| format!("_column_{}", index + 1)),
                    };
                    let field = self.expressions.ids.field(name, None, expression.data_type())?;
                    projected.push(NamedExpr { field, expr: expression });
                }
                ast::SelectItem::Wildcard { qualifier: Some(qualifier), modifiers, .. } => {
                    projected.extend(self.expand_wildcard(
                        input.relational_schema()?,
                        Some(qualifier),
                        modifiers,
                        &BTreeSet::new(),
                    )?);
                }
                // Left out by the filter above, and expanded below.
                ast::SelectItem::Wildcard { qualifier: None, .. } => {}
            }
        }
        let wildcards = projection
            .iter()
            .enumerate()
            .filter_map(|(index, item)| match item {
                ast::SelectItem::Wildcard { qualifier: None, modifiers, .. } => Some((index, modifiers)),
                _ => None,
            })
            .collect::<Vec<_>>();
        if let Some((index, modifiers)) = wildcards.first() {
            if wildcards.len() != 1 || (*index != 0 && *index + 1 != projection.len()) {
                return Err(error("Unqualified wildcard must occur once, at the beginning or end of the projection"));
            }
            let explicit_names = projected
                .iter()
                .map(|projection| projection.field.name.clone())
                .collect::<BTreeSet<_>>();
            let mut expanded =
                self.expand_wildcard(input.relational_schema()?, None, modifiers, &explicit_names)?;
            expanded.extend(projected);
            projected = expanded;
        }
        let mut names = BTreeSet::new();
        for projection in &projected {
            if !names.insert(projection.field.name.clone()) {
                return Err(error(format!("Duplicate column projection: {}", projection.field.name)));
            }
        }
        Ok((projected, names))
    }

    fn expand_wildcard(
        &mut self,
        schema: &Schema,
        qualifier: Option<&ast::ObjectName>,
        modifiers: &ast::WildcardModifiers,
        explicit_names: &BTreeSet<String>,
    ) -> Result<Vec<NamedExpr>> {
        self.expressions.ids.columns(schema.len())?;
        let qualifier_name = match qualifier {
            Some(q) => {
                let parts = identifiers(q);
                let [single] = parts.as_slice() else {
                    return Err(error("Qualified wildcard requires a single table or alias name"));
                };
                Some(single.normalized())
            }
            None => None,
        };
        let mut excludes = explicit_names.clone();
        for col in &modifiers.exclude {
            excludes.insert(identifier(col).normalized());
        }
        let mut rename_map = BTreeMap::new();
        for (old, new) in &modifiers.rename {
            let mut lookup = identifiers(old);
            if let Some(qualifier) = &qualifier_name {
                lookup.insert(0, Identifier::quoted(qualifier));
            }
            if let Some(id) = self.expressions.columns.wildcard_source_id(&lookup, schema)? {
                rename_map.insert(id, identifier(new).normalized());
            }
        }
        let columns = self.expressions.columns.wildcard_columns(
            schema,
            qualifier_name.as_deref(),
            &excludes,
            &mut self.expressions.ids,
        )?;
        if let Some(qualifier) = &qualifier_name && columns.is_empty() {
            return Err(error(format!("Table not found for qualified wildcard: {qualifier}")));
        }
        columns
            .into_iter()
            .enumerate()
            .map(|(index, (field, expr))| {
                let name = rename_map.remove(&field.id).unwrap_or_else(|| {
                    if field.unnamed { format!("_column_{}", index + 1) } else { field.name.clone() }
                });
                let out_field = self.expressions.ids.field(name, None, field.data_type.clone())?;
                Ok(NamedExpr { field: out_field, expr })
            })
            .collect()
    }

    /// The tables of one item of FROM. They stand beside the items before it.
    fn joined_table(&mut self, table: &ast::TableWithJoins, lateral_start: usize) -> Result<Arc<Relation>> {
        let enclosing = self.expressions.ids.open_tree();
        let joined = self.join_tree(table, lateral_start);
        self.expressions.ids.close_tree(enclosing);
        joined
    }

    fn join_tree(&mut self, table: &ast::TableWithJoins, lateral_start: usize) -> Result<Arc<Relation>> {
        let mut left = self.table_for(&table.relation, TablePurpose::Query, lateral_start)?;
        for joined in &table.joins {
            let kind = match joined.kind {
                ast::JoinKind::Inner => JoinKind::Inner,
                ast::JoinKind::Left => JoinKind::Left,
                ast::JoinKind::Right => JoinKind::Right,
                ast::JoinKind::Full => JoinKind::Full,
                ast::JoinKind::Cross => JoinKind::Cross,
            };
            let (right, mut arguments) = self.from_scope(left.schema().clone(), |context, start| {
                let start = if kind == JoinKind::Cross || joined.natural { start } else { lateral_start };
                context.table_for(&joined.relation, TablePurpose::Query, start)
            })?;
            if !arguments.is_empty() && matches!(kind, JoinKind::Right | JoinKind::Full) {
                return Err(unsupported("Correlated LATERAL in RIGHT or FULL OUTER JOIN"));
            }
            self.expressions.ids.levels(1)?;
            self.expressions.ids.columns(left.schema().len() + right.schema().len())?;
            let schema = left.schema().concat(right.schema())?;
            let common = if joined.natural {
                let names = |input: &Relation| {
                    input
                        .schema()
                        .fields()
                        .iter()
                        .filter(|field| self.expressions.columns.hidden(field.id).is_none())
                        .map(|field| field.name.clone())
                        .collect::<BTreeSet<_>>()
                };
                Some(names(&left).intersection(&names(&right)).cloned().collect::<BTreeSet<_>>())
            } else if let ast::JoinConstraint::Using(names) = &joined.constraint {
                Some(names.iter().map(|n| identifier(n).normalized()).collect::<BTreeSet<_>>())
            } else {
                None
            };
            if let Some(common) = common {
                let predicates = common
                    .iter()
                    .map(|name| {
                        let names = [Identifier::quoted(name)];
                        let left_field = left.schema().resolve(&names)?;
                        let left_expr = if arguments.is_empty() {
                            left_field.expression()
                        } else {
                            let (parameter, capture) = self.expressions.ids.parameter_capture(left_field)?;
                            arguments.push(capture);
                            parameter
                        };
                        Ok(Expr::binary(BinaryOp::Eq, left_expr, right.schema().resolve(&names)?.expression()))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let predicate = predicates
                    .into_iter()
                    .reduce(|l, r| Expr::binary(BinaryOp::And, l, r))
                    .unwrap_or(Expr::Literal(Value::Bool(true)));
                let named = |input: &Relation| {
                    input
                        .schema()
                        .fields()
                        .iter()
                        .filter(|field| common.contains(&field.name))
                        .map(|field| field.id)
                        .collect::<BTreeSet<_>>()
                };
                // The unqualified name is the column of the side that every row has.
                let qualified_only = match kind {
                    JoinKind::Right => named(&left),
                    JoinKind::Full => named(&left).union(&named(&right)).copied().collect(),
                    _ => named(&right),
                };
                let merged = if kind == JoinKind::Full {
                    common
                        .iter()
                        .map(|name| {
                            let names = [Identifier::quoted(name)];
                            Ok((name.clone(), left.schema().resolve(&names)?.id, right.schema().resolve(&names)?.id))
                        })
                        .collect::<Result<Vec<_>>>()?
                } else {
                    Vec::new()
                };
                let joined_rel = if arguments.is_empty() {
                    join(left, right, kind, Some(predicate))?
                } else {
                    apply_join(
                        left,
                        Arc::new(right.filter(predicate)?),
                        if kind == JoinKind::Left { ApplyKind::Left } else { ApplyKind::Inner },
                        arguments,
                    )?
                };
                let mut projections = joined_rel
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| {
                        let mut output = field.clone();
                        if qualified_only.contains(&field.id) {
                            output.qualified_only = true;
                        }
                        NamedExpr { field: output, expr: field.expression() }
                    })
                    .collect::<Vec<_>>();
                self.expressions.ids.levels(1)?;
                // A full join has no such side: the name is the first of both values that is not null.
                for (name, left_id, right_id) in merged {
                    let sides = [left_id, right_id]
                        .into_iter()
                        .map(|id| joined_rel.schema().get(id).map(Field::expression))
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| error("Joined column is unavailable"))?;
                    let expr = Expr::Coalesce(sides);
                    let field = self.expressions.ids.field(name, None, expr.data_type())?;
                    self.expressions.columns.hide(field.id, HiddenColumn::ExplicitOnly);
                    projections.push(NamedExpr { field, expr });
                }
                left = Arc::new(joined_rel.project(projections)?);
                continue;
            }
            if let ast::JoinConstraint::On(predicate) = &joined.constraint {
                if !arguments.is_empty() || crate::expression::contains_subquery(predicate) {
                    if !matches!(kind, JoinKind::Inner | JoinKind::Left | JoinKind::Right) {
                        return Err(unsupported("Subqueries in FULL OUTER JOIN conditions"));
                    }
                    crate::expression::reject_ambiguous_columns(predicate, &schema)?;
                    self.expressions.ids.levels(1)?;
                    let original_order = schema.fields().iter().map(|field| field.id).collect::<Vec<_>>();
                    let (outer, mut dependent) = if kind == JoinKind::Right { (right, left) } else { (left, right) };
                    let fields = dependent.schema().fields().to_vec();
                    self.expressions.columns.push_correlated(outer.schema().clone(), None);
                    let predicate = self.expression_binder().relational_expr(predicate, &mut dependent, &BTreeMap::new());
                    arguments.extend(self.expressions.columns.take_captures("Join correlation scope is unavailable")?);
                    dependent = Arc::new(dependent.filter(predicate?)?);
                    dependent = Arc::new(
                        dependent.project(
                            fields
                                .into_iter()
                                .map(|field| NamedExpr { expr: field.expression(), field })
                                .collect(),
                        )?,
                    );
                    let nullable = kind != JoinKind::Inner;
                    let schema = outer
                        .schema()
                        .concat(&if nullable { dependent.schema().nullable()? } else { dependent.schema().clone() })?;
                    let joined_rel = Arc::new(Relation::new(
                        schema,
                        RelationNode::Apply {
                            input: outer,
                            dependent,
                            arguments,
                            kind: if nullable { ApplyKind::Left } else { ApplyKind::Inner },
                            output: None,
                        },
                    )?);
                    left = if kind == JoinKind::Right {
                        let expressions = original_order
                            .into_iter()
                            .map(|id| {
                                let field = joined_rel
                                    .schema()
                                    .get(id)
                                    .cloned()
                                    .ok_or_else(|| error("Joined column is unavailable"))?;
                                Ok(NamedExpr { expr: field.expression(), field })
                            })
                            .collect::<Result<Vec<_>>>()?;
                        Arc::new(joined_rel.project(expressions)?)
                    } else {
                        joined_rel
                    };
                    continue;
                }
            }
            let condition = match &joined.constraint {
                ast::JoinConstraint::On(expr) => Some(self.expression_binder().expr(expr, &schema, &BTreeMap::new())?),
                ast::JoinConstraint::None => None,
                ast::JoinConstraint::Using(_) => return Err(error("Named join constraint was not lowered")),
            };
            left = if kind == JoinKind::Cross {
                self.cross_join_from(left, right, arguments)?
            } else if arguments.is_empty() {
                join(left, right, kind, condition)?
            } else {
                apply_join(left, right, if kind == JoinKind::Left { ApplyKind::Left } else { ApplyKind::Inner }, arguments)?
            };
        }
        Ok(left)
    }

    fn cross_join_from(
        &mut self,
        input: Arc<Relation>,
        dependent: Arc<Relation>,
        arguments: Vec<(usize, Expr)>,
    ) -> Result<Arc<Relation>> {
        if arguments.is_empty() {
            return join(input, dependent, JoinKind::Cross, None);
        }
        if let Some(lowered) = self.lower_column_table_apply(&input, &dependent, &arguments)? {
            return Ok(lowered);
        }
        apply_join(input, dependent, ApplyKind::Inner, arguments)
    }

    fn lower_column_table_apply(
        &mut self,
        input: &Arc<Relation>,
        dependent: &Arc<Relation>,
        arguments: &[(usize, Expr)],
    ) -> Result<Option<Arc<Relation>>> {
        let table = match dependent.node() {
            RelationNode::Ordinality { input, scope: rtdb_plan::OrdinalityScope::Page, .. } => input.as_ref(),
            _ => dependent.as_ref(),
        };
        let RelationNode::ColumnTable { expr, .. } = table.node() else {
            return Ok(None);
        };
        let mut collection = expr.clone();
        let bindings = arguments.iter().map(|(index, expr)| (*index, expr)).collect::<BTreeMap<_, _>>();
        let mut captured = false;
        collection.rewrite(&mut |expr| {
            if let Expr::Parameter { index, .. } = expr {
                if let Some(&replacement) = bindings.get(index) {
                    *expr = replacement.clone();
                    captured = true;
                }
            }
        });
        if !captured {
            return Ok(Some(join(Arc::clone(input), Arc::clone(dependent), JoinKind::Cross, None)?));
        }
        let [element, ordinal @ ..] = dependent.schema().fields() else {
            return Err(error("A column table has no column"));
        };
        let element = element.clone();
        let ordinal = ordinal.first().cloned().map(|mut field| {
            field.data_type = LogicalType::Scalar(ScalarType::I32);
            field
        });
        // The list belongs to the UNNEST, so a selection on `input` runs before it is computed.
        let schema = Schema::new(
            input
                .schema()
                .fields()
                .iter()
                .cloned()
                .chain([element.clone()])
                .chain(ordinal.iter().cloned())
                .collect(),
        )?;
        let expanded = Arc::new(Relation::new(
            schema,
            RelationNode::Unnest {
                input: Arc::clone(input),
                expr: collection,
                element,
                ordinality: ordinal,
                outer: false,
            },
        )?);
        Ok(Some(expanded))
    }

    /// One table of FROM. It stands beside the tables before it.
    fn table_for(&mut self, table: &ast::TableFactor, purpose: TablePurpose, lateral_start: usize) -> Result<Arc<Relation>> {
        let enclosing = self.expressions.ids.open_tree();
        let bound = self.table_tree(table, purpose, lateral_start);
        self.expressions.ids.close_tree(enclosing);
        bound
    }

    fn table_tree(&mut self, table: &ast::TableFactor, purpose: TablePurpose, lateral_start: usize) -> Result<Arc<Relation>> {
        match table {
            ast::TableFactor::Table { name, temporal, alias, .. } => {
                if purpose != TablePurpose::Query && alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
                    return Err(grammar_rejected("A mutation target alias column list"));
                }
                let names = identifiers(name);
                if let [name] = names.as_slice() {
                    let cte_name = name.normalized();
                    if let Some(cte) = self.queries.ctes.get(&cte_name).cloned() {
                        if !temporal.is_empty() {
                            let diagnostic = PlanningDiagnostic::new(format!(
                                "Period specifications not allowed on CTE reference: {cte_name}"
                            ))
                            .with_detail("table-name", serde_json::Value::String(cte_name.clone()));
                            self.expressions.report.push(diagnostic);
                        }
                        let input = match cte {
                            // The definition is written out here, with all that it reads itself.
                            Cte::Inline(input, measure) => {
                                self.expressions.ids.close_tree(measure.levels);
                                self.expressions.ids.columns(measure.columns)?;
                                input
                            }
                            Cte::Materialized(binding) => {
                                self.queries.referenced.insert(binding.name.clone());
                                Arc::new(Relation::new(binding.relation.schema().clone(), RelationNode::Reference { binding })?)
                            }
                        };
                        return match alias {
                            Some(alias) => self.alias(input, alias),
                            None => self.rename(input, Some(cte_name), None),
                        };
                    }
                }
                self.bind_base_table(name, temporal, alias.as_ref(), purpose)
            }
            ast::TableFactor::Derived { subquery, alias, lateral, .. } => {
                if *lateral && alias.is_none() {
                    return Err(error("LATERAL derived tables require an alias"));
                }
                let relation = if *lateral {
                    self.lateral_scope(lateral_start, |context| context.query(subquery))?
                } else {
                    self.query(subquery)?
                };
                match alias {
                    Some(alias) => self.alias(relation, alias),
                    None => Ok(relation),
                }
            }
            ast::TableFactor::TableFunction { name, args, with_ordinality, alias, span } => {
                if purpose != TablePurpose::Query {
                    return Err(error("Mutation target must be a base table"));
                }
                if let Some(ranked) = RankedTable::from_name(name) {
                    return self.ranked_table(ranked, args, alias.as_ref(), *with_ordinality, purpose);
                }
                let call_expr = ast::Expr {
                    kind: ast::ExprKind::Call {
                        name: name.clone(),
                        distinct: None,
                        args: args.iter().cloned().map(ast::CallArg::Expr).collect(),
                        units: None,
                        order_by: Vec::new(),
                        within_group: Vec::new(),
                        filter: None,
                        null_treatment: None,
                        over: None,
                    },
                    span: *span,
                };
                let expression = self.lateral_scope(lateral_start, |context| {
                    context.expression_binder().expr(&call_expr, &Schema::default(), &BTreeMap::new())
                })?;
                let series = alias.is_some()
                    && name.parts.last().is_some_and(|n| {
                        !n.quoted && matches!(n.value.to_ascii_lowercase().as_str(), "generate_series" | "range")
                    });
                if series {
                    self.list_table(expression, alias.as_ref(), *with_ordinality, ListTableKind::Series)
                } else {
                    self.scalar_table(expression, alias.as_ref(), *with_ordinality)
                }
            }
            ast::TableFactor::ExpressionDerived { expr, with_ordinality, alias, .. } => {
                if purpose != TablePurpose::Query {
                    return Err(error("Mutation target must be a base table"));
                }
                let expression = self.lateral_scope(lateral_start, |context| {
                    context.expression_binder().expr(expr, &Schema::default(), &BTreeMap::new())
                })?;
                self.scalar_table(expression, alias.as_ref(), *with_ordinality)
            }
            ast::TableFactor::NestedJoin { inner, alias, .. } => {
                if alias.is_some() {
                    return Err(grammar_rejected("An alias on a parenthesised table reference"));
                }
                self.joined_table(inner, lateral_start)
            }
            ast::TableFactor::Unnest { expr, with_ordinality, alias, .. } => {
                let expr = self.lateral_scope(lateral_start, |context| {
                    context.expression_binder().expr(expr, &Schema::default(), &BTreeMap::new())
                })?;
                self.list_table(expr, alias.as_ref(), *with_ordinality, ListTableKind::Unnest)
            }
            ast::TableFactor::Xtql { xtql, alias, .. } => {
                let relation = self.inline_xtql(xtql)?;
                match alias {
                    Some(alias) => self.alias(relation, alias),
                    None => Ok(relation),
                }
            }
        }
    }

    fn bind_base_table(
        &mut self,
        name: &ast::ObjectName,
        temporal: &[ast::TemporalClause],
        alias: Option<&ast::TableAlias>,
        purpose: TablePurpose,
    ) -> Result<Arc<Relation>> {
        let names = identifiers(name);
        if purpose != TablePurpose::Query && names.len() > 2 {
            return Err(grammar_rejected("A three-part DML target name"));
        }
        let (valid_time, system_time, clamp_valid_time) =
            self.bind_temporal_clauses(temporal, purpose == TablePurpose::Mutation)?;
        let binding = resolve_table(self.queries.input.catalog, &names, &self.queries.input.options.search_path)?;
        let qualifier = alias
            .as_ref()
            .map(|alias| identifier(&alias.name).normalized())
            .unwrap_or_else(|| binding.name.table.table.clone());
        let mut visible = alias
            .as_ref()
            .filter(|alias| !alias.columns.is_empty())
            .map(|alias| alias.columns.iter().map(|column| identifier(column).normalized()).collect::<Vec<_>>())
            .unwrap_or_else(|| binding.columns.keys().cloned().collect());
        let written_basis = rtdb_format::SystemColumn::WrittenBasis.name();
        let mut seen = BTreeSet::new();
        visible.retain(|name| {
            !rtdb_format::SystemColumn::from_name(name)
                .is_some_and(|col| col.addressability() == rtdb_format::Addressability::Internal)
                && seen.insert(name.clone())
        });
        let mut requested = visible.clone();
        for col in rtdb_format::SystemColumn::NAMED {
            let name = col.name();
            if !requested.iter().any(|column| column == name) {
                requested.push(name.into());
            }
        }
        if purpose == TablePurpose::Query && binding.columns.contains_key(written_basis) {
            requested.push(written_basis.into());
        }
        if purpose != TablePurpose::Erase {
            for name in self.queries.input.period_columns {
                if !requested.contains(name) {
                    requested.push(name.clone());
                }
            }
        }
        let mut columns = Vec::with_capacity(requested.len());
        let mut periods = Vec::new();
        let mut output = Vec::with_capacity(requested.len());
        let field_qualifier = if purpose == TablePurpose::Query {
            ColumnQualifier::BaseTable {
                database: Arc::from(binding.name.database.as_str()),
                schema: Arc::from(binding.name.table.schema.as_str()),
                alias: Arc::from(qualifier.as_str()),
            }
        } else {
            ColumnQualifier::Alias(Arc::from(qualifier.as_str()))
        };
        for name in requested {
            let period = rtdb_format::Period::from_name(name.as_str()).is_some();
            let ty = match name.as_str() {
                name if rtdb_format::Period::from_name(name).is_some() && purpose == TablePurpose::Query => {
                    LogicalType::List {
                        kind: rtdb_value::logical::ListKind::TimestampTzRange,
                        element: Box::new(crate::period::instant_type()),
                    }
                }
                name if purpose == TablePurpose::Query => binding.shown_column_type(name, &system_time),
                name => binding.scan_column_type(name),
            };
            let mut field = self.expressions.ids.field(name.clone(), None, ty)?;
            field.qualifier = Some(field_qualifier.clone());
            if !visible.contains(&name) {
                self.expressions.columns.hide(field.id, HiddenColumn::ExplicitOnly);
            }
            if period && purpose == TablePurpose::Query {
                periods.push(field.clone());
            } else {
                columns.push(field.clone());
            }
            output.push(field);
        }
        self.expressions.ids.columns(output.len())?;
        let scan = Scan {
            table: binding,
            columns,
            valid_time,
            system_time,
            clamp_valid_time,
            access: rtdb_plan::ScanAccess::default(),
            predicates: Vec::new(),
            nullness: Default::default(),
            includes_expired: false,
        };
        let relation = if purpose == TablePurpose::Query {
            let ids = &mut self.expressions.ids;
            let relation = Arc::new(Relation::shown_scan(scan, |name, ty| ids.field(name, None, ty))?);
            let prefix = self.expressions.ids.symbol(&qualifier)?;
            rename_source(relation, prefix)?
        } else {
            Arc::new(Relation::scan(scan)?)
        };
        if periods.is_empty() {
            return Ok(relation);
        }
        let expressions = output
            .into_iter()
            .map(|field| {
                let expr = if periods.iter().any(|period| period.id == field.id) {
                    let (from, to) = if field.name == "_valid_time" {
                        ("_valid_from", "_valid_to")
                    } else {
                        ("_system_from", "_system_to")
                    };
                    let endpoint = |name| {
                        relation
                            .schema()
                            .fields()
                            .iter()
                            .find(|field| field.name == name)
                            .map(Field::expression)
                            .ok_or_else(|| error("Period endpoint is unavailable"))
                    };
                    Expr::call(rtdb_plan::ScalarId::Period, vec![endpoint(from)?, endpoint(to)?])?
                } else {
                    field.expression()
                };
                Ok(NamedExpr { field, expr })
            })
            .collect::<Result<_>>()?;
        Ok(Arc::new(relation.project(expressions)?))
    }

    pub(super) fn mutation_base_table(
        &mut self,
        table: &ast::ObjectName,
        temporal: &[ast::TemporalClause],
        alias: Option<&ast::TableAlias>,
        erase: bool,
    ) -> Result<Arc<Relation>> {
        let purpose = if erase { TablePurpose::Erase } else { TablePurpose::Mutation };
        let input = self.bind_base_table(table, temporal, alias, purpose)?;
        let RelationNode::Scan(source) = input.node() else {
            return Err(error("Mutation target must be a base table"));
        };
        let mut scan = source.clone();
        if scan.system_time != TemporalFilter::Default {
            return Err(error("Mutation targets do not accept SYSTEM_TIME clauses"));
        }
        if erase {
            if scan.valid_time != TemporalFilter::Default {
                return Err(error("ERASE does not accept a valid-time extent"));
            }
            scan.valid_time = TemporalFilter::All;
            scan.system_time = TemporalFilter::All;
            scan.includes_expired = true;
        } else {
            if scan.valid_time == TemporalFilter::Default {
                scan.valid_time = TemporalFilter::FromTo {
                    from: Expr::call(rtdb_plan::ScalarId::CurrentTimestamp, vec![])?,
                    to: crate::period::timestamp_literal(i64::MAX),
                };
            }
            if matches!(scan.valid_time, TemporalFilter::At(_) | TemporalFilter::Between { .. }) {
                return Err(error("UPDATE and DELETE require ALL or FROM/TO valid time"));
            }
            scan.clamp_valid_time = true;
        }
        let qualifier = scan.columns.first().and_then(|field| field.qualifier.clone());
        for (name, ty) in [
            ("_iid", LogicalType::Scalar(ScalarType::FixedSizeBinary(16))),
            ("_valid_from", crate::period::instant_type()),
            ("_valid_to", crate::period::instant_type().maybe()),
        ] {
            if !scan.columns.iter().any(|field| field.name == name) {
                let mut field = self.expressions.ids.field(name, None, ty)?;
                field.qualifier = qualifier.clone();
                scan.columns.push(field);
            }
        }
        Ok(Arc::new(Relation::scan(scan)?))
    }

    pub(super) fn bind_temporal_clauses(
        &mut self,
        clauses: &[ast::TemporalClause],
        allow_dml_forms: bool,
    ) -> Result<(TemporalFilter, TemporalFilter, bool)> {
        let mut valid_spec = self.queries.temporal_defaults.valid.clone();
        let mut system_spec = self.queries.temporal_defaults.system.clone();
        let mut clamp = false;
        for clause in clauses {
            if clause.portion && !allow_dml_forms {
                return Err(error("FOR PORTION OF is only valid on UPDATE, DELETE, and PATCH targets"));
            }
            if !allow_dml_forms && matches!(&clause.spec, ast::TemporalSpec::FromTo { to: None, .. }) {
                return Err(error("FROM requires TO"));
            }
            match clause.axis {
                ast::TemporalAxis::ValidTime => {
                    valid_spec = Some(clause.spec.clone());
                    clamp = clause.clamp;
                }
                ast::TemporalAxis::SystemTime => {
                    system_spec = Some(clause.spec.clone());
                }
            }
        }
        let valid = self.bind_temporal_spec(valid_spec.as_ref())?;
        let system = self.bind_temporal_spec(system_spec.as_ref())?;
        Ok((valid, system, clamp))
    }

    fn bind_temporal_spec(&mut self, spec: Option<&ast::TemporalSpec>) -> Result<TemporalFilter> {
        let Some(spec) = spec else {
            return Ok(TemporalFilter::Default);
        };
        let mut input = ExpressionInput::Scalar(ExpressionScope::TablePeriod);
        let replacements = BTreeMap::new();
        let filter = match spec {
            ast::TemporalSpec::All => TemporalFilter::All,
            ast::TemporalSpec::AsOf(expr) => {
                TemporalFilter::At(self.expression_binder().expr_bound(expr, &mut input, &replacements)?)
            }
            ast::TemporalSpec::FromTo { from, to } => TemporalFilter::FromTo {
                from: self.expression_binder().expr_bound(from, &mut input, &replacements)?,
                to: match to {
                    Some(to) => self.expression_binder().expr_bound(to, &mut input, &replacements)?,
                    None => Expr::Literal(Value::Null),
                },
            },
            ast::TemporalSpec::Between { start, end } => TemporalFilter::Between {
                from: self.expression_binder().expr_bound(start, &mut input, &replacements)?,
                to: self.expression_binder().expr_bound(end, &mut input, &replacements)?,
            },
        };
        if filter.is_drawn() {
            return Err(error("A bound of a time period must be one value for the statement, so it cannot call a volatile function"));
        }
        Ok(filter)
    }

    fn ranked_table(
        &mut self,
        ranked: RankedTable,
        args: &[ast::Expr],
        alias: Option<&ast::TableAlias>,
        with_ordinality: bool,
        purpose: TablePurpose,
    ) -> Result<Arc<Relation>> {
        if purpose != TablePurpose::Query || with_ordinality {
            return Err(grammar_rejected("Ranked table function modifiers"));
        }
        if matches!(ranked, RankedTable::Hybrid) {
            return self.hybrid_table(args, alias);
        }
        let (table, column, probe, analyzer, fetch, rank_name, function, descending) = match (ranked, args) {
            (RankedTable::Search, [table, column, probe]) => (table, column, probe, None, None, "_score", rtdb_plan::ScalarId::SearchScore, true),
            (RankedTable::Search, [table, column, probe, analyzer]) => {
                (table, column, probe, Some(analyzer), None, "_score", rtdb_plan::ScalarId::SearchScore, true)
            }
            (RankedTable::Nearest, [table, column, probe, limit]) => {
                (table, column, probe, None, Some(limit), "_distance", rtdb_plan::ScalarId::CosineDistance, false)
            }
            _ => {
                return Err(error(
                    "RTDB_SEARCH requires a table, column, query and an optional analyzer. RTDB_NEAREST requires a table, column, probe and limit",
                ));
            }
        };
        let parts = match &table.kind {
            ast::ExprKind::Ident(part) => vec![part.clone()],
            ast::ExprKind::CompoundIdent(parts) => parts.clone(),
            _ => return Err(error("A ranked table function requires a source table name")),
        };
        let ast::ExprKind::Ident(column) = &column.kind else {
            return Err(error("A ranked table function requires a column name"));
        };
        let obj = ast::ObjectName { parts, span: table.span };
        let input = self.bind_base_table(&obj, &[], None, TablePurpose::Query)?;
        let field = |name: &str| input.schema().fields().iter().find(|field| field.name == name);
        let source = field(&identifier(column).normalized()).ok_or_else(|| error("Ranked column does not exist"))?;
        let tie = field("_iid")
            .ok_or_else(|| error("A ranked table function requires a base table"))?
            .expression();
        if field(rank_name).is_some() {
            return Err(error(format!("Ranked table output already has a column named {rank_name}")));
        }
        let probe = self.expression_binder().expr(probe, &Schema::default(), &BTreeMap::new())?;
        let fetch = fetch
            .map(|value| self.expression_binder().expr(value, &Schema::default(), &BTreeMap::new()))
            .transpose()?;
        let mut arguments = vec![source.expression(), probe];
        if let Some(analyzer) = analyzer {
            arguments.push(self.expression_binder().expr(analyzer, &Schema::default(), &BTreeMap::new())?);
        }
        let rank = crate::expression::call(function, arguments.clone())?;
        let mut rank_field = self.expressions.ids.field(rank_name, None, rank.data_type())?;
        rank_field.qualifier = source.qualifier.clone();
        let rank_column = rank_field.expression();
        let input = if matches!(ranked, RankedTable::Search) {
            Arc::new(input.filter(crate::expression::call(rtdb_plan::ScalarId::Match, arguments)?)?)
        } else {
            input
        };
        let input = Arc::new(input.extend(vec![NamedExpr { field: rank_field, expr: rank }])?);
        let input = if matches!(ranked, RankedTable::Nearest) {
            Arc::new(input.filter(Expr::Unary { op: UnaryOp::IsNotNull, expr: Box::new(rank_column.clone()) })?)
        } else {
            input
        };
        let sorted = Arc::new(input.sort(vec![
            SortExpr { expr: rank_column, descending, nulls_first: false },
            SortExpr { expr: tie, descending: false, nulls_first: false },
        ])?);
        let output = if let Some(fetch) = fetch {
            Arc::new(sorted.limit(None, Some(fetch))?)
        } else {
            sorted
        };
        alias.map_or(Ok(output.clone()), |alias| self.alias(output, alias))
    }

    fn hybrid_table(&mut self, expressions: &[ast::Expr], alias: Option<&ast::TableAlias>) -> Result<Arc<Relation>> {
        let [table, text, query, vector, probe, window, limit, options @ ..] = expressions else {
            return Err(error(
                "RTDB_HYBRID requires a table, text column, query, vector column, vector, window, and limit",
            ));
        };
        let parts = match &table.kind {
            ast::ExprKind::Ident(part) => vec![part.clone()],
            ast::ExprKind::CompoundIdent(parts) => parts.clone(),
            _ => return Err(error("A ranked table function requires a source table name")),
        };
        let (ast::ExprKind::Ident(text), ast::ExprKind::Ident(vector)) = (&text.kind, &vector.kind) else {
            return Err(error("A ranked table function requires a column name"));
        };
        let obj = ast::ObjectName { parts, span: table.span };
        let input = self.bind_base_table(&obj, &[], None, TablePurpose::Query)?;
        let visible: Vec<Field> = input.schema().fields().to_vec();
        let field = |name: &str| visible.iter().find(|field| field.name == name);
        let text = field(&identifier(text).normalized())
            .ok_or_else(|| error("Ranked column does not exist"))?
            .clone();
        let vector = field(&identifier(vector).normalized())
            .ok_or_else(|| error("Ranked column does not exist"))?
            .clone();
        let tie = field("_iid")
            .ok_or_else(|| error("A ranked table function requires a base table"))?
            .expression();
        if field("_score").is_some() {
            return Err(error("Ranked table output already has a column named _score"));
        }
        let constant = |context: &mut Self, expression: &ast::Expr| {
            context.expression_binder().expr(expression, &Schema::default(), &BTreeMap::new())
        };
        let options = options.iter().map(|option| constant(self, option)).collect::<Result<Vec<_>>>()?;
        let (analyzer, weights) = match options.as_slice() {
            [analyzer @ Expr::Literal(Value::Utf8(_)), weights @ ..] => (Some(analyzer.clone()), weights),
            weights => (None, weights),
        };
        let weight = |argument: Option<&Expr>| {
            let value = match argument {
                None => 1.0,
                Some(Expr::Literal(Value::I64(value))) => *value as f64,
                Some(Expr::Literal(Value::F64(value))) => *value,
                _ => return Err(error("RTDB_HYBRID weights must be numeric literals")),
            };
            if !value.is_finite() || value < 0.0 {
                return Err(error("RTDB_HYBRID weights must be finite and nonnegative"));
            }
            Ok(value)
        };
        if weights.len() > 2 {
            return Err(error("RTDB_HYBRID takes an optional analyzer and up to two weights"));
        }
        let text_weight = weight(weights.first())?;
        let vector_weight = weight(weights.get(1))?;
        if text_weight == 0.0 && vector_weight == 0.0 {
            return Err(error("RTDB_HYBRID requires at least one positive weight"));
        }
        let mut text_arguments = vec![text.expression(), constant(self, query)?];
        text_arguments.extend(analyzer);
        let probe = constant(self, probe)?;
        let window = constant(self, window)?;
        let fetch = constant(self, limit)?;

        let matched = crate::expression::call(rtdb_plan::ScalarId::Match, text_arguments.clone())?;
        let score = crate::expression::call(rtdb_plan::ScalarId::SearchScore, text_arguments)?;
        let distance = crate::expression::call(rtdb_plan::ScalarId::CosineDistance, vec![vector.expression(), probe])?;
        let matched_field = self.expressions.ids.field("_hybrid_matched", None, matched.data_type())?;
        let score_field = self.expressions.ids.field("_hybrid_text_score", None, score.data_type())?;
        let distance_field = self.expressions.ids.field("_hybrid_distance", None, distance.data_type())?;
        let near = Expr::unary(UnaryOp::IsNotNull, distance_field.expression());
        let near_field = self.expressions.ids.field("_hybrid_near", None, LogicalType::Scalar(ScalarType::Bool))?;
        let input = Arc::new(input.extend(vec![
            NamedExpr { field: matched_field.clone(), expr: matched },
            NamedExpr { field: score_field.clone(), expr: score },
            NamedExpr { field: distance_field.clone(), expr: distance },
        ])?);
        let input = Arc::new(input.extend(vec![NamedExpr { field: near_field.clone(), expr: near }])?);
        let input = Arc::new(input.filter(Expr::binary(BinaryOp::Or, matched_field.expression(), near_field.expression()))?);

        let rank = |context: &mut Self, input: Arc<Relation>, name: &str, partition: &Field, order: Expr, descending: bool|
         -> Result<(Arc<Relation>, Field)> {
            let field = context.expressions.ids.field(name, None, LogicalType::Scalar(ScalarType::I64))?;
            let schema = input.schema().concat(&Schema::new(vec![field.clone()])?)?;
            let window = Relation::new(
                schema,
                RelationNode::Window {
                    input,
                    partition_by: vec![partition.id],
                    order_by: vec![
                        SortExpr { expr: order, descending, nulls_first: false },
                        SortExpr { expr: tie.clone(), descending: false, nulls_first: false },
                    ],
                    expressions: vec![WindowExpr { field: field.clone(), function: WindowFunction::RowNumber }],
                },
            )?;
            Ok((Arc::new(window), field))
        };
        let (input, text_rank) = rank(self, input, "_hybrid_text_rank", &matched_field, score_field.expression(), true)?;
        let (input, near_rank) = rank(self, input, "_hybrid_near_rank", &near_field, distance_field.expression(), false)?;
        let windowed = |member: &Field, rank: &Field, weight: f64| {
            if weight == 0.0 { return Expr::Literal(Value::Bool(false)); }
            Expr::binary(BinaryOp::And, member.expression(), Expr::binary(BinaryOp::LtEq, rank.expression(), window.clone()))
        };
        let text_in = windowed(&matched_field, &text_rank, text_weight);
        let vector_in = windowed(&near_field, &near_rank, vector_weight);
        let reciprocal = |selected: Expr, rank: &Field, weight: f64| Expr::Case {
            branches: vec![(
                selected,
                Expr::binary(
                    BinaryOp::Divide,
                    Expr::Literal(Value::F64(weight)),
                    Expr::binary(BinaryOp::Add, Expr::Literal(Value::F64(HYBRID_RANK_CONSTANT)), rank.expression()),
                ),
            )],
            otherwise: Box::new(Expr::Literal(Value::F64(0.0))),
        };
        let input = Arc::new(input.filter(Expr::binary(BinaryOp::Or, text_in.clone(), vector_in.clone()))?);
        let fused = Expr::binary(BinaryOp::Add,
            reciprocal(text_in, &text_rank, text_weight), reciprocal(vector_in, &near_rank, vector_weight));
        let mut score_field = self.expressions.ids.field("_score", None, LogicalType::Scalar(ScalarType::F64))?;
        score_field.qualifier = text.qualifier.clone();
        let input = Arc::new(input.extend(vec![NamedExpr { field: score_field.clone(), expr: fused }])?);
        let sorted = Arc::new(input.sort(vec![
            SortExpr { expr: score_field.expression(), descending: true, nulls_first: false },
            SortExpr { expr: tie, descending: false, nulls_first: false },
        ])?);
        let limited = Arc::new(sorted.limit(None, Some(fetch))?);
        let output = visible
            .iter()
            .chain([&score_field])
            .map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
            .collect();
        let output = Arc::new(limited.project(output)?);
        alias.map_or(Ok(output.clone()), |alias| self.alias(output, alias))
    }

    fn scalar_table(&mut self, expression: Expr, alias: Option<&ast::TableAlias>, with_ordinality: bool) -> Result<Arc<Relation>> {
        let name = match alias {
            Some(alias) => identifier(&alias.name).normalized(),
            None => self.expressions.ids.symbol("_expr")?,
        };
        let prefix = self.expressions.ids.symbol(&name)?;
        let columns = alias.map_or(&[][..], |alias| alias.columns.as_slice());
        let width = usize::from(with_ordinality) + 1;
        if !columns.is_empty() && columns.len() != width {
            let names = columns.iter().map(|column| identifier(column).normalized()).collect::<Vec<_>>();
            self.expressions.report.push(PlanningDiagnostic::table_projection(name, names));
            return Ok(Arc::new(Relation::empty(Schema::default())));
        }
        let value_name = match columns.first() {
            Some(column) => identifier(column).normalized(),
            None => format!("_column_{}", self.expressions.ids.allocate_symbol()?),
        };
        let mut fields = vec![self.expressions.ids.field(value_name, Some(name.clone()), expression.data_type())?];
        let mut row = vec![expression];
        if with_ordinality {
            let ordinal_name = match columns.get(1) {
                Some(column) => identifier(column).normalized(),
                None => self.expressions.ids.symbol("_ordinal")?,
            };
            fields.push(self.expressions.ids.field(ordinal_name, Some(name), LogicalType::Scalar(ScalarType::I64))?);
            row.push(Expr::Literal(Value::I64(1)));
        }
        let input = Arc::new(Relation::new(Schema::new(fields)?, RelationNode::Values { rows: vec![row] })?);
        rename_source(input, prefix)
    }

    fn list_table(
        &mut self,
        expr: Expr,
        alias: Option<&ast::TableAlias>,
        with_ordinality: bool,
        kind: ListTableKind,
    ) -> Result<Arc<Relation>> {
        let alias = alias.ok_or_else(|| error("List tables require an alias"))?;
        if !alias.columns.is_empty() && alias.columns.len() != 1 + usize::from(with_ordinality) {
            let name = identifier(&alias.name).normalized();
            let columns = alias.columns.iter().map(|column| identifier(column).normalized()).collect();
            self.expressions.report.push(PlanningDiagnostic::table_projection(name, columns));
            return Ok(Arc::new(Relation::empty(Schema::default())));
        }
        let elements = expr
            .data_type()
            .legs()
            .into_iter()
            .map(|ty| match ty.unencoded() {
                LogicalType::Nothing | LogicalType::Null => Ok(LogicalType::Null),
                LogicalType::List {
                    kind: rtdb_value::logical::ListKind::List | rtdb_value::logical::ListKind::Set | rtdb_value::logical::ListKind::FixedSizeList(_),
                    element,
                } => Ok(*element),
                _ => Ok(LogicalType::Null),
            })
            .collect::<Result<Vec<_>>>()?;
        let alias_name = identifier(&alias.name).normalized();
        let symbol = self.expressions.ids.symbol(&alias_name)?;
        let qualifier = ColumnQualifier::ScopedAlias { alias: Arc::from(alias_name), symbol: Arc::from(symbol) };
        let element_name = match alias.columns.first() {
            Some(column) => identifier(column).normalized(),
            None => self
                .expressions
                .ids
                .symbol(if kind == ListTableKind::Series { "_genseries" } else { "_unnest" })?,
        };
        let mut element = self.expressions.ids.field(element_name, None, LogicalType::join_all(&elements))?;
        element.qualifier = Some(qualifier.clone());
        element.unnamed = alias.columns.is_empty();
        let ordinality = if with_ordinality {
            let name = match alias.columns.get(1) {
                Some(column) => identifier(column).normalized(),
                None => self.expressions.ids.symbol("_ordinal")?,
            };
            let mut field = self.expressions.ids.field(name, None, LogicalType::Scalar(ScalarType::I64))?;
            field.qualifier = Some(qualifier);
            field.unnamed = alias.columns.is_empty();
            Some(field)
        } else {
            None
        };
        let element_schema = Schema::new(vec![element.clone()])?;
        let node = match kind {
            ListTableKind::Series => RelationNode::List { expr, element, page_rows: None },
            ListTableKind::Unnest => RelationNode::ColumnTable { expr, element },
        };
        let input = Arc::new(Relation::new(element_schema, node)?);
        let relation = match ordinality {
            Some(field) => Arc::new(input.with_ordinality(field, rtdb_plan::OrdinalityScope::Page)?),
            None => input,
        };
        Ok(relation)
    }

    fn alias(&mut self, input: Arc<Relation>, alias: &ast::TableAlias) -> Result<Arc<Relation>> {
        let columns = if alias.columns.is_empty() {
            None
        } else {
            Some(alias.columns.iter().map(|column| identifier(column).normalized()).collect())
        };
        self.rename(input, Some(identifier(&alias.name).normalized()), columns)
    }

    pub(super) fn rename(
        &mut self,
        input: Arc<Relation>,
        qualifier: Option<String>,
        columns: Option<Vec<String>>,
    ) -> Result<Arc<Relation>> {
        self.expressions.ids.levels(1)?;
        self.expressions.ids.columns(input.schema().len() + 1)?;
        let prefix = self.expressions.ids.symbol(qualifier.as_deref().unwrap_or("_table"))?;
        let input = match input.node() {
            RelationNode::Rename { input: previous, expressions, .. }
                if input.schema() == previous.schema()
                    && expressions
                        .iter()
                        .all(|named| matches!(&named.expr, Expr::Column { id, .. } if *id == named.field.id)) =>
            {
                Arc::clone(previous)
            }
            _ => input,
        };
        let visible = input
            .schema()
            .fields()
            .iter()
            .filter(|field| self.expressions.columns.hidden(field.id).is_none())
            .count();
        if let Some(columns) = &columns
            && columns.len() != visible
        {
            self.expressions.report.push(PlanningDiagnostic::column_count(columns.len(), visible));
            return Ok(Arc::new(Relation::empty(Schema::default())));
        }
        let mut renames = columns.as_ref().map(|columns| columns.iter());
        let mut expressions = Vec::new();
        for field in input.schema().fields() {
            let hidden = self.expressions.columns.hidden(field.id);
            let name = if hidden.is_some() {
                field.name.clone()
            } else {
                match &mut renames {
                    Some(names) => names.next().cloned().ok_or_else(|| error("A renamed column has no new name"))?,
                    None => field.name.clone(),
                }
            };
            let mut renamed = self.expressions.ids.field(name, qualifier.clone(), field.data_type.clone())?;
            renamed.unnamed = field.unnamed && (hidden.is_some() || columns.is_none());
            if let Some(hidden) = hidden {
                self.expressions.columns.hide(renamed.id, hidden);
            }
            expressions.push(NamedExpr { field: renamed, expr: field.expression() });
        }
        Ok(Arc::new(Relation::new(
            Schema::new(expressions.iter().map(|expression| expression.field.clone()).collect())?,
            RelationNode::Rename { input, prefix, expressions },
        )?))
    }
}

fn apply_join(
    input: Arc<Relation>,
    dependent: Arc<Relation>,
    kind: ApplyKind,
    arguments: Vec<(usize, Expr)>,
) -> Result<Arc<Relation>> {
    let schema = input.schema().concat(&if kind == ApplyKind::Left {
        dependent.schema().nullable()?
    } else {
        dependent.schema().clone()
    })?;
    Ok(Arc::new(Relation::new(
        schema,
        RelationNode::Apply { input, dependent, arguments, kind, output: None },
    )?))
}

fn join(left: Arc<Relation>, right: Arc<Relation>, kind: JoinKind, condition: Option<Expr>) -> Result<Arc<Relation>> {
    Ok(Arc::new(Relation::join(left, right, kind, condition)?))
}

fn rename_source(input: Arc<Relation>, prefix: String) -> Result<Arc<Relation>> {
    let schema = input.schema().clone();
    let expressions = schema
        .fields()
        .iter()
        .map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
        .collect();
    Ok(Arc::new(Relation::new(schema, RelationNode::Rename { input, prefix, expressions })?))
}

fn record_fields(record: &Expr) -> Result<RecordFields> {
    match record {
        Expr::Struct(entries) => Ok(RecordFields::Literal(entries.iter().map(|(name, _)| name.clone()).collect())),
        Expr::Parameter { index, .. } => Ok(RecordFields::Argument(*index)),
        _ => Err(error("RECORDS requires document values")),
    }
}

fn implicit_expression_label(mut syntax: &ast::Expr, expression: &Expr, schema: &Schema) -> Option<String> {
    while let ast::ExprKind::Nested(inner)
    | ast::ExprKind::Unary { op: ast::UnaryOp::Plus, expr: inner } = &syntax.kind
    {
        syntax = inner;
    }
    let column = match &syntax.kind {
        ast::ExprKind::Ident(name) => Some((name, 1)),
        ast::ExprKind::CompoundIdent(names) => names.last().map(|name| (name, names.len())),
        _ => None,
    };
    if let Some((column, parts)) = column {
        let column = identifier(column);
        if crate::expression::bare_scalar_name(&column, parts).is_some() {
            None
        } else {
            match expression {
                Expr::Column { id, .. } => schema.get(*id).filter(|field| !field.unnamed).map(|field| field.name.clone()),
                Expr::Parameter { .. } => Some(column.normalized()),
                _ => None,
            }
        }
    } else {
        match &syntax.kind {
            ast::ExprKind::Niladic(ast::NiladicFunction::User) => match expression {
                Expr::Column { id, .. } => schema.get(*id).filter(|field| !field.unnamed).map(|field| field.name.clone()),
                _ => None,
            },
            ast::ExprKind::FieldAccess { field, .. } => Some(identifier(field).normalized()),
            ast::ExprKind::Call { name, .. }
                if name
                    .parts
                    .last()
                    .is_some_and(|n| !n.quoted && n.value.eq_ignore_ascii_case("version")) =>
            {
                Some("version".into())
            }
            _ => None,
        }
    }
}

/// The expression of the output column that an integer in GROUP BY names.
fn projection_at(index: usize, projection: &[ast::SelectItem]) -> Result<&ast::Expr> {
    for (place, item) in projection.iter().enumerate() {
        let ast::SelectItem::Expr { expr, .. } = item else {
            return Err(error("A GROUP BY position cannot count past a wildcard"));
        };
        if place == index {
            return Ok(expr);
        }
    }
    Err(error("GROUP BY position is out of range"))
}

fn alias_projection<'a>(expr: &ast::Expr, projection: &'a [ast::SelectItem], input: &Schema) -> Option<&'a ast::Expr> {
    let ast::ExprKind::Ident(name) = &expr.kind else {
        return None;
    };
    let name = identifier(name);
    if input.resolve(std::slice::from_ref(&name)).is_ok() {
        return None;
    }
    projection.iter().find_map(|item| match item {
        ast::SelectItem::Expr { expr, alias: Some(alias), .. } if identifier(alias).normalized() == name.normalized() => {
            Some(expr)
        }
        _ => None,
    })
}
