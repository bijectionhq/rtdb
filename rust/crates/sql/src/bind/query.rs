use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_plan::*;
use rtdb_sql_syntax::ast;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    ordered::StructFields,
    value::Value,
}};

use crate::column_bindings::HiddenColumn;
use crate::parse::ranked_table_named;
use crate::parse_step::RankedTable;
use crate::expression::{BindQuery, ExpressionBinder, ExpressionState, ReplacementKey, Replacements, aggregate_type, expr_key, order_column};
use crate::planning_diagnostic::PlanningDiagnostic;
use crate::query_bind_step::{self, DistinctOrderMode};
use crate::attachment::{BoundWindow, DeferredExpressionInput, ExpressionAttachment, ExpressionInput, ExpressionScope, aggregate_relation};
use crate::types::ordinal;

use super::{
    BindInput, error, grammar_records, grammar_rejected, identifier, identifiers,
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

const HYBRID_RANK_CONSTANT: f64 = 60.0;

#[derive(Clone)]
enum Cte {
    Inline(Arc<Relation>),
    Materialized(Arc<MaterializedBinding>),
}

fn select_expression(item: &ast::SelectItem) -> Option<&ast::Expr> {
    match item {
        ast::SelectItem::Expr { expr, .. } => Some(expr),
        ast::SelectItem::Wildcard { .. } => None,
    }
}

fn bare_wildcard(item: &ast::SelectItem) -> Option<&ast::WildcardModifiers> {
    match item {
        ast::SelectItem::Wildcard { qualifier: None, modifiers, .. } => Some(modifiers),
        _ => None,
    }
}

struct SelectProjection<'a> {
    items: &'a [ast::SelectItem],
    group_by: &'a [ast::Expr],
    having: Option<&'a ast::Expr>,
    named_windows: &'a [ast::NamedWindow],
    distinct: bool,
}

impl<'a> SelectProjection<'a> {
    fn from_select(select: &'a ast::Select) -> Self {
        Self {
            items: &select.projection,
            group_by: &select.group_by,
            having: select.having.as_ref(),
            named_windows: &select.named_windows,
            distinct: select.distinct,
        }
    }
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

    fn valid_count(parameter: bool, digits: Option<&str>) -> bool {
        let text = query_bind_step::supplied_or(digits, "");
        query_bind_step::row_count_digits_valid(
            parameter, digits.is_some(), !text.is_empty(), text.bytes().all(|byte| byte.is_ascii_digit()),
        )
    }

    fn row_count(&mut self, expression: &ast::Expr) -> Result<Expr> {
        let parameter = matches!(expression.kind, ast::ExprKind::Parameter { .. });
        let digits = match &expression.kind {
            ast::ExprKind::Literal(ast::Literal::Number(text)) => Some(text.as_str()),
            _ => None,
        };
        if !Self::valid_count(parameter, digits) {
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
                    query_bind_step::supplied_or(
                        self.queries.input.options.parameter_types.get(index).cloned(),
                        LogicalType::Nothing,
                    ),
                )
            })
            .collect::<Vec<_>>();
        self.expressions
            .ids
            .compile_inline(
                self.queries.input.memory,
                inline.query.as_ref(),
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

    fn bind_records_register(
        types: &mut StructFields<LogicalType>, explicit: bool, name: &str, ty: LogicalType,
    ) {
        if let Some(column) = types.get_mut(name) {
            *column = column.join(&ty);
        } else if !explicit {
            types.insert(name.to_owned(), ty);
        }
    }

    fn register_record_leg(
        leg: LogicalType, types: &mut StructFields<LogicalType>, explicit: bool,
    ) -> Result<()> {
        let LogicalType::Struct(fields) = leg else { return Err(error("RECORDS requires document values")); };
        for (name, ty) in fields { Self::bind_records_register(types, explicit, &name, ty); }
        Ok(())
    }

    fn collect_record_types(expressions: &[Expr], types: &mut StructFields<LogicalType>, explicit: bool) -> Result<()> {
        for expression in expressions {
            if let Expr::Struct(fields) = expression {
                for (name, value) in fields {
                    Self::bind_records_register(types, explicit, name, value.data_type());
                }
                continue;
            }
            for leg in expression.data_type().legs() {
                Self::register_record_leg(leg, types, explicit)?;
            }
        }
        Ok(())
    }

    fn records(&mut self, mut expressions: Vec<Expr>, order: Vec<String>) -> Result<Arc<Relation>> {
        let explicit = !order.is_empty();
        let mut types: StructFields<_> = order.into_iter().map(|name| (name, LogicalType::Nothing)).collect();
        if explicit {
            for expression in &mut expressions {
                if let Expr::Struct(entries) = expression {
                    entries.retain(|(name, _)| query_bind_step::keep_record_entry(explicit, types.contains_key(name)));
                }
            }
        }
        Self::collect_record_types(&expressions, &mut types, explicit)?;
        let fields = types.iter().map(|(name, ty)| {
            self.expressions.ids.field(name.clone(), None, ty.clone().maybe())
        }).collect::<Result<Vec<_>>>()?;
        // A parameter can change the runtime type of a whole record. Keep field evaluation
        // for the entire input in that case, and for expressions that may fail or vary.
        let literals = expressions.iter().all(|expr| matches!(expr,
            Expr::Struct(entries) if entries.iter().all(|(_, value)| matches!(value, Expr::Literal(_)))
        ));
        let rows = expressions.into_iter().map(|expr| match expr {
            Expr::Struct(entries) if literals => {
                let mut row = vec![Expr::Literal(Value::Null); fields.len()];
                for (name, value) in entries {
                    let cell = types.get_index_of(&name).and_then(|index| row.get_mut(index))
                        .ok_or_else(|| error("A RECORDS column has no type"))?;
                    *cell = value;
                }
                Ok(row)
            }
            record => Ok(fields.iter().map(|field| Expr::Field {
                expr: Box::new(record.clone()), name: field.name.clone(), data_type: field.data_type.clone(),
            }).collect()),
        }).collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Relation::new(Schema::new(fields)?, RelationNode::Values { rows })?))
    }

    fn cte_request(cte: &ast::Cte) -> Result<bool> {
        use query_bind_step::CteIssue;
        query_bind_step::cte_request(cte.columns.len(), cte.materialized).map_err(|issue| match issue {
            CteIssue::Columns => unsupported("Column aliases are not supported yet"),
            CteIssue::NotMaterialized => grammar_rejected("AS NOT MATERIALIZED"),
        })
    }

    fn bind_with_ctes(
        &mut self, with: &ast::With, restore: &mut Vec<(String, Option<Cte>)>,
    ) -> Result<Vec<(bool, Arc<MaterializedBinding>)>> {
        if with.recursive {
            return Err(Anomaly::from_code(crate::errors::RECURSIVE_CTES, "Recursive CTEs are not supported yet"));
        }
        let mut bindings = Vec::new();
        for cte in &with.ctes {
            let asked = Self::cte_request(cte)?;
            let input = self.query(&cte.query)?;
            let name = identifier(&cte.alias).normalized();
            let symbol = self.expressions.ids.symbol(&name)?;
            let cte = if query_bind_step::cte_requires_materialization(asked, input.is_volatile()) {
                let binding = Arc::new(MaterializedBinding { name: symbol, relation: input });
                bindings.push((asked, Arc::clone(&binding)));
                Cte::Materialized(binding)
            } else {
                Cte::Inline(input)
            };
            let previous = self.queries.ctes.insert(name.clone(), cte);
            restore.push((name, previous));
        }
        Ok(bindings)
    }

    fn bind_query_order_by(&mut self, mut input: Arc<Relation>, expressions: &[ast::OrderByExpr]) -> Result<Arc<Relation>> {
        let schema = input.schema().clone();
        let order = expressions.iter().map(|order| {
            let column = order_column(&order.expr, schema.fields())?;
            self.expression_binder().relational_sort_expr(order, &mut input, column)
        }).collect::<Result<_>>()?;
        input = Arc::new(input.sort(order)?);
        if input.schema().len() != schema.len() {
            let projected = schema.fields().iter().map(|field| NamedExpr { expr: field.expression(), field: field.clone() });
            input = Arc::new(input.project(projected.collect())?);
        }
        Ok(input)
    }

    fn fetch_error(with_ties: bool) -> Anomaly {
        if with_ties { grammar_rejected("FETCH WITH TIES") } else { error("LIMIT and FETCH cannot both specify the row count") }
    }

    fn bind_query_limit_fetch(&mut self, input: Arc<Relation>, query: &ast::Query) -> Result<Arc<Relation>> {
        let mut fetch = query.limit.as_ref().map(|expr| self.row_count(expr)).transpose()?;
        let offset = query.offset.as_ref().map(|expr| self.row_count(expr)).transpose()?;
        if let Some(value) = &query.fetch {
            if !query_bind_step::fetch_clause_valid(value.with_ties, fetch.is_some()) {
                return Err(Self::fetch_error(value.with_ties));
            }
            let count = value.count.as_ref().map(|expr| self.row_count(expr)).transpose()?;
            fetch = Some(query_bind_step::supplied_or(count, Expr::Literal(Value::I64(1))));
        }
        if query_bind_step::needs_limit(offset.is_some(), fetch.is_some()) { Ok(Arc::new(input.limit(offset, fetch)?)) } else { Ok(input) }
    }

    fn wrap_cte_lets(
        &self,
        mut input: Arc<Relation>,
        bindings: Vec<(bool, Arc<MaterializedBinding>)>,
    ) -> Result<Arc<Relation>> {
        for (asked, binding) in bindings.into_iter().rev() {
            if !query_bind_step::cte_let_emitted(asked, self.queries.referenced.contains(&binding.name)) {
                continue;
            }
            input = Arc::new(Relation::new(input.schema().clone(), RelationNode::Let { binding, body: input })?);
        }
        Ok(input)
    }

    pub(super) fn query(&mut self, query: &ast::Query) -> Result<Arc<Relation>> {
        let Some(with) = &query.with else { return self.query_in_scope(query); };
        let mut restore = Vec::with_capacity(with.ctes.len());
        let result = self.bind_with_ctes(with, &mut restore).and_then(|bindings| {
            let input = self.query_in_scope(query)?;
            self.wrap_cte_lets(input, bindings)
        });
        for (name, previous) in restore.into_iter().rev() {
            match previous {
                Some(cte) => { self.queries.ctes.insert(name, cte); }
                None => { self.queries.ctes.remove(&name); }
            }
        }
        result
    }

    fn query_in_scope(&mut self, query: &ast::Query) -> Result<Arc<Relation>> {
        let input = self.ordered_body(&query.body, &query.order_by)?;
        self.bind_query_limit_fetch(input, query)
    }

    fn ordered_body(&mut self, body: &ast::QueryBody, order: &[ast::OrderByExpr]) -> Result<Arc<Relation>> {
        let local = query_bind_step::nonempty_order(order);
        let (input, integrated) = match body {
            ast::QueryBody::Select(select) => (self.select(select, local)?, true),
            ast::QueryBody::FromPipeline(pipeline) => (self.from_pipeline(pipeline, local)?, true),
            ast::QueryBody::Parenthesized(_) | ast::QueryBody::SetOperation { .. }
            | ast::QueryBody::Values(_) | ast::QueryBody::Records(_) | ast::QueryBody::Xtql(_) => (self.set_expr(body)?, false),
        };
        if !query_bind_step::outer_order(integrated, order.len()) { return Ok(input); }
        self.bind_query_order_by(input, order)
    }

    fn union_value_rows(schema: Schema, bound: Vec<(Arc<Relation>, Vec<Expr>)>) -> Result<Arc<Relation>> {
        let mut result = None;
        for (input, row) in bound {
            let projected = Arc::new(input.project(schema.fields().iter().cloned().zip(row).map(|(field, expr)| NamedExpr { field, expr }).collect())?);
            result = Some(match result {
                None => projected,
                Some(left) => Arc::new(Relation::new(schema.clone(), RelationNode::Set { left, right: projected, operator: SetOperator::Union, all: true })?),
            });
        }
        Ok(result.unwrap_or_else(|| Arc::new(Relation::empty(schema))))
    }

    fn bind_values_rows(&mut self, rows: &[ast::ValuesRow]) -> Result<Vec<(Arc<Relation>, Vec<Expr>)>> {
        let unit = Arc::new(Relation::unit());
        let mut bound = Vec::with_capacity(rows.len());
        for row in rows {
            let mut input = Arc::clone(&unit);
            let expressions = row.exprs().iter().map(|expr| self.expression_binder().relational_expr(expr, &mut input, &BTreeMap::new())).collect::<Result<Vec<_>>>()?;
            bound.push((input, expressions));
        }
        Ok(bound)
    }

    fn values_fields(&mut self, bound: &[(Arc<Relation>, Vec<Expr>)], width: usize) -> Result<Vec<Field>> {
        let mut types = Vec::new();
        (0..width).map(|index| {
            types.clear();
            for (_, row) in bound {
                let ty = row.get(index).ok_or_else(|| error("A VALUES row is short of a column"))?.data_type();
                if matches!(ty, LogicalType::Scalar(_) | LogicalType::Null) && types.last() == Some(&ty) { continue; }
                types.push(ty);
            }
            let ty = match types.as_slice() {
                [ty] if matches!(ty, LogicalType::Scalar(_) | LogicalType::Null) => ty.clone(),
                _ => LogicalType::join_all(&types),
            };
            self.expressions.ids.field(format!("_column_{}", index + 1), None, ty)
        }).collect()
    }

    fn is_unit_values(input: &Relation) -> bool {
        let RelationNode::Values { rows } = input.node() else { return false };
        query_bind_step::unit_values(input.schema().is_empty(), rows.len(), rows.first().is_some_and(Vec::is_empty))
    }

    fn values_width(bound: &[(Arc<Relation>, Vec<Expr>)]) -> Result<usize> {
        let width = bound.first().map_or(0, |(_, row)| row.len());
        if let Some((_, row)) = bound.iter().find(|(_, row)| query_bind_step::row_width_differs(row.len(), width)) {
            return Err(error(format!("Column count mismatch: expected {width}, given {}", row.len())));
        }
        Ok(width)
    }

    fn values(&mut self, rows: &[ast::ValuesRow]) -> Result<Arc<Relation>> {
        let prefix = self.expressions.ids.symbol("xt.values")?;
        let bound = self.bind_values_rows(rows)?;
        let width = Self::values_width(&bound)?;
        let schema = Schema::new(self.values_fields(&bound, width)?)?;
        if bound.iter().all(|(input, _)| Self::is_unit_values(input)) {
            let rows = bound.into_iter().map(|(_, row)| row).collect();
            return rename_source(Arc::new(Relation::new(schema, RelationNode::Values { rows })?), prefix);
        }
        rename_source(Self::union_value_rows(schema, bound)?, prefix)
    }

    fn bind_set_operation(
        &mut self,
        left: &ast::QueryBody,
        op: &ast::SetOperator,
        all: bool,
        right: &ast::QueryBody,
    ) -> Result<Arc<Relation>> {
        let left = self.ordered_body(left, &[])?;
        let right = self.ordered_body(right, &[])?;
        if !query_bind_step::set_op_widths_match(left.schema().len(), right.schema().len()) {
            return Err(error("Set inputs have different column counts"));
        }
        let fields = left.schema().fields().iter().zip(right.schema().fields()).map(|(left, right)| {
            self.expressions.ids.field(left.name.clone(), None, left.data_type.join(&right.data_type))
        }).collect::<Result<_>>()?;
        let operator = match op {
            ast::SetOperator::Union => SetOperator::Union,
            ast::SetOperator::Intersect => SetOperator::Intersect,
            ast::SetOperator::Except => SetOperator::Except,
        };
        Ok(Arc::new(Relation::new(Schema::new(fields)?, RelationNode::Set { left, right, operator, all })?))
    }

    fn set_expr(&mut self, set: &ast::QueryBody) -> Result<Arc<Relation>> {
        match set {
            ast::QueryBody::Parenthesized(query) => {
                if !query_bind_step::nested_query_allowed(query.with.is_some()) {
                    return Err(grammar_rejected("WITH inside a parenthesised query body"));
                }
                self.query(query)
            }
            ast::QueryBody::SetOperation { left, op, all, right, .. } => self.bind_set_operation(left, op, *all, right),
            _ => self.bind_query_data(set),
        }
    }

    fn bind_query_data(&mut self, set: &ast::QueryBody) -> Result<Arc<Relation>> {
        match set {
            ast::QueryBody::Values(values) => self.values(&values.rows),
            ast::QueryBody::Records(records) => self.records_query(records),
            ast::QueryBody::Xtql(xtql) => self.inline_xtql(xtql),
            _ => Err(Anomaly::from_code(crate::errors::INVALID_QUERY_PLAN, "Expected a query data source")),
        }
    }

    fn select(&mut self, select: &ast::Select, order_by: Option<&[ast::OrderByExpr]>) -> Result<Arc<Relation>> {
        let mut input = self.table_input(&select.from)?;
        if let Some(predicate) = &select.selection {
            input = self.bind_filter(input, predicate)?;
        }
        self.select_projection(input, SelectProjection::from_select(select), order_by)
    }

    fn from_pipeline(&mut self, pipeline: &ast::FromPipeline, order_by: Option<&[ast::OrderByExpr]>) -> Result<Arc<Relation>> {
        let input = self.table_input(&pipeline.from)?;
        let first_projection = pipeline.tails.iter().position(|tail| matches!(tail, ast::FromPipelineTail::Select(_)));
        if let Some(boundary) = query_bind_step::pipeline_split_boundary(first_projection, pipeline.tails.len()) {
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
                    let (last, order) = query_bind_step::tail_order(index, tails.len(), order_by);
                    input = self.select_projection(input, SelectProjection::from_select(select), order)?;
                    if last { return Ok(input); }
                }
            }
        }
        self.project_pipeline_wildcard(input, order_by)
    }

    fn project_pipeline_wildcard(
        &mut self, input: Arc<Relation>, order_by: Option<&[ast::OrderByExpr]>,
    ) -> Result<Arc<Relation>> {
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
            input = if query_bind_step::omit_unit_join(arguments.len(), Self::is_unit_values(&input)) {
                right
            } else {
                self.cross_join_from(input, right, arguments)?
            };
        }
        Ok(input)
    }

    fn bind_filter(&mut self, mut input: Arc<Relation>, predicate: &ast::Expr) -> Result<Arc<Relation>> {
        let predicate = self.expression_binder().relational_expr(predicate, &mut input, &BTreeMap::new())?;
        Ok(Arc::new(input.filter(predicate)?))
    }

    fn validate_returning_expr(expr: &ast::Expr) -> Result<()> {
        let mut aggregates = Vec::new();
        crate::expression::aggregate_calls(expr, &mut aggregates)?;
        let mut windows = Vec::new();
        crate::expression::window_calls(expr, &mut windows);
        if !query_bind_step::returning_outer_valid(aggregates.len(), windows.len()) {
            return Err(error("RETURNING cannot contain an aggregate or window function at its outer level"));
        }
        Ok(())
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
        for expr in items.iter().filter_map(select_expression) {
            Self::validate_returning_expr(expr)?;
        }
        let select = SelectProjection { items, group_by: &[], having: None, named_windows: &[], distinct: false };
        let (expressions, _) = self.select_outputs(
            &select, None, &mut ExpressionInput::Relational(&mut input), &mut BTreeMap::new(),
        )?;
        let schema = Schema::new(expressions.iter().map(|named| named.field.clone()).collect())?;
        let input = Arc::new(input.extend(expressions)?);
        Ok((input, Some(rtdb_plan::Returning { schema, source_columns })))
    }

    fn partition_grouping_sets(groups: &[ast::Expr]) -> (bool, Vec<&ast::Expr>) {
        let is_empty = |group: &ast::Expr| matches!(&group.kind, ast::ExprKind::Tuple(elements) if elements.is_empty());
        let empty_grouping_set = groups.iter().any(is_empty);
        let kept = groups.iter().filter(|group| !is_empty(group)).collect();
        (empty_grouping_set, kept)
    }

    fn deduplicate_aggregates(calls: &mut Vec<(rtdb_sql_syntax::Span, ast::Expr)>) {
        let mut spans = BTreeSet::new();
        calls.retain(|(span, _)| spans.insert(*span));
    }

    fn collect_select_aggregates(
        &mut self,
        select: &SelectProjection<'_>,
        order_by: Option<&[ast::OrderByExpr]>,
    ) -> Result<Vec<(rtdb_sql_syntax::Span, ast::Expr)>> {
        let mut aggregate_calls = Vec::new();
        for expr in select.items.iter().filter_map(select_expression).chain(select.having) {
            crate::expression::aggregate_calls(expr, &mut aggregate_calls)?;
            self.expressions.report.aggregate_notices(expr);
        }
        let definitions = crate::window::NamedWindows::resolve(select.named_windows)?;
        for call in crate::window::select_calls(select.items, order_by) {
            definitions.aggregate_calls(call, &mut aggregate_calls)?;
        }
        Self::deduplicate_aggregates(&mut aggregate_calls);
        Ok(aggregate_calls)
    }

    fn resolve_group_exprs<'a>(
        groups: &[&'a ast::Expr],
        projection: &'a [ast::SelectItem],
        schema: &Schema,
    ) -> Result<Vec<&'a ast::Expr>> {
        groups
            .iter()
            .map(|&group| match ordinal(group)? {
                Some(index) => projection_at(index, projection),
                None => Ok(alias_projection(group, projection, schema).unwrap_or(group)),
            })
            .collect()
    }

    fn bind_single_group_expr(
        &mut self,
        index: usize,
        group: &ast::Expr,
        input: &mut Arc<Relation>,
        named_groups: &mut Vec<NamedExpr>,
        replacements: &mut Replacements,
    ) -> Result<()> {
        let key = expr_key(self.expressions.source(), group);
        let expr = self.expression_binder().relational_expr(group, input, &BTreeMap::new())?;
        if let Some(existing) = named_groups.iter().find(|named: &&NamedExpr| named.expr == expr) {
            replacements.insert(ReplacementKey::Expression(key), existing.field.clone());
            return Ok(());
        }
        let source = source_field(&expr, input.schema());
        let label = implicit_expression_label(group, &expr, input.schema());
        let (name, unnamed) = match query_bind_step::group_label(label, index) {
            query_bind_step::GroupLabel::Named(name) => (name, false),
            query_bind_step::GroupLabel::Generated(position) => (format!("_column_{position}"), true),
        };
        let mut field = self.expressions.ids.field(name, None, expr.data_type())?;
        field.qualifier = source.and_then(|field| field.qualifier.clone());
        field.unnamed = unnamed;
        replacements.insert(ReplacementKey::Expression(key), field.clone());
        named_groups.push(NamedExpr { field, expr });
        Ok(())
    }

    fn bind_group_by_exprs(
        &mut self,
        groups: &[&ast::Expr],
        input: &mut Arc<Relation>,
        replacements: &mut Replacements,
    ) -> Result<Vec<NamedExpr>> {
        let mut named_groups = Vec::new();
        for (index, &group) in groups.iter().enumerate() {
            self.bind_single_group_expr(index, group, input, &mut named_groups, replacements)?;
        }
        let position = |named: &NamedExpr| match &named.expr {
            Expr::Column { id, .. } => query_bind_step::group_position(input.schema().fields().iter().position(|field| field.id == *id)),
            _ => query_bind_step::group_position(None),
        };
        named_groups.sort_by_key(|named| position(named));
        Ok(named_groups)
    }

    fn bind_aggregate_exprs(
        &mut self,
        aggregate_calls: Vec<(rtdb_sql_syntax::Span, ast::Expr)>,
        inferred: bool,
        input: &mut Arc<Relation>,
        replacements: &mut Replacements,
    ) -> Result<Vec<AggregateExpr>> {
        let mut aggregates = Vec::new();
        for (key, function) in aggregate_calls {
            let aggregate = self.expression_binder().aggregate(&function, input, aggregates.len())?;
            replacements.insert(ReplacementKey::Aggregate(key), aggregate.field.clone());
            aggregates.push(aggregate);
        }
        if query_bind_step::select_needs_having_count_star(inferred, aggregates.is_empty()) {
            let function = AggregateFunction::CountStar;
            let data_type = aggregate_type(&function, &LogicalType::Nothing)?;
            let field = self.expressions.ids.field("_aggregate_0", None, data_type)?;
            aggregates.push(AggregateExpr { field, function, argument: None, distinct: false, filter: None, order_by: Vec::new() });
        }
        Ok(aggregates)
    }

    fn run_inferred_group_select(
        &mut self,
        input: Arc<Relation>,
        source: Schema,
        aggregates: Vec<AggregateExpr>,
        select: &SelectProjection<'_>,
        order_by: Option<&[ast::OrderByExpr]>,
        replacements: &mut Replacements,
    ) -> Result<(Arc<Relation>, Vec<NamedExpr>, BTreeSet<String>)> {
        let aggregate_fields = aggregates.iter().map(|aggregate| aggregate.field.clone()).collect();
        for aggregate in &aggregates {
            self.expressions.columns.hide(aggregate.field.id, HiddenColumn::Internal);
        }
        let mut deferred = DeferredExpressionInput::new(source.concat(&Schema::new(aggregate_fields)?)?);
        let ((projected, names), demand) = self.with_inferred_group_scope(&source, |context| {
            context.select_outputs(select, order_by, &mut ExpressionInput::Deferred(&mut deferred), replacements)
        })?;
        let keys = source.fields().iter().filter(|field| demand.contains(&field.id))
            .map(|field| NamedExpr { field: field.clone(), expr: field.expression() }).collect();
        let grouped = aggregate_relation(input, keys, aggregates)?;
        Ok((deferred.bind(grouped)?, projected, names))
    }

    fn run_explicit_group_select(
        &mut self,
        mut input: Arc<Relation>,
        named_groups: Vec<NamedExpr>,
        aggregates: Vec<AggregateExpr>,
        empty_grouping_set: bool,
        grouped_source: Option<&Schema>,
        select: &SelectProjection<'_>,
        order_by: Option<&[ast::OrderByExpr]>,
        replacements: &mut Replacements,
    ) -> Result<(Arc<Relation>, Vec<NamedExpr>, BTreeSet<String>)> {
        if !named_groups.is_empty() || !aggregates.is_empty() || empty_grouping_set {
            input = aggregate_relation(input, named_groups, aggregates)?;
        }
        let mut expression_input = match grouped_source {
            Some(source) => ExpressionInput::Grouped { input: &mut input, source },
            None => ExpressionInput::Relational(&mut input),
        };
        let (projected, names) = self.select_outputs(select, order_by, &mut expression_input, replacements)?;
        Ok((input, projected, names))
    }

    fn bind_select_order_item(
        &mut self,
        expression: &ast::OrderByExpr,
        fields: &[Field],
        grouped_source: Option<&Schema>,
        input: &mut Arc<Relation>,
        order_replacements: &Replacements,
    ) -> Result<SortExpr> {
        let mut aggregates = Vec::new();
        crate::expression::aggregate_calls(&expression.expr, &mut aggregates)?;
        if !aggregates.is_empty() {
            return Err(error("Aggregate functions are not allowed directly in ORDER BY"));
        }
        let expr = if let Some(column) = order_column(&expression.expr, fields)? {
            column
        } else {
            let mut expression_input = match grouped_source {
                Some(source) => ExpressionInput::Grouped { input, source },
                None => ExpressionInput::Relational(input),
            };
            self.expression_binder().expr_bound(&expression.expr, &mut expression_input, order_replacements)?
        };
        let (descending, nulls_first) = crate::sql_step::sort_flags(expression.descending, expression.nulls_first);
        Ok(SortExpr { expr, descending, nulls_first })
    }

    fn prepare_select_order_context(
        &self,
        input: Arc<Relation>,
        projected: Vec<NamedExpr>,
        names: &BTreeSet<String>,
        groups: &[&ast::Expr],
        replacements: &Replacements,
    ) -> Result<(Arc<Relation>, Vec<Field>, Replacements)> {
        let fields = projected.iter().map(|projection| projection.field.clone()).collect::<Vec<_>>();
        let mut retained = input.schema().fields().iter().map(|field| {
            let mut output = field.clone();
            if names.contains(&field.name) { output.qualified_only = true; }
            NamedExpr { field: output, expr: field.expression() }
        }).collect::<Vec<_>>();
        retained.extend(projected);
        let input = Arc::new(input.project(retained)?);
        let mut order_replacements = replacements.clone();
        for &group in groups {
            if crate::expression::references_unqualified_names(group, names) {
                order_replacements.remove(&ReplacementKey::Expression(expr_key(self.expressions.source(), group)));
            }
        }
        Ok((input, fields, order_replacements))
    }

    fn projected_sort(expr: &Expr, fields: &[Field]) -> bool {
        match expr {
            Expr::Column { id, .. } => fields.iter().any(|field| field.id == *id),
            _ => false,
        }
    }

    fn apply_select_order_by(
        &mut self,
        input: Arc<Relation>,
        projected: Vec<NamedExpr>,
        names: &BTreeSet<String>,
        groups: &[&ast::Expr],
        grouped_source: Option<&Schema>,
        replacements: &Replacements,
        expressions: &[ast::OrderByExpr],
        mut distinct: bool,
    ) -> Result<(Arc<Relation>, bool)> {
        let (mut input, fields, order_replacements) =
            self.prepare_select_order_context(input, projected, names, groups, replacements)?;
        let order = expressions.iter().map(|expr| {
            self.bind_select_order_item(expr, &fields, grouped_source, &mut input, &order_replacements)
        }).collect::<Result<Vec<_>>>()?;
        let order_uses_projection = order.iter().all(|sort| Self::projected_sort(&sort.expr, &fields));
        let output = fields.into_iter().map(|field| NamedExpr { expr: field.expression(), field }).collect();
        match query_bind_step::distinct_order_mode(distinct, order_uses_projection) {
            DistinctOrderMode::DistinctBeforeSort => {
                input = Arc::new(input.project(output)?);
                input = Arc::new(Relation::new(input.schema().clone(), RelationNode::Distinct { input })?);
                input = Arc::new(input.sort(order)?);
                distinct = false;
            }
            DistinctOrderMode::SortBeforeDistinct => {
                input = Arc::new(input.sort(order)?);
                input = Arc::new(input.project(output)?);
            }
        }
        Ok((input, distinct))
    }

    fn select_projection(
        &mut self,
        mut input: Arc<Relation>,
        select: SelectProjection<'_>,
        order_by: Option<&[ast::OrderByExpr]>,
    ) -> Result<Arc<Relation>> {
        let (empty_grouping_set, groups) = Self::partition_grouping_sets(select.group_by);
        let aggregate_calls = self.collect_select_aggregates(&select, order_by)?;
        let inferred = query_bind_step::select_inferred_group_scope(
            groups.is_empty(), empty_grouping_set, !aggregate_calls.is_empty(), select.having.is_some(),
        );
        let inferred_scope = query_bind_step::grouped_source(inferred, input.schema()).cloned();
        let mut replacements = BTreeMap::new();
        let groups = Self::resolve_group_exprs(&groups, select.items, input.schema())?;
        let named_groups = self.bind_group_by_exprs(&groups, &mut input, &mut replacements)?;
        let aggregates = self.bind_aggregate_exprs(aggregate_calls, inferred_scope.is_some(), &mut input, &mut replacements)?;
        let grouped_source = query_bind_step::grouped_source(!named_groups.is_empty(), input.schema()).cloned();
        let (input, projected, names) = if let Some(source) = inferred_scope {
            self.run_inferred_group_select(input, source, aggregates, &select, order_by, &mut replacements)?
        } else {
            self.run_explicit_group_select(input, named_groups, aggregates, empty_grouping_set, grouped_source.as_ref(), &select, order_by, &mut replacements)?
        };
        let (input, distinct) = if let Some(expressions) = order_by {
            self.apply_select_order_by(input, projected, &names, &groups, grouped_source.as_ref(), &replacements, expressions, select.distinct)?
        } else {
            (Arc::new(input.project(projected)?), select.distinct)
        };
        Self::finish_projection(input, distinct, empty_grouping_set)
    }

    fn finish_projection(mut input: Arc<Relation>, distinct: bool, empty_grouping_set: bool) -> Result<Arc<Relation>> {
        if distinct {
            input = Arc::new(Relation::new(input.schema().clone(), RelationNode::Distinct { input })?);
        }
        if empty_grouping_set {
            return Err(Anomaly::from_code(crate::errors::INVALID_QUERY_PLAN, "internal error conforming query plan"));
        }
        Ok(input)
    }

    fn append_window(bound: &mut Vec<BoundWindow>, window: BoundWindow) {
        match bound.last_mut() {
            Some(group) => if let Err(window) = group.try_append(window) { bound.push(window); },
            None => bound.push(window),
        }
    }

    fn bind_select_windows(
        &mut self,
        select: &SelectProjection<'_>,
        order_by: Option<&[ast::OrderByExpr]>,
        input: &mut ExpressionInput<'_>,
        replacements: &mut Replacements,
    ) -> Result<()> {
        let definitions = crate::window::NamedWindows::resolve(select.named_windows)?;
        let mut bound: Vec<BoundWindow> = Vec::new();
        for function in crate::window::select_calls(select.items, order_by) {
            let (field, window) =
                crate::window::bind_window(&mut self.expression_binder(), input, function, replacements, &definitions)?;
            replacements.insert(ReplacementKey::Window(function.span), field);
            Self::append_window(&mut bound, window);
        }
        for window in bound {
            input.attach(ExpressionAttachment::Window(window))?;
        }
        Ok(())
    }

    fn bind_select_expr_item(
        &mut self,
        index: usize,
        expr: &ast::Expr,
        alias: Option<&ast::Ident>,
        input: &mut ExpressionInput<'_>,
        replacements: &mut Replacements,
    ) -> Result<NamedExpr> {
        let expression = self.expression_binder().projected_expr(expr, input, replacements)?;
        let name = match alias {
            Some(alias) => identifier(alias).normalized(),
            None => implicit_expression_label(expr, &expression, input.relational_schema()?).unwrap_or_else(|| format!("_column_{}", index + 1)),
        };
        Ok(NamedExpr { field: self.expressions.ids.field(name, None, expression.data_type())?, expr: expression })
    }

    fn bind_explicit_select_items(
        &mut self,
        projection: &[ast::SelectItem],
        input: &mut ExpressionInput<'_>,
        replacements: &mut Replacements,
    ) -> Result<Vec<NamedExpr>> {
        let mut projected = Vec::new();
        let mut index = 0;
        for item in projection {
            match item {
                ast::SelectItem::Expr { expr, alias, .. } => projected.push(self.bind_select_expr_item(index, expr, alias.as_ref(), input, replacements)?),
                ast::SelectItem::Wildcard { qualifier: Some(qualifier), modifiers, .. } => {
                    projected.extend(self.expand_wildcard(input.relational_schema()?, Some(qualifier), modifiers, &BTreeSet::new())?);
                }
                ast::SelectItem::Wildcard { qualifier: None, .. } => continue,
            }
            index += 1;
        }
        Ok(projected)
    }

    fn apply_unqualified_wildcard(
        &mut self,
        projection: &[ast::SelectItem],
        input: &ExpressionInput<'_>,
        mut projected: Vec<NamedExpr>,
    ) -> Result<Vec<NamedExpr>> {
        let wildcards = projection.iter().enumerate()
            .filter_map(|(index, item)| bare_wildcard(item).map(|modifiers| (index, modifiers)))
            .collect::<Vec<_>>();
        if let Some((index, modifiers)) = wildcards.first() {
            if !query_bind_step::unqualified_wildcard_valid(wildcards.len(), *index, projection.len()) {
                return Err(error("Unqualified wildcard must occur once, at the beginning or end of the projection"));
            }
            let explicit_names = projected.iter().map(|projection| projection.field.name.clone()).collect::<BTreeSet<_>>();
            let mut expanded = self.expand_wildcard(input.relational_schema()?, None, modifiers, &explicit_names)?;
            expanded.extend(projected);
            projected = expanded;
        }
        Ok(projected)
    }

    fn check_unique_projection_names(projected: &[NamedExpr]) -> Result<BTreeSet<String>> {
        let mut names = BTreeSet::new();
        for projection in projected {
            if !names.insert(projection.field.name.clone()) {
                return Err(error(format!("Duplicate column projection: {}", projection.field.name)));
            }
        }
        Ok(names)
    }

    fn select_outputs(
        &mut self,
        select: &SelectProjection<'_>,
        order_by: Option<&[ast::OrderByExpr]>,
        input: &mut ExpressionInput<'_>,
        replacements: &mut Replacements,
    ) -> Result<(Vec<NamedExpr>, BTreeSet<String>)> {
        if let Some(having) = select.having {
            let predicate = self.expression_binder().expr_bound(having, input, replacements)?;
            input.attach(ExpressionAttachment::Filter(predicate))?;
        }
        self.bind_select_windows(select, order_by, input, replacements)?;
        let projected = self.bind_explicit_select_items(select.items, input, replacements)?;
        let projected = self.apply_unqualified_wildcard(select.items, input, projected)?;
        let names = Self::check_unique_projection_names(&projected)?;
        Ok((projected, names))
    }

    fn wildcard_rename_map(
        &mut self,
        schema: &Schema,
        qualifier_name: Option<&String>,
        modifiers: &ast::WildcardModifiers,
    ) -> Result<BTreeMap<ColumnId, String>> {
        let mut rename_map = BTreeMap::new();
        for (old, new) in &modifiers.rename {
            let mut lookup = identifiers(old);
            if let Some(qualifier) = qualifier_name { lookup.insert(0, Identifier::quoted(qualifier)); }
            if let Some(id) = self.expressions.columns.wildcard_source_id(&lookup, schema)? {
                rename_map.insert(id, identifier(new).normalized());
            }
        }
        Ok(rename_map)
    }

    fn parse_wildcard_qualifier(qualifier: Option<&ast::ObjectName>) -> Result<Option<String>> {
        match qualifier {
            Some(q) => {
                let parts = identifiers(q);
                let [single] = parts.as_slice() else { return Err(error("Qualified wildcard requires a single table or alias name")); };
                Ok(Some(single.normalized()))
            }
            None => Ok(None),
        }
    }

    fn expand_wildcard(
        &mut self,
        schema: &Schema,
        qualifier: Option<&ast::ObjectName>,
        modifiers: &ast::WildcardModifiers,
        explicit_names: &BTreeSet<String>,
    ) -> Result<Vec<NamedExpr>> {
        let qualifier_name = Self::parse_wildcard_qualifier(qualifier)?;
        let mut excludes = explicit_names.clone();
        for col in &modifiers.exclude { excludes.insert(identifier(col).normalized()); }
        let mut rename_map = self.wildcard_rename_map(schema, qualifier_name.as_ref(), modifiers)?;
        let columns = self.expressions.columns.wildcard_columns(schema, qualifier_name.as_deref(), &excludes, &mut self.expressions.ids)?;
        if let Some(qualifier) = query_bind_step::missing_qualifier(qualifier_name.as_ref(), columns.len()) {
            return Err(error(format!("Table not found for qualified wildcard: {qualifier}")));
        }
        columns.into_iter().enumerate().map(|(index, (field, expr))| {
            let rename = rename_map.remove(&field.id);
            let name = match query_bind_step::wildcard_label(rename.as_ref(), field.unnamed, &field.name) {
                Some(name) => name.clone(),
                None => format!("_column_{}", index + 1),
            };
            Ok(NamedExpr { field: self.expressions.ids.field(name, None, field.data_type.clone())?, expr })
        }).collect()
    }

    fn join_kind_from_ast(kind: ast::JoinKind) -> JoinKind {
        match kind {
            ast::JoinKind::Inner => JoinKind::Inner,
            ast::JoinKind::Left => JoinKind::Left,
            ast::JoinKind::Right => JoinKind::Right,
            ast::JoinKind::Full => JoinKind::Full,
            ast::JoinKind::Cross => JoinKind::Cross,
        }
    }

    fn common_join_columns(&self, left: &Relation, right: &Relation, joined: &ast::Join) -> Option<BTreeSet<String>> {
        if joined.natural {
            let names = |input: &Relation| {
                input.schema().fields().iter().filter(|field| self.expressions.columns.hidden(field.id).is_none())
                    .map(|field| field.name.clone()).collect::<BTreeSet<_>>()
            };
            Some(names(left).intersection(&names(right)).cloned().collect())
        } else if let ast::JoinConstraint::Using(names) = &joined.constraint {
            Some(names.iter().map(|n| identifier(n).normalized()).collect())
        } else {
            None
        }
    }

    fn build_common_join_predicate(
        &mut self,
        left: &Relation,
        right: &Relation,
        common: &BTreeSet<String>,
        arguments: &mut Vec<(usize, Expr)>,
    ) -> Result<Expr> {
        let predicates = common.iter().map(|name| {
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
        }).collect::<Result<Vec<_>>>()?;
        Ok(predicates.into_iter().reduce(|l, r| Expr::binary(BinaryOp::And, l, r)).unwrap_or(Expr::Literal(Value::Bool(true))))
    }

    fn build_common_join_projections(
        &mut self,
        joined_rel: &Relation,
        qualified_only: &BTreeSet<ColumnId>,
        merged: Vec<(String, ColumnId, ColumnId)>,
    ) -> Result<Vec<NamedExpr>> {
        let mut projections = joined_rel.schema().fields().iter().map(|field| {
            let mut output = field.clone();
            if qualified_only.contains(&field.id) { output.qualified_only = true; }
            NamedExpr { field: output, expr: field.expression() }
        }).collect::<Vec<_>>();
        for (name, left_id, right_id) in merged {
            let sides = [left_id, right_id].into_iter()
                .map(|id| joined_rel.schema().get(id).map(Field::expression))
                .collect::<Option<Vec<_>>>().ok_or_else(|| error("Joined column is unavailable"))?;
            let expr = Expr::Coalesce(sides);
            let field = self.expressions.ids.field(name, None, expr.data_type())?;
            self.expressions.columns.hide(field.id, HiddenColumn::ExplicitOnly);
            projections.push(NamedExpr { field, expr });
        }
        Ok(projections)
    }

    fn full_join_merged_columns(left: &Relation, right: &Relation, common: &BTreeSet<String>) -> Result<Vec<(String, ColumnId, ColumnId)>> {
        common.iter().map(|name| {
            let names = [Identifier::quoted(name)];
            Ok((name.clone(), left.schema().resolve(&names)?.id, right.schema().resolve(&names)?.id))
        }).collect()
    }

    fn qualify_common(
        left: &Relation, right: &Relation, common: &BTreeSet<String>, sides: query_bind_step::CommonSides,
    ) -> BTreeSet<ColumnId> {
        use query_bind_step::CommonSides;
        let named = |input: &Relation| input.schema().fields().iter()
            .filter(|f| common.contains(&f.name)).map(|f| f.id).collect::<BTreeSet<_>>();
        match sides {
            CommonSides::Left => named(left),
            CommonSides::Both => named(left).union(&named(right)).copied().collect(),
            CommonSides::Right => named(right),
        }
    }

    fn join_apply_kind(kind: JoinKind, count: usize) -> Option<ApplyKind> {
        query_bind_step::captured_join(count, kind == JoinKind::Left, ApplyKind::Left, ApplyKind::Inner)
    }

    fn apply_common_join(
        &mut self,
        left: Arc<Relation>,
        right: Arc<Relation>,
        kind: JoinKind,
        common: BTreeSet<String>,
        mut arguments: Vec<(usize, Expr)>,
    ) -> Result<Arc<Relation>> {
        let predicate = self.build_common_join_predicate(&left, &right, &common, &mut arguments)?;
        let sides = query_bind_step::common_sides(kind == JoinKind::Right, kind == JoinKind::Full);
        let qualified_only = Self::qualify_common(&left, &right, &common, sides);
        let merged = if sides == query_bind_step::CommonSides::Both {
            Self::full_join_merged_columns(&left, &right, &common)?
        } else { Vec::new() };
        let joined_rel = match Self::join_apply_kind(kind, arguments.len()) {
            None => join(left, right, kind, Some(predicate))?,
            Some(apply) => apply_join(left, Arc::new(right.filter(predicate)?), apply, arguments)?,
        };
        let projections = self.build_common_join_projections(&joined_rel, &qualified_only, merged)?;
        Ok(Arc::new(joined_rel.project(projections)?))
    }

    fn reorder_right_apply_join(joined_rel: Arc<Relation>, original_order: Vec<ColumnId>) -> Result<Arc<Relation>> {
        let expressions = original_order.into_iter().map(|id| {
            let field = joined_rel.schema().get(id).cloned().ok_or_else(|| error("Joined column is unavailable"))?;
            Ok(NamedExpr { expr: field.expression(), field })
        }).collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(joined_rel.project(expressions)?))
    }

    fn bind_correlated_on_join(
        &mut self,
        left: Arc<Relation>,
        right: Arc<Relation>,
        kind: JoinKind,
        schema: &Schema,
        predicate: &ast::Expr,
        mut arguments: Vec<(usize, Expr)>,
    ) -> Result<Arc<Relation>> {
        let (outer, mut dependent, apply, reorder) = query_bind_step::correlated_inputs(
            kind == JoinKind::Inner, kind == JoinKind::Left, kind == JoinKind::Right,
            left, right, ApplyKind::Inner, ApplyKind::Left,
        ).ok_or_else(|| unsupported("Subqueries in FULL OUTER JOIN conditions"))?;
        crate::expression::reject_ambiguous_columns(predicate, schema)?;
        let original_order = schema.fields().iter().map(|field| field.id).collect::<Vec<_>>();
        let fields = dependent.schema().fields().to_vec();
        self.expressions.columns.push_correlated(outer.schema().clone(), None);
        let predicate = self.expression_binder().relational_expr(predicate, &mut dependent, &BTreeMap::new());
        arguments.extend(self.expressions.columns.take_captures("Join correlation scope is unavailable")?);
        dependent = Arc::new(dependent.filter(predicate?)?);
        dependent = Arc::new(dependent.project(fields.into_iter().map(|field| NamedExpr { expr: field.expression(), field }).collect())?);
        let joined_rel = apply_join(outer, dependent, apply, arguments)?;
        if reorder { Self::reorder_right_apply_join(joined_rel, original_order) } else { Ok(joined_rel) }
    }

    fn bind_plain_join(
        &mut self,
        left: Arc<Relation>,
        right: Arc<Relation>,
        kind: JoinKind,
        schema: &Schema,
        constraint: &ast::JoinConstraint,
        arguments: Vec<(usize, Expr)>,
    ) -> Result<Arc<Relation>> {
        let condition = self.join_condition(constraint, schema)?;
        if kind == JoinKind::Cross { return self.cross_join_from(left, right, arguments); }
        match Self::join_apply_kind(kind, arguments.len()) {
            None => join(left, right, kind, condition),
            Some(apply) => apply_join(left, right, apply, arguments),
        }
    }

    fn join_condition(&mut self, constraint: &ast::JoinConstraint, schema: &Schema) -> Result<Option<Expr>> {
        Ok(match constraint {
            ast::JoinConstraint::On(expr) => Some(self.expression_binder().expr(expr, schema, &BTreeMap::new())?),
            ast::JoinConstraint::None => None,
            ast::JoinConstraint::Using(_) => return Err(error("Named join constraint was not lowered")),
        })
    }

    fn bind_join_rhs(
        &mut self,
        left: &Relation,
        joined: &ast::Join,
        kind: JoinKind,
        lateral_start: usize,
    ) -> Result<(Arc<Relation>, Vec<(usize, Expr)>)> {
        let (right, arguments) = self.from_scope(left.schema().clone(), |context, start| {
            let start = if kind == JoinKind::Cross || joined.natural { start } else { lateral_start };
            context.table_for(&joined.relation, TablePurpose::Query, start)
        })?;
        if !query_bind_step::lateral_join_kind_allowed(!arguments.is_empty(), matches!(kind, JoinKind::Right | JoinKind::Full)) {
            return Err(unsupported("Correlated LATERAL in RIGHT or FULL OUTER JOIN"));
        }
        Ok((right, arguments))
    }

    fn bind_single_join(&mut self, left: Arc<Relation>, joined: &ast::Join, lateral_start: usize) -> Result<Arc<Relation>> {
        let kind = Self::join_kind_from_ast(joined.kind);
        let (right, arguments) = self.bind_join_rhs(&left, joined, kind, lateral_start)?;
        let schema = left.schema().concat(right.schema())?;
        if let Some(common) = self.common_join_columns(&left, &right, joined) {
            return self.apply_common_join(left, right, kind, common, arguments);
        }
        if let ast::JoinConstraint::On(predicate) = &joined.constraint && query_bind_step::correlate_on(arguments.len(), || crate::subquery::contains_subquery(predicate)) {
            return self.bind_correlated_on_join(left, right, kind, &schema, predicate, arguments);
        }
        self.bind_plain_join(left, right, kind, &schema, &joined.constraint, arguments)
    }

    fn joined_table(&mut self, table: &ast::TableWithJoins, lateral_start: usize) -> Result<Arc<Relation>> {
        let mut left = self.table_for(&table.relation, TablePurpose::Query, lateral_start)?;
        for joined in &table.joins {
            left = self.bind_single_join(left, joined, lateral_start)?;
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

    fn build_column_table_unnest(
        input: &Arc<Relation>,
        dependent: &Arc<Relation>,
        collection: Expr,
    ) -> Result<Arc<Relation>> {
        let [element, ordinal @ ..] = dependent.schema().fields() else {
            return Err(error("A column table has no column"));
        };
        let element = element.clone();
        let ordinal = ordinal.first().cloned().map(|mut field| {
            field.data_type = LogicalType::Scalar(ScalarType::I32);
            field
        });
        let schema = Schema::new(
            input.schema().fields().iter().cloned().chain([element.clone()]).chain(ordinal.iter().cloned()).collect(),
        )?;
        Ok(Arc::new(Relation::new(
            schema,
            RelationNode::Unnest { input: Arc::clone(input), expr: collection, element, ordinality: ordinal, outer: false },
        )?))
    }

    fn substitute_captures(expr: &Expr, arguments: &[(usize, Expr)]) -> (Expr, bool) {
        let mut collection = expr.clone();
        let bindings = arguments.iter().map(|(index, expr)| (*index, expr)).collect::<BTreeMap<_, _>>();
        let mut captured = false;
        collection.rewrite(&mut |expr| {
            if let Expr::Parameter { index, .. } = expr && let Some(&replacement) = bindings.get(index) {
                *expr = replacement.clone();
                captured = true;
            }
        });
        (collection, captured)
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
        let RelationNode::ColumnTable { expr, .. } = table.node() else { return Ok(None); };
        let (collection, captured) = Self::substitute_captures(expr, arguments);
        if !captured { return Ok(Some(join(Arc::clone(input), Arc::clone(dependent), JoinKind::Cross, None)?)); }
        Ok(Some(Self::build_column_table_unnest(input, dependent, collection)?))
    }

    fn bind_cte_reference(
        &mut self,
        cte_name: String,
        cte: Cte,
        temporal: &[ast::TemporalClause],
        alias: Option<&ast::TableAlias>,
    ) -> Result<Arc<Relation>> {
        if !temporal.is_empty() {
            let diagnostic = PlanningDiagnostic::new(format!("Period specifications not allowed on CTE reference: {cte_name}"))
                .with_detail("table-name", serde_json::Value::String(cte_name.clone()));
            self.expressions.report.push(diagnostic);
        }
        let input = match cte {
            Cte::Inline(input) => input,
            Cte::Materialized(binding) => {
                self.queries.referenced.insert(binding.name.clone());
                Arc::new(Relation::new(binding.relation.schema().clone(), RelationNode::Reference { binding })?)
            }
        };
        match alias { Some(alias) => self.alias(input, alias), None => self.rename(input, Some(cte_name), None) }
    }

    fn table_for_cte_or_base(
        &mut self,
        name: &ast::ObjectName,
        temporal: &[ast::TemporalClause],
        alias: Option<&ast::TableAlias>,
        purpose: TablePurpose,
    ) -> Result<Arc<Relation>> {
        if !query_bind_step::alias_allowed(purpose == TablePurpose::Query, alias.map_or(0, |a| a.columns.len())) {
            return Err(grammar_rejected("A mutation target alias column list"));
        }
        let names = identifiers(name);
        let reference = crate::sql_step::type_name_step(&names).and_then(|single| {
            let name = single.normalized();
            self.queries.ctes.get(&name).cloned().map(|cte| (name, cte))
        });
        if let Some((name, cte)) = reference {
            return self.bind_cte_reference(name, cte, temporal, alias);
        }
        self.bind_base_table(name, temporal, alias, purpose)
    }

    fn table_for_function(
        &mut self,
        name: &ast::ObjectName,
        args: &[ast::Expr],
        with_ordinality: bool,
        alias: Option<&ast::TableAlias>,
        span: rtdb_sql_syntax::Span,
        purpose: TablePurpose,
        lateral_start: usize,
    ) -> Result<Arc<Relation>> {
        if purpose != TablePurpose::Query { return Err(error("Mutation target must be a base table")); }
        if let Some(ranked) = ranked_table_named(name) { return self.ranked_table(ranked, args, alias, with_ordinality, purpose); }
        let call_expr = Self::function_syntax(name, args, span);
        let expression = self.lateral_scope(lateral_start, |context| context.expression_binder().expr(&call_expr, &Schema::default(), &BTreeMap::new()))?;
        let series = name.parts.last().is_some_and(|n| query_bind_step::series_table(alias.is_some(), n.quoted, &n.value.to_ascii_lowercase()));
        if series { self.list_table(expression, alias, with_ordinality, ListTableKind::Series) } else { self.scalar_table(expression, alias, with_ordinality) }
    }

    fn function_syntax(name: &ast::ObjectName, args: &[ast::Expr], span: rtdb_sql_syntax::Span) -> ast::Expr {
        ast::Expr {
            kind: ast::ExprKind::Call {
                name: name.clone(), distinct: None, args: args.iter().cloned().map(ast::CallArg::Expr).collect(),
                units: None, order_by: Vec::new(), within_group: Vec::new(), filter: None, null_treatment: None, over: None,
            },
            span,
        }
    }

    fn table_for_derived(
        &mut self,
        subquery: &ast::Query,
        alias: Option<&ast::TableAlias>,
        lateral: bool,
        lateral_start: usize,
    ) -> Result<Arc<Relation>> {
        if lateral && alias.is_none() { return Err(error("LATERAL derived tables require an alias")); }
        let relation = if lateral { self.lateral_scope(lateral_start, |context| context.query(subquery))? } else { self.query(subquery)? };
        match alias { Some(alias) => self.alias(relation, alias), None => Ok(relation) }
    }

    fn table_for_expr_derived(
        &mut self,
        expr: &ast::Expr,
        with_ordinality: bool,
        alias: Option<&ast::TableAlias>,
        purpose: TablePurpose,
        lateral_start: usize,
    ) -> Result<Arc<Relation>> {
        if purpose != TablePurpose::Query { return Err(error("Mutation target must be a base table")); }
        let expression = self.lateral_scope(lateral_start, |context| context.expression_binder().expr(expr, &Schema::default(), &BTreeMap::new()))?;
        self.scalar_table(expression, alias, with_ordinality)
    }

    fn table_for_nested_join(&mut self, inner: &ast::TableWithJoins, alias: Option<&ast::TableAlias>, lateral_start: usize) -> Result<Arc<Relation>> {
        if alias.is_some() { return Err(grammar_rejected("An alias on a parenthesised table reference")); }
        self.joined_table(inner, lateral_start)
    }

    fn table_for_xtql(&mut self, xtql: &ast::EmbeddedXtql, alias: Option<&ast::TableAlias>) -> Result<Arc<Relation>> {
        let relation = self.inline_xtql(xtql)?;
        match alias { Some(a) => self.alias(relation, a), None => Ok(relation) }
    }

    fn table_for(&mut self, table: &ast::TableFactor, purpose: TablePurpose, lateral_start: usize) -> Result<Arc<Relation>> {
        match table {
            ast::TableFactor::Table { name, temporal, alias, .. } => self.table_for_cte_or_base(name, temporal, alias.as_ref(), purpose),
            ast::TableFactor::Derived { subquery, alias, lateral, .. } => self.table_for_derived(subquery, alias.as_ref(), *lateral, lateral_start),
            ast::TableFactor::NestedJoin { inner, alias, .. } => self.table_for_nested_join(inner, alias.as_ref(), lateral_start),
            ast::TableFactor::Xtql { xtql, alias, .. } => self.table_for_xtql(xtql, alias.as_ref()),
            ast::TableFactor::TableFunction { .. } | ast::TableFactor::ExpressionDerived { .. }
            | ast::TableFactor::Unnest { .. } => self.table_expression(table, purpose, lateral_start),
        }
    }

    fn table_expression(&mut self, table: &ast::TableFactor, purpose: TablePurpose, lateral_start: usize) -> Result<Arc<Relation>> {
        match table {
            ast::TableFactor::TableFunction { name, args, with_ordinality, alias, span } => self.table_for_function(name, args, *with_ordinality, alias.as_ref(), *span, purpose, lateral_start),
            ast::TableFactor::ExpressionDerived { expr, with_ordinality, alias, .. } => self.table_for_expr_derived(expr, *with_ordinality, alias.as_ref(), purpose, lateral_start),
            ast::TableFactor::Unnest { expr, with_ordinality, alias, .. } => {
                let expr = self.lateral_scope(lateral_start, |context| context.expression_binder().expr(expr, &Schema::default(), &BTreeMap::new()))?;
                self.list_table(expr, alias.as_ref(), *with_ordinality, ListTableKind::Unnest)
            }
            _ => Err(Anomaly::from_code(crate::errors::INVALID_QUERY_PLAN, "Expected a table expression")),
        }
    }

    fn base_table_visible_columns(binding: &TableBinding, alias: Option<&ast::TableAlias>) -> (String, Vec<String>) {
        let qualifier = match alias {
            Some(alias) => identifier(&alias.name).normalized(),
            None => binding.name.table.table.clone(),
        };
        let visible = match alias.filter(|a| !a.columns.is_empty()) {
            Some(alias) => {
                let mut seen = BTreeSet::new();
                alias.columns.iter().map(|column| identifier(column).normalized())
                    .filter(|name| Self::retain_visible(name, !seen.insert(name.clone()))).collect()
            }
            None => binding.columns.keys().filter(|name| Self::retain_visible(name, false)).cloned().collect(),
        };
        (qualifier, visible)
    }

    fn retain_visible(name: &str, duplicate: bool) -> bool {
        let internal = rtdb_schema_vocab::SystemColumn::from_name(name)
            .is_some_and(|col| col.addressability() == rtdb_schema_vocab::Addressability::Internal);
        query_bind_step::visible_name(internal, duplicate)
    }

    fn append_period_columns(&self, requested: &mut Vec<String>, purpose: TablePurpose) {
        if purpose == TablePurpose::Erase { return; }
        for name in self.queries.input.period_columns {
            if !requested.contains(name) { requested.push(name.clone()); }
        }
    }

    fn append_system_columns(requested: &mut Vec<String>) {
        for col in rtdb_schema_vocab::SystemColumn::NAMED {
            let name = col.name();
            if !requested.iter().any(|column| column == name) { requested.push(name.into()); }
        }
    }

    fn base_table_requested_columns(&self, binding: &TableBinding, mut requested: Vec<String>, purpose: TablePurpose) -> Vec<String> {
        // An external row has no identity and no history here, so a system column of it is an unknown name.
        if binding.source().is_external() { return requested; }
        Self::append_system_columns(&mut requested);
        let written_basis = rtdb_schema_vocab::SystemColumn::WrittenBasis.name();
        if query_bind_step::include_basis(purpose == TablePurpose::Query, binding.columns.contains_key(written_basis)) {
            requested.push(written_basis.into());
        }
        self.append_period_columns(&mut requested, purpose);
        requested
    }

    fn base_table_column_type(binding: &TableBinding, name: &str, purpose: TablePurpose, system_time: &TemporalFilter) -> LogicalType {
        if query_bind_step::computed_period(purpose == TablePurpose::Query, rtdb_schema_vocab::Period::from_name(name).is_some()) {
            LogicalType::List {
                kind: rtdb_storage_encoding::logical::ListKind::TimestampTzRange,
                element: Box::new(crate::period::instant_type()),
            }
        } else if purpose == TablePurpose::Query {
            binding.shown_column_type(name, system_time)
        } else {
            binding.scan_column_type(name)
        }
    }

    fn build_base_table_fields(
        &mut self,
        binding: &TableBinding,
        requested: Vec<String>,
        visible_count: usize,
        purpose: TablePurpose,
        field_qualifier: &ColumnQualifier,
        system_time: &TemporalFilter,
    ) -> Result<(Vec<Field>, Option<Vec<Field>>)> {
        let mut fields = Vec::with_capacity(requested.len());
        for (position, name) in requested.into_iter().enumerate() {
            let ty = Self::base_table_column_type(binding, &name, purpose, system_time);
            let mut field = self.expressions.ids.field(name, None, ty)?;
            field.qualifier = Some(field_qualifier.clone());
            if position >= visible_count { self.expressions.columns.hide(field.id, HiddenColumn::ExplicitOnly); }
            fields.push(field);
        }
        let period = |field: &Field| rtdb_schema_vocab::Period::from_name(&field.name).is_some();
        if query_bind_step::computed_period(purpose == TablePurpose::Query, fields.iter().any(period)) {
            let columns = fields.iter().filter(|field| !period(field)).cloned().collect();
            Ok((columns, Some(fields)))
        } else {
            Ok((fields, None))
        }
    }

    fn project_base_table_periods(relation: Arc<Relation>, output: Vec<Field>) -> Result<Arc<Relation>> {
        let expressions = output.into_iter().map(|field| {
            let expr = if rtdb_schema_vocab::Period::from_name(&field.name).is_some() {
                let (from, to) = query_bind_step::period_endpoints(&field.name);
                let endpoint = |name| {
                    relation.schema().fields().iter().find(|field| field.name == name)
                        .map(Field::expression).ok_or_else(|| error("Period endpoint is unavailable"))
                };
                Expr::call(rtdb_plan::ScalarId::Period, vec![endpoint(from)?, endpoint(to)?])?
            } else {
                field.expression()
            };
            Ok(NamedExpr { field, expr })
        }).collect::<Result<_>>()?;
        Ok(Arc::new(relation.project(expressions)?))
    }

    fn scan_times(
        binding: &TableBinding, purpose: TablePurpose, has_temporal: bool, valid_time: TemporalFilter, system_time: TemporalFilter,
    ) -> Result<(TemporalFilter, TemporalFilter)> {
        query_bind_step::scan_time_step(
            binding.source().is_external(), purpose == TablePurpose::Query, has_temporal,
            (valid_time, system_time), (TemporalFilter::Default, TemporalFilter::Default),
        ).map_err(|issue| match issue {
            query_bind_step::ExternalTime::ReadOnly => error("An external table is read only"),
            query_bind_step::ExternalTime::NoHistory => error("An external table has no valid time and no system time"),
        })
    }

    fn bind_scan(&mut self, scan: Scan, purpose: TablePurpose, qualifier: &str) -> Result<Arc<Relation>> {
        Ok(if purpose == TablePurpose::Query {
            let ids = &mut self.expressions.ids;
            let relation = Arc::new(Relation::shown_scan(scan, |name, ty| ids.field(name, None, ty))?);
            let prefix = self.expressions.ids.symbol(qualifier)?;
            rename_source(relation, prefix)?
        } else {
            Arc::new(Relation::scan(scan)?)
        })
    }

    fn bind_base_table(
        &mut self,
        name: &ast::ObjectName,
        temporal: &[ast::TemporalClause],
        alias: Option<&ast::TableAlias>,
        purpose: TablePurpose,
    ) -> Result<Arc<Relation>> {
        let names = identifiers(name);
        if !query_bind_step::base_table_name_allowed(purpose == TablePurpose::Query, names.len()) {
            return Err(grammar_rejected("A three-part DML target name"));
        }
        let (valid_time, system_time, clamp_valid_time) = self.bind_temporal_clauses(temporal, purpose == TablePurpose::Mutation)?;
        let binding = resolve_table(self.queries.input.catalog, &names, &self.queries.input.options.search_path)?;
        let (valid_time, system_time) = Self::scan_times(&binding, purpose, !temporal.is_empty(), valid_time, system_time)?;
        let (qualifier, visible) = Self::base_table_visible_columns(&binding, alias);
        // The extra system and period names are appended after all wildcard-visible fields.
        let visible_count = visible.len();
        let requested = self.base_table_requested_columns(&binding, visible, purpose);
        let field_qualifier = query_bind_step::scan_qualifier(
            purpose == TablePurpose::Query,
            || ColumnQualifier::BaseTable {
                database: Arc::from(binding.name.database.as_str()),
                schema: Arc::from(binding.name.table.schema.as_str()),
                alias: Arc::from(qualifier.as_str()),
            },
            || ColumnQualifier::Alias(Arc::from(qualifier.as_str())),
        );
        let (columns, output) = self.build_base_table_fields(&binding, requested, visible_count, purpose, &field_qualifier, &system_time)?;
        let scan = Scan {
            table: binding, columns, valid_time, system_time, clamp_valid_time,
            access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false,
        };
        let relation = self.bind_scan(scan, purpose, &qualifier)?;
        match output {
            Some(output) => Self::project_base_table_periods(relation, output),
            None => Ok(relation),
        }
    }

    fn configure_mutation_scan_extent(scan: &mut Scan, erase: bool) -> Result<()> {
        let extent = query_bind_step::mutation_extent(
            scan.system_time != TemporalFilter::Default, erase, scan.valid_time == TemporalFilter::Default,
            matches!(scan.valid_time, TemporalFilter::At(_) | TemporalFilter::Between { .. }),
        );
        let extent = extent.map_err(|issue| match issue {
            query_bind_step::ExtentIssue::SystemTime => error("Mutation targets do not accept SYSTEM_TIME clauses"),
            query_bind_step::ExtentIssue::EraseExtent => error("ERASE does not accept a valid-time extent"),
            query_bind_step::ExtentIssue::InvalidRange => error("UPDATE and DELETE require ALL or FROM/TO valid time"),
        })?;
        Self::apply_extent(scan, extent)
    }

    fn apply_extent(scan: &mut Scan, extent: query_bind_step::MutationExtent) -> Result<()> {
        use query_bind_step::MutationExtent as M;
        match extent {
            M::Erase => {
                scan.valid_time = TemporalFilter::All;
                scan.system_time = TemporalFilter::All;
                scan.includes_expired = true;
                return Ok(());
            }
            M::FromNow => {
                scan.valid_time = TemporalFilter::FromTo {
                    from: Box::new(Expr::call(rtdb_plan::ScalarId::CurrentTimestamp, vec![])?),
                    to: Box::new(crate::period::timestamp_literal(i64::MAX)),
                };
            }
            M::Clamp => {}
        }
        scan.clamp_valid_time = true;
        Ok(())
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
        let RelationNode::Scan(source) = input.node() else { return Err(error("Mutation target must be a base table")); };
        let mut scan = source.clone();
        Self::configure_mutation_scan_extent(&mut scan, erase)?;
        self.add_identity_fields(&mut scan)?;
        Ok(Arc::new(Relation::scan(scan)?))
    }

    fn add_identity_fields(&mut self, scan: &mut Scan) -> Result<()> {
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
        Ok(())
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
            Self::validate_clause(clause, allow_dml_forms)?;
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

    fn validate_clause(clause: &ast::TemporalClause, allow_dml_forms: bool) -> Result<()> {
        let open_ended_from_to = matches!(&clause.spec, ast::TemporalSpec::FromTo { to: None, .. });
        if let Some(issue) = query_bind_step::clause_issue(clause.portion, allow_dml_forms, open_ended_from_to) {
            return Err(Self::clause_error(issue));
        }
        Ok(())
    }

    fn clause_error(issue: query_bind_step::ClauseIssue) -> Anomaly {
        match issue {
            query_bind_step::ClauseIssue::Portion => error("FOR PORTION OF is only valid on UPDATE, DELETE, and PATCH targets"),
            query_bind_step::ClauseIssue::OpenEnd => error("FROM requires TO"),
        }
    }

    fn bind_temporal_spec(&mut self, spec: Option<&ast::TemporalSpec>) -> Result<TemporalFilter> {
        let Some(spec) = spec else {
            return Ok(TemporalFilter::Default);
        };
        let filter = self.temporal_filter(spec)?;
        if filter.is_drawn() {
            return Err(error("A bound of a time period must be one value for the statement, so it cannot call a volatile function"));
        }
        Ok(filter)
    }

    fn temporal_filter(&mut self, spec: &ast::TemporalSpec) -> Result<TemporalFilter> {
        let mut input = ExpressionInput::Scalar(ExpressionScope::TablePeriod);
        let replacements = BTreeMap::new();
        let mut bind = |expr: &ast::Expr| self.expression_binder().expr_bound(expr, &mut input, &replacements);
        Ok(match spec {
            ast::TemporalSpec::All => TemporalFilter::All,
            ast::TemporalSpec::AsOf(expr) => TemporalFilter::At(Box::new(bind(expr)?)),
            ast::TemporalSpec::FromTo { from, to } => TemporalFilter::FromTo {
                from: Box::new(bind(from)?),
                to: Box::new(query_bind_step::supplied_or(to.as_ref().map(&mut bind).transpose()?, Expr::Literal(Value::Null))),
            },
            ast::TemporalSpec::Between { start, end } => TemporalFilter::Between {
                from: Box::new(bind(start)?),
                to: Box::new(bind(end)?),
            },
        })
    }

    fn parse_table_object_name(table: &ast::Expr) -> Result<ast::ObjectName> {
        let parts = match &table.kind {
            ast::ExprKind::Ident(part) => vec![part.clone()],
            ast::ExprKind::CompoundIdent(parts) => parts.clone(),
            _ => return Err(error("A ranked table function requires a source table name")),
        };
        Ok(ast::ObjectName { parts, span: table.span })
    }

    fn parse_ranked_args<'a>(
        ranked: RankedTable,
        args: &'a [ast::Expr],
    ) -> Result<(&'a ast::Expr, &'a ast::Expr, &'a ast::Expr, Option<&'a ast::Expr>, Option<&'a ast::Expr>, &'static str, rtdb_plan::ScalarId, bool)> {
        match (ranked, args) {
            (RankedTable::Search, [table, column, probe]) => Ok((table, column, probe, None, None, "_score", rtdb_plan::ScalarId::SearchScore, true)),
            (RankedTable::Search, [table, column, probe, analyzer]) => Ok((table, column, probe, Some(analyzer), None, "_score", rtdb_plan::ScalarId::SearchScore, true)),
            (RankedTable::Nearest, [table, column, probe, limit]) => Ok((table, column, probe, None, Some(limit), "_distance", rtdb_plan::ScalarId::CosineDistance, false)),
            _ => Err(error("RTDB_SEARCH requires a table, column, query and an optional analyzer. RTDB_NEAREST requires a table, column, probe and limit")),
        }
    }

    fn sort_and_alias_ranked(
        &mut self,
        input: Arc<Relation>,
        rank_column: Expr,
        tie: Expr,
        descending: bool,
        fetch: Option<Expr>,
        alias: Option<&ast::TableAlias>,
    ) -> Result<Arc<Relation>> {
        let sorted = Arc::new(input.sort(vec![
            SortExpr { expr: rank_column, descending, nulls_first: false },
            SortExpr { expr: tie, descending: false, nulls_first: false },
        ])?);
        let output = if let Some(fetch) = fetch { Arc::new(sorted.limit(None, Some(fetch))?) } else { sorted };
        alias.map_or(Ok(output.clone()), |alias| self.alias(output, alias))
    }

    fn apply_search_filter(input: Arc<Relation>, search: Option<Vec<Expr>>) -> Result<Arc<Relation>> {
        Ok(if let Some(arguments) = search {
            Arc::new(input.filter(crate::expression::call(rtdb_plan::ScalarId::Match, arguments)?)?)
        } else {
            input
        })
    }

    fn finish_ranked_relation(
        &mut self,
        input: Arc<Relation>,
        ranked: RankedTable,
        arguments: Vec<Expr>,
        rank_field: Field,
        rank: Expr,
        tie: Expr,
        descending: bool,
        fetch: Option<Expr>,
        alias: Option<&ast::TableAlias>,
    ) -> Result<Arc<Relation>> {
        let rank_column = rank_field.expression();
        let (search, nearest) = query_bind_step::rank_filters(ranked == RankedTable::Search, ranked == RankedTable::Nearest, arguments);
        let input = Self::apply_search_filter(input, search)?;
        let input = Arc::new(input.extend(vec![NamedExpr { field: rank_field, expr: rank }])?);
        let input = if nearest {
            Arc::new(input.filter(Expr::Unary { op: UnaryOp::IsNotNull, expr: Box::new(rank_column.clone()) })?)
        } else {
            input
        };
        self.sort_and_alias_ranked(input, rank_column, tie, descending, fetch, alias)
    }

    fn resolve_ranked_source(input: &Relation, column: &ast::Ident, rank_name: &str) -> Result<(Field, Expr)> {
        let field = |name: &str| input.schema().fields().iter().find(|field| field.name == name);
        let source = field(&identifier(column).normalized()).ok_or_else(|| error("Ranked column does not exist"))?.clone();
        let tie = field("_iid").ok_or_else(|| error("A ranked table function requires a base table"))?.expression();
        if field(rank_name).is_some() { return Err(error(format!("Ranked table output already has a column named {rank_name}"))); }
        Ok((source, tie))
    }

    fn ranked_column(column: &ast::Expr) -> Result<&ast::Ident> {
        match &column.kind {
            ast::ExprKind::Ident(name) => Ok(name),
            _ => Err(error("A ranked table function requires a column name")),
        }
    }

    fn ranked_table(
        &mut self,
        ranked: RankedTable,
        args: &[ast::Expr],
        alias: Option<&ast::TableAlias>,
        with_ordinality: bool,
        purpose: TablePurpose,
    ) -> Result<Arc<Relation>> {
        if !query_bind_step::ranked_table_allowed(purpose == TablePurpose::Query, with_ordinality) {
            return Err(grammar_rejected("Ranked table function modifiers"));
        }
        if ranked == RankedTable::Hybrid { return self.hybrid_table(args, alias); }
        let (table, column, probe, analyzer, fetch, rank_name, function, descending) = Self::parse_ranked_args(ranked, args)?;
        let obj = Self::parse_table_object_name(table)?;
        let column = Self::ranked_column(column)?;
        let input = self.bind_base_table(&obj, &[], None, TablePurpose::Query)?;
        let (source, tie) = Self::resolve_ranked_source(&input, column, rank_name)?;
        let probe = self.expression_binder().expr(probe, &Schema::default(), &BTreeMap::new())?;
        let fetch = fetch.map(|value| self.expression_binder().expr(value, &Schema::default(), &BTreeMap::new())).transpose()?;
        let mut arguments = vec![source.expression(), probe];
        if let Some(analyzer) = analyzer {
            arguments.push(self.expression_binder().expr(analyzer, &Schema::default(), &BTreeMap::new())?);
        }
        let rank = crate::expression::call(function, arguments.clone())?;
        let mut rank_field = self.expressions.ids.field(rank_name, None, rank.data_type())?;
        rank_field.qualifier = source.qualifier;
        self.finish_ranked_relation(input, ranked, arguments, rank_field, rank, tie, descending, fetch, alias)
    }

    fn parse_hybrid_weight(argument: Option<&Expr>) -> Result<f64> {
        let value = match argument {
            None => 1.0,
            Some(Expr::Literal(Value::I64(value))) => *value as f64,
            Some(Expr::Literal(Value::F64(value))) => *value,
            _ => return Err(error("RTDB_HYBRID weights must be numeric literals")),
        };
        query_bind_step::hybrid_weight_valid(value.is_finite(), value < 0.0)
            .then_some(value)
            .ok_or_else(|| error("RTDB_HYBRID weights must be finite and nonnegative"))
    }

    fn parse_hybrid_options(&mut self, options: &[ast::Expr]) -> Result<(Option<Expr>, f64, f64)> {
        let options = options.iter()
            .map(|opt| self.expression_binder().expr(opt, &Schema::default(), &BTreeMap::new()))
            .collect::<Result<Vec<_>>>()?;
        let (analyzer, weights) = match options.as_slice() {
            [analyzer @ Expr::Literal(Value::Utf8(_)), weights @ ..] => (Some(analyzer.clone()), weights),
            weights => (None, weights),
        };
        if !query_bind_step::hybrid_weights_count_valid(weights.len()) {
            return Err(error("RTDB_HYBRID takes an optional analyzer and up to two weights"));
        }
        let (text_weight, vector_weight) = (Self::parse_hybrid_weight(weights.first())?, Self::parse_hybrid_weight(weights.get(1))?);
        if !query_bind_step::hybrid_pair_valid(text_weight == 0.0, vector_weight == 0.0) {
            return Err(error("RTDB_HYBRID requires at least one positive weight"));
        }
        Ok((analyzer, text_weight, vector_weight))
    }

    fn build_hybrid_rank_window(
        &mut self,
        input: Arc<Relation>,
        name: &str,
        partition: &Field,
        order: Expr,
        tie: &Expr,
        descending: bool,
    ) -> Result<(Arc<Relation>, Field)> {
        let field = self.expressions.ids.field(name, None, LogicalType::Scalar(ScalarType::I64))?;
        let schema = input.schema().concat(&Schema::new(vec![field.clone()])?)?;
        let window = Relation::new(schema, RelationNode::Window {
            input,
            partition_by: vec![partition.id],
            order_by: vec![
                SortExpr { expr: order, descending, nulls_first: false },
                SortExpr { expr: tie.clone(), descending: false, nulls_first: false },
            ],
            expressions: vec![WindowExpr { field: field.clone(), function: WindowFunction::RowNumber }],
        })?;
        Ok((Arc::new(window), field))
    }

    fn hybrid_windowed_expr(member: &Field, rank: &Field, weight: f64, window: &Expr) -> Expr {
        if weight == 0.0 { return Expr::Literal(Value::Bool(false)); }
        Expr::binary(BinaryOp::And, member.expression(), Expr::binary(BinaryOp::LtEq, rank.expression(), window.clone()))
    }

    fn hybrid_reciprocal_expr(selected: Expr, rank: &Field, weight: f64) -> Expr {
        Expr::Case {
            branches: vec![(
                selected,
                Expr::binary(
                    BinaryOp::Divide,
                    Expr::Literal(Value::F64(weight)),
                    Expr::binary(BinaryOp::Add, Expr::Literal(Value::F64(HYBRID_RANK_CONSTANT)), rank.expression()),
                ),
            )],
            otherwise: Box::new(Expr::Literal(Value::F64(0.0))),
        }
    }

    fn bind_hybrid_scores(
        &mut self,
        input: Arc<Relation>,
        text_arguments: Vec<Expr>,
        vector: &Field,
        probe: Expr,
    ) -> Result<(Arc<Relation>, Field, Field, Field, Field)> {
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
        Ok((input, matched_field, score_field, distance_field, near_field))
    }

    fn finish_hybrid_relation(
        &mut self,
        input: Arc<Relation>,
        visible: &[Field],
        text_qualifier: Option<ColumnQualifier>,
        fields: (Field, Field, Field, Field),
        tie: Expr,
        window: Expr,
        fetch: Expr,
        weights: (f64, f64),
        alias: Option<&ast::TableAlias>,
    ) -> Result<Arc<Relation>> {
        let (matched_field, score_field, distance_field, near_field) = fields;
        let (text_weight, vector_weight) = weights;
        let (input, text_rank) = self.build_hybrid_rank_window(input, "_hybrid_text_rank", &matched_field, score_field.expression(), &tie, true)?;
        let (input, near_rank) = self.build_hybrid_rank_window(input, "_hybrid_near_rank", &near_field, distance_field.expression(), &tie, false)?;
        let text_in = Self::hybrid_windowed_expr(&matched_field, &text_rank, text_weight, &window);
        let vector_in = Self::hybrid_windowed_expr(&near_field, &near_rank, vector_weight, &window);
        let input = Arc::new(input.filter(Expr::binary(BinaryOp::Or, text_in.clone(), vector_in.clone()))?);
        let fused = Expr::binary(BinaryOp::Add, Self::hybrid_reciprocal_expr(text_in, &text_rank, text_weight), Self::hybrid_reciprocal_expr(vector_in, &near_rank, vector_weight));
        let mut out_score = self.expressions.ids.field("_score", None, LogicalType::Scalar(ScalarType::F64))?;
        out_score.qualifier = text_qualifier;
        let input = Arc::new(input.extend(vec![NamedExpr { field: out_score.clone(), expr: fused }])?);
        let sorted = Arc::new(input.sort(vec![SortExpr { expr: out_score.expression(), descending: true, nulls_first: false }, SortExpr { expr: tie, descending: false, nulls_first: false }])?);
        let limited = Arc::new(sorted.limit(None, Some(fetch))?);
        let output = Arc::new(limited.project(visible.iter().chain([&out_score]).map(|f| NamedExpr { field: f.clone(), expr: f.expression() }).collect())?);
        alias.map_or(Ok(output.clone()), |alias| self.alias(output, alias))
    }

    fn hybrid_columns(visible: &[Field], text: &ast::Ident, vector: &ast::Ident) -> Result<(Field, Field, Expr)> {
        let field = |name: &str| visible.iter().find(|field| field.name == name);
        let text = field(&identifier(text).normalized()).ok_or_else(|| error("Ranked column does not exist"))?.clone();
        let vector = field(&identifier(vector).normalized()).ok_or_else(|| error("Ranked column does not exist"))?.clone();
        let tie = field("_iid").ok_or_else(|| error("A ranked table function requires a base table"))?.expression();
        if field("_score").is_some() { return Err(error("Ranked table output already has a column named _score")); }
        Ok((text, vector, tie))
    }

    fn hybrid_table(&mut self, expressions: &[ast::Expr], alias: Option<&ast::TableAlias>) -> Result<Arc<Relation>> {
        let [table, text, query, vector, probe, window, limit, options @ ..] = expressions else {
            return Err(error("RTDB_HYBRID requires a table, text column, query, vector column, vector, window, and limit"));
        };
        let obj = Self::parse_table_object_name(table)?;
        let text = Self::ranked_column(text)?;
        let vector = Self::ranked_column(vector)?;
        let input = self.bind_base_table(&obj, &[], None, TablePurpose::Query)?;
        let visible: Vec<Field> = input.schema().fields().to_vec();
        let (text, vector, tie) = Self::hybrid_columns(&visible, text, vector)?;
        let (analyzer, text_weight, vector_weight) = self.parse_hybrid_options(options)?;
        let mut text_arguments = vec![text.expression(), self.expression_binder().expr(query, &Schema::default(), &BTreeMap::new())?];
        text_arguments.extend(analyzer);
        let probe = self.expression_binder().expr(probe, &Schema::default(), &BTreeMap::new())?;
        let window = self.expression_binder().expr(window, &Schema::default(), &BTreeMap::new())?;
        let fetch = self.expression_binder().expr(limit, &Schema::default(), &BTreeMap::new())?;
        let (input, matched_field, score_field, distance_field, near_field) = self.bind_hybrid_scores(input, text_arguments, &vector, probe)?;
        self.finish_hybrid_relation(input, &visible, text.qualifier, (matched_field, score_field, distance_field, near_field), tie, window, fetch, (text_weight, vector_weight), alias)
    }

    fn scalar_table(&mut self, expression: Expr, alias: Option<&ast::TableAlias>, with_ordinality: bool) -> Result<Arc<Relation>> {
        let name = match alias {
            Some(alias) => identifier(&alias.name).normalized(),
            None => self.expressions.ids.symbol("_expr")?,
        };
        let prefix = self.expressions.ids.symbol(&name)?;
        let columns = alias.map_or(&[][..], |alias| alias.columns.as_slice());
        if !query_bind_step::table_alias_width_valid(columns.len(), with_ordinality) {
            let names = columns.iter().map(|column| identifier(column).normalized()).collect::<Vec<_>>();
            self.expressions.report.push(PlanningDiagnostic::table_projection(name, names));
            return Ok(Arc::new(Relation::empty(Schema::default())));
        }
        let input = self.scalar_row(expression, name, columns, with_ordinality)?;
        rename_source(input, prefix)
    }

    fn scalar_row(
        &mut self, expression: Expr, name: String, columns: &[ast::Ident], with_ordinality: bool,
    ) -> Result<Arc<Relation>> {
        let value_name = match columns.first() {
            Some(column) => identifier(column).normalized(),
            None => format!("_column_{}", self.expressions.ids.allocate_symbol()?),
        };
        let mut fields = vec![self.expressions.ids.field(value_name, Some(name.clone()), expression.data_type())?];
        let mut row = vec![expression];
        if with_ordinality {
            let ordinal_name = self.ordinal_name(columns)?;
            fields.push(self.expressions.ids.field(ordinal_name, Some(name), LogicalType::Scalar(ScalarType::I64))?);
            row.push(Expr::Literal(Value::I64(1)));
        }
        Ok(Arc::new(Relation::new(Schema::new(fields)?, RelationNode::Values { rows: vec![row] })?))
    }

    fn list_table_element_type(expr: &Expr) -> LogicalType {
        let elements = expr.data_type().legs().into_iter().map(|ty| match ty.unencoded() {
            LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List | rtdb_storage_encoding::logical::ListKind::Set | rtdb_storage_encoding::logical::ListKind::FixedSizeList(_), element } => *element,
            _ => LogicalType::Null,
        }).collect::<Vec<_>>();
        LogicalType::join_all(&elements)
    }

    fn ordinal_name(&mut self, columns: &[ast::Ident]) -> Result<String> {
        match columns.get(1) {
            Some(column) => Ok(identifier(column).normalized()),
            None => self.expressions.ids.symbol("_ordinal"),
        }
    }

    fn list_table_ordinality_field(&mut self, alias: &ast::TableAlias, qualifier: ColumnQualifier) -> Result<Field> {
        let name = self.ordinal_name(&alias.columns)?;
        let mut field = self.expressions.ids.field(name, None, LogicalType::Scalar(ScalarType::I64))?;
        field.qualifier = Some(qualifier);
        field.unnamed = alias.columns.is_empty();
        Ok(field)
    }

    fn list_table(
        &mut self,
        expr: Expr,
        alias: Option<&ast::TableAlias>,
        with_ordinality: bool,
        kind: ListTableKind,
    ) -> Result<Arc<Relation>> {
        let alias = alias.ok_or_else(|| error("List tables require an alias"))?;
        if !query_bind_step::table_alias_width_valid(alias.columns.len(), with_ordinality) {
            let name = identifier(&alias.name).normalized();
            let columns = alias.columns.iter().map(|column| identifier(column).normalized()).collect();
            self.expressions.report.push(PlanningDiagnostic::table_projection(name, columns));
            return Ok(Arc::new(Relation::empty(Schema::default())));
        }
        let alias_name = identifier(&alias.name).normalized();
        let symbol = self.expressions.ids.symbol(&alias_name)?;
        let qualifier = ColumnQualifier::ScopedAlias { alias: Arc::from(alias_name), symbol: Arc::from(symbol) };
        let element_name = match alias.columns.first() {
            Some(column) => identifier(column).normalized(),
            None => self.expressions.ids.symbol(query_bind_step::default_element_name(kind == ListTableKind::Series))?,
        };
        let mut element = self.expressions.ids.field(element_name, None, Self::list_table_element_type(&expr))?;
        element.qualifier = Some(qualifier.clone());
        element.unnamed = alias.columns.is_empty();
        let ordinality = with_ordinality.then(|| self.list_table_ordinality_field(alias, qualifier)).transpose()?;
        Self::list_relation(expr, element, ordinality, kind)
    }

    fn list_relation(expr: Expr, element: Field, ordinality: Option<Field>, kind: ListTableKind) -> Result<Arc<Relation>> {
        let element_schema = Schema::new(vec![element.clone()])?;
        let node = match kind { ListTableKind::Series => RelationNode::List { expr, element, page_rows: None }, ListTableKind::Unnest => RelationNode::ColumnTable { expr, element } };
        let input = Arc::new(Relation::new(element_schema, node)?);
        Ok(match ordinality { Some(field) => Arc::new(input.with_ordinality(field, rtdb_plan::OrdinalityScope::Page)?), None => input })
    }

    fn alias(&mut self, input: Arc<Relation>, alias: &ast::TableAlias) -> Result<Arc<Relation>> {
        let columns = if alias.columns.is_empty() {
            None
        } else {
            Some(alias.columns.iter().map(|column| identifier(column).normalized()).collect())
        };
        self.rename(input, Some(identifier(&alias.name).normalized()), columns)
    }

    fn unwrap_identity_rename(input: Arc<Relation>) -> Arc<Relation> {
        let RelationNode::Rename { input: previous, expressions, .. } = input.node() else { return input };
        let direct = expressions.iter().all(|named| named.expr.direct_column_id() == Some(named.field.id));
        if query_bind_step::identity_rename(input.schema() == previous.schema(), direct) {
            Arc::clone(previous)
        } else {
            input
        }
    }

    fn renamed_expressions(&mut self, input: &Relation, qualifier: Option<String>, columns: Option<&Vec<String>>) -> Result<Vec<NamedExpr>> {
        let mut renames = columns.into_iter().flatten();
        let mut expressions = Vec::new();
        for field in input.schema().fields() {
            let hidden = self.expressions.columns.hidden(field.id);
            let name = if query_bind_step::consume_alias(hidden.is_some(), columns.is_some()) {
                renames.next().cloned().ok_or_else(|| error("A renamed column has no new name"))?
            } else {
                field.name.clone()
            };
            let mut renamed = self.expressions.ids.field(name, qualifier.clone(), field.data_type.clone())?;
            renamed.unnamed = query_bind_step::rename_unnamed_preserved(field.unnamed, hidden.is_some(), columns.is_some());
            if let Some(hidden) = hidden { self.expressions.columns.hide(renamed.id, hidden); }
            expressions.push(NamedExpr { field: renamed, expr: field.expression() });
        }
        Ok(expressions)
    }

    pub(super) fn rename(
        &mut self,
        input: Arc<Relation>,
        qualifier: Option<String>,
        columns: Option<Vec<String>>,
    ) -> Result<Arc<Relation>> {
        let prefix = self.expressions.ids.symbol(query_bind_step::supplied_or(qualifier.as_deref(), "_table"))?;
        let input = Self::unwrap_identity_rename(input);
        let visible = input.schema().fields().iter().filter(|field| self.expressions.columns.hidden(field.id).is_none()).count();
        if let Some(count) = query_bind_step::alias_mismatch(columns.as_ref().map(Vec::len), visible) {
            self.expressions.report.push(PlanningDiagnostic::column_count(count, visible));
            return Ok(Arc::new(Relation::empty(Schema::default())));
        }
        let expressions = self.renamed_expressions(&input, qualifier, columns.as_ref())?;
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

fn implicit_ident_label(column: &ast::Ident, parts: usize, expression: &Expr, schema: &Schema) -> Option<String> {
    let column = identifier(column);
    if crate::expression::bare_scalar_name(&column, parts).is_some() { return None; }
    match expression {
        Expr::Column { id, .. } => schema.get(*id).filter(|field| !field.unnamed).map(|field| field.name.clone()),
        Expr::Parameter { .. } => Some(column.normalized()),
        _ => None,
    }
}

fn is_version_call(name: &ast::ObjectName) -> bool {
    name.parts.last().is_some_and(|n| !n.quoted && n.value.eq_ignore_ascii_case("version"))
}

fn source_field<'a>(expression: &Expr, schema: &'a Schema) -> Option<&'a Field> {
    match expression {
        Expr::Column { id, .. } => schema.get(*id),
        _ => None,
    }
}

fn column_label(expression: &Expr, schema: &Schema) -> Option<String> {
    let field = source_field(expression, schema)?;
    query_bind_step::wildcard_label(None, field.unnamed, &field.name).cloned()
}

fn implicit_non_ident_label(syntax: &ast::Expr, expression: &Expr, schema: &Schema) -> Option<String> {
    match &syntax.kind {
        ast::ExprKind::Niladic(ast::NiladicFunction::User) => column_label(expression, schema),
        ast::ExprKind::FieldAccess { field, .. } => Some(identifier(field).normalized()),
        ast::ExprKind::Call { name, .. } if is_version_call(name) => Some("version".into()),
        _ => None,
    }
}

fn implicit_expression_label(mut syntax: &ast::Expr, expression: &Expr, schema: &Schema) -> Option<String> {
    while let ast::ExprKind::Nested(inner)
    | ast::ExprKind::Unary { op: ast::UnaryOp::Plus, expr: inner } = &syntax.kind
    {
        syntax = inner;
    }
    match &syntax.kind {
        ast::ExprKind::Ident(name) => implicit_ident_label(name, 1, expression, schema),
        ast::ExprKind::CompoundIdent(names) => names.last().and_then(|name| implicit_ident_label(name, names.len(), expression, schema)),
        _ => implicit_non_ident_label(syntax, expression, schema),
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
    find_projection_alias(&name.normalized(), projection)
}

fn find_projection_alias<'a>(target: &str, projection: &'a [ast::SelectItem]) -> Option<&'a ast::Expr> {
    projection.iter().find_map(|item| match item {
        ast::SelectItem::Expr { expr, alias: Some(alias), .. } => query_bind_step::matching_alias(
            &identifier(alias).normalized(), target, expr,
        ),
        _ => None,
    })
}
