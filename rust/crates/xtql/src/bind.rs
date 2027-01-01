use rtdb_storage_encoding::ordered::StructFields;
use rtdb_lang::{FunctionCatalog, Resolved, ScalarId, Selected};
use crate::ast::normalize_xtql_ident;
use crate::bind_step::{self, ArgDemandKind, SleepDemandAction};
use crate::{Binding, Clause, Expr, From, Query, RelationInput, SubqueryKind, Tail, TemporalFilter, error};
use rtdb_plan::{AggregateExpr, AggregateFunction, ApplyKind, BinaryOp, Binder, Catalog, Expr as PExpr, Field, JoinKind, NamedExpr, PreparedStatement, QualifiedTable, Relation, RelationNode, Scan, Schema, SetOperator, SortExpr, Statement, TableBinding, TemporalFilter as PTemporal, UnaryOp};
use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType, TimeUnit}, value::Value},
    rtdb_budget::memory::MemoryBudget,
};
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

#[derive(Clone, Debug)]
pub struct CompileOptions {
    /// Indexed by external argument position; absent positions remain unknown until argument rebinding.
    pub parameter_types: Vec<LogicalType>,
    /// Maps a top-level function's parameters to external argument positions, as required by SQL-inline XTQL.
    pub parameter_indices: Option<Vec<usize>>,
    pub named_parameters: BTreeMap<String, (usize, LogicalType)>,
    /// Execution-zone metadata for `cast-tstz`; defaults to UTC.
    pub default_timezone: String,
}

impl Default for CompileOptions {
    fn default() -> Self { Self { parameter_types: Vec::new(), parameter_indices: None, named_parameters: BTreeMap::new(), default_timezone: "UTC".into() } }
}

fn bind_top_function_params<'a>(
    query: &'a Query,
    options: &CompileOptions,
    compiler: &mut Compiler<'_, '_>,
    parameters: &mut Parameters,
) -> Result<&'a Query> {
    let Query::Function { parameters: names, body } = query else { return Ok(query); };
    if !bind_step::fn_arity_valid(names.len(), options.parameter_indices.as_ref().map(Vec::len), options.parameter_types.len()) {
        return Err(error(crate::errors::FN_ARITY_ERROR, "XTQL function argument count differs from its parameter vector"));
    }
    for (position, name) in names.iter().enumerate() {
        let mapped = options.parameter_indices.as_ref().map(|indices| indices.get(position).copied());
        let index = bind_step::parameter_position(position, mapped)
            .ok_or_else(|| error(crate::errors::FN_ARITY_ERROR, "XTQL function argument count differs from its parameter vector"))?;
        let data_type = parameter_type(options, index);
        parameters.lexical.insert(name.clone(), compiler.binder.parameter(index, data_type));
        *compiler.next_parameter = (*compiler.next_parameter).max(parameter_after(index)?);
    }
    Ok(body.as_ref())
}

fn parameter_type(options: &CompileOptions, index: usize) -> LogicalType {
    match options.parameter_types.get(index) {
        Some(data_type) => data_type.clone(),
        None => LogicalType::Null,
    }
}

/// Binds XTQL source under the supplied memory budget.
pub fn compile_in(source: &str, catalog: &dyn Catalog, options: &CompileOptions, memory: &Arc<MemoryBudget>) -> Result<PreparedStatement> {
    let credit = rtdb_budget::credit::Credit::new(memory);
    let edn = crate::edn::read_in(source, &credit)?;
    let query = crate::ast::parse_query_in(&edn, memory)?;
    let mut next_parameter = options.parameter_types.len();
    for index in options.named_parameters.values().map(|(index, _)| index).chain(options.parameter_indices.iter().flatten()) {
        next_parameter = next_parameter.max(parameter_after(*index)?);
    }
    let mut binder = Binder::default();
    let mut compiler = Compiler { catalog, binder: &mut binder, next_parameter: &mut next_parameter, timezone: &options.default_timezone };
    let mut parameters = Parameters::default();
    for (name, (index, data_type)) in &options.named_parameters {
        parameters.named.insert(normal(name), compiler.binder.parameter(*index, data_type.clone()));
    }
    let body = bind_top_function_params(&query, options, &mut compiler, &mut parameters)?;
    let plan = compiler.query(body, &parameters)?;
    Ok(PreparedStatement { statement: Statement::Query(plan.relation), parameter_types: compiler.binder.parameter_types().clone(), source: source.into(), notices: Vec::new(), settings: Default::default() })
}

/// Binds a parsed XTQL query against the catalog.
pub fn compile_query_in(query: &Query, catalog: &dyn Catalog, binder: &mut Binder, next_parameter: &mut usize, arguments: &[(usize, LogicalType)], timezone: &str, _memory: &Arc<MemoryBudget>) -> Result<Arc<Relation>> {
    let mut parameters = Parameters::default();
    let body = if let Query::Function { parameters: names, body } = query {
        if !bind_step::compile_query_arity_valid(names.len(), arguments.len()) { return Err(error(crate::errors::FN_ARITY_ERROR, format!("XTQL fn expects {} argument(s), got {}", names.len(), arguments.len()))); }
        for (name, (index, data_type)) in names.iter().zip(arguments) {
            *next_parameter = (*next_parameter).max(parameter_after(*index)?);
            parameters.lexical.insert(name.clone(), binder.parameter(*index, data_type.clone()));
        }
        body.as_ref()
    } else { query };
    let mut compiler = Compiler { catalog, binder, next_parameter, timezone };
    Ok(compiler.query(body, &parameters)?.relation)
}

#[derive(Clone, Default)]
struct Parameters {
    lexical: BTreeMap<String, PExpr>,
    named: BTreeMap<String, PExpr>,
}

impl Parameters {
    fn xtql(&self, name: &str) -> Option<&PExpr> {
        self.lexical.get(name).or_else(|| self.named.get(&normal(name)))
    }
}

fn out_of_scope(name: &str) -> Anomaly {
    error(crate::errors::INVALID_EXPRESSION, format!("Not all variables in expression are in scope: {name}"))
}

struct Compiler<'a, 'b> {
    catalog: &'a dyn Catalog,
    binder: &'b mut Binder,
    next_parameter: &'b mut usize,
    timezone: &'a str,
}

#[derive(Clone, Copy)]
enum ExpressionDemand { Value, Projection, NullOnly, Coalesce }

struct Bound { relation: Arc<Relation>, variables: BTreeMap<String, Field> }

/// Consecutive literal documents share a VALUES operator. A computed row has its own
/// evaluation scope and may introduce a subquery or an effect.
enum DocumentRows {
    Literals(Vec<Vec<PExpr>>),
    Computed { input: Arc<Relation>, cells: Vec<PExpr> },
}

impl DocumentRows {
    fn relation(self, schema: &Schema) -> Result<Relation> {
        match self {
            Self::Literals(rows) => Relation::new(schema.clone(), RelationNode::Values { rows }),
            Self::Computed { input, cells } => input.project(schema.fields().iter().cloned().zip(cells)
                .map(|(field, expr)| NamedExpr { field, expr }).collect()),
        }
    }
}

impl Bound {
    fn unit() -> Self { Self { relation: Arc::new(Relation::unit()), variables: BTreeMap::new() } }
    fn from_relation(relation: Relation) -> Self {
        let variables = relation.schema().fields().iter().map(|field| (field.name.clone(), field.clone())).collect();
        Self { relation: Arc::new(relation), variables }
    }
}

/// The first parameter that `index` leaves free.
fn parameter_after(index: usize) -> Result<usize> {
    rtdb_storage_encoding::counter::next_usize(index, || error(rtdb_plan::errors::QUERY_TOO_LARGE, "Parameter identifier space is exhausted"))
}

impl Compiler<'_, '_> {
    fn parameter_index(&mut self) -> Result<usize> {
        let index = *self.next_parameter;
        *self.next_parameter = parameter_after(index)?;
        Ok(index)
    }

    fn union_all(&mut self, queries: &[Query], parameters: &Parameters) -> Result<Bound> {
        let mut plans = queries.iter().map(|query| self.query(query, parameters)).collect::<Result<Vec<_>>>()?;
        let names: BTreeSet<_> = plans.iter().flat_map(|plan| plan.variables.keys().cloned()).collect();
        for plan in &mut plans {
            let expressions = names.iter().map(|name| {
                let expr = plan.variables.get(name).map_or(PExpr::Literal(Value::Null), Field::expression);
                Ok(NamedExpr { field: self.binder.field(name, None, expr.data_type())?, expr })
            }).collect::<Result<Vec<_>>>()?;
            *plan = Bound::from_relation(plan.relation.clone().project(expressions)?);
        }
        self.union_plans(plans)
    }

    fn union_plans(&mut self, plans: Vec<Bound>) -> Result<Bound> {
        let mut plans = plans.into_iter();
        let mut result = plans.next().ok_or_else(|| error(crate::errors::MALFORMED_UNION, "Union requires an input"))?;
        for right in plans {
            let fields = result.relation.schema().fields().iter().zip(right.relation.schema().fields()).map(|(left, right)| {
                self.binder.field(&left.name, None, left.data_type.join(&right.data_type))
            }).collect::<Result<_>>()?;
            result = Bound::from_relation(Relation::new(Schema::new(fields)?, RelationNode::Set {
                left: result.relation, right: right.relation, operator: SetOperator::Union, all: true,
            })?);
        }
        Ok(result)
    }

    fn query_function(&mut self, wrapper: &Query, body: &Query, parameters: &Parameters) -> Result<Bound> {
        if let Query::Function { parameters: names, .. } = wrapper {
            if names.iter().any(|name| parameters.xtql(name).is_none()) {
                return Err(error(crate::errors::FN_ARITY_ERROR, "Query function has unbound parameters"));
            }
        }
        let bound = self.query(body, parameters)?;
        self.pipeline(wrapper, bound, parameters)
    }

    fn query(&mut self, query: &Query, parameters: &Parameters) -> Result<Bound> {
        match query {
            Query::Function { body, .. } | Query::Pipeline { head: body, .. } => self.query_function(query, body, parameters),
            Query::From(from) => self.from(from, parameters),
            Query::Rel { input, bindings } => self.rel(input, bindings, parameters),
            Query::Unify(clauses) => self.unify(clauses, parameters),
            Query::UnionAll(queries) => self.union_all(queries, parameters),
        }
    }

    fn pipeline(&mut self, wrapper: &Query, mut bound: Bound, parameters: &Parameters) -> Result<Bound> {
        if let Query::Pipeline { tails, .. } = wrapper {
            for tail in tails { bound = self.tail(bound, tail, parameters)?; }
        }
        Ok(bound)
    }

    fn from_scan_columns(&mut self, from: &From, table: &TableBinding, system_time: &PTemporal) -> Result<Vec<Field>> {
        let mut names: BTreeSet<String> = from.bindings.iter().map(|binding| normal(&binding.name)).collect();
        if from.star { names.extend(table.columns.keys().cloned()); }
        for (period, from_col, to_col) in [("_valid_time", "_valid_from", "_valid_to"), ("_system_time", "_system_from", "_system_to")] {
            if names.remove(period) { names.insert(from_col.into()); names.insert(to_col.into()); }
        }
        names.iter().map(|name| self.binder.field(name, None, table.shown_column_type(name, system_time))).collect()
    }

    fn append_from_periods(&mut self, from: &From, bound: Bound) -> Result<Bound> {
        let mut period_projections = Vec::new();
        for (period, lower_name, upper_name) in [("_valid_time", "_valid_from", "_valid_to"), ("_system_time", "_system_from", "_system_to")] {
            if from.bindings.iter().any(|binding| normal(&binding.name) == period) {
                let lower = bound.variables.get(lower_name).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Temporal lower endpoint is missing"))?.expression();
                let upper = bound.variables.get(upper_name).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Temporal upper endpoint is missing"))?.expression();
                let data_type = LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(timestamp_type()) };
                period_projections.push(NamedExpr { field: self.binder.field(period, None, data_type)?, expr: PExpr::call(rtdb_plan::ScalarId::Period, vec![lower, upper])? });
            }
        }
        Self::project_periods(bound, period_projections)
    }

    fn project_periods(mut bound: Bound, period_projections: Vec<NamedExpr>) -> Result<Bound> {
        if !period_projections.is_empty() {
            let mut expressions = pass_through(&bound);
            expressions.extend(period_projections);
            bound = Bound::from_relation(bound.relation.project(expressions)?);
        }
        Ok(bound)
    }

    fn from(&mut self, from: &From, parameters: &Parameters) -> Result<Bound> {
        let table = self.source_binding(from)?;
        let star_names = from.star.then(|| table.columns.keys().cloned().collect::<BTreeSet<_>>());
        let valid_time = self.temporal(from.valid_time.as_ref(), parameters)?;
        let system_time = self.temporal(from.system_time.as_ref(), parameters)?;
        let columns = self.from_scan_columns(from, &table, &system_time)?;
        let scan = Scan { table, columns, valid_time, system_time, clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false };
        let bound = Bound::from_relation(Relation::shown_scan(scan, |name, ty| self.binder.field(name, None, ty))?);
        let bound = self.append_from_periods(from, bound)?;
        self.outputs(bound, &from.bindings, star_names.as_ref(), parameters)
    }

    fn source_binding(&self, from: &From) -> Result<TableBinding> {
        let database = match &from.database {
            Some(name) => name.clone(),
            None => self.catalog.default_database().into(),
        };
        if !self.catalog.databases().contains(&database) { return Err(error(rtdb_plan::errors::UNKNOWN_DB, format!("Unknown database: {database}"))); }
        let name = QualifiedTable { database, table: from.table.clone() };
        Ok(self.catalog.table(&name)?.unwrap_or_else(|| TableBinding::new(name, None, StructFields::new())))
    }

    fn temporal_endpoint(&mut self, expr: &Expr, parameters: &Parameters) -> Result<PExpr> {
        if contains_subquery(expr) {
            return Err(error(crate::errors::INVALID_EXPRESSION, "Temporal scan filters cannot contain relational subqueries; pass the bound as a query parameter"));
        }
        self.expr(expr, &mut Bound::unit(), parameters)
    }

    fn optional_temporal_endpoint(&mut self, expr: Option<&Expr>, parameters: &Parameters) -> Result<PExpr> {
        match expr {
            Some(expr) => self.temporal_endpoint(expr, parameters),
            None => Ok(PExpr::Literal(Value::Null)),
        }
    }

    fn temporal(&mut self, filter: Option<&TemporalFilter>, parameters: &Parameters) -> Result<PTemporal> {
        let filter = match filter {
            None => PTemporal::Default,
            Some(TemporalFilter::All) => PTemporal::All,
            Some(TemporalFilter::At(at)) => PTemporal::At(Box::new(self.temporal_endpoint(at, parameters)?)),
            Some(TemporalFilter::In { from, to }) => PTemporal::FromTo {
                from: Box::new(self.optional_temporal_endpoint(from.as_ref(), parameters)?),
                to: Box::new(self.optional_temporal_endpoint(to.as_ref(), parameters)?),
            },
        };
        Self::validate_temporal(filter)
    }

    fn validate_temporal(filter: PTemporal) -> Result<PTemporal> {
        if filter.is_drawn() {
            return Err(error(crate::errors::INVALID_EXPRESSION, "A temporal scan filter must be one value for the query, so it cannot call a volatile function"));
        }
        Ok(filter)
    }

    fn collect_output_variables(
        &mut self,
        sources: &BTreeMap<String, Field>,
        bindings: &[Binding],
        parameters: &Parameters,
        output: &mut BTreeMap<String, NamedExpr>,
        order: &mut Vec<String>,
        predicates: &mut Vec<PExpr>,
    ) -> Result<BTreeMap<String, Field>> {
        let mut expression_scope = BTreeMap::new();
        for binding in bindings {
            let source = sources.get(&normal(&binding.name)).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, format!("Missing source column {}", binding.name)))?;
            if let Some(variable) = binding_variable(&binding.expression, parameters) {
                let variable = normal(variable);
                self.output_variable(&variable, source, output, predicates)?;
                if expression_scope.insert(variable.clone(), source.clone()).is_none() {
                    order.push(variable);
                }
            }
        }
        Ok(expression_scope)
    }

    fn output_variable(&mut self, name: &str, source: &Field, output: &mut BTreeMap<String, NamedExpr>, predicates: &mut Vec<PExpr>) -> Result<()> {
        use bind_step::OutputAction;
        let existing = output.get(name);
        let expr = source.expression();
        match bind_step::output_action(existing.map(|entry| (&entry.expr, entry.expr == expr))) {
            OutputAction::Insert => {
                let field = self.binder.field(name, None, source.data_type.clone())?;
                output.insert(name.into(), NamedExpr { field, expr });
            }
            OutputAction::Constrain(previous) => predicates.push(PExpr::binary(BinaryOp::Eq, previous.clone(), expr)),
            OutputAction::Reuse => {}
        }
        Ok(())
    }

    fn seed_star_outputs(&mut self, sources: &BTreeMap<String, Field>, star: Option<&BTreeSet<String>>, output: &mut BTreeMap<String, NamedExpr>) -> Result<()> {
        if let Some(star) = star {
            for (name, source) in sources.iter().filter(|(name, _)| star.contains(*name)) {
                output.insert(name.clone(), NamedExpr { field: self.binder.field(name, None, source.data_type.clone())?, expr: source.expression() });
            }
        }
        Ok(())
    }

    fn collect_output_predicates(&mut self, sources: &BTreeMap<String, Field>, bindings: &[Binding], bound: &mut Bound, parameters: &Parameters, predicates: &mut Vec<PExpr>) -> Result<()> {
        for binding in bindings {
            if binding_variable(&binding.expression, parameters).is_some() { continue; }
            let source = sources.get(&normal(&binding.name)).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Missing binding source"))?.expression();
            let value = self.expr(&binding.expression, bound, parameters)?;
            predicates.push(PExpr::binary(BinaryOp::Eq, source, value));
        }
        Ok(())
    }

    fn outputs(&mut self, mut bound: Bound, bindings: &[Binding], star: Option<&BTreeSet<String>>, parameters: &Parameters) -> Result<Bound> {
        let sources = std::mem::take(&mut bound.variables);
        let mut output: BTreeMap<String, NamedExpr> = BTreeMap::new();
        let mut order = Vec::new();
        self.seed_star_outputs(&sources, star, &mut output)?;
        let mut predicates = Vec::new();
        let mut expression_scope = self.collect_output_variables(&sources, bindings, parameters, &mut output, &mut order, &mut predicates)?;
        if let Some(star) = star { expression_scope.extend(sources.iter().filter(|(name, _)| star.contains(*name)).map(|(name, field)| (name.clone(), field.clone()))); }
        bound.variables = expression_scope;
        self.collect_output_predicates(&sources, bindings, &mut bound, parameters, &mut predicates)?;
        Self::finish_outputs(bound, predicates, order, output)
    }

    fn finish_outputs(mut bound: Bound, predicates: Vec<PExpr>, order: Vec<String>, mut output: BTreeMap<String, NamedExpr>) -> Result<Bound> {
        for predicate in predicates { bound.relation = Arc::new(bound.relation.filter(predicate)?); }
        let mut projections = Vec::with_capacity(output.len());
        projections.extend(order.iter().filter_map(|name| output.remove(name)));
        projections.extend(output.into_values());
        Ok(Bound::from_relation(bound.relation.project(projections)?))
    }

    fn union_document_rows(schema: Schema, rows: Vec<DocumentRows>) -> Result<Bound> {
        let mut inputs = rows.into_iter();
        let Some(first) = inputs.next() else { return Ok(Bound::from_relation(Relation::empty(schema))); };
        let mut relation = first.relation(&schema)?;
        for input in inputs {
            let right = Arc::new(input.relation(&schema)?);
            relation = Relation::new(schema.clone(), RelationNode::Set {
                left: Arc::new(relation), right, operator: SetOperator::Union, all: true,
            })?;
        }
        Ok(Bound::from_relation(relation))
    }

    fn rel_documents(&mut self, documents: &[Vec<(String, Expr)>], requested: BTreeSet<String>, parameters: &Parameters) -> Result<Bound> {
        let mut names = BTreeMap::new();
        let mut columns: BTreeMap<_, _> = requested.into_iter().map(|name| (name, (LogicalType::Nothing, None))).collect();
        for (name, _) in documents.iter().flatten() {
            names.entry(name.as_str()).or_insert_with(|| {
                let key = normal(name);
                columns.entry(key.clone()).or_insert((LogicalType::Nothing, None));
                key
            });
        }
        let mut rows = Vec::new();
        for document in documents {
            // The last spelling of an equivalent column wins. Taking each slot resets
            // absent cells to null without a new name map for each row.
            for (name, value) in document {
                let (_, cell) = names.get(name.as_str()).and_then(|key| columns.get_mut(key))
                    .ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Missing document column"))?;
                *cell = Some(value);
            }
            let mut input = None;
            let mut cells = Vec::with_capacity(columns.len());
            for (ty, cell) in columns.values_mut() {
                let expr = match cell.take() {
                    Some(Expr::Literal(value)) => PExpr::Literal(value.clone()),
                    Some(expr) => self.expr(expr, input.get_or_insert_with(Bound::unit), parameters)?,
                    None => PExpr::Literal(Value::Null),
                };
                *ty = ty.join(&expr.data_type());
                cells.push(expr);
            }
            if let Some(bound) = input {
                rows.push(DocumentRows::Computed { input: bound.relation, cells });
            } else if let Some(DocumentRows::Literals(batch)) = rows.last_mut() {
                batch.push(cells);
            } else {
                rows.push(DocumentRows::Literals(vec![cells]));
            }
        }
        self.document_relation(columns.into_iter().map(|(name, (ty, _))| (name, ty)), rows)
    }

    fn document_relation(&mut self, columns: impl Iterator<Item = (String, LogicalType)>, rows: Vec<DocumentRows>) -> Result<Bound> {
        let fields = columns.map(|(name, ty)| {
            let data_type = if ty == LogicalType::Nothing { LogicalType::Null } else { ty };
            self.binder.field(name, None, data_type)
        }).collect::<Result<Vec<_>>>()?;
        Self::union_document_rows(Schema::new(fields)?, rows)
    }

    fn rel_parameter(&mut self, name: &str, requested: BTreeSet<String>, parameters: &Parameters) -> Result<Bound> {
        let expression = parameters.xtql(name).cloned().ok_or_else(|| error(crate::errors::REL, "Illegal second argument to `rel`"))?;
        let element_type = list_element(&expression.data_type());
        let element = self.binder.field("xt$document", None, element_type.clone())?;
        let relation = Relation::new(Schema::new(vec![element.clone()])?, RelationNode::Unnest {
            input: Arc::new(Relation::unit()), expr: expression, element: element.clone(), ordinality: None, outer: false,
        })?;
        let expressions = requested.iter().map(|name| {
            let data_type = field_type(&element_type, name);
            Ok(NamedExpr { field: self.binder.field(name, None, data_type.clone())?, expr: PExpr::Field { expr: Box::new(element.expression()), name: name.clone(), data_type } })
        }).collect::<Result<Vec<_>>>()?;
        Ok(Bound::from_relation(Arc::new(relation).project(expressions)?))
    }

    fn rel(&mut self, input: &RelationInput, bindings: &[Binding], parameters: &Parameters) -> Result<Bound> {
        let requested: BTreeSet<_> = bindings.iter().map(|binding| normal(&binding.name)).collect();
        let bound = match input {
            RelationInput::Documents(documents) => self.rel_documents(documents, requested, parameters)?,
            RelationInput::Parameter(name) => self.rel_parameter(name, requested, parameters)?,
        };
        self.outputs(bound, bindings, None, parameters)
    }

    fn tail_limit_offset(&mut self, mut bound: Bound, expr: &Expr, tail: &Tail, parameters: &Parameters) -> Result<Bound> {
        let is_limit = matches!(tail, Tail::Limit(_));
        let expression = self.expr(expr, &mut bound, parameters)?;
        Self::check_count(&expression, is_limit)?;
        bound.relation = Arc::new(if is_limit { bound.relation.limit(None, Some(expression))? } else { bound.relation.limit(Some(expression), None)? });
        Ok(bound)
    }

    fn check_count(expression: &PExpr, is_limit: bool) -> Result<()> {
        let (is_param, is_i64, value) = match expression {
            PExpr::Parameter { .. } => (true, false, 0),
            PExpr::Literal(Value::I64(value)) => (false, true, *value),
            _ => (false, false, 0),
        };
        if bind_step::limit_offset_bound_valid(is_param, is_i64, value) { return Ok(()); }
        Err(if is_limit { error(crate::errors::INVALID_LIMIT, "Limit must be a non-negative integer literal or parameter") }
            else { error(crate::errors::INVALID_OFFSET, "Offset must be a non-negative integer literal or parameter") })
    }

    fn tail_order_or_limit(&mut self, bound: Bound, tail: &Tail, parameters: &Parameters) -> Result<Bound> {
        match tail {
            Tail::Unnest(binding) => self.unnest(bound, binding, false, parameters),
            Tail::Aggregate(bindings) => self.aggregate(bound, bindings, parameters),
            Tail::OrderBy(order) => self.sort_tail(bound, order, parameters),
            Tail::Limit(expr) | Tail::Offset(expr) => self.tail_limit_offset(bound, expr, tail, parameters),
            _ => Ok(bound),
        }
    }

    fn tail(&mut self, bound: Bound, tail: &Tail, parameters: &Parameters) -> Result<Bound> {
        match tail {
            Tail::Where(predicates) => self.where_tail(bound, predicates, parameters),
            Tail::With(bindings) => self.projection(bound, bindings, true, false, parameters),
            Tail::Return(bindings) => self.projection(bound, bindings, false, false, parameters),
            Tail::Without(names) => self.without_tail(bound, names),
            other => self.tail_order_or_limit(bound, other, parameters),
        }
    }

    fn sort_tail(&mut self, mut bound: Bound, order: &[crate::ast::OrderSpec], parameters: &Parameters) -> Result<Bound> {
        let mut order_by = Vec::new();
        for order in order {
            order_by.push(SortExpr { expr: self.expr(&order.expression, &mut bound, parameters)?, descending: order.descending, nulls_first: bind_step::sort_nulls_first_default(order.nulls_first, order.descending) });
        }
        bound.relation = Arc::new(bound.relation.sort(order_by)?);
        self.visible(bound)
    }

    fn where_tail(&mut self, mut bound: Bound, predicates: &[Expr], parameters: &Parameters) -> Result<Bound> {
        for predicate in predicates {
            let predicate = self.expr(predicate, &mut bound, parameters)?;
            bound.relation = Arc::new(bound.relation.filter(predicate)?);
        }
        self.visible(bound)
    }

    fn without_tail(&mut self, mut bound: Bound, names: &[String]) -> Result<Bound> {
        for name in names { bound.variables.remove(&normal(name)); }
        self.visible(bound)
    }

    fn visible(&self, bound: Bound) -> Result<Bound> {
        Ok(Bound::from_relation(bound.relation.clone().project(pass_through(&bound))?))
    }

    fn upsert_projection(projections: &mut Vec<(String, NamedExpr)>, name: String, field: Field, expr: PExpr) {
        match projections.iter_mut().find(|(existing, _)| *existing == name) {
            Some((_, projection)) => *projection = NamedExpr { field, expr },
            None => projections.push((name, NamedExpr { field, expr })),
        }
    }

    fn projection(&mut self, mut bound: Bound, bindings: &[Binding], keep: bool, unify: bool, parameters: &Parameters) -> Result<Bound> {
        // In the reference's projection order: passed-through variables, then each new binding as written.
        let mut projections: Vec<(String, NamedExpr)> = if keep { pass_through(&bound).into_iter().map(|projection| (projection.field.name.clone(), projection)).collect() } else { Vec::new() };
        let mut predicates = Vec::new();
        for binding in bindings {
            let name = normal(&binding.name);
            let expr = self.expr_with_demand(&binding.expression, &mut bound, parameters, ExpressionDemand::Projection)?;
            if let Some(existing) = bind_step::projection_source(unify, bound.variables.get(&name)) {
                predicates.push(PExpr::binary(BinaryOp::Eq, existing.expression(), expr));
                continue;
            }
            let field = self.binder.field(&name, None, expr.data_type())?;
            Self::upsert_projection(&mut projections, name, field, expr);
        }
        Self::finish_projection(bound, predicates, projections)
    }

    fn finish_projection(mut bound: Bound, predicates: Vec<PExpr>, projections: Vec<(String, NamedExpr)>) -> Result<Bound> {
        for predicate in predicates { bound.relation = Arc::new(bound.relation.filter(predicate)?); }
        Ok(Bound::from_relation(bound.relation.project(projections.into_iter().map(|(_, projection)| projection).collect())?))
    }

    fn unnest(&mut self, mut bound: Bound, binding: &Binding, unify: bool, parameters: &Parameters) -> Result<Bound> {
        let expression = self.expr(&binding.expression, &mut bound, parameters)?;
        let name = normal(&binding.name);
        let element = self.binder.field(&name, None, list_element(&expression.data_type()))?;
        let schema = bound.relation.schema().concat(&Schema::new(vec![element.clone()])?)?;
        bound.relation = Arc::new(Relation::new(schema, RelationNode::Unnest { input: bound.relation, expr: expression, element: element.clone(), ordinality: None, outer: false })?);
        if let Some(existing) = bound.variables.get(&name).filter(|_| unify) {
            bound.relation = Arc::new(bound.relation.filter(PExpr::binary(BinaryOp::Eq, existing.expression(), element.expression()))?);
        } else { bound.variables.insert(name, element); }
        self.visible(bound)
    }

    fn apply_unify_clause(&mut self, bound: Bound, clause: Clause, parameters: &Parameters) -> Result<Bound> {
        match clause {
            Clause::Where(predicates) => self.tail(bound, &Tail::Where(predicates), parameters),
            Clause::With(bindings) => self.projection(bound, &bindings, true, true, parameters),
            Clause::Unnest(binding) => self.unnest(bound, &binding, true, parameters),
            Clause::Join { left, query, arguments, bindings } => self.join_clause(bound, left, &query, arguments.as_deref(), &bindings, parameters),
            Clause::Source(_) => Err(error(crate::errors::INVALID_EXPRESSION, "Source clause escaped source planning")),
        }
    }

    fn join_clause(&mut self, mut bound: Bound, left: bool, query: &Query, args: Option<&[Expr]>, bindings: &[Binding], parameters: &Parameters) -> Result<Bound> {
        let (dependent, arguments) = self.subquery(query, args, &mut bound, parameters)?;
        let dependent = self.outputs(dependent, bindings, None, parameters)?;
        self.join(bound, dependent, left, Some(arguments))
    }

    fn unify_clause_tag(clause: &Clause) -> u8 {
        match clause { Clause::Where(_) => 0, Clause::With(_) => 1, Clause::Join { .. } => 2, Clause::Unnest(_) => 3, Clause::Source(_) => 4 }
    }

    fn partition_unify_clauses(&mut self, clauses: &[Clause], parameters: &Parameters) -> Result<(Bound, Vec<Clause>)> {
        let mut bound = Bound::unit();
        let mut pending = Vec::new();
        for clause in clauses {
            if let Clause::Source(source) = clause {
                bound = self.unify_source(bound, source, parameters)?;
            } else {
                Self::queue_clause(clause, &mut pending);
            }
        }
        Ok((bound, pending))
    }

    fn unify_source(&mut self, bound: Bound, source: &Query, parameters: &Parameters) -> Result<Bound> {
        if matches!(source, Query::From(From { star: true, .. })) { return Err(error(crate::errors::INVALID_FROM, "* is not a valid in from when inside a unify context")); }
        let source = self.query(source, parameters)?;
        self.join(bound, source, false, None)
    }

    fn queue_clause(clause: &Clause, pending: &mut Vec<Clause>) {
        match clause {
            Clause::With(bindings) => pending.extend(bindings.iter().map(|binding| Clause::With(vec![binding.clone()]))),
            Clause::Where(predicates) => pending.extend(predicates.iter().map(|predicate| Clause::Where(vec![predicate.clone()]))),
            clause => pending.push(clause.clone()),
        }
    }

    fn unify(&mut self, clauses: &[Clause], parameters: &Parameters) -> Result<Bound> {
        let (mut bound, mut pending) = self.partition_unify_clauses(clauses, parameters)?;
        pending.sort_by_key(|clause| bind_step::unify_clause_priority(Self::unify_clause_tag(clause)));
        while !pending.is_empty() {
            let Some(index) = pending.iter().position(|clause| required_clause(clause, parameters).iter().all(|name| bound.variables.contains_key(name))) else {
                return Err(error(crate::errors::NO_AVAILABLE_CLAUSES, "No available clauses: unresolved or cyclic variable dependencies"));
            };
            bound = self.apply_unify_clause(bound, pending.remove(index), parameters)?;
        }
        Ok(bound)
    }

    fn build_apply_join(&mut self, left: &Bound, mut right: Bound, shared: &[(Field, Field)], outer: bool, mut arguments: Vec<(usize, PExpr)>) -> Result<Relation> {
        for (left, right_field) in shared {
            let index = self.parameter_index()?;
            arguments.push((index, left.expression()));
            let parameter = PExpr::Parameter { index, data_type: left.data_type.clone() };
            right.relation = Arc::new(right.relation.filter(PExpr::binary(BinaryOp::Eq, right_field.expression(), parameter))?);
        }
        let schema = left.relation.schema().concat(&if outer { right.relation.schema().nullable()? } else { right.relation.schema().clone() })?;
        Relation::new(schema, RelationNode::Apply { input: Arc::clone(&left.relation), dependent: right.relation, arguments, kind: if outer { ApplyKind::Left } else { ApplyKind::Inner }, output: None })
    }

    fn join(&mut self, left: Bound, right: Bound, outer: bool, apply: Option<Vec<(usize, PExpr)>>) -> Result<Bound> {
        let dependent_wins = bind_step::join_dependent_wins(outer, apply.as_ref().is_some_and(|arguments| !arguments.is_empty()));
        let shared = Self::shared_fields(&left, &right);
        let right_vars = right.variables.clone();
        let relation = match apply {
            Some(arguments) => self.build_apply_join(&left, right, &shared, outer, arguments)?,
            None => {
                let condition = and(shared.iter().map(|(left, right)| PExpr::binary(BinaryOp::Eq, left.expression(), right.expression())).collect());
                Relation::join(left.relation, right.relation, if outer { JoinKind::Left } else { JoinKind::Inner }, condition)?
            }
        };
        let variables = Self::joined_variables(left.variables, right_vars, outer, dependent_wins);
        self.visible(Bound { relation: Arc::new(relation), variables })
    }

    fn shared_fields(left: &Bound, right: &Bound) -> Vec<(Field, Field)> {
        left.variables.iter().filter_map(|(name, left)| right.variables.get(name).map(|right| (left.clone(), right.clone()))).collect()
    }

    fn joined_variables(mut variables: BTreeMap<String, Field>, right_vars: BTreeMap<String, Field>, outer: bool, dependent_wins: bool) -> BTreeMap<String, Field> {
        for (name, mut field) in right_vars {
            if outer { field.data_type = field.data_type.maybe(); }
            if dependent_wins { variables.insert(name, field); } else { variables.entry(name).or_insert(field); }
        }
        variables
    }

    fn subquery(&mut self, query: &Query, args: Option<&[Expr]>, outer: &mut Bound, parameters: &Parameters) -> Result<(Bound, Vec<(usize, PExpr)>)> {
        let mut local = parameters.clone();
        let mut arguments = Vec::new();
        let body = if let Query::Function { parameters: names, body } = query {
            if !bind_step::subquery_arity_valid(true, names.len(), args.map(<[Expr]>::len)) { return Err(error(crate::errors::SUBQUERY_ARITY_ERROR, "Subquery arity error")); }
            arguments = self.subquery_arguments(names, args, outer, parameters, &mut local)?;
            body.as_ref()
        } else {
            if !bind_step::subquery_arity_valid(false, 0, args.map(<[Expr]>::len)) { return Err(error(crate::errors::SUBQUERY_ARITY_ERROR, "A query without a function takes no arguments")); }
            query
        };
        Ok((self.query(body, &local)?, arguments))
    }

    fn subquery_arguments(&mut self, names: &[String], args: Option<&[Expr]>, outer: &mut Bound, parameters: &Parameters, local: &mut Parameters) -> Result<Vec<(usize, PExpr)>> {
        let mut arguments = Vec::new();
        for (position, name) in names.iter().enumerate() {
            let implicit = Expr::Variable(name.clone());
            let argument = match args {
                Some(args) => args.get(position).ok_or_else(|| error(crate::errors::SUBQUERY_ARITY_ERROR, "Subquery arity error"))?,
                None => &implicit,
            };
            let argument = self.expr(argument, outer, parameters)?;
            let index = self.parameter_index()?;
            local.lexical.insert(name.clone(), PExpr::Parameter { index, data_type: argument.data_type() });
            arguments.push((index, argument));
        }
        Ok(arguments)
    }

    fn expr(&mut self, expr: &Expr, bound: &mut Bound, parameters: &Parameters) -> Result<PExpr> {
        self.expr_with_demand(expr, bound, parameters, ExpressionDemand::Value)
    }

    fn bind_subquery_expr(&mut self, kind: &SubqueryKind, query: &Query, arguments: Option<&[Expr]>, bound: &mut Bound, parameters: &Parameters) -> Result<PExpr> {
        let (dependent, arguments) = self.subquery(query, arguments, bound, parameters)?;
        let document = LogicalType::Struct(dependent.variables.iter().map(|(name, field)| (name.clone(), field.data_type.clone())).collect());
        let (kind, data_type) = match kind {
            SubqueryKind::Scalar => (ApplyKind::Scalar, Self::scalar_column_type(&dependent)?),
            SubqueryKind::Exists => (ApplyKind::Exists, LogicalType::Scalar(ScalarType::Bool)),
            SubqueryKind::Pull => (ApplyKind::Pull, document.maybe()),
            SubqueryKind::PullMany => (ApplyKind::PullMany, LogicalType::list(document).maybe()),
        };
        let output = self.binder.field("xt$subquery", None, data_type)?;
        let schema = bound.relation.schema().concat(&Schema::new(vec![output.clone()])?)?;
        bound.relation = Arc::new(Relation::new(schema, RelationNode::Apply { input: bound.relation.clone(), dependent: dependent.relation, arguments, kind, output: Some(output.clone()) })?);
        Ok(output.expression())
    }

    fn scalar_column_type(dependent: &Bound) -> Result<LogicalType> {
        let fields = dependent.relation.schema().fields();
        let invalid = || error(crate::errors::INVALID_SCALAR_SUBQUERY, "Scalar subquery must only return a single column");
        if !bind_step::scalar_subquery_width_valid(fields.len()) { return Err(invalid()); }
        Ok(fields.first().ok_or_else(invalid)?.data_type.clone().maybe())
    }

    fn bind_call_expr(&mut self, function: &str, arguments: &[Expr], bound: &mut Bound, parameters: &Parameters, demand: ExpressionDemand) -> Result<PExpr> {
        if ["percentile-cont", "percentile_cont", "percentile-disc", "percentile_disc"].iter().any(|name| function.eq_ignore_ascii_case(name)) {
            return Err(error(crate::errors::INVALID_EXPRESSION, "Ordered-set percentiles require SQL PERCENTILE_CONT or PERCENTILE_DISC with WITHIN GROUP"));
        }
        if aggregate_function(function).is_some() { return Err(error(crate::errors::INVALID_EXPRESSION, "Aggregate functions require an aggregate clause")); }
        self.scalar_expression(function, arguments, bound, parameters, demand)
    }

    fn collection_value(&mut self, expr: &Expr, values: &[Expr], bound: &mut Bound, parameters: &Parameters) -> Result<PExpr> {
        let args = values.iter().map(|value| self.expr(value, bound, parameters)).collect::<Result<Vec<_>>>()?;
        match expr {
            Expr::Set(_) => PExpr::call(rtdb_plan::ScalarId::Set, args),
            _ => Ok(PExpr::List(args)),
        }
    }

    fn expr_composite(&mut self, expr: &Expr, bound: &mut Bound, parameters: &Parameters, demand: ExpressionDemand) -> Result<PExpr> {
        Ok(match expr {
            Expr::List(values) | Expr::Set(values) => self.collection_value(expr, values, bound, parameters)?,
            Expr::Map(values) => PExpr::Struct(values.iter().map(|(name, value)| Ok((normal(name), self.expr(value, bound, parameters)?))).collect::<Result<_>>()?),
            Expr::Call { function, arguments } => self.bind_call_expr(function, arguments, bound, parameters, demand)?,
            Expr::Subquery { kind, query, arguments } => self.bind_subquery_expr(kind, query, arguments.as_deref(), bound, parameters)?,
            _ => PExpr::Literal(Value::Null),
        })
    }

    fn expr_with_demand(&mut self, expr: &Expr, bound: &mut Bound, parameters: &Parameters, demand: ExpressionDemand) -> Result<PExpr> {
        Ok(match expr {
            Expr::Literal(value) => PExpr::Literal(value.clone()),
            Expr::Cast { expr, target } => self.bind_cast(expr, target, bound, parameters)?,
            Expr::Variable(name) | Expr::LogicVariable(name) => Self::variable_expr(expr, name, bound, parameters)?,
            Expr::Get { object, field } => self.bind_field(object, field, bound, parameters)?,
            other => self.expr_composite(other, bound, parameters, demand)?,
        })
    }

    fn bind_cast(&mut self, expr: &Expr, target: &rtdb_plan::CastTarget, bound: &mut Bound, parameters: &Parameters) -> Result<PExpr> {
        let expr = self.expr_with_demand(expr, bound, parameters, ExpressionDemand::NullOnly)?;
        target.validate_source(&expr.data_type())?;
        PExpr::written_cast(expr, target.bind_timezone(self.timezone))
    }

    fn bind_field(&mut self, object: &Expr, field: &str, bound: &mut Bound, parameters: &Parameters) -> Result<PExpr> {
        let object = self.expr(object, bound, parameters)?;
        let data_type = field_type(&object.data_type(), field);
        Ok(PExpr::Field { expr: Box::new(object), name: field.into(), data_type })
    }

    fn variable_expr(expr: &Expr, name: &str, bound: &Bound, parameters: &Parameters) -> Result<PExpr> {
        if let Expr::Variable(_) = expr {
            if let Some(value) = parameters.xtql(name) { return Ok(value.clone()); }
        }
        bound.variables.get(&normal(name)).map(Field::expression).ok_or_else(|| out_of_scope(name))
    }

    fn demand_to_kind(d: ExpressionDemand) -> ArgDemandKind {
        match d {
            ExpressionDemand::Value => ArgDemandKind::Value,
            ExpressionDemand::Projection => ArgDemandKind::Projection,
            ExpressionDemand::NullOnly => ArgDemandKind::NullOnly,
            ExpressionDemand::Coalesce => ArgDemandKind::Coalesce,
        }
    }

    fn kind_to_demand(k: ArgDemandKind) -> ExpressionDemand {
        match k {
            ArgDemandKind::Value => ExpressionDemand::Value,
            ArgDemandKind::Projection => ExpressionDemand::Projection,
            ArgDemandKind::NullOnly => ExpressionDemand::NullOnly,
            ArgDemandKind::Coalesce => ExpressionDemand::Coalesce,
        }
    }

    fn bind_sleep_expression(&mut self, catalog: &FunctionCatalog, args: Vec<PExpr>, bound: &mut Bound, demand: ExpressionDemand) -> Result<std::result::Result<PExpr, Vec<PExpr>>> {
        let types = args.iter().map(PExpr::data_type).collect::<Vec<_>>();
        let Selected::Effect { dispatch, result_type } = catalog.select_scalar(ScalarId::Sleep, &types)? else {
            return Err(error(crate::errors::INVALID_EXPRESSION, "SLEEP is an effect callable"));
        };
        match bind_step::sleep_demand_action(Self::demand_to_kind(demand), result_type == LogicalType::Null) {
            SleepDemandAction::HoistEffect => {
                let output = self.binder.field("xt$sleep", None, result_type)?;
                bound.relation = Arc::new(Arc::clone(&bound.relation).effect(dispatch, args, output.clone())?);
                Ok(Ok(output.expression()))
            }
            SleepDemandAction::FoldNull => Ok(Ok(PExpr::Literal(Value::Null))),
            SleepDemandAction::FallbackCall => Ok(Err(args)),
        }
    }

    fn scalar_arg_is_null_only(id: Option<ScalarId>) -> bool {
        matches!(id, Some(ScalarId::Mod | ScalarId::ColDescription | ScalarId::PgIndexamHasProperty | ScalarId::Patch))
    }

    fn coalesce_short_circuits(name: &str, value: &PExpr) -> bool {
        name == "coalesce" && matches!(value, PExpr::Literal(v) if !matches!(v, Value::Null | Value::Undefined))
    }

    fn bind_scalar_args(&mut self, name: &str, id: Option<ScalarId>, arguments: &[Expr], bound: &mut Bound, parameters: &Parameters, demand: ExpressionDemand) -> Result<Vec<PExpr>> {
        let is_null_only_fn = Self::scalar_arg_is_null_only(id);
        let mut args = Vec::with_capacity(arguments.len());
        let mut reachable = true;
        for (index, argument) in arguments.iter().enumerate() {
            let arg_demand = Self::kind_to_demand(bind_step::scalar_argument_demand(
                reachable, is_null_only_fn, name == "coalesce",
                bind_step::first_argument(index, id == Some(ScalarId::Nullif)),
                bind_step::first_argument(index, ["between", "between_symmetric"].contains(&name)),
                Self::demand_to_kind(demand),
            ));
            let value = self.expr_with_demand(argument, bound, parameters, arg_demand)?;
            if Self::coalesce_short_circuits(name, &value) { reachable = false; }
            args.push(value);
        }
        Ok(args)
    }

    fn scalar_expression(&mut self, function: &str, arguments: &[Expr], bound: &mut Bound, parameters: &Parameters, demand: ExpressionDemand) -> Result<PExpr> {
        let name = normal(function);
        let catalog = FunctionCatalog::shared_builtins();
        let id = match catalog.resolve(&name) { Some(Resolved::Scalar(id)) => Some(id), _ => None };
        let mut args = self.bind_scalar_args(&name, id, arguments, bound, parameters, demand)?;
        if id == Some(ScalarId::Sleep) {
            args = match self.bind_sleep_expression(catalog, args, bound, demand)? { Ok(expr) => return Ok(expr), Err(args) => args };
        }
        rtdb_plan::bind_clock_timezone(scalar_call(function, args)?, Some(self.timezone))
    }

    fn check_aggregate_scope(expression: &Expr, bound: &Bound, groups: &BTreeMap<String, NamedExpr>, parameters: &Parameters) -> Result<()> {
        let mut required = BTreeSet::new();
        required_expr(expression, parameters, &mut required);
        let mut ungrouped = required.iter().filter(|name| bind_step::needs_group(name.starts_with("xt$aggregate$"), groups.contains_key(*name))).peekable();
        let any = ungrouped.peek().is_some();
        let missing = ungrouped.any(|name| !bound.variables.contains_key(name));
        Self::scope_result(bind_step::aggregate_scope(missing, any))
    }

    fn scope_result(scope: bind_step::Scope) -> Result<()> {
        match scope {
            bind_step::Scope::Missing => Err(error(crate::errors::INVALID_EXPRESSION, "Not all variables in expression are in scope")),
            bind_step::Scope::Ungrouped => Err(error(crate::errors::INVALID_EXPRESSION, "Variables outside of aggregate expressions must be grouping columns")),
            bind_step::Scope::Valid => Ok(()),
        }
    }

    fn adjust_grouped_array_agg(groups: &BTreeMap<String, NamedExpr>, aggregates: &mut [AggregateExpr]) -> Result<()> {
        for aggregate in aggregates {
            if bind_step::grouped_array(!groups.is_empty(), aggregate.function == AggregateFunction::ArrayAgg) {
                let input_type = aggregate.argument.as_ref().map(PExpr::data_type).unwrap_or(LogicalType::Null);
                aggregate.field.data_type = aggregate_type(&aggregate.function, input_type, true)?;
            }
        }
        Ok(())
    }

    fn group_columns(bound: &Bound, bindings: &[Binding], parameters: &Parameters) -> Result<BTreeMap<String, NamedExpr>> {
        let mut groups = BTreeMap::new();
        for binding in bindings {
            if let Some(name) = binding_variable(&binding.expression, parameters) {
                let name = normal(name);
                let field = bound.variables.get(&name).cloned().ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Not all variables in expression are in scope"))?;
                groups.insert(name, NamedExpr { expr: field.expression(), field });
            }
        }
        Ok(groups)
    }

    fn aggregate(&mut self, mut bound: Bound, bindings: &[Binding], parameters: &Parameters) -> Result<Bound> {
        let groups = Self::group_columns(&bound, bindings, parameters)?;
        let mut aggregates = Vec::new();
        let mut outputs = Vec::new();
        for binding in bindings {
            let expression = self.rewrite_aggregates(&binding.expression, &mut bound, parameters, &mut aggregates)?;
            Self::check_aggregate_scope(&expression, &bound, &groups, parameters)?;
            outputs.push(Binding { name: binding.name.clone(), expression });
        }
        Self::adjust_grouped_array_agg(&groups, &mut aggregates)?;
        let mut variables: BTreeMap<_, _> = groups.iter().map(|(name, group)| (name.clone(), group.field.clone())).collect();
        variables.extend(aggregates.iter().map(|aggregate: &AggregateExpr| (aggregate.field.name.clone(), aggregate.field.clone())));
        let fields = groups.values().map(|group| group.field.clone()).chain(aggregates.iter().map(|aggregate| aggregate.field.clone())).collect();
        let relation = Relation::new(Schema::new(fields)?, RelationNode::Aggregate { input: bound.relation, groups: groups.into_values().collect(), aggregates })?;
        self.projection(Bound { relation: Arc::new(relation), variables }, &outputs, false, false, parameters)
    }

    fn project_aggregate_argument(&mut self, argument: Option<PExpr>, bound: &mut Bound, agg_idx: usize) -> Result<Option<PExpr>> {
        match argument {
            Some(expr) if !matches!(expr, PExpr::Column { .. }) => {
                let field = self.binder.field(format!("xt$aggregate$input${agg_idx}"), None, expr.data_type())?;
                let mut projections = bound.relation.schema().fields().iter().map(|field| NamedExpr { field: field.clone(), expr: field.expression() }).collect::<Vec<_>>();
                projections.push(NamedExpr { field: field.clone(), expr });
                bound.relation = Arc::new(Arc::clone(&bound.relation).project(projections)?);
                Ok(Some(field.expression()))
            }
            argument => Ok(argument),
        }
    }

    fn bind_aggregate_argument(&mut self, function: &AggregateFunction, arguments: &[Expr], bound: &mut Bound, parameters: &Parameters) -> Result<Option<PExpr>> {
        if *function == AggregateFunction::CountStar {
            if !bind_step::count_star_args_valid(arguments.len()) { return Err(error(crate::errors::INVALID_EXPRESSION, "row-count takes no arguments")); }
            Ok(None)
        } else {
            if !bind_step::unary_aggregate_args_valid(arguments.len()) { return Err(error(crate::errors::INVALID_EXPRESSION, "Aggregate requires one argument")); }
            let [argument] = arguments else { return Err(error(crate::errors::INVALID_EXPRESSION, "Aggregate requires one argument")); };
            Ok(Some(self.expr(argument, bound, parameters)?))
        }
    }

    fn rewrite_aggregate_call(&mut self, function: &str, arguments: &[Expr], bound: &mut Bound, parameters: &Parameters, aggregates: &mut Vec<AggregateExpr>) -> Result<Expr> {
        let (function, distinct) = aggregate_function(function).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Unknown aggregate"))?;
        if any_argument(arguments, contains_aggregate) { return Err(error(crate::errors::INVALID_EXPRESSION, "Aggregate functions cannot be nested")); }
        let argument = self.bind_aggregate_argument(&function, arguments, bound, parameters)?;
        let argument = self.project_aggregate_argument(argument, bound, aggregates.len())?;
        let input_type = argument.as_ref().map(PExpr::data_type).unwrap_or(LogicalType::Nothing);
        let data_type = aggregate_type(&function, input_type, false)?;
        let name = format!("xt$aggregate${}", aggregates.len());
        let field = self.binder.field(&name, None, data_type)?;
        aggregates.push(AggregateExpr { field, function, argument, distinct, filter: None, order_by: Vec::new() });
        Ok(Expr::Variable(name))
    }

    fn rewrite_aggregates_collection(&mut self, expr: &Expr, bound: &mut Bound, parameters: &Parameters, aggregates: &mut Vec<AggregateExpr>) -> Result<Expr> {
        Ok(match expr {
            Expr::List(values) => Expr::List(values.iter().map(|expr| self.rewrite_aggregates(expr, bound, parameters, aggregates)).collect::<Result<_>>()?),
            Expr::Set(values) => Expr::Set(values.iter().map(|expr| self.rewrite_aggregates(expr, bound, parameters, aggregates)).collect::<Result<_>>()?),
            Expr::Map(values) => Expr::Map(values.iter().map(|(name, expr)| Ok((name.clone(), self.rewrite_aggregates(expr, bound, parameters, aggregates)?))).collect::<Result<_>>()?),
            expr => expr.clone(),
        })
    }

    fn rewrite_call(&mut self, function: &str, arguments: &[Expr], bound: &mut Bound, parameters: &Parameters, aggregates: &mut Vec<AggregateExpr>) -> Result<Expr> {
        if aggregate_function(function).is_some() {
            return self.rewrite_aggregate_call(function, arguments, bound, parameters, aggregates);
        }
        let arguments = arguments.iter().map(|expr| self.rewrite_aggregates(expr, bound, parameters, aggregates)).collect::<Result<_>>()?;
        Ok(Expr::Call { function: function.into(), arguments })
    }

    fn rewrite_aggregates(&mut self, expr: &Expr, bound: &mut Bound, parameters: &Parameters, aggregates: &mut Vec<AggregateExpr>) -> Result<Expr> {
        Ok(match expr {
            Expr::Call { function, arguments } => self.rewrite_call(function, arguments, bound, parameters, aggregates)?,
            Expr::Cast { expr, target } => Expr::Cast { expr: Box::new(self.rewrite_aggregates(expr, bound, parameters, aggregates)?), target: target.clone() },
            Expr::Get { object, field } => Expr::Get { object: Box::new(self.rewrite_aggregates(object, bound, parameters, aggregates)?), field: field.clone() },
            other => self.rewrite_aggregates_collection(other, bound, parameters, aggregates)?,
        })
    }
}

fn normal(name: &str) -> String { normalize_xtql_ident(name) }
fn binding_variable<'a>(expr: &'a Expr, parameters: &Parameters) -> Option<&'a str> {
    match expr {
        Expr::LogicVariable(name) => Some(name),
        Expr::Variable(name) if parameters.xtql(name).is_none() => Some(name),
        _ => None,
    }
}
fn pass_through(bound: &Bound) -> Vec<NamedExpr> { bound.variables.values().map(|field| NamedExpr { field: field.clone(), expr: field.expression() }).collect() }
fn timestamp_type() -> LogicalType { LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }) }
fn field_type(logical: &LogicalType, name: &str) -> LogicalType {
    rtdb_plan::field_type(logical, name)
}
fn list_element(logical: &LogicalType) -> LogicalType {
    let types: Vec<_> = logical.legs().iter().filter_map(|leg| match leg { LogicalType::List { element, .. } => Some(element.as_ref().clone()), _ => None }).collect();
    if types.is_empty() { LogicalType::Null } else { LogicalType::join_all(&types) }
}
fn and(mut predicates: Vec<PExpr>) -> Option<PExpr> {
    let first = predicates.pop()?;
    Some(predicates.into_iter().fold(first, |left, right| PExpr::binary(BinaryOp::And, left, right)))
}
fn selects_payload(expr: &PExpr) -> bool {
    matches!(expr, PExpr::Case { .. } | PExpr::SimpleCase { .. } | PExpr::Coalesce(_) | PExpr::Between { .. } | PExpr::In { .. }
        | PExpr::Binary { op: BinaryOp::And | BinaryOp::Or, .. })
}

fn truth(expr: PExpr, demand_payload: bool) -> Result<PExpr> {
    let ty = expr.data_type();
    if bind_step::truth_folds_to_true(
        demand_payload,
        selects_payload(&expr),
        ty == LogicalType::Nothing,
        ty.nullable(),
        ty.legs().contains(&LogicalType::Scalar(ScalarType::Bool)),
    ) {
        return Ok(PExpr::Literal(Value::Bool(true)));
    }
    PExpr::call(ScalarId::Boolean, vec![expr])
}

/// Whether one operand can be a REAL where the other can be an integer of at most 32 bits.
fn meets_short_integer(left: &PExpr, right: &PExpr) -> bool {
    let holds = |expr: &PExpr| {
        let legs = expr.data_type().legs();
        (legs.contains(&LogicalType::Scalar(ScalarType::F32)),
            legs.iter().any(|leg| matches!(leg, LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32))))
    };
    let ((left_real, left_short), (right_real, right_short)) = (holds(left), holds(right));
    bind_step::meets_short_integer_pair(left_real, left_short, right_real, right_short)
}

/// A REAL with an integer of at most 32 bits is planned as a REAL. The integer of a row can have grown past its plan, and
/// beside it the row gives a DOUBLE. It is rounded here, so that a list, a record and a comparison see the planned type too.
/// An operand can be a REAL in one row and an integer in another, so only a DOUBLE is rounded, where the plan has none.
fn as_planned_real(expr: PExpr, rounds: bool) -> Result<PExpr> {
    let legs = expr.data_type().legs();
    let holds = |scalar| legs.contains(&LogicalType::Scalar(scalar));
    if !bind_step::planned_real_needs_round(rounds, holds(ScalarType::F32), holds(ScalarType::F64)) { return Ok(expr); }
    PExpr::call(ScalarId::DoubleAsReal, vec![expr])
}

fn binary_op_of_name(name: &str) -> Option<BinaryOp> {
    [
        ("+", BinaryOp::Add),
        ("-", BinaryOp::Subtract),
        ("*", BinaryOp::Multiply),
        ("/", BinaryOp::Divide),
        ("=", BinaryOp::Eq),
        ("==", BinaryOp::Eq),
        ("<>", BinaryOp::NotEq),
        ("not=", BinaryOp::NotEq),
    ].into_iter().find(|(key, _)| *key == name).map(|(_, value)| value).or_else(|| cmp_or_logic_op_of_name(name))
}

fn cmp_or_logic_op_of_name(name: &str) -> Option<BinaryOp> {
    [
        ("<", BinaryOp::Lt),
        ("<=", BinaryOp::LtEq),
        (">", BinaryOp::Gt),
        (">=", BinaryOp::GtEq),
        ("and", BinaryOp::And),
        ("or", BinaryOp::Or),
    ].into_iter().find(|(key, _)| *key == name).map(|(_, value)| value)
}

fn empty_binary_call(name: &str) -> Result<PExpr> {
    match name {
        "+" => Ok(PExpr::Literal(Value::I64(0))),
        "*" => Ok(PExpr::Literal(Value::I64(1))),
        "and" | "=" | "==" => Ok(PExpr::Literal(Value::Bool(true))),
        "or" => Ok(PExpr::Literal(Value::Bool(false))),
        _ => Err(error(crate::errors::MALFORMED_CALL, "Function requires arguments")),
    }
}

fn unary_binary_call(name: &str, arg: &PExpr) -> Result<PExpr> {
    Ok(match name {
        "-" => PExpr::unary_operator(UnaryOp::Negate, arg.clone())?,
        "/" => PExpr::operator(BinaryOp::Divide, PExpr::Literal(Value::I64(1)), arg.clone())?,
        "=" | "==" | "<" | "<=" | ">" | ">=" => PExpr::Literal(Value::Bool(true)),
        _ => arg.clone(),
    })
}

fn logical_binary_call(op: BinaryOp, args: Vec<PExpr>) -> Result<PExpr> {
    let args: Vec<PExpr> = args.into_iter().map(|expr| {
        if expr.data_type().legs().iter().all(|leg| matches!(leg, LogicalType::Null | LogicalType::Scalar(ScalarType::Bool))) { Ok(expr) } else { truth(expr, true) }
    }).collect::<Result<_>>()?;
    let mut iter = args.into_iter();
    let first = iter.next().ok_or_else(missing_operand)?;
    Ok(iter.fold(first, |left, right| PExpr::binary(op, left, right)))
}

fn binary_scalar_call(name: &str, op: BinaryOp, args: Vec<PExpr>) -> Result<PExpr> {
    let shape = binary_shape(op, args.len());
    use bind_step::BinaryFold;
    match shape {
        BinaryFold::Empty => empty_binary_call(name),
        BinaryFold::Unary => unary_binary_call(name, args.first().ok_or_else(missing_operand)?),
        BinaryFold::Compare => compare_chain(op, &args),
        BinaryFold::Logical => logical_binary_call(op, args),
        BinaryFold::Arithmetic => arithmetic_fold(op, args),
    }
}

fn binary_shape(op: BinaryOp, count: usize) -> bind_step::BinaryFold {
    let comparison = [BinaryOp::Eq, BinaryOp::NotEq, BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq].contains(&op);
    let logical = [BinaryOp::And, BinaryOp::Or].contains(&op);
    bind_step::binary_fold(count, comparison, logical)
}

fn missing_operand() -> Anomaly { error(crate::errors::MALFORMED_CALL, "Function requires an operand") }

fn compare_chain(op: BinaryOp, args: &[PExpr]) -> Result<PExpr> {
    and(args.iter().zip(args.iter().skip(1)).map(|(left, right)| PExpr::binary(op, left.clone(), right.clone())).collect())
        .ok_or_else(|| error(crate::errors::MALFORMED_CALL, "Comparison requires operands"))
}

fn arithmetic_fold(op: BinaryOp, args: Vec<PExpr>) -> Result<PExpr> {
    let mut args = args.into_iter();
    let first = args.next().ok_or_else(missing_operand)?;
    args.try_fold(first, |left, right| { let rounds = meets_short_integer(&left, &right); as_planned_real(PExpr::operator(op, left, right)?, rounds) })
}

fn unary_op_of_name(name: &str) -> Option<UnaryOp> {
    match name {
        "not" => Some(UnaryOp::Not),
        "nil?" | "null?" => Some(UnaryOp::IsNull),
        "true?" | "is-true" | "is_true" => Some(UnaryOp::IsTrue),
        "false?" | "is-false" | "is_false" => Some(UnaryOp::IsFalse),
        _ => None,
    }
}

fn special_scalar_call(name: &str, args: Vec<PExpr>) -> Result<std::result::Result<PExpr, Vec<PExpr>>> {
    if name == "===" { return Ok(Ok(PExpr::call(ScalarId::StrictEq, args)?)); }
    if bind_step::between_call(name == "between", ["between-symmetric", "between_symmetric"].contains(&name)) {
        let [operand, low, high]: [PExpr; 3] = args.try_into().map_err(|_| error(crate::errors::MALFORMED_CALL, "BETWEEN requires three arguments"))?;
        return Ok(Ok(PExpr::between(operand, low, high, name != "between")));
    }
    if name == "coalesce" { return Ok(Ok(PExpr::Coalesce(args))); }
    conditional_call(name, args)
}

fn conditional_call(name: &str, args: Vec<PExpr>) -> Result<std::result::Result<PExpr, Vec<PExpr>>> {
    if name == "if" {
        let [condition, then, otherwise]: [PExpr; 3] = args.try_into().map_err(|_| error(crate::errors::MALFORMED_CALL, "if requires condition, consequent, and alternative"))?;
        return Ok(Ok(PExpr::Case { branches: vec![(truth(condition, false)?, then)], otherwise: Box::new(otherwise) }));
    }
    Ok(Err(args))
}

fn resolve_xtql_catalog_method(name: &str) -> Option<ScalarId> {
    use ScalarId as S;
    let Some(Resolved::Scalar(id)) = FunctionCatalog::shared_builtins().resolve(name) else { return None; };
    let predicate = matches!(id, S::BooleanPred | S::NumberPred | S::IntegerPred | S::FloatPred | S::StringPred
        | S::KeywordPred | S::UuidPred | S::ListPred | S::SetPred | S::MapPred);
    let excluded = ["substr", "char_length", "bit_length"].contains(&name);
    bind_step::catalog_allowed(predicate, excluded).then_some(id)
}

fn null_specialized_call(name: &str, args: Vec<PExpr>) -> Result<PExpr> {
    let Some(null) = args.iter().position(|arg| arg.data_type() == LogicalType::Null) else {
        return Err(error(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, format!("No matching XTQL method for {name}")));
    };
    let mut controls = args.into_iter().take(null + 1).filter(selects_payload).map(|arg| PExpr::Case {
        branches: vec![(PExpr::unary(UnaryOp::IsNull, arg), PExpr::Literal(Value::Null))],
        otherwise: Box::new(PExpr::Literal(Value::Null)),
    }).collect::<Vec<_>>();
    Ok(if controls.is_empty() { PExpr::Literal(Value::Null) } else { controls.push(PExpr::Literal(Value::Null)); PExpr::Coalesce(controls) })
}

fn named_scalar_call(name: &str, args: Vec<PExpr>) -> Result<PExpr> {
    use bind_step::NamedCall;
    match bind_step::named_call(name == "boolean", name == "get_field", name == "generate_series", args.len()) {
        NamedCall::Boolean => {
            let [operand]: [PExpr; 1] = args.try_into().map_err(|_| error(crate::errors::MALFORMED_CALL, "BOOLEAN requires one argument"))?;
            truth(operand, false)
        }
        NamedCall::Field => unnamed_field(args),
        NamedCall::Series => PExpr::call(rtdb_plan::ScalarId::GenerateSeries, args),
        NamedCall::Catalog => catalog_call(name, args),
    }
}

fn unnamed_field(args: Vec<PExpr>) -> Result<PExpr> {
    let [object]: [PExpr; 1] = args.try_into().map_err(|_| error(crate::errors::MALFORMED_CALL, "GET_FIELD requires one argument"))?;
    let data_type = field_type(&object.data_type(), "");
    Ok(PExpr::Field { expr: Box::new(object), name: String::new(), data_type })
}

fn catalog_call(name: &str, args: Vec<PExpr>) -> Result<PExpr> {
    if let Some(method) = resolve_xtql_catalog_method(name) {
        let rounds = matches!((method, args.as_slice()), (ScalarId::Mod, [left, right]) if meets_short_integer(left, right));
        return as_planned_real(PExpr::call(method, args)?, rounds);
    }
    null_specialized_call(name, args)
}

fn scalar_call(name: &str, args: Vec<PExpr>) -> Result<PExpr> {
    if let Some(op) = binary_op_of_name(name) { return binary_scalar_call(name, op, args); }
    if let Some(op) = unary_op_of_name(name) {
        let [arg]: [PExpr; 1] = args.try_into().map_err(|_| error(crate::errors::MALFORMED_CALL, "Unary predicate requires one argument"))?;
        return Ok(PExpr::unary(op, arg));
    }
    let args = match special_scalar_call(name, args)? { Ok(expr) => return Ok(expr), Err(args) => args };
    named_scalar_call(&normal(name), args)
}
fn required_expr_composite(expr: &Expr, parameters: &Parameters, result: &mut BTreeSet<String>) {
    match expr {
        Expr::Get { object, .. } | Expr::Cast { expr: object, .. } => required_expr(object, parameters, result),
        Expr::Map(values) => for (_, value) in values { required_expr(value, parameters, result); },
        Expr::Subquery { query, arguments, .. } => required_arguments(query, arguments.as_deref(), parameters, result),
        _ => {}
    }
}
fn required_values(values: &[Expr], parameters: &Parameters, result: &mut BTreeSet<String>) {
    for value in values { required_expr(value, parameters, result); }
}

fn required_expr(expr: &Expr, parameters: &Parameters, result: &mut BTreeSet<String>) {
    match expr {
        Expr::Variable(name) if parameters.xtql(name).is_none() => { result.insert(normal(name)); }
        Expr::LogicVariable(name) => { result.insert(normal(name)); }
        Expr::Call { arguments, .. } | Expr::List(arguments) | Expr::Set(arguments) => required_values(arguments, parameters, result),
        other => required_expr_composite(other, parameters, result),
    }
}
fn required_arguments(query: &Query, arguments: Option<&[Expr]>, parameters: &Parameters, result: &mut BTreeSet<String>) {
    if let Some(arguments) = arguments { required_values(arguments, parameters, result); }
    else if let Query::Function { parameters: names, .. } = query {
        for name in names { if parameters.xtql(name).is_none() { result.insert(normal(name)); } }
    }
}
fn required_clause(clause: &Clause, parameters: &Parameters) -> BTreeSet<String> {
    let mut result = BTreeSet::new();
    match clause {
        Clause::Where(predicates) => required_values(predicates, parameters, &mut result),
        Clause::With(bindings) => bindings.iter().for_each(|binding| required_expr(&binding.expression, parameters, &mut result)),
        Clause::Unnest(binding) => required_expr(&binding.expression, parameters, &mut result),
        Clause::Join { query, arguments, .. } => required_arguments(query, arguments.as_deref(), parameters, &mut result),
        Clause::Source(_) => {}
    }
    result
}
fn basic_aggregate_function(normalized: &str) -> Option<(AggregateFunction, bool)> {
    [
        ("row_count", (AggregateFunction::CountStar, false)),
        ("count", (AggregateFunction::Count, false)),
        ("count_all", (AggregateFunction::Count, false)),
        ("count_distinct", (AggregateFunction::Count, true)),
        ("sum", (AggregateFunction::Sum, false)),
        ("sum_all", (AggregateFunction::Sum, false)),
        ("sum_distinct", (AggregateFunction::Sum, true)),
        ("avg", (AggregateFunction::Average, false)),
        ("avg_all", (AggregateFunction::Average, false)),
        ("avg_distinct", (AggregateFunction::Average, true)),
    ].into_iter().find(|(key, _)| *key == normalized).map(|(_, value)| value)
}
fn order_aggregate_function(normalized: &str) -> Option<(AggregateFunction, bool)> {
    [
        ("min", (AggregateFunction::Min, false)),
        ("min_all", (AggregateFunction::Min, false)),
        ("min_distinct", (AggregateFunction::Min, true)),
        ("max", (AggregateFunction::Max, false)),
        ("max_all", (AggregateFunction::Max, false)),
        ("max_distinct", (AggregateFunction::Max, true)),
        ("array_agg", (AggregateFunction::ArrayAgg, false)),
        ("array_agg_distinct", (AggregateFunction::ArrayAgg, true)),
        ("vec_agg", (AggregateFunction::VecAgg, false)),
    ].into_iter().find(|(key, _)| *key == normalized).map(|(_, value)| value)
}
fn stats_aggregate_function(normalized: &str) -> Option<(AggregateFunction, bool)> {
    [
        ("every", (AggregateFunction::Every, false)),
        ("bool_and", (AggregateFunction::Every, false)),
        ("bool_or", (AggregateFunction::Any, false)),
        ("var_pop", (AggregateFunction::VariancePopulation, false)),
        ("var_samp", (AggregateFunction::VarianceSample, false)),
        ("stddev_pop", (AggregateFunction::StddevPopulation, false)),
        ("stddev_samp", (AggregateFunction::StddevSample, false)),
    ].into_iter().find(|(key, _)| *key == normalized).map(|(_, value)| value)
}
fn aggregate_function(name: &str) -> Option<(AggregateFunction, bool)> {
    let normalized = normalize_xtql_ident(name);
    basic_aggregate_function(&normalized)
        .or_else(|| order_aggregate_function(&normalized))
        .or_else(|| stats_aggregate_function(&normalized))
}

fn aggregate_type(function: &AggregateFunction, input: LogicalType, grouped: bool) -> Result<LogicalType> {
    rtdb_lang::aggregate::output_type_for(function.id(), &input, grouped, false)
}

fn contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Call { function, arguments } => aggregate_function(function).is_some() || any_argument(arguments, contains_aggregate),
        _ => child_matches(expr, contains_aggregate),
    }
}

fn contains_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery { .. } => true,
        Expr::Call { arguments, .. } => any_argument(arguments, contains_subquery),
        _ => child_matches(expr, contains_subquery),
    }
}

fn any_argument(values: &[Expr], visit: fn(&Expr) -> bool) -> bool {
    values.iter().any(visit)
}

fn child_matches(expr: &Expr, visit: fn(&Expr) -> bool) -> bool {
    match expr {
        Expr::Get { object, .. } | Expr::Cast { expr: object, .. } => visit(object),
        Expr::List(values) | Expr::Set(values) => any_argument(values, visit),
        Expr::Map(fields) => fields.iter().any(|(_, value)| visit(value)),
        Expr::Literal(_) | Expr::Variable(_) | Expr::LogicVariable(_) | Expr::Subquery { .. } | Expr::Call { .. } => false,
    }
}

#[cfg(test)]
mod owner_tests {
    use super::*;
    struct EmptyCatalog;
    impl Catalog for EmptyCatalog {
        fn default_database(&self) -> &str { "xtdb" }
        fn databases(&self) -> BTreeSet<String> { BTreeSet::new() }
        fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> { Ok(None) }
        fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
    }
    #[test]
    fn regexp_replace_binds_as_an_ordinary_call() {
        let memory = MemoryBudget::new(1 << 20);
        let source = r#"(-> (rel [{}] []) (return {:v (regexp-replace "abc" "a" "x")}))"#;
        let prepared = compile_in(source, &EmptyCatalog, &CompileOptions::default(), &memory).unwrap();
        let Statement::Query(relation) = prepared.statement else { panic!("expected query") };
        let RelationNode::Project { expressions, .. } = relation.node() else { panic!("expected project") };
        assert!(matches!(
            &expressions[0].expr,
            PExpr::Call { dispatch, args, .. } if dispatch.scalar_id() == rtdb_plan::ScalarId::RegexpReplace && args.len() == 3
        ));
    }
}
