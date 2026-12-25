use rtdb_value::ordered::StructFields;
use rtdb_lang::{FunctionCatalog, Resolved, ScalarId, Selected};
use crate::{Binding, Clause, Expr, From, Query, RelationInput, SubqueryKind, Tail, TemporalFilter, error};
use rtdb_plan::{AggregateExpr, AggregateFunction, ApplyKind, BinaryOp, Binder, Catalog, Expr as PExpr, Field, JoinKind, NamedExpr, PreparedStatement, QualifiedTable, Relation, RelationNode, Scan, Schema, SetOperator, SortExpr, Statement, TableBinding, TemporalFilter as PTemporal, UnaryOp};
use {rtdb_value::{error::{Anomaly, Result}, logical::{ListKind, LogicalType, ScalarType, TimeUnit}, value::Value}, rtdb_budget::{memory::MemoryBudget, tree_size::{TreeHeight, TreeSize}}};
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
    let mut compiler = Compiler { catalog, binder: &mut binder, next_parameter: &mut next_parameter, timezone: &options.default_timezone,
        relations: TreeHeight::new(), operators: TreeHeight::new(), size: TreeSize::new() };
    let mut parameters = Parameters::default();
    for (name, (index, data_type)) in &options.named_parameters {
        parameters.named.insert(normal(name), compiler.binder.parameter(*index, data_type.clone()));
    }
    let body = if let Query::Function { parameters: names, body } = &query {
        if options.parameter_indices.as_ref().is_some_and(|indices| indices.len() != names.len())
            || (!options.parameter_types.is_empty() && options.parameter_indices.is_none() && options.parameter_types.len() != names.len())
        { return Err(error(crate::errors::FN_ARITY_ERROR, "XTQL function argument count differs from its parameter vector")); }
        for (position, name) in names.iter().enumerate() {
            let index = match &options.parameter_indices {
                Some(indices) => *indices.get(position).ok_or_else(|| error(crate::errors::FN_ARITY_ERROR, "XTQL function argument count differs from its parameter vector"))?,
                None => position,
            };
            let data_type = options.parameter_types.get(index).cloned().unwrap_or(LogicalType::Null);
            parameters.lexical.insert(name.clone(), compiler.binder.parameter(index, data_type));
            *compiler.next_parameter = (*compiler.next_parameter).max(parameter_after(index)?);
        }
        body.as_ref()
    } else { &query };
    let plan = compiler.query(body, &parameters)?;
    Ok(PreparedStatement { statement: Statement::Query(plan.relation), parameter_types: compiler.binder.parameter_types().clone(), source: source.into(), notices: Vec::new(), settings: Default::default() })
}

/// Binds a parsed XTQL query against the catalog.
pub fn compile_query_in(query: &Query, catalog: &dyn Catalog, binder: &mut Binder, next_parameter: &mut usize, arguments: &[(usize, LogicalType)], timezone: &str, _memory: &Arc<MemoryBudget>) -> Result<Arc<Relation>> {
    let mut parameters = Parameters::default();
    let body = if let Query::Function { parameters: names, body } = query {
        if names.len() != arguments.len() { return Err(error(crate::errors::FN_ARITY_ERROR, format!("XTQL fn expects {} argument(s), got {}", names.len(), arguments.len()))); }
        for (name, (index, data_type)) in names.iter().zip(arguments) {
            *next_parameter = (*next_parameter).max(parameter_after(*index)?);
            parameters.lexical.insert(name.clone(), binder.parameter(*index, data_type.clone()));
        }
        body.as_ref()
    } else { query };
    let mut compiler = Compiler { catalog, binder, next_parameter, timezone, relations: TreeHeight::new(), operators: TreeHeight::new(), size: TreeSize::new() };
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
    /// The height of the relation being bound. A pipeline, a chain of clauses and the subqueries of one step nest to the left.
    relations: TreeHeight,
    /// The height of the expression being bound. `(+ a b c)` nests to the left.
    operators: TreeHeight,
    size: TreeSize,
}

/// The rows of `inputs` in their order, as a tree no taller than it must be. `None` where there is no input.
pub fn union_all(schema: &Schema, mut inputs: Vec<Arc<Relation>>) -> Result<Option<Arc<Relation>>> {
    while inputs.len() > 1 {
        let mut pairs = Vec::with_capacity(inputs.len().div_ceil(2));
        let mut rest = inputs.into_iter();
        while let Some(left) = rest.next() {
            pairs.push(match rest.next() {
                Some(right) => Arc::new(Relation::new(schema.clone(), RelationNode::Set { left, right, operator: SetOperator::Union, all: true })?),
                None => left,
            });
        }
        inputs = pairs;
    }
    Ok(inputs.pop())
}

/// One level more for each of `count`, or a refusal: a plan is dropped, compared and rewritten by functions that call
/// themselves once a level.
fn levels(height: &mut TreeHeight, count: usize) -> Result<()> {
    for _ in 0..count {
        if !height.grow() { return Err(error(rtdb_plan::errors::QUERY_TOO_LARGE, "The XTQL query chains too many steps, clauses or operands")); }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum ExpressionDemand { Value, Projection, NullOnly, Coalesce }

struct Bound { relation: Arc<Relation>, variables: BTreeMap<String, Field> }

impl Bound {
    fn unit() -> Self { Self { relation: Arc::new(Relation::unit()), variables: BTreeMap::new() } }
    fn from_relation(relation: Relation) -> Self {
        let variables = relation.schema().fields().iter().map(|field| (field.name.clone(), field.clone())).collect();
        Self { relation: Arc::new(relation), variables }
    }
}

/// The first parameter that `index` leaves free.
fn parameter_after(index: usize) -> Result<usize> {
    rtdb_value::counter::next_usize(index, || error(rtdb_plan::errors::QUERY_TOO_LARGE, "Parameter identifier space is exhausted"))
}

impl Compiler<'_, '_> {
    fn parameter_index(&mut self) -> Result<usize> {
        let index = *self.next_parameter;
        *self.next_parameter = parameter_after(index)?;
        Ok(index)
    }

    /// Counts one relation with its columns, before it is put over the one being bound.
    fn over(&mut self, columns: usize) -> Result<()> {
        levels(&mut self.relations, 1)?;
        self.columns(columns)
    }

    fn columns(&mut self, count: usize) -> Result<()> {
        if self.size.add(count) { return Ok(()); }
        Err(error(rtdb_plan::errors::QUERY_TOO_LARGE, "The relations of the XTQL query have too many columns together"))
    }

    /// The relation of `query`. It stands beside the relation being bound.
    fn query(&mut self, query: &Query, parameters: &Parameters) -> Result<Bound> {
        let enclosing = self.relations.open();
        let bound = stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || self.query_tree(query, parameters));
        self.relations.close(enclosing);
        bound
    }

    fn query_tree(&mut self, query: &Query, parameters: &Parameters) -> Result<Bound> {
        match query {
            Query::Function { parameters: names, body } => {
                if names.iter().any(|name| parameters.xtql(name).is_none()) { return Err(error(crate::errors::FN_ARITY_ERROR, "Query function has unbound parameters")); }
                self.query(body, parameters)
            }
            Query::Pipeline { head, tails } => {
                let mut bound = self.query(head, parameters)?;
                for tail in tails { bound = self.tail(bound, tail, parameters)?; }
                Ok(bound)
            }
            Query::From(from) => self.from(from, parameters),
            Query::Rel { input, bindings } => self.rel(input, bindings, parameters),
            Query::Unify(clauses) => self.unify(clauses, parameters),
            Query::UnionAll(queries) => {
                let mut plans = queries.iter().map(|query| self.query(query, parameters)).collect::<Result<Vec<_>>>()?;
                let names: BTreeSet<_> = plans.iter().flat_map(|plan| plan.variables.keys().cloned()).collect();
                for plan in &mut plans {
                    self.columns(names.len())?;
                    let expressions = names.iter().map(|name| {
                        let expr = plan.variables.get(name).map_or(PExpr::Literal(Value::Null), Field::expression);
                        Ok(NamedExpr { field: self.binder.field(name, None, expr.data_type())?, expr })
                    }).collect::<Result<Vec<_>>>()?;
                    *plan = Bound::from_relation(plan.relation.clone().project(expressions)?);
                }
                let mut plans = plans.into_iter();
                let mut result = plans.next().ok_or_else(|| error(crate::errors::MALFORMED_UNION, "Union requires an input"))?;
                for right in plans {
                    self.over(names.len())?;
                    let fields = result.relation.schema().fields().iter().zip(right.relation.schema().fields()).map(|(left, right)| {
                        self.binder.field(&left.name, None, left.data_type.join(&right.data_type))
                    }).collect::<Result<_>>()?;
                    result = Bound::from_relation(Relation::new(Schema::new(fields)?, RelationNode::Set {
                        left: result.relation, right: right.relation, operator: SetOperator::Union, all: true,
                    })?);
                }
                Ok(result)
            }
        }
    }

    fn from(&mut self, from: &From, parameters: &Parameters) -> Result<Bound> {
        let database = from.database.clone().unwrap_or_else(|| self.catalog.default_database().into());
        if !self.catalog.databases().contains(&database) { return Err(error(rtdb_plan::errors::UNKNOWN_DB, format!("Unknown database: {database}"))); }
        let name = QualifiedTable { database, table: from.table.clone() };
        let table = self.catalog.table(&name)?.unwrap_or(TableBinding::new(name, None, StructFields::new()));
        let star_names: BTreeSet<_> = table.columns.keys().cloned().collect();
        let mut names: BTreeSet<String> = from.bindings.iter().map(|binding| normal(&binding.name)).collect();
        if from.star { names.extend(table.columns.keys().cloned()); }
        for (period, from, to) in [("_valid_time", "_valid_from", "_valid_to"), ("_system_time", "_system_from", "_system_to")] {
            if names.remove(period) { names.insert(from.into()); names.insert(to.into()); }
        }
        self.columns(names.len())?;
        let valid_time = self.temporal(from.valid_time.as_ref(), parameters)?;
        let system_time = self.temporal(from.system_time.as_ref(), parameters)?;
        let columns = names.iter().map(|name| self.binder.field(name, None, table.shown_column_type(name, &system_time))).collect::<Result<Vec<_>>>()?;
        let scan = Scan { table, columns, valid_time, system_time, clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false, };
        let scan = Relation::shown_scan(scan, |name, ty| self.binder.field(name, None, ty))?;
        let mut bound = Bound::from_relation(scan);
        let mut period_projections = Vec::new();
        for (period, lower_name, upper_name) in [("_valid_time", "_valid_from", "_valid_to"), ("_system_time", "_system_from", "_system_to")] {
            if from.bindings.iter().any(|binding| normal(&binding.name) == period) {
                let lower = bound.variables.get(lower_name).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Temporal lower endpoint is missing"))?.expression();
                let upper = bound.variables.get(upper_name).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Temporal upper endpoint is missing"))?.expression();
                let data_type = LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(timestamp_type()) };
                period_projections.push(NamedExpr { field: self.binder.field(period, None, data_type.clone())?, expr: PExpr::call(rtdb_plan::ScalarId::Period, vec![lower, upper])? });
            }
        }
        if !period_projections.is_empty() {
            let mut expressions = pass_through(&bound);
            expressions.extend(period_projections);
            bound = Bound::from_relation(bound.relation.project(expressions)?);
        }
        self.outputs(bound, &from.bindings, from.star.then_some(&star_names), parameters)
    }

    fn temporal(&mut self, filter: Option<&TemporalFilter>, parameters: &Parameters) -> Result<PTemporal> {
        let mut endpoint = |expr: &Expr| {
            if contains_subquery(expr) {
                return Err(error(crate::errors::INVALID_EXPRESSION, "Temporal scan filters cannot contain relational subqueries; pass the bound as a query parameter"));
            }
            self.expr(expr, &mut Bound::unit(), parameters)
        };
        let filter = match filter {
            None => PTemporal::Default,
            Some(TemporalFilter::All) => PTemporal::All,
            Some(TemporalFilter::At(at)) => PTemporal::At(endpoint(at)?),
            Some(TemporalFilter::In { from, to }) => PTemporal::FromTo {
                from: from.as_ref().map(&mut endpoint).transpose()?.unwrap_or(PExpr::Literal(Value::Null)),
                to: to.as_ref().map(endpoint).transpose()?.unwrap_or(PExpr::Literal(Value::Null)),
            },
        };
        if filter.is_drawn() {
            return Err(error(crate::errors::INVALID_EXPRESSION, "A temporal scan filter must be one value for the query, so it cannot call a volatile function"));
        }
        Ok(filter)
    }

    fn outputs(&mut self, mut bound: Bound, bindings: &[Binding], star: Option<&BTreeSet<String>>, parameters: &Parameters) -> Result<Bound> {
        let sources = bound.variables.clone();
        let mut output: BTreeMap<String, NamedExpr> = BTreeMap::new();
        let mut order = Vec::new();
        if let Some(star) = star {
            for (name, source) in sources.iter().filter(|(name, _)| star.contains(*name)) {
                output.insert(name.clone(), NamedExpr { field: self.binder.field(name, None, source.data_type.clone())?, expr: source.expression() });
            }
        }
        let mut predicates = Vec::new();
        let mut expression_scope = BTreeMap::new();
        for binding in bindings {
            let source = sources.get(&normal(&binding.name)).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, format!("Missing source column {}", binding.name)))?;
            if let Some(variable) = binding_variable(&binding.expression, parameters) {
                let variable = normal(variable);
                if !order.contains(&variable) { order.push(variable.clone()); }
                if let Some(existing) = output.get(&variable) {
                    if existing.expr != source.expression() { predicates.push(PExpr::binary(BinaryOp::Eq, existing.expr.clone(), source.expression())); }
                }
                else { output.insert(variable.clone(), NamedExpr { field: self.binder.field(&variable, None, source.data_type.clone())?, expr: source.expression() }); }
                expression_scope.insert(variable, source.clone());
            }
        }
        if let Some(star) = star { expression_scope.extend(sources.iter().filter(|(name, _)| star.contains(*name)).map(|(name, field)| (name.clone(), field.clone()))); }
        bound.variables = expression_scope;
        for binding in bindings {
            if binding_variable(&binding.expression, parameters).is_some() { continue; }
            let source = sources.get(&normal(&binding.name)).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Missing binding source"))?.expression();
            let value = self.expr(&binding.expression, &mut bound, parameters)?;
            predicates.push(PExpr::binary(BinaryOp::Eq, source, value));
        }
        levels(&mut self.relations, predicates.len())?;
        self.over(output.len())?;
        for predicate in predicates { bound.relation = Arc::new(bound.relation.filter(predicate)?); }
        let mut projections: Vec<_> = order.iter().filter_map(|name| output.remove(name)).collect();
        projections.extend(output.into_values());
        Ok(Bound::from_relation(bound.relation.project(projections)?))
    }

    fn rel(&mut self, input: &RelationInput, bindings: &[Binding], parameters: &Parameters) -> Result<Bound> {
        let requested: BTreeSet<_> = bindings.iter().map(|binding| normal(&binding.name)).collect();
        let bound = match input {
            RelationInput::Documents(documents) => {
                let names: BTreeSet<_> = documents.iter().flat_map(|doc| doc.iter().map(|(name, _)| normal(name))).chain(requested).collect();
                let mut types: StructFields<LogicalType> = names.iter().map(|name| (name.clone(), LogicalType::Nothing)).collect();
                let mut rows = Vec::new();
                for document in documents {
                    let document: BTreeMap<_, _> = document.iter().map(|(name, value)| (normal(name), value)).collect();
                    let mut row = Bound::unit();
                    self.columns(names.len())?;
                    let enclosing = self.relations.open();
                    let values = names.iter().map(|name| match document.get(name) {
                        Some(expr) => self.expr(expr, &mut row, parameters),
                        None => Ok(PExpr::Literal(Value::Null)),
                    }).collect::<Result<Vec<_>>>();
                    self.relations.close(enclosing);
                    let values = values?;
                    for (name, expr) in names.iter().zip(&values) {
                        types.entry(name.clone()).and_modify(|data_type| *data_type = data_type.join(&expr.data_type()));
                    }
                    rows.push((row, values));
                }
                let fields = names.iter().map(|name| {
                    let data_type = match types.get(name) { Some(LogicalType::Nothing) | None => LogicalType::Null, Some(data_type) => data_type.clone() };
                    self.binder.field(name, None, data_type)
                }).collect::<Result<Vec<_>>>()?;
                let schema = Schema::new(fields.clone())?;
                let rows = rows.into_iter().map(|(row, expressions)| {
                    Ok(Arc::new(row.relation.project(fields.iter().cloned().zip(expressions).map(|(field, expr)| NamedExpr { field, expr }).collect())?))
                }).collect::<Result<Vec<_>>>()?;
                levels(&mut self.relations, 2 + rows.len().checked_ilog2().unwrap_or(0) as usize)?;
                if let Some(relation) = union_all(&schema, rows)? {
                    Bound { variables: fields.into_iter().map(|field| (field.name.clone(), field)).collect(), relation }
                } else { Bound::from_relation(Relation::empty(schema)) }
            }
            RelationInput::Parameter(name) => {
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
                Bound::from_relation(Arc::new(relation).project(expressions)?)
            }
        };
        self.outputs(bound, bindings, None, parameters)
    }

    fn tail(&mut self, mut bound: Bound, tail: &Tail, parameters: &Parameters) -> Result<Bound> {
        match tail {
            Tail::Where(predicates) => {
                for predicate in predicates {
                    levels(&mut self.relations, 1)?;
                    let predicate = self.expr(predicate, &mut bound, parameters)?;
                    bound.relation = Arc::new(bound.relation.filter(predicate)?);
                }
                self.visible(bound)
            }
            Tail::With(bindings) => self.projection(bound, bindings, true, false, parameters),
            Tail::Return(bindings) => self.projection(bound, bindings, false, false, parameters),
            Tail::Without(names) => {
                for name in names { bound.variables.remove(&normal(name)); }
                self.visible(bound)
            }
            Tail::Unnest(binding) => self.unnest(bound, binding, false, parameters),
            Tail::Aggregate(bindings) => self.aggregate(bound, bindings, parameters),
            Tail::OrderBy(order) => {
                let mut order_by = Vec::new();
                for order in order {
                    order_by.push(SortExpr { expr: self.expr(&order.expression, &mut bound, parameters)?, descending: order.descending, nulls_first: order.nulls_first.unwrap_or(order.descending) });
                }
                levels(&mut self.relations, 1)?;
                bound.relation = Arc::new(bound.relation.sort(order_by)?);
                self.visible(bound)
            }
            Tail::Limit(expr) | Tail::Offset(expr) => {
                levels(&mut self.relations, 1)?;
                let expression = self.expr(expr, &mut bound, parameters)?;
                if !matches!(&expression, PExpr::Literal(Value::I64(value)) if *value >= 0) && !matches!(&expression, PExpr::Parameter { .. }) {
                    return Err(if matches!(tail, Tail::Limit(_)) { error(crate::errors::INVALID_LIMIT, "Limit must be a non-negative integer literal or parameter") }
                        else { error(crate::errors::INVALID_OFFSET, "Offset must be a non-negative integer literal or parameter") });
                }
                bound.relation = Arc::new(if matches!(tail, Tail::Limit(_)) { bound.relation.limit(None, Some(expression))? } else { bound.relation.limit(Some(expression), None)? });
                Ok(bound)
            }
        }
    }

    fn visible(&mut self, bound: Bound) -> Result<Bound> {
        self.over(bound.variables.len())?;
        Ok(Bound::from_relation(bound.relation.clone().project(pass_through(&bound))?))
    }

    fn projection(&mut self, mut bound: Bound, bindings: &[Binding], keep: bool, unify: bool, parameters: &Parameters) -> Result<Bound> {
        let old = bound.variables.clone();
        // In the reference's projection order: passed-through variables, then each new binding as written.
        let mut projections: Vec<(String, NamedExpr)> = if keep { pass_through(&bound).into_iter().map(|projection| (projection.field.name.clone(), projection)).collect() } else { Vec::new() };
        let mut predicates = Vec::new();
        for binding in bindings {
            let name = normal(&binding.name);
            let expr = self.expr_with_demand(&binding.expression, &mut bound, parameters, ExpressionDemand::Projection)?;
            if unify {
                if let Some(existing) = old.get(&name) { predicates.push(PExpr::binary(BinaryOp::Eq, existing.expression(), expr)); continue; }
            }
            let field = self.binder.field(&name, None, expr.data_type())?;
            match projections.iter_mut().find(|(existing, _)| *existing == name) {
                Some((_, projection)) => *projection = NamedExpr { field, expr },
                None => projections.push((name, NamedExpr { field, expr })),
            }
        }
        levels(&mut self.relations, predicates.len())?;
        self.over(projections.len())?;
        for predicate in predicates { bound.relation = Arc::new(bound.relation.filter(predicate)?); }
        Ok(Bound::from_relation(bound.relation.project(projections.into_iter().map(|(_, projection)| projection).collect())?))
    }

    fn unnest(&mut self, mut bound: Bound, binding: &Binding, unify: bool, parameters: &Parameters) -> Result<Bound> {
        let expression = self.expr(&binding.expression, &mut bound, parameters)?;
        let name = normal(&binding.name);
        let element = self.binder.field(&name, None, list_element(&expression.data_type()))?;
        levels(&mut self.relations, 1)?;
        self.over(bound.relation.schema().len() + 1)?;
        let schema = bound.relation.schema().concat(&Schema::new(vec![element.clone()])?)?;
        bound.relation = Arc::new(Relation::new(schema, RelationNode::Unnest { input: bound.relation, expr: expression, element: element.clone(), ordinality: None, outer: false })?);
        if let Some(existing) = bound.variables.get(&name).filter(|_| unify) {
            bound.relation = Arc::new(bound.relation.filter(PExpr::binary(BinaryOp::Eq, existing.expression(), element.expression()))?);
        } else { bound.variables.insert(name, element); }
        self.visible(bound)
    }

    fn unify(&mut self, clauses: &[Clause], parameters: &Parameters) -> Result<Bound> {
        let mut bound = Bound::unit();
        let mut pending = Vec::new();
        for clause in clauses {
            match clause {
                Clause::Source(source) => {
                    if matches!(source, Query::From(From { star: true, .. })) { return Err(error(crate::errors::INVALID_FROM, "* is not a valid in from when inside a unify context")); }
                    let source = self.query(source, parameters)?;
                    bound = self.join(bound, source, false, None)?;
                }
                Clause::With(bindings) => pending.extend(bindings.iter().map(|binding| Clause::With(vec![binding.clone()]))),
                Clause::Where(predicates) => pending.extend(predicates.iter().map(|predicate| Clause::Where(vec![predicate.clone()]))),
                clause => pending.push(clause.clone()),
            }
        }
        // Each clause is a level of its own, and the search for the next one looks through those that are left.
        if pending.len() > rtdb_budget::tree_size::MOST_LEVELS { levels(&mut self.relations, pending.len())?; }
        pending.sort_by_key(|clause| match clause { Clause::Where(_) => 0, Clause::With(_) => 1, Clause::Join { .. } => 2, Clause::Unnest(_) => 3, Clause::Source(_) => 4 });
        while !pending.is_empty() {
            let Some(index) = pending.iter().position(|clause| required_clause(clause, parameters).iter().all(|name| bound.variables.contains_key(name))) else {
                return Err(error(crate::errors::NO_AVAILABLE_CLAUSES, "No available clauses: unresolved or cyclic variable dependencies"));
            };
            match pending.remove(index) {
                Clause::Where(predicates) => bound = self.tail(bound, &Tail::Where(predicates), parameters)?,
                Clause::With(bindings) => bound = self.projection(bound, &bindings, true, true, parameters)?,
                Clause::Unnest(binding) => bound = self.unnest(bound, &binding, true, parameters)?,
                Clause::Join { left, query, arguments, bindings } => {
                    let (dependent, arguments) = self.subquery(&query, arguments.as_deref(), &mut bound, parameters)?;
                    let dependent = self.outputs(dependent, &bindings, None, parameters)?;
                    bound = self.join(bound, dependent, left, Some(arguments))?;
                }
                Clause::Source(_) => return Err(error(crate::errors::INVALID_EXPRESSION, "Source clause escaped source planning")),
            }
        }
        Ok(bound)
    }

    fn join(&mut self, left: Bound, mut right: Bound, outer: bool, apply: Option<Vec<(usize, PExpr)>>) -> Result<Bound> {
        // A join with arguments is the reference's left-outer apply, whose dependent-side variable replaces the outer one it unifies with;
        // without arguments it is a left-outer join, which keeps the outer one.
        let dependent_wins = outer && apply.as_ref().is_some_and(|arguments| !arguments.is_empty());
        let shared: Vec<_> = left.variables.iter().filter_map(|(name, left)| right.variables.get(name).map(|right| (left.clone(), right.clone()))).collect();
        self.over(left.relation.schema().len() + right.relation.schema().len())?;
        let relation = if let Some(mut arguments) = apply {
            levels(&mut self.relations, shared.len())?;
            for (left, right_field) in &shared {
                let index = self.parameter_index()?;
                arguments.push((index, left.expression()));
                let parameter = PExpr::Parameter { index, data_type: left.data_type.clone() };
                right.relation = Arc::new(right.relation.filter(PExpr::binary(BinaryOp::Eq, right_field.expression(), parameter))?);
            }
            let schema = left.relation.schema().concat(&if outer { right.relation.schema().nullable()? } else { right.relation.schema().clone() })?;
            Relation::new(schema, RelationNode::Apply { input: left.relation, dependent: right.relation, arguments, kind: if outer { ApplyKind::Left } else { ApplyKind::Inner }, output: None })?
        } else {
            let condition = and(shared.iter().map(|(left, right)| PExpr::binary(BinaryOp::Eq, left.expression(), right.expression())).collect());
            Relation::join(left.relation, right.relation, if outer { JoinKind::Left } else { JoinKind::Inner }, condition)?
        };
        let mut variables = left.variables;
        for (name, mut field) in right.variables {
            if outer { field.data_type = field.data_type.maybe(); }
            if dependent_wins { variables.insert(name, field); } else { variables.entry(name).or_insert(field); }
        }
        self.visible(Bound { relation: Arc::new(relation), variables })
    }

    fn subquery(&mut self, query: &Query, args: Option<&[Expr]>, outer: &mut Bound, parameters: &Parameters) -> Result<(Bound, Vec<(usize, PExpr)>)> {
        let mut local = parameters.clone();
        let mut arguments = Vec::new();
        let body = if let Query::Function { parameters: names, body } = query {
            if args.is_some_and(|args| args.len() != names.len()) { return Err(error(crate::errors::SUBQUERY_ARITY_ERROR, "Subquery arity error")); }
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
            body.as_ref()
        } else {
            if args.is_some_and(|args| !args.is_empty()) { return Err(error(crate::errors::SUBQUERY_ARITY_ERROR, "A query without a function takes no arguments")); }
            query
        };
        Ok((self.query(body, &local)?, arguments))
    }

    fn expr(&mut self, expr: &Expr, bound: &mut Bound, parameters: &Parameters) -> Result<PExpr> {
        self.expr_with_demand(expr, bound, parameters, ExpressionDemand::Value)
    }

    /// The expression of `expr`. It stands beside the operands that were bound before it.
    fn expr_with_demand(&mut self, expr: &Expr, bound: &mut Bound, parameters: &Parameters, demand: ExpressionDemand) -> Result<PExpr> {
        let enclosing = self.operators.open();
        let made = levels(&mut self.operators, 1)
            .and_then(|()| stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || self.expr_tree(expr, bound, parameters, demand)));
        self.operators.close(enclosing);
        made
    }

    fn expr_tree(&mut self, expr: &Expr, bound: &mut Bound, parameters: &Parameters, demand: ExpressionDemand) -> Result<PExpr> {
        Ok(match expr {
            Expr::Literal(value) => PExpr::Literal(value.clone()),
            Expr::Cast { expr, target } => {
                let expr = self.expr_with_demand(expr, bound, parameters, ExpressionDemand::NullOnly)?;
                target.validate_source(&expr.data_type())?;
                PExpr::written_cast(expr, target.bind_timezone(self.timezone))?
            }
            Expr::Variable(name) => {
                parameters.xtql(name).cloned()
                    .or_else(|| bound.variables.get(&normal(name)).map(Field::expression))
                    .ok_or_else(|| out_of_scope(name))?
            }
            Expr::LogicVariable(name) => bound.variables.get(&normal(name)).map(Field::expression)
                .ok_or_else(|| out_of_scope(name))?,
            Expr::Get { object, field } => {
                let object = self.expr(object, bound, parameters)?;
                let name = field.clone();
                let data_type = field_type(&object.data_type(), &name);
                PExpr::Field { expr: Box::new(object), name, data_type }
            }
            Expr::List(values) => PExpr::List(values.iter().map(|value| self.expr(value, bound, parameters)).collect::<Result<_>>()?),
            Expr::Set(values) => {
                let args = values.iter().map(|value| self.expr(value, bound, parameters)).collect::<Result<Vec<_>>>()?;
                PExpr::call(rtdb_plan::ScalarId::Set, args)?
            }
            Expr::Map(values) => PExpr::Struct(values.iter().map(|(name, value)| Ok((normal(name), self.expr(value, bound, parameters)?))).collect::<Result<_>>()?),
            Expr::Call { function, arguments } => {
                if ["percentile-cont", "percentile_cont", "percentile-disc", "percentile_disc"]
                        .iter().any(|name| function.eq_ignore_ascii_case(name))
                {
                    return Err(error(crate::errors::INVALID_EXPRESSION, "Ordered-set percentiles require SQL PERCENTILE_CONT or PERCENTILE_DISC with WITHIN GROUP"));
                }
                if aggregate_function(function).is_some() { return Err(error(crate::errors::INVALID_EXPRESSION, "Aggregate functions require an aggregate clause")); }
                self.scalar_expression(function, arguments, bound, parameters, demand)?
            }
            Expr::Subquery { kind, query, arguments } => {
                let (dependent, arguments) = self.subquery(query, arguments.as_deref(), bound, parameters)?;
                let document = LogicalType::Struct(dependent.variables.iter().map(|(name, field)| (name.clone(), field.data_type.clone())).collect());
                let (kind, data_type) = match kind {
                    SubqueryKind::Scalar => {
                        let [column] = dependent.relation.schema().fields() else { return Err(error(crate::errors::INVALID_SCALAR_SUBQUERY, "Scalar subquery must only return a single column")); };
                        (ApplyKind::Scalar, column.data_type.clone().maybe())
                    }
                    SubqueryKind::Exists => (ApplyKind::Exists, LogicalType::Scalar(ScalarType::Bool)),
                    SubqueryKind::Pull => (ApplyKind::Pull, document.maybe()),
                    SubqueryKind::PullMany => (ApplyKind::PullMany, LogicalType::list(document).maybe()),
                };
                let output = self.binder.field("xt$subquery", None, data_type)?;
                self.over(bound.relation.schema().len() + 1)?;
                let schema = bound.relation.schema().concat(&Schema::new(vec![output.clone()])?)?;
                bound.relation = Arc::new(Relation::new(schema, RelationNode::Apply { input: bound.relation.clone(), dependent: dependent.relation, arguments, kind, output: Some(output.clone()) })?);
                output.expression()
            }
        })
    }

    fn scalar_expression(&mut self, function: &str, arguments: &[Expr], bound: &mut Bound, parameters: &Parameters, demand: ExpressionDemand) -> Result<PExpr> {
        use ExpressionDemand as D;
        let name = normal(function);
        let catalog = FunctionCatalog::shared_builtins();
        let id = match catalog.resolve(&name) {
            Some(Resolved::Scalar(id)) => Some(id),
            _ => None,
        };
        let mut args = Vec::with_capacity(arguments.len());
        let mut reachable = true;
        for (index, argument) in arguments.iter().enumerate() {
            let argument_demand = if !reachable || matches!(id, Some(ScalarId::Mod | ScalarId::ColDescription | ScalarId::PgIndexamHasProperty | ScalarId::Patch)) {
                D::NullOnly
            } else if name == "coalesce" {
                match demand { D::Projection | D::Coalesce => D::Coalesce, demand => demand }
            } else if index == 0 && id == Some(ScalarId::Nullif) && matches!(demand, D::Projection | D::Coalesce) {
                D::Projection
            } else if index == 0 && matches!(name.as_str(), "between" | "between_symmetric") {
                demand
            } else {
                D::Value
            };
            let value = self.expr_with_demand(argument, bound, parameters, argument_demand)?;
            if name == "coalesce" && matches!(&value, PExpr::Literal(value) if !matches!(value, Value::Null | Value::Undefined)) {
                reachable = false;
            }
            args.push(value);
        }
        if id == Some(ScalarId::Sleep) {
            let types = args.iter().map(PExpr::data_type).collect::<Vec<_>>();
            let Selected::Effect { dispatch, result_type } = catalog.select_scalar(ScalarId::Sleep, &types)? else {
                return Err(error(crate::errors::INVALID_EXPRESSION, "SLEEP is an effect callable"));
            };
            match demand {
                D::Projection => {
                    let output = self.binder.field("xt$sleep", None, result_type)?;
                    self.over(bound.relation.schema().len() + 1)?;
                    bound.relation = Arc::new(Arc::clone(&bound.relation).effect(dispatch, args, output.clone())?);
                    return Ok(output.expression());
                }
                D::NullOnly | D::Coalesce if result_type == LogicalType::Null => return Ok(PExpr::Literal(Value::Null)),
                _ => {}
            }
        }
        if matches!(function, "+" | "-" | "*" | "/") { levels(&mut self.operators, args.len())?; }
        rtdb_plan::bind_clock_timezone(scalar_call(function, args)?, Some(self.timezone))
    }

    fn aggregate(&mut self, mut bound: Bound, bindings: &[Binding], parameters: &Parameters) -> Result<Bound> {
        let mut groups = BTreeMap::new();
        for binding in bindings {
            if let Some(name) = binding_variable(&binding.expression, parameters) {
                let field = bound.variables.get(&normal(name)).cloned().ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Not all variables in expression are in scope"))?;
                groups.insert(normal(name), NamedExpr { expr: field.expression(), field });
            }
        }
        let mut aggregates = Vec::new();
        let mut outputs = Vec::new();
        for binding in bindings {
            let expression = self.rewrite_aggregates(&binding.expression, &mut bound, parameters, &mut aggregates)?;
            let mut required = BTreeSet::new();
            required_expr(&expression, parameters, &mut required);
            let ungrouped = || required.iter().filter(|name| !name.starts_with("xt$aggregate$") && !groups.contains_key(*name));
            if ungrouped().any(|name| !bound.variables.contains_key(name)) {
                return Err(error(crate::errors::INVALID_EXPRESSION, "Not all variables in expression are in scope"));
            }
            if ungrouped().next().is_some() {
                return Err(error(crate::errors::INVALID_EXPRESSION, "Variables outside of aggregate expressions must be grouping columns"));
            }
            outputs.push(Binding { name: binding.name.clone(), expression });
        }
        if !groups.is_empty() {
            for aggregate in &mut aggregates {
                if aggregate.function == AggregateFunction::ArrayAgg {
                    let input_type = aggregate.argument.as_ref().map(PExpr::data_type).unwrap_or(LogicalType::Null);
                    aggregate.field.data_type = aggregate_type(&aggregate.function, input_type, true)?;
                }
            }
        }
        let mut variables: BTreeMap<_, _> = groups.iter().map(|(name, group)| (name.clone(), group.field.clone())).collect();
        variables.extend(aggregates.iter().map(|aggregate: &AggregateExpr| (aggregate.field.name.clone(), aggregate.field.clone())));
        let fields = groups.values().map(|group| group.field.clone()).chain(aggregates.iter().map(|aggregate| aggregate.field.clone())).collect();
        self.over(groups.len() + aggregates.len())?;
        let relation = Relation::new(Schema::new(fields)?, RelationNode::Aggregate { input: bound.relation, groups: groups.into_values().collect(), aggregates })?;
        self.projection(Bound { relation: Arc::new(relation), variables }, &outputs, false, false, parameters)
    }

    fn rewrite_aggregates(&mut self, expr: &Expr, bound: &mut Bound, parameters: &Parameters, aggregates: &mut Vec<AggregateExpr>) -> Result<Expr> {
        Ok(match expr {
            Expr::Call { function, arguments } if aggregate_function(function).is_some() => {
                let (function, distinct) = aggregate_function(function).ok_or_else(|| error(crate::errors::INVALID_EXPRESSION, "Unknown aggregate"))?;
                if arguments.iter().any(contains_aggregate) { return Err(error(crate::errors::INVALID_EXPRESSION, "Aggregate functions cannot be nested")); }
                let argument = if function == AggregateFunction::CountStar {
                    if !arguments.is_empty() { return Err(error(crate::errors::INVALID_EXPRESSION, "row-count takes no arguments")); }
                    None
                } else {
                    let [argument] = arguments.as_slice() else { return Err(error(crate::errors::INVALID_EXPRESSION, "Aggregate requires one argument")); };
                    Some(self.expr(argument, bound, parameters)?)
                };
                let argument = match argument {
                    Some(expr) if !matches!(expr, PExpr::Column { .. }) => {
                        let field = self.binder.field(format!("xt$aggregate$input${}", aggregates.len()), None, expr.data_type())?;
                        let mut projections = bound.relation.schema().fields().iter().map(|field| NamedExpr { field: field.clone(), expr: field.expression() }).collect::<Vec<_>>();
                        projections.push(NamedExpr { field: field.clone(), expr });
                        self.over(projections.len())?;
                        bound.relation = Arc::new(Arc::clone(&bound.relation).project(projections)?);
                        Some(field.expression())
                    }
                    argument => argument,
                };
                let input_type = argument.as_ref().map(PExpr::data_type).unwrap_or(LogicalType::Nothing);
                let data_type = aggregate_type(&function, input_type, false)?;
                let name = format!("xt$aggregate${}", aggregates.len());
                let field = self.binder.field(&name, None, data_type)?;
                aggregates.push(AggregateExpr { field, function, argument, distinct, filter: None, order_by: Vec::new() });
                Expr::Variable(name)
            }
            Expr::Call { function, arguments } => Expr::Call { function: function.clone(), arguments: arguments.iter().map(|expr| self.rewrite_aggregates(expr, bound, parameters, aggregates)).collect::<Result<_>>()? },
            Expr::Cast { expr, target } => Expr::Cast { expr: Box::new(self.rewrite_aggregates(expr, bound, parameters, aggregates)?), target: target.clone() },
            Expr::Get { object, field } => Expr::Get { object: Box::new(self.rewrite_aggregates(object, bound, parameters, aggregates)?), field: field.clone() },
            Expr::List(values) => Expr::List(values.iter().map(|expr| self.rewrite_aggregates(expr, bound, parameters, aggregates)).collect::<Result<_>>()?),
            Expr::Set(values) => Expr::Set(values.iter().map(|expr| self.rewrite_aggregates(expr, bound, parameters, aggregates)).collect::<Result<_>>()?),
            Expr::Map(values) => Expr::Map(values.iter().map(|(name, expr)| Ok((name.clone(), self.rewrite_aggregates(expr, bound, parameters, aggregates)?))).collect::<Result<_>>()?),
            expr => expr.clone(),
        })
    }
}

/// XTQL lexical identifier normalization: kebab-to-snake and `xt/` system prefix (Pass I M5, §3.5).
pub(crate) fn normalize_xtql_ident(name: &str) -> String {
    let text = name.replace('-', "_");
    let text = text.strip_prefix("xt/").map_or_else(|| text.clone(), |rest| format!("_{rest}"));
    text.replace(['.', '/', '$'], "$").to_lowercase()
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
    // The last one is asked first.
    let last = predicates.pop()?;
    predicates.insert(0, last);
    joined(BinaryOp::And, predicates)
}

/// The operands joined by `op`, an AND or an OR, in their order, as a tree no taller than it must be.
fn joined(op: BinaryOp, operands: Vec<PExpr>) -> Option<PExpr> {
    fn build(op: BinaryOp, operands: &mut std::vec::IntoIter<PExpr>, count: usize) -> Option<PExpr> {
        if count <= 1 { return operands.next(); }
        let left = build(op, operands, count.div_ceil(2))?;
        Some(PExpr::binary(op, left, build(op, operands, count / 2)?))
    }
    let count = operands.len();
    build(op, &mut operands.into_iter(), count)
}
fn selects_payload(expr: &PExpr) -> bool {
    matches!(expr, PExpr::Case { .. } | PExpr::SimpleCase { .. } | PExpr::Coalesce(_) | PExpr::Between { .. } | PExpr::In { .. }
        | PExpr::Binary { op: BinaryOp::And | BinaryOp::Or, .. })
}

fn truth(expr: PExpr, demand_payload: bool) -> Result<PExpr> {
    let ty = expr.data_type();
    if !demand_payload && !selects_payload(&expr) && ty != LogicalType::Nothing && !ty.nullable()
        && !ty.legs().contains(&LogicalType::Scalar(ScalarType::Bool))
    {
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
    left_real && right_short || left_short && right_real
}

/// A REAL with an integer of at most 32 bits is planned as a REAL. The integer of a row can have grown past its plan, and
/// beside it the row gives a DOUBLE. It is rounded here, so that a list, a record and a comparison see the planned type too.
/// An operand can be a REAL in one row and an integer in another, so only a DOUBLE is rounded, where the plan has none.
fn as_planned_real(expr: PExpr, rounds: bool) -> Result<PExpr> {
    let legs = expr.data_type().legs();
    let holds = |scalar| legs.contains(&LogicalType::Scalar(scalar));
    if !rounds || !holds(ScalarType::F32) || holds(ScalarType::F64) { return Ok(expr); }
    PExpr::call(ScalarId::DoubleAsReal, vec![expr])
}

fn scalar_call(name: &str, mut args: Vec<PExpr>) -> Result<PExpr> {
    let binary = match name { "+" => Some(BinaryOp::Add), "-" => Some(BinaryOp::Subtract), "*" => Some(BinaryOp::Multiply), "/" => Some(BinaryOp::Divide),
        "=" | "==" => Some(BinaryOp::Eq), "<>" | "not=" => Some(BinaryOp::NotEq), "<" => Some(BinaryOp::Lt), "<=" => Some(BinaryOp::LtEq), ">" => Some(BinaryOp::Gt), ">=" => Some(BinaryOp::GtEq), "and" => Some(BinaryOp::And), "or" => Some(BinaryOp::Or), _ => None };
    if let Some(op) = binary {
        if args.is_empty() {
            return match name { "+" => Ok(PExpr::Literal(Value::I64(0))), "*" => Ok(PExpr::Literal(Value::I64(1))), "and" | "=" | "==" => Ok(PExpr::Literal(Value::Bool(true))), "or" => Ok(PExpr::Literal(Value::Bool(false))), _ => Err(error(crate::errors::MALFORMED_CALL, "Function requires arguments")) };
        }
        if let [arg] = args.as_slice() {
            return Ok(match name { "-" => PExpr::unary_operator(UnaryOp::Negate, arg.clone())?, "/" => PExpr::operator(BinaryOp::Divide, PExpr::Literal(Value::I64(1)), arg.clone())?, "=" | "==" | "<" | "<=" | ">" | ">=" => PExpr::Literal(Value::Bool(true)), _ => arg.clone() });
        }
        if matches!(op, BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq) {
            return and(args.iter().zip(args.iter().skip(1)).map(|(left, right)| PExpr::binary(op, left.clone(), right.clone())).collect()).ok_or_else(|| error(crate::errors::MALFORMED_CALL, "Comparison requires operands"));
        }
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            args = args.into_iter().map(|expr| {
                if expr.data_type().legs().iter().all(|leg| matches!(leg, LogicalType::Null | LogicalType::Scalar(ScalarType::Bool))) {
                    Ok(expr)
                } else {
                    truth(expr, true)
                }
            }).collect::<Result<_>>()?;
        }
        let no_operand = || error(crate::errors::MALFORMED_CALL, "Function requires an operand");
        if matches!(op, BinaryOp::And | BinaryOp::Or) { return joined(op, args).ok_or_else(no_operand); }
        let mut args = args.into_iter();
        let first = args.next().ok_or_else(no_operand)?;
        return args.try_fold(first, |left, right| {
            let rounds = meets_short_integer(&left, &right);
            as_planned_real(PExpr::operator(op, left, right)?, rounds)
        });
    }
    let unary = match name {
        "not" => Some(UnaryOp::Not),
        "nil?" | "null?" => Some(UnaryOp::IsNull),
        "true?" | "is-true" | "is_true" => Some(UnaryOp::IsTrue),
        "false?" | "is-false" | "is_false" => Some(UnaryOp::IsFalse),
        _ => None,
    };
    if let Some(op) = unary {
        let [arg]: [PExpr; 1] = args.try_into()
            .map_err(|_| error(crate::errors::MALFORMED_CALL, "Unary predicate requires one argument"))?;
        return Ok(PExpr::unary(op, arg));
    }
    if name == "===" {
        return PExpr::call(ScalarId::StrictEq, args);
    }
    if matches!(name,"between" | "between-symmetric" | "between_symmetric") {
        let [operand,low,high]: [PExpr;3] = args.try_into().map_err(|_|error(crate::errors::MALFORMED_CALL,"BETWEEN requires three arguments"))?;
        return Ok(PExpr::between(operand,low,high,name != "between"));
    }
    if name == "coalesce" { return Ok(PExpr::Coalesce(args)); }
    if name == "if" {
        let [condition, then, otherwise]: [PExpr; 3] = args.try_into()
            .map_err(|_| error(crate::errors::MALFORMED_CALL, "if requires condition, consequent, and alternative"))?;
        return Ok(PExpr::Case { branches: vec![(truth(condition, false)?, then)], otherwise: Box::new(otherwise) });
    }
    let name = normal(name);
    if name == "boolean" && args.len() == 1 {
        let [operand]: [PExpr; 1] = args.try_into().map_err(|_| error(crate::errors::MALFORMED_CALL, "BOOLEAN requires one argument"))?;
        return truth(operand, false);
    }
    if name == "get_field" {
        let [object]: [PExpr; 1] = args.try_into()
            .map_err(|_| error(crate::errors::MALFORMED_CALL, "GET_FIELD requires one argument"))?;
        let data_type = field_type(&object.data_type(), "");
        return Ok(PExpr::Field { expr: Box::new(object), name: String::new(), data_type });
    }
    if name == "generate_series" {
        return PExpr::call(rtdb_plan::ScalarId::GenerateSeries, args);
    }
    use ScalarId as S;
    let method = match FunctionCatalog::shared_builtins().resolve(&name) {
        Some(Resolved::Scalar(S::BooleanPred | S::NumberPred | S::IntegerPred | S::FloatPred | S::StringPred
            | S::KeywordPred | S::UuidPred | S::ListPred | S::SetPred | S::MapPred)) | None => None,
        Some(Resolved::Scalar(_)) if matches!(name.as_str(), "substr" | "char_length" | "bit_length") => None,
        Some(Resolved::Scalar(id)) => Some(id),
        _ => None,
    };
    if let Some(method) = method {
        let rounds = matches!((method, args.as_slice()), (S::Mod, [left, right]) if meets_short_integer(left, right));
        return as_planned_real(PExpr::call(method, args)?, rounds);
    }
    let Some(null) = args.iter().position(|arg| arg.data_type() == LogicalType::Null) else {
        return Err(error(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, format!("No matching XTQL method for {name}")));
    };
    // A strict null specialization reads preceding selection controls when it discards their payloads.
    let mut controls = args.into_iter().take(null + 1).filter(selects_payload).map(|arg| PExpr::Case {
        branches: vec![(PExpr::unary(UnaryOp::IsNull, arg), PExpr::Literal(Value::Null))],
        otherwise: Box::new(PExpr::Literal(Value::Null)),
    }).collect::<Vec<_>>();
    Ok(if controls.is_empty() { PExpr::Literal(Value::Null) } else {
        controls.push(PExpr::Literal(Value::Null));
        PExpr::Coalesce(controls)
    })
}
fn required_expr(expr: &Expr, parameters: &Parameters, result: &mut BTreeSet<String>) {
    match expr {
        Expr::Variable(name) if parameters.xtql(name).is_none() => { result.insert(normal(name)); }
        Expr::LogicVariable(name) => { result.insert(normal(name)); }
        Expr::Call { arguments, .. } | Expr::List(arguments) | Expr::Set(arguments) => for argument in arguments { required_expr(argument, parameters, result); },
        Expr::Get { object, .. } => required_expr(object, parameters, result),
        Expr::Cast { expr, .. } => required_expr(expr, parameters, result),
        Expr::Map(values) => for (_, value) in values { required_expr(value, parameters, result); },
        Expr::Subquery { query, arguments, .. } => required_arguments(query, arguments.as_deref(), parameters, result),
        _ => {}
    }
}
fn required_arguments(query: &Query, arguments: Option<&[Expr]>, parameters: &Parameters, result: &mut BTreeSet<String>) {
    if let Some(arguments) = arguments { for argument in arguments { required_expr(argument, parameters, result); } }
    else if let Query::Function { parameters: names, .. } = query {
        for name in names { if parameters.xtql(name).is_none() { result.insert(normal(name)); } }
    }
}
fn required_clause(clause: &Clause, parameters: &Parameters) -> BTreeSet<String> {
    let mut result = BTreeSet::new();
    match clause {
        Clause::Where(predicates) => for predicate in predicates { required_expr(predicate, parameters, &mut result); },
        Clause::With(bindings) => for binding in bindings { required_expr(&binding.expression, parameters, &mut result); },
        Clause::Unnest(binding) => required_expr(&binding.expression, parameters, &mut result),
        Clause::Join { query, arguments, .. } => required_arguments(query, arguments.as_deref(), parameters, &mut result),
        Clause::Source(_) => {}
    }
    result
}
fn aggregate_function(name: &str) -> Option<(AggregateFunction, bool)> {
    let normalized = normalize_xtql_ident(name);
    Some(match normalized.as_str() {
        "row_count" => (AggregateFunction::CountStar, false),
        "count" | "count_all" => (AggregateFunction::Count, false),
        "count_distinct" => (AggregateFunction::Count, true),
        "sum" | "sum_all" => (AggregateFunction::Sum, false),
        "sum_distinct" => (AggregateFunction::Sum, true),
        "avg" | "avg_all" => (AggregateFunction::Average, false),
        "avg_distinct" => (AggregateFunction::Average, true),
        "min" | "min_all" => (AggregateFunction::Min, false),
        "min_distinct" => (AggregateFunction::Min, true),
        "max" | "max_all" => (AggregateFunction::Max, false),
        "max_distinct" => (AggregateFunction::Max, true),
        "array_agg" => (AggregateFunction::ArrayAgg, false),
        "array_agg_distinct" => (AggregateFunction::ArrayAgg, true),
        "vec_agg" => (AggregateFunction::VecAgg, false),
        "every" | "bool_and" => (AggregateFunction::Every, false),
        "bool_or" => (AggregateFunction::Any, false),
        "var_pop" => (AggregateFunction::VariancePopulation, false),
        "var_samp" => (AggregateFunction::VarianceSample, false),
        "stddev_pop" => (AggregateFunction::StddevPopulation, false),
        "stddev_samp" => (AggregateFunction::StddevSample, false),
        _ => return None,
    })
}

fn aggregate_type(function: &AggregateFunction, input: LogicalType, grouped: bool) -> Result<LogicalType> {
    rtdb_lang::aggregate::output_type_for(function.id(), &input, grouped, false)
}

fn contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Call { function, arguments } => aggregate_function(function).is_some() || arguments.iter().any(contains_aggregate),
        Expr::Get { object, .. } => contains_aggregate(object),
        Expr::Cast { expr, .. } => contains_aggregate(expr),
        Expr::List(values) | Expr::Set(values) => values.iter().any(contains_aggregate),
        Expr::Map(values) => values.iter().any(|(_, value)| contains_aggregate(value)),
        _ => false,
    }
}

fn contains_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery { .. } => true,
        Expr::Call { arguments, .. } | Expr::List(arguments) | Expr::Set(arguments) => arguments.iter().any(contains_subquery),
        Expr::Get { object, .. } | Expr::Cast { expr: object, .. } => contains_subquery(object),
        Expr::Map(fields) => fields.iter().any(|(_, value)| contains_subquery(value)),
        Expr::Literal(_) | Expr::Variable(_) | Expr::LogicVariable(_) => false,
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
