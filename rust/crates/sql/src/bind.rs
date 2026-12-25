use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::*;
use rtdb_sql_syntax::ast;
use rtdb_value::{
    error::{Anomaly, Result},
    id::TableRef,
    logical::LogicalType,
    value::Value,
};

use crate::PrepareOptions;
use crate::expression::{ExpressionBinder, ExpressionState};
use crate::parse::{InlineXtql, ParsedStatement};
use crate::planning_diagnostic::PlanningDiagnostic;

mod query;

use self::query::{QueryBinder, QueryBindings, TemporalDefaults};
pub(crate) use self::query::ranks_stored_rows;

/// What one statement is bound against, fixed for the whole bind.
#[derive(Clone, Copy)]
struct BindInput<'a> {
    memory: &'a Arc<MemoryBudget>,
    is_explain_plan: bool,
    source: &'a str,
    catalog: &'a dyn Catalog,
    options: &'a PrepareOptions,
    cast_timezone: Option<&'a str>,
    inline_xtql: &'a [InlineXtql],
    period_columns: &'a BTreeSet<String>,
}

impl<'a> BindInput<'a> {
    fn expression_state(&self, next_parameter: usize) -> ExpressionState<'a> {
        ExpressionState::new(self.source, self.cast_timezone, self.options, next_parameter)
    }
}

struct StatementBinder<'bind, 'input> {
    input: BindInput<'input>,
    queries: &'bind mut QueryBindings<'input>,
    expressions: &'bind mut ExpressionState<'input>,
}

pub(crate) fn clock_timestamp_literal(expression: &ast::Expr) -> Result<Option<String>> {
    if let ast::ExprKind::Nested(inner)
    | ast::ExprKind::Unary { op: ast::UnaryOp::Plus, expr: inner } = &expression.kind
    {
        return clock_timestamp_literal(inner);
    }
    let ast::ExprKind::Literal(ast::Literal::TypedString {
        data_type: ast::DataType::Timestamp { .. },
        value,
        ..
    }) = &expression.kind
    else {
        return Ok(None);
    };
    rtdb_value::sql_time::parse_sql_timestamp_instant(value, "UTC").map_err(|failure| {
        error(format!(
            "Cannot parse timestamp: {value} - failed with message {}",
            failure.message.as_deref().unwrap_or("null")
        ))
    })?;
    Ok(Some(value.clone()))
}

pub(crate) fn control_expression(
    source: &str,
    expression: &ast::Expr,
    options: &PrepareOptions,
    memory: &Arc<MemoryBudget>,
) -> Result<Expr> {
    let _recheck = rtdb_effects::buggify!("sql.bind.recheck_control_expression", 100_000);
    struct ScalarCatalog;
    impl Catalog for ScalarCatalog {
        fn default_database(&self) -> &str {
            // Synthetic database for control expressions, which cannot read tables.
            "xtdb"
        }
        fn databases(&self) -> BTreeSet<String> {
            BTreeSet::new()
        }
        fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> {
            Err(error("Control expression cannot read a table"))
        }
        fn tables(&self, _: &str) -> Result<Vec<TableBinding>> {
            Err(error("Control expression cannot read a table"))
        }
    }
    let period_columns = BTreeSet::new();
    let input = BindInput {
        memory,
        is_explain_plan: false,
        source,
        catalog: &ScalarCatalog,
        options,
        cast_timezone: None,
        inline_xtql: &[],
        period_columns: &period_columns,
    };
    let mut queries = QueryBindings::new(input);
    let mut expressions = input.expression_state(0);
    expressions.literals.admit_expression_literals(expression)?;
    let expression = ExpressionBinder::new(&mut expressions, &mut queries)
        .expr(expression, &Schema::default(), &BTreeMap::new())?;
    expressions.literals.check()?;
    Ok(expression)
}

pub(crate) fn bind<'input>(
    parsed: impl Borrow<ParsedStatement<'input>>,
    catalog: &dyn Catalog,
    options: &PrepareOptions,
    memory: &Arc<MemoryBudget>,
) -> Result<PreparedStatement> {
    let source = parsed.borrow().source();
    bind_using(parsed, catalog, options, memory, |context, statement, settings| {
        let statement = context.statement(statement);
        Ok(PreparedStatement {
            statement: context.check_bound(statement)?,
            parameter_types: context.expressions.ids.parameter_types().clone(),
            source: source.to_owned(),
            notices: context.expressions.report.take_notices(),
            settings,
        })
    })
}

/// The tables that the names of a write's target were looked up as, for a write that is not bound yet. An `INSERT` looks none
/// up. A target that cannot be found or read gives none either, because the transaction that binds the write says so.
pub(crate) fn target_tables(statement: &ast::Statement, catalog: &dyn Catalog, options: &PrepareOptions) -> Vec<(TableRef, bool)> {
    let name = match statement {
        ast::Statement::Update(update) => &update.table,
        ast::Statement::Delete(delete) => &delete.table,
        ast::Statement::Erase(erase) => &erase.table,
        _ => return Vec::new(),
    };
    let scoped = TransactionCatalog(catalog);
    let recording = RecordingCatalog::new(&scoped);
    let found = resolve_table(&recording, &identifiers(name), &options.search_path).is_ok();
    recording.finish().filter(|_| found).map_or_else(Vec::new, |lookups| lookups.reached_tables())
}

fn bind_using<'input, T>(
    parsed: impl Borrow<ParsedStatement<'input>>,
    catalog: &dyn Catalog,
    options: &PrepareOptions,
    memory: &Arc<MemoryBudget>,
    bind: impl FnOnce(&mut StatementBinder<'_, '_>, &ast::Statement, QuerySettings) -> Result<T>,
) -> Result<T> {
    let syntax = parsed.borrow();
    let result = bind_parsed(syntax, catalog, options, memory, bind);
    drop(parsed);
    result
}

fn bind_parsed<T>(
    parsed: &ParsedStatement<'_>,
    catalog: &dyn Catalog,
    options: &PrepareOptions,
    memory: &Arc<MemoryBudget>,
    bind: impl FnOnce(&mut StatementBinder<'_, '_>, &ast::Statement, QuerySettings) -> Result<T>,
) -> Result<T> {
    let next_parameter = parsed.parameter_count();
    let crate::parse::StatementTree { statement, period_columns, .. } = parsed.tree.as_ref();
    let scoped_catalog = TransactionCatalog(catalog);
    let is_mutation = matches!(
        statement,
        ast::Statement::Insert(_)
            | ast::Statement::Update(_)
            | ast::Statement::Delete(_)
            | ast::Statement::Erase(_)
            | ast::Statement::Patch(_)
            | ast::Statement::Assert(_)
            | ast::Statement::CreateTable(_)
            | ast::Statement::CreateIndex(_)
            | ast::Statement::DropIndex(_)
            | ast::Statement::Grant(_)
            | ast::Statement::Revoke(_)
    );
    let catalog: &dyn Catalog = if is_mutation { &scoped_catalog } else { catalog };
    let is_explain_plan = matches!(statement, ast::Statement::Explain(e) if !e.analyze);
    let input = BindInput {
        memory,
        is_explain_plan,
        source: parsed.source.input,
        catalog,
        options,
        cast_timezone: Some(&options.default_timezone),
        inline_xtql: &parsed.inline_xtql,
        period_columns,
    };
    let mut queries = QueryBindings::new(input);
    let mut expressions = input.expression_state(next_parameter);
    let mut context = StatementBinder { input, queries: &mut queries, expressions: &mut expressions };
    let query_settings = match statement {
        ast::Statement::Query(q) => q.settings.as_slice(),
        ast::Statement::Explain(e) => match &e.statement {
            ast::Statement::Query(q) => q.settings.as_slice(),
            _ => &[],
        },
        _ => &[],
    };
    let (settings, defaults) = bind_query_settings(query_settings, &mut context.expression_binder())?;
    context.queries.set_temporal_defaults(defaults);
    context.expressions.literals.admit_statement_literals(statement)?;
    bind(&mut context, statement, settings)
}

fn bind_query_settings(
    entries: &[ast::Setting],
    expressions: &mut ExpressionBinder<'_, '_>,
) -> Result<(QuerySettings, TemporalDefaults)> {
    let mut settings = QuerySettings::default();
    let (mut valid, mut system) = (None, None);
    for entry in entries {
        match entry {
            ast::Setting::DefaultTemporal { axis, spec, .. } => {
                validate_setting_temporal(expressions, spec)?;
                match axis {
                    ast::TemporalAxis::ValidTime => valid = Some(spec.clone()),
                    ast::TemporalAxis::SystemTime => system = Some(spec.clone()),
                }
            }
            ast::Setting::KeyValue { key, value, .. } => match key.normalized().as_str() {
                "clock_time" => {
                    settings.clock_time = Some(match clock_timestamp_literal(value)? {
                        Some(text) => SettingValue::TimestampLiteral(text),
                        None => bind_ignored_setting_value(expressions, value)?,
                    });
                }
                "snapshot_token" => {
                    settings.snapshot_token = Some(bind_setting_value(expressions, value)?);
                }
                "snapshot_time" => {
                    settings.snapshot_time = Some(match clock_timestamp_literal(value)? {
                        Some(text) => SettingValue::TimestampLiteral(text),
                        None => bind_ignored_setting_value(expressions, value)?,
                    });
                }
                _ => return Err(error("Unknown query setting")),
            },
        }
    }
    Ok((settings, TemporalDefaults { valid, system }))
}

fn validate_setting_temporal(expressions: &mut ExpressionBinder<'_, '_>, spec: &ast::TemporalSpec) -> Result<()> {
    match spec {
        ast::TemporalSpec::All => Ok(()),
        ast::TemporalSpec::AsOf(e) => {
            let _ = bind_setting_value(expressions, e)?;
            Ok(())
        }
        ast::TemporalSpec::FromTo { from, to } => {
            let _ = bind_setting_value(expressions, from)?;
            if let Some(to) = to {
                let _ = bind_setting_value(expressions, to)?;
            }
            Ok(())
        }
        ast::TemporalSpec::Between { start, end } => {
            let _ = bind_setting_value(expressions, start)?;
            let _ = bind_setting_value(expressions, end)?;
            Ok(())
        }
    }
}

fn bind_setting_value(expressions: &mut ExpressionBinder<'_, '_>, expr: &ast::Expr) -> Result<SettingValue> {
    setting_value(expressions.expr(expr, &Schema::default(), &BTreeMap::new())?, Vec::new())
}

fn bind_ignored_setting_value(expressions: &mut ExpressionBinder<'_, '_>, expr: &ast::Expr) -> Result<SettingValue> {
    let (bound, effect_args) = expressions.setting_expr(expr)?;
    setting_value(bound, effect_args)
}

fn setting_value(bound: Expr, effect_args: Vec<Expr>) -> Result<SettingValue> {
    if effect_args.is_empty() {
        match bound {
            Expr::Literal(value) => return Ok(SettingValue::Literal(value)),
            Expr::Parameter { index, .. } => return Ok(SettingValue::Parameter { index }),
            _ => {}
        }
    }
    let mut parameter_count = 0;
    for expression in std::iter::once(bound).chain(effect_args) {
        expression.visit(&mut |expr| {
            if let Expr::Parameter { index, .. } = expr {
                parameter_count = parameter_count.max(*index + 1);
            }
        });
    }
    Ok(SettingValue::Unevaluated { parameter_count })
}

pub(crate) struct InsertRows {
    pub(crate) table: QualifiedTable,
    pub(crate) input: Arc<Relation>,
}

enum InsertRowsError {
    Projection { expected: usize, given: Vec<usize>, declares_id: bool },
    Other(Anomaly),
}

impl From<Anomaly> for InsertRowsError {
    fn from(error: Anomaly) -> Self {
        Self::Other(error)
    }
}

fn insert_missing_id() -> PlanningDiagnostic {
    PlanningDiagnostic::new("INSERT does not contain mandatory _id column")
}

struct TransactionCatalog<'a>(&'a dyn Catalog);

impl Catalog for TransactionCatalog<'_> {
    fn default_database(&self) -> &str {
        self.0.default_database()
    }
    fn databases(&self) -> BTreeSet<String> {
        BTreeSet::from([self.default_database().to_owned()])
    }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        if name.database != self.default_database() {
            return Ok(None);
        }
        self.0.table(name)
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        if database != self.default_database() {
            return Ok(Vec::new());
        }
        self.0.tables(database)
    }
    fn transaction_scoped(&self) -> bool {
        true
    }
}

impl<'input> StatementBinder<'_, 'input> {
    fn expression_binder(&mut self) -> ExpressionBinder<'_, 'input> {
        ExpressionBinder::new(self.expressions, self.queries)
    }

    fn query_binder(&mut self) -> QueryBinder<'_, 'input> {
        QueryBinder::new(self.queries, self.expressions)
    }

    fn check_bound<T>(&mut self, result: Result<T>) -> Result<T> {
        self.expressions.report.check(result.as_ref().err())?;
        let value = result?;
        self.expressions.literals.check()?;
        Ok(value)
    }

    fn statement(&mut self, statement: &ast::Statement) -> Result<Statement> {
        match statement {
            ast::Statement::Query(query) => Ok(Statement::Query(self.query_binder().query(query)?)),
            ast::Statement::Insert(insert) => {
                if let ast::InsertSource::Records(records) = &insert.source {
                    let (table, input, _, _) =
                        self.record_rows(false, &insert.table, &insert.columns, &[], records)?;
                    self.validate_insert_columns(&input)?;
                    return self.bind_insert_returning(table, input, &insert.returning);
                }
                let InsertRows { table, input } = match self.insert_rows(insert) {
                    Ok(rows) => rows,
                    Err(InsertRowsError::Other(error)) => return Err(error),
                    Err(InsertRowsError::Projection { expected, given, declares_id }) => {
                        let mut mismatches = given.into_iter().map(|given| PlanningDiagnostic::column_count(expected, given));
                        let last = if declares_id {
                            mismatches
                                .next_back()
                                .ok_or_else(|| error("INSERT rows and columns have different widths"))?
                        } else {
                            insert_missing_id()
                        };
                        self.expressions.report.extend(mismatches);
                        return Err(self.expressions.report.failure(last));
                    }
                };
                self.validate_insert_columns(&input)?;
                self.bind_insert_returning(table, input, &insert.returning)
            }
            ast::Statement::Patch(patch) => {
                if !patch.returning.is_empty() {
                    return Err(unsupported("PATCH RETURNING"));
                }
                let ast::InsertSource::Records(records) = &patch.source else {
                    return Err(grammar_rejected("PATCH without RECORDS"));
                };
                let (table, input, valid_time, records) =
                    self.record_rows(true, &patch.table, &patch.columns, &patch.temporal, records)?;
                if !input.schema().fields().iter().any(|field| field.name == "_id") {
                    return Err(error("RECORDS requires an _id column"));
                }
                let forbidden: Vec<_> = input
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name.as_str())
                    .filter(|name| name.starts_with('_') && *name != "_id")
                    .collect();
                if !forbidden.is_empty() {
                    return Err(self.expressions.report.failure(PlanningDiagnostic::new(format!(
                        "Cannot PATCH ({}) column",
                        forbidden.join(" ")
                    ))));
                }
                Ok(Statement::Dml(Dml::Patch { table, input, valid_time, records }))
            }
            ast::Statement::Update(update) => {
                if !update.from.is_empty() {
                    return Err(grammar_rejected("UPDATE FROM"));
                }
                let assignments = update
                    .assignments
                    .iter()
                    .map(|a| Ok((identifier(&a.column).normalized(), &a.value)))
                    .collect::<Result<Vec<_>>>()?;
                let alias = update.alias.as_ref().map(|a| ast::TableAlias {
                    name: a.clone(),
                    columns: Vec::new(),
                    span: a.span,
                });
                let mut input = self
                    .query_binder()
                    .mutation_base_table(&update.table, &update.temporal, alias.as_ref(), false)?;
                let (target, valid_time) = scan_target(&input)?;
                let target_fields = input.schema().fields().to_vec();
                if let Some(predicate) = &update.selection {
                    let predicate = self.expression_binder().relational_expr(predicate, &mut input, &BTreeMap::new())?;
                    input = Arc::new(input.filter(predicate)?);
                }
                let assignments = assignments
                    .into_iter()
                    .map(|(name, value)| {
                        if name.starts_with('_') {
                            return Err(error(format!("Cannot UPDATE {name} column")));
                        }
                        Ok((name, self.expression_binder().relational_expr(value, &mut input, &BTreeMap::new())?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                if assignments.iter().map(|(name, _)| name).collect::<BTreeSet<_>>().len() != assignments.len() {
                    return Err(error("UPDATE repeats an assignment"));
                }
                let input = self.updated_rows(input, &target_fields, &assignments, alias.as_ref(), &target)?;
                let columns = input.schema().fields().iter().map(|field| field.id).collect();
                let (input, returning) = self.query_binder().mutation_returning(input, &update.returning, columns)?;
                Ok(Statement::Dml(Dml::Update { table: target, input, assignments, valid_time, returning }))
            }
            ast::Statement::Delete(delete) => {
                self.bind_delete(&delete.table, &delete.temporal, delete.alias.as_ref(), delete.selection.as_ref(), Some(&delete.returning))
            }
            ast::Statement::Erase(erase) => {
                if !erase.returning.is_empty() {
                    return Err(unsupported("ERASE RETURNING"));
                }
                self.bind_delete(&erase.table, &erase.temporal, erase.alias.as_ref(), erase.selection.as_ref(), None)
            }
            ast::Statement::Assert(assert) => {
                let mut input = Arc::new(Relation::unit());
                let predicate = self.expression_binder().relational_expr(&assert.expr, &mut input, &BTreeMap::new())?;
                Ok(Statement::Dml(Dml::Assert {
                    input: Arc::new(input.filter(predicate)?),
                    message: assert.message.clone(),
                }))
            }
            ast::Statement::CreateTable(ct) => {
                let mut seen = BTreeSet::new();
                let columns = ct
                    .columns
                    .iter()
                    .map(|col| {
                        let name = identifier(&col.name).normalized();
                        rtdb_value::unit_digest::require_application_column(&name)?;
                        if col.nullable == Some(false) {
                            return Err(error("CREATE TABLE does not support NOT NULL column constraints"));
                        }
                        if col.primary_key && name != "_id" {
                            return Err(error("CREATE TABLE supports PRIMARY KEY only on _id, which keys every row"));
                        }
                        if !seen.insert(name.clone()) {
                            return Err(error("CREATE TABLE repeats a column"));
                        }
                        if name.starts_with('_') && name != "_id" {
                            return Err(error("CREATE TABLE cannot declare internal columns"));
                        }
                        let ty = col
                            .data_type
                            .as_ref()
                            .map(crate::types::data_type)
                            .transpose()?
                            .map_or(LogicalType::Nothing, LogicalType::maybe);
                        Ok((name, ty))
                    })
                    .collect::<Result<_>>()?;
                let placement = match &ct.placement {
                    None => rtdb_value::id::PlacementClass::Home,
                    Some(ast::PlacementSpec::PlaceBy { column }) => {
                        rtdb_value::id::PlacementClass::PlaceBy { column: identifier(column).normalized() }
                    }
                    Some(ast::PlacementSpec::Group { name, column }) => rtdb_value::id::PlacementClass::Group {
                        name: identifier(name).normalized(),
                        column: identifier(column).normalized(),
                    },
                };
                placement.validate()?;
                if placement.placed_by_key_place() {
                    return Err(error("PLACE BY _place places a typed table by its key, and no SQL table has that column"));
                }
                Ok(Statement::Ddl(Ddl::CreateTable { table: self.target(&ct.name)?, columns, placement }))
            }
            ast::Statement::CreateIndex(idx) => self.bind_create_index(idx),
            ast::Statement::DropIndex(idx) => self.bind_drop_index(idx),
            ast::Statement::Grant(_) | ast::Statement::Revoke(_) => Err(crate::parse::role_edits_unsupported()),
            ast::Statement::Explain(explain) => {
                if !explain.options.is_empty() {
                    return Err(grammar_rejected("An EXPLAIN option other than ANALYZE"));
                }
                let Statement::Query(relation) = self.statement(&explain.statement)? else {
                    return Err(error("EXPLAIN requires a query expression"));
                };
                Ok(Statement::Explain {
                    relation,
                    mode: if explain.analyze { ExplainMode::Analyze } else { ExplainMode::Plan },
                })
            }
            ast::Statement::Control(control) => self.bind_control(control),
            ast::Statement::Copy(_)
            | ast::Statement::AttachDatabase(_)
            | ast::Statement::DetachDatabase(_)
            | ast::Statement::AlterUser(_) => Err(unsupported(format!("SQL statement: {statement:?}"))),
        }
    }

    fn bind_control(&mut self, syntax: &ast::ControlStatement) -> Result<Statement> {
        let lowered = crate::control::lower_control(self.input.source, syntax.clone())?;
        let control = crate::control::bind_control_expressions(
            lowered,
            self.input.source,
            self.input.options,
            self.input.memory,
        )?;
        for expression in control.expressions() {
            expression.visit(&mut |expression| {
                if let Expr::Parameter { index, data_type } = expression {
                    self.expressions.ids.parameter(*index, data_type.clone());
                }
            });
        }
        Ok(Statement::Control(Box::new(control)))
    }

    fn bind_create_index(&mut self, idx: &ast::CreateIndex) -> Result<Statement> {
        let kind = idx.kind.as_ref().map(|k| k.normalized());
        let name = identifier(&idx.name).normalized();
        let table = self.target(&idx.table)?;
        let col_names = idx
            .columns
            .iter()
            .map(|e| match &e.kind {
                ast::ExprKind::Ident(id) => Ok(identifier(id).normalized()),
                _ => Err(error("Index columns must be column names")),
            })
            .collect::<Result<Vec<_>>>()?;
        let prepare = idx.prepare.as_ref().map(|lease| rtdb_plan::PrepareIndexLease {
            owner: lease.owner.as_bytes().to_vec(), expires_at_micros: lease.expires_at_micros,
        });
        if prepare.is_some() && (idx.if_not_exists || kind.is_none()) {
            return Err(error("Only side-index preparation takes a lease, without IF NOT EXISTS"));
        }
        match kind.as_deref() {
            None => {
                if !idx.partition_by.is_empty() || !idx.options.is_empty() {
                    return Err(error("CREATE INDEX does not accept PARTITION BY or WITH options"));
                }
                if col_names.iter().collect::<BTreeSet<_>>().len() != col_names.len() {
                    return Err(error("CREATE INDEX repeats a column"));
                }
                if col_names.iter().any(|c| c.starts_with('_') && c != "_id") {
                    return Err(error("CREATE INDEX cannot index internal columns"));
                }
                Ok(Statement::Ddl(Ddl::CreateOrderedIndex {
                    name,
                    table,
                    columns: col_names,
                    if_not_exists: idx.if_not_exists,
                }))
            }
            Some("search") => {
                if !idx.partition_by.is_empty() {
                    return Err(error("CREATE SEARCH INDEX does not accept PARTITION BY"));
                }
                if col_names.iter().collect::<BTreeSet<_>>().len() != col_names.len() {
                    return Err(error("CREATE SEARCH INDEX repeats a column"));
                }
                if col_names.iter().any(|c| c.starts_with('_')) {
                    return Err(error("CREATE SEARCH INDEX cannot index internal columns"));
                }
                let (mut history, mut analyzer) = (None, None);
                for (k, v) in &idx.options {
                    match k.normalized().as_str() {
                        "history" if history.is_none() => match v {
                            ast::Literal::Bool(b) => history = Some(*b),
                            _ => return Err(error("Expected TRUE or FALSE for history")),
                        },
                        "analyzer" if analyzer.is_none() => match v {
                            ast::Literal::String(s) => {
                                analyzer = Some(rtdb_text::Analyzer::require(s)?);
                            }
                            _ => return Err(error("Expected a quoted analyzer name")),
                        },
                        _ => return Err(error("Search index options are history and analyzer, each given once")),
                    }
                }
                Ok(Statement::Ddl(Ddl::CreateSearchIndex {
                    name,
                    table,
                    columns: col_names,
                    analyzer: analyzer.unwrap_or_default(),
                    history: history.unwrap_or(true),
                    if_not_exists: idx.if_not_exists,
                    prepare,
                }))
            }
            Some("vector") => {
                let [column] = col_names.as_slice() else {
                    return Err(error("CREATE VECTOR INDEX requires exactly one vector column"));
                };
                let column = column.clone();
                let partition: Vec<_> = idx.partition_by.iter().map(|p| identifier(p).normalized()).collect();
                if column.starts_with('_') || partition.iter().any(|p| p.starts_with('_')) {
                    return Err(error("CREATE VECTOR INDEX cannot index internal columns"));
                }
                if partition.iter().collect::<BTreeSet<_>>().len() != partition.len() || partition.contains(&column) {
                    return Err(error("CREATE VECTOR INDEX requires distinct partition columns other than the vector column"));
                }
                let (mut dimensions, mut method, mut recall) = (None, None, None);
                for (k, v) in &idx.options {
                    match k.normalized().as_str() {
                        "dimensions" if dimensions.is_none() => match v {
                            ast::Literal::Number(n) => {
                                let d = n
                                    .parse::<i64>()
                                    .ok()
                                    .filter(|d| *d > 0)
                                    .ok_or_else(|| error("Vector dimensions are a positive integer"))?;
                                dimensions = Some(d);
                            }
                            _ => return Err(error("Vector dimensions are a positive integer")),
                        },
                        "method" if method.is_none() => match v {
                            ast::Literal::String(s) => method = Some(s.clone()),
                            _ => return Err(error("The approximate method is a string")),
                        },
                        "recall" if recall.is_none() => match v {
                            ast::Literal::Number(n) => {
                                let r = n
                                    .parse::<f64>()
                                    .ok()
                                    .filter(|r| r.is_finite() && *r > 0.0 && *r <= 1.0)
                                    .ok_or_else(|| error("The recall target is a number in (0, 1]"))?;
                                recall = Some(r);
                            }
                            _ => return Err(error("The recall target is a number in (0, 1]")),
                        },
                        _ => return Err(error("The vector index options are dimensions, method and recall, each once")),
                    }
                }
                let (Some(dimensions), Some(method), Some(recall)) = (dimensions, method, recall) else {
                    return Err(error("A vector index requires dimensions, method and recall"));
                };
                Ok(Statement::Ddl(Ddl::CreateVectorIndex {
                    name,
                    table,
                    column,
                    partition,
                    dimensions,
                    method,
                    recall,
                    if_not_exists: idx.if_not_exists,
                    prepare,
                }))
            }
            Some(other) => Err(grammar_rejected(format!("CREATE {other} INDEX"))),
        }
    }

    fn bind_drop_index(&self, idx: &ast::DropIndex) -> Result<Statement> {
        let name = identifier(&idx.name).normalized();
        match idx.kind.as_ref().map(|k| k.normalized()).as_deref() {
            None => Ok(Statement::Ddl(Ddl::DropOrderedIndex { name })),
            Some("search") => Ok(Statement::Ddl(Ddl::DropSearchIndex { name })),
            Some("vector") => Ok(Statement::Ddl(Ddl::DropVectorIndex { name })),
            Some(other) => Err(grammar_rejected(format!("DROP {other} INDEX"))),
        }
    }

    fn bind_insert_returning(
        &mut self, table: QualifiedTable, input: Arc<Relation>, items: &[ast::SelectItem],
    ) -> Result<Statement> {
        if items.is_empty() {
            return Ok(Statement::Dml(Dml::Insert { table, input, returning: None }));
        }
        let qualifier = table.table.table.clone();
        let mut input = self.query_binder().rename(input, Some(qualifier.clone()), None)?;
        let columns = input.schema().fields().iter().map(|field| field.id).collect();
        if let Some(binding) = self.input.catalog.table(&table)? {
            let mut absent = Vec::new();
            for (name, ty) in &binding.columns {
                if rtdb_format::SystemColumn::from_name(name).is_some()
                    || input.schema().fields().iter().any(|field| field.name == *name)
                {
                    continue;
                }
                let field = self.expressions.ids.field(name.clone(), Some(qualifier.clone()), ty.clone().maybe())?;
                absent.push(NamedExpr { field, expr: Expr::Literal(Value::Null) });
            }
            if !absent.is_empty() {
                input = Arc::new(input.extend(absent)?);
            }
        }
        let (input, returning) = self.query_binder().mutation_returning(input, items, columns)?;
        Ok(Statement::Dml(Dml::Insert { table, input, returning }))
    }

    fn updated_rows(
        &mut self,
        input: Arc<Relation>,
        target_fields: &[Field],
        assignments: &[(String, Expr)],
        alias: Option<&ast::TableAlias>,
        table: &QualifiedTable,
    ) -> Result<Arc<Relation>> {
        let qualifier = alias.map(|alias| identifier(&alias.name).normalized()).unwrap_or_else(|| table.table.table.clone());
        let mut output = target_fields.iter()
            .filter(|field| !assignments.iter().any(|(name, _)| *name == field.name))
            .map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
            .collect::<Vec<_>>();
        let mut evaluated = Vec::with_capacity(assignments.len());
        let mut differences = Vec::with_capacity(assignments.len());
        for (name, expression) in assignments {
            let prior = target_fields.iter().find(|field| field.name == *name);
            let mut field = self.expressions.ids.field(name.clone(), Some(qualifier.clone()), expression.data_type())?;
            if let Some(prior) = prior {
                field.qualifier = prior.qualifier.clone();
            }
            differences.push(Expr::unary(
                UnaryOp::Not,
                Expr::call(ScalarId::SameValue, vec![
                    field.expression(), prior.map(Field::expression).unwrap_or(Expr::Literal(Value::Null)),
                ])?,
            ));
            evaluated.push(NamedExpr { field: field.clone(), expr: expression.clone() });
            output.push(NamedExpr { field: field.clone(), expr: field.expression() });
        }
        let evaluated = Arc::new(input.extend(evaluated)?);
        let differs = differences.into_iter().reduce(|left, right| Expr::binary(BinaryOp::Or, left, right))
            .unwrap_or(Expr::Literal(Value::Bool(false)));
        let changed = Arc::new(evaluated.filter(differs)?);
        Ok(Arc::new(changed.project(output)?))
    }

    fn bind_delete(
        &mut self,
        table: &ast::ObjectName,
        temporal: &[ast::TemporalClause],
        alias: Option<&ast::Ident>,
        selection: Option<&ast::Expr>,
        returning: Option<&[ast::SelectItem]>,
    ) -> Result<Statement> {
        let erase = returning.is_none();
        let alias = alias.map(|a| ast::TableAlias { name: a.clone(), columns: Vec::new(), span: a.span });
        let mut input = self
            .query_binder()
            .mutation_base_table(table, temporal, alias.as_ref(), erase)?;
        let RelationNode::Scan(scan) = input.node() else {
            return Err(error("Mutation target must be a base table"));
        };
        let (target, valid_time) = (scan.table.name.clone(), scan.valid_time.clone());
        let columns = input.schema().fields().iter().map(|field| field.id).collect();
        if let Some(predicate) = selection {
            let predicate = self.expression_binder().relational_expr(predicate, &mut input, &BTreeMap::new())?;
            input = Arc::new(input.filter(predicate)?);
        }
        if let Some(items) = returning {
            let (input, returning) = self.query_binder().mutation_returning(input, items, columns)?;
            Ok(Statement::Dml(Dml::Delete { table: target, input, valid_time, returning }))
        } else {
            Ok(Statement::Dml(Dml::Erase { table: target, input }))
        }
    }

    fn record_rows(
        &mut self,
        patch: bool,
        table: &ast::ObjectName,
        columns: &[ast::Ident],
        temporal: &[ast::TemporalClause],
        records: &[ast::Expr],
    ) -> Result<(QualifiedTable, Arc<Relation>, TemporalFilter, Vec<RecordFields>)> {
        let columns = columns.iter().map(|column| identifier(column).normalized()).collect::<Vec<_>>();
        if columns.iter().collect::<BTreeSet<_>>().len() != columns.len() {
            return Err(error("INSERT repeats a column"));
        }
        let (input, fields) = self.query_binder().record_values(records, columns)?;
        let target = self.target(table)?;
        let (valid_time, system_time, clamp) = self.query_binder().bind_temporal_clauses(temporal, patch)?;
        if system_time != TemporalFilter::Default
            || clamp
            || (!patch && valid_time != TemporalFilter::Default)
            || (patch && !matches!(valid_time, TemporalFilter::Default | TemporalFilter::FromTo { .. }))
        {
            return Err(error("Invalid temporal clause for RECORDS"));
        }
        Ok((target, input, valid_time, fields))
    }

    fn insert_rows(&mut self, insert: &ast::Insert) -> std::result::Result<InsertRows, InsertRowsError> {
        let names = insert
            .columns
            .iter()
            .map(|name| identifier(name).normalized())
            .collect::<Vec<_>>();
        let table = self.target(&insert.table)?;
        let ast::InsertSource::Query(source) = &insert.source else {
            return Err(grammar_rejected("INSERT RECORDS").into());
        };
        let expected = names.len();
        if let ast::QueryBody::Values(values) = &source.body {
            if expected == 0 {
                return Err(PlanningDiagnostic::new("INSERT with VALUES needs column name list")
                    .into_anomaly([insert_missing_id()])
                    .into());
            }
            let given = values
                .rows
                .iter()
                .map(|row| row.exprs().len())
                .filter(|width| *width != expected)
                .collect::<Vec<_>>();
            if !given.is_empty() {
                let declares_id = names.iter().any(|name| name == "_id");
                return Err(InsertRowsError::Projection { expected, given, declares_id });
            }
        }
        let mut input = self.query_binder().query(source)?;
        if expected != 0 {
            if expected != input.schema().len() {
                return Err(InsertRowsError::Projection {
                    expected,
                    given: vec![input.schema().len()],
                    declares_id: false,
                });
            }
            if names.iter().collect::<BTreeSet<_>>().len() != names.len() {
                return Err(error("INSERT repeats a column").into());
            }
            input = self.query_binder().rename(input, None, Some(names))?;
        }
        Ok(InsertRows { table, input })
    }

    fn validate_insert_columns(&mut self, input: &Relation) -> Result<()> {
        if !input.schema().fields().iter().any(|field| field.name == "_id") {
            self.expressions.report.push(insert_missing_id());
        }
        for name in input.schema().fields().iter().map(|field| field.name.as_str()) {
            if name.starts_with('_') && !["_id", "_valid_from", "_valid_to"].contains(&name) {
                self.expressions.report.push(
                    PlanningDiagnostic::new(format!("Cannot INSERT {name} column"))
                        .with_detail("col", serde_json::Value::String(name.into())),
                );
            }
        }
        Ok(())
    }

    fn target(&self, name: &ast::ObjectName) -> Result<QualifiedTable> {
        let parts = identifiers(name).iter().map(Identifier::normalized).collect::<Vec<_>>();
        let (database, table) = match parts.as_slice() {
            [table] => (
                self.input.catalog.default_database().to_owned(),
                TableRef::new(
                    crate::written_schema(&self.input.options.search_path),
                    table,
                ),
            ),
            [schema, table] => (self.input.catalog.default_database().to_owned(), TableRef::new(schema, table)),
            _ => return Err(grammar_rejected("A DML target name with more than two components")),
        };
        Ok(QualifiedTable { database, table })
    }
}

pub(crate) fn identifier(ident: &ast::Ident) -> Identifier {
    Identifier { text: ident.value.clone(), quoted: ident.quoted }
}

pub(crate) fn identifiers(name: &ast::ObjectName) -> Vec<Identifier> {
    name.parts.iter().map(identifier).collect()
}

pub(crate) fn error(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, message.to_string())
}

pub(crate) fn unsupported(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::SQL_UNSUPPORTED, message.to_string())
}

// Established diagnostic text for clients matching the reference grammar rejection.
const GRAMMAR_REJECTION: &str = "Errors parsing SQL statement:\n  - ";

pub(crate) fn grammar_rejected(construct: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, format!("{GRAMMAR_REJECTION}{construct} is not part of the XTDB SQL grammar"))
}

pub(crate) fn grammar_records(records: &[ast::Expr]) -> Result<()> {
    for record in records {
        let allowed = matches!(record.kind, ast::ExprKind::Record(_) | ast::ExprKind::Parameter { .. });
        if !allowed {
            return Err(grammar_rejected("A non-record expression in RECORDS"));
        }
    }
    Ok(())
}

fn scan_target(input: &Relation) -> Result<(QualifiedTable, TemporalFilter)> {
    match input.node() {
        RelationNode::Scan(scan) if scan.system_time == TemporalFilter::Default => {
            Ok((scan.table.name.clone(), scan.valid_time.clone()))
        }
        _ => Err(error("DML requires an unmodified table scan without SYSTEM_TIME")),
    }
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

pub(crate) fn ordinal(expr: &ast::Expr) -> Result<Option<usize>> {
    if let ast::ExprKind::Literal(ast::Literal::Number(number)) = &expr.kind
        && !number.contains(['.', 'e', 'E'])
    {
        return number
            .parse::<usize>()
            .ok()
            .and_then(|number| number.checked_sub(1))
            .map(Some)
            .ok_or_else(|| error("SQL column positions start at one"));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use crate::planning_diagnostic::stands_alone;
    use rtdb_value::error::{IncorrectKind, Kind, LimitKind};

    use super::*;

    #[test]
    fn limits_stand_alone_but_a_missing_table_joins_the_planning_report() {
        assert!(stands_alone(
            &Anomaly::from_code(rtdb_value::error::Code::new("rtdb/type-size", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::Program))), "too big")
        ));
        assert!(!stands_alone(&rtdb_plan::table_not_found("Table not found: t")));
    }
}
