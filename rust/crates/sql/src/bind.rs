use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::*;
use rtdb_sql_syntax::ast;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    id::TableRef,
    logical::LogicalType,
    value::Value,
}};

use crate::PrepareOptions;
use crate::bind_step;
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
    rtdb_storage_encoding::sql_time::parse_sql_timestamp_instant(value, "UTC").map_err(|failure| {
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
    let _recheck = rtdb_buggify::buggify!("sql.bind.recheck_control_expression", 100_000);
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

fn is_mutation_statement(statement: &ast::Statement) -> bool {
    matches!(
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
    )
}

fn statement_query_settings(statement: &ast::Statement) -> &[ast::Setting] {
    match statement {
        ast::Statement::Query(q) => q.settings.as_slice(),
        ast::Statement::Explain(e) => match &e.statement {
            ast::Statement::Query(q) => q.settings.as_slice(),
            _ => &[],
        },
        _ => &[],
    }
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
    let catalog: &dyn Catalog = if is_mutation_statement(statement) { &scoped_catalog } else { catalog };
    let (is_explain, analyze) = match statement {
        ast::Statement::Explain(e) => (true, e.analyze),
        _ => (false, false),
    };
    let input = BindInput {
        memory,
        is_explain_plan: bind_step::explain_is_plan_only(is_explain, analyze),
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
    let (settings, defaults) = bind_query_settings(statement_query_settings(statement), &mut context.expression_binder())?;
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
            ast::Setting::KeyValue { key, value, .. } => {
                bind_kv_setting(&key.normalized(), value, expressions, &mut settings)?;
            }
        }
    }
    Ok((settings, TemporalDefaults { valid, system }))
}

fn bind_kv_setting(
    key: &str,
    value: &ast::Expr,
    expressions: &mut ExpressionBinder<'_, '_>,
    settings: &mut QuerySettings,
) -> Result<()> {
    match key {
        "clock_time" => settings.clock_time = Some(bind_clock_setting(expressions, value)?),
        "snapshot_token" => settings.snapshot_token = Some(bind_setting_value(expressions, value)?),
        "snapshot_time" => settings.snapshot_time = Some(bind_clock_setting(expressions, value)?),
        _ => return Err(error("Unknown query setting")),
    }
    Ok(())
}

fn bind_clock_setting(expressions: &mut ExpressionBinder<'_, '_>, value: &ast::Expr) -> Result<SettingValue> {
    match clock_timestamp_literal(value)? {
        Some(text) => Ok(SettingValue::TimestampLiteral(text)),
        None => bind_ignored_setting_value(expressions, value),
    }
}

fn check_setting_expr(expressions: &mut ExpressionBinder<'_, '_>, expr: &ast::Expr) -> Result<()> {
    bind_setting_value(expressions, expr)?;
    Ok(())
}

fn validate_setting_temporal(expressions: &mut ExpressionBinder<'_, '_>, spec: &ast::TemporalSpec) -> Result<()> {
    match spec {
        ast::TemporalSpec::All => Ok(()),
        ast::TemporalSpec::AsOf(e) => check_setting_expr(expressions, e),
        ast::TemporalSpec::FromTo { from, to } => {
            check_setting_expr(expressions, from)?;
            if let Some(to) = to {
                check_setting_expr(expressions, to)?;
            }
            Ok(())
        }
        ast::TemporalSpec::Between { start, end } => {
            check_setting_expr(expressions, start)?;
            check_setting_expr(expressions, end)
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
    if bind_step::setting_value_is_direct(effect_args.len()) {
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
                parameter_count = bind_step::setting_next_parameter_count(parameter_count, *index);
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
        match bind_step::transaction_catalog_action(name.database == self.default_database()) {
            bind_step::CatalogScopeAction::EmptyOutOfScope => Ok(None),
            bind_step::CatalogScopeAction::ForwardToDefault => self.0.table(name),
        }
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        match bind_step::transaction_catalog_action(database == self.default_database()) {
            bind_step::CatalogScopeAction::EmptyOutOfScope => Ok(Vec::new()),
            bind_step::CatalogScopeAction::ForwardToDefault => self.0.tables(database),
        }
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
            ast::Statement::Insert(insert) => self.bind_insert(insert),
            ast::Statement::Patch(patch) => self.bind_patch(patch),
            ast::Statement::Update(update) => self.bind_update(update),
            ast::Statement::Delete(delete) => {
                self.bind_delete(&delete.table, &delete.temporal, delete.alias.as_ref(), delete.selection.as_ref(), Some(&delete.returning))
            }
            ast::Statement::Erase(erase) => self.bind_erase(erase),
            other => self.bind_non_dml_statement(other),
        }
    }

    fn bind_non_dml_statement(&mut self, statement: &ast::Statement) -> Result<Statement> {
        match statement {
            ast::Statement::Assert(assert) => self.bind_assert(assert),
            ast::Statement::CreateTable(ct) => { self.bind_create_table(ct) }
            ast::Statement::CreateIndex(idx) => self.bind_create_index(idx),
            ast::Statement::DropIndex(idx) => self.bind_drop_index(idx),
            ast::Statement::Grant(_) | ast::Statement::Revoke(_) => Err(crate::parse::role_edits_unsupported()),
            ast::Statement::Explain(explain) => self.bind_explain(explain),
            ast::Statement::Control(control) => self.bind_control(control),
            _ => Err(unsupported(format!("SQL statement: {statement:?}"))),
        }
    }

    fn bind_create_table(&mut self, ct: &ast::CreateTable) -> Result<Statement> {
        let mut primary_key: Vec<_> = ct.primary_key.iter().map(|name| identifier(name).normalized()).collect();
        for column in ct.columns.iter().filter(|column| column.primary_key) {
            if !primary_key.is_empty() { return Err(error("A table has only one PRIMARY KEY")); }
            primary_key.push(identifier(&column.name).normalized());
        }
        let mut seen = BTreeSet::new();
        let mut columns: Vec<_> = ct
            .columns
            .iter()
            .map(|col| {
                let name = identifier(&col.name).normalized();
                rtdb_storage_encoding::key_id::require_application_column(&name)?;
                let duplicate = !seen.insert(name.clone());
                let keyed = primary_key.contains(&name);
                validate_create_column(col, &name, duplicate, keyed)?;
                let ty = col
                    .data_type
                    .as_ref()
                    .map(crate::types::data_type)
                    .transpose()?
                    .map_or(LogicalType::Nothing, LogicalType::maybe);
                Ok((name, ty))
            })
            .collect::<Result<_>>()?;
        let placement = bind_table_placement(ct.placement.as_ref())?;
        let primary_key = bind_primary_key(primary_key, &seen, placement.column(), &mut columns)?;
        Ok(Statement::Ddl(Ddl::CreateTable { table: self.target(&ct.name)?, columns, primary_key, placement }))
    }

    fn bind_insert(&mut self, insert: &ast::Insert) -> Result<Statement> {
        if let ast::InsertSource::Records(records) = &insert.source {
            let (table, input, _, _) = self.record_rows(false, &insert.table, &insert.columns, &[], records)?;
            self.validate_insert_columns(&input)?;
            return self.bind_insert_returning(table, input, &insert.returning);
        }
        let InsertRows { table, input } = match self.insert_rows(insert) {
            Ok(rows) => rows,
            Err(InsertRowsError::Other(err)) => return Err(err),
            Err(InsertRowsError::Projection { expected, given, declares_id }) => {
                return Err(self.report_insert_projection_error(expected, given, declares_id));
            }
        };
        self.validate_insert_columns(&input)?;
        self.bind_insert_returning(table, input, &insert.returning)
    }

    fn report_insert_projection_error(&mut self, expected: usize, given: Vec<usize>, declares_id: bool) -> Anomaly {
        let mut mismatches = given.into_iter().map(|given| PlanningDiagnostic::column_count(expected, given));
        let last = if declares_id {
            match mismatches.next_back() {
                Some(diag) => diag,
                None => return error("INSERT rows and columns have different widths"),
            }
        } else {
            insert_missing_id()
        };
        self.expressions.report.extend(mismatches);
        self.expressions.report.failure(last)
    }

    fn bind_patch(&mut self, patch: &ast::Patch) -> Result<Statement> {
        if !patch.returning.is_empty() {
            return Err(unsupported("PATCH RETURNING"));
        }
        let ast::InsertSource::Records(records) = &patch.source else {
            return Err(grammar_rejected("PATCH without RECORDS"));
        };
        let (table, input, valid_time, records) =
            self.record_rows(true, &patch.table, &patch.columns, &patch.temporal, records)?;
        self.validate_patch_columns(&input)?;
        Ok(Statement::Dml(Dml::Patch { table, input, valid_time, records }))
    }

    fn validate_patch_columns(&mut self, input: &Relation) -> Result<()> {
        if !input.schema().fields().iter().any(|field| field.name == "_id") {
            return Err(error("RECORDS requires an _id column"));
        }
        let forbidden: Vec<_> = input
            .schema()
            .fields()
            .iter()
            .map(|field| field.name.as_str())
            .filter(|name| rtdb_storage_encoding::id::reserved_column(&name) && *name != "_id")
            .collect();
        if !forbidden.is_empty() {
            return Err(self.expressions.report.failure(PlanningDiagnostic::new(format!(
                "Cannot PATCH ({}) column",
                forbidden.join(" ")
            ))));
        }
        Ok(())
    }

    fn bind_update(&mut self, update: &ast::Update) -> Result<Statement> {
        if !update.from.is_empty() {
            return Err(grammar_rejected("UPDATE FROM"));
        }
        let raw_assignments: Vec<_> = update
            .assignments
            .iter()
            .map(|a| (identifier(&a.column).normalized(), &a.value))
            .collect();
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
        let assignments = self.bind_update_assignments(raw_assignments, &mut input)?;
        let input = self.updated_rows(input, &target_fields, &assignments, alias.as_ref(), &target)?;
        let columns = input.schema().fields().iter().map(|field| field.id).collect();
        let (input, returning) = self.query_binder().mutation_returning(input, &update.returning, columns)?;
        Ok(Statement::Dml(Dml::Update { table: target, input, assignments, valid_time, returning }))
    }

    fn bind_update_assignments(
        &mut self,
        raw: Vec<(String, &ast::Expr)>,
        input: &mut Arc<Relation>,
    ) -> Result<Vec<(String, Expr)>> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::with_capacity(raw.len());
        for (name, value) in raw {
            if rtdb_storage_encoding::id::reserved_column(&name) {
                return Err(error(format!("Cannot UPDATE {name} column")));
            }
            if !seen.insert(name.clone()) {
                return Err(error("UPDATE repeats an assignment"));
            }
            let bound = self.expression_binder().relational_expr(value, input, &BTreeMap::new())?;
            out.push((name, bound));
        }
        Ok(out)
    }

    fn bind_erase(&mut self, erase: &ast::Erase) -> Result<Statement> {
        if !erase.returning.is_empty() {
            return Err(unsupported("ERASE RETURNING"));
        }
        self.bind_delete(&erase.table, &erase.temporal, erase.alias.as_ref(), erase.selection.as_ref(), None)
    }

    fn bind_assert(&mut self, assert: &ast::Assert) -> Result<Statement> {
        let mut input = Arc::new(Relation::unit());
        let predicate = self.expression_binder().relational_expr(&assert.expr, &mut input, &BTreeMap::new())?;
        Ok(Statement::Dml(Dml::Assert {
            input: Arc::new(input.filter(predicate)?),
            message: assert.message.clone(),
        }))
    }

    fn bind_explain(&mut self, explain: &ast::ExplainStatement) -> Result<Statement> {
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

    fn bind_control(&mut self, syntax: &ast::ControlStatement) -> Result<Statement> {
        let lowered = crate::control::lower_control_statement(self.input.source, ast::Statement::Control(syntax.clone()))?;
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
        let col_names = collect_index_column_names(&idx.columns)?;
        match kind.as_deref() {
            None => bind_ordered_index(name, table, col_names, idx),
            Some("search") => bind_search_index(name, table, col_names, idx),
            Some("vector") => bind_vector_index(name, table, col_names, idx),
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
            let absent = self.absent_insert_columns(&binding, &input, &qualifier)?;
            if !absent.is_empty() {
                input = Arc::new(input.extend(absent)?);
            }
        }
        let (input, returning) = self.query_binder().mutation_returning(input, items, columns)?;
        Ok(Statement::Dml(Dml::Insert { table, input, returning }))
    }

    fn absent_insert_columns(
        &mut self,
        binding: &TableBinding,
        input: &Relation,
        qualifier: &str,
    ) -> Result<Vec<NamedExpr>> {
        let mut absent = Vec::new();
        for (name, ty) in &binding.columns {
            if rtdb_schema_vocab::SystemColumn::from_name(name).is_some()
                || input.schema().fields().iter().any(|field| field.name == *name)
            {
                continue;
            }
            let field = self.expressions.ids.field(name.clone(), Some(qualifier.to_owned()), ty.clone().maybe())?;
            absent.push(NamedExpr { field, expr: Expr::Literal(Value::Null) });
        }
        Ok(absent)
    }

    fn updated_rows(
        &mut self,
        input: Arc<Relation>,
        target_fields: &[Field],
        assignments: &[(String, Expr)],
        alias: Option<&ast::TableAlias>,
        table: &QualifiedTable,
    ) -> Result<Arc<Relation>> {
        let qualifier = alias.map_or_else(|| table.table.table.clone(), |alias| identifier(&alias.name).normalized());
        let mut output: Vec<_> = target_fields.iter()
            .filter(|field| !assignments.iter().any(|(name, _)| *name == field.name))
            .map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
            .collect();
        let mut evaluated = Vec::with_capacity(assignments.len());
        let mut differences = Vec::with_capacity(assignments.len());
        for (name, expression) in assignments {
            let (named, diff, projected) = self.build_updated_assignment(name, expression, target_fields, &qualifier)?;
            differences.push(diff);
            evaluated.push(named);
            output.push(projected);
        }
        let evaluated = Arc::new(input.extend(evaluated)?);
        let differs = combine_update_differences(differences);
        let changed = Arc::new(evaluated.filter(differs)?);
        Ok(Arc::new(changed.project(output)?))
    }

    fn build_updated_assignment(
        &mut self,
        name: &str,
        expression: &Expr,
        target_fields: &[Field],
        qualifier: &str,
    ) -> Result<(NamedExpr, Expr, NamedExpr)> {
        let prior = target_fields.iter().find(|field| field.name == name);
        let mut field = self.expressions.ids.field(name.to_owned(), Some(qualifier.to_owned()), expression.data_type())?;
        if let Some(prior) = prior {
            field.qualifier = prior.qualifier.clone();
        }
        let prior_expr = prior.map_or(Expr::Literal(Value::Null), Field::expression);
        let diff = Expr::unary(UnaryOp::Not, Expr::call(ScalarId::SameValue, vec![field.expression(), prior_expr])?);
        let named = NamedExpr { field: field.clone(), expr: expression.clone() };
        let projected = NamedExpr { field: field.clone(), expr: field.expression() };
        Ok((named, diff, projected))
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
        if !bind_step::record_rows_temporal_valid(
            patch,
            system_time == TemporalFilter::Default,
            clamp,
            valid_time == TemporalFilter::Default,
            matches!(valid_time, TemporalFilter::FromTo { .. }),
        ) {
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
            check_insert_values_widths(values, &names)?;
        }
        let mut input = self.query_binder().query(source)?;
        if !bind_step::insert_schema_width_matches(expected, input.schema().len()) {
            return Err(InsertRowsError::Projection {
                expected,
                given: vec![input.schema().len()],
                declares_id: false,
            });
        }
        if expected != 0 {
            if names.iter().collect::<BTreeSet<_>>().len() != names.len() {
                return Err(error("INSERT repeats a column").into());
            }
            input = self.query_binder().rename(input, None, Some(names))?;
        }
        Ok(InsertRows { table, input })
    }

    fn validate_insert_columns(&mut self, input: &Relation) -> Result<()> {
        for name in input.schema().fields().iter().map(|field| field.name.as_str()) {
            if rtdb_storage_encoding::id::reserved_column(&name) && !["_id", "_valid_from", "_valid_to"].contains(&name) {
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
        && crate::types::numeric_shape(number) == crate::sql_step::NumericShape::Integer
    {
        return number
            .parse::<usize>()
            .ok()
            .and_then(bind_step::ordinal_one_based_to_zero_based)
            .map(Some)
            .ok_or_else(|| error("SQL column positions start at one"));
    }
    Ok(None)
}

fn validate_create_column(col: &ast::ColumnDef, name: &str, duplicate: bool, keyed: bool) -> Result<()> {
    match bind_step::create_table_column_verdict(
        col.nullable,
        keyed,
        name == "_id",
        duplicate,
        rtdb_storage_encoding::id::reserved_column(&name),
    ) {
        bind_step::CreateColumnVerdict::Valid => Ok(()),
        bind_step::CreateColumnVerdict::NullableKey => Err(error("A PRIMARY KEY column cannot be nullable")),
        bind_step::CreateColumnVerdict::NotNullUnsupported => {
            Err(error("CREATE TABLE does not support NOT NULL column constraints"))
        }
        bind_step::CreateColumnVerdict::DuplicateColumn => Err(error("CREATE TABLE repeats a column")),
        bind_step::CreateColumnVerdict::InternalColumn => Err(error("CREATE TABLE cannot declare internal columns")),
    }
}

fn bind_primary_key(
    key: Vec<String>, declared: &BTreeSet<String>, placement: Option<&str>, columns: &mut Vec<(String, LogicalType)>,
) -> Result<Vec<String>> {
    use bind_step::PrimaryKey;
    let valid = rtdb_schema_vocab::primary_key::valid(&key, |column| declared.contains(column));
    let id_only = key == ["_id"];
    let covers = placement.is_none_or(|column| key.first().is_some_and(|name| name == column));
    match bind_step::primary_key_step(key, valid, id_only, declared.contains("_id"), covers) {
        PrimaryKey::NativeId => Ok(Vec::new()),
        PrimaryKey::Derived(key) => {
            columns.push(("_id".into(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Utf8)));
            Ok(key)
        }
        PrimaryKey::InvalidColumns => Err(error("PRIMARY KEY requires distinct declared columns")),
        PrimaryKey::ConflictingId => Err(error("The declared PRIMARY KEY supplies _id")),
        PrimaryKey::UnkeyedPlacement => Err(error("The partition column must lead the PRIMARY KEY")),
    }
}

fn bind_table_placement(spec: Option<&ast::PlacementSpec>) -> Result<rtdb_storage_encoding::id::PlacementClass> {
    let placement = match spec {
        None => rtdb_storage_encoding::id::PlacementClass::Home,
        Some(ast::PlacementSpec::PartitionBy { column }) => {
            rtdb_storage_encoding::id::PlacementClass::PartitionBy { column: identifier(column).normalized() }
        }
        Some(ast::PlacementSpec::Group { name, column }) => rtdb_storage_encoding::id::PlacementClass::Group {
            name: identifier(name).normalized(),
            column: identifier(column).normalized(),
        },
    };
    placement.validate()?;
    Ok(placement)
}

fn collect_index_column_names(columns: &[ast::Expr]) -> Result<Vec<String>> {
    columns
        .iter()
        .map(|e| match &e.kind {
            ast::ExprKind::Ident(id) => Ok(identifier(id).normalized()),
            _ => Err(error("Index columns must be column names")),
        })
        .collect()
}

fn bind_ordered_index(
    name: String,
    table: QualifiedTable,
    col_names: Vec<String>,
    idx: &ast::CreateIndex,
) -> Result<Statement> {
    if !idx.partition_by.is_empty() || !idx.options.is_empty() {
        return Err(error("CREATE INDEX does not accept PARTITION BY or WITH options"));
    }
    if col_names.iter().collect::<BTreeSet<_>>().len() != col_names.len() {
        return Err(error("CREATE INDEX repeats a column"));
    }
    if col_names.iter().any(|c| rtdb_storage_encoding::id::reserved_column(&c) && c != "_id") {
        return Err(error("CREATE INDEX cannot index internal columns"));
    }
    Ok(Statement::Ddl(Ddl::CreateOrderedIndex {
        name,
        table,
        columns: col_names,
        if_not_exists: idx.if_not_exists,
    }))
}

fn bind_search_index(
    name: String,
    table: QualifiedTable,
    col_names: Vec<String>,
    idx: &ast::CreateIndex,
) -> Result<Statement> {
    validate_search_index_columns(&col_names, !idx.partition_by.is_empty())?;
    let (analyzer, history) = parse_search_index_options(&idx.options)?;
    Ok(Statement::Ddl(Ddl::CreateSearchIndex {
        name,
        table,
        columns: col_names,
        analyzer,
        history,
        if_not_exists: idx.if_not_exists,
    }))
}

fn validate_search_index_columns(col_names: &[String], has_partition_by: bool) -> Result<()> {
    if has_partition_by {
        return Err(error("CREATE SEARCH INDEX does not accept PARTITION BY"));
    }
    if col_names.iter().collect::<BTreeSet<_>>().len() != col_names.len() {
        return Err(error("CREATE SEARCH INDEX repeats a column"));
    }
    if col_names.iter().any(|c| rtdb_storage_encoding::id::reserved_column(&c)) {
        return Err(error("CREATE SEARCH INDEX cannot index internal columns"));
    }
    Ok(())
}

fn parse_search_index_options(options: &[(ast::Ident, ast::Literal)]) -> Result<(rtdb_text::Analyzer, bool)> {
    let (mut history, mut analyzer) = (None, None);
    for (k, v) in options {
        apply_search_index_option(&k.normalized(), v, &mut history, &mut analyzer)?;
    }
    Ok((analyzer.unwrap_or_default(), history.unwrap_or(true)))
}

fn apply_search_index_option(
    key: &str,
    value: &ast::Literal,
    history: &mut Option<bool>,
    analyzer: &mut Option<rtdb_text::Analyzer>,
) -> Result<()> {
    match key {
        "history" if history.is_none() => match value {
            ast::Literal::Bool(b) => { *history = Some(*b); Ok(()) }
            _ => Err(error("Expected TRUE or FALSE for history")),
        },
        "analyzer" if analyzer.is_none() => match value {
            ast::Literal::String(s) => { *analyzer = Some(rtdb_text::Analyzer::require(s)?); Ok(()) }
            _ => Err(error("Expected a quoted analyzer name")),
        },
        _ => Err(error("Search index options are history and analyzer, each given once")),
    }
}

fn bind_vector_index(
    name: String,
    table: QualifiedTable,
    col_names: Vec<String>,
    idx: &ast::CreateIndex,
) -> Result<Statement> {
    let partition: Vec<_> = idx.partition_by.iter().map(|p| identifier(p).normalized()).collect();
    let col_internal = col_names.first().is_some_and(|c| rtdb_storage_encoding::id::reserved_column(&c));
    let part_internal = partition.iter().any(|p| rtdb_storage_encoding::id::reserved_column(&p));
    let part_dup = partition.iter().collect::<BTreeSet<_>>().len() != partition.len();
    let part_has_col = col_names.first().is_some_and(|c| partition.contains(c));
    check_vector_index_columns(col_names.len(), col_internal, part_internal, part_dup, part_has_col)?;
    let [column] = col_names.as_slice() else {
        return Err(error("CREATE VECTOR INDEX requires exactly one vector column"));
    };
    let (dimensions, method, recall) = parse_vector_index_options(&idx.options)?;
    Ok(Statement::Ddl(Ddl::CreateVectorIndex {
        name,
        table,
        column: column.clone(),
        partition,
        dimensions,
        method,
        recall,
        if_not_exists: idx.if_not_exists,
    }))
}

fn check_vector_index_columns(
    col_count: usize,
    col_internal: bool,
    part_internal: bool,
    part_dup: bool,
    part_has_col: bool,
) -> Result<()> {
    match bind_step::vector_index_columns_verdict(col_count, col_internal, part_internal, part_dup, part_has_col) {
        bind_step::VectorIndexColsVerdict::Valid => Ok(()),
        bind_step::VectorIndexColsVerdict::RequiresSingleColumn => {
            Err(error("CREATE VECTOR INDEX requires exactly one vector column"))
        }
        bind_step::VectorIndexColsVerdict::InternalColumn => {
            Err(error("CREATE VECTOR INDEX cannot index internal columns"))
        }
        bind_step::VectorIndexColsVerdict::InvalidPartitionColumns => {
            Err(error("CREATE VECTOR INDEX requires distinct partition columns other than the vector column"))
        }
    }
}

fn parse_vector_index_options(options: &[(ast::Ident, ast::Literal)]) -> Result<(i64, String, f64)> {
    let (mut dimensions, mut method, mut recall) = (None, None, None);
    for (k, v) in options {
        apply_vector_index_option(&k.normalized(), v, &mut dimensions, &mut method, &mut recall)?;
    }
    let (Some(dimensions), Some(method), Some(recall)) = (dimensions, method, recall) else {
        return Err(error("A vector index requires dimensions, method and recall"));
    };
    Ok((dimensions, method, recall))
}

fn apply_vector_index_option(
    key: &str,
    value: &ast::Literal,
    dimensions: &mut Option<i64>,
    method: &mut Option<String>,
    recall: &mut Option<f64>,
) -> Result<()> {
    match key {
        "dimensions" if dimensions.is_none() => { *dimensions = Some(parse_vector_dimensions(value)?); Ok(()) }
        "method" if method.is_none() => match value {
            ast::Literal::String(s) => { *method = Some(s.clone()); Ok(()) }
            _ => Err(error("The approximate method is a string")),
        },
        "recall" if recall.is_none() => { *recall = Some(parse_vector_recall(value)?); Ok(()) }
        _ => Err(error("The vector index options are dimensions, method and recall, each once")),
    }
}

fn parse_vector_dimensions(value: &ast::Literal) -> Result<i64> {
    let ast::Literal::Number(n) = value else {
        return Err(error("Vector dimensions are a positive integer"));
    };
    n.parse::<i64>()
        .ok()
        .filter(|d| bind_step::vector_index_dimensions_valid(*d))
        .ok_or_else(|| error("Vector dimensions are a positive integer"))
}

fn parse_vector_recall(value: &ast::Literal) -> Result<f64> {
    let ast::Literal::Number(n) = value else {
        return Err(error("The recall target is a number in (0, 1]"));
    };
    n.parse::<f64>()
        .ok()
        .filter(|r| r.is_finite() && *r > 0.0 && *r <= 1.0)
        .ok_or_else(|| error("The recall target is a number in (0, 1]"))
}

fn combine_update_differences(differences: Vec<Expr>) -> Expr {
    differences
        .into_iter()
        .reduce(|left, right| Expr::binary(BinaryOp::Or, left, right))
        .unwrap_or(Expr::Literal(Value::Bool(false)))
}

fn check_insert_values_widths(
    values: &ast::Values,
    names: &[String],
) -> std::result::Result<(), InsertRowsError> {
    let expected = names.len();
    if !bind_step::insert_values_has_columns(expected) {
        return Err(PlanningDiagnostic::new("INSERT with VALUES needs column name list")
            .into_anomaly([insert_missing_id()])
            .into());
    }
    let given: Vec<_> = values
        .rows
        .iter()
        .map(|row| row.exprs().len())
        .filter(|width| *width != expected)
        .collect();
    if !given.is_empty() {
        let declares_id = names.iter().any(|name| name == "_id");
        return Err(InsertRowsError::Projection { expected, given, declares_id });
    }
    Ok(())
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
