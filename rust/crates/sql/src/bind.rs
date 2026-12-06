use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_plan::*;
use {rtdb_value::{error::{Anomaly, AnomalyKind, Result}, logical::LogicalType, id::TableRef, value::Value}, rtdb_budget::memory::MemoryBudget};
use sqlparser::ast as ast;

use crate::PrepareOptions;
use crate::expression::{ExpressionBinder, ExpressionState};
use crate::parse::{ParsedStatement, Syntax, TemporalClause};
use crate::planning_diagnostic::PlanningDiagnostic;

mod query;

use self::query::{QueryBinder, QueryBindings};

#[derive(Clone, Copy, Debug)]
pub(crate) enum FormAllocation<'a> { Tracked(&'a Arc<MemoryBudget>), Untracked }
impl<'a> FormAllocation<'a> {
    pub(crate) fn memory(self) -> Option<&'a Arc<MemoryBudget>> {
        match self { Self::Tracked(memory) => Some(memory), Self::Untracked => None }
    }
    pub(crate) fn literal(self, value: &Value) -> Result<RegexForm> {
        let mut builder = match self { Self::Tracked(memory) => RegexFormBuilder::new_in(memory), Self::Untracked => RegexFormBuilder::new_untracked() };
        builder.literal(value)?;
        builder.finish()
    }
    pub(crate) fn query(self, form: &rtdb_xtql::Edn) -> Result<rtdb_xtql::Query> {
        match self { Self::Tracked(memory) => rtdb_xtql::parse_query_in(form, memory), Self::Untracked => rtdb_xtql::parse_query(form) }
    }
    pub(crate) fn compile_query(self, query: &rtdb_xtql::Query, catalog: &dyn Catalog, binder: &mut Binder, next: &mut usize, arguments: &[(usize, LogicalType)], timezone: &str) -> Result<Arc<Relation>> {
        match self { Self::Tracked(memory) => rtdb_xtql::compile_query_in(query, catalog, binder, next, arguments, timezone, memory), Self::Untracked => rtdb_xtql::compile_query(query, catalog, binder, next, arguments, timezone) }
    }
}

/// What one statement is bound against, fixed for the whole bind.
#[derive(Clone, Copy)]
struct BindInput<'a> {
    forms: FormAllocation<'a>,
    is_explain_plan: bool,
    source: &'a str,
    catalog: &'a dyn Catalog,
    options: &'a PrepareOptions,
    cast_timezone: Option<&'a str>,
    temporal: &'a [TemporalClause],
    inline_xtql: &'a [crate::inline_xtql::InlineXtql],
    wildcard_renames: &'a [crate::wildcard::WildcardRename],
    period_columns: &'a BTreeSet<String>,
}

impl<'a> BindInput<'a> {
    fn expression_state(&self, next_parameter: usize) -> ExpressionState<'a> {
        ExpressionState::new(self.source, self.forms, self.cast_timezone, self.options, self.temporal, next_parameter)
    }
}

struct StatementBinder<'bind, 'input> {
    input: BindInput<'input>,
    queries: &'bind mut QueryBindings<'input>,
    expressions: &'bind mut ExpressionState<'input>,
}

pub(crate) fn control_expression(source: &str, expression: &ast::Expr, options: &PrepareOptions, forms: FormAllocation<'_>) -> Result<Expr> {
    struct ScalarCatalog;
    impl Catalog for ScalarCatalog {
        fn default_database(&self) -> &str { "xtdb" }
        fn databases(&self) -> BTreeSet<String> { BTreeSet::new() }
        fn table(&self, _: &QualifiedTable) -> Result<Option<TableBinding>> { Err(error("Control expression cannot read a table")) }
        fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Err(error("Control expression cannot read a table")) }
    }
    let period_columns = BTreeSet::new();
    let input = BindInput { forms, is_explain_plan: false, source, catalog: &ScalarCatalog, options, cast_timezone: None, temporal: &[], inline_xtql: &[], wildcard_renames: &[], period_columns: &period_columns };
    let mut queries = QueryBindings::new(input);
    let mut expressions = input.expression_state(0);
    expressions.literals.admit_expression_literals(expression)?;
    let expression = ExpressionBinder::new(&mut expressions, &mut queries)
        .expr(expression, &Schema::default(), &BTreeMap::new())?;
    expressions.literals.check()?;
    Ok(expression)
}

pub(crate) fn bind<'input>(
    parsed: impl Borrow<ParsedStatement<'input>>, catalog: &dyn Catalog, options: &PrepareOptions, forms: FormAllocation<'_>,
) -> Result<PreparedStatement> {
    let source = parsed.borrow().source();
    bind_using(parsed, catalog, options, forms, |context, statement, settings| {
        let statement = context.statement(statement).and_then(|statement| {
            context.queries.check_temporal_clauses()?;
            Ok(statement)
        });
        Ok(PreparedStatement {
            statement: context.check_bound(statement)?,
            parameter_types: context.expressions.ids.parameter_types().clone(),
            source: source.to_owned(),
            notices: context.expressions.report.take_notices(),
            settings,
        })
    })
}

/// Whether `parsed` is a statement `bind_static_document_source` binds at all: records, or an INSERT of plain VALUES with named columns.
/// Any other statement has no static source, whatever the catalog and options.
pub(crate) fn has_static_document_shape(parsed: &ParsedStatement<'_>) -> bool {
    match &parsed.tree.statement {
        Syntax::Records { .. } => true,
        Syntax::Standard(ast::Statement::Insert(insert)) => !insert.columns.is_empty() && insert.source.as_ref().is_some_and(|query|
            matches!(query.body.as_ref(), ast::SetExpr::Values(_)) && query.with.is_none() && query.order_by.is_none() && query.limit_clause.is_none()),
        _ => false,
    }
}

pub(crate) fn bind_static_document_source(
    parsed: ParsedStatement<'_>,
    catalog: &dyn Catalog,
    options: &PrepareOptions,
) -> Result<Option<crate::StaticMutation>> {
    use crate::{StaticMutation, StaticMutationKind};
    if !has_static_document_shape(&parsed) { return Ok(None); }
    let forms = parsed.forms;
    bind_using(parsed, catalog, options, forms, |context, statement, _settings| {
        if context.expressions.literals.has_errors() { return Ok(None); }
        let result = match statement {
            Syntax::Records { patch, table, columns, records } => context.record_rows(*patch, table, columns, records).map(Some),
            Syntax::Standard(ast::Statement::Insert(insert)) => {
                match context.insert_rows(insert) {
                    Ok(InsertRows { table, input }) => Ok(Some(StaticMutation { table, input, kind: StaticMutationKind::Put })),
                    Err(InsertRowsError::Projection { .. }) => Ok(None),
                    Err(InsertRowsError::Other(error)) => Err(error),
                }
            }
            _ => return Ok(None),
        }.and_then(|mutation| {
            if mutation.is_some() { context.queries.check_temporal_clauses()?; }
            Ok(mutation)
        });
        context.check_bound(result)
    })
}

fn bind_using<'input, T>(
    parsed: impl Borrow<ParsedStatement<'input>>,
    catalog: &dyn Catalog,
    options: &PrepareOptions,
    forms: FormAllocation<'_>,
    bind: impl FnOnce(&mut StatementBinder<'_, '_>, &Syntax, QuerySettings) -> Result<T>,
) -> Result<T> {
    let syntax = parsed.borrow();
    let (input, span) = (syntax.source.input, syntax.span);
    let result = bind_parsed(syntax, catalog, options, forms, bind);
    // Consuming binds release inline syntax charges before admitting a grammar report.
    drop(parsed);
    result.map_err(|error| grammar_report(error, input, span, forms))
}

/// Replaces a binder-detected grammar rejection with the reference listener's report when the ported grammar produces one.
/// The statement keeps its line and column: text before it is blanked rather than removed.
fn grammar_report(error: Anomaly, input: &str, span: SourceSpan, forms: FormAllocation<'_>) -> Anomaly {
    if !is_grammar_rejection(&error) { return error; }
    let mut source: String = input[..span.start].chars().map(|ch| if matches!(ch, '\n' | '\r') { ch } else { ' ' }).collect();
    source.push_str(&input[span.start..span.end]);
    let untracked;
    let memory = match forms.memory() {
        Some(memory) => memory,
        None => { untracked = MemoryBudget::new(usize::MAX); &untracked }
    };
    match crate::parser::statement_syntax_diagnostic(&source, &error, memory) {
        Ok(Some(report)) => report.anomaly().clone(),
        Ok(None) => error,
        Err(admission) => admission,
    }
}

fn bind_parsed<T>(
    parsed: &ParsedStatement<'_>,
    catalog: &dyn Catalog,
    options: &PrepareOptions,
    forms: FormAllocation<'_>,
    bind: impl FnOnce(&mut StatementBinder<'_, '_>, &Syntax, QuerySettings) -> Result<T>,
) -> Result<T> {
    let next_parameter = parsed.parameter_count();
    let crate::parse::StatementTree { statement, temporal, period_columns, settings, wildcard_renames, .. } = parsed.tree.as_ref();
    let scoped_catalog = TransactionCatalog(catalog);
    let catalog: &dyn Catalog = if matches!(statement, Syntax::Records { .. } | Syntax::CreateTable { .. } | Syntax::CreateSearchIndex { .. } | Syntax::DropSearchIndex { .. } | Syntax::CreateOrderedIndex { .. } | Syntax::DropOrderedIndex { .. } | Syntax::CreateVectorIndex { .. } | Syntax::DropVectorIndex { .. } | Syntax::GrantRole { .. } | Syntax::Erase(_) | Syntax::Assert(_, _) | Syntax::Standard(ast::Statement::Insert(_) | ast::Statement::Update(_) | ast::Statement::Delete(_))) { &scoped_catalog } else { catalog };
    let is_explain_plan = matches!(statement, Syntax::Standard(ast::Statement::Explain { analyze: false, .. }));
    let input = BindInput { forms, is_explain_plan, source: parsed.source.input, catalog, options, cast_timezone: Some(&options.default_timezone), temporal, inline_xtql: &parsed.inline_xtql, wildcard_renames, period_columns };
    let mut queries = QueryBindings::new(input);
    let mut expressions = input.expression_state(next_parameter);
    let mut context = StatementBinder { input, queries: &mut queries, expressions: &mut expressions };
    let (settings, defaults) = settings.bind(&mut context.expression_binder())?;
    context.queries.set_temporal_defaults(defaults);
    context.expressions.literals.admit_statement_literals(statement)?;
    bind(&mut context, statement, settings)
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
    fn from(error: Anomaly) -> Self { Self::Other(error) }
}

fn insert_missing_id() -> PlanningDiagnostic {
    PlanningDiagnostic::new("INSERT does not contain mandatory _id column")
}

struct TransactionCatalog<'a>(&'a dyn Catalog);

impl Catalog for TransactionCatalog<'_> {
    fn default_database(&self) -> &str { self.0.default_database() }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from([self.default_database().to_owned()]) }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        if name.database != self.default_database() { return Ok(None); }
        self.0.table(name)
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        if database != self.default_database() { return Ok(Vec::new()); }
        self.0.tables(database)
    }
    fn transaction_scoped(&self) -> bool { true }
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

    fn statement(&mut self, statement: &Syntax) -> Result<Statement> {
        match statement {
            Syntax::Standard(statement) => self.standard(statement),
            Syntax::Erase(delete) => self.delete(delete, true),
            Syntax::CreateTable { table, columns, placement } => {
                let mut seen = BTreeSet::new();
                let columns = columns.iter().map(|(name, ty)| {
                    let name = name.normalized();
                    if !seen.insert(name.clone()) { return Err(error("CREATE TABLE repeats a column")); }
                    if name.starts_with('_') && name != "_id" { return Err(error("CREATE TABLE cannot declare internal columns")); }
                    let ty = ty.as_ref().map(crate::types::data_type).transpose()?.map_or(LogicalType::Nothing, LogicalType::maybe);
                    Ok((name, ty))
                }).collect::<Result<_>>()?;
                let placement = match placement {
                    None => rtdb_value::id::PlacementClass::Home,
                    Some((column, None)) => rtdb_value::id::PlacementClass::PlaceBy { column: column.normalized() },
                    Some((column, Some(group))) =>
                        rtdb_value::id::PlacementClass::Group { name: group.normalized(), column: column.normalized() },
                };
                placement.validate()?;
                Ok(Statement::Dml(Dml::CreateTable { table: self.target(table)?, columns, placement }))
            }
            Syntax::GrantRole { user, role, revoke } => Ok(Statement::Dml(Dml::GrantRole { user: user.normalized(), role: role.normalized(), revoke: *revoke })),
            Syntax::CreateSearchIndex { name, table, columns, analyzer, history, if_not_exists } => {
                let columns: Vec<_> = columns.iter().map(Identifier::normalized).collect();
                if columns.iter().collect::<BTreeSet<_>>().len() != columns.len() { return Err(error("CREATE SEARCH INDEX repeats a column")); }
                if columns.iter().any(|name| name.starts_with('_')) { return Err(error("CREATE SEARCH INDEX cannot index internal columns")); }
                Ok(Statement::Dml(Dml::CreateSearchIndex { name: name.normalized(), table: self.target(table)?, columns, analyzer: *analyzer, history: *history, if_not_exists: *if_not_exists }))
            }
            Syntax::DropSearchIndex { name } => Ok(Statement::Dml(Dml::DropSearchIndex { name: name.normalized() })),
            Syntax::CreateOrderedIndex { name, table, columns, if_not_exists } => {
                let columns: Vec<_> = columns.iter().map(Identifier::normalized).collect();
                if columns.iter().collect::<BTreeSet<_>>().len() != columns.len() { return Err(error("CREATE INDEX repeats a column")); }
                if columns.iter().any(|name| name.starts_with('_') && name != "_id") { return Err(error("CREATE INDEX cannot index internal columns")); }
                Ok(Statement::Dml(Dml::CreateOrderedIndex { name: name.normalized(), table: self.target(table)?, columns, if_not_exists: *if_not_exists }))
            }
            Syntax::DropOrderedIndex { name } => Ok(Statement::Dml(Dml::DropOrderedIndex { name: name.normalized() })),
            Syntax::CreateVectorIndex { name, table, column, partition, dimensions, method, recall, if_not_exists } => {
                let column = column.normalized();
                let partition: Vec<_> = partition.iter().map(Identifier::normalized).collect();
                if column.starts_with('_') || partition.iter().any(|name| name.starts_with('_')) { return Err(error("CREATE VECTOR INDEX cannot index internal columns")); }
                if partition.iter().collect::<BTreeSet<_>>().len() != partition.len() || partition.contains(&column) {
                    return Err(error("CREATE VECTOR INDEX requires distinct partition columns other than the vector column"));
                }
                Ok(Statement::Dml(Dml::CreateVectorIndex { name: name.normalized(), table: self.target(table)?, column, partition,
                    dimensions: *dimensions, method: method.clone(), recall: *recall, if_not_exists: *if_not_exists }))
            }
            Syntax::DropVectorIndex { name } => Ok(Statement::Dml(Dml::DropVectorIndex { name: name.normalized() })),
            Syntax::Records { patch, table, columns, records } => {
                use crate::{StaticMutation, StaticMutationKind};
                let StaticMutation { table, input, kind } = self.record_rows(*patch, table, columns, records)?;
                Ok(Statement::Dml(match kind {
                    StaticMutationKind::Put => {
                        self.validate_insert_columns(&input)?;
                        Dml::Insert { table, input }
                    }
                    StaticMutationKind::Patch(valid_time) => {
                        if !input.schema().fields().iter().any(|field| field.name == "_id") {
                            return Err(error("RECORDS requires an _id column"));
                        }
                        let forbidden: Vec<_> = input.schema().fields().iter().map(|field| field.name.as_str())
                            .filter(|name| name.starts_with('_') && *name != "_id").collect();
                        if !forbidden.is_empty() {
                            return Err(self.expressions.report.failure(PlanningDiagnostic::new(format!("Cannot PATCH ({}) column", forbidden.join(" ")))));
                        }
                        Dml::Patch { table, input, valid_time }
                    }
                }))
            }
            Syntax::Control(control) => self.control(control),
            Syntax::Assert(expression, message) => {
                let mut input = Arc::new(Relation::unit());
                let predicate = self.expression_binder().relational_expr(expression, &mut input, &BTreeMap::new())?;
                Ok(Statement::Dml(Dml::Assert { input: Arc::new(input.filter(predicate)?), message: message.clone() }))
            }
        }
    }

    fn control(&mut self, syntax: &ControlStatement<ast::Expr>) -> Result<Statement> {
        let control = crate::control::bind_control_expressions(syntax.clone(), self.input.source, self.input.options, self.input.forms)?;
        for expression in control.expressions() {
            expression.visit(&mut |expression| {
                if let Expr::Parameter { index, data_type } = expression {
                    self.expressions.ids.parameter(*index, data_type.clone());
                }
            });
        }
        Ok(match control {
            ControlStatement::Begin(ref options) if options.timezone.is_none() => {
                let access_mode = match &options.access {
                    None => None,
                    Some(ControlAccessOptions::ReadOnly(options)) if *options == ReadOnlyOptions::default() => Some(AccessMode::ReadOnly),
                    Some(ControlAccessOptions::ReadWrite(options)) if *options == ReadWriteOptions::default() => Some(AccessMode::ReadWrite),
                    _ => return Ok(Statement::Control(Box::new(control))),
                };
                Statement::Begin { access_mode }
            }
            ControlStatement::Commit(None) => Statement::Commit,
            ControlStatement::Rollback => Statement::Rollback,
            ControlStatement::SetParameter { name, value } => Statement::Set {
                name: vec![Identifier { quoted: name.contains('-'), text: name }], value, local: false,
            },
            ControlStatement::Show { name } => Statement::Show {
                name: vec![Identifier { quoted: name.contains('-'), text: name }],
            },
            _ => Statement::Control(Box::new(control)),
        })
    }

    fn record_rows(&mut self, patch: bool, table: &ast::ObjectName, columns: &[ast::Ident], records: &[ast::Expr]) -> Result<crate::StaticMutation> {
        let columns = columns.iter().map(|column| identifier(column).normalized()).collect::<Vec<_>>();
        if columns.iter().collect::<BTreeSet<_>>().len() != columns.len() { return Err(error("INSERT repeats a column")); }
        let input = self.query_binder().record_values(records, columns)?;
        let target = self.target(table)?;
        let (valid_time, system_time, clamp) = self.query_binder().temporal_filters(table, patch)?;
        if system_time != TemporalFilter::Default || clamp || (!patch && valid_time != TemporalFilter::Default)
            || (patch && !matches!(valid_time, TemporalFilter::Default | TemporalFilter::FromTo { .. }))
        {
            return Err(error("Invalid temporal clause for RECORDS"));
        }
        if patch && matches!(valid_time, TemporalFilter::At(_) | TemporalFilter::Between { .. } | TemporalFilter::All) {
            return Err(grammar_rejected("PATCH valid time other than FROM/TO"));
        }
        let kind = if patch { crate::StaticMutationKind::Patch(valid_time) } else { crate::StaticMutationKind::Put };
        Ok(crate::StaticMutation { table: target, input, kind })
    }

    fn insert_rows(&mut self, insert: &ast::Insert) -> std::result::Result<InsertRows, InsertRowsError> {
        if insert.returning.is_some() { return Err(unsupported("INSERT RETURNING").into()); }
        if !insert.into || insert.has_table_keyword || insert.priority.is_some() || insert.partitioned.is_some()
            || insert.insert_alias.is_some() || insert.table_alias.is_some() || insert.settings.is_some() || insert.format_clause.is_some()
            || insert.on.is_some() || insert.overwrite || insert.ignore || insert.replace_into || insert.or.is_some() || !insert.assignments.is_empty() || insert.output.is_some()
        {
            return Err(grammar_rejected("An INSERT modifier").into());
        }
        let ast::TableObject::TableName(name) = &insert.table else { return Err(grammar_rejected("A dynamic INSERT target").into()); };
        let names = insert.columns.iter().map(|name| grammar_column_name(name, "INSERT column"))
            .collect::<Result<Vec<_>>>()?;
        let table = self.target(name)?;
        let source = insert.source.as_ref().ok_or_else(|| grammar_rejected("INSERT DEFAULT VALUES"))?;
        let expected = names.len();
        if let ast::SetExpr::Values(values) = source.body.as_ref() {
            if expected == 0 {
                return Err(PlanningDiagnostic::new("INSERT with VALUES needs column name list").into_anomaly([insert_missing_id()]).into());
            }
            let given = values.rows.iter().map(|row| row.expressions().len())
                .filter(|width| *width != expected).collect::<Vec<_>>();
            if !given.is_empty() {
                let declares_id = names.iter().any(|name| name == "_id");
                return Err(InsertRowsError::Projection { expected, given, declares_id });
            }
        }
        let mut input = self.query_binder().query(source)?;
        if expected != 0 {
            if expected != input.schema().len() {
                return Err(InsertRowsError::Projection { expected, given: vec![input.schema().len()], declares_id: false });
            }
            if names.iter().collect::<BTreeSet<_>>().len() != names.len() { return Err(error("INSERT repeats a column").into()); }
            input = self.query_binder().rename(input, None, Some(names))?;
        }
        Ok(InsertRows { table, input })
    }

    fn validate_insert_columns(&mut self, input: &Relation) -> Result<()> {
        use rtdb_value::transit_value::{TransitValue, to_json_value};
        if !input.schema().fields().iter().any(|field| field.name == "_id") {
            self.expressions.report.push(insert_missing_id());
        }
        for name in input.schema().fields().iter().map(|field| field.name.as_str()) {
            if name.starts_with('_') && !["_id", "_valid_from", "_valid_to"].contains(&name) {
                self.expressions.report.push(PlanningDiagnostic::new(format!("Cannot INSERT {name} column"))
                    .with_detail("col", to_json_value(&TransitValue::Symbol(name.into()))?));
            }
        }
        Ok(())
    }

    fn standard(&mut self, statement: &ast::Statement) -> Result<Statement> {
        Ok(match statement {
            ast::Statement::Query(query) => Statement::Query(self.query_binder().query(query)?),
            ast::Statement::Insert(insert) => {
                let InsertRows { table, input } = match self.insert_rows(insert) {
                    Ok(rows) => rows,
                    Err(InsertRowsError::Other(error)) => return Err(error),
                    Err(InsertRowsError::Projection { expected, given, declares_id }) => {
                        let mut mismatches = given.into_iter().map(|given| PlanningDiagnostic::column_count(expected, given));
                        let last = if declares_id {
                            mismatches.next_back().expect("projection rejected with a row width mismatch")
                        } else {
                            insert_missing_id()
                        };
                        self.expressions.report.extend(mismatches);
                        return Err(self.expressions.report.failure(last));
                    }
                };
                self.validate_insert_columns(&input)?;
                Statement::Dml(Dml::Insert { table, input })
            }
            ast::Statement::Update(update) => {
                if update.returning.is_some() { return Err(unsupported("UPDATE RETURNING")); }
                if update.from.is_some() || update.output.is_some() || update.or.is_some() || !update.order_by.is_empty() || update.limit.is_some() || !update.table.joins.is_empty() { return Err(grammar_rejected("UPDATE FROM, a conflict clause, a joined target or ordering")); }
                let assignments = update.assignments.iter().map(|assignment| {
                    let ast::AssignmentTarget::ColumnName(name) = &assignment.target else { return Err(grammar_rejected("A tuple assignment")); };
                    Ok((grammar_column_name(name, "UPDATE assignment target")?, &assignment.value))
                }).collect::<Result<Vec<_>>>()?;
                let mut input = self.query_binder().mutation_table(&update.table.relation, false)?;
                let (target, valid_time) = scan_target(&input)?;
                let target_columns = input.schema().fields().iter().filter(|field| !matches!(field.name.as_str(), "_valid_time" | "_system_time")).map(|field| field.id).collect();
                if let Some(predicate) = &update.selection { let predicate = self.expression_binder().relational_expr(predicate, &mut input, &BTreeMap::new())?; input = Arc::new(input.filter(predicate)?); }
                let assignments = assignments.into_iter().map(|(name, value)| {
                    if name.starts_with('_') { return Err(error(format!("Cannot UPDATE {name} column"))); }
                    Ok((name, self.expression_binder().relational_expr(value, &mut input, &BTreeMap::new())?))
                }).collect::<Result<Vec<_>>>()?;
                if assignments.iter().map(|(name, _)| name).collect::<BTreeSet<_>>().len() != assignments.len() { return Err(error("UPDATE repeats an assignment")); }
                Statement::Dml(Dml::Update { table: target, input, target_columns, assignments, valid_time })
            }
            ast::Statement::Delete(delete) => return self.delete(delete, false),
            ast::Statement::Explain { statement, analyze, describe_alias, verbose, query_plan, estimate, format, options } => {
                if *describe_alias != ast::DescribeAlias::Explain || *verbose || *query_plan || *estimate || format.is_some() || options.is_some() { return Err(grammar_rejected("An EXPLAIN option other than ANALYZE")); }
                let Statement::Query(relation) = self.standard(statement)? else { return Err(error("EXPLAIN requires a query expression")); };
                Statement::Explain { relation, mode: if *analyze { ExplainMode::Analyze } else { ExplainMode::Plan } }
            }
            ast::Statement::Copy { .. } | ast::Statement::Prepare { .. } | ast::Statement::Execute { .. } | ast::Statement::Discard { .. }
            | ast::Statement::AttachDatabase { .. } | ast::Statement::AttachDuckDBDatabase { .. } | ast::Statement::DetachDuckDBDatabase { .. }
            | ast::Statement::Set(_) | ast::Statement::ShowVariable { .. } | ast::Statement::ShowVariables { .. } => return Err(unsupported(format!("SQL statement: {statement}"))),
            _ => return Err(grammar_rejected(format!("SQL statement {statement}"))),
        })
    }

    fn delete(&mut self, delete: &ast::Delete, erase: bool) -> Result<Statement> {
        if delete.returning.is_some() { return Err(unsupported("DELETE RETURNING")); }
        if delete.using.is_some() || delete.output.is_some() || !delete.order_by.is_empty() || delete.limit.is_some() || !delete.tables.is_empty() { return Err(grammar_rejected("DELETE USING, ordering or a multi-table target")); }
        let ast::FromTable::WithFromKeyword(tables) = &delete.from else { return Err(grammar_rejected("DELETE or ERASE without FROM")); };
        if tables.len() != 1 || !tables[0].joins.is_empty() { return Err(error("DELETE and ERASE require one target table")); }
        let mut input = self.query_binder().mutation_table(&tables[0].relation, erase)?;
        let RelationNode::Scan(scan) = input.node() else { return Err(error("Mutation target must be a base table")); };
        let (target, valid_time) = (scan.table.name.clone(), scan.valid_time.clone());
        if let Some(predicate) = &delete.selection { let predicate = self.expression_binder().relational_expr(predicate, &mut input, &BTreeMap::new())?; input = Arc::new(input.filter(predicate)?); }
        Ok(Statement::Dml(if erase { Dml::Erase { table: target, input } } else { Dml::Delete { table: target, input, valid_time } }))
    }

    fn target(&self, name: &ast::ObjectName) -> Result<QualifiedTable> {
        grammar_table_name(name)?;
        let parts = identifiers(name)?.iter().map(Identifier::normalized).collect::<Vec<_>>();
        let (database, table) = match parts.as_slice() {
            [table] => (self.input.catalog.default_database().to_owned(), TableRef::new(self.input.options.search_path.first().cloned().unwrap_or_else(|| "public".into()), table)),
            [schema, table] => (self.input.catalog.default_database().to_owned(), TableRef::new(schema, table)),
            _ => return Err(grammar_rejected("A DML target name with more than two components")),
        };
        Ok(QualifiedTable { database, table })
    }
}

pub(crate) fn sort_descending(options: &ast::OrderByOptions) -> Result<bool> {
    match &options.sort { Some(ast::OrderBySort::Desc) => Ok(true), None | Some(ast::OrderBySort::Asc) => Ok(false), Some(ast::OrderBySort::Using(_)) => Err(grammar_rejected("ORDER BY USING")) }
}

pub(crate) fn identifier(identifier: &ast::Ident) -> Identifier { Identifier { text: identifier.value.clone(), quoted: identifier.quote_style.is_some() } }
pub(crate) fn identifiers(name: &ast::ObjectName) -> Result<Vec<Identifier>> { name.0.iter().map(|part| part.as_ident().map(identifier).ok_or_else(|| grammar_rejected("A computed identifier"))).collect() }
pub(crate) fn error(message: impl std::fmt::Display) -> Anomaly { Anomaly::incorrect("xtdb/sql-error", message.to_string()) }
pub(crate) fn unsupported(message: impl std::fmt::Display) -> Anomaly { Anomaly::unsupported("xtdb/sql-unsupported", message.to_string()) }

const GRAMMAR_REJECTION: &str = "Errors parsing SQL statement:\n  - ";

/// A construct the vendor parser admits but the reference `Sql.g4` grammar has no production for.
pub(crate) fn grammar_rejected(construct: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("xtdb/sql-error", format!("{GRAMMAR_REJECTION}{construct} is not part of the XTDB SQL grammar"))
        .with_kind(AnomalyKind::GrammarRejected)
}

pub(crate) fn grammar_identifier(name: &ast::Ident, position: &str) -> Result<()> {
    match name.quote_style {
        Some('"') => Ok(()),
        None if crate::parser::is_unquoted_identifier(&name.value) => Ok(()),
        _ => Err(grammar_rejected(format!("{name} as a {position}"))),
    }
}

pub(crate) fn grammar_table_name(name: &ast::ObjectName) -> Result<()> {
    name.0.iter().filter_map(ast::ObjectNamePart::as_ident)
        .try_for_each(|part| grammar_identifier(part, "table name"))
}

fn grammar_column_name(name: &ast::ObjectName, position: &str) -> Result<String> {
    Ok(identifier(grammar_column_ident(name, position)?).normalized())
}

fn grammar_column_ident<'a>(name: &'a ast::ObjectName, position: &str) -> Result<&'a ast::Ident> {
    let [part] = name.0.as_slice() else { return Err(grammar_rejected(format!("A qualified {position}"))); };
    let name = part.as_ident().ok_or_else(|| grammar_rejected(format!("A computed {position}")))?;
    grammar_identifier(name, position)?;
    Ok(name)
}

pub(crate) fn grammar_table_alias(alias: &ast::TableAlias) -> Result<()> {
    grammar_identifier(&alias.name, "table alias")?;
    for column in &alias.columns {
        if column.data_type.is_some() { return Err(grammar_rejected("Typed table alias columns")); }
        grammar_identifier(&column.name, "table alias column")?;
    }
    Ok(())
}

pub(crate) fn grammar_records(records: &[ast::Expr]) -> Result<()> {
    for record in records {
        let allowed = matches!(record, ast::Expr::Dictionary(_))
            || matches!(record, ast::Expr::Value(value) if matches!(value.value, ast::Value::Placeholder(_)));
        if !allowed { return Err(grammar_rejected("A non-record expression in RECORDS")); }
    }
    Ok(())
}

pub(crate) fn grammar_query(query: &ast::Query) -> Result<()> {
    if !query.locks.is_empty() || query.for_clause.is_some() || !query.pipe_operators.is_empty()
        || query.settings.is_some() || query.format_clause.is_some()
    {
        return Err(grammar_rejected("Query locking, an output clause, a pipe, FORMAT or SETTINGS"));
    }
    if query.fetch.as_ref().is_some_and(|fetch| fetch.percent || fetch.with_ties) {
        return Err(grammar_rejected("FETCH PERCENT or WITH TIES"));
    }
    match &query.limit_clause {
        Some(ast::LimitClause::LimitOffset { limit_by, .. }) if !limit_by.is_empty() => Err(grammar_rejected("LIMIT BY")),
        Some(ast::LimitClause::OffsetCommaLimit { .. }) => Err(grammar_rejected("Comma LIMIT syntax")),
        _ => Ok(()),
    }
}

pub(crate) fn grammar_select(select: &ast::Select) -> Result<()> {
    if select.top.is_some() || select.into.is_some() || select.qualify.is_some() || !select.lateral_views.is_empty()
        || select.prewhere.is_some() || !select.cluster_by.is_empty() || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty() || !select.connect_by.is_empty()
    {
        return Err(grammar_rejected("A dialect-specific SELECT clause"));
    }
    if matches!(&select.distinct, Some(ast::Distinct::On(_))) { return Err(grammar_rejected("DISTINCT ON")); }
    Ok(())
}

pub(crate) fn grammar_join(joined: &ast::Join) -> Result<(JoinKind, Option<&ast::JoinConstraint>)> {
    use ast::{JoinConstraint as C, JoinOperator as J};
    if joined.global { return Err(grammar_rejected("GLOBAL JOIN")); }
    let (kind, constraint) = match &joined.join_operator {
        J::Inner(constraint) | J::Join(constraint) => (JoinKind::Inner, constraint),
        J::LeftOuter(constraint) | J::Left(constraint) => (JoinKind::Left, constraint),
        J::RightOuter(constraint) | J::Right(constraint) => (JoinKind::Right, constraint),
        J::FullOuter(constraint) => (JoinKind::Full, constraint),
        J::CrossJoin(C::None) => return Ok((JoinKind::Cross, None)),
        _ => return Err(grammar_rejected("A dialect-specific join operator")),
    };
    match constraint {
        C::None => return Err(grammar_rejected("A JOIN without ON or USING")),
        C::Using(names) if names.is_empty() => return Err(grammar_rejected("An empty USING clause")),
        C::Using(names) => for name in names { grammar_column_ident(name, "USING column")?; },
        _ => (),
    }
    Ok((kind, Some(constraint)))
}

fn is_grammar_rejection(error: &Anomaly) -> bool { error.is(AnomalyKind::GrammarRejected) }

fn scan_target(input: &Relation) -> Result<(QualifiedTable, TemporalFilter)> {
    match input.node() {
        RelationNode::Scan(scan) if scan.system_time == TemporalFilter::Default => Ok((scan.table.name.clone(), scan.valid_time.clone())),
        _ => Err(error("DML requires an unmodified table scan without SYSTEM_TIME")),
    }
}

pub(crate) fn aggregate_relation(input: Arc<Relation>, groups: Vec<NamedExpr>, aggregates: Vec<AggregateExpr>) -> Result<Arc<Relation>> {
    let schema = Schema::new(groups.iter().map(|group| group.field.clone())
        .chain(aggregates.iter().map(|aggregate| aggregate.field.clone())).collect())?;
    Ok(Arc::new(Relation::new(schema, RelationNode::Aggregate { input, groups, aggregates })?))
}

pub(crate) fn ordinal(expr: &ast::Expr) -> Result<Option<usize>> {
    if let ast::Expr::Value(value) = expr {
        if let ast::Value::Number(number, _) = &value.value {
            if !number.contains(['.', 'e', 'E']) { return number.parse::<usize>().ok().and_then(|number| number.checked_sub(1)).map(Some).ok_or_else(|| error("SQL column positions start at one")); }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use crate::planning_diagnostic::stands_alone;
    use super::*;

    #[test]
    fn a_grammar_rejection_is_known_by_its_kind_not_its_message() {
        let rejected = grammar_rejected("LIMIT BY");
        assert!(is_grammar_rejection(&rejected) && stands_alone(&rejected));
        let worded_alike = error(format!("{GRAMMAR_REJECTION}LIMIT BY is not part of the XTDB SQL grammar"));
        assert!(!is_grammar_rejection(&worded_alike) && !stands_alone(&worded_alike));
    }

    #[test]
    fn limits_stand_alone_but_a_missing_table_joins_the_planning_report() {
        assert!(stands_alone(&Anomaly::incorrect("rtdb/type-size", "too big").with_kind(AnomalyKind::ProgramLimitExceeded)));
        assert!(!stands_alone(&rtdb_plan::table_not_found("Table not found: t")));
    }
}
