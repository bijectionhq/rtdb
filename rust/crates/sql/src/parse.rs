use std::collections::BTreeSet;
use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{EmbeddedLanguage, EmbeddedQuery, QuerySettings, SettingValue, SourceSpan};
use rtdb_sql_syntax::{Lexer, ParseBudget, ParseError, Punct, Span, Token, TokenKind, ast, parse_tokens_statement};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::value::Value};

use crate::parse_step::{
    self, EmptyTokensAction, ParamAllocStep, ProjectionOrder, RankedTable, XtqlArityVerdict,
};
use crate::syntax_walk::{SyntaxReader, read_statement};

#[derive(Clone, Debug)]
pub(crate) struct InlineXtql {
    pub span: Span,
    pub query: Arc<dyn EmbeddedQuery>,
    pub parameters: Vec<usize>,
    _metadata: Arc<MemoryReservation>,
}

impl InlineXtql {
    pub fn error(&self, error: Anomaly) -> Anomaly {
        located(error, self.span)
    }
}

#[derive(Clone, Debug)]
pub struct ParsedStatement<'input> {
    pub span: SourceSpan,
    pub(crate) source: StatementSource<'input>,
    pub(crate) tree: Arc<StatementTree<()>>,
    pub(crate) memory: Arc<MemoryBudget>,
    parameter_count: usize,
    pub(crate) inline_xtql: Vec<InlineXtql>,
}

/// Resolved read syntax for a complete SQL input with its original coordinates.
pub struct CachedReadSyntax {
    source: String,
    span: SourceSpan,
    tree: Arc<StatementTree<()>>,
    parameter_count: usize,
    _reservation: Arc<MemoryReservation>,
}

impl CachedReadSyntax {
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Borrows cached syntax while binding metadata is charged to the reached budget.
    pub fn parsed_in<'a>(&'a self, memory: &Arc<MemoryBudget>) -> ParsedStatement<'a> {
        ParsedStatement {
            span: self.span,
            source: StatementSource::full(&self.source),
            tree: Arc::clone(&self.tree),
            memory: Arc::clone(memory),
            parameter_count: self.parameter_count,
            inline_xtql: Vec::new(),
        }
    }
}

/// A complete SQL syntax tree with pending argument assignments and embedded XTQL text.
#[derive(Clone, Debug)]
pub struct StatementSyntax<'input> {
    syntax: DeferredStatementSyntax<'input>,
    memory: Arc<MemoryBudget>,
}

/// Statement syntax whose operands will be resolved in a later preparation context.
#[derive(Clone, Debug)]
pub struct DeferredStatementSyntax<'input> {
    span: SourceSpan,
    tree: StatementTree<StatementSource<'input>>,
}

#[derive(Debug)]
pub(super) struct RetainedStatementSyntax {
    span: SourceSpan,
    tree: StatementTree<SourceSpan>,
}

/// A sequence of syntax trees from one complete SQL input.
#[derive(Debug)]
pub struct StatementSyntaxBatch<'input> {
    source: &'input str,
    memory: Arc<MemoryBudget>,
    statements: Vec<StatementSyntax<'input>>,
}

impl<'input> StatementSyntaxBatch<'input> {
    pub fn source(&self) -> &'input str {
        self.source
    }

    pub fn row_use(&self) -> RowUse {
        self.statements.iter().map(|statement| statement.syntax.tree.row_use()).fold(RowUse::default(), RowUse::and)
    }

    pub fn resolve_in(self, embedded: &dyn EmbeddedLanguage, memory: &Arc<MemoryBudget>) -> Result<Vec<ParsedStatement<'input>>> {
        let _recheck = rtdb_buggify::buggify!("sql.parse.recheck_syntax_budget", 100_000);
        require_syntax_budget(&self.memory, memory)?;
        self.resolve(embedded)
    }

    fn resolve(self, embedded: &dyn EmbeddedLanguage) -> Result<Vec<ParsedStatement<'input>>> {
        self.into_iter().map(|statement| statement.resolve(embedded)).collect()
    }
}

impl<'input> IntoIterator for StatementSyntaxBatch<'input> {
    type Item = StatementSyntax<'input>;
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.statements.into_iter()
    }
}

impl<'input> StatementSyntax<'input> {
    pub fn resolve(self, embedded: &dyn EmbeddedLanguage) -> Result<ParsedStatement<'input>> {
        self.syntax.resolve(embedded, self.memory)
    }
}

impl<'input> DeferredStatementSyntax<'input> {
    pub fn source(&self) -> &'input str {
        self.tree.source.text()
    }

    pub fn kind(&self) -> StatementKind {
        statement_kind(&self.tree.statement)
    }

    pub(super) fn into_retained(self) -> RetainedStatementSyntax {
        let source = self.tree.source.span();
        RetainedStatementSyntax { span: self.span, tree: self.tree.with_source(source) }
    }

    pub fn resolve_in(self, embedded: &dyn EmbeddedLanguage, memory: &Arc<MemoryBudget>) -> Result<ParsedStatement<'input>> {
        self.resolve(embedded, Arc::clone(memory))
    }

    fn resolve(mut self, embedded: &dyn EmbeddedLanguage, memory: Arc<MemoryBudget>) -> Result<ParsedStatement<'input>> {
        let mut resolver = OperandResolver {
            source: self.tree.source.input,
            embedded,
            memory: &memory,
            next_anonymous: 0,
            count: 0,
            inline: Vec::new(),
        };
        resolver.visit_statement(&mut self.tree.statement)?;
        let source = self.tree.source;
        let parameter_count = resolver.count;
        let inline_xtql = resolver.inline;
        Ok(ParsedStatement {
            span: self.span,
            source,
            tree: Arc::new(self.tree.with_source(())),
            memory,
            parameter_count,
            inline_xtql,
        })
    }
}

impl RetainedStatementSyntax {
    pub(super) fn span(&self) -> SourceSpan {
        self.span
    }

    pub(super) fn with_input<'input>(&self, input: &'input str) -> DeferredStatementSyntax<'input> {
        let source = StatementSource::bounded(input, self.tree.source);
        DeferredStatementSyntax { span: self.span, tree: self.tree.clone().with_source(source) }
    }
}

fn require_syntax_budget(origin: &Arc<MemoryBudget>, memory: &Arc<MemoryBudget>) -> Result<()> {
    if !Arc::ptr_eq(origin, memory) {
        return Err(Anomaly::from_code(crate::errors::SYNTAX_BUDGET, "SQL syntax belongs to a different raw metadata budget"));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct StatementSource<'input> {
    pub(crate) input: &'input str,
    span: SourceSpan,
}

impl<'input> StatementSource<'input> {
    pub(super) fn full(input: &'input str) -> Self {
        Self { input, span: SourceSpan { start: 0, end: input.len() } }
    }

    pub(super) fn bounded(input: &'input str, span: SourceSpan) -> Self {
        Self { input, span }
    }

    pub(super) fn span(self) -> SourceSpan {
        self.span
    }

    #[allow(clippy::indexing_slicing, reason = "A span joins tokens the lexer read from `input`, or covers all of it, so it stays on character boundaries.")]
    pub(super) fn text(self) -> &'input str {
        &self.input[self.span.start..self.span.end]
    }
}

#[derive(Clone, Debug)]
pub(crate) struct StatementTree<S> {
    pub(crate) source: S,
    pub(crate) statement: ast::Statement,
    pub(crate) period_columns: BTreeSet<String>,
}

/// What statements do with rows, which decides the rights that their caller needs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowUse {
    pub erases: bool,
    /// They have an effect other than an erase.
    pub writes: bool,
    /// They read stored rows that their text and arguments do not give.
    pub reads: bool,
}

impl RowUse {
    pub fn and(self, other: Self) -> Self {
        Self { erases: self.erases || other.erases, writes: self.writes || other.writes, reads: self.reads || other.reads }
    }
}

/// Stops a walk at the first source of rows that a statement does not give itself.
struct StoredRows;

struct FindsStoredRows;

/// The ranking of stored rows that a table function of this name asks for. The rights of a statement and the binder both
/// read it here, so no function ranks stored rows without the right to read them.
pub(crate) fn ranked_table_named(name: &ast::ObjectName) -> Option<RankedTable> {
    let [ident] = name.parts.as_slice() else {
        return None;
    };
    parse_step::ranked_table_step(ident.quoted, &ident.normalized())
}

impl SyntaxReader for FindsStoredRows {
    type Stop = StoredRows;

    /// The name of a common table expression counts as a stored table.
    fn table(&mut self, table: &ast::TableFactor) -> std::result::Result<(), StoredRows> {
        match table {
            ast::TableFactor::Table { .. } => Err(StoredRows),
            ast::TableFactor::TableFunction { name, .. } if ranked_table_named(name).is_some() => Err(StoredRows),
            // The walk enters the parts of these, and reports XTQL by itself.
            ast::TableFactor::TableFunction { .. }
            | ast::TableFactor::Derived { .. }
            | ast::TableFactor::Unnest { .. }
            | ast::TableFactor::ExpressionDerived { .. }
            | ast::TableFactor::NestedJoin { .. }
            | ast::TableFactor::Xtql { .. } => Ok(()),
        }
    }

    fn xtql(&mut self) -> std::result::Result<(), StoredRows> {
        Err(StoredRows)
    }
}

impl<S> StatementTree<S> {
    /// An insert reads stored rows where a part of it names a table, a ranking of one or an XTQL query. Its own checks
    /// of a key are not a read, because every insert has them.
    fn row_use(&self) -> RowUse {
        use parse_step::RowAction::*;
        let action = match &self.statement {
            ast::Statement::Erase(_) | ast::Statement::Insert(_)
            | ast::Statement::Update(_) | ast::Statement::Delete(_) | ast::Statement::Patch(_) => self.mutation_action(),
            ast::Statement::Assert(_) | ast::Statement::Query(_) | ast::Statement::Explain(_) => Read,
            ast::Statement::CreateTable(_) | ast::Statement::CreateIndex(_) | ast::Statement::DropIndex(_)
            | ast::Statement::Grant(_) | ast::Statement::Revoke(_) | ast::Statement::AlterUser(_)
            | ast::Statement::AttachDatabase(_) | ast::Statement::DetachDatabase(_)
            | ast::Statement::Control(_) | ast::Statement::Copy(_) => Metadata,
        };
        let (erases, writes, reads) = parse_step::row_rights(action);
        RowUse { erases, writes, reads }
    }

    fn mutation_action(&self) -> parse_step::RowAction {
        use parse_step::RowAction;
        match &self.statement {
            ast::Statement::Erase(_) => RowAction::Erase,
            ast::Statement::Insert(_) => RowAction::Insert(read_statement(&mut FindsStoredRows, &self.statement).is_err()),
            _ => RowAction::Modify,
        }
    }

    fn with_source<T>(self, source: T) -> StatementTree<T> {
        let Self { statement, period_columns, .. } = self;
        StatementTree { source, statement, period_columns }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatementKind {
    Query,
    Dml,
    Session,
}

fn statement_kind(statement: &ast::Statement) -> StatementKind {
    match statement {
        ast::Statement::Query(_) | ast::Statement::Explain(_) => StatementKind::Query,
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
        | ast::Statement::Revoke(_) => StatementKind::Dml,
        ast::Statement::Control(_)
        | ast::Statement::Copy(_)
        | ast::Statement::AttachDatabase(_)
        | ast::Statement::DetachDatabase(_)
        | ast::Statement::AlterUser(_) => StatementKind::Session,
    }
}

impl<'input> ParsedStatement<'input> {
    pub fn snapshot_selector(&self) -> Result<QuerySettings> {
        let settings = match &self.tree.statement {
            ast::Statement::Query(query) => query.settings.as_slice(),
            ast::Statement::Explain(explain) => match &explain.statement {
                ast::Statement::Query(query) => query.settings.as_slice(),
                _ => &[],
            },
            _ => &[],
        };
        extract_snapshot_selector(settings)
    }

    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    pub fn source(&self) -> &'input str {
        self.source.text()
    }

    pub fn cacheable_read_bytes(&self) -> Option<usize> {
        let span = self.source.span();
        parse_step::cacheable_read_bytes_step(
            self.kind() == StatementKind::Query,
            self.is_explain(),
            self.inline_xtql.is_empty(),
            span.start,
            span.end,
            self.source.input.len(),
            self.source().len(),
        )
    }

    pub fn retain_read_syntax(&self, memory: &Arc<MemoryBudget>) -> Option<CachedReadSyntax> {
        let reservation = memory.try_reserve(self.cacheable_read_bytes()?)?;
        Some(CachedReadSyntax {
            source: self.source().to_owned(),
            span: self.span,
            tree: Arc::clone(&self.tree),
            parameter_count: self.parameter_count,
            _reservation: reservation,
        })
    }

    pub fn parameter_count(&self) -> usize {
        self.parameter_count
    }

    /// The same syntax check used for the admission of an unprepared batch.
    pub fn row_use(&self) -> RowUse {
        self.tree.row_use()
    }

    pub fn has_returning(&self) -> bool {
        match &self.tree.statement {
            ast::Statement::Insert(insert) => !insert.returning.is_empty(),
            ast::Statement::Update(update) => !update.returning.is_empty(),
            ast::Statement::Delete(delete) => !delete.returning.is_empty(),
            _ => false,
        }
    }

    pub fn ordered_index_command_tag(&self) -> Option<&'static str> {
        match &self.tree.statement {
            ast::Statement::CreateIndex(index) if index.kind.is_none() => Some("CREATE INDEX"),
            ast::Statement::DropIndex(index) if index.kind.is_none() => Some("DROP INDEX"),
            _ => None,
        }
    }

    pub fn is_local_workload_statement(&self) -> bool {
        fn inner(statement: &ast::Statement) -> bool {
            match statement {
                ast::Statement::Query(_)
                | ast::Statement::Insert(_)
                | ast::Statement::Update(_)
                | ast::Statement::Delete(_)
                | ast::Statement::Erase(_)
                | ast::Statement::Patch(_)
                | ast::Statement::Assert(_)
                | ast::Statement::CreateTable(_)
                | ast::Statement::CreateIndex(_)
                | ast::Statement::DropIndex(_) => true,
                ast::Statement::Explain(explain) => inner(&explain.statement),
                _ => false,
            }
        }
        inner(&self.tree.statement)
    }

    pub fn is_explain(&self) -> bool {
        matches!(&self.tree.statement, ast::Statement::Explain(_))
    }

    pub fn kind(&self) -> StatementKind {
        statement_kind(&self.tree.statement)
    }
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
    validate_clock_timestamp(value)?;
    Ok(Some(value.clone()))
}

fn validate_clock_timestamp(value: &str) -> Result<()> {
    rtdb_storage_encoding::sql_time::parse_sql_timestamp_instant(value, "UTC").map_err(|failure| {
        crate::errors::error(format!(
            "Cannot parse timestamp: {value} - failed with message {}",
            parse_step::timestamp_detail(failure.message.as_deref())
        ))
    })?;
    Ok(())
}

fn snapshot_selector_value(value: &ast::Expr) -> Result<SettingValue> {
    match &value.kind {
        ast::ExprKind::Nested(inner) | ast::ExprKind::Unary { op: ast::UnaryOp::Plus, expr: inner } => snapshot_selector_value(inner),
        ast::ExprKind::Parameter { index: Some(idx) } => {
            let index = parse_step::snapshot_param_index(*idx).ok_or_else(|| crate::errors::error("Invalid snapshot argument"))?;
            Ok(SettingValue::Parameter { index })
        }
        ast::ExprKind::Literal(lit) => Ok(SettingValue::Literal(crate::types::literal(lit)?)),
        _ => Err(crate::errors::error("The snapshot token requires a string, parameter or null")),
    }
}

fn last_setting_value<'a>(settings: &'a [ast::Setting], name: &str) -> Option<&'a ast::Expr> {
    settings.iter().rev().find_map(|setting| match setting {
        ast::Setting::KeyValue { key, value, .. } if key.normalized() == name => Some(value),
        _ => None,
    })
}

fn extract_snapshot_selector(settings: &[ast::Setting]) -> Result<QuerySettings> {
    let snapshot_token = last_setting_value(settings, "snapshot_token").map(snapshot_selector_value).transpose()?;
    let snapshot_time = last_setting_value(settings, "snapshot_time").map(|value| match clock_timestamp_literal(value)? {
        Some(text) => Ok(SettingValue::TimestampLiteral(text)),
        None => snapshot_selector_value(value),
    }).transpose()?;
    let has_clock = last_setting_value(settings, "clock_time").is_some();
    Ok(QuerySettings {
        snapshot_token,
        clock_time: has_clock.then_some(SettingValue::Literal(Value::Null)),
        snapshot_time,
    })
}

/// Parses SQL syntax, reads each embedded query as `embedded`, and charges its metadata to `memory`.
pub fn parse_in<'input>(sql: &'input str, embedded: &dyn EmbeddedLanguage, memory: &Arc<MemoryBudget>) -> Result<Vec<ParsedStatement<'input>>> {
    parse_syntax_in(sql, memory)?.resolve(embedded)
}

/// Parses the surrounding SQL and carries the caller's budget into `StatementSyntaxBatch::resolve_in`.
/// Resolution interprets embedded XTQL text.
/// Token and syntax-tree scratch is charged to a bounded child of `memory`, so a caller's budget admits the parse itself.
pub fn parse_syntax_in<'input>(sql: &'input str, memory: &Arc<MemoryBudget>) -> Result<StatementSyntaxBatch<'input>> {
    let memory_owned = Arc::clone(memory);
    let token_storage = std::mem::size_of::<Token>().saturating_mul(rtdb_budget::DEFAULT_PARSE_WORK);
    let syntax_memory = memory.scope_with_limit(parse_step::syntax_budget_limit(sql.len(), token_storage));
    let (tokens, trailing) = tokenize_without_trailing_semi(sql, &syntax_memory)?;
    let statements = match parse_step::empty_tokens_action(tokens.is_empty(), trailing.is_some()) {
        EmptyTokensAction::TrailingSemiError => {
            let at = trailing.map_or(Span::empty(0), |span| span);
            return Err(sql_error("Expected an SQL statement before the semicolon", sql, at));
        }
        EmptyTokensAction::EmptyBatch => Vec::new(),
        EmptyTokensAction::SplitStatements => split_statement_tokens(sql, &tokens, &syntax_memory, &memory_owned)?,
    };
    Ok(StatementSyntaxBatch { source: sql, memory: memory_owned, statements })
}

fn tokenize_without_trailing_semi(sql: &str, syntax_memory: &Arc<MemoryBudget>) -> Result<(Vec<Token>, Option<Span>)> {
    let mut budget = ParseBudget::new(Arc::clone(syntax_memory));
    let mut tokens = Lexer::new(sql).tokenize(&mut budget).map_err(|err| parse_error_to_anomaly(err, sql))?;
    if matches!(tokens.last().map(|t| &t.kind), Some(TokenKind::Eof)) { tokens.pop(); }
    let trailing = tokens.last().filter(|t| t.kind == TokenKind::Punct(Punct::Semi)).map(|t| t.span);
    if trailing.is_some() { tokens.pop(); }
    Ok((tokens, trailing))
}

fn split_statement_tokens<'input>(
    sql: &'input str, tokens: &[Token], syntax_memory: &Arc<MemoryBudget>, memory_owned: &Arc<MemoryBudget>,
) -> Result<Vec<StatementSyntax<'input>>> {
    let source = StatementSource::full(sql);
    let mut statements = Vec::new();
    let mut start = 0;
    for slice in tokens.split(|token| token.kind == TokenKind::Punct(Punct::Semi)) {
        let (Some(first), Some(last)) = (slice.first(), slice.last()) else {
            let at = tokens.get(start).or(tokens.last()).map_or(Span::empty(0), |token| token.span);
            return Err(sql_error("Expected an SQL statement between semicolons", sql, at));
        };
        let span = SourceSpan { start: first.span.start, end: last.span.end };
        let syntax = parse_statement_syntax(source, span, slice, syntax_memory)?;
        statements.push(StatementSyntax { syntax, memory: Arc::clone(memory_owned) });
        start += slice.len() + 1;
    }
    Ok(statements)
}

pub(super) fn parse_statement_syntax<'input>(
    source: StatementSource<'input>,
    span: SourceSpan,
    slice: &[Token],
    memory: &Arc<MemoryBudget>,
) -> Result<DeferredStatementSyntax<'input>> {
    let period_columns = slice.iter().filter_map(period_column).collect();
    let mut budget = ParseBudget::new(Arc::clone(memory));
    let parsed = parse_tokens_statement(slice.to_vec(), &mut budget)
        .map_err(|err| parse_error_to_anomaly(err, source.input))?;
    reject_role_edits(&parsed.statement)?;
    let tree = StatementTree { source, statement: parsed.statement, period_columns };
    Ok(DeferredStatementSyntax { span, tree })
}

fn reject_role_edits(statement: &ast::Statement) -> Result<()> {
    match statement {
        ast::Statement::Grant(_) | ast::Statement::Revoke(_) => Err(role_edits_unsupported()),
        ast::Statement::Explain(explain) => reject_role_edits(&explain.statement),
        _ => Ok(()),
    }
}

pub(super) fn role_edits_unsupported() -> Anomaly {
    crate::errors::unsupported("SQL GRANT and REVOKE are unsupported")
}

fn period_column(token: &Token) -> Option<String> {
    let name = match &token.kind {
        TokenKind::Word { raw, .. } => raw.to_ascii_lowercase(),
        TokenKind::QuotedIdent(raw) => raw.clone(),
        _ => return None,
    };
    parse_step::retain_period_name(is_period_or_archive_column(&name), name)
}

fn is_period_or_archive_column(name: &str) -> bool {
    rtdb_schema_vocab::Period::from_name(name).is_some()
}

pub(crate) fn parse_error_to_anomaly(error: ParseError, _source: &str) -> Anomaly {
    match error {
        ParseError::Budget(anomaly) => anomaly,
        ParseError::Syntax(err) | ParseError::PositionWorkLimit(err) => {
            let span = err.span;
            let message = match err.detail.as_deref() {
                Some(
                    msg @ ("Invalid character in SQL source"
                    | "LIMIT requires an unsigned integer or parameter"
                    | "A regular SQL string literal cannot contain a line feed"
                    | "Expected an SQL statement before the semicolon"
                    | "Expected an SQL statement between semicolons"
                    | "USING requires CHARACTERS or OCTETS"
                    | "XTQL arguments must be SQL parameters"
                    | "Expected closing parenthesis after XTQL parameters"),
                ) => msg.to_owned(),
                _ => format!("Errors parsing SQL statement:\n  - {err}"),
            };
            Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, message)
                .with_context("position", serde_json::json!(parse_step::one_based_position(span.start)))
                .with_context("span", serde_json::json!({"start": span.start, "end": span.end}))
        }
    }
}

pub(crate) fn sql_error(message: impl rtdb_value::error::Wording, _source: &str, span: Span) -> Anomaly {
    Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, message)
        .with_context("position", serde_json::json!(parse_step::one_based_position(span.start)))
        .with_context("span", serde_json::json!({"start": span.start, "end": span.end}))
}

fn located(error: Anomaly, span: Span) -> Anomaly {
    error
        .with_context("span", serde_json::json!({"start": span.start, "end": span.end}))
        .with_context("position", serde_json::json!(parse_step::one_based_position(span.start)))
}

pub(crate) fn statement_span(statement: &ast::Statement) -> Span {
    match statement {
        ast::Statement::Query(s) => s.span,
        ast::Statement::Insert(s) => s.span,
        ast::Statement::Update(s) => s.span,
        _ => statement_span_mutation(statement),
    }
}

fn statement_span_mutation(statement: &ast::Statement) -> Span {
    match statement {
        ast::Statement::Delete(s) => s.span,
        ast::Statement::Erase(s) => s.span,
        ast::Statement::Patch(s) => s.span,
        ast::Statement::Assert(s) => s.span,
        _ => statement_span_ddl_or_control(statement),
    }
}

fn statement_span_ddl_or_control(statement: &ast::Statement) -> Span {
    match statement {
        ast::Statement::CreateTable(s) => s.span,
        ast::Statement::CreateIndex(s) => s.span,
        ast::Statement::DropIndex(s) => s.span,
        _ => statement_span_access(statement),
    }
}

fn statement_span_access(statement: &ast::Statement) -> Span {
    match statement {
        ast::Statement::Grant(s) => s.span,
        ast::Statement::Revoke(s) => s.span,
        ast::Statement::AttachDatabase(s) => s.span,
        ast::Statement::DetachDatabase(s) => s.span,
        _ => statement_span_session(statement),
    }
}

fn statement_span_session(statement: &ast::Statement) -> Span {
    match statement {
        ast::Statement::AlterUser(s) => s.span,
        ast::Statement::Explain(s) => s.span,
        ast::Statement::Copy(s) => s.span,
        ast::Statement::Control(c) => control_statement_span(c),
        _ => Span::empty(0),
    }
}

fn control_statement_span(c: &ast::ControlStatement) -> Span {
    match c {
        ast::ControlStatement::Begin { span, .. }
        | ast::ControlStatement::SetTransaction { span, .. }
        | ast::ControlStatement::SetSessionCharacteristics { span, .. }
        | ast::ControlStatement::Commit { span, .. }
        | ast::ControlStatement::Rollback { span }
        | ast::ControlStatement::CloseAll { span }
        | ast::ControlStatement::UnlistenAll { span }
        | ast::ControlStatement::SetClockTime { span, .. }
        | ast::ControlStatement::SetTimeZone { span, .. }
        | ast::ControlStatement::SetAwaitToken { span, .. }
        | ast::ControlStatement::SetGeneric { span, .. }
        | ast::ControlStatement::ShowTransactionIsolationLevel { span }
        | ast::ControlStatement::Show { span, .. }
        | ast::ControlStatement::Reset { span, .. }
        | ast::ControlStatement::Discard { span, .. }
        | ast::ControlStatement::Prepare { span, .. }
        | ast::ControlStatement::Execute { span, .. } => *span,
    }
}

/// Assigns source-order anonymous parameters (`?` -> `$1`, `$2`, ...) inside a control statement.
pub(crate) fn assign_statement_params_simple(statement: &mut ast::Statement, next: &mut usize) {
    if let ast::Statement::Control(control) = statement {
        match control_operands(control) {
            ControlOperands::Modes(modes) => {
                for mode in modes { assign_tx_mode_simple(mode, next); }
            }
            ControlOperands::Values(values) => assign_values(values, next),
        }
    }
}

enum ControlOperands<'a> {
    Modes(&'a mut [ast::TransactionMode]),
    Values(&'a mut [ast::Expr]),
}

fn control_operands(control: &mut ast::ControlStatement) -> ControlOperands<'_> {
    match control {
        ast::ControlStatement::Begin { modes, .. } | ast::ControlStatement::SetTransaction { modes, .. } => ControlOperands::Modes(modes),
        ast::ControlStatement::SetClockTime { value: ast::ClockTimeSetting::Expr(e), .. }
        | ast::ControlStatement::SetTimeZone { value: ast::TimeZoneSetting::Expr(e), .. }
        | ast::ControlStatement::SetAwaitToken { value: e, .. } => ControlOperands::Values(std::slice::from_mut(e)),
        ast::ControlStatement::SetGeneric { values, .. } | ast::ControlStatement::Execute { args: values, .. } => ControlOperands::Values(values),
        _ => ControlOperands::Values(&mut []),
    }
}

fn assign_values(values: &mut [ast::Expr], next: &mut usize) {
    for value in values { assign_expr_simple(value, next); }
}

fn assign_tx_mode_simple(mode: &mut ast::TransactionMode, next: &mut usize) {
    for option in mode.options_mut() {
        if let ast::ControlOptionValue::Expr(expr) = &mut option.value {
            assign_expr_simple(expr, next);
        }
    }
}

enum DirectOperands<'a> {
    Parameter(&'a mut Option<usize>),
    One(&'a mut ast::Expr),
    Pair(&'a mut ast::Expr, &'a mut ast::Expr),
    Compound(&'a mut ast::ExprKind),
}

fn direct_operands(kind: &mut ast::ExprKind) -> DirectOperands<'_> {
    match kind {
        ast::ExprKind::Parameter { index } => DirectOperands::Parameter(index),
        ast::ExprKind::Nested(e)
        | ast::ExprKind::Unary { expr: e, .. }
        | ast::ExprKind::IsTest { expr: e, .. }
        | ast::ExprKind::Cast { expr: e, .. }
        | ast::ExprKind::Extract { expr: e, .. }
        | ast::ExprKind::FieldAccess { expr: e, .. } => DirectOperands::One(e),
        other => binary_operands(other),
    }
}

fn binary_operands(kind: &mut ast::ExprKind) -> DirectOperands<'_> {
    match kind {
        ast::ExprKind::Binary { left, right, .. }
        | ast::ExprKind::Quantified { left, right, .. }
        | ast::ExprKind::IsDistinctFrom { left, right, .. }
        | ast::ExprKind::PeriodPredicate { left, right, .. }
        | ast::ExprKind::AtTimeZone { expr: left, zone: right }
        | ast::ExprKind::Position { needle: left, haystack: right, .. }
        | ast::ExprKind::Subscript { expr: left, index: right }
        | ast::ExprKind::Period { from: left, to: right } => DirectOperands::Pair(left, right),
        other => DirectOperands::Compound(other),
    }
}

fn assign_expr_simple(expr: &mut ast::Expr, next: &mut usize) {
    match direct_operands(&mut expr.kind) {
        DirectOperands::Parameter(index) => assign_simple_slot(index, next),
        DirectOperands::One(e) => assign_expr_simple(e, next),
        DirectOperands::Pair(left, right) => {
            assign_expr_simple(left, next);
            assign_expr_simple(right, next);
        }
        DirectOperands::Compound(kind) => assign_expr_simple_compound(kind, next),
    }
}

fn assign_simple_slot(index: &mut Option<usize>, next: &mut usize) {
    if parse_step::needs_slot(*index) {
        *index = Some(*next);
        *next += 1;
    }
}

fn assign_expr_simple_compound(kind: &mut ast::ExprKind, next: &mut usize) {
    match kind {
        ast::ExprKind::Between { expr, low, high, .. } => {
            assign_expr_simple(expr, next);
            assign_expr_simple(low, next);
            assign_expr_simple(high, next);
        }
        ast::ExprKind::InList { expr, list, .. } => {
            assign_expr_simple(expr, next);
            assign_values(list, next);
        }
        _ => assign_pattern_simple(kind, next),
    }
}

fn assign_pattern_simple(kind: &mut ast::ExprKind, next: &mut usize) {
    match kind {
        ast::ExprKind::Like { expr, pattern, escape, .. } => assign_like_simple(expr, pattern, escape.as_deref_mut(), next),
        ast::ExprKind::LikeRegex { expr, pattern, flag, .. } => assign_like_simple(expr, pattern, flag.as_deref_mut(), next),
        ast::ExprKind::Case { operand, branches, otherwise } => assign_case_simple(operand.as_deref_mut(), branches, otherwise.as_deref_mut(), next),
        _ => assign_expr_simple_call_and_string(kind, next),
    }
}

fn assign_like_simple(expr: &mut ast::Expr, pattern: &mut ast::Expr, extra: Option<&mut ast::Expr>, next: &mut usize) {
    assign_expr_simple(expr, next);
    assign_expr_simple(pattern, next);
    if let Some(extra) = extra { assign_expr_simple(extra, next); }
}

fn assign_case_simple(
    operand: Option<&mut ast::Expr>, branches: &mut [(ast::Expr, ast::Expr)], otherwise: Option<&mut ast::Expr>, next: &mut usize,
) {
    if let Some(op) = operand { assign_expr_simple(op, next); }
    for (c, r) in branches { assign_expr_simple(c, next); assign_expr_simple(r, next); }
    if let Some(el) = otherwise { assign_expr_simple(el, next); }
}

fn assign_expr_simple_call_and_string(kind: &mut ast::ExprKind, next: &mut usize) {
    match kind {
        ast::ExprKind::Call { args, order_by, within_group, filter, .. } => {
            assign_call_simple(args, order_by, within_group, filter.as_deref_mut(), next);
        }
        ast::ExprKind::Substring { expr, from, length, .. } => {
            assign_optional_slice_simple(expr, from.as_deref_mut(), length.as_deref_mut(), next);
        }
        ast::ExprKind::Overlay { expr, placing, from, length, .. } => {
            assign_expr_simple(expr, next);
            assign_expr_simple(placing, next);
            assign_optional_slice_simple(from, length.as_deref_mut(), None, next);
        }
        other => assign_expr_simple_trim_and_collection(other, next),
    }
}

fn assign_expr_simple_trim_and_collection(kind: &mut ast::ExprKind, next: &mut usize) {
    match kind {
        ast::ExprKind::Trim { chars, expr, .. } => {
            assign_optional(chars.as_deref_mut(), next);
            assign_expr_simple(expr, next);
        }
        ast::ExprKind::Array(items) | ast::ExprKind::Tuple(items) => assign_values(items, next),
        ast::ExprKind::Record(fields) => fields.iter_mut().for_each(|(_, v)| assign_expr_simple(v, next)),
        _ => {}
    }
}

fn assign_optional(expr: Option<&mut ast::Expr>, next: &mut usize) {
    if let Some(expr) = expr { assign_expr_simple(expr, next); }
}

fn call_operands<'a>(
    args: &'a mut [ast::CallArg], order_by: &'a mut [ast::OrderByExpr], within_group: &'a mut [ast::OrderByExpr],
    filter: Option<&'a mut ast::Expr>,
) -> impl Iterator<Item = &'a mut ast::Expr> {
    let positional = args.iter_mut().filter_map(|arg| match arg {
        ast::CallArg::Expr(e) => Some(e),
        ast::CallArg::Wildcard => None,
    });
    let ordering = order_by.iter_mut().chain(within_group).map(|o| &mut o.expr);
    positional.chain(ordering).chain(filter)
}

fn assign_call_simple(
    args: &mut [ast::CallArg], order_by: &mut [ast::OrderByExpr], within_group: &mut [ast::OrderByExpr],
    filter: Option<&mut ast::Expr>, next: &mut usize,
) {
    for expr in call_operands(args, order_by, within_group, filter) { assign_expr_simple(expr, next); }
}

fn assign_optional_slice_simple(
    first: &mut ast::Expr, second: Option<&mut ast::Expr>, third: Option<&mut ast::Expr>, next: &mut usize,
) {
    assign_expr_simple(first, next);
    if let Some(s) = second { assign_expr_simple(s, next); }
    if let Some(t) = third { assign_expr_simple(t, next); }
}

struct OperandResolver<'a> {
    source: &'a str,
    embedded: &'a dyn EmbeddedLanguage,
    memory: &'a Arc<MemoryBudget>,
    next_anonymous: usize,
    count: usize,
    inline: Vec<InlineXtql>,
}

impl OperandResolver<'_> {
    fn allocate_param(&mut self, slot: Option<usize>, span: Span) -> Result<usize> {
        match parse_step::allocate_param_step(self.next_anonymous, slot) {
            ParamAllocStep::Assigned { index, next_anonymous } => {
                self.next_anonymous = next_anonymous;
                Ok(index)
            }
            ParamAllocStep::CountOverflow => Err(sql_error("SQL parameter count overflow", self.source, span)),
            ParamAllocStep::InvalidZeroIndex => Err(sql_error("SQL parameters use ? or a positive $n index", self.source, span)),
        }
    }

    fn claim_param(&mut self, slot: Option<usize>, span: Span) -> Result<usize> {
        let index = self.allocate_param(slot, span)?;
        self.count = parse_step::claim_param_count(self.count, index);
        Ok(index)
    }

    fn resolve_xtql_params(&mut self, xtql: &ast::EmbeddedXtql, arity: Option<usize>) -> Result<Vec<usize>> {
        if let Some(args) = &xtql.args {
            return args.iter().map(|&(slot, span)| self.allocate_param(slot, span)).collect();
        }
        let arity_len = arity.map_or(0, |a| a);
        let end = parse_step::xtql_anonymous_param_end(self.next_anonymous, arity_len)
            .ok_or_else(|| sql_error("SQL parameter count overflow", self.source, xtql.span))?;
        let params = (self.next_anonymous..end).collect();
        self.next_anonymous = end;
        Ok(params)
    }

    fn resolve_xtql(&mut self, xtql: &ast::EmbeddedXtql) -> Result<()> {
        let query = self.embedded.read(&xtql.text, self.memory).map_err(|err| located(err, xtql.literal_span))?;
        let arity = query.arity();
        let parameters = self.checked_xtql_params(xtql, arity)?;
        let bytes = parse_step::xtql_metadata_bytes(std::mem::size_of::<InlineXtql>().saturating_add(query.node_bytes()), xtql.text.len(), std::mem::size_of_val(parameters.as_slice()));
        let metadata = self.memory.reserve(bytes).map_err(|error| located(error, xtql.literal_span))?;
        self.inline.push(InlineXtql { span: xtql.span, query, parameters, _metadata: metadata });
        Ok(())
    }

    fn checked_xtql_params(&mut self, xtql: &ast::EmbeddedXtql, arity: Option<usize>) -> Result<Vec<usize>> {
        let parameters = self.resolve_xtql_params(xtql, arity)?;
        let parameters = match parse_step::xtql_arity_verdict(arity, parameters.len()) {
            XtqlArityVerdict::NotFunction => Vec::new(),
            XtqlArityVerdict::Matched => {
                self.count = parse_step::xtql_slot_count(self.count, parameters.iter().max().copied());
                parameters
            }
            XtqlArityVerdict::Mismatch => {
                let expected = arity.map_or(0, |a| a);
                return Err(located(Anomaly::from_code(crate::errors::FN_ARITY_ERROR, format!("XTQL fn expects {expected} argument(s), got {}", parameters.len())), xtql.span));
            }
        };
        Ok(parameters)
    }

    fn visit_statement(&mut self, statement: &mut ast::Statement) -> Result<()> {
        match statement {
            ast::Statement::Query(query) => self.visit_query(query),
            ast::Statement::Insert(insert) => self.visit_insert(insert),
            ast::Statement::Update(update) => self.visit_update(update),
            other => self.visit_row_changes(other),
        }
    }

    fn visit_row_changes(&mut self, statement: &mut ast::Statement) -> Result<()> {
        match statement {
            ast::Statement::Delete(delete) => self.visit_delete(delete),
            ast::Statement::Erase(erase) => self.visit_erase(erase),
            ast::Statement::Patch(patch) => self.visit_patch(patch),
            other => self.visit_statement_aux(other),
        }
    }

    fn visit_statement_aux(&mut self, statement: &mut ast::Statement) -> Result<()> {
        match statement {
            ast::Statement::Assert(assert) => self.visit_expr(&mut assert.expr),
            ast::Statement::Explain(explain) => self.visit_statement(&mut explain.statement),
            ast::Statement::Control(control) => self.visit_control(control),
            _ => Ok(()),
        }
    }

    fn visit_insert_source(&mut self, source: &mut ast::InsertSource) -> Result<()> {
        match source {
            ast::InsertSource::Query(query) => self.visit_query(query),
            ast::InsertSource::Records(records) => self.visit_expr_slice(records),
        }
    }

    fn visit_expr_slice(&mut self, exprs: &mut [ast::Expr]) -> Result<()> {
        for e in exprs { self.visit_expr(e)?; }
        Ok(())
    }

    fn visit_temporals(&mut self, clauses: &mut [ast::TemporalClause]) -> Result<()> {
        for clause in clauses { self.visit_temporal(&mut clause.spec)?; }
        Ok(())
    }

    fn visit_insert(&mut self, insert: &mut ast::Insert) -> Result<()> {
        self.visit_insert_source(&mut insert.source)?;
        self.visit_select_items(&mut insert.returning)
    }

    fn visit_update(&mut self, update: &mut ast::Update) -> Result<()> {
        self.visit_temporals(&mut update.temporal)?;
        for a in &mut update.assignments { self.visit_expr(&mut a.value)?; }
        for t in &mut update.from { self.visit_table_with_joins(t)?; }
        if let Some(sel) = &mut update.selection { self.visit_expr(sel)?; }
        self.visit_select_items(&mut update.returning)
    }

    fn visit_delete(&mut self, delete: &mut ast::Delete) -> Result<()> {
        self.visit_temporals(&mut delete.temporal)?;
        if let Some(sel) = &mut delete.selection { self.visit_expr(sel)?; }
        self.visit_select_items(&mut delete.returning)
    }

    fn visit_erase(&mut self, erase: &mut ast::Erase) -> Result<()> {
        self.visit_temporals(&mut erase.temporal)?;
        if let Some(sel) = &mut erase.selection { self.visit_expr(sel)?; }
        Ok(())
    }

    fn visit_patch(&mut self, patch: &mut ast::Patch) -> Result<()> {
        self.visit_temporals(&mut patch.temporal)?;
        self.visit_insert_source(&mut patch.source)
    }

    fn visit_control(&mut self, control: &mut ast::ControlStatement) -> Result<()> {
        match control_operands(control) {
            ControlOperands::Modes(modes) => {
                for mode in modes { self.visit_tx_mode(mode)?; }
                Ok(())
            }
            ControlOperands::Values(values) => self.visit_expr_slice(values),
        }
    }

    fn visit_tx_mode(&mut self, mode: &mut ast::TransactionMode) -> Result<()> {
        for option in mode.options_mut() {
            if let ast::ControlOptionValue::Expr(expr) = &mut option.value {
                self.visit_expr(expr)?;
            }
        }
        Ok(())
    }

    fn visit_query(&mut self, query: &mut ast::Query) -> Result<()> {
        self.visit_query_settings(&mut query.settings)?;
        if let Some(with) = &mut query.with {
            for cte in &mut with.ctes { self.visit_query(&mut cte.query)?; }
        }
        self.visit_query_body(&mut query.body)?;
        self.visit_query_tail(query)
    }

    fn visit_query_settings(&mut self, settings: &mut [ast::Setting]) -> Result<()> {
        for setting in settings {
            match setting {
                ast::Setting::KeyValue { value, .. } => self.visit_expr(value)?,
                ast::Setting::DefaultTemporal { spec, .. } => self.visit_temporal(spec)?,
            }
        }
        Ok(())
    }

    fn visit_query_tail(&mut self, query: &mut ast::Query) -> Result<()> {
        for order in &mut query.order_by { self.visit_expr(&mut order.expr)?; }
        let count = query.fetch.as_mut().and_then(|fetch| fetch.count.as_mut());
        for bound in query.limit.iter_mut().chain(&mut query.offset).chain(count) {
            self.visit_expr(bound)?;
        }
        Ok(())
    }

    fn visit_query_body(&mut self, body: &mut ast::QueryBody) -> Result<()> {
        match body {
            ast::QueryBody::Select(select) => self.visit_select(select, false),
            ast::QueryBody::FromPipeline(pipeline) => self.visit_from_pipeline(pipeline),
            ast::QueryBody::Values(values) => self.visit_values(values),
            ast::QueryBody::Records(records) => self.visit_expr_slice(records),
            ast::QueryBody::SetOperation { .. } | ast::QueryBody::Parenthesized(_) | ast::QueryBody::Xtql(_) => self.visit_composed_body(body),
        }
    }

    fn visit_composed_body(&mut self, body: &mut ast::QueryBody) -> Result<()> {
        match body {
            ast::QueryBody::SetOperation { left, right, .. } => {
                self.visit_query_body(left)?;
                self.visit_query_body(right)
            }
            ast::QueryBody::Parenthesized(q) => self.visit_query(q),
            ast::QueryBody::Xtql(xtql) => self.resolve_xtql(xtql),
            _ => Ok(()),
        }
    }

    fn visit_from_pipeline(&mut self, pipeline: &mut ast::FromPipeline) -> Result<()> {
        for t in &mut pipeline.from { self.visit_table_with_joins(t)?; }
        for tail in &mut pipeline.tails {
            match tail {
                ast::FromPipelineTail::Where(e) => self.visit_expr(e)?,
                ast::FromPipelineTail::Select(s) => self.visit_select(s, true)?,
            }
        }
        Ok(())
    }

    fn visit_values(&mut self, values: &mut ast::Values) -> Result<()> {
        for row in &mut values.rows {
            match row {
                ast::ValuesRow::Tuple { exprs, .. } => self.visit_expr_slice(exprs)?,
                ast::ValuesRow::Scalar(e) => self.visit_expr(e)?,
            }
        }
        Ok(())
    }

    fn visit_select_items(&mut self, items: &mut [ast::SelectItem]) -> Result<()> {
        for item in items {
            if let ast::SelectItem::Expr { expr, .. } = item { self.visit_expr(expr)?; }
        }
        Ok(())
    }

    fn visit_select(&mut self, select: &mut ast::Select, from_pipeline: bool) -> Result<()> {
        match parse_step::select_projection_order(from_pipeline) {
            ProjectionOrder::BeforeFrom => {
                self.visit_select_items(&mut select.projection)?;
                self.visit_select_clauses(select)?;
            }
            ProjectionOrder::AfterHaving => {
                self.visit_select_clauses(select)?;
                self.visit_select_items(&mut select.projection)?;
            }
        }
        for w in &mut select.named_windows { self.visit_window_spec(&mut w.spec)?; }
        Ok(())
    }

    fn visit_select_clauses(&mut self, select: &mut ast::Select) -> Result<()> {
        for table in &mut select.from { self.visit_table_with_joins(table)?; }
        if let Some(sel) = &mut select.selection { self.visit_expr(sel)?; }
        self.visit_expr_slice(&mut select.group_by)?;
        if let Some(having) = &mut select.having { self.visit_expr(having)?; }
        Ok(())
    }

    fn visit_window_spec(&mut self, spec: &mut ast::WindowSpec) -> Result<()> {
        self.visit_expr_slice(&mut spec.partition_by)?;
        for o in &mut spec.order_by { self.visit_expr(&mut o.expr)?; }
        Ok(())
    }

    fn visit_table_with_joins(&mut self, table: &mut ast::TableWithJoins) -> Result<()> {
        self.visit_table_factor(&mut table.relation)?;
        for join in &mut table.joins {
            self.visit_table_factor(&mut join.relation)?;
            if let ast::JoinConstraint::On(e) = &mut join.constraint { self.visit_expr(e)?; }
        }
        Ok(())
    }

    fn visit_table_factor(&mut self, factor: &mut ast::TableFactor) -> Result<()> {
        match factor {
            ast::TableFactor::Table { temporal, .. } => self.visit_temporals(temporal),
            ast::TableFactor::Derived { subquery, .. } => self.visit_query(subquery),
            ast::TableFactor::Unnest { expr, .. } | ast::TableFactor::ExpressionDerived { expr, .. } => self.visit_expr(expr),
            ast::TableFactor::TableFunction { .. } | ast::TableFactor::NestedJoin { .. }
            | ast::TableFactor::Xtql { .. } => self.visit_table_source(factor),
        }
    }

    fn visit_table_source(&mut self, factor: &mut ast::TableFactor) -> Result<()> {
        match factor {
            ast::TableFactor::TableFunction { args, .. } => self.visit_expr_slice(args),
            ast::TableFactor::NestedJoin { inner, .. } => self.visit_table_with_joins(inner),
            ast::TableFactor::Xtql { xtql, .. } => self.resolve_xtql(xtql),
            _ => Ok(()),
        }
    }

    fn visit_temporal(&mut self, spec: &mut ast::TemporalSpec) -> Result<()> {
        match spec {
            ast::TemporalSpec::All => Ok(()),
            ast::TemporalSpec::AsOf(e) => self.visit_expr(e),
            ast::TemporalSpec::FromTo { from, to } => {
                self.visit_expr(from)?;
                self.visit_optional(to.as_mut())
            }
            ast::TemporalSpec::Between { start, end } => {
                self.visit_expr(start)?;
                self.visit_expr(end)
            }
        }
    }

    fn visit_optional(&mut self, expr: Option<&mut ast::Expr>) -> Result<()> {
        if let Some(expr) = expr { self.visit_expr(expr)?; }
        Ok(())
    }

    fn visit_expr(&mut self, expr: &mut ast::Expr) -> Result<()> {
        stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || self.visit_expr_inner(expr))
    }

    fn visit_expr_inner(&mut self, expr: &mut ast::Expr) -> Result<()> {
        let span = expr.span;
        match direct_operands(&mut expr.kind) {
            DirectOperands::Parameter(index) => {
                let claimed = self.claim_param(*index, span)?;
                *index = Some(claimed + 1);
                Ok(())
            }
            DirectOperands::One(e) => self.visit_expr(e),
            DirectOperands::Pair(left, right) => {
                self.visit_expr(left)?;
                self.visit_expr(right)
            }
            DirectOperands::Compound(kind) => self.visit_expr_predicates(kind),
        }
    }

    fn visit_expr_predicates(&mut self, kind: &mut ast::ExprKind) -> Result<()> {
        match kind {
            ast::ExprKind::Between { expr, low, high, .. } => {
                self.visit_expr(expr)?; self.visit_expr(low)?; self.visit_expr(high)
            }
            ast::ExprKind::InList { expr, list, .. } => { self.visit_expr(expr)?; self.visit_expr_slice(list) }
            ast::ExprKind::InSubquery { expr, subquery, .. } => { self.visit_expr(expr)?; self.visit_query(subquery) }
            _ => self.visit_pattern(kind),
        }
    }

    fn visit_pattern(&mut self, kind: &mut ast::ExprKind) -> Result<()> {
        match kind {
            ast::ExprKind::Like { expr, pattern, escape, .. } => self.visit_like_expr(expr, pattern, escape.as_deref_mut()),
            ast::ExprKind::LikeRegex { expr, pattern, flag, .. } => self.visit_like_expr(expr, pattern, flag.as_deref_mut()),
            ast::ExprKind::Case { operand, branches, otherwise } => self.visit_case_expr(operand.as_deref_mut(), branches, otherwise.as_deref_mut()),
            _ => self.visit_expr_call_and_string(kind),
        }
    }

    fn visit_like_expr(&mut self, expr: &mut ast::Expr, pattern: &mut ast::Expr, extra: Option<&mut ast::Expr>) -> Result<()> {
        self.visit_expr(expr)?;
        self.visit_expr(pattern)?;
        if let Some(extra) = extra { self.visit_expr(extra)?; }
        Ok(())
    }

    fn visit_case_expr(
        &mut self, operand: Option<&mut ast::Expr>, branches: &mut [(ast::Expr, ast::Expr)], otherwise: Option<&mut ast::Expr>,
    ) -> Result<()> {
        if let Some(op) = operand { self.visit_expr(op)?; }
        for (c, r) in branches { self.visit_expr(c)?; self.visit_expr(r)?; }
        if let Some(el) = otherwise { self.visit_expr(el)?; }
        Ok(())
    }

    fn visit_expr_call_and_string(&mut self, kind: &mut ast::ExprKind) -> Result<()> {
        match kind {
            ast::ExprKind::Call { args, order_by, within_group, filter, over, .. } => {
                self.visit_call_expr(args, order_by, within_group, filter.as_deref_mut(), over.as_mut())
            }
            ast::ExprKind::Substring { expr, from, length, .. } => {
                self.visit_optional_slice_expr(expr, from.as_deref_mut(), length.as_deref_mut())
            }
            ast::ExprKind::Overlay { expr, placing, from, length, .. } => {
                self.visit_expr(expr)?; self.visit_expr(placing)?;
                self.visit_optional_slice_expr(from, length.as_deref_mut(), None)
            }
            _ => self.visit_expr_collections_and_subqueries(kind),
        }
    }

    fn visit_call_expr(
        &mut self, args: &mut [ast::CallArg], order_by: &mut [ast::OrderByExpr], within_group: &mut [ast::OrderByExpr],
        filter: Option<&mut ast::Expr>, over: Option<&mut ast::WindowRef>,
    ) -> Result<()> {
        for expr in call_operands(args, order_by, within_group, filter) { self.visit_expr(expr)?; }
        if let Some(ast::WindowRef::Inline(spec)) = over { self.visit_window_spec(spec)?; }
        Ok(())
    }

    fn visit_optional_slice_expr(
        &mut self, first: &mut ast::Expr, second: Option<&mut ast::Expr>, third: Option<&mut ast::Expr>,
    ) -> Result<()> {
        self.visit_expr(first)?;
        if let Some(s) = second { self.visit_expr(s)?; }
        if let Some(t) = third { self.visit_expr(t)?; }
        Ok(())
    }

    fn visit_expr_collections_and_subqueries(&mut self, kind: &mut ast::ExprKind) -> Result<()> {
        match kind {
            ast::ExprKind::Trim { chars, expr, .. } => {
                self.visit_optional(chars.as_deref_mut())?;
                self.visit_expr(expr)
            }
            ast::ExprKind::Array(items) | ast::ExprKind::Tuple(items) => self.visit_expr_slice(items),
            ast::ExprKind::Record(fields) => fields.iter_mut().try_for_each(|(_, v)| self.visit_expr(v)),
            _ => self.visit_subquery_expr(kind),
        }
    }

    fn visit_subquery_expr(&mut self, kind: &mut ast::ExprKind) -> Result<()> {
        match kind {
            ast::ExprKind::Subquery(q)
            | ast::ExprKind::Exists { subquery: q, .. }
            | ast::ExprKind::NestOne(q)
            | ast::ExprKind::NestMany(q)
            | ast::ExprKind::ArraySubquery(q) => self.visit_query(q),
            _ => Ok(()),
        }
    }
}
