use std::collections::BTreeSet;
use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{QuerySettings, SettingValue, SourceSpan};
use rtdb_sql_syntax::{Lexer, ParseBudget, ParseError, Punct, Span, Token, TokenKind, ast, parse_tokens_statement};
use rtdb_value::{
    error::{Anomaly, Result},
    value::Value,
};

use crate::syntax_walk::{SyntaxReader, read_statement};

#[derive(Clone, Debug)]
pub(crate) struct InlineXtql {
    pub span: Span,
    pub query: rtdb_xtql::Query,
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

    pub fn resolve_in(self, memory: &Arc<MemoryBudget>) -> Result<Vec<ParsedStatement<'input>>> {
        let _recheck = rtdb_effects::buggify!("sql.parse.recheck_syntax_budget", 100_000);
        require_syntax_budget(&self.memory, memory)?;
        self.resolve()
    }

    fn resolve(self) -> Result<Vec<ParsedStatement<'input>>> {
        self.into_iter().map(StatementSyntax::resolve).collect()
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
    pub fn resolve(self) -> Result<ParsedStatement<'input>> {
        self.syntax.resolve(self.memory)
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

    pub fn resolve_in(self, memory: &Arc<MemoryBudget>) -> Result<ParsedStatement<'input>> {
        self.resolve(Arc::clone(memory))
    }

    fn resolve(mut self, memory: Arc<MemoryBudget>) -> Result<ParsedStatement<'input>> {
        let mut resolver = OperandResolver {
            source: self.tree.source.input,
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

impl SyntaxReader for FindsStoredRows {
    type Stop = StoredRows;

    /// The name of a common table expression counts as a stored table.
    fn table(&mut self, table: &ast::TableFactor) -> std::result::Result<(), StoredRows> {
        match table {
            ast::TableFactor::Table { .. } => Err(StoredRows),
            ast::TableFactor::TableFunction { name, .. } if crate::bind::ranks_stored_rows(name) => Err(StoredRows),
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
        let (erases, writes, reads) = match &self.statement {
            ast::Statement::Erase(_) => (true, false, true),
            ast::Statement::Update(_) | ast::Statement::Delete(_) | ast::Statement::Patch(_) => (false, true, true),
            ast::Statement::Insert(_) => (false, true, read_statement(&mut FindsStoredRows, &self.statement).is_err()),
            ast::Statement::Assert(_) | ast::Statement::Query(_) | ast::Statement::Explain(_) => (false, false, true),
            ast::Statement::CreateTable(_)
            | ast::Statement::CreateIndex(_)
            | ast::Statement::DropIndex(_)
            | ast::Statement::Grant(_)
            | ast::Statement::Revoke(_)
            | ast::Statement::AttachDatabase(_)
            | ast::Statement::DetachDatabase(_)
            | ast::Statement::AlterUser(_)
            | ast::Statement::Control(_)
            | ast::Statement::Copy(_) => (false, true, false),
        };
        RowUse { erases, writes, reads }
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

    pub fn bind(self, catalog: &dyn rtdb_plan::Catalog, options: &crate::PrepareOptions) -> Result<rtdb_plan::PreparedStatement> {
        let memory = Arc::clone(&self.memory);
        crate::bind::bind(self, catalog, options, &memory)
    }

    pub fn bind_in(
        &self,
        catalog: &dyn rtdb_plan::Catalog,
        options: &crate::PrepareOptions,
        memory: &Arc<MemoryBudget>,
    ) -> Result<rtdb_plan::PreparedStatement> {
        crate::bind::bind(self, catalog, options, memory)
    }

    pub fn source(&self) -> &'input str {
        self.source.text()
    }

    /// [`crate::bind::target_tables`] of this statement.
    pub fn target_tables(&self, catalog: &dyn rtdb_plan::Catalog, options: &crate::PrepareOptions) -> Vec<(rtdb_value::id::TableRef, bool)> {
        crate::bind::target_tables(&self.tree.statement, catalog, options)
    }

    pub fn cacheable_read_bytes(&self) -> Option<usize> {
        if self.kind() != StatementKind::Query
            || self.is_explain()
            || !self.inline_xtql.is_empty()
            || self.source.span().start != 0
            || self.source.span().end != self.source.input.len()
        {
            return None;
        }
        let len = self.source().len();
        len.checked_mul(4)?.checked_add(1024)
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

fn extract_snapshot_selector(settings: &[ast::Setting]) -> Result<QuerySettings> {
    fn selector(value: &ast::Expr) -> Result<SettingValue> {
        match &value.kind {
            ast::ExprKind::Nested(inner) | ast::ExprKind::Unary { op: ast::UnaryOp::Plus, expr: inner } => selector(inner),
            ast::ExprKind::Parameter { index: Some(idx) } => {
                let index = idx.checked_sub(1).ok_or_else(|| crate::bind::error("Invalid snapshot argument"))?;
                Ok(SettingValue::Parameter { index })
            }
            ast::ExprKind::Literal(lit) => Ok(SettingValue::Literal(crate::types::literal(lit)?)),
            _ => Err(crate::bind::error("The snapshot token requires a string, parameter or null")),
        }
    }
    let snapshot_token = settings.iter().rev().find_map(|setting| match setting {
        ast::Setting::KeyValue { key, value, .. } if key.normalized() == "snapshot_token" => Some(value),
        _ => None,
    }).map(selector).transpose()?;
    let snapshot_time = settings.iter().rev().find_map(|setting| match setting {
        ast::Setting::KeyValue { key, value, .. } if key.normalized() == "snapshot_time" => Some(value),
        _ => None,
    }).map(|value| match crate::bind::clock_timestamp_literal(value)? {
        Some(text) => Ok(SettingValue::TimestampLiteral(text)),
        None => selector(value),
    }).transpose()?;
    let conflict = || SettingValue::Literal(Value::Null);
    Ok(QuerySettings {
        snapshot_token,
        clock_time: settings
            .iter()
            .any(|s| matches!(s, ast::Setting::KeyValue { key, .. } if key.normalized() == "clock_time"))
            .then(conflict),
        snapshot_time,
    })
}

/// Parses SQL syntax and charges reached inline XTQL metadata to `memory`.
pub fn parse_in<'input>(sql: &'input str, memory: &Arc<MemoryBudget>) -> Result<Vec<ParsedStatement<'input>>> {
    parse_syntax_in(sql, memory)?.resolve()
}

/// Parses the surrounding SQL and carries the caller's budget into `StatementSyntaxBatch::resolve_in`.
/// Resolution interprets embedded XTQL text.
/// Token and syntax-tree scratch is charged to a bounded child of `memory`, so a caller's budget admits the parse itself.
pub fn parse_syntax_in<'input>(sql: &'input str, memory: &Arc<MemoryBudget>) -> Result<StatementSyntaxBatch<'input>> {
    let memory_owned = Arc::clone(memory);
    let token_storage = std::mem::size_of::<Token>().saturating_mul(rtdb_sql_syntax::budget::DEFAULT_MAX_WORK);
    let syntax_memory = memory.scope_with_limit(sql.len().saturating_add(token_storage));
    let mut budget = ParseBudget::new(Arc::clone(&syntax_memory));
    let mut tokens = Lexer::new(sql)
        .tokenize(&mut budget)
        .map_err(|err| parse_error_to_anomaly(err, sql))?;
    if matches!(tokens.last().map(|t| &t.kind), Some(TokenKind::Eof)) {
        tokens.pop();
    }
    let source = StatementSource::full(sql);
    let trailing = tokens
        .last()
        .filter(|token| token.kind == TokenKind::Punct(Punct::Semi))
        .map(|token| token.span);
    if trailing.is_some() {
        tokens.pop();
    }
    let mut statements = Vec::new();
    if tokens.is_empty() {
        if let Some(trailing) = trailing {
            return Err(sql_error("Expected an SQL statement before the semicolon", sql, trailing));
        }
    } else {
        let mut start = 0;
        for slice in tokens.split(|token| token.kind == TokenKind::Punct(Punct::Semi)) {
            let (Some(first), Some(last)) = (slice.first(), slice.last()) else {
                let at = tokens.get(start).or(tokens.last()).map_or(Span::empty(0), |token| token.span);
                return Err(sql_error("Expected an SQL statement between semicolons", sql, at));
            };
            let span = SourceSpan { start: first.span.start, end: last.span.end };
            let syntax = parse_statement_syntax(source, span, slice, &syntax_memory)?;
            statements.push(StatementSyntax { syntax, memory: Arc::clone(&memory_owned) });
            start += slice.len() + 1;
        }
    }
    Ok(StatementSyntaxBatch { source: sql, memory: memory_owned, statements })
}

pub(super) fn parse_statement_syntax<'input>(
    source: StatementSource<'input>,
    span: SourceSpan,
    slice: &[Token],
    memory: &Arc<MemoryBudget>,
) -> Result<DeferredStatementSyntax<'input>> {
    let period_columns = slice
        .iter()
        .filter_map(|token| match &token.kind {
            TokenKind::Word { raw, .. } => {
                let name = raw.to_ascii_lowercase();
                is_period_or_archive_column(&name).then_some(name)
            }
            TokenKind::QuotedIdent(raw) => is_period_or_archive_column(raw).then(|| raw.clone()),
            _ => None,
        })
        .collect();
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
    crate::bind::unsupported("SQL GRANT and REVOKE are unsupported")
}

fn is_period_or_archive_column(name: &str) -> bool {
    rtdb_format::Period::from_name(name).is_some()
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
                .with_context("position", serde_json::json!(span.start + 1))
                .with_context("span", serde_json::json!({"start": span.start, "end": span.end}))
        }
    }
}

pub(crate) fn sql_error(message: impl rtdb_value::error::Wording, _source: &str, span: Span) -> Anomaly {
    Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, message)
        .with_context("position", serde_json::json!(span.start + 1))
        .with_context("span", serde_json::json!({"start": span.start, "end": span.end}))
}

fn located(error: Anomaly, span: Span) -> Anomaly {
    error
        .with_context("span", serde_json::json!({"start": span.start, "end": span.end}))
        .with_context("position", serde_json::json!(span.start + 1))
}

pub(crate) fn statement_span(statement: &ast::Statement) -> Span {
    match statement {
        ast::Statement::Query(s) => s.span,
        ast::Statement::Insert(s) => s.span,
        ast::Statement::Update(s) => s.span,
        ast::Statement::Delete(s) => s.span,
        ast::Statement::Erase(s) => s.span,
        ast::Statement::Patch(s) => s.span,
        ast::Statement::Assert(s) => s.span,
        ast::Statement::CreateTable(s) => s.span,
        ast::Statement::CreateIndex(s) => s.span,
        ast::Statement::DropIndex(s) => s.span,
        ast::Statement::Grant(s) => s.span,
        ast::Statement::Revoke(s) => s.span,
        ast::Statement::AttachDatabase(s) => s.span,
        ast::Statement::DetachDatabase(s) => s.span,
        ast::Statement::AlterUser(s) => s.span,
        ast::Statement::Control(c) => match c {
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
        },
        ast::Statement::Explain(s) => s.span,
        ast::Statement::Copy(s) => s.span,
    }
}

/// Assigns source-order anonymous parameters (`?` -> `$1`, `$2`, ...) inside a control statement.
pub(crate) fn assign_statement_params_simple(statement: &mut ast::Statement, next: &mut usize) {
    let mut assign_expr = |expr: &mut ast::Expr| assign_expr_simple(expr, next);
    match statement {
        ast::Statement::Control(control) => match control {
            ast::ControlStatement::Begin { modes, .. } | ast::ControlStatement::SetTransaction { modes, .. } => {
                for mode in modes {
                    assign_tx_mode_simple(mode, next);
                }
            }
            ast::ControlStatement::SetClockTime { value: ast::ClockTimeSetting::Expr(e), .. }
            | ast::ControlStatement::SetTimeZone { value: ast::TimeZoneSetting::Expr(e), .. }
            | ast::ControlStatement::SetAwaitToken { value: e, .. } => assign_expr(e),
            ast::ControlStatement::SetGeneric { values, .. } | ast::ControlStatement::Execute { args: values, .. } => {
                for e in values {
                    assign_expr(e);
                }
            }
            _ => {}
        },
        _ => {}
    }
}

fn assign_tx_mode_simple(mode: &mut ast::TransactionMode, next: &mut usize) {
    match mode {
        ast::TransactionMode::ReadOnlyWith(opts) | ast::TransactionMode::ReadWriteWith(opts) => {
            for opt in opts {
                assign_tx_mode_simple(opt, next);
            }
        }
        ast::TransactionMode::SnapshotTime(ast::ControlOptionValue::Expr(e))
        | ast::TransactionMode::SnapshotToken(ast::ControlOptionValue::Expr(e))
        | ast::TransactionMode::ClockTime(ast::ControlOptionValue::Expr(e))
        | ast::TransactionMode::AwaitToken(ast::ControlOptionValue::Expr(e))
        | ast::TransactionMode::TimeZone(ast::ControlOptionValue::Expr(e))
        | ast::TransactionMode::SystemTime(ast::ControlOptionValue::Expr(e))
        | ast::TransactionMode::Metadata(ast::ControlOptionValue::Expr(e))
        | ast::TransactionMode::Async(ast::ControlOptionValue::Expr(e)) => assign_expr_simple(e, next),
        _ => {}
    }
}

fn assign_expr_simple(expr: &mut ast::Expr, next: &mut usize) {
    match &mut expr.kind {
        ast::ExprKind::Parameter { index } if index.is_none() => {
            *index = Some(*next);
            *next += 1;
        }
        ast::ExprKind::Nested(e)
        | ast::ExprKind::Unary { expr: e, .. }
        | ast::ExprKind::IsTest { expr: e, .. }
        | ast::ExprKind::Cast { expr: e, .. }
        | ast::ExprKind::Extract { expr: e, .. }
        | ast::ExprKind::FieldAccess { expr: e, .. } => assign_expr_simple(e, next),
        ast::ExprKind::Binary { left, right, .. }
        | ast::ExprKind::Quantified { left, right, .. }
        | ast::ExprKind::IsDistinctFrom { left, right, .. }
        | ast::ExprKind::PeriodPredicate { left, right, .. }
        | ast::ExprKind::AtTimeZone { expr: left, zone: right }
        | ast::ExprKind::Position { needle: left, haystack: right, .. }
        | ast::ExprKind::Subscript { expr: left, index: right }
        | ast::ExprKind::Period { from: left, to: right } => {
            assign_expr_simple(left, next);
            assign_expr_simple(right, next);
        }
        ast::ExprKind::Between { expr, low, high, .. } => {
            assign_expr_simple(expr, next);
            assign_expr_simple(low, next);
            assign_expr_simple(high, next);
        }
        ast::ExprKind::InList { expr, list, .. } => {
            assign_expr_simple(expr, next);
            for item in list {
                assign_expr_simple(item, next);
            }
        }
        ast::ExprKind::Like { expr, pattern, escape, .. } => {
            assign_expr_simple(expr, next);
            assign_expr_simple(pattern, next);
            if let Some(esc) = escape {
                assign_expr_simple(esc, next);
            }
        }
        ast::ExprKind::LikeRegex { expr, pattern, flag, .. } => {
            assign_expr_simple(expr, next);
            assign_expr_simple(pattern, next);
            if let Some(f) = flag {
                assign_expr_simple(f, next);
            }
        }
        ast::ExprKind::Case { operand, branches, otherwise } => {
            if let Some(op) = operand {
                assign_expr_simple(op, next);
            }
            for (c, r) in branches {
                assign_expr_simple(c, next);
                assign_expr_simple(r, next);
            }
            if let Some(el) = otherwise {
                assign_expr_simple(el, next);
            }
        }
        ast::ExprKind::Call { args, order_by, within_group, filter, .. } => {
            for arg in args {
                if let ast::CallArg::Expr(e) = arg {
                    assign_expr_simple(e, next);
                }
            }
            for o in order_by {
                assign_expr_simple(&mut o.expr, next);
            }
            for o in within_group {
                assign_expr_simple(&mut o.expr, next);
            }
            if let Some(f) = filter {
                assign_expr_simple(f, next);
            }
        }
        ast::ExprKind::Substring { expr, from, length, .. } => {
            assign_expr_simple(expr, next);
            if let Some(f) = from {
                assign_expr_simple(f, next);
            }
            if let Some(l) = length {
                assign_expr_simple(l, next);
            }
        }
        ast::ExprKind::Overlay { expr, placing, from, length, .. } => {
            assign_expr_simple(expr, next);
            assign_expr_simple(placing, next);
            assign_expr_simple(from, next);
            if let Some(l) = length {
                assign_expr_simple(l, next);
            }
        }
        ast::ExprKind::Trim { chars, expr, .. } => {
            if let Some(c) = chars {
                assign_expr_simple(c, next);
            }
            assign_expr_simple(expr, next);
        }
        ast::ExprKind::Array(items) | ast::ExprKind::Tuple(items) => {
            for item in items {
                assign_expr_simple(item, next);
            }
        }
        ast::ExprKind::Record(fields) => {
            for (_, v) in fields {
                assign_expr_simple(v, next);
            }
        }
        _ => {}
    }
}

struct OperandResolver<'a> {
    source: &'a str,
    memory: &'a Arc<MemoryBudget>,
    next_anonymous: usize,
    count: usize,
    inline: Vec<InlineXtql>,
}

impl OperandResolver<'_> {
    fn allocate_param(&mut self, slot: Option<usize>, span: Span) -> Result<usize> {
        match slot {
            None => {
                let idx = self.next_anonymous;
                self.next_anonymous = idx
                    .checked_add(1)
                    .ok_or_else(|| sql_error("SQL parameter count overflow", self.source, span))?;
                Ok(idx)
            }
            Some(one_based) => one_based
                .checked_sub(1)
                .ok_or_else(|| sql_error("SQL parameters use ? or a positive $n index", self.source, span)),
        }
    }

    fn claim_param(&mut self, slot: Option<usize>, span: Span) -> Result<usize> {
        let index = self.allocate_param(slot, span)?;
        self.count = self.count.max(index + 1);
        Ok(index)
    }

    fn resolve_xtql(&mut self, xtql: &ast::EmbeddedXtql) -> Result<()> {
        let credit = rtdb_budget::credit::Credit::with_chunk(self.memory, 0);
        let query = rtdb_xtql::read_in(&xtql.text, &credit)
            .and_then(|form| rtdb_xtql::parse_query_in(&form, self.memory))
            .map_err(|err| located(err, xtql.literal_span))?;
        let arity = match &query {
            rtdb_xtql::Query::Function { parameters, .. } => Some(parameters.len()),
            _ => None,
        };
        let parameters: Vec<usize> = match &xtql.args {
            Some(args) => args
                .iter()
                .map(|&(slot, span)| self.allocate_param(slot, span))
                .collect::<Result<_>>()?,
            None => {
                let end = self
                    .next_anonymous
                    .checked_add(arity.unwrap_or(0))
                    .ok_or_else(|| sql_error("SQL parameter count overflow", self.source, xtql.span))?;
                let params = (self.next_anonymous..end).collect();
                self.next_anonymous = end;
                params
            }
        };
        if let Some(arity) = arity {
            if arity != parameters.len() {
                return Err(located(
                    Anomaly::from_code(crate::errors::FN_ARITY_ERROR, format!("XTQL fn expects {arity} argument(s), got {}", parameters.len())),
                    xtql.span,
                ));
            }
            if let Some(&max_idx) = parameters.iter().max() {
                self.count = self.count.max(max_idx + 1);
            }
        }
        let parameters = if arity.is_some() { parameters } else { Vec::new() };
        let bytes = std::mem::size_of::<InlineXtql>()
            .saturating_add(xtql.text.len())
            .saturating_add(std::mem::size_of_val(parameters.as_slice()));
        let metadata = self.memory.reserve(bytes).map_err(|error| located(error, xtql.literal_span))?;
        self.inline.push(InlineXtql { span: xtql.span, query, parameters, _metadata: metadata });
        Ok(())
    }

    fn visit_statement(&mut self, statement: &mut ast::Statement) -> Result<()> {
        match statement {
            ast::Statement::Query(query) => self.visit_query(query),
            ast::Statement::Insert(insert) => {
                match &mut insert.source {
                    ast::InsertSource::Query(query) => self.visit_query(query)?,
                    ast::InsertSource::Records(records) => {
                        for e in records {
                            self.visit_expr(e)?;
                        }
                    }
                }
                self.visit_select_items(&mut insert.returning)
            }
            ast::Statement::Update(update) => {
                for clause in &mut update.temporal {
                    self.visit_temporal(&mut clause.spec)?;
                }
                for a in &mut update.assignments {
                    self.visit_expr(&mut a.value)?;
                }
                for t in &mut update.from {
                    self.visit_table_with_joins(t)?;
                }
                if let Some(sel) = &mut update.selection {
                    self.visit_expr(sel)?;
                }
                self.visit_select_items(&mut update.returning)
            }
            ast::Statement::Delete(delete) => {
                for clause in &mut delete.temporal {
                    self.visit_temporal(&mut clause.spec)?;
                }
                if let Some(sel) = &mut delete.selection {
                    self.visit_expr(sel)?;
                }
                self.visit_select_items(&mut delete.returning)
            }
            ast::Statement::Erase(erase) => {
                for clause in &mut erase.temporal {
                    self.visit_temporal(&mut clause.spec)?;
                }
                if let Some(sel) = &mut erase.selection {
                    self.visit_expr(sel)?;
                }
                Ok(())
            }
            ast::Statement::Patch(patch) => {
                for clause in &mut patch.temporal {
                    self.visit_temporal(&mut clause.spec)?;
                }
                match &mut patch.source {
                    ast::InsertSource::Query(query) => self.visit_query(query),
                    ast::InsertSource::Records(records) => {
                        for e in records {
                            self.visit_expr(e)?;
                        }
                        Ok(())
                    }
                }
            }
            ast::Statement::Assert(assert) => self.visit_expr(&mut assert.expr),
            ast::Statement::Explain(explain) => self.visit_statement(&mut explain.statement),
            ast::Statement::Control(control) => self.visit_control(control),
            _ => Ok(()),
        }
    }

    fn visit_control(&mut self, control: &mut ast::ControlStatement) -> Result<()> {
        match control {
            ast::ControlStatement::Begin { modes, .. } | ast::ControlStatement::SetTransaction { modes, .. } => {
                for mode in modes {
                    self.visit_tx_mode(mode)?;
                }
            }
            ast::ControlStatement::SetClockTime { value: ast::ClockTimeSetting::Expr(e), .. }
            | ast::ControlStatement::SetTimeZone { value: ast::TimeZoneSetting::Expr(e), .. }
            | ast::ControlStatement::SetAwaitToken { value: e, .. } => self.visit_expr(e)?,
            ast::ControlStatement::SetGeneric { values, .. } | ast::ControlStatement::Execute { args: values, .. } => {
                for e in values {
                    self.visit_expr(e)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn visit_tx_mode(&mut self, mode: &mut ast::TransactionMode) -> Result<()> {
        match mode {
            ast::TransactionMode::ReadOnlyWith(opts) | ast::TransactionMode::ReadWriteWith(opts) => {
                for opt in opts {
                    self.visit_tx_mode(opt)?;
                }
            }
            ast::TransactionMode::SnapshotTime(ast::ControlOptionValue::Expr(e))
            | ast::TransactionMode::SnapshotToken(ast::ControlOptionValue::Expr(e))
            | ast::TransactionMode::ClockTime(ast::ControlOptionValue::Expr(e))
            | ast::TransactionMode::AwaitToken(ast::ControlOptionValue::Expr(e))
            | ast::TransactionMode::TimeZone(ast::ControlOptionValue::Expr(e))
            | ast::TransactionMode::SystemTime(ast::ControlOptionValue::Expr(e))
            | ast::TransactionMode::Metadata(ast::ControlOptionValue::Expr(e))
            | ast::TransactionMode::Async(ast::ControlOptionValue::Expr(e)) => self.visit_expr(e)?,
            _ => {}
        }
        Ok(())
    }

    fn visit_query(&mut self, query: &mut ast::Query) -> Result<()> {
        for setting in &mut query.settings {
            match setting {
                ast::Setting::KeyValue { value, .. } => self.visit_expr(value)?,
                ast::Setting::DefaultTemporal { spec, .. } => self.visit_temporal(spec)?,
            }
        }
        if let Some(with) = &mut query.with {
            for cte in &mut with.ctes {
                self.visit_query(&mut cte.query)?;
            }
        }
        self.visit_query_body(&mut query.body)?;
        for order in &mut query.order_by {
            self.visit_expr(&mut order.expr)?;
        }
        if let Some(limit) = &mut query.limit {
            self.visit_expr(limit)?;
        }
        if let Some(offset) = &mut query.offset {
            self.visit_expr(offset)?;
        }
        if let Some(fetch) = &mut query.fetch
            && let Some(count) = &mut fetch.count
        {
            self.visit_expr(count)?;
        }
        Ok(())
    }

    fn visit_query_body(&mut self, body: &mut ast::QueryBody) -> Result<()> {
        match body {
            ast::QueryBody::Select(select) => self.visit_select(select, false),
            ast::QueryBody::FromPipeline(pipeline) => {
                for t in &mut pipeline.from {
                    self.visit_table_with_joins(t)?;
                }
                for tail in &mut pipeline.tails {
                    match tail {
                        ast::FromPipelineTail::Where(e) => self.visit_expr(e)?,
                        ast::FromPipelineTail::Select(s) => self.visit_select(s, true)?,
                    }
                }
                Ok(())
            }
            ast::QueryBody::Values(values) => {
                for row in &mut values.rows {
                    match row {
                        ast::ValuesRow::Tuple { exprs, .. } => {
                            for e in exprs {
                                self.visit_expr(e)?;
                            }
                        }
                        ast::ValuesRow::Scalar(e) => self.visit_expr(e)?,
                    }
                }
                Ok(())
            }
            ast::QueryBody::Records(records) => {
                for e in records {
                    self.visit_expr(e)?;
                }
                Ok(())
            }
            ast::QueryBody::SetOperation { left, right, .. } => {
                self.visit_query_body(left)?;
                self.visit_query_body(right)
            }
            ast::QueryBody::Parenthesized(q) => self.visit_query(q),
            ast::QueryBody::Xtql(xtql) => self.resolve_xtql(xtql),
        }
    }

    fn visit_select_items(&mut self, items: &mut [ast::SelectItem]) -> Result<()> {
        for item in items {
            if let ast::SelectItem::Expr { expr, .. } = item {
                self.visit_expr(expr)?;
            }
        }
        Ok(())
    }

    fn visit_select(&mut self, select: &mut ast::Select, from_pipeline: bool) -> Result<()> {
        if !from_pipeline {
            self.visit_select_items(&mut select.projection)?;
        }
        for table in &mut select.from {
            self.visit_table_with_joins(table)?;
        }
        if let Some(sel) = &mut select.selection {
            self.visit_expr(sel)?;
        }
        for group in &mut select.group_by {
            self.visit_expr(group)?;
        }
        if let Some(having) = &mut select.having {
            self.visit_expr(having)?;
        }
        if from_pipeline {
            self.visit_select_items(&mut select.projection)?;
        }
        for w in &mut select.named_windows {
            for p in &mut w.spec.partition_by {
                self.visit_expr(p)?;
            }
            for o in &mut w.spec.order_by {
                self.visit_expr(&mut o.expr)?;
            }
        }
        Ok(())
    }

    fn visit_table_with_joins(&mut self, table: &mut ast::TableWithJoins) -> Result<()> {
        self.visit_table_factor(&mut table.relation)?;
        for join in &mut table.joins {
            self.visit_table_factor(&mut join.relation)?;
            if let ast::JoinConstraint::On(e) = &mut join.constraint {
                self.visit_expr(e)?;
            }
        }
        Ok(())
    }

    fn visit_table_factor(&mut self, factor: &mut ast::TableFactor) -> Result<()> {
        match factor {
            ast::TableFactor::Table { temporal, .. } => {
                for clause in temporal {
                    self.visit_temporal(&mut clause.spec)?;
                }
                Ok(())
            }
            ast::TableFactor::Derived { subquery, .. } => self.visit_query(subquery),
            ast::TableFactor::Unnest { expr, .. } | ast::TableFactor::ExpressionDerived { expr, .. } => {
                self.visit_expr(expr)
            }
            ast::TableFactor::TableFunction { args, .. } => {
                for arg in args {
                    self.visit_expr(arg)?;
                }
                Ok(())
            }
            ast::TableFactor::NestedJoin { inner, .. } => self.visit_table_with_joins(inner),
            ast::TableFactor::Xtql { xtql, .. } => self.resolve_xtql(xtql),
        }
    }

    fn visit_temporal(&mut self, spec: &mut ast::TemporalSpec) -> Result<()> {
        match spec {
            ast::TemporalSpec::All => Ok(()),
            ast::TemporalSpec::AsOf(e) => self.visit_expr(e),
            ast::TemporalSpec::FromTo { from, to } => {
                self.visit_expr(from)?;
                if let Some(to) = to {
                    self.visit_expr(to)?;
                }
                Ok(())
            }
            ast::TemporalSpec::Between { start, end } => {
                self.visit_expr(start)?;
                self.visit_expr(end)
            }
        }
    }

    fn visit_expr(&mut self, expr: &mut ast::Expr) -> Result<()> {
        stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || self.visit_expr_inner(expr))
    }

    fn visit_expr_inner(&mut self, expr: &mut ast::Expr) -> Result<()> {
        let span = expr.span;
        match &mut expr.kind {
            ast::ExprKind::Parameter { index } => {
                let claimed = self.claim_param(*index, span)?;
                *index = Some(claimed + 1);
            }
            ast::ExprKind::Nested(e)
            | ast::ExprKind::Unary { expr: e, .. }
            | ast::ExprKind::IsTest { expr: e, .. }
            | ast::ExprKind::Cast { expr: e, .. }
            | ast::ExprKind::Extract { expr: e, .. }
            | ast::ExprKind::FieldAccess { expr: e, .. } => self.visit_expr(e)?,
            ast::ExprKind::Binary { left, right, .. }
            | ast::ExprKind::Quantified { left, right, .. }
            | ast::ExprKind::IsDistinctFrom { left, right, .. }
            | ast::ExprKind::PeriodPredicate { left, right, .. }
            | ast::ExprKind::AtTimeZone { expr: left, zone: right }
            | ast::ExprKind::Position { needle: left, haystack: right, .. }
            | ast::ExprKind::Subscript { expr: left, index: right }
            | ast::ExprKind::Period { from: left, to: right } => {
                self.visit_expr(left)?;
                self.visit_expr(right)?;
            }
            ast::ExprKind::Between { expr, low, high, .. } => {
                self.visit_expr(expr)?;
                self.visit_expr(low)?;
                self.visit_expr(high)?;
            }
            ast::ExprKind::InList { expr, list, .. } => {
                self.visit_expr(expr)?;
                for item in list {
                    self.visit_expr(item)?;
                }
            }
            ast::ExprKind::InSubquery { expr, subquery, .. } => {
                self.visit_expr(expr)?;
                self.visit_query(subquery)?;
            }
            ast::ExprKind::Like { expr, pattern, escape, .. } => {
                self.visit_expr(expr)?;
                self.visit_expr(pattern)?;
                if let Some(esc) = escape {
                    self.visit_expr(esc)?;
                }
            }
            ast::ExprKind::LikeRegex { expr, pattern, flag, .. } => {
                self.visit_expr(expr)?;
                self.visit_expr(pattern)?;
                if let Some(f) = flag {
                    self.visit_expr(f)?;
                }
            }
            ast::ExprKind::Case { operand, branches, otherwise } => {
                if let Some(op) = operand {
                    self.visit_expr(op)?;
                }
                for (c, r) in branches {
                    self.visit_expr(c)?;
                    self.visit_expr(r)?;
                }
                if let Some(el) = otherwise {
                    self.visit_expr(el)?;
                }
            }
            ast::ExprKind::Call { args, order_by, within_group, filter, over, .. } => {
                for arg in args {
                    if let ast::CallArg::Expr(e) = arg {
                        self.visit_expr(e)?;
                    }
                }
                for o in order_by {
                    self.visit_expr(&mut o.expr)?;
                }
                for o in within_group {
                    self.visit_expr(&mut o.expr)?;
                }
                if let Some(f) = filter {
                    self.visit_expr(f)?;
                }
                if let Some(ast::WindowRef::Inline(spec)) = over {
                    for p in &mut spec.partition_by {
                        self.visit_expr(p)?;
                    }
                    for o in &mut spec.order_by {
                        self.visit_expr(&mut o.expr)?;
                    }
                }
            }
            ast::ExprKind::Substring { expr, from, length, .. } => {
                self.visit_expr(expr)?;
                if let Some(f) = from {
                    self.visit_expr(f)?;
                }
                if let Some(l) = length {
                    self.visit_expr(l)?;
                }
            }
            ast::ExprKind::Overlay { expr, placing, from, length, .. } => {
                self.visit_expr(expr)?;
                self.visit_expr(placing)?;
                self.visit_expr(from)?;
                if let Some(l) = length {
                    self.visit_expr(l)?;
                }
            }
            ast::ExprKind::Trim { chars, expr, .. } => {
                if let Some(c) = chars {
                    self.visit_expr(c)?;
                }
                self.visit_expr(expr)?;
            }
            ast::ExprKind::Array(items) | ast::ExprKind::Tuple(items) => {
                for item in items {
                    self.visit_expr(item)?;
                }
            }
            ast::ExprKind::Record(fields) => {
                for (_, v) in fields {
                    self.visit_expr(v)?;
                }
            }
            ast::ExprKind::Subquery(q)
            | ast::ExprKind::Exists { subquery: q, .. }
            | ast::ExprKind::NestOne(q)
            | ast::ExprKind::NestMany(q)
            | ast::ExprKind::ArraySubquery(q) => self.visit_query(q)?,
            ast::ExprKind::Literal(_)
            | ast::ExprKind::BinaryString { .. }
            | ast::ExprKind::Ident(_)
            | ast::ExprKind::CompoundIdent(_)
            | ast::ExprKind::Niladic(_) => {}
        }
        Ok(())
    }
}
