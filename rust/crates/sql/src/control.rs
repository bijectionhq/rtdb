use std::{collections::BTreeMap, mem::size_of, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::copy_format::CopyFormat;
use rtdb_plan::{
    AccessMode, ControlAccessOptions, ControlCommitMode, ControlStatement, ControlValue, DiscardTarget,
    ReadOnlyOptions, ReadWriteOptions, ResetTarget, SourceSpan, TransactionOptions,
};
use rtdb_sql_syntax::{
    Lexer, ParseBudget, Punct, Span, Token, TokenKind, ast, parse_tokens_statement,
};
use rtdb_value::error::{Anomaly, Result};

use crate::PrepareOptions;
use crate::parse::{StatementSource, parse_error_to_anomaly, sql_error};

/// Binds control expressions in the caller's existing budget after parsing the command.
pub fn parse_control_in(source: &str, options: &PrepareOptions, memory: &Arc<MemoryBudget>) -> Result<Option<ControlStatement>> {
    parse_control_syntax_in(source, memory)?.map(|syntax| syntax.bind(options)).transpose()
}

/// A bound control command that retains its parsing and binding allowance until dropped.
#[derive(Debug)]
pub struct AdmittedControl {
    statement: ControlStatement,
    _reservation: Arc<MemoryReservation>,
}

impl AdmittedControl {
    /// Borrows the command while its allowance is held.
    pub fn statement(&self) -> &ControlStatement {
        &self.statement
    }
}

/// Validates the full SQL input lexically, then parses and binds recognized controls.
/// With sufficient budget, a lexically valid input without a control head returns `None` and releases the classification allowance.
/// A refused reservation can return before syntax or binding errors.
pub fn parse_admitted_control_in(source: &str, options: &PrepareOptions, memory: &Arc<MemoryBudget>) -> Result<Option<AdmittedControl>> {
    let reservation;
    let syntax = {
        let lexical_bytes = source
            .len()
            .checked_mul(4)
            .and_then(|n| n.checked_add(256))
            .ok_or_else(control_size)?;
        let _lexical = memory.reserve(lexical_bytes)?;
        let mut budget = ParseBudget::new(Arc::clone(memory));
        let mut tokens = Lexer::new(source)
            .tokenize(&mut budget)
            .map_err(|err| parse_error_to_anomaly(err, source))?;
        if !probe_control(source, &mut tokens)? {
            return Ok(None);
        }
        reservation = memory.reserve(control_parser_bytes(source.len(), tokens.len())?)?;
        parse_control_tokens(StatementSource::full(source), &tokens, memory)?
    };
    syntax
        .map(|syntax| {
            syntax
                .bind(options)
                .map(|statement| AdmittedControl { statement, _reservation: reservation })
        })
        .transpose()
}

fn control_size() -> Anomaly {
    Anomaly::from_code(crate::errors::CONTROL_SIZE, "SQL control statement exceeds addressable memory")
}

fn control_parser_bytes(source_len: usize, tokens: usize) -> Result<usize> {
    let per_token = 4 * (size_of::<Token>() + size_of::<ast::Expr>() + size_of::<rtdb_plan::Expr>()) + 64;
    source_len
        .checked_mul(8)
        .and_then(|payload| tokens.checked_mul(per_token)?.checked_add(payload)?.checked_add(8192))
        .ok_or_else(control_size)
}

/// A parsed session command whose expressions bind against the later statement context.
#[derive(Debug)]
pub struct ParsedControl<'input> {
    source: StatementSource<'input>,
    memory: Arc<MemoryBudget>,
    syntax: ControlStatement<ast::Expr>,
}

#[derive(Debug)]
pub(super) struct RetainedControlSyntax {
    span: rtdb_plan::SourceSpan,
    syntax: ControlStatement<ast::Expr>,
}

impl<'input> ParsedControl<'input> {
    /// Returns the original text of this control command.
    pub fn source(&self) -> &'input str {
        self.source.text()
    }

    pub(super) fn into_retained(self) -> RetainedControlSyntax {
        RetainedControlSyntax { span: self.source.span(), syntax: self.syntax }
    }

    /// Determines whether Simple Query starts an implicit transaction around this command.
    pub fn starts_implicit_transaction(&self) -> bool {
        !self.syntax.is_show()
            && !matches!(
                self.syntax,
                ControlStatement::Begin(_)
                    | ControlStatement::Discard(_)
                    | ControlStatement::CloseAll
                    | ControlStatement::UnlistenAll
                    | ControlStatement::Reset(ResetTarget::All)
                    | ControlStatement::SetTransaction(_)
                    | ControlStatement::SetClockTime(_)
                    | ControlStatement::CopyIn { .. }
            )
    }

    /// Compiles the control expressions using their original source and budget.
    pub fn bind(self, options: &PrepareOptions) -> Result<ControlStatement> {
        bind_control_expressions(self.syntax, self.source.input, options, &self.memory)
    }
}

pub(super) fn bind_control_expressions(
    syntax: ControlStatement<ast::Expr>,
    source: &str,
    options: &PrepareOptions,
    memory: &Arc<MemoryBudget>,
) -> Result<ControlStatement> {
    let bind = |expression| crate::bind::control_expression(source, &expression, options, memory);
    syntax.try_map_expressions(bind, |expression| match crate::bind::clock_timestamp_literal(&expression)? {
        Some(text) => Ok(ControlValue::TimestampLiteral(text)),
        None => bind(expression).map(ControlValue::Expression),
    })
}

impl RetainedControlSyntax {
    pub(super) fn span(&self) -> rtdb_plan::SourceSpan {
        self.span
    }

    pub(super) fn with_input<'input>(
        &self,
        input: &'input str,
        memory: &Arc<MemoryBudget>,
    ) -> ParsedControl<'input> {
        ParsedControl {
            source: StatementSource::bounded(input, self.span),
            memory: Arc::clone(memory),
            syntax: self.syntax.clone(),
        }
    }
}

/// Parses the outer control command and retains its expression syntax for binding.
pub fn parse_control_syntax_in<'input>(source: &'input str, memory: &Arc<MemoryBudget>) -> Result<Option<ParsedControl<'input>>> {
    let mut budget = ParseBudget::new(Arc::clone(memory));
    let mut tokens = Lexer::new(source)
        .tokenize(&mut budget)
        .map_err(|err| parse_error_to_anomaly(err, source))?;
    if !probe_control(source, &mut tokens)? {
        return Ok(None);
    }
    parse_control_tokens(StatementSource::full(source), &tokens, memory)
}

fn probe_control(source: &str, tokens: &mut Vec<Token>) -> Result<bool> {
    if matches!(tokens.last().map(|t| &t.kind), Some(TokenKind::Eof)) {
        tokens.pop();
    }
    if tokens.last().is_some_and(|t| t.kind == TokenKind::Punct(Punct::Semi)) {
        tokens.pop();
    }
    let Some(first) = tokens.first().filter(|first| is_control_head(first)) else {
        return Ok(false);
    };
    if tokens.iter().any(|token| token.kind == TokenKind::Punct(Punct::Semi)) {
        return Err(sql_error("A control statement must contain exactly one statement", source, first.span));
    }
    Ok(true)
}

pub(super) fn is_control_head(first: &Token) -> bool {
    matches!(
        &first.kind,
        TokenKind::Word { keyword: Some(kw), .. }
            if matches!(
                kw.canonical,
                "BEGIN" | "START" | "SET" | "RESET" | "COMMIT" | "ROLLBACK" | "DISCARD" | "CLOSE" | "UNLISTEN" | "SHOW" | "PREPARE" | "EXECUTE" | "COPY"
            )
    )
}

/// The name of a leading `PREPARE`, the span of that keyword, and the tokens after `AS`, of which there is at least one.
pub(super) fn prepare_name<'t>(input: &str, tokens: &'t [Token]) -> Result<Option<(String, Span, &'t [Token])>> {
    let Some(Token { kind: TokenKind::Word { keyword: Some(kw), .. }, span: prepare }) = tokens.first() else {
        return Ok(None);
    };
    if kw.canonical != "PREPARE" {
        return Ok(None);
    }
    let Some(name_tok) = tokens.get(1) else {
        return Err(sql_error("Expected a prepared statement name", input, *prepare));
    };
    let name = match &name_tok.kind {
        TokenKind::QuotedIdent(s) => s.clone(),
        TokenKind::Word { raw, keyword } if !keyword.is_some_and(|kw| kw.is_reserved()) => {
            raw.to_ascii_lowercase()
        }
        _ => return Err(sql_error("Expected a prepared statement name", input, name_tok.span)),
    };
    let Some((as_tok, body)) = tokens.get(2..).and_then(<[Token]>::split_first) else {
        return Err(sql_error("Expected AS", input, name_tok.span));
    };
    if !matches!(&as_tok.kind, TokenKind::Word { keyword: Some(kw), .. } if kw.canonical == "AS") {
        return Err(sql_error("Expected AS", input, as_tok.span));
    }
    if body.first().is_none_or(|token| matches!(token.kind, TokenKind::Eof)) {
        return Err(sql_error("PREPARE requires a statement", input, as_tok.span));
    }
    Ok(Some((name, *prepare, body)))
}

pub(super) fn parse_control_tokens<'input>(
    source: StatementSource<'input>,
    tokens: &[Token],
    memory: &Arc<MemoryBudget>,
) -> Result<Option<ParsedControl<'input>>> {
    let Some(first) = tokens.first() else {
        return Ok(None);
    };
    if !is_control_head(first) {
        return Ok(None);
    }
    if let Some((name, prepare, body)) = prepare_name(source.input, tokens)? {
        let last = body.iter().rfind(|t| !matches!(t.kind, TokenKind::Eof));
        let (Some(first), Some(last)) = (body.first(), last) else {
            return Err(sql_error("PREPARE requires a statement", source.input, prepare));
        };
        let span = SourceSpan { start: first.span.start, end: last.span.end };
        let body_text = StatementSource::bounded(source.input, span).text();
        return Ok(Some(ParsedControl {
            source,
            memory: Arc::clone(memory),
            syntax: ControlStatement::Prepare { name, source: body_text.into() },
        }));
    }
    let mut budget = ParseBudget::new(Arc::clone(memory));
    let mut stmt = parse_tokens_statement(tokens.to_vec(), &mut budget)
        .map_err(|err| parse_error_to_anomaly(err, source.input))?;
    // Assign source-order anonymous parameters (`?` -> `$n`) inside control expressions.
    let mut next_param = 1usize;
    assign_control_params(&mut stmt.statement, &mut next_param);
    let control = lower_control_statement(source.input, stmt.statement)?;
    Ok(Some(ParsedControl { source, memory: Arc::clone(memory), syntax: control }))
}

pub(super) fn lower_control_statement(input: &str, statement: ast::Statement) -> Result<ControlStatement<ast::Expr>> {
    match statement {
        ast::Statement::Control(control) => lower_control(input, control),
        ast::Statement::Copy(copy) => lower_copy(input, *copy),
        other => Err(sql_error(format!("Unexpected statement in control position: {other:?}"), input, Span::empty(0))),
    }
}

pub(super) fn lower_control(input: &str, control: ast::ControlStatement) -> Result<ControlStatement<ast::Expr>> {
    match control {
        ast::ControlStatement::Begin { modes, span } => Ok(ControlStatement::Begin(lower_tx_options(input, modes, span)?)),
        ast::ControlStatement::SetTransaction { modes, span } => {
            Ok(ControlStatement::SetTransaction(lower_tx_options(input, modes, span)?))
        }
        ast::ControlStatement::SetSessionCharacteristics { access, .. } => {
            Ok(ControlStatement::SetSessionCharacteristics(access.map(|a| match a {
                ast::AccessMode::ReadOnly => AccessMode::ReadOnly,
                ast::AccessMode::ReadWrite => AccessMode::ReadWrite,
            })))
        }
        ast::ControlStatement::Reset { target, .. } => Ok(ControlStatement::Reset(match target {
            ast::ResetTarget::All => ResetTarget::All,
            ast::ResetTarget::Setting(name) => ResetTarget::Setting(name.value.to_lowercase()),
        })),
        ast::ControlStatement::Commit { mode, .. } => Ok(ControlStatement::Commit(mode.map(|m| match m {
            ast::CommitMode::Sync => ControlCommitMode::Sync,
            ast::CommitMode::Async => ControlCommitMode::Async,
        }))),
        ast::ControlStatement::Rollback { .. } => Ok(ControlStatement::Rollback),
        ast::ControlStatement::CloseAll { .. } => Ok(ControlStatement::CloseAll),
        ast::ControlStatement::UnlistenAll { .. } => Ok(ControlStatement::UnlistenAll),
        ast::ControlStatement::SetClockTime { value, .. } => Ok(ControlStatement::SetClockTime(match value {
            ast::ClockTimeSetting::Default => ControlValue::Default,
            ast::ClockTimeSetting::Expr(expr) => ControlValue::Expression(expr),
        })),
        // The zone of the open transaction alone: its commit keeps the zone of the session.
        ast::ControlStatement::SetTimeZone { local: true, value: ast::TimeZoneSetting::Default, .. } => {
            Ok(ControlStatement::SetTransaction(TransactionOptions { access: None, timezone: Some(ControlValue::Default) }))
        }
        ast::ControlStatement::SetTimeZone { local, value, span } => {
            let expr = match value {
                ast::TimeZoneSetting::Default => ast::Expr {
                    kind: ast::ExprKind::Literal(ast::Literal::String("DEFAULT".into())),
                    span,
                },
                ast::TimeZoneSetting::Local => ast::Expr {
                    kind: ast::ExprKind::Literal(ast::Literal::String("LOCAL".into())),
                    span,
                },
                ast::TimeZoneSetting::Expr(expr) => expr,
            };
            Ok(if local {
                ControlStatement::SetTransaction(TransactionOptions { access: None, timezone: Some(ControlValue::Expression(expr)) })
            } else {
                ControlStatement::SetTimeZone(expr)
            })
        }
        ast::ControlStatement::SetAwaitToken { value, .. } => Ok(ControlStatement::SetAwaitToken(value)),
        ast::ControlStatement::SetGeneric { name, values, is_default, span, .. } => {
            let param_name = name
                .parts
                .first()
                .map(|p| p.value.to_lowercase())
                .unwrap_or_default();
            if is_default {
                return Ok(ControlStatement::Reset(ResetTarget::Setting(param_name)));
            }
            let mut values = values.into_iter();
            let (Some(value), None) = (values.next(), values.next()) else {
                return Err(sql_error("Session parameter requires a literal", input, span));
            };
            if !is_literal(&value) {
                return Err(sql_error("Session parameter requires a literal", input, value.span));
            }
            Ok(ControlStatement::SetParameter { name: param_name, value })
        }
        ast::ControlStatement::ShowTransactionIsolationLevel { .. } => {
            Ok(ControlStatement::ShowTransactionIsolationLevel)
        }
        ast::ControlStatement::Show { name, is_time_zone, .. } => {
            if is_time_zone {
                return Ok(ControlStatement::Show { name: "timezone".into() });
            }
            let Some(ident) = name.parts.first() else {
                return Err(sql_error("SHOW requires a parameter name", input, Span::empty(0)));
            };
            let lower = ident.value.to_lowercase();
            if ident.quoted && matches!(lower.as_str(), "clock_time" | "snapshot_token" | "timezone") {
                Ok(ControlStatement::ShowSessionParameter { name: lower })
            } else {
                Ok(ControlStatement::Show { name: lower })
            }
        }
        ast::ControlStatement::Discard { target, .. } => Ok(ControlStatement::Discard(match target {
            ast::DiscardTarget::All => DiscardTarget::All,
            ast::DiscardTarget::Plans => DiscardTarget::Plans,
            ast::DiscardTarget::Sequences => DiscardTarget::Sequences,
            ast::DiscardTarget::Temp => DiscardTarget::Temporary,
        })),
        ast::ControlStatement::Prepare { name, statement, .. } => {
            let body_span = statement_span(&statement);
            let source_text = input.get(body_span.start..body_span.end).unwrap_or("");
            Ok(ControlStatement::Prepare { name: name.normalized(), source: source_text.into() })
        }
        ast::ControlStatement::Execute { name, args, .. } => {
            Ok(ControlStatement::Execute { name: name.normalized(), arguments: args })
        }
    }
}

fn lower_copy(input: &str, copy: ast::CopyStatement) -> Result<ControlStatement<ast::Expr>> {
    match (copy.target, copy.direction) {
        (ast::CopyTarget::Query { query_span, .. }, ast::CopyDirection::ToStdout) => {
            if copy.formats != ["arrow-stream"] {
                return Err(sql_error("COPY TO requires the arrow-stream format", input, copy.span));
            }
            let query_text = input.get(query_span.start..query_span.end).unwrap_or("");
            Ok(ControlStatement::CopyOut { query: query_text.into() })
        }
        (ast::CopyTarget::Table { name, .. }, ast::CopyDirection::FromStdin) => {
            let table = crate::bind::identifiers(&name);
            let format = copy.formats.first().and_then(|f| match f.as_str() {
                "transit-json" => Some(CopyFormat::TransitJson),
                "transit-msgpack" => Some(CopyFormat::TransitMsgpack),
                "arrow-file" => Some(CopyFormat::ArrowFile),
                "arrow-stream" => Some(CopyFormat::ArrowStream),
                _ => None,
            });
            Ok(ControlStatement::CopyIn { table, format })
        }
        _ => Err(sql_error("Invalid COPY statement direction", input, copy.span)),
    }
}

fn lower_tx_options(input: &str, modes: Vec<ast::TransactionMode>, span: Span) -> Result<TransactionOptions<ast::Expr>> {
    let has_with_group = modes
        .iter()
        .any(|m| matches!(m, ast::TransactionMode::ReadOnlyWith(_) | ast::TransactionMode::ReadWriteWith(_)));
    if has_with_group {
        let mut options = TransactionOptions::default();
        for mode in modes {
            match mode {
                ast::TransactionMode::IsolationLevel(_) => {}
                ast::TransactionMode::ReadOnlyWith(opts) => {
                    let group = finish_tx_options(input, Some(AccessMode::ReadOnly), collect_tx_opts(input, opts)?, span)?;
                    options.access = group.access;
                    if group.timezone.is_some() {
                        options.timezone = group.timezone;
                    }
                }
                ast::TransactionMode::ReadWriteWith(opts) => {
                    let group = finish_tx_options(input, Some(AccessMode::ReadWrite), collect_tx_opts(input, opts)?, span)?;
                    options.access = group.access;
                    if group.timezone.is_some() {
                        options.timezone = group.timezone;
                    }
                }
                _ => return Err(sql_error("Invalid transaction option group", input, span)),
            }
        }
        return Ok(options);
    }
    let mut access = None;
    let mut values = BTreeMap::new();
    for mode in modes {
        match mode {
            ast::TransactionMode::ReadOnly => {
                if access.is_some() {
                    return Err(sql_error("Transaction access mode was specified more than once", input, span));
                }
                access = Some(AccessMode::ReadOnly);
            }
            ast::TransactionMode::ReadWrite => {
                if access.is_some() {
                    return Err(sql_error("Transaction access mode was specified more than once", input, span));
                }
                access = Some(AccessMode::ReadWrite);
            }
            ast::TransactionMode::IsolationLevel(_) => {}
            other => insert_tx_opt(input, &mut values, other)?,
        }
    }
    finish_tx_options(input, access, values, span)
}

fn collect_tx_opts(input: &str, opts: Vec<ast::TransactionMode>) -> Result<BTreeMap<&'static str, ControlValue<ast::Expr>>> {
    let mut values = BTreeMap::new();
    for opt in opts {
        insert_tx_opt(input, &mut values, opt)?;
    }
    Ok(values)
}

fn insert_tx_opt(
    input: &str,
    values: &mut BTreeMap<&'static str, ControlValue<ast::Expr>>,
    mode: ast::TransactionMode,
) -> Result<()> {
    let convert = |val: ast::ControlOptionValue, literal_only: bool| -> Result<ControlValue<ast::Expr>> {
        match val {
            ast::ControlOptionValue::Default => Ok(ControlValue::Default),
            ast::ControlOptionValue::Expr(expr) => {
                if literal_only && !is_literal(&expr) {
                    return Err(sql_error("ASYNC requires a literal or DEFAULT", input, expr.span));
                }
                Ok(ControlValue::Expression(expr))
            }
        }
    };
    match mode {
        ast::TransactionMode::TimeZone(v) => { values.insert("timezone", convert(v, false)?); }
        ast::TransactionMode::SnapshotToken(v) => { values.insert("snapshot_token", convert(v, false)?); }
        ast::TransactionMode::SnapshotTime(v) => { values.insert("snapshot_time", convert(v, false)?); }
        ast::TransactionMode::ClockTime(v) => { values.insert("clock_time", convert(v, false)?); }
        ast::TransactionMode::AwaitToken(v) => { values.insert("await_token", convert(v, false)?); }
        ast::TransactionMode::SystemTime(v) => { values.insert("system_time", convert(v, false)?); }
        ast::TransactionMode::Metadata(v) => { values.insert("metadata", convert(v, false)?); }
        ast::TransactionMode::Async(v) => { values.insert("async", convert(v, true)?); }
        _ => {}
    }
    Ok(())
}

fn finish_tx_options(
    input: &str,
    access: Option<AccessMode>,
    mut values: BTreeMap<&'static str, ControlValue<ast::Expr>>,
    span: Span,
) -> Result<TransactionOptions<ast::Expr>> {
    let timezone = values.remove("timezone");
    let access = match access {
        Some(AccessMode::ReadOnly) => Some(ControlAccessOptions::ReadOnly(ReadOnlyOptions {
            snapshot_token: values.remove("snapshot_token"),
            snapshot_time: values.remove("snapshot_time"),
            clock_time: values.remove("clock_time"),
            await_token: values.remove("await_token"),
        })),
        Some(AccessMode::ReadWrite) => Some(ControlAccessOptions::ReadWrite(ReadWriteOptions {
            system_time: values.remove("system_time"),
            metadata: values.remove("metadata"),
            asynchronous: values.remove("async"),
        })),
        None => None,
    };
    if !values.is_empty() {
        return Err(sql_error("Transaction option does not belong to the declared access mode", input, span));
    }
    Ok(TransactionOptions { access, timezone })
}

fn is_literal(expression: &ast::Expr) -> bool {
    match &expression.kind {
        ast::ExprKind::Literal(ast::Literal::Null | ast::Literal::Bool(_) | ast::Literal::Number(_) | ast::Literal::String(_) | ast::Literal::Interval { .. }) => true,
        ast::ExprKind::Literal(ast::Literal::TypedString { data_type, .. }) => matches!(
            data_type,
            ast::DataType::Date
                | ast::DataType::Uuid
                | ast::DataType::Uri
                | ast::DataType::Keyword
                | ast::DataType::Duration(None)
                | ast::DataType::Time { precision: None, with_time_zone: false }
                | ast::DataType::Timestamp { precision: None, is_timestamptz: false, .. }
        ),
        ast::ExprKind::BinaryString { .. } => true,
        ast::ExprKind::Unary { op: ast::UnaryOp::Plus | ast::UnaryOp::Minus, expr } => {
            matches!(expr.kind, ast::ExprKind::Literal(ast::Literal::Number(_)))
        }
        _ => false,
    }
}

fn assign_control_params(statement: &mut ast::Statement, next: &mut usize) {
    crate::parse::assign_statement_params_simple(statement, next);
}

fn statement_span(statement: &ast::Statement) -> Span {
    crate::parse::statement_span(statement)
}
