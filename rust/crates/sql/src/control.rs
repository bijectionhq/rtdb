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

#[path = "control_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_step;
use control_step::{self as step, Probe, Setting, Shape, Shown, Zone};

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
        let _lexical = memory.reserve(step::lexical_bytes(source.len()).ok_or_else(control_size)?)?;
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
    step::parser_bytes(source_len, tokens.checked_mul(per_token)).ok_or_else(control_size)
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
        let outside = matches!(
            self.syntax,
            ControlStatement::Begin(_)
                | ControlStatement::Discard(_)
                | ControlStatement::CloseAll
                | ControlStatement::UnlistenAll
                | ControlStatement::Reset(ResetTarget::All)
                | ControlStatement::SetTransaction(_)
                | ControlStatement::SetClockTime(_)
                | ControlStatement::CopyIn { .. }
        );
        step::starts_transaction(self.syntax.is_show(), outside)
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

/// Takes the end of the source and one semicolon before it off the tokens.
fn trim_end(tokens: &mut Vec<Token>) {
    if matches!(tokens.last().map(|t| &t.kind), Some(TokenKind::Eof)) {
        tokens.pop();
    }
    if tokens.last().is_some_and(|t| t.kind == TokenKind::Punct(Punct::Semi)) {
        tokens.pop();
    }
}

fn probe_control(source: &str, tokens: &mut Vec<Token>) -> Result<bool> {
    trim_end(tokens);
    let Some(first) = tokens.first() else { return Ok(false) };
    let separated = tokens.iter().any(|token| token.kind == TokenKind::Punct(Punct::Semi));
    match step::probed(is_control_head(first), separated) {
        Probe::Other => Ok(false),
        Probe::Several => Err(sql_error("A control statement must contain exactly one statement", source, first.span)),
        Probe::Control => Ok(true),
    }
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
    let name = prepared_ident(input, name_tok)?;
    Ok(Some((name, *prepare, prepared_body(input, name_tok, tokens)?)))
}

fn prepared_ident(input: &str, name: &Token) -> Result<String> {
    match &name.kind {
        TokenKind::QuotedIdent(s) => Ok(s.clone()),
        TokenKind::Word { raw, keyword } if !keyword.is_some_and(|kw| kw.is_reserved()) => Ok(raw.to_ascii_lowercase()),
        _ => Err(sql_error("Expected a prepared statement name", input, name.span)),
    }
}

/// The tokens after `AS`, which follows the name.
fn prepared_body<'t>(input: &str, name: &Token, tokens: &'t [Token]) -> Result<&'t [Token]> {
    let Some((as_tok, body)) = tokens.get(2..).and_then(<[Token]>::split_first) else {
        return Err(sql_error("Expected AS", input, name.span));
    };
    if !matches!(&as_tok.kind, TokenKind::Word { keyword: Some(kw), .. } if kw.canonical == "AS") {
        return Err(sql_error("Expected AS", input, as_tok.span));
    }
    if body.first().is_none_or(|token| matches!(token.kind, TokenKind::Eof)) {
        return Err(sql_error("PREPARE requires a statement", input, as_tok.span));
    }
    Ok(body)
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
    let syntax = match prepare_name(source.input, tokens)? {
        Some((name, prepare, body)) => prepare_statement(source.input, name, prepare, body)?,
        None => parse_control_statement(source.input, tokens, memory)?,
    };
    Ok(Some(ParsedControl { source, memory: Arc::clone(memory), syntax }))
}

fn prepare_statement(input: &str, name: String, prepare: Span, body: &[Token]) -> Result<ControlStatement<ast::Expr>> {
    let last = body.iter().rfind(|t| !matches!(t.kind, TokenKind::Eof));
    let (Some(first), Some(last)) = (body.first(), last) else {
        return Err(sql_error("PREPARE requires a statement", input, prepare));
    };
    let span = SourceSpan { start: first.span.start, end: last.span.end };
    Ok(ControlStatement::Prepare { name, source: StatementSource::bounded(input, span).text().into() })
}

fn parse_control_statement(input: &str, tokens: &[Token], memory: &Arc<MemoryBudget>) -> Result<ControlStatement<ast::Expr>> {
    let mut budget = ParseBudget::new(Arc::clone(memory));
    let mut stmt = parse_tokens_statement(tokens.to_vec(), &mut budget)
        .map_err(|err| parse_error_to_anomaly(err, input))?;
    // Assign source-order anonymous parameters (`?` -> `$n`) inside control expressions.
    let mut next_param = 1usize;
    assign_control_params(&mut stmt.statement, &mut next_param);
    lower_control_statement(input, stmt.statement)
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
        ast::ControlStatement::SetTimeZone { local, value: ast::TimeZoneSetting::Default | ast::TimeZoneSetting::Local, span } => {
            lower_zone_default(input, local, span)
        }
        ast::ControlStatement::SetTimeZone { local, value: ast::TimeZoneSetting::Expr(expr), .. } => Ok(lower_zone(local, expr)),
        ast::ControlStatement::SetAwaitToken { value, .. } => Ok(ControlStatement::SetAwaitToken(value)),
        ast::ControlStatement::SetGeneric { name, values, is_default, span, .. } => lower_setting(input, &name, values, is_default, span),
        ast::ControlStatement::ShowTransactionIsolationLevel { .. } => {
            Ok(ControlStatement::ShowTransactionIsolationLevel)
        }
        ast::ControlStatement::Show { is_time_zone: true, .. } => Ok(ControlStatement::Show { name: "timezone".into() }),
        ast::ControlStatement::Show { name, is_time_zone: false, .. } => lower_show(input, &name),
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

/// The zone that the session began with. A transaction knows only the zone of the session, which may be another.
fn lower_zone_default(input: &str, local: bool, span: Span) -> Result<ControlStatement<ast::Expr>> {
    match step::zone_of(local) {
        Zone::Transaction => Err(sql_error("SET LOCAL TIME ZONE requires a zone; SET TRANSACTION TIME ZONE DEFAULT takes that of the session", input, span)),
        Zone::Session => Ok(ControlStatement::Reset(ResetTarget::Setting("timezone".into()))),
    }
}

fn lower_zone(local: bool, zone: ast::Expr) -> ControlStatement<ast::Expr> {
    match step::zone_of(local) {
        // The zone of the open transaction alone: its commit keeps the zone of the session.
        Zone::Transaction => ControlStatement::SetTransaction(TransactionOptions { access: None, timezone: Some(ControlValue::Expression(zone)) }),
        Zone::Session => ControlStatement::SetTimeZone(zone),
    }
}

fn lower_setting(input: &str, name: &ast::ObjectName, values: Vec<ast::Expr>, is_default: bool, span: Span) -> Result<ControlStatement<ast::Expr>> {
    let name = name.parts.first().map(|p| p.value.to_lowercase()).unwrap_or_default();
    let setting = step::setting(is_default, values.len(), values.first().is_some_and(is_literal));
    let refused = |at| Err(sql_error("Session parameter requires a literal", input, at));
    match (setting, values.into_iter().next()) {
        (Setting::Reset, _) => Ok(ControlStatement::Reset(ResetTarget::Setting(name))),
        (Setting::Assign, Some(value)) => Ok(ControlStatement::SetParameter { name, value }),
        (Setting::NotLiteral, Some(value)) => refused(value.span),
        (Setting::NotOne, _) | (_, None) => refused(span),
    }
}

fn lower_show(input: &str, name: &ast::ObjectName) -> Result<ControlStatement<ast::Expr>> {
    let Some(ident) = name.parts.first() else {
        return Err(sql_error("SHOW requires a parameter name", input, Span::empty(0)));
    };
    let name = ident.value.to_lowercase();
    Ok(match step::shown(ident.quoted, matches!(name.as_str(), "clock_time" | "snapshot_token" | "timezone")) {
        Shown::Session => ControlStatement::ShowSessionParameter { name },
        Shown::Setting => ControlStatement::Show { name },
    })
}

fn copy_format(name: &str) -> Option<CopyFormat> {
    match name {
        "transit-json" => Some(CopyFormat::TransitJson),
        "transit-msgpack" => Some(CopyFormat::TransitMsgpack),
        "arrow-file" => Some(CopyFormat::ArrowFile),
        "arrow-stream" => Some(CopyFormat::ArrowStream),
        _ => None,
    }
}

fn lower_copy(input: &str, copy: ast::CopyStatement) -> Result<ControlStatement<ast::Expr>> {
    match (copy.target, copy.direction) {
        (ast::CopyTarget::Query { query_span, .. }, ast::CopyDirection::ToStdout) => {
            if !step::copies_out(copy.formats.len(), copy.formats.first().is_some_and(|format| format.as_str() == "arrow-stream")) {
                return Err(sql_error("COPY TO requires the arrow-stream format", input, copy.span));
            }
            let query_text = input.get(query_span.start..query_span.end).unwrap_or("");
            Ok(ControlStatement::CopyOut { query: query_text.into() })
        }
        (ast::CopyTarget::Table { name, .. }, ast::CopyDirection::FromStdin) => {
            let table = crate::bind::identifiers(&name);
            let format = copy.formats.first().and_then(|format| copy_format(format));
            Ok(ControlStatement::CopyIn { table, format })
        }
        _ => Err(sql_error("Invalid COPY statement direction", input, copy.span)),
    }
}

fn lower_tx_options(input: &str, modes: Vec<ast::TransactionMode>, span: Span) -> Result<TransactionOptions<ast::Expr>> {
    let has_with_group = modes
        .iter()
        .any(|m| matches!(m, ast::TransactionMode::ReadOnlyWith(_) | ast::TransactionMode::ReadWriteWith(_)));
    if has_with_group { return lower_tx_groups(input, modes, span); }
    let once = |held, next| step::only_once(held, next)
        .ok_or_else(|| sql_error("Transaction access mode was specified more than once", input, span));
    let mut access = None;
    let mut values = BTreeMap::new();
    for mode in modes {
        match mode {
            ast::TransactionMode::ReadOnly => access = Some(once(access, AccessMode::ReadOnly)?),
            ast::TransactionMode::ReadWrite => access = Some(once(access, AccessMode::ReadWrite)?),
            ast::TransactionMode::IsolationLevel(_) => {}
            other => insert_tx_opt(input, &mut values, other)?,
        }
    }
    finish_tx_options(input, access, values, span)
}

/// The options of modes that each hold a group. The last group says the access, and the zone is the last one that a group gives.
fn lower_tx_groups(input: &str, modes: Vec<ast::TransactionMode>, span: Span) -> Result<TransactionOptions<ast::Expr>> {
    let mut options = TransactionOptions::default();
    for mode in modes {
        let (access, opts) = match mode {
            ast::TransactionMode::IsolationLevel(_) => continue,
            ast::TransactionMode::ReadOnlyWith(opts) => (AccessMode::ReadOnly, opts),
            ast::TransactionMode::ReadWriteWith(opts) => (AccessMode::ReadWrite, opts),
            _ => return Err(sql_error("Invalid transaction option group", input, span)),
        };
        let group = finish_tx_options(input, Some(access), collect_tx_opts(input, opts)?, span)?;
        options = TransactionOptions { access: group.access, timezone: step::latest(options.timezone, group.timezone) };
    }
    Ok(options)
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
    if let Some((name, value)) = tx_opt(mode) { values.insert(name, option_value(input, value, name == "async")?); }
    Ok(())
}

fn option_value(input: &str, value: ast::ControlOptionValue, literal_only: bool) -> Result<ControlValue<ast::Expr>> {
    match value {
        ast::ControlOptionValue::Default => Ok(ControlValue::Default),
        ast::ControlOptionValue::Expr(expr) if step::value_admitted(literal_only, is_literal(&expr)) => Ok(ControlValue::Expression(expr)),
        ast::ControlOptionValue::Expr(expr) => Err(sql_error("ASYNC requires a literal or DEFAULT", input, expr.span)),
    }
}

/// The name and the value of a mode that is an option. An access mode and an isolation level are none.
fn tx_opt(mode: ast::TransactionMode) -> Option<(&'static str, ast::ControlOptionValue)> {
    Some(match mode {
        ast::TransactionMode::TimeZone(v) => ("timezone", v),
        ast::TransactionMode::SnapshotToken(v) => ("snapshot_token", v),
        ast::TransactionMode::SnapshotTime(v) => ("snapshot_time", v),
        ast::TransactionMode::ClockTime(v) => ("clock_time", v),
        ast::TransactionMode::AwaitToken(v) => ("await_token", v),
        ast::TransactionMode::SystemTime(v) => ("system_time", v),
        ast::TransactionMode::Metadata(v) => ("metadata", v),
        ast::TransactionMode::Async(v) => ("async", v),
        ast::TransactionMode::ReadOnly | ast::TransactionMode::ReadWrite | ast::TransactionMode::IsolationLevel(_)
        | ast::TransactionMode::ReadOnlyWith(_) | ast::TransactionMode::ReadWriteWith(_) => return None,
    })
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
    if !step::options_belong(values.len()) {
        return Err(sql_error("Transaction option does not belong to the declared access mode", input, span));
    }
    Ok(TransactionOptions { access, timezone })
}

fn is_literal(expression: &ast::Expr) -> bool { step::literal(literal_shape(&expression.kind)) }

fn literal_shape(kind: &ast::ExprKind) -> Shape {
    match kind {
        ast::ExprKind::Literal(ast::Literal::Null | ast::Literal::Bool(_) | ast::Literal::Number(_) | ast::Literal::String(_) | ast::Literal::Interval { .. })
        | ast::ExprKind::BinaryString { .. } => Shape::Constant,
        ast::ExprKind::Literal(ast::Literal::TypedString { data_type, .. }) => typed_shape(data_type),
        ast::ExprKind::Unary { op: ast::UnaryOp::Plus | ast::UnaryOp::Minus, expr } =>
            Shape::Signed { number: matches!(expr.kind, ast::ExprKind::Literal(ast::Literal::Number(_))) },
        _ => Shape::Other,
    }
}

fn typed_shape(data_type: &ast::DataType) -> Shape {
    match data_type {
        ast::DataType::Date | ast::DataType::Uuid | ast::DataType::Uri | ast::DataType::Keyword => Shape::Constant,
        ast::DataType::Duration(precision) => Shape::Typed { precise: precision.is_some(), zoned: false },
        ast::DataType::Time { precision, with_time_zone } => Shape::Typed { precise: precision.is_some(), zoned: *with_time_zone },
        ast::DataType::Timestamp { precision, is_timestamptz, .. } => Shape::Typed { precise: precision.is_some(), zoned: *is_timestamptz },
        _ => Shape::Other,
    }
}

fn assign_control_params(statement: &mut ast::Statement, next: &mut usize) {
    crate::parse::assign_statement_params_simple(statement, next);
}

fn statement_span(statement: &ast::Statement) -> Span {
    crate::parse::statement_span(statement)
}
