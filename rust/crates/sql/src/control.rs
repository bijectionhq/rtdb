use std::{collections::BTreeMap, mem::size_of, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_schema_vocab::control_modes::AccessMode;
use rtdb_schema_vocab::copy_format::CopyFormat;
use rtdb_plan::{
    ControlAccessOptions, ControlStatement, ControlValue,
    ReadOnlyOptions, ReadWriteOptions, ResetTarget, SourceSpan, TransactionOptions,
};
use rtdb_sql_syntax::{
    Lexer, ParseBudget, Punct, Span, Token, TokenKind, ast, ast::TransactionOptionName as Key, parse_tokens_statement,
};
use rtdb_value::error::{Anomaly, Result};

use crate::parse::{StatementSource, parse_error_to_anomaly, sql_error};

#[path = "control_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_step;
use control_step::{self as step, Probe, Shape, Shown, Zone};

/// A bound control command that retains its parsing and binding allowance until dropped.
#[derive(Debug)]
pub struct AdmittedControl {
    statement: ControlStatement,
    _reservation: Arc<MemoryReservation>,
}

impl AdmittedControl {
    pub(crate) fn new(statement: ControlStatement, reservation: Arc<MemoryReservation>) -> Self {
        Self { statement, _reservation: reservation }
    }

    /// Borrows the command while its allowance is held.
    pub fn statement(&self) -> &ControlStatement {
        &self.statement
    }
}

/// Validates the full SQL input lexically, then parses recognized controls under a retained allowance.
pub(crate) fn parse_admitted_control_syntax_in<'input>(
    source: &'input str,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<(ParsedControl<'input>, Arc<MemoryReservation>)>> {
    let _lexical = memory.reserve(step::lexical_bytes(source.len()).ok_or_else(control_size)?)?;
    let mut budget = ParseBudget::new(Arc::clone(memory));
    let mut tokens = Lexer::new(source)
        .tokenize(&mut budget)
        .map_err(|err| parse_error_to_anomaly(err, source))?;
    if !probe_control(source, &mut tokens)? {
        return Ok(None);
    }
    let reservation = memory.reserve(control_parser_bytes(source.len(), tokens.len())?)?;
    Ok(parse_control_tokens(StatementSource::full(source), &tokens, memory)?
        .map(|syntax| (syntax, reservation)))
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

    pub(crate) fn into_parts(self) -> (&'input str, Arc<MemoryBudget>, ControlStatement<ast::Expr>) {
        (self.source.input, self.memory, self.syntax)
    }
}

pub(super) fn bind_control_expressions(
    syntax: ControlStatement<ast::Expr>,
    bind_expr: impl FnMut(&ast::Expr) -> Result<rtdb_plan::Expr>,
) -> Result<ControlStatement> {
    let bind_expr = std::cell::RefCell::new(bind_expr);
    syntax.try_map_expressions(
        |expression| (bind_expr.borrow_mut())(&expression),
        |expression| match crate::parse::clock_timestamp_literal(&expression)? {
            Some(text) => Ok(ControlValue::TimestampLiteral(text)),
            None => (bind_expr.borrow_mut())(&expression).map(ControlValue::Expression),
        },
    )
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
    if !crate::sql_step::starts_prepare(Some(kw.canonical)) {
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

fn prepare_error(issue: step::PrepareIssue, input: &str, span: Span) -> Anomaly {
    let message = match issue {
        step::PrepareIssue::ExpectedAs => "Expected AS",
        step::PrepareIssue::Empty => "PREPARE requires a statement",
    };
    sql_error(message, input, span)
}

/// The tokens after `AS`, which follows the name.
fn prepared_body<'t>(input: &str, name: &Token, tokens: &'t [Token]) -> Result<&'t [Token]> {
    let Some((as_tok, body)) = tokens.get(2..).and_then(<[Token]>::split_first) else {
        return Err(sql_error("Expected AS", input, name.span));
    };
    let has_as = matches!(&as_tok.kind, TokenKind::Word { keyword: Some(kw), .. } if kw.canonical == "AS");
    let eof = body.first().map(|token| matches!(token.kind, TokenKind::Eof));
    step::prepare_admission(has_as, eof).map_err(|issue| prepare_error(issue, input, as_tok.span))?;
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
    use ast::{ControlStatement as C, Statement::Control};
    match statement {
        Control(C::Begin { modes, span }) => Ok(ControlStatement::Begin(lower_tx_options(input, modes, span)?)),
        Control(C::SetTransaction { modes, span }) => lower_tx_options(input, modes, span).map(ControlStatement::SetTransaction),
        Control(C::Commit { mode, .. }) => Ok(ControlStatement::Commit(mode)),
        Control(C::Rollback { .. }) => Ok(ControlStatement::Rollback),
        other => lower_session(input, other),
    }
}

fn lower_session(input: &str, statement: ast::Statement) -> Result<ControlStatement<ast::Expr>> {
    use ast::{ControlStatement as C, Statement::Control};
    match statement {
        Control(C::ShowTransactionIsolationLevel { .. }) => Ok(ControlStatement::ShowTransactionIsolationLevel),
        Control(C::CloseAll { .. }) => Ok(ControlStatement::CloseAll),
        Control(C::UnlistenAll { .. }) => Ok(ControlStatement::UnlistenAll),
        Control(C::Discard { target, .. }) => Ok(ControlStatement::Discard(target)),
        other => lower_prepared(input, other),
    }
}

fn lower_prepared(input: &str, statement: ast::Statement) -> Result<ControlStatement<ast::Expr>> {
    use ast::{ControlStatement as C, Statement::Control};
    match statement {
        Control(C::Prepare { name, statement, .. }) => {
            let body_span = statement_span(&statement);
            let source_text = step::control_text(input.get(body_span.start..body_span.end));
            Ok(ControlStatement::Prepare { name: name.normalized(), source: source_text.into() })
        }
        Control(C::Execute { name, args, .. }) => {
            Ok(ControlStatement::Execute { name: name.normalized(), arguments: args })
        }
        other => lower_session_setting(input, other),
    }
}

fn lower_reset(target: ast::ResetTarget) -> ResetTarget {
    let named = match target {
        ast::ResetTarget::All => None,
        ast::ResetTarget::Setting(name) => Some(ResetTarget::Setting(name.value.to_lowercase())),
    };
    step::reset_target(named, ResetTarget::All)
}

fn lower_session_setting(input: &str, statement: ast::Statement) -> Result<ControlStatement<ast::Expr>> {
    use ast::{ControlStatement as C, Statement::Control};
    match statement {
        Control(C::SetSessionCharacteristics { access, .. }) => Ok(ControlStatement::SetSessionCharacteristics(access)),
        Control(C::Reset { target, .. }) => Ok(ControlStatement::Reset(lower_reset(target))),
        Control(C::Show { name, is_time_zone, .. }) => lower_show(input, &name, is_time_zone),
        Control(C::SetGeneric { name, values, is_default, span, .. }) => lower_setting(input, &name, values, is_default, span),
        other => lower_time_or_copy(input, other),
    }
}

fn lower_clock(value: ast::ClockTimeSetting) -> ControlValue<ast::Expr> {
    match value {
        ast::ClockTimeSetting::Default => ControlValue::Default,
        ast::ClockTimeSetting::Expr(expr) => ControlValue::Expression(expr),
    }
}

fn lower_time_or_copy(input: &str, statement: ast::Statement) -> Result<ControlStatement<ast::Expr>> {
    use ast::{ControlStatement as C, Statement::Control};
    match statement {
        Control(C::SetClockTime { value, .. }) => Ok(ControlStatement::SetClockTime(lower_clock(value))),
        Control(C::SetTimeZone { local, value, span }) => lower_zone_setting(input, local, value, span),
        Control(C::SetAwaitToken { value, .. }) => Ok(ControlStatement::SetAwaitToken(value)),
        other => lower_copy_statement(input, other),
    }
}

fn lower_zone_setting(input: &str, local: bool, value: ast::TimeZoneSetting, span: Span) -> Result<ControlStatement<ast::Expr>> {
    match value {
        ast::TimeZoneSetting::Default | ast::TimeZoneSetting::Local => lower_zone_default(input, local, span),
        ast::TimeZoneSetting::Expr(expr) => Ok(lower_zone(local, expr)),
    }
}

fn lower_copy_statement(input: &str, statement: ast::Statement) -> Result<ControlStatement<ast::Expr>> {
    match statement {
        ast::Statement::Copy(copy) => lower_copy(input, *copy),
        other => Err(sql_error(format!("Unexpected statement in control position: {other:?}"), input, Span::empty(0))),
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
    let name = step::control_text(name.parts.first().map(|p| p.value.as_str())).to_lowercase();
    let setting = step::setting(is_default, values.len(), values.first().is_some_and(is_literal));
    let refused = |at| Err(sql_error("Session parameter requires a literal", input, at));
    match step::assignment(setting, values.into_iter().next()) {
        step::Assignment::Reset => Ok(ControlStatement::Reset(ResetTarget::Setting(name))),
        step::Assignment::Write(value) => Ok(ControlStatement::SetParameter { name, value }),
        step::Assignment::Invalid(value) => refused(value.span),
        step::Assignment::WrongCount => refused(span),
    }
}

fn lower_show(input: &str, name: &ast::ObjectName, is_time_zone: bool) -> Result<ControlStatement<ast::Expr>> {
    let ident = match step::show_step(is_time_zone, name.parts.first()) {
        step::ShowName::TimeZone => return Ok(ControlStatement::Show { name: "timezone".into() }),
        step::ShowName::Missing => return Err(sql_error("SHOW requires a parameter name", input, Span::empty(0))),
        step::ShowName::Named(ident) => ident,
    };
    let name = ident.value.to_lowercase();
    Ok(match step::shown(ident.quoted, step::session_parameter(&name)) {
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
            if !step::copies_out(copy.formats.len(), step::arrow_stream(copy.formats.first().map(String::as_str))) {
                return Err(sql_error("COPY TO requires the arrow-stream format", input, copy.span));
            }
            let query_text = step::control_text(input.get(query_span.start..query_span.end));
            Ok(ControlStatement::CopyOut { query: query_text.into() })
        }
        (ast::CopyTarget::Table { name, .. }, ast::CopyDirection::FromStdin) => {
            let table = crate::errors::identifiers(&name);
            let format = copy.formats.first().and_then(|format| copy_format(format));
            Ok(ControlStatement::CopyIn { table, format })
        }
        _ => Err(sql_error("Invalid COPY statement direction", input, copy.span)),
    }
}

fn transaction_mode(mode: ast::TransactionMode) -> step::Mode<AccessMode, Vec<ast::TransactionOption>, ast::TransactionOption> {
    match mode {
        ast::TransactionMode::ReadOnly(group) => step::Mode::Access(AccessMode::ReadOnly, group),
        ast::TransactionMode::ReadWrite(group) => step::Mode::Access(AccessMode::ReadWrite, group),
        ast::TransactionMode::IsolationLevel(_) => step::Mode::Isolation,
        ast::TransactionMode::Option(option) => step::Mode::OptionValue(option),
    }
}

fn has_group(mode: &ast::TransactionMode) -> bool {
    step::uses_groups(
        matches!(mode, ast::TransactionMode::ReadOnly(Some(_))),
        matches!(mode, ast::TransactionMode::ReadWrite(Some(_))),
    )
}

fn lower_tx_options(input: &str, modes: Vec<ast::TransactionMode>, span: Span) -> Result<TransactionOptions<ast::Expr>> {
    if modes.iter().any(has_group) { return lower_tx_groups(input, modes, span); }
    lower_flat_options(input, modes, span)
}

fn lower_flat_options(input: &str, modes: Vec<ast::TransactionMode>, span: Span) -> Result<TransactionOptions<ast::Expr>> {
    let once = |held, next| step::only_once(held, next)
        .ok_or_else(|| sql_error("Transaction access mode was specified more than once", input, span));
    let mut access = None;
    let mut values = BTreeMap::new();
    for mode in modes {
        match transaction_mode(mode) {
            step::Mode::Access(next, _) => access = Some(once(access, next)?),
            step::Mode::Isolation => {}
            step::Mode::OptionValue(option) => insert_tx_opt(input, &mut values, option)?,
        }
    }
    finish_tx_options(input, access, values, span)
}

/// The options of modes that each hold a group. The last group says the access, and the zone is the last one that a group gives.
fn lower_tx_groups(input: &str, modes: Vec<ast::TransactionMode>, span: Span) -> Result<TransactionOptions<ast::Expr>> {
    let mut options = TransactionOptions::default();
    for mode in modes {
        let grouped = step::grouped(transaction_mode(mode))
            .map_err(|()| sql_error("Invalid transaction option group", input, span))?;
        let Some((access, opts)) = grouped else { continue };
        let group = finish_tx_options(input, Some(access), collect_tx_opts(input, opts)?, span)?;
        options = TransactionOptions { access: group.access, timezone: step::latest(options.timezone, group.timezone) };
    }
    Ok(options)
}

type TransactionValues = BTreeMap<Key, ControlValue<ast::Expr>>;

fn collect_tx_opts(input: &str, opts: Vec<ast::TransactionOption>) -> Result<TransactionValues> {
    let mut values = BTreeMap::new();
    for opt in opts {
        insert_tx_opt(input, &mut values, opt)?;
    }
    Ok(values)
}

fn insert_tx_opt(
    input: &str,
    values: &mut TransactionValues,
    option: ast::TransactionOption,
) -> Result<()> {
    values.insert(option.name, option_value(input, option.value, option.name)?);
    Ok(())
}

fn option_value(input: &str, value: ast::ControlOptionValue, name: Key) -> Result<ControlValue<ast::Expr>> {
    match value {
        ast::ControlOptionValue::Default => Ok(ControlValue::Default),
        ast::ControlOptionValue::Expr(expr) if step::value_admitted(name, is_literal(&expr)) => Ok(ControlValue::Expression(expr)),
        ast::ControlOptionValue::Expr(expr) => Err(sql_error("ASYNC requires a literal or DEFAULT", input, expr.span)),
    }
}

fn finish_tx_options(
    input: &str,
    access: Option<AccessMode>,
    mut values: TransactionValues,
    span: Span,
) -> Result<TransactionOptions<ast::Expr>> {
    let timezone = values.remove(&Key::TimeZone);
    let access = match access {
        Some(AccessMode::ReadOnly) => Some(ControlAccessOptions::ReadOnly(ReadOnlyOptions {
            snapshot_token: values.remove(&Key::SnapshotToken),
            snapshot_time: values.remove(&Key::SnapshotTime),
            clock_time: values.remove(&Key::ClockTime),
            await_token: values.remove(&Key::AwaitToken),
        })),
        Some(AccessMode::ReadWrite) => Some(ControlAccessOptions::ReadWrite(ReadWriteOptions {
            system_time: values.remove(&Key::SystemTime),
            metadata: values.remove(&Key::Metadata),
            asynchronous: values.remove(&Key::Async),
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
