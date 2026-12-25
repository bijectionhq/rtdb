//! Hand-written recursive-descent + Pratt expression parser for RTDB SQL (Pass I §3.1).
//!
//! One recognizer over [`Lexer`](crate::lexer::Lexer), [`Lexicon`](rtdb_sql_ident::Lexicon),
//! and [`ParseBudget`](crate::budget::ParseBudget). Builds the exact RTDB AST and reports
//! furthest-failure [`SyntaxError`] diagnostics.

use std::collections::BTreeSet;

use crate::ast::*;
use crate::budget::ParseBudget;
use crate::diagnostic::{Expected, Found, FurthestError, ParseError, Span, SyntaxError};
use crate::lexer::{Lexer, Punct, Token, TokenKind};
use crate::parser_step as step;
use crate::precedence::{Level, binds_at, left, right};
use crate::token_reader::TokenReader;
use rtdb_sql_ident::KeywordClass;

/// Parses a semicolon-separated SQL script (one or more statements) under `budget`.
pub fn parse_script(source: &str, budget: &mut ParseBudget) -> Result<Vec<SpannedStatement>, ParseError> {
    let tokens = Lexer::new(source).tokenize(budget)?;
    let mut parser = Parser::new(tokens, budget);
    parser.parse_script()
}

/// Parses a single SQL statement (with optional trailing semicolon) under `budget`.
pub fn parse_statement(source: &str, budget: &mut ParseBudget) -> Result<SpannedStatement, ParseError> {
    let mut statements = parse_script(source, budget)?;
    if !step::script_has_single_statement(statements.len()) {
        let span = statements.last().map_or(Span::empty(0), |s| s.span);
        return Err(SyntaxError::with_detail(
            span,
            Found::EndOfInput,
            format!("Expected exactly one SQL statement, found {}", statements.len()),
        )
        .into());
    }
    Ok(statements.remove(0))
}

/// Parses a single pre-tokenized SQL statement (with optional trailing `Eof`) under `budget`.
pub fn parse_tokens_statement(tokens: Vec<Token>, budget: &mut ParseBudget) -> Result<SpannedStatement, ParseError> {
    let mut parser = Parser::new(tokens, budget);
    let stmt = parser.parse_spanned_statement()?;
    if !parser.is_eof() {
        return Err(parser.unexpected(Expected::Token("end of input")));
    }
    Ok(stmt)
}

/// Parses a single SQL expression under `budget`.
pub fn parse_expr(source: &str, budget: &mut ParseBudget) -> Result<Expr, ParseError> {
    let tokens = Lexer::new(source).tokenize(budget)?;
    let mut parser = Parser::new(tokens, budget);
    let expr = parser.parse_expr_bp(0)?;
    if !parser.is_eof() {
        return Err(parser.unexpected(Expected::Token("end of input")));
    }
    Ok(expr)
}

/// The array dimensions one type may name.
const MAX_ARRAY_DIMENSIONS: usize = 64;

/// Passive recursive-descent + Pratt parser.
pub struct Parser<'b> {
    reader: TokenReader<Token>,
    budget: &'b mut ParseBudget,
    furthest: FurthestError,
}

mod query;

#[derive(Clone, Copy, PartialEq, Eq)]
enum QueryPosition { Statement, Nested }

impl<'b> Parser<'b> {
    /// Reads `tokens` up to their end. An `Eof` that comes last is that end, and else the end comes right after them.
    pub fn new(mut tokens: Vec<Token>, budget: &'b mut ParseBudget) -> Self {
        let end = tokens.pop_if(|token| token.kind == TokenKind::Eof).unwrap_or_else(|| {
            Token { kind: TokenKind::Eof, span: Span::empty(tokens.last().map_or(0, |token| token.span.end)) }
        });
        Self {
            reader: TokenReader::new(tokens, end),
            budget,
            furthest: FurthestError::default(),
        }
    }

    fn current(&self) -> &Token {
        self.peek(0)
    }

    fn peek(&self, offset: usize) -> &Token {
        self.reader.peek(offset)
    }

    fn is_eof(&self) -> bool {
        self.reader.at_end()
    }

    fn advance(&mut self) -> &Token {
        let passed = self.reader.step();
        match self.reader.previous() {
            Some(token) if passed => token,
            _ => self.reader.peek(0),
        }
    }

    fn prev_span(&self) -> Span {
        self.reader.previous().map_or(Span::empty(0), |token| token.span)
    }

    fn is_kw(&self, name: &str) -> bool {
        matches!(&self.current().kind, TokenKind::Word { keyword: Some(kw), .. } if kw.canonical == name)
    }

    fn is_kw_at(&self, offset: usize, name: &str) -> bool {
        matches!(&self.peek(offset).kind, TokenKind::Word { keyword: Some(kw), .. } if kw.canonical == name)
    }

    fn is_word_ci(&self, name: &str) -> bool {
        matches!(&self.current().kind, TokenKind::Word { raw, .. } if raw.eq_ignore_ascii_case(name))
    }

    fn eat_kw(&mut self, name: &'static str) -> bool {
        if self.is_kw(name) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, name: &'static str) -> Result<Span, ParseError> {
        if self.is_kw(name) {
            Ok(self.advance().span)
        } else {
            Err(self.unexpected(Expected::Keyword(name)))
        }
    }

    fn is_punct(&self, p: Punct) -> bool {
        self.current().kind == TokenKind::Punct(p)
    }

    fn eat_punct(&mut self, p: Punct) -> bool {
        if self.is_punct(p) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_punct(&mut self, p: Punct) -> Result<Span, ParseError> {
        if self.is_punct(p) {
            Ok(self.advance().span)
        } else {
            Err(self.unexpected(Expected::Token(p.as_str())))
        }
    }

    fn unexpected(&mut self, expected: Expected) -> ParseError {
        let tok = self.current().clone();
        let found = match &tok.kind {
            TokenKind::Eof => Found::EndOfInput,
            other => Found::Token(other.describe()),
        };
        let err = SyntaxError::new(tok.span, vec![expected], found);
        ParseError::Syntax(self.furthest.merge_with(err))
    }

    fn detail_error(&mut self, span: Span, msg: impl rtdb_value::error::Wording) -> ParseError {
        let tok = self.current().clone();
        let found = match &tok.kind {
            TokenKind::Eof => Found::EndOfInput,
            other => Found::Token(other.describe()),
        };
        ParseError::Syntax(SyntaxError::with_detail(span, found, msg))
    }

    /// Parses one nested construct: the one way a production may reach itself again. It takes a level of the budget's
    /// depth, has a stack to run on, and builds a tree of its own height.
    fn nested<T>(&mut self, parse: impl FnOnce(&mut Self) -> Result<T, ParseError>) -> Result<T, ParseError> {
        self.budget.enter()?;
        let enclosing = self.budget.open_tree();
        let result = stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || parse(self));
        self.budget.close_tree(enclosing);
        self.budget.leave();
        result
    }

    // -----------------------------------------------------------------------
    // Script and statement dispatch
    // -----------------------------------------------------------------------

    pub fn parse_script(&mut self) -> Result<Vec<SpannedStatement>, ParseError> {
        let mut statements = Vec::new();
        if self.is_eof() { return Ok(statements); }
        if self.is_punct(Punct::Semi) {
            let span = self.current().span;
            return Err(self.detail_error(span, "Expected an SQL statement before the semicolon"));
        }
        loop {
            statements.push(self.parse_spanned_statement()?);
            let saw_semi = self.eat_punct(Punct::Semi);
            let at_eof = self.is_eof();
            if !step::script_statement_separated(saw_semi, at_eof) {
                return Err(self.unexpected(Expected::Token(";")));
            }
            if at_eof { break; }
            if self.is_punct(Punct::Semi) {
                let span = self.current().span;
                return Err(self.detail_error(span, "Expected an SQL statement between semicolons"));
            }
        }
        Ok(statements)
    }

    fn parse_spanned_statement(&mut self) -> Result<SpannedStatement, ParseError> {
        let start = self.current().span;
        let statement = self.parse_statement()?;
        let end = self.prev_span();
        Ok(SpannedStatement {
            statement,
            span: start.merge(end),
        })
    }

    fn parse_statement(&mut self) -> Result<Statement, ParseError> {
        self.nested(|parser| parser.parse_statement_inner())
    }

    fn canonical_kw(&self) -> Option<&'static str> {
        match &self.current().kind {
            TokenKind::Word { keyword: Some(kw), .. } => Some(kw.canonical),
            _ => None,
        }
    }

    fn is_control_head(&self) -> bool {
        matches!(
            self.canonical_kw(),
            Some("BEGIN" | "START" | "COMMIT" | "ROLLBACK" | "SET" | "RESET"
                | "SHOW" | "DISCARD" | "CLOSE" | "UNLISTEN" | "PREPARE" | "EXECUTE")
        )
    }

    fn parse_statement_inner(&mut self) -> Result<Statement, ParseError> {
        if self.is_kw("EXPLAIN") {
            return self.parse_explain().map(|e| Statement::Explain(Box::new(e)));
        }
        if self.is_control_head() {
            return self.parse_control().map(Statement::Control);
        }
        if let Some(dml) = self.try_parse_dml_statement()? {
            return Ok(dml);
        }
        if let Some(ddl) = self.try_parse_ddl_or_admin_statement()? {
            return Ok(ddl);
        }
        self.parse_query_in(QueryPosition::Statement).map(|q| Statement::Query(Box::new(q)))
    }

    fn try_parse_dml_statement(&mut self) -> Result<Option<Statement>, ParseError> {
        match self.canonical_kw() {
            Some("INSERT") => Ok(Some(Statement::Insert(Box::new(self.parse_insert()?)))),
            Some("UPDATE") => Ok(Some(Statement::Update(Box::new(self.parse_update()?)))),
            Some("DELETE") => Ok(Some(Statement::Delete(Box::new(self.parse_delete()?)))),
            Some("ERASE") => Ok(Some(Statement::Erase(Box::new(self.parse_erase()?)))),
            Some("PATCH") => Ok(Some(Statement::Patch(Box::new(self.parse_patch()?)))),
            Some("ASSERT") => Ok(Some(Statement::Assert(Box::new(self.parse_assert()?)))),
            _ => Ok(None),
        }
    }

    fn try_parse_ddl_or_admin_statement(&mut self) -> Result<Option<Statement>, ParseError> {
        match self.canonical_kw() {
            Some("CREATE") => Ok(Some(self.parse_create()?)),
            Some("DROP") => Ok(Some(self.parse_drop()?)),
            Some("GRANT") => Ok(Some(Statement::Grant(Box::new(self.parse_grant()?)))),
            Some("REVOKE") => Ok(Some(Statement::Revoke(Box::new(self.parse_revoke()?)))),
            _ => self.try_parse_db_or_copy_statement(),
        }
    }

    fn try_parse_db_or_copy_statement(&mut self) -> Result<Option<Statement>, ParseError> {
        match self.canonical_kw() {
            Some("ATTACH") => Ok(Some(Statement::AttachDatabase(Box::new(self.parse_attach()?)))),
            Some("DETACH") => Ok(Some(Statement::DetachDatabase(Box::new(self.parse_detach()?)))),
            Some("ALTER") => Ok(Some(Statement::AlterUser(Box::new(self.parse_alter_user()?)))),
            Some("COPY") => Ok(Some(Statement::Copy(Box::new(self.parse_copy()?)))),
            _ => Ok(None),
        }
    }

    // -----------------------------------------------------------------------
    // Control statements (BEGIN, COMMIT, ROLLBACK, SET CLOCK_TIME, SET TIME ZONE, SET, SHOW, DISCARD, CLOSE, UNLISTEN)
    // -----------------------------------------------------------------------

    fn parse_control(&mut self) -> Result<ControlStatement, ParseError> {
        let start = self.current().span;
        if let Some(stmt) = self.try_parse_control_session(start)? { return Ok(stmt); }
        if let Some(stmt) = self.try_parse_control_tx(start)? { return Ok(stmt); }
        if let Some(stmt) = self.try_parse_control_inspect(start)? { return Ok(stmt); }
        self.parse_control_set(start)
    }

    fn try_parse_control_session(&mut self, start: Span) -> Result<Option<ControlStatement>, ParseError> {
        if self.eat_kw("PREPARE") {
            let name = self.parse_ident()?;
            self.expect_kw("AS")?;
            let statement = self.parse_statement()?;
            return Ok(Some(ControlStatement::Prepare {
                name, statement: Box::new(statement), span: start.merge(self.prev_span()),
            }));
        }
        if self.eat_kw("EXECUTE") {
            return Ok(Some(self.parse_control_execute(start)?));
        }
        if self.eat_kw("CLOSE") {
            self.expect_kw("ALL")?;
            return Ok(Some(ControlStatement::CloseAll { span: start.merge(self.prev_span()) }));
        }
        if self.eat_kw("UNLISTEN") {
            self.expect_punct(Punct::Asterisk)?;
            return Ok(Some(ControlStatement::UnlistenAll { span: start.merge(self.prev_span()) }));
        }
        if self.eat_kw("DISCARD") {
            return Ok(Some(self.parse_control_discard(start)?));
        }
        Ok(None)
    }

    fn parse_control_execute(&mut self, start: Span) -> Result<ControlStatement, ParseError> {
        let name = self.parse_ident()?;
        let mut args = Vec::new();
        if self.eat_punct(Punct::LParen) {
            if self.is_punct(Punct::RParen) {
                return Err(self.detail_error(self.current().span, "EXECUTE parentheses require an argument"));
            }
            args = self.parse_expr_list_until(Punct::RParen)?;
        }
        Ok(ControlStatement::Execute { name, args, span: start.merge(self.prev_span()) })
    }

    fn parse_control_discard(&mut self, start: Span) -> Result<ControlStatement, ParseError> {
        let target = match self.canonical_kw() {
            Some("ALL") => { self.advance(); DiscardTarget::All }
            Some("PLANS") => { self.advance(); DiscardTarget::Plans }
            Some("SEQUENCES") => { self.advance(); DiscardTarget::Sequences }
            Some("TEMP" | "TEMPORARY") => { self.advance(); DiscardTarget::Temp }
            _ => return Err(self.unexpected(Expected::Rule("DISCARD target"))),
        };
        Ok(ControlStatement::Discard { target, span: start.merge(self.prev_span()) })
    }

    fn try_parse_control_tx(&mut self, start: Span) -> Result<Option<ControlStatement>, ParseError> {
        if self.eat_kw("BEGIN") {
            if self.is_kw("TRANSACTION") { self.advance(); }
            return Ok(Some(ControlStatement::Begin { modes: self.parse_transaction_modes(true)?, span: start.merge(self.prev_span()) }));
        }
        if self.eat_kw("START") {
            self.expect_kw("TRANSACTION")?;
            return Ok(Some(ControlStatement::Begin { modes: self.parse_transaction_modes(true)?, span: start.merge(self.prev_span()) }));
        }
        if self.eat_kw("COMMIT") { return Ok(Some(self.parse_control_commit(start))); }
        if self.eat_kw("ROLLBACK") { return Ok(Some(ControlStatement::Rollback { span: start.merge(self.prev_span()) })); }
        Ok(None)
    }

    fn parse_control_commit(&mut self, start: Span) -> ControlStatement {
        let mode = if self.eat_kw("SYNC") { Some(CommitMode::Sync) }
            else if self.eat_kw("ASYNC") { Some(CommitMode::Async) }
            else { None };
        ControlStatement::Commit { mode, span: start.merge(self.prev_span()) }
    }

    fn try_parse_control_inspect(&mut self, start: Span) -> Result<Option<ControlStatement>, ParseError> {
        if self.eat_kw("SHOW") { return Ok(Some(self.parse_control_show(start)?)); }
        if self.eat_kw("RESET") { return Ok(Some(self.parse_control_reset(start)?)); }
        Ok(None)
    }

    fn parse_control_show(&mut self, start: Span) -> Result<ControlStatement, ParseError> {
        if self.eat_kw("TRANSACTION") {
            self.expect_kw("ISOLATION")?;
            self.expect_kw("LEVEL")?;
            return Ok(ControlStatement::ShowTransactionIsolationLevel { span: start.merge(self.prev_span()) });
        }
        if let Some(ident) = self.eat_time_zone_ident() {
            let name = ObjectName { span: ident.span, parts: vec![ident] };
            return Ok(ControlStatement::Show { name, is_time_zone: true, span: start.merge(self.prev_span()) });
        }
        let name = self.parse_control_param_name()?;
        Ok(ControlStatement::Show { name, is_time_zone: false, span: start.merge(self.prev_span()) })
    }

    fn parse_control_reset(&mut self, start: Span) -> Result<ControlStatement, ParseError> {
        if self.eat_kw("CLOCK_TIME") {
            return Ok(ControlStatement::SetClockTime { value: ClockTimeSetting::Default, span: start.merge(self.prev_span()) });
        }
        if self.is_kw("AWAIT_TOKEN") {
            return Err(self.detail_error(self.current().span, "RESET does not take AWAIT_TOKEN: SET AWAIT_TOKEN = NULL clears it"));
        }
        let target = self.parse_reset_target()?;
        Ok(ControlStatement::Reset { target, span: start.merge(self.prev_span()) })
    }

    fn parse_reset_target(&mut self) -> Result<ResetTarget, ParseError> {
        if self.eat_kw("ALL") {
            Ok(ResetTarget::All)
        } else if let Some(ident) = self.eat_time_zone_ident() {
            Ok(ResetTarget::Setting(ident))
        } else if let Some(name) = self.eat_session_authorization() {
            Ok(ResetTarget::Setting(name))
        } else if self.is_kw("SESSION") {
            Err(self.detail_error(self.current().span, "RESET SESSION takes AUTHORIZATION"))
        } else {
            Ok(ResetTarget::Setting(self.parse_ident()?))
        }
    }

    fn eat_time_zone_ident(&mut self) -> Option<Ident> {
        if !self.is_kw("TIME") || !self.is_kw_at(1, "ZONE") { return None; }
        let a = self.advance().span;
        let b = self.advance().span;
        Some(Ident { value: "timezone".into(), quoted: false, span: a.merge(b) })
    }

    fn parse_control_set(&mut self, start: Span) -> Result<ControlStatement, ParseError> {
        self.expect_kw("SET")?;
        if self.eat_kw("TRANSACTION") {
            let modes = self.parse_transaction_modes(false)?;
            return Ok(ControlStatement::SetTransaction { modes, span: start.merge(self.prev_span()) });
        }
        if let Some(name) = self.eat_session_authorization() {
            return self.parse_set_identity(start, name);
        }
        let scope = if self.eat_kw("LOCAL") { step::SetScopeKind::Local }
            else if self.eat_kw("SESSION") { step::SetScopeKind::Session }
            else { step::SetScopeKind::Plain };
        if matches!(scope, step::SetScopeKind::Session) && self.eat_kw("CHARACTERISTICS") {
            return self.parse_set_session_characteristics(start);
        }
        self.parse_set_scoped_body(start, scope)
    }

    fn parse_set_session_characteristics(&mut self, start: Span) -> Result<ControlStatement, ParseError> {
        self.expect_kw("AS")?;
        self.expect_kw("TRANSACTION")?;
        let mut access = None;
        loop {
            if self.eat_kw("ISOLATION") {
                self.parse_isolation_level()?;
            } else {
                self.expect_kw("READ")?;
                access = Some(self.parse_access_mode_tail()?);
            }
            if !self.eat_punct(Punct::Comma) { break; }
            if self.is_kw("TRANSACTION") { self.advance(); }
        }
        Ok(ControlStatement::SetSessionCharacteristics { access, span: start.merge(self.prev_span()) })
    }

    fn parse_access_mode_tail(&mut self) -> Result<AccessMode, ParseError> {
        if self.eat_kw("ONLY") { Ok(AccessMode::ReadOnly) }
        else { self.expect_kw("WRITE")?; Ok(AccessMode::ReadWrite) }
    }

    fn parse_set_scoped_body(&mut self, start: Span, scope: step::SetScopeKind) -> Result<ControlStatement, ParseError> {
        if step::set_role_admitted(scope, self.is_kw("ROLE"), self.is_set_separator_at(1)) {
            let name = self.parse_ident()?;
            return self.parse_set_identity(start, name);
        }
        if let Some(stmt) = self.try_parse_set_clock_or_await(start, scope)? { return Ok(stmt); }
        if let Some(stmt) = self.try_parse_set_time_zone(start, matches!(scope, step::SetScopeKind::Local))? {
            return Ok(stmt);
        }
        if matches!(scope, step::SetScopeKind::Local) {
            return Err(self.detail_error(self.current().span, "SET LOCAL requires TIME ZONE"));
        }
        self.parse_set_generic(start)
    }

    fn try_parse_set_clock_or_await(&mut self, start: Span, scope: step::SetScopeKind) -> Result<Option<ControlStatement>, ParseError> {
        if !self.is_kw("CLOCK_TIME") && !self.is_kw("AWAIT_TOKEN") { return Ok(None); }
        if !step::set_unscoped_control_allowed(scope) {
            return Err(self.detail_error(self.current().span, "This session control does not take SESSION or LOCAL"));
        }
        if self.eat_kw("CLOCK_TIME") {
            self.expect_set_separator()?;
            let value = if self.eat_kw("DEFAULT") { ClockTimeSetting::Default }
                else { ClockTimeSetting::Expr(self.parse_control_expr()?) };
            return Ok(Some(ControlStatement::SetClockTime { value, span: start.merge(self.prev_span()) }));
        }
        self.advance();
        self.expect_set_separator()?;
        let value = self.parse_control_expr()?;
        Ok(Some(ControlStatement::SetAwaitToken { value, span: start.merge(self.prev_span()) }))
    }

    fn try_parse_set_time_zone(&mut self, start: Span, local: bool) -> Result<Option<ControlStatement>, ParseError> {
        if self.is_kw("TIME") && self.is_kw_at(1, "ZONE") {
            self.advance();
            self.advance();
        } else if self.is_kw("TIMEZONE") && !self.is_set_separator_at(1) {
            self.advance();
        } else {
            return Ok(None);
        }
        let value = if self.eat_kw("DEFAULT") { TimeZoneSetting::Default }
            else if self.eat_kw("LOCAL") { TimeZoneSetting::Local }
            else { TimeZoneSetting::Expr(self.parse_control_expr()?) };
        Ok(Some(ControlStatement::SetTimeZone { local, value, span: start.merge(self.prev_span()) }))
    }

    fn parse_set_generic(&mut self, start: Span) -> Result<ControlStatement, ParseError> {
        let name = self.parse_control_param_name()?;
        self.expect_set_separator()?;
        let (values, is_default) = if self.eat_kw("DEFAULT") {
            (Vec::new(), true)
        } else {
            let mut vals = vec![self.parse_control_expr()?];
            while self.eat_punct(Punct::Comma) { vals.push(self.parse_control_expr()?); }
            (vals, false)
        };
        Ok(ControlStatement::SetGeneric { local: false, name, values, is_default, span: start.merge(self.prev_span()) })
    }

    fn expect_set_separator(&mut self) -> Result<(), ParseError> {
        if !self.eat_punct(Punct::Equal) && !self.eat_kw("TO") {
            return Err(self.unexpected(Expected::Token("=")));
        }
        Ok(())
    }

    /// Eats `SESSION AUTHORIZATION`, whose name as a setting is `session_authorization`.
    fn eat_session_authorization(&mut self) -> Option<Ident> {
        let next = matches!(&self.peek(1).kind, TokenKind::Word { raw, .. } if raw.eq_ignore_ascii_case("AUTHORIZATION"));
        if !self.is_kw("SESSION") || !next || self.is_set_separator_at(2) {
            return None;
        }
        let a = self.advance().span;
        let b = self.advance().span;
        Some(Ident { value: "session_authorization".into(), quoted: false, span: a.merge(b) })
    }

    /// The user of `SET ROLE` or `SET SESSION AUTHORIZATION`, as the text of the setting `name`.
    fn parse_set_identity(&mut self, start: Span, name: Ident) -> Result<ControlStatement, ParseError> {
        let span = self.current().span;
        let user = if self.eat_kw("NONE") {
            "none".into()
        } else if self.eat_kw("DEFAULT") {
            "default".into()
        } else if let TokenKind::SingleQuotedString(user) = self.current().kind.clone() {
            self.advance();
            user
        } else {
            self.parse_ident()?.normalized()
        };
        Ok(ControlStatement::SetGeneric {
            local: false,
            name: ObjectName { span: name.span, parts: vec![name] },
            values: vec![Expr { kind: ExprKind::Literal(Literal::String(user)), span }],
            is_default: false,
            span: start.merge(self.prev_span()),
        })
    }

    fn is_set_separator_at(&self, offset: usize) -> bool {
        self.peek(offset).kind == TokenKind::Punct(Punct::Equal) || self.is_kw_at(offset, "TO")
    }

    fn parse_control_expr(&mut self) -> Result<Expr, ParseError> {
        let start = self.current().span;
        if self.eat_kw("ON") {
            return Ok(Expr { kind: ExprKind::Literal(Literal::Bool(true)), span: start });
        }
        if self.eat_kw("OFF") {
            return Ok(Expr { kind: ExprKind::Literal(Literal::Bool(false)), span: start });
        }
        self.parse_expr_bp(0)
    }

    fn parse_control_option_value(&mut self) -> Result<ControlOptionValue, ParseError> {
        let _ = self.eat_punct(Punct::Equal);
        if self.eat_kw("DEFAULT") {
            Ok(ControlOptionValue::Default)
        } else {
            Ok(ControlOptionValue::Expr(self.parse_control_expr()?))
        }
    }

    fn parse_isolation_level(&mut self) -> Result<IsolationLevel, ParseError> {
        self.expect_kw("LEVEL")?;
        if self.eat_kw("SERIALIZABLE") {
            Ok(IsolationLevel::Serializable)
        } else if self.eat_kw("REPEATABLE") {
            self.expect_kw("READ")?;
            Ok(IsolationLevel::RepeatableRead)
        } else if self.eat_kw("READ") {
            if self.eat_kw("COMMITTED") {
                Ok(IsolationLevel::ReadCommitted)
            } else if self.eat_kw("UNCOMMITTED") {
                Ok(IsolationLevel::ReadUncommitted)
            } else {
                Err(self.unexpected(Expected::Keyword("COMMITTED or UNCOMMITTED")))
            }
        } else {
            Err(self.unexpected(Expected::Rule("isolation level")))
        }
    }

    fn parse_transaction_option(&mut self) -> Result<TransactionMode, ParseError> {
        if let Some(mode) = self.try_parse_tx_time_option()? { return Ok(mode); }
        match self.canonical_kw() {
            Some("SNAPSHOT_TOKEN") => { self.advance(); Ok(TransactionMode::SnapshotToken(self.parse_control_option_value()?)) }
            Some("AWAIT_TOKEN") => { self.advance(); Ok(TransactionMode::AwaitToken(self.parse_control_option_value()?)) }
            Some("METADATA") => { self.advance(); Ok(TransactionMode::Metadata(self.parse_control_option_value()?)) }
            Some("ASYNC") => { self.advance(); Ok(TransactionMode::Async(self.parse_control_option_value()?)) }
            _ => Err(self.unexpected(Expected::Rule("transaction option"))),
        }
    }

    fn try_parse_tx_time_option(&mut self) -> Result<Option<TransactionMode>, ParseError> {
        match self.canonical_kw() {
            Some("SNAPSHOT_TIME") => { self.advance(); Ok(Some(TransactionMode::SnapshotTime(self.parse_control_option_value()?))) }
            Some("CLOCK_TIME") => { self.advance(); Ok(Some(TransactionMode::ClockTime(self.parse_control_option_value()?))) }
            Some("SYSTEM_TIME") => { self.advance(); Ok(Some(TransactionMode::SystemTime(self.parse_control_option_value()?))) }
            Some("TIMEZONE") => { self.advance(); Ok(Some(TransactionMode::TimeZone(self.parse_control_option_value()?))) }
            Some("TIME") if self.is_kw_at(1, "ZONE") => {
                self.advance(); self.advance();
                Ok(Some(TransactionMode::TimeZone(self.parse_control_option_value()?)))
            }
            _ => Ok(None),
        }
    }

    fn parse_transaction_modes(&mut self, allow_empty: bool) -> Result<Vec<TransactionMode>, ParseError> {
        let at_end = self.is_eof() || self.is_punct(Punct::Semi);
        if !step::transaction_modes_nonempty_admitted(at_end, allow_empty) {
            return Err(self.detail_error(self.current().span, "SET TRANSACTION requires transaction characteristics"));
        }
        if at_end { return Ok(Vec::new()); }
        let mut modes = Vec::new();
        loop {
            modes.push(self.parse_one_transaction_mode(allow_empty)?);
            if !self.eat_punct(Punct::Comma) { break; }
        }
        Ok(modes)
    }

    fn parse_one_transaction_mode(&mut self, allow_empty: bool) -> Result<TransactionMode, ParseError> {
        if self.eat_kw("ISOLATION") {
            return Ok(TransactionMode::IsolationLevel(self.parse_isolation_level()?));
        }
        if self.eat_kw("READ") {
            return self.parse_tx_read_mode(allow_empty);
        }
        self.parse_transaction_option()
    }

    fn parse_tx_read_mode(&mut self, allow_empty: bool) -> Result<TransactionMode, ParseError> {
        let read_only = if self.eat_kw("ONLY") { true } else { self.expect_kw("WRITE")?; false };
        if step::transaction_read_with_admitted(allow_empty, self.is_kw("WITH")) {
            self.advance();
            let opts = self.parse_tx_with_options()?;
            return Ok(if read_only { TransactionMode::ReadOnlyWith(opts) } else { TransactionMode::ReadWriteWith(opts) });
        }
        Ok(if read_only { TransactionMode::ReadOnly } else { TransactionMode::ReadWrite })
    }

    fn parse_tx_with_options(&mut self) -> Result<Vec<TransactionMode>, ParseError> {
        self.expect_punct(Punct::LParen)?;
        let mut opts = Vec::new();
        while !self.is_punct(Punct::RParen) {
            if self.eat_punct(Punct::Comma) { continue; }
            opts.push(self.parse_transaction_option()?);
            if self.is_punct(Punct::RParen) { break; }
            self.expect_punct(Punct::Comma)?;
        }
        self.expect_punct(Punct::RParen)?;
        Ok(opts)
    }

    fn parse_control_param_name(&mut self) -> Result<ObjectName, ParseError> {
        let name = self.parse_ident()?;
        Ok(ObjectName { span: name.span, parts: vec![name] })
    }

    // -----------------------------------------------------------------------
    // EXPLAIN, COPY, XTQL
    // -----------------------------------------------------------------------

    fn parse_explain(&mut self) -> Result<ExplainStatement, ParseError> {
        let start = self.expect_kw("EXPLAIN")?;
        let (analyze, options) = if self.eat_punct(Punct::LParen) {
            self.parse_explain_options()?
        } else {
            (self.eat_kw("ANALYZE"), Vec::new())
        };
        let statement = self.parse_statement()?;
        Ok(ExplainStatement { analyze, options, statement, span: start.merge(self.prev_span()) })
    }

    fn parse_explain_options(&mut self) -> Result<(bool, Vec<(Ident, Option<Expr>)>), ParseError> {
        let mut analyze = false;
        let mut options = Vec::new();
        loop {
            let key = self.parse_any_ident()?;
            let val = if !self.is_punct(Punct::Comma) && !self.is_punct(Punct::RParen) {
                Some(self.parse_expr_bp(0)?)
            } else {
                None
            };
            if key.normalized() == "analyze" { analyze = true; }
            options.push((key, val));
            if !self.eat_punct(Punct::Comma) { break; }
        }
        self.expect_punct(Punct::RParen)?;
        Ok((analyze, options))
    }

    fn parse_copy(&mut self) -> Result<CopyStatement, ParseError> {
        let start = self.expect_kw("COPY")?;
        let target = self.parse_copy_target()?;
        let direction = self.parse_copy_direction()?;
        let formats = self.parse_copy_formats()?;
        Ok(CopyStatement { target, direction, formats, span: start.merge(self.prev_span()) })
    }

    fn parse_copy_target(&mut self) -> Result<CopyTarget, ParseError> {
        if self.is_punct(Punct::LParen) {
            let open_paren_end = self.advance().span.end;
            let q_start = self.current().span;
            let query = self.parse_query_in(QueryPosition::Statement)?;
            let query_span = q_start.merge(self.prev_span());
            self.expect_punct(Punct::RParen)?;
            return Ok(CopyTarget::Query { query: Box::new(query), open_paren_end, query_span });
        }
        let name = self.parse_object_name()?;
        let columns = if self.eat_punct(Punct::LParen) {
            let cols = self.parse_ident_list()?;
            self.expect_punct(Punct::RParen)?;
            cols
        } else {
            Vec::new()
        };
        Ok(CopyTarget::Table { name, columns })
    }

    fn parse_copy_direction(&mut self) -> Result<CopyDirection, ParseError> {
        if self.eat_kw("FROM") {
            self.expect_kw("STDIN")?;
            Ok(CopyDirection::FromStdin)
        } else if self.eat_kw("TO") {
            self.expect_kw("STDOUT")?;
            Ok(CopyDirection::ToStdout)
        } else {
            Err(self.unexpected(Expected::Keyword("FROM or TO")))
        }
    }

    fn parse_copy_formats(&mut self) -> Result<Vec<String>, ParseError> {
        let mut formats = Vec::new();
        self.expect_kw("WITH")?;
        self.expect_punct(Punct::LParen)?;
        while !self.is_punct(Punct::RParen) {
            if self.eat_punct(Punct::Comma) { continue; }
            self.expect_kw("FORMAT")?;
            if self.is_punct(Punct::Equal) { self.advance(); }
            formats.push(self.parse_string_value()?);
            if self.is_punct(Punct::RParen) { break; }
            self.expect_punct(Punct::Comma)?;
        }
        self.expect_punct(Punct::RParen)?;
        Ok(formats)
    }

    fn parse_embedded_xtql(&mut self) -> Result<EmbeddedXtql, ParseError> {
        let start = self.expect_kw("XTQL")?;
        let explicit = self.eat_punct(Punct::LParen);
        let literal_span = self.current().span;
        let text = self.parse_string_value()?;
        let args = if explicit {
            let mut params = Vec::new();
            while self.eat_punct(Punct::Comma) {
                let p_span = self.current().span;
                if let TokenKind::PositionalParam(idx) = self.current().kind {
                    self.advance();
                    params.push((Some(idx), p_span));
                } else if self.eat_punct(Punct::Question) {
                    params.push((None, p_span));
                } else {
                    return Err(self.detail_error(p_span, "XTQL arguments must be SQL parameters"));
                }
            }
            if !self.eat_punct(Punct::RParen) {
                return Err(self.detail_error(start, "Expected closing parenthesis after XTQL parameters"));
            }
            Some(params)
        } else {
            None
        };
        Ok(EmbeddedXtql {
            text,
            literal_span,
            args,
            span: start.merge(self.prev_span()),
        })
    }

    // -----------------------------------------------------------------------
    // Queries (SETTING, WITH, SELECT, VALUES, set operations, ORDER BY, LIMIT/OFFSET/FETCH)
    // -----------------------------------------------------------------------

    fn parse_query(&mut self) -> Result<Query, ParseError> {
        self.parse_query_in(QueryPosition::Nested)
    }

    fn parse_query_in(&mut self, position: QueryPosition) -> Result<Query, ParseError> {
        self.nested(|parser| parser.parse_query_inner(position))
    }

    fn parse_query_inner(&mut self, position: QueryPosition) -> Result<Query, ParseError> {
        let start = self.current().span;
        let settings = self.parse_query_settings(position, start)?;
        let with = if self.is_kw("WITH") { Some(self.parse_with()?) } else { None };
        let body = self.parse_query_body(0)?;
        let order_by = if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            self.parse_order_by_list()?
        } else {
            Vec::new()
        };
        let (limit, offset, fetch) = self.parse_query_pagination()?;
        Ok(Query { settings, with, body, order_by, limit, offset, fetch, span: start.merge(self.prev_span()) })
    }

    fn parse_query_settings(&mut self, position: QueryPosition, start: Span) -> Result<Vec<Setting>, ParseError> {
        if !self.eat_kw("SETTING") { return Ok(Vec::new()); }
        if !step::setting_prefix_allowed(position == QueryPosition::Nested) {
            return Err(self.detail_error(start, "SETTING must prefix a statement query"));
        }
        let mut settings = Vec::new();
        loop {
            settings.push(self.parse_one_setting()?);
            if !self.eat_punct(Punct::Comma) { break; }
        }
        Ok(settings)
    }

    fn parse_one_setting(&mut self) -> Result<Setting, ParseError> {
        let s_start = self.current().span;
        if self.eat_kw("DEFAULT") {
            let axis = if self.eat_kw("VALID_TIME") { TemporalAxis::ValidTime }
                else if self.eat_kw("SYSTEM_TIME") { TemporalAxis::SystemTime }
                else { return Err(self.unexpected(Expected::Keyword("VALID_TIME or SYSTEM_TIME"))); };
            if self.is_kw("TO") { self.advance(); }
            let spec = self.parse_setting_temporal_spec()?;
            return Ok(Setting::DefaultTemporal { axis, spec, span: s_start.merge(self.prev_span()) });
        }
        let key = self.parse_any_ident()?;
        self.expect_set_separator()?;
        let value = self.parse_expr_bp(0)?;
        Ok(Setting::KeyValue { key, value, span: s_start.merge(self.prev_span()) })
    }

    fn parse_setting_temporal_spec(&mut self) -> Result<TemporalSpec, ParseError> {
        if self.eat_kw("ALL") {
            Ok(TemporalSpec::All)
        } else if self.eat_kw("AS") {
            self.expect_kw("OF")?;
            Ok(TemporalSpec::AsOf(self.parse_expr_bp(0)?))
        } else if self.eat_kw("FROM") {
            let from = self.parse_expr_bp(0)?;
            self.expect_kw("TO")?;
            let to = self.parse_expr_bp(0)?;
            Ok(TemporalSpec::FromTo { from, to: Some(to) })
        } else if self.eat_kw("BETWEEN") {
            let s = self.parse_expr_bp(right(Level::And))?;
            self.expect_kw("AND")?;
            let e = self.parse_expr_bp(right(Level::And))?;
            Ok(TemporalSpec::Between { start: s, end: e })
        } else {
            Err(self.unexpected(Expected::Keyword("ALL, AS OF, FROM, or BETWEEN")))
        }
    }

    fn parse_query_pagination(&mut self) -> Result<(Option<Expr>, Option<Expr>, Option<Fetch>), ParseError> {
        let (mut limit, mut offset, mut fetch) = (None, None, None);
        loop {
            if self.eat_kw("LIMIT") {
                if self.is_kw("ALL") {
                    let span = self.current().span;
                    return Err(self.detail_error(span, "LIMIT requires an unsigned integer or parameter"));
                }
                limit = Some(self.parse_expr_bp(0)?);
            } else if self.eat_kw("OFFSET") {
                offset = Some(self.parse_expr_bp(0)?);
                self.eat_row_or_rows();
            } else if self.eat_kw("FETCH") {
                fetch = Some(self.parse_fetch_clause(self.prev_span())?);
            } else {
                break;
            }
        }
        Ok((limit, offset, fetch))
    }

    fn eat_row_or_rows(&mut self) {
        if self.is_kw("ROW") || self.is_kw("ROWS") { self.advance(); }
    }

    fn parse_fetch_clause(&mut self, f_start: Span) -> Result<Fetch, ParseError> {
        if self.is_kw("FIRST") || self.is_kw("NEXT") { self.advance(); }
        let count = if !self.is_kw("ROW") && !self.is_kw("ROWS") { Some(self.parse_expr_bp(0)?) } else { None };
        self.eat_row_or_rows();
        if self.eat_kw("WITH") {
            self.expect_kw("TIES")?;
            return Err(self.detail_error(self.prev_span(), "FETCH WITH TIES is not supported"));
        }
        self.expect_kw("ONLY")?;
        Ok(Fetch { count, with_ties: false, span: f_start.merge(self.prev_span()) })
    }

    // -----------------------------------------------------------------------
    // DML statements (INSERT, UPDATE, DELETE, ERASE, PATCH, ASSERT)
    // -----------------------------------------------------------------------

    fn parse_insert(&mut self) -> Result<Insert, ParseError> {
        let start = self.expect_kw("INSERT")?;
        self.expect_kw("INTO")?;
        let table = self.parse_object_name()?;
        let columns = if self.eat_punct(Punct::LParen) {
            let cols = self.parse_ident_list()?;
            self.expect_punct(Punct::RParen)?;
            cols
        } else {
            Vec::new()
        };
        let source = self.parse_insert_source()?;
        let returning = self.parse_optional_returning()?;
        Ok(Insert {
            table,
            columns,
            source,
            returning,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_insert_source(&mut self) -> Result<InsertSource, ParseError> {
        if self.eat_kw("RECORDS") {
            let mut records = Vec::new();
            loop {
                records.push(self.parse_expr_bp(0)?);
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
            return Ok(InsertSource::Records(records));
        }
        Ok(InsertSource::Query(Box::new(self.parse_query()?)))
    }

    fn parse_mutation_temporal_clauses(&mut self) -> Result<Vec<TemporalClause>, ParseError> {
        let clauses = self.parse_temporal_clauses()?;
        if let Some(clause) = clauses.iter().find(|clause| clause.clamp) {
            return Err(self.detail_error(clause.span, "FOR VALID_TIME ONLY applies to query inputs"));
        }
        Ok(clauses)
    }

    fn parse_update(&mut self) -> Result<Update, ParseError> {
        let start = self.expect_kw("UPDATE")?;
        let table = self.parse_object_name()?;
        let temporal = self.parse_mutation_temporal_clauses()?;
        let alias = self.parse_update_alias()?;
        self.expect_kw("SET")?;
        let assignments = self.parse_update_assignments()?;
        let from = if self.eat_kw("FROM") { self.parse_from_list()? } else { Vec::new() };
        let selection = if self.eat_kw("WHERE") { Some(self.parse_expr_bp(0)?) } else { None };
        let returning = self.parse_optional_returning()?;
        Ok(Update { table, temporal, alias, assignments, from, selection, returning, span: start.merge(self.prev_span()) })
    }

    fn parse_update_alias(&mut self) -> Result<Option<Ident>, ParseError> {
        if self.eat_kw("AS") {
            Ok(Some(self.parse_ident()?))
        } else if !self.is_kw("SET") && self.can_start_table_alias() {
            Ok(Some(self.parse_ident()?))
        } else {
            Ok(None)
        }
    }

    fn parse_update_assignments(&mut self) -> Result<Vec<Assignment>, ParseError> {
        let mut assignments = Vec::new();
        loop {
            let a_start = self.current().span;
            let column = self.parse_ident()?;
            self.expect_punct(Punct::Equal)?;
            let value = self.parse_expr_bp(0)?;
            assignments.push(Assignment { column, value, span: a_start.merge(self.prev_span()) });
            if !self.eat_punct(Punct::Comma) { break; }
        }
        Ok(assignments)
    }

    fn parse_delete(&mut self) -> Result<Delete, ParseError> {
        let start = self.expect_kw("DELETE")?;
        self.expect_kw("FROM")?;
        let table = self.parse_object_name()?;
        let temporal = self.parse_mutation_temporal_clauses()?;
        let alias = if self.eat_kw("AS") {
            Some(self.parse_ident()?)
        } else if !self.is_kw("WHERE") && !self.is_kw("RETURNING") && self.can_start_table_alias() {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let selection = if self.eat_kw("WHERE") {
            Some(self.parse_expr_bp(0)?)
        } else {
            None
        };
        let returning = self.parse_optional_returning()?;
        Ok(Delete {
            table,
            temporal,
            alias,
            selection,
            returning,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_erase(&mut self) -> Result<Erase, ParseError> {
        let start = self.expect_kw("ERASE")?;
        self.expect_kw("FROM")?;
        let table = self.parse_object_name()?;
        let temporal = self.parse_mutation_temporal_clauses()?;
        let alias = if self.eat_kw("AS") {
            Some(self.parse_ident()?)
        } else if !self.is_kw("WHERE") && !self.is_kw("RETURNING") && self.can_start_table_alias() {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let selection = if self.eat_kw("WHERE") {
            Some(self.parse_expr_bp(0)?)
        } else {
            None
        };
        let returning = self.parse_optional_returning()?;
        Ok(Erase {
            table,
            temporal,
            alias,
            selection,
            returning,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_patch(&mut self) -> Result<Patch, ParseError> {
        let start = self.expect_kw("PATCH")?;
        self.expect_kw("INTO")?;
        let table = self.parse_object_name()?;
        let temporal = self.parse_mutation_temporal_clauses()?;
        let source = self.parse_insert_source()?;
        let returning = self.parse_optional_returning()?;
        Ok(Patch {
            table,
            temporal,
            columns: Vec::new(),
            source,
            returning,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_assert(&mut self) -> Result<Assert, ParseError> {
        let start = self.expect_kw("ASSERT")?;
        let expr = if (self.is_kw("EXISTS") && self.peek(1).kind != TokenKind::Punct(Punct::LParen))
            || (self.is_kw("NOT") && self.is_kw_at(1, "EXISTS") && self.peek(2).kind != TokenKind::Punct(Punct::LParen))
        {
            let e_start = self.current().span;
            let negated = self.eat_kw("NOT");
            self.expect_kw("EXISTS")?;
            let query = self.parse_query()?;
            Expr {
                span: e_start.merge(self.prev_span()),
                kind: ExprKind::Exists { subquery: Box::new(query), negated },
            }
        } else {
            self.parse_expr_bp(0)?
        };
        let message = if self.eat_punct(Punct::Comma) {
            Some(self.parse_string_value()?)
        } else {
            None
        };
        Ok(Assert {
            expr,
            message,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_optional_returning(&mut self) -> Result<Vec<SelectItem>, ParseError> {
        if self.eat_kw("RETURNING") {
            self.parse_select_items()
        } else {
            Ok(Vec::new())
        }
    }

    // -----------------------------------------------------------------------
    // DDL statements
    // -----------------------------------------------------------------------

    fn parse_create(&mut self) -> Result<Statement, ParseError> {
        let start = self.expect_kw("CREATE")?;
        let or_alter = if self.eat_kw("OR") { self.expect_kw("ALTER")?; true } else { false };
        let is_table = self.eat_kw("TABLE");
        if !step::create_or_alter_admitted(or_alter, is_table) {
            return Err(self.unexpected(Expected::Keyword("TABLE")));
        }
        if is_table { return self.parse_create_table(start, or_alter); }
        self.parse_create_index(start)
    }

    fn parse_create_table(&mut self, start: Span, or_alter: bool) -> Result<Statement, ParseError> {
        let if_not_exists = self.eat_if_not_exists()?;
        let name = self.parse_object_name()?;
        let columns = if self.eat_punct(Punct::LParen) { self.parse_create_table_columns()? } else { Vec::new() };
        let placement = self.parse_optional_table_placement()?;
        Ok(Statement::CreateTable(Box::new(CreateTable {
            or_alter, if_not_exists, name, columns, placement, span: start.merge(self.prev_span()),
        })))
    }

    fn parse_create_table_columns(&mut self) -> Result<Vec<ColumnDef>, ParseError> {
        if self.is_punct(Punct::RParen) {
            return Err(self.detail_error(self.current().span, "CREATE TABLE column list cannot be empty"));
        }
        let mut columns = Vec::new();
        loop {
            columns.push(self.parse_column_def()?);
            if !self.eat_punct(Punct::Comma) { break; }
        }
        self.expect_punct(Punct::RParen)?;
        Ok(columns)
    }

    fn parse_column_def(&mut self) -> Result<ColumnDef, ParseError> {
        let col_start = self.current().span;
        let name = self.parse_ident()?;
        let data_type = if self.starts_column_type() { Some(self.parse_data_type()?) } else { None };
        let (primary_key, nullable) = self.parse_column_constraints()?;
        Ok(ColumnDef { name, data_type, primary_key, nullable, span: col_start.merge(self.prev_span()) })
    }

    fn starts_column_type(&self) -> bool {
        !self.is_punct(Punct::Comma) && !self.is_punct(Punct::RParen)
            && !matches!(self.canonical_kw(), Some("PRIMARY" | "NOT" | "NULL"))
    }

    fn parse_column_constraints(&mut self) -> Result<(bool, Option<bool>), ParseError> {
        let (mut primary_key, mut nullable) = (false, None);
        loop {
            if self.eat_kw("PRIMARY") {
                self.expect_kw("KEY")?;
                primary_key = true;
            } else if self.eat_kw("NOT") {
                self.expect_kw("NULL")?;
                nullable = Some(false);
            } else if self.eat_kw("NULL") {
                nullable = Some(true);
            } else {
                break;
            }
        }
        Ok((primary_key, nullable))
    }

    fn parse_optional_table_placement(&mut self) -> Result<Option<PlacementSpec>, ParseError> {
        if !self.eat_kw("PLACE") { return Ok(None); }
        self.expect_kw("BY")?;
        self.expect_punct(Punct::LParen)?;
        let column = self.parse_ident()?;
        self.expect_punct(Punct::RParen)?;
        if self.eat_kw("IN") {
            self.expect_kw("GROUP")?;
            let group = self.parse_ident()?;
            Ok(Some(PlacementSpec::Group { name: group, column }))
        } else {
            Ok(Some(PlacementSpec::PlaceBy { column }))
        }
    }

    fn parse_create_index(&mut self, start: Span) -> Result<Statement, ParseError> {
        let kind = if !self.is_kw("INDEX") { Some(self.parse_any_ident()?) } else { None };
        self.expect_kw("INDEX")?;
        let if_not_exists = self.eat_if_not_exists()?;
        let name = self.parse_ident()?;
        self.expect_kw("ON")?;
        let table = self.parse_object_name()?;
        let columns = self.parse_index_columns()?;
        let partition_by = self.parse_optional_index_partition()?;
        let options = if self.eat_kw("WITH") { self.parse_literal_options()? } else { Vec::new() };
        let prepare = self.parse_optional_index_prepare()?;
        Ok(Statement::CreateIndex(Box::new(CreateIndex {
            kind, if_not_exists, name, table, columns, partition_by, options, prepare, span: start.merge(self.prev_span()),
        })))
    }

    fn parse_index_columns(&mut self) -> Result<Vec<Expr>, ParseError> {
        self.expect_punct(Punct::LParen)?;
        let mut columns = Vec::new();
        loop {
            columns.push(self.parse_expr_bp(0)?);
            if !self.eat_punct(Punct::Comma) { break; }
        }
        self.expect_punct(Punct::RParen)?;
        Ok(columns)
    }

    fn parse_optional_index_partition(&mut self) -> Result<Vec<Ident>, ParseError> {
        if !self.eat_kw("PARTITION") { return Ok(Vec::new()); }
        self.expect_kw("BY")?;
        self.expect_punct(Punct::LParen)?;
        let partition_by = self.parse_ident_list()?;
        self.expect_punct(Punct::RParen)?;
        Ok(partition_by)
    }

    fn parse_optional_index_prepare(&mut self) -> Result<Option<PrepareIndexLease>, ParseError> {
        if !self.eat_kw("PREPARE") { return Ok(None); }
        if !self.is_word_ci("OWNER") { return Err(self.unexpected(Expected::Keyword("OWNER"))); }
        self.advance();
        let owner = self.parse_string_value()?;
        if !self.is_word_ci("UNTIL") { return Err(self.unexpected(Expected::Keyword("UNTIL"))); }
        self.advance();
        let expires_at_micros = self.parse_i64_literal()?;
        Ok(Some(PrepareIndexLease { owner, expires_at_micros }))
    }

    fn parse_drop(&mut self) -> Result<Statement, ParseError> {
        let start = self.expect_kw("DROP")?;
        let kind = if !self.is_kw("INDEX") {
            Some(self.parse_any_ident()?)
        } else {
            None
        };
        self.expect_kw("INDEX")?;
        let if_exists = if self.eat_kw("IF") {
            self.expect_kw("EXISTS")?;
            true
        } else {
            false
        };
        let name = self.parse_ident()?;
        let table = if self.eat_kw("ON") {
            Some(self.parse_object_name()?)
        } else {
            None
        };
        Ok(Statement::DropIndex(Box::new(DropIndex {
            kind,
            if_exists,
            name,
            table,
            span: start.merge(self.prev_span()),
        })))
    }

    fn eat_if_not_exists(&mut self) -> Result<bool, ParseError> {
        if self.eat_kw("IF") {
            self.expect_kw("NOT")?;
            self.expect_kw("EXISTS")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Parses `WITH (key = literal, ...)` rejecting duplicate option keys (Pass I D3).
    fn parse_literal_options(&mut self) -> Result<Vec<(Ident, Literal)>, ParseError> {
        self.expect_punct(Punct::LParen)?;
        let mut options = Vec::new();
        let mut seen = BTreeSet::new();
        if !self.is_punct(Punct::RParen) {
            loop {
                let key = self.parse_any_ident()?;
                let normalized = key.normalized();
                if !seen.insert(normalized.clone()) {
                    return Err(self.detail_error(
                        key.span,
                        format!("Duplicate index option key '{normalized}'"),
                    ));
                }
                self.expect_punct(Punct::Equal)?;
                let literal = self.parse_literal()?;
                options.push((key, literal));
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
        }
        self.expect_punct(Punct::RParen)?;
        Ok(options)
    }

    fn parse_grant(&mut self) -> Result<Grant, ParseError> {
        let start = self.expect_kw("GRANT")?;
        let privileges = self.parse_ident_list()?;
        let target = if self.eat_kw("ON") {
            let _ = self.eat_kw("TABLE");
            Some(self.parse_object_name()?)
        } else {
            None
        };
        self.expect_kw("TO")?;
        let grantee = self.parse_ident()?;
        Ok(Grant {
            privileges,
            target,
            grantee,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_revoke(&mut self) -> Result<Revoke, ParseError> {
        let start = self.expect_kw("REVOKE")?;
        let privileges = self.parse_ident_list()?;
        let target = if self.eat_kw("ON") {
            let _ = self.eat_kw("TABLE");
            Some(self.parse_object_name()?)
        } else {
            None
        };
        self.expect_kw("FROM")?;
        let grantee = self.parse_ident()?;
        Ok(Revoke {
            privileges,
            target,
            grantee,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_attach(&mut self) -> Result<AttachDatabase, ParseError> {
        let start = self.expect_kw("ATTACH")?;
        self.expect_kw("DATABASE")?;
        let name = self.parse_ident()?;
        let options = if self.eat_kw("WITH") {
            self.parse_literal_options()?
        } else {
            Vec::new()
        };
        Ok(AttachDatabase {
            name,
            options,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_detach(&mut self) -> Result<DetachDatabase, ParseError> {
        let start = self.expect_kw("DETACH")?;
        self.expect_kw("DATABASE")?;
        let name = self.parse_ident()?;
        Ok(DetachDatabase {
            name,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_alter_user(&mut self) -> Result<AlterUser, ParseError> {
        let start = self.expect_kw("ALTER")?;
        self.expect_kw("USER")?;
        let user = self.parse_any_ident()?;
        self.expect_kw("WITH")?;
        self.expect_kw("PASSWORD")?;
        self.parse_string_value()?;
        Ok(AlterUser {
            user,
            span: start.merge(self.prev_span()),
        })
    }

    // -----------------------------------------------------------------------
    // Pratt expression parser
    // -----------------------------------------------------------------------

    fn parse_expr_bp(&mut self, min_bp: u8) -> Result<Expr, ParseError> {
        self.nested(|parser| parser.parse_expr_bp_inner(min_bp))
    }

    fn parse_expr_bp_inner(&mut self, min_bp: u8) -> Result<Expr, ParseError> {
        let lhs = self.parse_prefix_expr(min_bp)?;
        self.parse_expr_tail(lhs, min_bp)
    }

    fn parse_expr_tail(&mut self, mut lhs: Expr, min_bp: u8) -> Result<Expr, ParseError> {
        loop {
            // The level `lhs` just gained over its operands.
            self.budget.grow_tree()?;
            match self.step_expr_tail(lhs, min_bp)? {
                Ok(next) => lhs = next,
                Err(done) => return Ok(done),
            }
        }
    }

    fn step_expr_tail(&mut self, lhs: Expr, min_bp: u8) -> Result<Result<Expr, Expr>, ParseError> {
        let lhs = match self.step_postfix_tail(lhs)? {
            Ok(next) => return Ok(Ok(next)),
            Err(lhs) => lhs,
        };
        let lhs = match self.step_zone_or_is_tail(lhs, min_bp)? {
            Ok(next) => return Ok(Ok(next)),
            Err(lhs) => lhs,
        };
        let lhs = match self.step_pattern_or_period_tail(lhs, min_bp)? {
            Ok(next) => return Ok(Ok(next)),
            Err(lhs) => lhs,
        };
        self.step_infix_tail(lhs, min_bp)
    }

    fn step_postfix_tail(&mut self, lhs: Expr) -> Result<Result<Expr, Expr>, ParseError> {
        if self.eat_punct(Punct::PgCast) {
            let data_type = self.parse_data_type()?;
            let span = lhs.span.merge(self.prev_span());
            return Ok(Ok(Expr { kind: ExprKind::Cast { expr: Box::new(lhs), data_type }, span }));
        }
        if self.eat_punct(Punct::LBracket) {
            let index = self.parse_expr_bp(0)?;
            let end = self.expect_punct(Punct::RBracket)?;
            let span = lhs.span.merge(end);
            return Ok(Ok(Expr { kind: ExprKind::Subscript { expr: Box::new(lhs), index: Box::new(index) }, span }));
        }
        if self.eat_punct(Punct::Dot) {
            let field = self.parse_any_ident()?;
            return Ok(Ok(extend_dot_expr(lhs, field)));
        }
        Ok(Err(lhs))
    }

    fn step_zone_or_is_tail(&mut self, lhs: Expr, min_bp: u8) -> Result<Result<Expr, Expr>, ParseError> {
        if binds_at(Level::Zone, min_bp) && self.is_kw("AT") && self.is_kw_at(1, "TIME") && self.is_kw_at(2, "ZONE") {
            self.advance(); self.advance(); self.advance();
            let zone = self.parse_expr_bp(right(Level::Zone))?;
            let span = lhs.span.merge(zone.span);
            return Ok(Ok(Expr { kind: ExprKind::AtTimeZone { expr: Box::new(lhs), zone: Box::new(zone) }, span }));
        }
        if binds_at(Level::Comparison, min_bp) && self.eat_kw("IS") {
            return Ok(Ok(self.parse_is_expr_tail(lhs)?));
        }
        Ok(Err(lhs))
    }

    fn parse_is_expr_tail(&mut self, lhs: Expr) -> Result<Expr, ParseError> {
        let negated = self.eat_kw("NOT");
        if self.eat_kw("DISTINCT") {
            self.expect_kw("FROM")?;
            let right = self.parse_expr_bp(right(Level::Comparison))?;
            let span = lhs.span.merge(right.span);
            return Ok(Expr { kind: ExprKind::IsDistinctFrom { left: Box::new(lhs), right: Box::new(right), negated }, span });
        }
        let base = match self.canonical_kw() {
            Some("NULL") => { self.advance(); step::IsTestBase::Null }
            Some("TRUE") => { self.advance(); step::IsTestBase::True }
            Some("FALSE") => { self.advance(); step::IsTestBase::False }
            Some("UNKNOWN") => { self.advance(); step::IsTestBase::Unknown }
            _ => return Err(self.unexpected(Expected::Rule("NULL, TRUE, FALSE, UNKNOWN, or DISTINCT FROM"))),
        };
        let test = is_test_from_choice(step::resolve_is_test(base, negated));
        let span = lhs.span.merge(self.prev_span());
        Ok(Expr { kind: ExprKind::IsTest { expr: Box::new(lhs), test }, span })
    }

    fn step_pattern_or_period_tail(&mut self, lhs: Expr, min_bp: u8) -> Result<Result<Expr, Expr>, ParseError> {
        if !binds_at(Level::Pattern, min_bp) { return Ok(Err(lhs)); }
        let lhs = match self.step_not_pattern_tail(lhs)? {
            Ok(next) => return Ok(Ok(next)),
            Err(lhs) => lhs,
        };
        if let Some(kind) = self.try_parse_period_predicate_op() {
            let right = self.parse_expr_bp(right(Level::Pattern))?;
            let span = lhs.span.merge(right.span);
            return Ok(Ok(Expr { kind: ExprKind::PeriodPredicate { left: Box::new(lhs), kind, right: Box::new(right) }, span }));
        }
        Ok(Err(lhs))
    }

    fn step_not_pattern_tail(&mut self, lhs: Expr) -> Result<Result<Expr, Expr>, ParseError> {
        let save = self.reader.place();
        let negated = self.eat_kw("NOT");
        if self.eat_kw("IN") { return Ok(Ok(self.parse_in_expr_tail(lhs, negated)?)); }
        if self.eat_kw("BETWEEN") { return Ok(Ok(self.parse_between_expr_tail(lhs, negated)?)); }
        if self.is_kw("ILIKE") || self.is_kw("LIKE") { return Ok(Ok(self.parse_like_expr_tail(lhs, negated)?)); }
        if self.eat_kw("LIKE_REGEX") { return Ok(Ok(self.parse_like_regex_expr_tail(lhs, negated)?)); }
        self.reader.go_to(save);
        Ok(Err(lhs))
    }

    fn parse_in_expr_tail(&mut self, lhs: Expr, negated: bool) -> Result<Expr, ParseError> {
        self.expect_punct(Punct::LParen)?;
        if matches!(self.canonical_kw(), Some("SELECT" | "VALUES" | "WITH" | "SETTING" | "XTQL")) {
            let subquery = self.parse_query()?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                span: lhs.span.merge(end),
                kind: ExprKind::InSubquery { expr: Box::new(lhs), subquery: Box::new(subquery), negated },
            });
        }
        let list = self.parse_expr_list_until(Punct::RParen)?;
        Ok(Expr { span: lhs.span.merge(self.prev_span()), kind: membership(Box::new(lhs), list, negated) })
    }

    fn parse_between_expr_tail(&mut self, lhs: Expr, negated: bool) -> Result<Expr, ParseError> {
        if !step::between_lhs_admitted(is_predicate_expr(&lhs.kind)) {
            return Err(self.detail_error(lhs.span, "A predicate before BETWEEN requires parentheses"));
        }
        let symmetric = self.eat_kw("SYMMETRIC");
        if !symmetric && self.is_kw("ASYMMETRIC") { self.advance(); }
        let low = self.parse_expr_bp(right(Level::Pattern))?;
        self.expect_kw("AND")?;
        let high = self.parse_expr_bp(right(Level::Pattern))?;
        Ok(Expr {
            span: lhs.span.merge(high.span),
            kind: ExprKind::Between { expr: Box::new(lhs), low: Box::new(low), high: Box::new(high), negated, symmetric },
        })
    }

    fn parse_like_expr_tail(&mut self, lhs: Expr, negated: bool) -> Result<Expr, ParseError> {
        let case_insensitive = self.is_kw("ILIKE");
        self.advance();
        let pattern = self.parse_expr_bp(right(Level::Pattern))?;
        let escape = if self.eat_kw("ESCAPE") {
            Some(Box::new(self.parse_expr_bp(right(Level::Pattern))?))
        } else {
            None
        };
        let span = lhs.span.merge(self.prev_span());
        Ok(Expr { kind: ExprKind::Like { expr: Box::new(lhs), pattern: Box::new(pattern), escape, case_insensitive, negated }, span })
    }

    fn parse_like_regex_expr_tail(&mut self, lhs: Expr, negated: bool) -> Result<Expr, ParseError> {
        let pattern = self.parse_expr_bp(right(Level::Pattern))?;
        let flag = if self.eat_kw("FLAG") {
            Some(Box::new(self.parse_expr_bp(right(Level::Pattern))?))
        } else {
            None
        };
        let span = lhs.span.merge(self.prev_span());
        Ok(Expr { kind: ExprKind::LikeRegex { expr: Box::new(lhs), pattern: Box::new(pattern), flag, negated }, span })
    }

    fn step_infix_tail(&mut self, lhs: Expr, min_bp: u8) -> Result<Result<Expr, Expr>, ParseError> {
        let Some((op, level)) = self.peek_infix_op() else { return Ok(Err(lhs)); };
        if !binds_at(level, min_bp) { return Ok(Err(lhs)); }
        self.advance();
        let is_cmp = matches!(op, BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq);
        let has_quant = matches!(self.canonical_kw(), Some("ANY" | "SOME" | "ALL"));
        if step::quantified_comparison_admitted(is_cmp, has_quant) {
            return Ok(Ok(self.parse_quantified_rhs(lhs, op)?));
        }
        let rhs = self.parse_expr_bp(right(level))?;
        let span = lhs.span.merge(rhs.span);
        Ok(Ok(Expr { kind: ExprKind::Binary { op, left: Box::new(lhs), right: Box::new(rhs) }, span }))
    }

    fn parse_quantified_rhs(&mut self, lhs: Expr, op: BinaryOp) -> Result<Expr, ParseError> {
        let all = self.eat_kw("ALL");
        if !all { self.advance(); }
        let q_start = self.expect_punct(Punct::LParen)?;
        let right = if self.starts_query_body() {
            let q = self.parse_query()?;
            let end = self.expect_punct(Punct::RParen)?;
            Expr { kind: ExprKind::Subquery(Box::new(q)), span: q_start.merge(end) }
        } else {
            let e = self.parse_expr_bp(0)?;
            let end = self.expect_punct(Punct::RParen)?;
            Expr { span: q_start.merge(end), ..e }
        };
        let span = lhs.span.merge(right.span);
        Ok(Expr { kind: ExprKind::Quantified { left: Box::new(lhs), op, all, right: Box::new(right) }, span })
    }

    fn peek_infix_op(&self) -> Option<(BinaryOp, Level)> {
        if self.is_kw("OR") { return Some((BinaryOp::Or, Level::Or)); }
        if self.is_kw("AND") { return Some((BinaryOp::And, Level::And)); }
        let TokenKind::Punct(punct) = self.current().kind else { return None; };
        peek_cmp_infix(punct)
            .or_else(|| peek_regex_infix(punct))
            .or_else(|| peek_bit_infix(punct))
            .or_else(|| peek_arith_infix(punct))
            .or_else(|| peek_json_infix(punct))
    }

    fn try_parse_period_predicate_op(&mut self) -> Option<PeriodPredicateKind> {
        let save = self.reader.place();
        let modifier = if self.eat_kw("STRICTLY") { step::PeriodModifier::Strictly }
            else if self.eat_kw("IMMEDIATELY") { step::PeriodModifier::Immediately }
            else { step::PeriodModifier::Bare };
        let Some(base) = period_base_from_kw(self.canonical_kw()) else {
            self.reader.go_to(save);
            return None;
        };
        let Some(op) = step::resolve_period_predicate(modifier, base) else {
            self.reader.go_to(save);
            return None;
        };
        self.advance();
        Some(period_kind_from_op(op))
    }

    fn parse_prefix_expr(&mut self, min_bp: u8) -> Result<Expr, ParseError> {
        let start = self.current().span;
        if let Some(expr) = self.try_parse_unary_or_subquery_prefix(start, min_bp)? { return Ok(expr); }
        if let Some(expr) = self.try_parse_special_func_prefix(start)? { return Ok(expr); }
        if let Some(expr) = self.try_parse_collection_or_paren_prefix(start)? { return Ok(expr); }
        if let Some(expr) = self.try_parse_atom_prefix(start)? { return Ok(expr); }
        self.parse_ident_or_call_expr(start)
    }

    fn try_parse_unary_or_subquery_prefix(&mut self, start: Span, min_bp: u8) -> Result<Option<Expr>, ParseError> {
        if self.eat_kw("NOT") { return Ok(Some(self.parse_not_prefix(start, min_bp)?)); }
        if self.eat_punct(Punct::Minus) { return Ok(Some(self.parse_unary_op(start, UnaryOp::Minus, left(Level::Sign))?)); }
        if self.eat_punct(Punct::Plus) { return Ok(Some(self.parse_unary_op(start, UnaryOp::Plus, left(Level::Sign))?)); }
        if self.eat_punct(Punct::Tilde) { return Ok(Some(self.parse_unary_op(start, UnaryOp::BitNot, right(Level::Bitwise))?)); }
        self.try_parse_subquery_prefix(start)
    }

    fn parse_not_prefix(&mut self, start: Span, min_bp: u8) -> Result<Expr, ParseError> {
        if !binds_at(Level::Not, min_bp) {
            return Err(self.detail_error(start, "NOT requires parentheses in a common value expression"));
        }
        if self.eat_kw("EXISTS") {
            let (subquery, end) = self.parse_paren_query()?;
            return Ok(Expr { kind: ExprKind::Exists { subquery: Box::new(subquery), negated: true }, span: start.merge(end) });
        }
        self.parse_unary_op(start, UnaryOp::Not, left(Level::Not))
    }

    fn parse_unary_op(&mut self, start: Span, op: UnaryOp, bp: u8) -> Result<Expr, ParseError> {
        let expr = self.parse_expr_bp(bp)?;
        Ok(Expr { span: start.merge(expr.span), kind: ExprKind::Unary { op, expr: Box::new(expr) } })
    }

    fn parse_paren_query(&mut self) -> Result<(Query, Span), ParseError> {
        self.expect_punct(Punct::LParen)?;
        let subquery = self.parse_query()?;
        let end = self.expect_punct(Punct::RParen)?;
        Ok((subquery, end))
    }

    fn try_parse_subquery_prefix(&mut self, start: Span) -> Result<Option<Expr>, ParseError> {
        if self.eat_kw("EXISTS") {
            let (subquery, end) = self.parse_paren_query()?;
            return Ok(Some(Expr { kind: ExprKind::Exists { subquery: Box::new(subquery), negated: false }, span: start.merge(end) }));
        }
        if self.eat_kw("NEST_ONE") {
            let (subquery, end) = self.parse_paren_query()?;
            return Ok(Some(Expr { kind: ExprKind::NestOne(Box::new(subquery)), span: start.merge(end) }));
        }
        if self.eat_kw("NEST_MANY") {
            let (subquery, end) = self.parse_paren_query()?;
            return Ok(Some(Expr { kind: ExprKind::NestMany(Box::new(subquery)), span: start.merge(end) }));
        }
        Ok(None)
    }

    fn try_parse_special_func_prefix(&mut self, start: Span) -> Result<Option<Expr>, ParseError> {
        if self.eat_kw("CASE") { return Ok(Some(self.parse_case_expr(start)?)); }
        if self.eat_kw("CAST") { return Ok(Some(self.parse_cast_expr(start)?)); }
        if self.eat_kw("EXTRACT") { return Ok(Some(self.parse_extract_expr(start)?)); }
        self.try_parse_keyword_call_prefix(start)
    }

    fn try_parse_keyword_call_prefix(&mut self, start: Span) -> Result<Option<Expr>, ParseError> {
        if self.peek(1).kind != TokenKind::Punct(Punct::LParen) { return Ok(None); }
        match self.canonical_kw() {
            Some("POSITION") => Ok(Some(self.parse_position_expr(start)?)),
            Some("SUBSTRING") => Ok(Some(self.parse_substring_expr(start)?)),
            Some("OVERLAY") => Ok(Some(self.parse_overlay_expr(start)?)),
            Some("TRIM") => Ok(Some(self.parse_trim_expr(start)?)),
            Some("PERIOD") => Ok(Some(self.parse_period_expr(start)?)),
            _ => Ok(None),
        }
    }

    fn parse_case_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        let operand = if !self.is_kw("WHEN") { Some(Box::new(self.parse_expr_bp(0)?)) } else { None };
        let mut branches = Vec::new();
        while self.eat_kw("WHEN") {
            let cond = self.parse_expr_bp(0)?;
            self.expect_kw("THEN")?;
            let then = self.parse_expr_bp(0)?;
            branches.push((cond, then));
        }
        let otherwise = if self.eat_kw("ELSE") { Some(Box::new(self.parse_expr_bp(0)?)) } else { None };
        let end = self.expect_kw("END")?;
        Ok(Expr { kind: ExprKind::Case { operand, branches, otherwise }, span: start.merge(end) })
    }

    fn parse_cast_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.expect_punct(Punct::LParen)?;
        let expr = self.parse_expr_bp(0)?;
        self.expect_kw("AS")?;
        let data_type = self.parse_data_type()?;
        let end = self.expect_punct(Punct::RParen)?;
        Ok(Expr { kind: ExprKind::Cast { expr: Box::new(expr), data_type }, span: start.merge(end) })
    }

    fn parse_extract_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.expect_punct(Punct::LParen)?;
        let field = self.parse_datetime_field()?;
        self.expect_kw("FROM")?;
        let expr = self.parse_expr_bp(0)?;
        let end = self.expect_punct(Punct::RParen)?;
        Ok(Expr { kind: ExprKind::Extract { field, expr: Box::new(expr) }, span: start.merge(end) })
    }

    fn parse_position_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.advance();
        self.expect_punct(Punct::LParen)?;
        let (needle, haystack, units) = self.parse_position_args(start)?;
        let end = self.expect_punct(Punct::RParen)?;
        Ok(Expr { kind: ExprKind::Position { needle: Box::new(needle), haystack: Box::new(haystack), units }, span: start.merge(end) })
    }

    fn parse_substring_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.advance();
        self.expect_punct(Punct::LParen)?;
        let expr = self.parse_expr_bp(0)?;
        let (from, length, units) = self.parse_substring_args()?;
        let end = self.expect_punct(Punct::RParen)?;
        Ok(Expr { kind: ExprKind::Substring { expr: Box::new(expr), from, length, units }, span: start.merge(end) })
    }

    fn parse_substring_args(&mut self) -> Result<(Option<Box<Expr>>, Option<Box<Expr>>, Option<Ident>), ParseError> {
        if self.eat_kw("FROM") { return self.parse_substring_after_from(); }
        if self.eat_kw("FOR") {
            let l = Some(Box::new(self.parse_substring_length()?));
            return Ok((None, l, self.parse_optional_using_units()?));
        }
        if self.eat_punct(Punct::Comma) {
            let f = Some(Box::new(self.parse_expr_bp(0)?));
            let l = if self.eat_punct(Punct::Comma) { Some(Box::new(self.parse_expr_bp(0)?)) } else { None };
            return Ok((f, l, None));
        }
        if self.starts_bare_substring_operand() { return self.parse_substring_after_from(); }
        Ok((None, None, None))
    }

    fn parse_substring_after_from(&mut self) -> Result<(Option<Box<Expr>>, Option<Box<Expr>>, Option<Ident>), ParseError> {
        let f = Some(Box::new(self.parse_expr_bp(0)?));
        let l = if self.eat_kw("FOR") {
            Some(Box::new(self.parse_substring_length()?))
        } else if self.starts_bare_substring_operand() {
            Some(Box::new(self.parse_expr_bp(0)?))
        } else {
            None
        };
        Ok((f, l, self.parse_optional_using_units()?))
    }

    fn parse_overlay_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.advance();
        self.expect_punct(Punct::LParen)?;
        let expr = self.parse_expr_bp(0)?;
        self.expect_kw("PLACING")?;
        let placing = self.parse_expr_bp(0)?;
        self.expect_kw("FROM")?;
        let from = self.parse_expr_bp(0)?;
        let length = if self.eat_kw("FOR") { Some(Box::new(self.parse_expr_bp(0)?)) } else { None };
        let units = self.parse_optional_using_units()?;
        let end = self.expect_punct(Punct::RParen)?;
        Ok(Expr {
            kind: ExprKind::Overlay { expr: Box::new(expr), placing: Box::new(placing), from: Box::new(from), length, units },
            span: start.merge(end),
        })
    }

    fn parse_trim_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.advance();
        self.expect_punct(Punct::LParen)?;
        let side = if self.eat_kw("LEADING") { TrimSide::Leading }
            else if self.eat_kw("TRAILING") { TrimSide::Trailing }
            else { self.eat_kw("BOTH"); TrimSide::Both };
        let (chars, expr) = if self.eat_kw("FROM") {
            (None, self.parse_expr_bp(0)?)
        } else {
            let first = self.parse_expr_bp(0)?;
            if self.eat_kw("FROM") { (Some(Box::new(first)), self.parse_expr_bp(0)?) } else { (None, first) }
        };
        let end = self.expect_punct(Punct::RParen)?;
        Ok(Expr { kind: ExprKind::Trim { side, chars, expr: Box::new(expr) }, span: start.merge(end) })
    }

    fn parse_period_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        self.advance();
        self.expect_punct(Punct::LParen)?;
        let from = self.parse_expr_bp(0)?;
        self.expect_punct(Punct::Comma)?;
        let to = self.parse_expr_bp(0)?;
        let end = self.expect_punct(Punct::RParen)?;
        Ok(Expr { kind: ExprKind::Period { from: Box::new(from), to: Box::new(to) }, span: start.merge(end) })
    }

    fn try_parse_collection_or_paren_prefix(&mut self, start: Span) -> Result<Option<Expr>, ParseError> {
        if self.eat_kw("ARRAY") { return Ok(Some(self.parse_array_kw_expr(start)?)); }
        if self.eat_punct(Punct::LBracket) {
            let items = self.parse_expr_list_until(Punct::RBracket)?;
            return Ok(Some(Expr { kind: ExprKind::Array(items), span: start.merge(self.prev_span()) }));
        }
        if (self.is_kw("OBJECT") || self.is_kw("RECORD")) && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
            self.advance();
            self.expect_punct(Punct::LParen)?;
            return Ok(Some(self.parse_record(start, Punct::RParen)?));
        }
        if self.eat_punct(Punct::LBrace) { return Ok(Some(self.parse_record(start, Punct::RBrace)?)); }
        if self.eat_punct(Punct::LParen) { return Ok(Some(self.parse_paren_expr(start)?)); }
        Ok(None)
    }

    fn parse_array_kw_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        if self.eat_punct(Punct::LParen) {
            let subquery = self.parse_query()?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr { kind: ExprKind::ArraySubquery(Box::new(subquery)), span: start.merge(end) });
        }
        self.expect_punct(Punct::LBracket)?;
        let items = self.parse_expr_list_until(Punct::RBracket)?;
        Ok(Expr { kind: ExprKind::Array(items), span: start.merge(self.prev_span()) })
    }

    fn parse_paren_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        if self.starts_query_body() {
            let subquery = self.parse_query()?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr { kind: ExprKind::Subquery(Box::new(subquery)), span: start.merge(end) });
        }
        let first = self.parse_expr_bp(0)?;
        if self.eat_punct(Punct::Comma) {
            let mut items = vec![first];
            loop {
                items.push(self.parse_expr_bp(0)?);
                if !self.eat_punct(Punct::Comma) { break; }
            }
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr { kind: ExprKind::Tuple(items), span: start.merge(end) });
        }
        let end = self.expect_punct(Punct::RParen)?;
        Ok(Expr { kind: ExprKind::Nested(Box::new(first)), span: start.merge(end) })
    }

    fn try_parse_atom_prefix(&mut self, start: Span) -> Result<Option<Expr>, ParseError> {
        if let Some(bin) = self.try_parse_binary_string(start) { return Ok(Some(bin)); }
        if let TokenKind::PositionalParam(idx) = self.current().kind {
            self.advance();
            return Ok(Some(Expr { kind: ExprKind::Parameter { index: Some(idx) }, span: start }));
        }
        if self.eat_punct(Punct::Question) {
            return Ok(Some(Expr { kind: ExprKind::Parameter { index: None }, span: start }));
        }
        if let Some(niladic) = self.try_parse_niladic() {
            return Ok(Some(Expr { kind: ExprKind::Niladic(niladic), span: start.merge(self.prev_span()) }));
        }
        if let Some(lit) = self.try_parse_literal()? {
            return Ok(Some(Expr { kind: ExprKind::Literal(lit), span: start.merge(self.prev_span()) }));
        }
        Ok(None)
    }

    fn try_parse_binary_string(&mut self, start: Span) -> Option<Expr> {
        let TokenKind::Word { raw, .. } = &self.current().kind else { return None; };
        if !raw.eq_ignore_ascii_case("x") || self.peek(1).kind != TokenKind::Punct(Punct::LParen) { return None; }
        let TokenKind::SingleQuotedString(hex) = &self.peek(2).kind else { return None; };
        if self.peek(3).kind != TokenKind::Punct(Punct::RParen) { return None; }
        let ok = step::binary_string_spans_valid(
            self.current().span.end, self.peek(1).span.start, self.peek(1).span.end,
            self.peek(2).span.start, self.peek(2).span.end, self.peek(3).span.start,
            hex.bytes().all(|b| b.is_ascii_hexdigit()),
        );
        if !ok { return None; }
        let (prefix, hex, end) = (raw.clone(), hex.clone(), self.peek(3).span);
        self.advance(); self.advance(); self.advance(); self.advance();
        Some(Expr { kind: ExprKind::BinaryString { prefix, hex }, span: start.merge(end) })
    }

    fn parse_ident_or_call_expr(&mut self, start: Span) -> Result<Expr, ParseError> {
        let ident = self.parse_ident_or_func_name()?;
        if self.is_punct(Punct::LParen) || (self.is_punct(Punct::Dot) && self.looks_like_qualified_call()) {
            let mut parts = vec![ident];
            while self.eat_punct(Punct::Dot) { parts.push(self.parse_any_ident()?); }
            let name = ObjectName { span: start.merge(self.prev_span()), parts };
            return self.parse_call(name, start);
        }
        Ok(Expr { span: ident.span, kind: ExprKind::Ident(ident) })
    }

    fn looks_like_qualified_call(&self) -> bool {
        let mut idx = 0;
        while self.peek(idx).kind == TokenKind::Punct(Punct::Dot) {
            idx += 2;
        }
        self.peek(idx).kind == TokenKind::Punct(Punct::LParen)
    }

    fn parse_record(&mut self, start: Span, close: Punct) -> Result<Expr, ParseError> {
        let mut fields = Vec::new();
        if !self.is_punct(close) {
            loop {
                let key = match &self.current().kind {
                    TokenKind::SingleQuotedString(value) => {
                        let value = value.clone();
                        let span = self.advance().span;
                        Ident { value, quoted: true, span }
                    }
                    _ => self.parse_any_ident()?,
                };
                self.expect_punct(Punct::Colon)?;
                let value = self.parse_expr_bp(0)?;
                fields.push((key, value));
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
        }
        let end = self.expect_punct(close)?;
        Ok(Expr { kind: ExprKind::Record(fields), span: start.merge(end) })
    }

    fn starts_bare_substring_operand(&self) -> bool {
        match &self.current().kind {
            TokenKind::Number(number) => number.bytes().all(|byte| byte.is_ascii_digit()),
            TokenKind::PositionalParam(_) | TokenKind::Punct(Punct::Question | Punct::LParen) => true,
            _ => false,
        }
    }

    fn parse_substring_length(&mut self) -> Result<Expr, ParseError> {
        let Some((number, span)) = self.adjacent_substring_number() else {
            return self.parse_expr_bp(0);
        };
        self.advance();
        self.advance();
        let lhs = Expr { kind: ExprKind::Literal(Literal::Number(number)), span };
        self.nested(|parser| parser.parse_expr_tail(lhs, 0))
    }

    fn adjacent_substring_number(&self) -> Option<(String, Span)> {
        let (first, second) = (self.current(), self.peek(1));
        if !step::tokens_contiguous(first.span.end, second.span.start) { return None; }
        let number = match_leading_dot_number(first, second)
            .or_else(|| match_trailing_suffix_number(first, second, &self.peek(2).kind))?;
        Some((number, first.span.merge(second.span)))
    }

    fn parse_optional_using_units(&mut self) -> Result<Option<Ident>, ParseError> {
        if !self.eat_kw("USING") {
            return Ok(None);
        }
        let tok = self.current().clone();
        match &tok.kind {
            TokenKind::Word { raw, .. }
                if raw.eq_ignore_ascii_case("CHARACTERS") || raw.eq_ignore_ascii_case("OCTETS") =>
            {
                self.advance();
                Ok(Some(Ident { value: raw.clone(), quoted: false, span: tok.span }))
            }
            _ => Err(self.detail_error(tok.span, "USING requires CHARACTERS or OCTETS")),
        }
    }

    /// Parses `needle IN haystack [USING CHARACTERS|OCTETS]` inside `POSITION(...)`.
    fn parse_position_args(&mut self, position: Span) -> Result<(Expr, Expr, Option<Ident>), ParseError> {
        self.parse_position_candidates().map_err(|error| match error {
            ParseError::Budget(limit) if limit.code == crate::errors::PARSE_WORK_LIMIT => {
                ParseError::PositionWorkLimit(SyntaxError::with_detail(
                    position,
                    Found::Token("POSITION".to_owned()),
                    "POSITION cumulative parsing work limit exceeded",
                ))
            }
            error => error,
        })
    }

    fn parse_position_candidates(&mut self) -> Result<(Expr, Expr, Option<Ident>), ParseError> {
        self.budget.charge_work(8)?;
        let start = self.reader.place();
        let (in_positions, close) = self.scan_position_in_tokens(start)?;
        if in_positions.is_empty() {
            return Err(self.unexpected(Expected::Keyword("IN")));
        }
        let mut last_err = None;
        for &before_in in in_positions.iter().rev() {
            match self.try_position_candidate(start, before_in, close)? {
                Ok(parsed) => return Ok(parsed),
                Err(err) => last_err = Some(err),
            }
        }
        self.reader.go_to(start);
        Err(match last_err {
            Some(err) => err,
            None => self.unexpected(Expected::Keyword("IN")),
        })
    }

    fn scan_position_in_tokens(&mut self, start: usize) -> Result<(Vec<usize>, usize), ParseError> {
        let (mut paren_depth, mut case_depth, mut scan) = (0usize, 0usize, 0usize);
        let mut in_positions = Vec::new();
        loop {
            self.budget.charge_work(1)?;
            let token = classify_position_token(&self.reader.peek(scan).kind);
            match step::position_scan_step(paren_depth, case_depth, token) {
                step::PositionScanAction::Stop => break,
                step::PositionScanAction::RecordIn => in_positions.push(scan),
                step::PositionScanAction::Continue { paren_depth: p, case_depth: c } => {
                    paren_depth = p;
                    case_depth = c;
                }
            }
            scan += 1;
        }
        Ok((in_positions, start + scan))
    }

    fn try_position_candidate(
        &mut self,
        start: usize,
        before_in: usize,
        close: usize,
    ) -> Result<Result<(Expr, Expr, Option<Ident>), ParseError>, ParseError> {
        self.budget.charge_work(before_in + 1)?;
        self.reader.go_to(start);
        let needle_tokens: Vec<Token> = (0..before_in).map(|offset| self.reader.peek(offset).clone()).collect();
        let (needle, needle_eof) = match self.parse_position_needle(needle_tokens)? {
            Ok(res) => res,
            Err(err) => return Ok(Err(err)),
        };
        self.reader.go_to(start + before_in + 1);
        let haystack = match self.parse_expr_bp(0) {
            Ok(h) => h,
            Err(err) => return propagate_position_budget_err(err),
        };
        let units = match self.parse_optional_using_units() {
            Ok(u) => u,
            Err(err) => return propagate_position_budget_err(err),
        };
        if step::position_candidate_matched(needle_eof, self.reader.place(), close) {
            return Ok(Ok((needle, haystack, units)));
        }
        Ok(Err(self.unexpected(Expected::Token(")"))))
    }

    fn parse_position_needle(&mut self, tokens: Vec<Token>) -> Result<Result<(Expr, bool), ParseError>, ParseError> {
        let mut sub = Parser::new(tokens, self.budget);
        match sub.parse_expr_bp(0) {
            Ok(expr) if sub.is_eof() => Ok(Ok((expr, true))),
            Ok(_) => Ok(Err(sub.unexpected(Expected::Keyword("IN")))),
            Err(err) => propagate_position_budget_err(err),
        }
    }

    fn parse_call(&mut self, name: ObjectName, start: Span) -> Result<Expr, ParseError> {
        self.expect_punct(Punct::LParen)?;
        let distinct = self.eat_call_distinct();
        let (args, order_by, units) = self.parse_call_body(&name, distinct)?;
        self.expect_punct(Punct::RParen)?;
        let within_group = self.parse_optional_within_group()?;
        let filter = self.parse_optional_call_filter()?;
        let null_treatment = self.parse_optional_null_treatment(units.is_some())?;
        let over = self.parse_optional_over()?;
        Ok(Expr {
            kind: ExprKind::Call { name, distinct, args, units, order_by, within_group, filter, null_treatment, over },
            span: start.merge(self.prev_span()),
        })
    }

    fn eat_call_distinct(&mut self) -> Option<bool> {
        if self.eat_kw("DISTINCT") { Some(true) }
        else if self.eat_kw("ALL") { Some(false) }
        else { None }
    }

    fn parse_call_body(
        &mut self,
        name: &ObjectName,
        distinct: Option<bool>,
    ) -> Result<(Vec<CallArg>, Vec<OrderByExpr>, Option<Ident>), ParseError> {
        let (mut args, mut order_by, mut units) = (Vec::new(), Vec::new(), None);
        if !self.is_punct(Punct::RParen) {
            loop {
                args.push(if self.eat_punct(Punct::Asterisk) { CallArg::Wildcard } else { CallArg::Expr(self.parse_expr_bp(0)?) });
                if !self.eat_punct(Punct::Comma) { break; }
            }
            if self.eat_kw("ORDER") {
                self.expect_kw("BY")?;
                order_by = self.parse_order_by_list()?;
            } else if self.is_kw("USING") {
                units = self.parse_call_using_units(name, distinct, &args)?;
            }
        }
        Ok((args, order_by, units))
    }

    fn parse_call_using_units(
        &mut self,
        name: &ObjectName,
        distinct: Option<bool>,
        args: &[CallArg],
    ) -> Result<Option<Ident>, ParseError> {
        let [function] = name.parts.as_slice() else {
            return Err(self.detail_error(self.current().span, "USING requires an unqualified character-length function"));
        };
        let is_char_len = function.value.eq_ignore_ascii_case("CHAR_LENGTH") || function.value.eq_ignore_ascii_case("CHARACTER_LENGTH");
        if function.quoted || !is_char_len {
            return Err(self.detail_error(self.current().span, "USING requires CHAR_LENGTH or CHARACTER_LENGTH"));
        }
        if !step::call_using_clause_admitted(name.parts.len(), function.quoted, is_char_len, distinct.is_some(), matches!(args, [CallArg::Expr(_)])) {
            return Err(self.detail_error(self.current().span, "USING requires one character-length operand"));
        }
        self.parse_optional_using_units()
    }

    fn parse_optional_within_group(&mut self) -> Result<Vec<OrderByExpr>, ParseError> {
        if !self.eat_kw("WITHIN") { return Ok(Vec::new()); }
        self.expect_kw("GROUP")?;
        self.expect_punct(Punct::LParen)?;
        self.expect_kw("ORDER")?;
        self.expect_kw("BY")?;
        let within_group = self.parse_order_by_list()?;
        self.expect_punct(Punct::RParen)?;
        Ok(within_group)
    }

    fn parse_optional_call_filter(&mut self) -> Result<Option<Box<Expr>>, ParseError> {
        if !self.eat_kw("FILTER") { return Ok(None); }
        self.expect_punct(Punct::LParen)?;
        self.expect_kw("WHERE")?;
        let pred = self.parse_expr_bp(0)?;
        self.expect_punct(Punct::RParen)?;
        Ok(Some(Box::new(pred)))
    }

    fn parse_optional_null_treatment(&mut self, has_units: bool) -> Result<Option<NullTreatment>, ParseError> {
        if !step::call_null_treatment_admitted(has_units) && (self.is_kw("IGNORE") || self.is_kw("RESPECT")) {
            return Err(self.detail_error(self.current().span, "USING does not allow null treatment"));
        }
        if self.eat_kw("IGNORE") { self.expect_kw("NULLS")?; return Ok(Some(NullTreatment::Ignore)); }
        if self.eat_kw("RESPECT") { self.expect_kw("NULLS")?; return Ok(Some(NullTreatment::Respect)); }
        Ok(None)
    }

    fn parse_optional_over(&mut self) -> Result<Option<WindowRef>, ParseError> {
        if !self.eat_kw("OVER") { return Ok(None); }
        if self.is_punct(Punct::LParen) {
            Ok(Some(WindowRef::Inline(self.parse_window_spec()?)))
        } else {
            Ok(Some(WindowRef::Named(self.parse_ident()?)))
        }
    }

    fn parse_window_spec(&mut self) -> Result<WindowSpec, ParseError> {
        let start = self.expect_punct(Punct::LParen)?;
        let starts_clause = matches!(self.canonical_kw(), Some("PARTITION" | "ORDER" | "ROWS" | "RANGE" | "GROUPS"));
        let base_window = if step::window_base_ident_admitted(self.is_punct(Punct::RParen), starts_clause) {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let partition_by = self.parse_window_partition_by()?;
        let order_by = if self.eat_kw("ORDER") { self.expect_kw("BY")?; self.parse_order_by_list()? } else { Vec::new() };
        let frame = if matches!(self.canonical_kw(), Some("ROWS" | "RANGE" | "GROUPS")) {
            Some(self.parse_window_frame()?)
        } else {
            None
        };
        let end = self.expect_punct(Punct::RParen)?;
        Ok(WindowSpec { base_window, partition_by, order_by, frame, span: start.merge(end) })
    }

    fn parse_window_partition_by(&mut self) -> Result<Vec<Expr>, ParseError> {
        let mut partition_by = Vec::new();
        if self.eat_kw("PARTITION") {
            self.expect_kw("BY")?;
            loop {
                partition_by.push(self.parse_expr_bp(0)?);
                if !self.eat_punct(Punct::Comma) { break; }
            }
        }
        Ok(partition_by)
    }

    fn parse_window_frame(&mut self) -> Result<WindowFrame, ParseError> {
        let start = self.current().span;
        let units = if self.eat_kw("ROWS") { FrameUnits::Rows }
            else if self.eat_kw("RANGE") { FrameUnits::Range }
            else { self.expect_kw("GROUPS")?; FrameUnits::Groups };
        let (frame_start, frame_end) = if self.eat_kw("BETWEEN") {
            let s = self.parse_frame_bound()?;
            self.expect_kw("AND")?;
            (s, Some(self.parse_frame_bound()?))
        } else {
            (self.parse_frame_bound()?, None)
        };
        let exclusion = if self.eat_kw("EXCLUDE") { Some(self.parse_frame_exclusion()?) } else { None };
        Ok(WindowFrame { units, start: frame_start, end: frame_end, exclusion, span: start.merge(self.prev_span()) })
    }

    fn parse_frame_exclusion(&mut self) -> Result<FrameExclusion, ParseError> {
        if self.eat_kw("CURRENT") { self.expect_kw("ROW")?; Ok(FrameExclusion::CurrentRow) }
        else if self.eat_kw("GROUP") { Ok(FrameExclusion::Group) }
        else if self.eat_kw("TIES") { Ok(FrameExclusion::Ties) }
        else if self.eat_kw("NO") { self.expect_kw("OTHERS")?; Ok(FrameExclusion::NoOthers) }
        else { Err(self.unexpected(Expected::Rule("frame exclusion"))) }
    }

    fn parse_frame_bound(&mut self) -> Result<FrameBound, ParseError> {
        if self.eat_kw("UNBOUNDED") {
            if self.eat_kw("PRECEDING") {
                return Ok(FrameBound::UnboundedPreceding);
            }
            self.expect_kw("FOLLOWING")?;
            return Ok(FrameBound::UnboundedFollowing);
        }
        if self.eat_kw("CURRENT") {
            self.expect_kw("ROW")?;
            return Ok(FrameBound::CurrentRow);
        }
        let expr = self.parse_expr_bp(0)?;
        if self.eat_kw("PRECEDING") {
            Ok(FrameBound::Preceding(Box::new(expr)))
        } else {
            self.expect_kw("FOLLOWING")?;
            Ok(FrameBound::Following(Box::new(expr)))
        }
    }

    fn parse_order_by_list(&mut self) -> Result<Vec<OrderByExpr>, ParseError> {
        let mut items = Vec::new();
        loop {
            let start = self.current().span;
            let expr = self.parse_expr_bp(0)?;
            let descending = if self.eat_kw("ASC") {
                Some(false)
            } else if self.eat_kw("DESC") {
                Some(true)
            } else {
                None
            };
            let nulls_first = if self.eat_kw("NULLS") {
                if self.eat_kw("FIRST") {
                    Some(true)
                } else {
                    self.expect_kw("LAST")?;
                    Some(false)
                }
            } else {
                None
            };
            items.push(OrderByExpr {
                expr,
                descending,
                nulls_first,
                span: start.merge(self.prev_span()),
            });
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(items)
    }

    fn parse_expr_list_until(&mut self, closing: Punct) -> Result<Vec<Expr>, ParseError> {
        let mut items = Vec::new();
        if !self.is_punct(closing) {
            loop {
                items.push(self.parse_expr_bp(0)?);
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
        }
        self.expect_punct(closing)?;
        Ok(items)
    }

    fn try_parse_niladic(&mut self) -> Option<NiladicFunction> {
        // Only treat as niladic when NOT followed by `(` (or for CURRENT_TIMESTAMP/TIME allow bare).
        if matches!(self.peek(1).kind, TokenKind::Punct(Punct::LParen | Punct::Dot)) {
            return None;
        }
        let kind = match &self.current().kind {
            TokenKind::Word { keyword: Some(kw), .. } => niladic_time_kw(kw.canonical).or_else(|| niladic_session_kw(kw.canonical))?,
            TokenKind::Word { raw, .. } if raw.eq_ignore_ascii_case("SESSION_USER") => NiladicFunction::SessionUser,
            _ => return None,
        };
        self.advance();
        Some(kind)
    }

    fn try_parse_literal(&mut self) -> Result<Option<Literal>, ParseError> {
        if let Some(lit) = self.try_parse_simple_literal() { return Ok(Some(lit)); }
        if self.starts_interval_literal() { return Ok(Some(self.parse_interval_literal()?)); }
        self.try_parse_typed_string_literal()
    }

    fn try_parse_simple_literal(&mut self) -> Option<Literal> {
        if self.eat_kw("NULL") { return Some(Literal::Null); }
        if self.eat_kw("TRUE") { return Some(Literal::Bool(true)); }
        if self.eat_kw("FALSE") { return Some(Literal::Bool(false)); }
        match &self.current().kind {
            TokenKind::Number(n) => { let n = n.clone(); self.advance(); Some(Literal::Number(n)) }
            TokenKind::SingleQuotedString(s) | TokenKind::EscapedString(s) | TokenKind::DollarQuotedString { value: s, .. } => {
                let s = s.clone(); self.advance(); Some(Literal::String(s))
            }
            _ => None,
        }
    }

    fn starts_interval_literal(&self) -> bool {
        if !self.is_kw("INTERVAL") { return false; }
        is_string_token(&self.peek(1).kind)
            || (matches!(self.peek(1).kind, TokenKind::Punct(Punct::Plus | Punct::Minus)) && is_string_token(&self.peek(2).kind))
    }

    fn parse_interval_literal(&mut self) -> Result<Literal, ParseError> {
        self.advance();
        let negative = if self.eat_punct(Punct::Minus) { true } else { self.eat_punct(Punct::Plus); false };
        let value_span = self.current().span;
        let value = self.parse_string_value()?;
        let leading = self.try_parse_datetime_field();
        let leading_precision = if leading.is_some() { self.parse_optional_type_len()? } else { None };
        let (trailing, fractional_precision) = if step::interval_trailing_admitted(leading.is_some(), self.is_kw("TO")) {
            self.advance();
            (Some(self.parse_datetime_field()?), self.parse_optional_type_len()?)
        } else {
            (None, None)
        };
        Ok(Literal::Interval { value, value_span, negative, leading, leading_precision, trailing, fractional_precision })
    }

    fn try_parse_typed_string_literal(&mut self) -> Result<Option<Literal>, ParseError> {
        let save = self.reader.place();
        if !self.is_typed_literal_head() { return Ok(None); }
        let data_type = self.parse_data_type()?;
        if is_string_token(&self.current().kind) {
            let value_span = self.current().span;
            let value = self.parse_string_value()?;
            return Ok(Some(Literal::TypedString { data_type, value, value_span }));
        }
        self.reader.go_to(save);
        Ok(None)
    }

    fn is_typed_literal_head(&self) -> bool {
        matches!(
            &self.current().kind,
            TokenKind::Word { keyword: Some(kw), .. }
                if matches!(
                    kw.canonical,
                    "DATE" | "TIME" | "TIMESTAMP" | "TIMESTAMPTZ" | "DURATION" | "UUID" | "URI" | "KEYWORD"
                )
        )
    }

    fn parse_literal(&mut self) -> Result<Literal, ParseError> {
        let neg = self.eat_punct(Punct::Minus);
        if neg {
            if let TokenKind::Number(n) = &self.current().kind {
                let out = format!("-{n}");
                self.advance();
                return Ok(Literal::Number(out));
            }
            return Err(self.unexpected(Expected::Rule("numeric literal")));
        }
        self.try_parse_literal()?
            .ok_or_else(|| self.unexpected(Expected::Rule("literal")))
    }

    fn parse_string_value(&mut self) -> Result<String, ParseError> {
        match &self.current().kind {
            TokenKind::SingleQuotedString(s)
            | TokenKind::EscapedString(s)
            | TokenKind::DollarQuotedString { value: s, .. } => {
                let s = s.clone();
                self.advance();
                Ok(s)
            }
            _ => Err(self.unexpected(Expected::Rule("string literal"))),
        }
    }

    // -----------------------------------------------------------------------
    // Data types and datetime fields
    // -----------------------------------------------------------------------

    fn parse_data_type(&mut self) -> Result<DataType, ParseError> {
        let base = if let Some(ty) = self.try_parse_numeric_type()? { ty }
            else if let Some(ty) = self.try_parse_text_or_binary_type() { ty }
            else if let Some(ty) = self.try_parse_temporal_type()? { ty }
            else if let Some(ty) = self.try_parse_special_type() { ty }
            else { DataType::Custom(self.parse_object_name()?) };
        self.parse_array_type_suffixes(base)
    }

    fn try_parse_numeric_type(&mut self) -> Result<Option<DataType>, ParseError> {
        if let Some(ty) = self.try_parse_int_type() { return Ok(Some(ty)); }
        match self.canonical_kw() {
            Some("REAL" | "FLOAT4") => { self.advance(); Ok(Some(DataType::Real)) }
            Some("FLOAT") => { self.advance(); Ok(Some(DataType::Float(self.parse_optional_type_len()?))) }
            Some("DOUBLE") => { self.advance(); self.eat_kw("PRECISION"); Ok(Some(DataType::Double)) }
            Some("FLOAT8") => { self.advance(); Ok(Some(DataType::Double)) }
            Some("DECIMAL" | "DEC" | "NUMERIC") => { self.advance(); Ok(Some(self.parse_decimal_type()?)) }
            _ => Ok(None),
        }
    }

    fn try_parse_int_type(&mut self) -> Option<DataType> {
        match self.canonical_kw() {
            Some("BOOL" | "BOOLEAN") => { self.advance(); Some(DataType::Bool) }
            Some("SMALLINT" | "INT2") => { self.advance(); Some(DataType::SmallInt) }
            Some("INT" | "INTEGER" | "INT4") => { self.advance(); Some(DataType::Int) }
            Some("BIGINT" | "INT8") => { self.advance(); Some(DataType::BigInt) }
            _ => None,
        }
    }

    fn parse_decimal_type(&mut self) -> Result<DataType, ParseError> {
        if !self.eat_punct(Punct::LParen) { return Ok(DataType::Decimal { precision: None, scale: None }); }
        let p = self.parse_u64_literal()?;
        let s = if self.eat_punct(Punct::Comma) { Some(self.parse_i64_literal()?) } else { None };
        self.expect_punct(Punct::RParen)?;
        Ok(DataType::Decimal { precision: Some(p), scale: s })
    }

    fn try_parse_text_or_binary_type(&mut self) -> Option<DataType> {
        match self.canonical_kw() {
            Some("TEXT") => { self.advance(); Some(DataType::Text) }
            Some("VARCHAR") => { self.advance(); Some(DataType::Varchar) }
            Some("CHAR") => {
                self.advance();
                if self.is_word_ci("VARYING") { self.advance(); Some(DataType::Varchar) } else { Some(DataType::Char) }
            }
            Some("BPCHAR") => { self.advance(); Some(DataType::BpChar) }
            Some("NAME") => { self.advance(); Some(DataType::Name) }
            Some("BYTEA" | "VARBINARY") => { self.advance(); Some(DataType::Bytea) }
            _ => None,
        }
    }

    fn try_parse_temporal_type(&mut self) -> Result<Option<DataType>, ParseError> {
        match self.canonical_kw() {
            Some("DATE") => { self.advance(); Ok(Some(DataType::Date)) }
            Some("TIMESTAMPTZ") => { self.advance(); Ok(Some(DataType::Timestamp { precision: None, with_time_zone: true, is_timestamptz: true })) }
            Some("TIMESTAMP") => {
                self.advance();
                Ok(Some(DataType::Timestamp { precision: self.parse_optional_type_len()?, with_time_zone: self.eat_with_or_without_time_zone()?, is_timestamptz: false }))
            }
            Some("TIME") => {
                self.advance();
                Ok(Some(DataType::Time { precision: self.parse_optional_type_len()?, with_time_zone: self.eat_with_or_without_time_zone()? }))
            }
            Some("INTERVAL") => { self.advance(); Ok(Some(self.parse_interval_type()?)) }
            Some("DURATION") => { self.advance(); Ok(Some(DataType::Duration(self.parse_optional_type_len()?))) }
            _ => Ok(None),
        }
    }

    fn parse_interval_type(&mut self) -> Result<DataType, ParseError> {
        let leading = self.try_parse_datetime_field();
        let trailing = if step::interval_trailing_admitted(leading.is_some(), self.is_kw("TO")) {
            self.advance();
            Some(self.parse_datetime_field()?)
        } else {
            None
        };
        let precision = self.parse_optional_type_len()?;
        Ok(DataType::Interval { leading, trailing, precision })
    }

    fn try_parse_special_type(&mut self) -> Option<DataType> {
        match self.canonical_kw() {
            Some("UUID") => { self.advance(); Some(DataType::Uuid) }
            Some("URI") => { self.advance(); Some(DataType::Uri) }
            Some("KEYWORD") => { self.advance(); Some(DataType::Keyword) }
            Some("OID") => { self.advance(); Some(DataType::Oid) }
            Some("REGCLASS") => { self.advance(); Some(DataType::RegClass) }
            Some("REGPROC") => { self.advance(); Some(DataType::RegProc) }
            Some("TSTZRANGE") => { self.advance(); Some(DataType::TstzRange) }
            _ => None,
        }
    }

    fn parse_array_type_suffixes(&mut self, mut ty: DataType) -> Result<DataType, ParseError> {
        let mut dims = 0usize;
        loop {
            if self.is_punct(Punct::LBracket) && self.peek(1).kind == TokenKind::Punct(Punct::RBracket) {
                self.advance(); self.advance();
            } else if !self.eat_kw("ARRAY") {
                return Ok(ty);
            }
            let Some(next_dims) = step::advance_array_dimension(dims, MAX_ARRAY_DIMENSIONS) else {
                let span = self.prev_span();
                return Err(self.detail_error(span, format!("A type has at most {MAX_ARRAY_DIMENSIONS} array dimensions")));
            };
            dims = next_dims;
            ty = DataType::Array(Box::new(ty));
        }
    }

    fn parse_optional_type_len(&mut self) -> Result<Option<u64>, ParseError> {
        if self.eat_punct(Punct::LParen) {
            let len = self.parse_u64_literal()?;
            self.expect_punct(Punct::RParen)?;
            Ok(Some(len))
        } else {
            Ok(None)
        }
    }

    fn eat_with_or_without_time_zone(&mut self) -> Result<bool, ParseError> {
        let with_time_zone = self.eat_kw("WITH");
        if !with_time_zone && !self.eat_kw("WITHOUT") {
            return Ok(false);
        }
        if !self.eat_kw("TIMEZONE") {
            self.expect_kw("TIME")?;
            self.expect_kw("ZONE")?;
        }
        Ok(with_time_zone)
    }

    fn parse_u64_literal(&mut self) -> Result<u64, ParseError> {
        if let TokenKind::Number(n) = &self.current().kind {
            let val = n.parse::<u64>().map_err(|_| {
                SyntaxError::with_detail(self.current().span, Found::Token(n.clone()), "Expected unsigned integer")
            })?;
            self.advance();
            Ok(val)
        } else {
            Err(self.unexpected(Expected::Rule("integer literal")))
        }
    }

    fn parse_i64_literal(&mut self) -> Result<i64, ParseError> {
        let neg = self.eat_punct(Punct::Minus);
        if let TokenKind::Number(n) = &self.current().kind {
            let text = if neg { format!("-{n}") } else { n.clone() };
            let val = text.parse::<i64>().map_err(|_| {
                SyntaxError::with_detail(self.current().span, Found::Token(text), "Expected signed integer")
            })?;
            self.advance();
            Ok(val)
        } else {
            Err(self.unexpected(Expected::Rule("integer literal")))
        }
    }

    fn try_parse_datetime_field(&mut self) -> Option<DateTimeField> {
        let kw = self.canonical_kw()?;
        let field = datetime_calendar_field(kw)
            .or_else(|| datetime_clock_field(kw))
            .or_else(|| datetime_ordinal_zone_field(kw))?;
        self.advance();
        Some(field)
    }

    fn parse_datetime_field(&mut self) -> Result<DateTimeField, ParseError> {
        self.try_parse_datetime_field()
            .ok_or_else(|| self.unexpected(Expected::Rule("datetime field")))
    }

    // -----------------------------------------------------------------------
    // Identifiers & names
    // -----------------------------------------------------------------------

    fn parse_ident(&mut self) -> Result<Ident, ParseError> {
        let tok = self.current().clone();
        match tok.kind {
            TokenKind::QuotedIdent(value) => {
                self.advance();
                Ok(Ident { value, quoted: true, span: tok.span })
            }
            TokenKind::Word { raw, keyword } => {
                if keyword.is_some_and(|kw| kw.class == KeywordClass::Reserved) {
                    return Err(self.unexpected(Expected::Rule("identifier")));
                }
                self.advance();
                Ok(Ident { value: raw, quoted: false, span: tok.span })
            }
            _ => Err(self.unexpected(Expected::Rule("identifier"))),
        }
    }

    fn parse_ident_or_func_name(&mut self) -> Result<Ident, ParseError> {
        let tok = self.current().clone();
        match tok.kind {
            TokenKind::QuotedIdent(value) => {
                self.advance();
                Ok(Ident { value, quoted: true, span: tok.span })
            }
            TokenKind::Word { raw, keyword } => {
                let is_reserved = keyword.is_some_and(|kw| kw.class == KeywordClass::Reserved);
                let is_select = keyword.is_some_and(|kw| kw.canonical == "SELECT");
                if step::reserved_expr_ident_rejected(is_reserved, is_select, self.peek(1).kind == TokenKind::Punct(Punct::LParen)) {
                    return Err(self.unexpected(Expected::Rule("identifier or expression")));
                }
                self.advance();
                Ok(Ident { value: raw, quoted: false, span: tok.span })
            }
            _ => Err(self.unexpected(Expected::Rule("expression"))),
        }
    }

    fn parse_any_ident(&mut self) -> Result<Ident, ParseError> {
        let tok = self.current().clone();
        match tok.kind {
            TokenKind::QuotedIdent(value) => {
                self.advance();
                Ok(Ident { value, quoted: true, span: tok.span })
            }
            TokenKind::Word { raw, .. } => {
                self.advance();
                Ok(Ident { value: raw, quoted: false, span: tok.span })
            }
            _ => Err(self.unexpected(Expected::Rule("identifier"))),
        }
    }

    fn parse_ident_list(&mut self) -> Result<Vec<Ident>, ParseError> {
        self.parse_identifier_list(Self::parse_ident)
    }

    fn parse_identifier_list(
        &mut self,
        parse: fn(&mut Self) -> Result<Ident, ParseError>,
    ) -> Result<Vec<Ident>, ParseError> {
        let mut out = vec![parse(self)?];
        while self.eat_punct(Punct::Comma) {
            out.push(parse(self)?);
        }
        Ok(out)
    }

    fn parse_object_name(&mut self) -> Result<ObjectName, ParseError> {
        let start = self.current().span;
        let mut parts = vec![self.parse_ident()?];
        while self.eat_punct(Punct::Dot) {
            parts.push(self.parse_ident()?);
        }
        Ok(ObjectName {
            span: start.merge(self.prev_span()),
            parts,
        })
    }
}

/// `x IN (list)`. A list of one parenthesized query is that query's rows, as in `x IN (query)`.
fn extend_dot_expr(lhs: Expr, field: Ident) -> Expr {
    let span = lhs.span.merge(field.span);
    match lhs.kind {
        ExprKind::Ident(first) => Expr { kind: ExprKind::CompoundIdent(vec![first, field]), span },
        ExprKind::CompoundIdent(mut parts) => { parts.push(field); Expr { kind: ExprKind::CompoundIdent(parts), span } }
        _ => Expr { kind: ExprKind::FieldAccess { expr: Box::new(lhs), field }, span },
    }
}

fn is_test_from_choice(choice: step::IsTestChoice) -> IsTest {
    match choice {
        step::IsTestChoice::Null => IsTest::Null,
        step::IsTestChoice::NotNull => IsTest::NotNull,
        step::IsTestChoice::True => IsTest::True,
        step::IsTestChoice::NotTrue => IsTest::NotTrue,
        step::IsTestChoice::False => IsTest::False,
        step::IsTestChoice::NotFalse => IsTest::NotFalse,
        step::IsTestChoice::Unknown => IsTest::Unknown,
        step::IsTestChoice::NotUnknown => IsTest::NotUnknown,
    }
}

fn is_predicate_expr(kind: &ExprKind) -> bool {
    matches!(
        kind,
        ExprKind::Between { .. } | ExprKind::Like { .. }
            | ExprKind::LikeRegex { .. } | ExprKind::InList { .. } | ExprKind::InSubquery { .. }
            | ExprKind::PeriodPredicate { .. } | ExprKind::IsTest { .. } | ExprKind::IsDistinctFrom { .. }
            | ExprKind::Binary { op: BinaryOp::RegexMatch | BinaryOp::RegexIMatch
                | BinaryOp::RegexNotMatch | BinaryOp::RegexNotIMatch, .. }
    )
}

fn peek_cmp_infix(punct: Punct) -> Option<(BinaryOp, Level)> {
    match punct {
        Punct::Equal => Some((BinaryOp::Eq, Level::Comparison)),
        Punct::NotEqual | Punct::LtGt => Some((BinaryOp::NotEq, Level::Comparison)),
        Punct::Lt => Some((BinaryOp::Lt, Level::Comparison)),
        Punct::Le => Some((BinaryOp::LtEq, Level::Comparison)),
        Punct::Gt => Some((BinaryOp::Gt, Level::Comparison)),
        Punct::Ge => Some((BinaryOp::GtEq, Level::Comparison)),
        _ => None,
    }
}

fn peek_regex_infix(punct: Punct) -> Option<(BinaryOp, Level)> {
    match punct {
        Punct::Tilde => Some((BinaryOp::RegexMatch, Level::Pattern)),
        Punct::PgRegexI => Some((BinaryOp::RegexIMatch, Level::Pattern)),
        Punct::PgNotRegex => Some((BinaryOp::RegexNotMatch, Level::Pattern)),
        Punct::PgNotRegexI => Some((BinaryOp::RegexNotIMatch, Level::Pattern)),
        _ => None,
    }
}

fn peek_bit_infix(punct: Punct) -> Option<(BinaryOp, Level)> {
    match punct {
        Punct::Concat => Some((BinaryOp::Concat, Level::Bitwise)),
        Punct::BitwiseOr => Some((BinaryOp::BitOr, Level::Bitwise)),
        Punct::BitwiseXor => Some((BinaryOp::BitXor, Level::Bitwise)),
        Punct::Ampersand => Some((BinaryOp::BitAnd, Level::Bitwise)),
        Punct::ShiftLeft => Some((BinaryOp::ShiftLeft, Level::Bitwise)),
        Punct::ShiftRight => Some((BinaryOp::ShiftRight, Level::Bitwise)),
        _ => None,
    }
}

fn peek_arith_infix(punct: Punct) -> Option<(BinaryOp, Level)> {
    match punct {
        Punct::Plus => Some((BinaryOp::Add, Level::Additive)),
        Punct::Minus => Some((BinaryOp::Sub, Level::Additive)),
        Punct::Asterisk => Some((BinaryOp::Mul, Level::Multiplicative)),
        Punct::Solidus => Some((BinaryOp::Div, Level::Multiplicative)),
        Punct::Percent => Some((BinaryOp::Mod, Level::Multiplicative)),
        _ => None,
    }
}

fn peek_json_infix(punct: Punct) -> Option<(BinaryOp, Level)> {
    match punct {
        Punct::JsonArrow => Some((BinaryOp::JsonArrow, Level::Json)),
        Punct::JsonArrowText => Some((BinaryOp::JsonArrowText, Level::Json)),
        Punct::JsonPath => Some((BinaryOp::JsonPath, Level::Json)),
        Punct::JsonPathText => Some((BinaryOp::JsonPathText, Level::Json)),
        _ => None,
    }
}

fn match_leading_dot_number(first: &Token, second: &Token) -> Option<String> {
    match (&first.kind, &second.kind) {
        (TokenKind::Punct(Punct::Dot), TokenKind::Number(number)) => Some(format!("0.{number}")),
        _ => None,
    }
}

fn match_trailing_suffix_number(first: &Token, second: &Token, third: &TokenKind) -> Option<String> {
    let TokenKind::Number(number) = &first.kind else { return None; };
    if !number.bytes().all(|b| b.is_ascii_digit()) { return None; }
    match &second.kind {
        TokenKind::Word { raw, .. } if raw.eq_ignore_ascii_case("L") => Some(number.clone()),
        TokenKind::Punct(Punct::Dot) if !matches!(third, TokenKind::Word { .. } | TokenKind::QuotedIdent(_)) => {
            Some(format!("{number}.0"))
        }
        _ => None,
    }
}

fn period_base_from_kw(kw: Option<&'static str>) -> Option<step::PeriodBase> {
    match kw? {
        "OVERLAPS" => Some(step::PeriodBase::Overlaps),
        "CONTAINS" => Some(step::PeriodBase::Contains),
        "EQUALS" => Some(step::PeriodBase::Equals),
        "PRECEDES" => Some(step::PeriodBase::Precedes),
        "SUCCEEDS" => Some(step::PeriodBase::Succeeds),
        "LAGS" => Some(step::PeriodBase::Lags),
        "LEADS" => Some(step::PeriodBase::Leads),
        _ => None,
    }
}

fn period_kind_from_op(op: step::PeriodOp) -> PeriodPredicateKind {
    match op {
        step::PeriodOp::Overlaps => PeriodPredicateKind::Overlaps,
        step::PeriodOp::Contains => PeriodPredicateKind::Contains,
        step::PeriodOp::Equals => PeriodPredicateKind::Equals,
        step::PeriodOp::Precedes => PeriodPredicateKind::Precedes,
        step::PeriodOp::Succeeds => PeriodPredicateKind::Succeeds,
        step::PeriodOp::Lags => PeriodPredicateKind::Lags,
        step::PeriodOp::Leads => PeriodPredicateKind::Leads,
        _ => period_modified_kind_from_op(op),
    }
}

fn period_modified_kind_from_op(op: step::PeriodOp) -> PeriodPredicateKind {
    match op {
        step::PeriodOp::StrictlyContains => PeriodPredicateKind::StrictlyContains,
        step::PeriodOp::StrictlyOverlaps => PeriodPredicateKind::StrictlyOverlaps,
        step::PeriodOp::StrictlyPrecedes => PeriodPredicateKind::StrictlyPrecedes,
        step::PeriodOp::StrictlySucceeds => PeriodPredicateKind::StrictlySucceeds,
        step::PeriodOp::StrictlyLags => PeriodPredicateKind::StrictlyLags,
        step::PeriodOp::StrictlyLeads => PeriodPredicateKind::StrictlyLeads,
        _ => period_immediate_kind_from_op(op),
    }
}

fn period_immediate_kind_from_op(op: step::PeriodOp) -> PeriodPredicateKind {
    match op {
        step::PeriodOp::ImmediatelyPrecedes => PeriodPredicateKind::ImmediatelyPrecedes,
        step::PeriodOp::ImmediatelySucceeds => PeriodPredicateKind::ImmediatelySucceeds,
        step::PeriodOp::ImmediatelyLags => PeriodPredicateKind::ImmediatelyLags,
        _ => PeriodPredicateKind::ImmediatelyLeads,
    }
}

fn classify_position_token(kind: &TokenKind) -> step::PositionScanToken {
    match kind {
        TokenKind::Punct(Punct::LParen) => step::PositionScanToken::LParen,
        TokenKind::Punct(Punct::RParen) => step::PositionScanToken::RParen,
        TokenKind::Eof => step::PositionScanToken::Eof,
        TokenKind::Word { keyword: Some(kw), .. } => match kw.canonical {
            "CASE" => step::PositionScanToken::Case,
            "END" => step::PositionScanToken::End,
            "IN" => step::PositionScanToken::In,
            _ => step::PositionScanToken::Other,
        },
        _ => step::PositionScanToken::Other,
    }
}

fn propagate_position_budget_err<T>(err: ParseError) -> Result<Result<T, ParseError>, ParseError> {
    match err {
        error @ (ParseError::Budget(_) | ParseError::PositionWorkLimit(_)) => Err(error),
        other => Ok(Err(other)),
    }
}

fn is_string_token(kind: &TokenKind) -> bool {
    matches!(kind, TokenKind::SingleQuotedString(_) | TokenKind::EscapedString(_) | TokenKind::DollarQuotedString { .. })
}

fn niladic_time_kw(kw: &str) -> Option<NiladicFunction> {
    match kw {
        "CURRENT_DATE" => Some(NiladicFunction::CurrentDate),
        "CURRENT_TIME" => Some(NiladicFunction::CurrentTime),
        "CURRENT_TIMESTAMP" => Some(NiladicFunction::CurrentTimestamp),
        "LOCAL_DATE" => Some(NiladicFunction::LocalDate),
        "LOCALTIME" => Some(NiladicFunction::LocalTime),
        "LOCALTIMESTAMP" => Some(NiladicFunction::LocalTimestamp),
        _ => None,
    }
}

fn niladic_session_kw(kw: &str) -> Option<NiladicFunction> {
    match kw {
        "CURRENT_CATALOG" => Some(NiladicFunction::CurrentCatalog),
        "CURRENT_DATABASE" => Some(NiladicFunction::CurrentDatabase),
        "CURRENT_SCHEMA" => Some(NiladicFunction::CurrentSchema),
        "CURRENT_USER" => Some(NiladicFunction::CurrentUser),
        "USER" => Some(NiladicFunction::User),
        _ => None,
    }
}

fn datetime_calendar_field(kw: &str) -> Option<DateTimeField> {
    match kw {
        "MILLENNIUM" => Some(DateTimeField::Millennium),
        "CENTURY" => Some(DateTimeField::Century),
        "DECADE" => Some(DateTimeField::Decade),
        "YEAR" => Some(DateTimeField::Year),
        "QUARTER" => Some(DateTimeField::Quarter),
        "MONTH" => Some(DateTimeField::Month),
        "WEEK" => Some(DateTimeField::Week),
        _ => None,
    }
}

fn datetime_clock_field(kw: &str) -> Option<DateTimeField> {
    match kw {
        "DAY" => Some(DateTimeField::Day),
        "HOUR" => Some(DateTimeField::Hour),
        "MINUTE" => Some(DateTimeField::Minute),
        "SECOND" => Some(DateTimeField::Second),
        "MILLISECOND" => Some(DateTimeField::Millisecond),
        "MICROSECOND" => Some(DateTimeField::Microsecond),
        "NANOSECOND" => Some(DateTimeField::Nanosecond),
        _ => None,
    }
}

fn datetime_ordinal_zone_field(kw: &str) -> Option<DateTimeField> {
    match kw {
        "DOW" => Some(DateTimeField::Dow),
        "ISODOW" => Some(DateTimeField::Isodow),
        "DOY" => Some(DateTimeField::Doy),
        "EPOCH" => Some(DateTimeField::Epoch),
        "TIMEZONE" => Some(DateTimeField::Timezone),
        "TIMEZONE_HOUR" => Some(DateTimeField::TimezoneHour),
        "TIMEZONE_MINUTE" => Some(DateTimeField::TimezoneMinute),
        _ => None,
    }
}

fn membership(expr: Box<Expr>, list: Vec<Expr>, negated: bool) -> ExprKind {
    let list = match <[Expr; 1]>::try_from(list) {
        Ok([item]) => match parenthesized_query(Box::new(item)) {
            Ok(subquery) => return ExprKind::InSubquery { expr, subquery, negated },
            Err(item) => vec![*item],
        },
        Err(list) => list,
    };
    ExprKind::InList { expr, list, negated }
}

/// The query inside any number of parentheses, or the expression as it was.
fn parenthesized_query(expr: Box<Expr>) -> Result<Box<Query>, Box<Expr>> {
    let Expr { kind, span } = *expr;
    match kind {
        ExprKind::Subquery(query) => Ok(query),
        ExprKind::Nested(inner) => {
            parenthesized_query(inner).map_err(|inner| Box::new(Expr { kind: ExprKind::Nested(inner), span }))
        }
        kind => Err(Box::new(Expr { kind, span })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;

    fn budget() -> ParseBudget {
        ParseBudget::new(MemoryBudget::new(8 << 20))
    }

    #[test]
    fn parses_select_with_exclude_rename_temporal_clauses_and_windows() {
        let sql = "SETTING DEFAULT VALID_TIME AS OF TIMESTAMP '2026-01-01T00:00:00Z' \
                   WITH MATERIALIZED cte AS (SELECT * EXCLUDE (_id) RENAME (a AS b) FROM docs FOR VALID_TIME ALL) \
                   SELECT x, SUM(y) OVER w FROM cte WINDOW w AS (PARTITION BY x ORDER BY y DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";
        let stmt = parse_statement(sql, &mut budget()).unwrap();
        let Statement::Query(query) = stmt.statement else { panic!("expected query") };
        assert_eq!(query.settings.len(), 1);
        assert_eq!(query.with.as_ref().unwrap().ctes[0].materialized, Some(true));
    }

    #[test]
    fn parses_set_clock_time_as_dedicated_control_statement() {
        let stmt = parse_statement("SET CLOCK_TIME = TIMESTAMP '2026-12-07T00:00:00Z'", &mut budget()).unwrap();
        assert!(matches!(
            stmt.statement,
            Statement::Control(ControlStatement::SetClockTime { value: ClockTimeSetting::Expr(_), .. })
        ));
        let reset = parse_statement("SET CLOCK_TIME = DEFAULT", &mut budget()).unwrap();
        assert!(matches!(
            reset.statement,
            Statement::Control(ControlStatement::SetClockTime { value: ClockTimeSetting::Default, .. })
        ));
    }

    #[test]
    fn a_text_is_read_to_its_end_with_an_end_token_and_without() {
        let tokens = Lexer::new("SELECT 1").tokenize(&mut budget()).unwrap();
        let parse = |tokens: Vec<Token>| parse_tokens_statement(tokens, &mut budget());
        assert_eq!(parse(tokens.clone()).unwrap(), parse(tokens[..2].to_vec()).unwrap());
        // An end that stands before another token ends nothing.
        let split = vec![tokens[0].clone(), tokens[1].clone(), tokens[2].clone(), tokens[1].clone()];
        assert!(matches!(parse(split), Err(ParseError::Syntax(_))));
    }

    #[test]
    fn create_index_rejects_duplicate_option_keys() {
        let ok = parse_statement(
            "CREATE SEARCH INDEX idx_docs ON docs (body) WITH (analyzer = 'english', k1 = 1.2)",
            &mut budget(),
        )
        .unwrap();
        assert!(matches!(ok.statement, Statement::CreateIndex(_)));

        let err = parse_statement(
            "CREATE SEARCH INDEX idx_docs ON docs (body) WITH (analyzer = 'english', ANALYZER = 'simple')",
            &mut budget(),
        )
        .unwrap_err();
        assert!(matches!(err, ParseError::Syntax(_)));
    }

    #[test]
    fn parses_patch_erase_returning_and_niladic_functions() {
        let patch = parse_statement(
            "PATCH INTO docs FOR PORTION OF VALID_TIME FROM TIMESTAMP '2026-01-01T00:00:00Z' RECORDS {_id: 1, ts: CURRENT_TIMESTAMP} RETURNING _id",
            &mut budget(),
        )
        .unwrap();
        assert!(matches!(patch.statement, Statement::Patch(_)));

        let erase = parse_statement("ERASE FROM docs WHERE _id = $1 RETURNING _id", &mut budget()).unwrap();
        assert!(matches!(erase.statement, Statement::Erase(_)));

        let expr = parse_expr("CURRENT_USER", &mut budget()).unwrap();
        assert_eq!(expr.kind, ExprKind::Niladic(NiladicFunction::CurrentUser));
    }

    /// Runs on the smallest stack a caller has: what overflows here aborts a server, whoever sent the SQL.
    #[test]
    fn no_statement_text_overflows_the_stack() {
        // Long enough to overflow, and short enough for the lexer's work limit to let it through to the parser.
        const LONG: usize = 20_000;
        let nest = |open: &str, middle: &str, close: &str| format!("{}{middle}{}", open.repeat(LONG), close.repeat(LONG));
        let hostile = [
            format!("SELECT * FROM {}", nest("(", "docs", ")")),
            format!("SELECT * FROM {}", "(".repeat(LONG)),
            format!("SELECT * FROM {}", nest("(SELECT * FROM ", "docs", ") AS t")),
            nest("(", "SELECT 1", ")"),
            format!("SELECT {}", nest("(", "1", ")")),
            format!("SELECT {} 1", "- ".repeat(LONG)),
            format!("SELECT {} TRUE", "NOT ".repeat(LONG)),
            format!("SELECT 1{}", " + 1".repeat(LONG)),
            format!("SELECT 1{}", " OR 1".repeat(LONG)),
            format!("SELECT x{}", " IS NULL".repeat(LONG)),
            format!("SELECT x{}", "::INT".repeat(LONG)),
            format!("SELECT x{}", "[1]".repeat(LONG)),
            format!("SELECT x::INT{}", "[]".repeat(LONG)),
            format!("SELECT x{}", " IN (1)".repeat(LONG)),
            format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(LONG)),
            format!("SELECT * FROM a{}", " CROSS JOIN a".repeat(LONG)),
            format!("{} SELECT 1", "EXPLAIN ".repeat(LONG)),
        ];
        std::thread::Builder::new().stack_size(2 << 20).spawn(move || {
            for sql in hostile {
                let mut budget = ParseBudget::new(MemoryBudget::new(1 << 30));
                let start = sql.get(..40).unwrap_or(&sql).to_owned();
                assert!(parse_statement(&sql, &mut budget).is_err(), "{start}");
            }
        }).unwrap().join().unwrap();
    }

    #[test]
    fn long_chains_and_wide_lists_stay_within_the_height_limit() {
        for sql in [
            format!("SELECT * FROM t WHERE a = 1{}", " OR a = 1".repeat(1500)),
            format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(1500)),
            format!("INSERT INTO t (_id, v) VALUES (1, 1 + 1){}", ", (1, 1 + 1)".repeat(5000)),
            format!("SELECT 1 + 1{}", ", 1 + 1".repeat(5000)),
            // Two long chains side by side are no taller than one.
            format!("SELECT 1{0}, 1{0}", " + 1".repeat(1500)),
        ] {
            let start = sql.get(..40).unwrap_or(&sql).to_owned();
            if let Err(error) = parse_statement(&sql, &mut ParseBudget::new(MemoryBudget::new(1 << 30))) { panic!("{start}: {error:?}"); }
        }
        let statements = format!("SELECT 1{};", " + 1".repeat(1500)).repeat(3);
        assert_eq!(parse_script(&statements, &mut ParseBudget::new(MemoryBudget::new(1 << 30))).unwrap().len(), 3);
    }

    #[test]
    fn parses_script_splitting_and_rejects_empty_statements() {
        let script = parse_script("SELECT 1; SELECT 2;", &mut budget()).unwrap();
        assert_eq!(script.len(), 2);
        assert!(parse_script("SELECT 1;; SELECT 2", &mut budget()).is_err());
        assert!(parse_script("; SELECT 1", &mut budget()).is_err());
    }

    #[test]
    fn parses_corpus_grammar_extensions() {
        // CREATE TABLE with column list and constraints (dml.test, select5.test)
        let ct1 = parse_statement("CREATE TABLE t2 (_id, col1, col2)", &mut budget()).unwrap();
        let Statement::CreateTable(t1) = ct1.statement else { panic!("expected CreateTable") };
        assert_eq!(t1.columns.len(), 3);

        let ct2 = parse_statement(
            "CREATE TABLE t1 (a1 INTEGER PRIMARY KEY, b1 INTEGER NOT NULL, x1 VARCHAR) PLACE BY (a1)",
            &mut budget(),
        )
        .unwrap();
        let Statement::CreateTable(t2) = ct2.statement else { panic!("expected CreateTable") };
        assert_eq!(t2.columns.len(), 3);
        assert!(t2.columns[0].primary_key);
        assert_eq!(t2.columns[1].nullable, Some(false));
        assert!(t2.placement.is_some());

        // SETTING DEFAULT VALID_TIME ALL / AS OF ... (set-functions.test, gcse-statistics.test)
        let q1 = parse_statement(
            "SETTING DEFAULT VALID_TIME ALL SELECT * FROM docs",
            &mut budget(),
        )
        .unwrap();
        let Statement::Query(q1) = q1.statement else { panic!("expected Query") };
        assert!(matches!(
            q1.settings.as_slice(),
            [Setting::DefaultTemporal { axis: TemporalAxis::ValidTime, spec: TemporalSpec::All, .. }]
        ));

        let q2 = parse_statement(
            "SETTING DEFAULT VALID_TIME AS OF TIMESTAMP '2026-01-01T00:00:00Z' SELECT * FROM docs",
            &mut budget(),
        )
        .unwrap();
        let Statement::Query(q2) = q2.statement else { panic!("expected Query") };
        assert!(matches!(
            q2.settings.as_slice(),
            [Setting::DefaultTemporal { axis: TemporalAxis::ValidTime, spec: TemporalSpec::AsOf(_), .. }]
        ));

        // OBJECT(k: v, ...) constructor (object-array.test)
        let obj = parse_expr("OBJECT(foo: 2, bar: OBJECT(baz: 'biff'))", &mut budget()).unwrap();
        let ExprKind::Record(fields) = obj.kind else { panic!("expected Record") };
        assert_eq!(fields.len(), 2);

        // ASSERT <expr> and ASSERT [NOT] EXISTS <query>
        let a1 = parse_statement("ASSERT CURRENT_TIMESTAMP < TIMESTAMP '2030-01-01T00:00:00Z'", &mut budget()).unwrap();
        assert!(matches!(a1.statement, Statement::Assert(_)));
        let a2 = parse_statement("ASSERT NOT EXISTS SELECT 1 FROM docs", &mut budget()).unwrap();
        assert!(matches!(a2.statement, Statement::Assert(a) if matches!(a.expr.kind, ExprKind::Exists { negated: true, .. })));

        // RESET CLOCK_TIME
        let reset = parse_statement("RESET CLOCK_TIME", &mut budget()).unwrap();
        assert!(matches!(
            reset.statement,
            Statement::Control(ControlStatement::SetClockTime { value: ClockTimeSetting::Default, .. })
        ));

        // Unquoted `start`, `end` column names and period predicates (period_predicates.test)
        assert!(parse_statement("INSERT INTO t1(_id, start, end) VALUES(1, DATE '2000-01-01', DATE '3000-01-01')", &mut budget()).is_ok());
        assert!(parse_statement("SELECT t1._id, t1.start, t1.end FROM t1 WHERE t1._VALID_TIME CONTAINS PERIOD (t1.start, t1.end)", &mut budget()).is_ok());

        // Typed string literals
        assert!(parse_expr("DURATION 'PT1H'", &mut budget()).is_ok());
        assert!(parse_expr("URI 'https://example.com'", &mut budget()).is_ok());
        assert!(parse_expr("KEYWORD 'foo'", &mut budget()).is_ok());
    }
}
