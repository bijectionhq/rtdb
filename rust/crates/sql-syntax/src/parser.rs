//! Hand-written recursive-descent + Pratt expression parser for RTDB SQL (Pass I §3.1).
//!
//! One recognizer over [`Lexer`](crate::lexer::Lexer), [`Lexicon`](crate::lexicon::Lexicon),
//! and [`ParseBudget`](crate::budget::ParseBudget). Builds the exact RTDB AST and reports
//! furthest-failure [`SyntaxError`] diagnostics.

use std::collections::BTreeSet;

use crate::ast::*;
use crate::budget::ParseBudget;
use crate::diagnostic::{Expected, Found, FurthestError, ParseError, Span, SyntaxError};
use crate::lexer::{Lexer, Punct, Token, TokenKind};
use crate::lexicon::KeywordClass;

/// Parses a semicolon-separated SQL script (one or more statements) under `budget`.
pub fn parse_script(source: &str, budget: &mut ParseBudget) -> Result<Vec<SpannedStatement>, ParseError> {
    let tokens = Lexer::new(source).tokenize(budget)?;
    let mut parser = Parser::new(tokens, budget);
    parser.parse_script()
}

/// Parses a single SQL statement (with optional trailing semicolon) under `budget`.
pub fn parse_statement(source: &str, budget: &mut ParseBudget) -> Result<SpannedStatement, ParseError> {
    let mut statements = parse_script(source, budget)?;
    if statements.len() != 1 {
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
pub fn parse_tokens_statement(mut tokens: Vec<Token>, budget: &mut ParseBudget) -> Result<SpannedStatement, ParseError> {
    if !matches!(tokens.last().map(|t| &t.kind), Some(TokenKind::Eof)) {
        let end = tokens.last().map_or(0, |t| t.span.end);
        tokens.push(Token { kind: TokenKind::Eof, span: Span::empty(end) });
    }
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

/// Passive recursive-descent + Pratt parser.
pub struct Parser<'b> {
    tokens: Vec<Token>,
    pos: usize,
    budget: &'b mut ParseBudget,
    furthest: FurthestError,
}

impl<'b> Parser<'b> {
    pub fn new(tokens: Vec<Token>, budget: &'b mut ParseBudget) -> Self {
        Self {
            tokens,
            pos: 0,
            budget,
            furthest: FurthestError::default(),
        }
    }

    fn current(&self) -> &Token {
        &self.tokens[self.pos.min(self.tokens.len() - 1)]
    }

    fn peek(&self, offset: usize) -> &Token {
        &self.tokens[(self.pos + offset).min(self.tokens.len() - 1)]
    }

    fn is_eof(&self) -> bool {
        matches!(self.current().kind, TokenKind::Eof)
    }

    fn advance(&mut self) -> &Token {
        let idx = self.pos.min(self.tokens.len() - 1);
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        &self.tokens[idx]
    }

    fn prev_span(&self) -> Span {
        if self.pos == 0 {
            Span::empty(0)
        } else {
            self.tokens[self.pos - 1].span
        }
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

    fn detail_error(&mut self, span: Span, msg: impl Into<String>) -> ParseError {
        let tok = self.current().clone();
        let found = match &tok.kind {
            TokenKind::Eof => Found::EndOfInput,
            other => Found::Token(other.describe()),
        };
        ParseError::Syntax(SyntaxError::with_detail(span, found, msg))
    }

    fn enter(&mut self) -> Result<(), ParseError> {
        self.budget.enter()?;
        Ok(())
    }

    fn leave(&mut self) {
        self.budget.leave();
    }

    // -----------------------------------------------------------------------
    // Script and statement dispatch
    // -----------------------------------------------------------------------

    pub fn parse_script(&mut self) -> Result<Vec<SpannedStatement>, ParseError> {
        let mut statements = Vec::new();
        if self.is_eof() {
            return Ok(statements);
        }
        if self.is_punct(Punct::Semi) {
            let span = self.current().span;
            return Err(self.detail_error(span, "Expected an SQL statement before the semicolon"));
        }
        loop {
            let stmt = self.parse_spanned_statement()?;
            statements.push(stmt);
            if self.eat_punct(Punct::Semi) {
                if self.is_eof() {
                    break;
                }
                if self.is_punct(Punct::Semi) {
                    let span = self.current().span;
                    return Err(self.detail_error(span, "Expected an SQL statement between semicolons"));
                }
            } else if self.is_eof() {
                break;
            } else {
                return Err(self.unexpected(Expected::Token(";")));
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
        self.enter()?;
        let result = self.parse_statement_inner();
        self.leave();
        result
    }

    fn parse_statement_inner(&mut self) -> Result<Statement, ParseError> {
        if self.is_kw("EXPLAIN") {
            return self.parse_explain().map(|e| Statement::Explain(Box::new(e)));
        }
        if self.is_kw("BEGIN") || self.is_kw("START") || self.is_kw("COMMIT")
            || self.is_kw("ROLLBACK") || self.is_kw("SET") || self.is_kw("RESET")
            || self.is_kw("SHOW") || self.is_kw("DISCARD")
            || self.is_kw("PREPARE") || self.is_kw("EXECUTE")
        {
            return self.parse_control().map(Statement::Control);
        }
        if self.is_kw("INSERT") {
            return self.parse_insert().map(|s| Statement::Insert(Box::new(s)));
        }
        if self.is_kw("UPDATE") {
            return self.parse_update().map(|s| Statement::Update(Box::new(s)));
        }
        if self.is_kw("DELETE") {
            return self.parse_delete().map(|s| Statement::Delete(Box::new(s)));
        }
        if self.is_kw("ERASE") {
            return self.parse_erase().map(|s| Statement::Erase(Box::new(s)));
        }
        if self.is_kw("PATCH") {
            return self.parse_patch().map(|s| Statement::Patch(Box::new(s)));
        }
        if self.is_kw("ASSERT") {
            return self.parse_assert().map(|s| Statement::Assert(Box::new(s)));
        }
        if self.is_kw("CREATE") {
            return self.parse_create();
        }
        if self.is_kw("DROP") {
            return self.parse_drop();
        }
        if self.is_kw("GRANT") {
            return self.parse_grant().map(|s| Statement::Grant(Box::new(s)));
        }
        if self.is_kw("REVOKE") {
            return self.parse_revoke().map(|s| Statement::Revoke(Box::new(s)));
        }
        if self.is_kw("ATTACH") {
            return self.parse_attach().map(|s| Statement::AttachDatabase(Box::new(s)));
        }
        if self.is_kw("DETACH") {
            return self.parse_detach().map(|s| Statement::DetachDatabase(Box::new(s)));
        }
        if self.is_kw("ALTER") {
            return self.parse_alter_user().map(|s| Statement::AlterUser(Box::new(s)));
        }
        if self.is_kw("COPY") {
            return self.parse_copy().map(|s| Statement::Copy(Box::new(s)));
        }
        if self.is_kw("XTQL") {
            return self.parse_embedded_xtql().map(Statement::Xtql);
        }
        self.parse_query().map(|q| Statement::Query(Box::new(q)))
    }

    // -----------------------------------------------------------------------
    // Control statements (BEGIN, COMMIT, ROLLBACK, SET CLOCK_TIME, SET TIME ZONE, SET, SHOW, DISCARD)
    // -----------------------------------------------------------------------

    fn parse_control(&mut self) -> Result<ControlStatement, ParseError> {
        let start = self.current().span;
        if self.eat_kw("PREPARE") {
            let name = self.parse_ident()?;
            self.expect_kw("AS")?;
            let statement = self.parse_statement()?;
            return Ok(ControlStatement::Prepare {
                name,
                statement: Box::new(statement),
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("EXECUTE") {
            let name = self.parse_ident()?;
            let mut args = Vec::new();
            if self.eat_punct(Punct::LParen) {
                if self.is_punct(Punct::RParen) {
                    return Err(self.detail_error(self.current().span, "EXECUTE parentheses require an argument"));
                }
                loop {
                    args.push(self.parse_expr_bp(0)?);
                    if !self.eat_punct(Punct::Comma) {
                        break;
                    }
                }
                self.expect_punct(Punct::RParen)?;
            }
            return Ok(ControlStatement::Execute {
                name,
                args,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("BEGIN") {
            let _ = self.eat_kw("TRANSACTION");
            let modes = self.parse_transaction_modes(true)?;
            return Ok(ControlStatement::Begin {
                modes,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("START") {
            self.expect_kw("TRANSACTION")?;
            let modes = self.parse_transaction_modes(true)?;
            return Ok(ControlStatement::Begin {
                modes,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("COMMIT") {
            let mode = if self.eat_kw("SYNC") {
                Some(CommitMode::Sync)
            } else if self.eat_kw("ASYNC") {
                Some(CommitMode::Async)
            } else {
                None
            };
            return Ok(ControlStatement::Commit {
                mode,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("ROLLBACK") {
            return Ok(ControlStatement::Rollback { span: start.merge(self.prev_span()) });
        }
        if self.eat_kw("DISCARD") {
            let target = if self.eat_kw("ALL") {
                DiscardTarget::All
            } else if self.eat_kw("PLANS") {
                DiscardTarget::Plans
            } else if self.eat_kw("SEQUENCES") {
                DiscardTarget::Sequences
            } else if self.eat_kw("TEMP") || self.eat_kw("TEMPORARY") {
                DiscardTarget::Temp
            } else {
                return Err(self.unexpected(Expected::Rule("DISCARD target")));
            };
            return Ok(ControlStatement::Discard {
                target,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("SHOW") {
            if self.eat_kw("TRANSACTION") {
                self.expect_kw("ISOLATION")?;
                self.expect_kw("LEVEL")?;
                return Ok(ControlStatement::ShowTransactionIsolationLevel {
                    span: start.merge(self.prev_span()),
                });
            }
            if self.is_kw("TIME") && self.is_kw_at(1, "ZONE") {
                let a = self.advance().span;
                let b = self.advance().span;
                let name = ObjectName {
                    parts: vec![Ident { value: "timezone".into(), quoted: false, span: a.merge(b) }],
                    span: a.merge(b),
                };
                return Ok(ControlStatement::Show {
                    name,
                    is_time_zone: true,
                    span: start.merge(self.prev_span()),
                });
            }
            let name = self.parse_control_param_name()?;
            return Ok(ControlStatement::Show {
                name,
                is_time_zone: false,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("RESET") {
            self.expect_kw("CLOCK_TIME")?;
            return Ok(ControlStatement::SetClockTime {
                value: ClockTimeSetting::Default,
                span: start.merge(self.prev_span()),
            });
        }
        // SET ...
        self.expect_kw("SET")?;
        if self.eat_kw("TRANSACTION") {
            let modes = self.parse_transaction_modes(false)?;
            return Ok(ControlStatement::SetTransaction {
                modes,
                span: start.merge(self.prev_span()),
            });
        }
        if self.is_kw("ROLE") && !self.is_set_separator_at(1) {
            self.advance();
            let role = if self.eat_kw("NONE") {
                None
            } else {
                Some(self.parse_ident()?)
            };
            return Ok(ControlStatement::SetRole {
                role,
                span: start.merge(self.prev_span()),
            });
        }
        let local = self.eat_kw("LOCAL");
        let session = !local && self.eat_kw("SESSION");
        if session && self.eat_kw("CHARACTERISTICS") {
            self.expect_kw("AS")?;
            self.expect_kw("TRANSACTION")?;
            let mut access = None;
            loop {
                if self.eat_kw("ISOLATION") {
                    let _ = self.parse_isolation_level()?;
                } else {
                    self.expect_kw("READ")?;
                    access = Some(if self.eat_kw("ONLY") {
                        AccessMode::ReadOnly
                    } else {
                        self.expect_kw("WRITE")?;
                        AccessMode::ReadWrite
                    });
                }
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
                let _ = self.eat_kw("TRANSACTION");
            }
            return Ok(ControlStatement::SetSessionCharacteristics {
                access,
                span: start.merge(self.prev_span()),
            });
        }
        if !session && !local && self.eat_kw("CLOCK_TIME") {
            if !self.eat_punct(Punct::Equal) && !self.eat_kw("TO") {
                return Err(self.unexpected(Expected::Token("=")));
            }
            let value = if self.eat_kw("DEFAULT") {
                ClockTimeSetting::Default
            } else {
                ClockTimeSetting::Expr(self.parse_control_expr()?)
            };
            return Ok(ControlStatement::SetClockTime {
                value,
                span: start.merge(self.prev_span()),
            });
        }
        if !session && !local && self.eat_kw("AWAIT_TOKEN") {
            if !self.eat_punct(Punct::Equal) && !self.eat_kw("TO") {
                return Err(self.unexpected(Expected::Token("=")));
            }
            let value = self.parse_control_expr()?;
            return Ok(ControlStatement::SetAwaitToken {
                value,
                span: start.merge(self.prev_span()),
            });
        }
        if self.is_kw("TIME") && self.is_kw_at(1, "ZONE") {
            self.advance();
            self.advance();
            let _ = self.eat_punct(Punct::Equal) || self.eat_kw("TO");
            let value = if self.eat_kw("DEFAULT") {
                TimeZoneSetting::Default
            } else if self.eat_kw("LOCAL") {
                TimeZoneSetting::Local
            } else {
                TimeZoneSetting::Expr(self.parse_control_expr()?)
            };
            return Ok(ControlStatement::SetTimeZone {
                local,
                value,
                span: start.merge(self.prev_span()),
            });
        }
        if self.is_kw("TIMEZONE") && !self.is_set_separator_at(1) {
            self.advance();
            let value = if self.eat_kw("DEFAULT") {
                TimeZoneSetting::Default
            } else if self.eat_kw("LOCAL") {
                TimeZoneSetting::Local
            } else {
                TimeZoneSetting::Expr(self.parse_control_expr()?)
            };
            return Ok(ControlStatement::SetTimeZone {
                local,
                value,
                span: start.merge(self.prev_span()),
            });
        }
        let name = self.parse_control_param_name()?;
        if !self.eat_punct(Punct::Equal) && !self.eat_kw("TO") {
            return Err(self.unexpected(Expected::Token("=")));
        }
        let (values, is_default) = if self.eat_kw("DEFAULT") {
            (Vec::new(), true)
        } else {
            let mut vals = vec![self.parse_control_expr()?];
            while self.eat_punct(Punct::Comma) {
                vals.push(self.parse_control_expr()?);
            }
            (vals, false)
        };
        Ok(ControlStatement::SetGeneric {
            local,
            name,
            values,
            is_default,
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
        if self.eat_kw("SNAPSHOT_TIME") {
            Ok(TransactionMode::SnapshotTime(self.parse_control_option_value()?))
        } else if self.eat_kw("SNAPSHOT_TOKEN") {
            Ok(TransactionMode::SnapshotToken(self.parse_control_option_value()?))
        } else if self.eat_kw("CLOCK_TIME") {
            Ok(TransactionMode::ClockTime(self.parse_control_option_value()?))
        } else if self.eat_kw("AWAIT_TOKEN") {
            Ok(TransactionMode::AwaitToken(self.parse_control_option_value()?))
        } else if self.eat_kw("SYSTEM_TIME") {
            Ok(TransactionMode::SystemTime(self.parse_control_option_value()?))
        } else if self.eat_kw("METADATA") {
            Ok(TransactionMode::Metadata(self.parse_control_option_value()?))
        } else if self.eat_kw("ASYNC") {
            Ok(TransactionMode::Async(self.parse_control_option_value()?))
        } else if self.eat_kw("TIMEZONE") {
            Ok(TransactionMode::TimeZone(self.parse_control_option_value()?))
        } else if self.is_kw("TIME") && self.is_kw_at(1, "ZONE") {
            self.advance();
            self.advance();
            Ok(TransactionMode::TimeZone(self.parse_control_option_value()?))
        } else {
            Err(self.unexpected(Expected::Rule("transaction option")))
        }
    }

    fn parse_transaction_modes(&mut self, allow_empty: bool) -> Result<Vec<TransactionMode>, ParseError> {
        if self.is_eof() || self.is_punct(Punct::Semi) {
            if allow_empty {
                return Ok(Vec::new());
            }
            return Err(self.detail_error(self.current().span, "SET TRANSACTION requires transaction characteristics"));
        }
        let mut modes = Vec::new();
        loop {
            if self.eat_kw("ISOLATION") {
                modes.push(TransactionMode::IsolationLevel(self.parse_isolation_level()?));
            } else if self.eat_kw("READ") {
                let read_only = if self.eat_kw("ONLY") {
                    true
                } else {
                    self.expect_kw("WRITE")?;
                    false
                };
                if allow_empty && self.eat_kw("WITH") {
                    self.expect_punct(Punct::LParen)?;
                    let mut opts = Vec::new();
                    while !self.is_punct(Punct::RParen) {
                        if self.eat_punct(Punct::Comma) {
                            continue;
                        }
                        opts.push(self.parse_transaction_option()?);
                        if self.is_punct(Punct::RParen) {
                            break;
                        }
                        self.expect_punct(Punct::Comma)?;
                    }
                    self.expect_punct(Punct::RParen)?;
                    modes.push(if read_only {
                        TransactionMode::ReadOnlyWith(opts)
                    } else {
                        TransactionMode::ReadWriteWith(opts)
                    });
                } else {
                    modes.push(if read_only { TransactionMode::ReadOnly } else { TransactionMode::ReadWrite });
                }
            } else {
                modes.push(self.parse_transaction_option()?);
            }
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(modes)
    }

    fn parse_control_param_name(&mut self) -> Result<ObjectName, ParseError> {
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

    // -----------------------------------------------------------------------
    // EXPLAIN, COPY, XTQL
    // -----------------------------------------------------------------------

    fn parse_explain(&mut self) -> Result<ExplainStatement, ParseError> {
        let start = self.expect_kw("EXPLAIN")?;
        let mut analyze = false;
        let mut options = Vec::new();
        if self.eat_punct(Punct::LParen) {
            loop {
                let key = self.parse_any_ident()?;
                let val = if !self.is_punct(Punct::Comma) && !self.is_punct(Punct::RParen) {
                    Some(self.parse_expr_bp(0)?)
                } else {
                    None
                };
                if key.normalized() == "analyze" {
                    analyze = true;
                }
                options.push((key, val));
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
            self.expect_punct(Punct::RParen)?;
        } else if self.eat_kw("ANALYZE") {
            analyze = true;
        }
        let statement = self.parse_statement()?;
        Ok(ExplainStatement {
            analyze,
            options,
            statement,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_copy(&mut self) -> Result<CopyStatement, ParseError> {
        let start = self.expect_kw("COPY")?;
        let target = if self.is_punct(Punct::LParen) {
            let open_paren_end = self.advance().span.end;
            let q_start = self.current().span;
            let query = self.parse_query()?;
            let query_span = q_start.merge(self.prev_span());
            self.expect_punct(Punct::RParen)?;
            CopyTarget::Query {
                query: Box::new(query),
                open_paren_end,
                query_span,
            }
        } else {
            let name = self.parse_object_name()?;
            let columns = if self.eat_punct(Punct::LParen) {
                let cols = self.parse_ident_list()?;
                self.expect_punct(Punct::RParen)?;
                cols
            } else {
                Vec::new()
            };
            CopyTarget::Table { name, columns }
        };
        let direction = if self.eat_kw("FROM") {
            self.expect_kw("STDIN")?;
            CopyDirection::FromStdin
        } else if self.eat_kw("TO") {
            self.expect_kw("STDOUT")?;
            CopyDirection::ToStdout
        } else {
            return Err(self.unexpected(Expected::Keyword("FROM or TO")));
        };
        let mut formats = Vec::new();
        self.expect_kw("WITH")?;
        self.expect_punct(Punct::LParen)?;
        while !self.is_punct(Punct::RParen) {
            if self.eat_punct(Punct::Comma) {
                continue;
            }
            self.expect_kw("FORMAT")?;
            let _ = self.eat_punct(Punct::Equal);
            formats.push(self.parse_string_value()?);
            if self.is_punct(Punct::RParen) {
                break;
            }
            self.expect_punct(Punct::Comma)?;
        }
        self.expect_punct(Punct::RParen)?;
        Ok(CopyStatement {
            target,
            direction,
            formats,
            span: start.merge(self.prev_span()),
        })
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
            self.expect_punct(Punct::RParen)?;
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
        self.enter()?;
        let res = self.parse_query_inner();
        self.leave();
        res
    }

    fn parse_query_inner(&mut self) -> Result<Query, ParseError> {
        let start = self.current().span;
        let mut settings = Vec::new();
        if self.eat_kw("SETTING") {
            loop {
                let s_start = self.current().span;
                if self.eat_kw("DEFAULT") {
                    let axis = if self.eat_kw("VALID_TIME") {
                        TemporalAxis::ValidTime
                    } else if self.eat_kw("SYSTEM_TIME") {
                        TemporalAxis::SystemTime
                    } else {
                        return Err(self.unexpected(Expected::Keyword("VALID_TIME or SYSTEM_TIME")));
                    };
                    let _ = self.eat_kw("TO");
                    let spec = if self.eat_kw("ALL") {
                        TemporalSpec::All
                    } else if self.eat_kw("AS") {
                        self.expect_kw("OF")?;
                        TemporalSpec::AsOf(self.parse_expr_bp(0)?)
                    } else if self.eat_kw("FROM") {
                        let from = self.parse_expr_bp(0)?;
                        self.expect_kw("TO")?;
                        let to = self.parse_expr_bp(0)?;
                        TemporalSpec::FromTo { from, to: Some(to) }
                    } else if self.eat_kw("BETWEEN") {
                        let s = self.parse_expr_bp(21)?;
                        self.expect_kw("AND")?;
                        let e = self.parse_expr_bp(21)?;
                        TemporalSpec::Between { start: s, end: e }
                    } else {
                        return Err(self.unexpected(Expected::Keyword("ALL, AS OF, FROM, or BETWEEN")));
                    };
                    settings.push(Setting::DefaultTemporal {
                        axis,
                        spec,
                        span: s_start.merge(self.prev_span()),
                    });
                } else {
                    let key = self.parse_any_ident()?;
                    if !self.eat_punct(Punct::Equal) && !self.eat_kw("TO") {
                        return Err(self.unexpected(Expected::Token("=")));
                    }
                    let value = self.parse_expr_bp(0)?;
                    settings.push(Setting::KeyValue {
                        key,
                        value,
                        span: s_start.merge(self.prev_span()),
                    });
                }
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
        }

        let with = if self.is_kw("WITH") {
            Some(self.parse_with()?)
        } else {
            None
        };

        let body = self.parse_query_body(0)?;

        let mut order_by = Vec::new();
        if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            order_by = self.parse_order_by_list()?;
        }

        let mut limit = None;
        let mut offset = None;
        let mut fetch = None;

        loop {
            if self.eat_kw("LIMIT") {
                if self.is_kw("ALL") {
                    let span = self.current().span;
                    return Err(self.detail_error(span, "LIMIT requires an unsigned integer or parameter"));
                }
                limit = Some(self.parse_expr_bp(0)?);
            } else if self.eat_kw("OFFSET") {
                offset = Some(self.parse_expr_bp(0)?);
                let _ = self.eat_kw("ROW") || self.eat_kw("ROWS");
            } else if self.eat_kw("FETCH") {
                let f_start = self.prev_span();
                let _ = self.eat_kw("FIRST") || self.eat_kw("NEXT");
                let count = if !self.is_kw("ROW") && !self.is_kw("ROWS") {
                    Some(self.parse_expr_bp(0)?)
                } else {
                    None
                };
                let _ = self.eat_kw("ROW") || self.eat_kw("ROWS");
                if self.eat_kw("WITH") {
                    self.expect_kw("TIES")?;
                    return Err(self.detail_error(self.prev_span(), "FETCH WITH TIES is not supported"));
                }
                self.expect_kw("ONLY")?;
                fetch = Some(Fetch {
                    count,
                    with_ties: false,
                    span: f_start.merge(self.prev_span()),
                });
            } else {
                break;
            }
        }

        Ok(Query {
            settings,
            with,
            body,
            order_by,
            limit,
            offset,
            fetch,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_with(&mut self) -> Result<With, ParseError> {
        let start = self.expect_kw("WITH")?;
        let recursive = self.eat_kw("RECURSIVE");
        let mut ctes = Vec::new();
        loop {
            let c_start = self.current().span;
            let alias = self.parse_ident()?;
            let columns = if self.eat_punct(Punct::LParen) {
                let cols = self.parse_ident_list()?;
                self.expect_punct(Punct::RParen)?;
                cols
            } else {
                Vec::new()
            };
            self.expect_kw("AS")?;
            let materialized = if self.eat_kw("MATERIALIZED") {
                Some(true)
            } else if self.eat_kw("NOT") {
                self.expect_kw("MATERIALIZED")?;
                Some(false)
            } else {
                None
            };
            self.expect_punct(Punct::LParen)?;
            let query = self.parse_query()?;
            self.expect_punct(Punct::RParen)?;
            ctes.push(Cte {
                alias,
                columns,
                materialized,
                query: Box::new(query),
                span: c_start.merge(self.prev_span()),
            });
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(With {
            recursive,
            ctes,
            span: start.merge(self.prev_span()),
        })
    }

    fn starts_query_body(&self) -> bool {
        self.is_kw("SELECT")
            || self.is_kw("FROM")
            || self.is_kw("VALUES")
            || self.is_kw("RECORDS")
            || self.is_kw("WITH")
            || self.is_kw("SETTING")
            || self.is_kw("XTQL")
    }

    fn parse_query_body(&mut self, min_prec: u8) -> Result<QueryBody, ParseError> {
        let start = self.current().span;
        let mut left = if self.is_kw("SELECT") {
            QueryBody::Select(Box::new(self.parse_select()?))
        } else if self.is_kw("FROM") {
            QueryBody::FromPipeline(Box::new(self.parse_from_pipeline()?))
        } else if self.is_kw("VALUES") {
            QueryBody::Values(self.parse_values()?)
        } else if self.eat_kw("RECORDS") {
            let mut records = Vec::new();
            loop {
                records.push(self.parse_expr_bp(0)?);
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
            QueryBody::Records(records)
        } else if self.is_kw("XTQL") {
            QueryBody::Xtql(self.parse_embedded_xtql()?)
        } else if self.eat_punct(Punct::LParen) {
            let inner = self.parse_query()?;
            self.expect_punct(Punct::RParen)?;
            QueryBody::Parenthesized(Box::new(inner))
        } else {
            return Err(self.unexpected(Expected::Rule("SELECT, FROM, VALUES, RECORDS, or parenthesized query")));
        };

        loop {
            let (op, prec) = if self.is_kw("UNION") {
                (SetOperator::Union, 1)
            } else if self.is_kw("EXCEPT") {
                (SetOperator::Except, 1)
            } else if self.is_kw("INTERSECT") {
                (SetOperator::Intersect, 2)
            } else {
                break;
            };
            if prec < min_prec {
                break;
            }
            self.advance();
            let all = self.eat_kw("ALL");
            if !all {
                let _ = self.eat_kw("DISTINCT");
            }
            let right = self.parse_query_body(prec + 1)?;
            left = QueryBody::SetOperation {
                op,
                all,
                left: Box::new(left),
                right: Box::new(right),
                span: start.merge(self.prev_span()),
            };
        }
        Ok(left)
    }

    fn parse_from_pipeline(&mut self) -> Result<FromPipeline, ParseError> {
        let start = self.expect_kw("FROM")?;
        let from = self.parse_from_list()?;
        let mut tails = Vec::new();
        loop {
            if self.eat_kw("WHERE") {
                tails.push(FromPipelineTail::Where(self.parse_expr_bp(0)?));
            } else if self.is_kw("SELECT") {
                tails.push(FromPipelineTail::Select(Box::new(self.parse_select_tail()?)));
            } else {
                break;
            }
        }
        Ok(FromPipeline {
            from,
            tails,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_select_tail(&mut self) -> Result<Select, ParseError> {
        let start = self.expect_kw("SELECT")?;
        let distinct = self.eat_kw("DISTINCT");
        if !distinct {
            let _ = self.eat_kw("ALL");
        }
        let projection = self.parse_select_items()?;
        let mut group_by = Vec::new();
        if self.eat_kw("GROUP") {
            self.expect_kw("BY")?;
            loop {
                group_by.push(self.parse_group_by_item()?);
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
        }
        let having = if self.eat_kw("HAVING") {
            Some(self.parse_expr_bp(0)?)
        } else {
            None
        };
        let mut named_windows = Vec::new();
        if self.eat_kw("WINDOW") {
            loop {
                let w_start = self.current().span;
                let name = self.parse_ident()?;
                self.expect_kw("AS")?;
                let spec = self.parse_window_spec()?;
                named_windows.push(NamedWindow {
                    name,
                    spec,
                    span: w_start.merge(self.prev_span()),
                });
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
        }
        Ok(Select {
            distinct,
            projection,
            from: Vec::new(),
            selection: None,
            group_by,
            having,
            named_windows,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_values(&mut self) -> Result<Values, ParseError> {
        let start = self.expect_kw("VALUES")?;
        let mut rows = Vec::new();
        loop {
            let row_start = self.current().span;
            if self.is_kw("ROW") && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
                self.advance();
                self.expect_punct(Punct::LParen)?;
                let mut exprs = Vec::new();
                if !self.is_punct(Punct::RParen) {
                    loop {
                        exprs.push(self.parse_expr_bp(0)?);
                        if !self.eat_punct(Punct::Comma) {
                            break;
                        }
                    }
                }
                let end = self.expect_punct(Punct::RParen)?;
                rows.push(ValuesRow::Tuple { exprs, span: row_start.merge(end) });
            } else if self.eat_punct(Punct::LParen) {
                let mut exprs = Vec::new();
                if !self.is_punct(Punct::RParen) {
                    loop {
                        exprs.push(self.parse_expr_bp(0)?);
                        if !self.eat_punct(Punct::Comma) {
                            break;
                        }
                    }
                }
                let end = self.expect_punct(Punct::RParen)?;
                rows.push(ValuesRow::Tuple { exprs, span: row_start.merge(end) });
            } else {
                rows.push(ValuesRow::Scalar(self.parse_expr_bp(0)?));
            }
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(Values {
            rows,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_group_by_item(&mut self) -> Result<Expr, ParseError> {
        if self.is_punct(Punct::LParen) && self.peek(1).kind == TokenKind::Punct(Punct::RParen) {
            let start = self.advance().span;
            let end = self.advance().span;
            return Ok(Expr { kind: ExprKind::Tuple(Vec::new()), span: start.merge(end) });
        }
        self.parse_expr_bp(0)
    }

    fn parse_select(&mut self) -> Result<Select, ParseError> {
        let start = self.expect_kw("SELECT")?;
        let distinct = self.eat_kw("DISTINCT");
        if !distinct {
            let _ = self.eat_kw("ALL");
        }
        let projection = self.parse_select_items()?;

        let mut from = Vec::new();
        if self.eat_kw("FROM") {
            from = self.parse_from_list()?;
        }

        let selection = if self.eat_kw("WHERE") {
            Some(self.parse_expr_bp(0)?)
        } else {
            None
        };

        let mut group_by = Vec::new();
        if self.eat_kw("GROUP") {
            self.expect_kw("BY")?;
            loop {
                group_by.push(self.parse_group_by_item()?);
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
        }

        let having = if self.eat_kw("HAVING") {
            Some(self.parse_expr_bp(0)?)
        } else {
            None
        };

        let mut named_windows = Vec::new();
        if self.eat_kw("WINDOW") {
            loop {
                let w_start = self.current().span;
                let name = self.parse_ident()?;
                self.expect_kw("AS")?;
                let spec = self.parse_window_spec()?;
                named_windows.push(NamedWindow {
                    name,
                    spec,
                    span: w_start.merge(self.prev_span()),
                });
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
        }

        Ok(Select {
            distinct,
            projection,
            from,
            selection,
            group_by,
            having,
            named_windows,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_select_items(&mut self) -> Result<Vec<SelectItem>, ParseError> {
        let mut items = Vec::new();
        loop {
            items.push(self.parse_select_item()?);
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(items)
    }

    fn parse_select_item(&mut self) -> Result<SelectItem, ParseError> {
        let start = self.current().span;
        if self.eat_punct(Punct::Asterisk) {
            let modifiers = self.parse_wildcard_modifiers()?;
            return Ok(SelectItem::Wildcard {
                qualifier: None,
                modifiers,
                span: start.merge(self.prev_span()),
            });
        }
        // Check qualified wildcard `a.b.*`
        let save = self.pos;
        if let Some(qualifier) = self.try_parse_qualified_wildcard() {
            let modifiers = self.parse_wildcard_modifiers()?;
            return Ok(SelectItem::Wildcard {
                qualifier: Some(qualifier),
                modifiers,
                span: start.merge(self.prev_span()),
            });
        }
        self.pos = save;

        let expr = self.parse_expr_bp(0)?;
        let alias = if self.eat_kw("AS") {
            Some(self.parse_any_ident()?)
        } else if self.can_start_implicit_alias() {
            Some(self.parse_ident()?)
        } else {
            None
        };
        Ok(SelectItem::Expr {
            expr,
            alias,
            span: start.merge(self.prev_span()),
        })
    }

    fn try_parse_qualified_wildcard(&mut self) -> Option<ObjectName> {
        let start = self.current().span;
        let mut parts = Vec::new();
        parts.push(self.parse_ident().ok()?);
        while self.eat_punct(Punct::Dot) {
            if self.eat_punct(Punct::Asterisk) {
                return Some(ObjectName {
                    span: start.merge(self.prev_span()),
                    parts,
                });
            }
            parts.push(self.parse_ident().ok()?);
        }
        None
    }

    fn parse_wildcard_modifiers(&mut self) -> Result<WildcardModifiers, ParseError> {
        let mut modifiers = WildcardModifiers::default();
        loop {
            if self.eat_kw("EXCLUDE") {
                if self.eat_punct(Punct::LParen) {
                    modifiers.exclude.extend(self.parse_ident_list()?);
                    self.expect_punct(Punct::RParen)?;
                } else {
                    modifiers.exclude.push(self.parse_ident()?);
                }
            } else if self.eat_kw("RENAME") {
                if self.eat_punct(Punct::LParen) {
                    loop {
                        let old = self.parse_ident()?;
                        self.expect_kw("AS")?;
                        let new = self.parse_ident()?;
                        modifiers.rename.push((old, new));
                        if !self.eat_punct(Punct::Comma) {
                            break;
                        }
                    }
                    self.expect_punct(Punct::RParen)?;
                } else {
                    let old = self.parse_ident()?;
                    self.expect_kw("AS")?;
                    let new = self.parse_ident()?;
                    modifiers.rename.push((old, new));
                }
            } else {
                break;
            }
        }
        Ok(modifiers)
    }

    fn can_start_implicit_alias(&self) -> bool {
        match &self.current().kind {
            TokenKind::QuotedIdent(_) => true,
            TokenKind::Word { keyword: None, .. } => true,
            TokenKind::Word { keyword: Some(kw), .. } => {
                kw.class == KeywordClass::Unreserved
                    && !matches!(
                        kw.canonical,
                        "EXCLUDE" | "RENAME" | "RETURNING" | "SETTING"
                    )
            }
            _ => false,
        }
    }

    // -----------------------------------------------------------------------
    // FROM, JOIN, temporal clauses
    // -----------------------------------------------------------------------

    fn parse_from_list(&mut self) -> Result<Vec<TableWithJoins>, ParseError> {
        let mut tables = Vec::new();
        loop {
            tables.push(self.parse_table_with_joins()?);
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(tables)
    }

    fn parse_table_with_joins(&mut self) -> Result<TableWithJoins, ParseError> {
        let start = self.current().span;
        let relation = self.parse_table_factor()?;
        let mut joins = Vec::new();
        loop {
            let j_start = self.current().span;
            let natural = self.eat_kw("NATURAL");
            let kind = if self.eat_kw("INNER") {
                self.expect_kw("JOIN")?;
                JoinKind::Inner
            } else if self.eat_kw("LEFT") {
                let _ = self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                JoinKind::Left
            } else if self.eat_kw("RIGHT") {
                let _ = self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                JoinKind::Right
            } else if self.eat_kw("FULL") {
                let _ = self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                JoinKind::Full
            } else if self.eat_kw("CROSS") {
                self.expect_kw("JOIN")?;
                JoinKind::Cross
            } else if self.eat_kw("JOIN") {
                JoinKind::Inner
            } else if natural {
                return Err(self.unexpected(Expected::Keyword("JOIN")));
            } else {
                break;
            };
            let rhs = self.parse_table_factor()?;
            let constraint = if self.eat_kw("ON") {
                JoinConstraint::On(self.parse_expr_bp(0)?)
            } else if self.eat_kw("USING") {
                self.expect_punct(Punct::LParen)?;
                let cols = self.parse_ident_list()?;
                self.expect_punct(Punct::RParen)?;
                JoinConstraint::Using(cols)
            } else if kind == JoinKind::Cross || natural {
                JoinConstraint::None
            } else {
                return Err(self.unexpected(Expected::Keyword("ON or USING")));
            };
            joins.push(Join {
                kind,
                natural,
                relation: rhs,
                constraint,
                span: j_start.merge(self.prev_span()),
            });
        }
        Ok(TableWithJoins {
            relation,
            joins,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_table_factor(&mut self) -> Result<TableFactor, ParseError> {
        let start = self.current().span;
        let lateral = self.eat_kw("LATERAL");
        if self.is_kw("XTQL") {
            let xtql = self.parse_embedded_xtql()?;
            let alias = self.parse_optional_table_alias()?;
            return Ok(TableFactor::Xtql {
                xtql,
                alias,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("UNNEST") {
            self.expect_punct(Punct::LParen)?;
            let expr = self.parse_expr_bp(0)?;
            self.expect_punct(Punct::RParen)?;
            let with_ordinality = self.eat_with_ordinality()?;
            let alias = self.parse_optional_table_alias()?;
            return Ok(TableFactor::Unnest {
                expr: Box::new(expr),
                with_ordinality,
                alias,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_punct(Punct::LParen) {
            if self.starts_query_body() {
                let subquery = self.parse_query()?;
                self.expect_punct(Punct::RParen)?;
                let alias = self.parse_optional_table_alias()?;
                return Ok(TableFactor::Derived {
                    lateral,
                    subquery: Box::new(subquery),
                    alias,
                    span: start.merge(self.prev_span()),
                });
            }
            // Distinguish `(table_with_joins)` vs `(<expr>) [WITH ORDINALITY] [AS alias]`.
            // Per XTDB SQL (`an_aliased_parenthesized_name_resolves_as_an_expression`):
            // `(docs) AS d` is an ExpressionDerived (scalar table), while `(docs AS d)` or
            // `(docs JOIN d2 ON ...)` is a NestedJoin!
            let save = self.pos;
            if let Ok(inner) = self.parse_table_with_joins()
                && self.eat_punct(Punct::RParen)
            {
                let has_alias_after = self.is_kw("AS") || self.can_start_table_alias()
                    || (self.is_kw("WITH") && self.is_kw_at(1, "ORDINALITY"));
                let is_simple_unaliased_table = inner.joins.is_empty()
                    && matches!(&inner.relation, TableFactor::Table { alias: None, temporal, .. } if temporal.is_empty());
                if !(has_alias_after && is_simple_unaliased_table) {
                    let alias = self.parse_optional_table_alias()?;
                    return Ok(TableFactor::NestedJoin {
                        inner: Box::new(inner),
                        alias,
                        span: start.merge(self.prev_span()),
                    });
                }
            }
            self.pos = save;
            let expr = self.parse_expr_bp(0)?;
            self.expect_punct(Punct::RParen)?;
            let with_ordinality = self.eat_with_ordinality()?;
            let alias = self.parse_optional_table_alias()?;
            return Ok(TableFactor::ExpressionDerived {
                expr: Box::new(expr),
                with_ordinality,
                alias,
                span: start.merge(self.prev_span()),
            });
        }

        let name = self.parse_object_name()?;
        if self.eat_punct(Punct::LParen) {
            let mut args = Vec::new();
            if !self.is_punct(Punct::RParen) {
                loop {
                    args.push(self.parse_expr_bp(0)?);
                    if !self.eat_punct(Punct::Comma) {
                        break;
                    }
                }
            }
            self.expect_punct(Punct::RParen)?;
            let with_ordinality = self.eat_with_ordinality()?;
            let alias = self.parse_optional_table_alias()?;
            return Ok(TableFactor::TableFunction {
                name,
                args,
                with_ordinality,
                alias,
                span: start.merge(self.prev_span()),
            });
        }

        let temporal = self.parse_temporal_clauses()?;
        let alias = self.parse_optional_table_alias()?;
        Ok(TableFactor::Table {
            name,
            temporal,
            alias,
            span: start.merge(self.prev_span()),
        })
    }

    fn eat_with_ordinality(&mut self) -> Result<bool, ParseError> {
        if self.is_kw("WITH") && self.is_kw_at(1, "ORDINALITY") {
            self.advance();
            self.advance();
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn parse_temporal_clauses(&mut self) -> Result<Vec<TemporalClause>, ParseError> {
        let mut clauses = Vec::new();
        while self.is_kw("FOR")
            && (self.is_kw_at(1, "VALID_TIME")
                || self.is_kw_at(1, "SYSTEM_TIME")
                || self.is_kw_at(1, "ALL")
                || self.is_kw_at(1, "PORTION"))
        {
            let start = self.expect_kw("FOR")?;
            let leading_all = self.eat_kw("ALL");
            let portion = if self.eat_kw("PORTION") {
                self.expect_kw("OF")?;
                true
            } else {
                false
            };
            let axis = if self.eat_kw("VALID_TIME") {
                TemporalAxis::ValidTime
            } else if self.eat_kw("SYSTEM_TIME") {
                TemporalAxis::SystemTime
            } else {
                return Err(self.unexpected(Expected::Keyword("VALID_TIME or SYSTEM_TIME")));
            };
            if leading_all && portion {
                return Err(self.detail_error(start, "FOR ALL cannot be combined with PORTION OF"));
            }
            if portion && axis == TemporalAxis::SystemTime {
                return Err(self.detail_error(start, "FOR PORTION OF only applies to VALID_TIME"));
            }
            let clamp = self.eat_kw("ONLY");
            if clamp && (leading_all || portion || axis == TemporalAxis::SystemTime) {
                return Err(self.detail_error(start, "ONLY only applies to FOR VALID_TIME FROM ... TO ..."));
            }
            let spec = if leading_all {
                TemporalSpec::All
            } else if self.eat_kw("ALL") {
                TemporalSpec::All
            } else if self.eat_kw("AS") {
                self.expect_kw("OF")?;
                TemporalSpec::AsOf(self.parse_expr_bp(0)?)
            } else if self.eat_kw("FROM") {
                let from = self.parse_expr_bp(0)?;
                let to = if self.eat_kw("TO") {
                    Some(self.parse_expr_bp(0)?)
                } else {
                    None
                };
                TemporalSpec::FromTo { from, to }
            } else if self.eat_kw("BETWEEN") {
                let s = self.parse_expr_bp(21)?;
                self.expect_kw("AND")?;
                let e = self.parse_expr_bp(21)?;
                TemporalSpec::Between { start: s, end: e }
            } else {
                return Err(self.unexpected(Expected::Rule("temporal specification (AS OF, FROM..TO, BETWEEN..AND, ALL)")));
            };
            if clamp && !matches!(spec, TemporalSpec::FromTo { to: Some(_), .. }) {
                return Err(self.detail_error(start, "FOR VALID_TIME ONLY requires FROM ... TO ..."));
            }
            if portion && !matches!(spec, TemporalSpec::FromTo { .. }) {
                return Err(self.detail_error(start, "FOR PORTION OF VALID_TIME requires FROM ... [TO ...]"));
            }
            if clauses.iter().any(|prev: &TemporalClause| prev.axis == axis) {
                return Err(self.detail_error(start, "Duplicate temporal dimension"));
            }
            clauses.push(TemporalClause {
                axis,
                spec,
                clamp,
                portion,
                span: start.merge(self.prev_span()),
            });
        }
        Ok(clauses)
    }

    fn parse_optional_table_alias(&mut self) -> Result<Option<TableAlias>, ParseError> {
        let start = self.current().span;
        let has_as = self.eat_kw("AS");
        if !has_as && !self.can_start_table_alias() {
            return Ok(None);
        }
        let name = self.parse_ident()?;
        let columns = if self.eat_punct(Punct::LParen) {
            let cols = self.parse_ident_list()?;
            self.expect_punct(Punct::RParen)?;
            cols
        } else {
            Vec::new()
        };
        Ok(Some(TableAlias {
            name,
            columns,
            span: start.merge(self.prev_span()),
        }))
    }

    fn can_start_table_alias(&self) -> bool {
        match &self.current().kind {
            TokenKind::QuotedIdent(_) => true,
            TokenKind::Word { keyword: None, .. } => true,
            TokenKind::Word { keyword: Some(kw), .. } => {
                kw.class == KeywordClass::Unreserved
                    && !matches!(
                        kw.canonical,
                        "RETURNING" | "SETTING" | "SET" | "VALUES" | "RECORDS"
                    )
            }
            _ => false,
        }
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

    fn parse_update(&mut self) -> Result<Update, ParseError> {
        let start = self.expect_kw("UPDATE")?;
        let table = self.parse_object_name()?;
        let temporal = self.parse_temporal_clauses()?;
        let alias = if self.eat_kw("AS") {
            Some(self.parse_ident()?)
        } else if !self.is_kw("SET") && self.can_start_table_alias() {
            Some(self.parse_ident()?)
        } else {
            None
        };
        self.expect_kw("SET")?;
        let mut assignments = Vec::new();
        loop {
            let a_start = self.current().span;
            let column = self.parse_ident()?;
            self.expect_punct(Punct::Equal)?;
            let value = self.parse_expr_bp(0)?;
            assignments.push(Assignment {
                column,
                value,
                span: a_start.merge(self.prev_span()),
            });
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        let from = if self.eat_kw("FROM") {
            self.parse_from_list()?
        } else {
            Vec::new()
        };
        let selection = if self.eat_kw("WHERE") {
            Some(self.parse_expr_bp(0)?)
        } else {
            None
        };
        let returning = self.parse_optional_returning()?;
        Ok(Update {
            table,
            temporal,
            alias,
            assignments,
            from,
            selection,
            returning,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_delete(&mut self) -> Result<Delete, ParseError> {
        let start = self.expect_kw("DELETE")?;
        self.expect_kw("FROM")?;
        let table = self.parse_object_name()?;
        let temporal = self.parse_temporal_clauses()?;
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
        let temporal = self.parse_temporal_clauses()?;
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
        let temporal = self.parse_temporal_clauses()?;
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
        let or_alter = if self.eat_kw("OR") {
            self.expect_kw("ALTER")?;
            true
        } else {
            false
        };
        if self.eat_kw("TABLE") {
            let if_not_exists = self.eat_if_not_exists()?;
            let name = self.parse_object_name()?;
            let mut columns = Vec::new();
            if self.eat_punct(Punct::LParen) {
                if self.is_punct(Punct::RParen) {
                    return Err(self.detail_error(self.current().span, "CREATE TABLE column list cannot be empty"));
                }
                loop {
                    let col_start = self.current().span;
                    let col_name = self.parse_ident()?;
                    let data_type = if !self.is_punct(Punct::Comma)
                        && !self.is_punct(Punct::RParen)
                        && !self.is_kw("PRIMARY")
                        && !self.is_kw("NOT")
                        && !self.is_kw("NULL")
                    {
                        Some(self.parse_data_type()?)
                    } else {
                        None
                    };
                    let mut primary_key = false;
                    let mut nullable = None;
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
                    columns.push(ColumnDef {
                        name: col_name,
                        data_type,
                        primary_key,
                        nullable,
                        span: col_start.merge(self.prev_span()),
                    });
                    if !self.eat_punct(Punct::Comma) {
                        break;
                    }
                }
                self.expect_punct(Punct::RParen)?;
            }
            let placement = if self.eat_kw("PLACE") {
                self.expect_kw("BY")?;
                let column = if self.eat_punct(Punct::LParen) {
                    let col = self.parse_ident()?;
                    self.expect_punct(Punct::RParen)?;
                    col
                } else {
                    self.parse_ident()?
                };
                if self.eat_kw("IN") {
                    self.expect_kw("GROUP")?;
                    let group = self.parse_ident()?;
                    Some(PlacementSpec::Group { name: group, column })
                } else if self.eat_kw("GROUP") {
                    let group = self.parse_ident()?;
                    Some(PlacementSpec::Group { name: group, column })
                } else {
                    Some(PlacementSpec::PlaceBy { column })
                }
            } else {
                None
            };
            return Ok(Statement::CreateTable(Box::new(CreateTable {
                or_alter,
                if_not_exists,
                name,
                columns,
                placement,
                span: start.merge(self.prev_span()),
            })));
        }
        if or_alter {
            return Err(self.unexpected(Expected::Keyword("TABLE")));
        }

        // Generic `CREATE [<kind>] INDEX [IF NOT EXISTS] name ON table (cols) [PARTITION BY (...)] [WITH (k = lit, ...)]` (Pass I D3)
        let kind = if !self.is_kw("INDEX") {
            Some(self.parse_any_ident()?)
        } else {
            None
        };
        self.expect_kw("INDEX")?;
        let if_not_exists = self.eat_if_not_exists()?;
        let name = self.parse_ident()?;
        self.expect_kw("ON")?;
        let table = self.parse_object_name()?;
        self.expect_punct(Punct::LParen)?;
        let mut columns = Vec::new();
        loop {
            columns.push(self.parse_expr_bp(0)?);
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        self.expect_punct(Punct::RParen)?;
        let mut partition_by = Vec::new();
        if self.eat_kw("PARTITION") {
            self.expect_kw("BY")?;
            self.expect_punct(Punct::LParen)?;
            partition_by = self.parse_ident_list()?;
            self.expect_punct(Punct::RParen)?;
        }
        let options = if self.eat_kw("WITH") {
            self.parse_literal_options()?
        } else {
            Vec::new()
        };
        Ok(Statement::CreateIndex(Box::new(CreateIndex {
            kind,
            if_not_exists,
            name,
            table,
            columns,
            partition_by,
            options,
            span: start.merge(self.prev_span()),
        })))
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
        let password = self.parse_string_value()?;
        Ok(AlterUser {
            user,
            password,
            span: start.merge(self.prev_span()),
        })
    }

    // -----------------------------------------------------------------------
    // Pratt expression parser
    // -----------------------------------------------------------------------

    fn parse_expr_bp(&mut self, min_bp: u8) -> Result<Expr, ParseError> {
        self.enter()?;
        let result = self.parse_expr_bp_inner(min_bp);
        self.leave();
        result
    }

    fn parse_expr_bp_inner(&mut self, min_bp: u8) -> Result<Expr, ParseError> {
        let mut lhs = self.parse_prefix_expr()?;

        loop {
            // Postfix operators: ::type, [index], .field, AT TIME ZONE, IS ..., NOT ... / IN / BETWEEN / LIKE
            if self.eat_punct(Punct::PgCast) {
                let data_type = self.parse_data_type()?;
                let span = lhs.span.merge(self.prev_span());
                lhs = Expr {
                    kind: ExprKind::Cast { expr: Box::new(lhs), data_type },
                    span,
                };
                continue;
            }
            if self.eat_punct(Punct::LBracket) {
                let index = self.parse_expr_bp(0)?;
                let end = self.expect_punct(Punct::RBracket)?;
                let span = lhs.span.merge(end);
                lhs = Expr {
                    kind: ExprKind::Subscript { expr: Box::new(lhs), index: Box::new(index) },
                    span,
                };
                continue;
            }
            if self.eat_punct(Punct::Dot) {
                let field = self.parse_any_ident()?;
                let span = lhs.span.merge(field.span);
                lhs = match lhs.kind {
                    ExprKind::Ident(first) => Expr {
                        kind: ExprKind::CompoundIdent(vec![first, field]),
                        span,
                    },
                    ExprKind::CompoundIdent(mut parts) => {
                        parts.push(field);
                        Expr { kind: ExprKind::CompoundIdent(parts), span }
                    }
                    _ => Expr {
                        kind: ExprKind::FieldAccess { expr: Box::new(lhs), field },
                        span,
                    },
                };
                continue;
            }

            // AT TIME ZONE (precedence 110)
            if min_bp <= 110 && self.is_kw("AT") && self.is_kw_at(1, "TIME") && self.is_kw_at(2, "ZONE") {
                self.advance();
                self.advance();
                self.advance();
                let zone = self.parse_expr_bp(111)?;
                let span = lhs.span.merge(zone.span);
                lhs = Expr {
                    kind: ExprKind::AtTimeZone { expr: Box::new(lhs), zone: Box::new(zone) },
                    span,
                };
                continue;
            }

            // IS [NOT] NULL / TRUE / FALSE / UNKNOWN / DISTINCT FROM (precedence 40)
            if min_bp <= 40 && self.eat_kw("IS") {
                let negated = self.eat_kw("NOT");
                if self.eat_kw("DISTINCT") {
                    self.expect_kw("FROM")?;
                    let right = self.parse_expr_bp(41)?;
                    let span = lhs.span.merge(right.span);
                    lhs = Expr {
                        kind: ExprKind::IsDistinctFrom {
                            left: Box::new(lhs),
                            right: Box::new(right),
                            negated,
                        },
                        span,
                    };
                    continue;
                }
                let test = if self.eat_kw("NULL") {
                    if negated { IsTest::NotNull } else { IsTest::Null }
                } else if self.eat_kw("TRUE") {
                    if negated { IsTest::NotTrue } else { IsTest::True }
                } else if self.eat_kw("FALSE") {
                    if negated { IsTest::NotFalse } else { IsTest::False }
                } else if self.eat_kw("UNKNOWN") {
                    if negated { IsTest::NotUnknown } else { IsTest::Unknown }
                } else {
                    return Err(self.unexpected(Expected::Rule("NULL, TRUE, FALSE, UNKNOWN, or DISTINCT FROM")));
                };
                let span = lhs.span.merge(self.prev_span());
                lhs = Expr {
                    kind: ExprKind::IsTest { expr: Box::new(lhs), test },
                    span,
                };
                continue;
            }

            // [NOT] IN / BETWEEN / LIKE / ILIKE / LIKE_REGEX (precedence 45)
            if min_bp <= 45 {
                let save = self.pos;
                let negated = self.eat_kw("NOT");
                if self.eat_kw("IN") {
                    self.expect_punct(Punct::LParen)?;
                    if self.is_kw("SELECT") || self.is_kw("VALUES") || self.is_kw("WITH")
                        || self.is_kw("SETTING") || self.is_kw("XTQL")
                    {
                        let subquery = self.parse_query()?;
                        let end = self.expect_punct(Punct::RParen)?;
                        lhs = Expr {
                            span: lhs.span.merge(end),
                            kind: ExprKind::InSubquery {
                                expr: Box::new(lhs),
                                subquery: Box::new(subquery),
                                negated,
                            },
                        };
                    } else {
                        let mut list = Vec::new();
                        if !self.is_punct(Punct::RParen) {
                            loop {
                                list.push(self.parse_expr_bp(0)?);
                                if !self.eat_punct(Punct::Comma) {
                                    break;
                                }
                            }
                        }
                        let end = self.expect_punct(Punct::RParen)?;
                        lhs = Expr {
                            span: lhs.span.merge(end),
                            kind: ExprKind::InList {
                                expr: Box::new(lhs),
                                list,
                                negated,
                            },
                        };
                    }
                    continue;
                }
                if self.eat_kw("BETWEEN") {
                    let symmetric = self.eat_kw("SYMMETRIC");
                    if !symmetric {
                        let _ = self.eat_kw("ASYMMETRIC");
                    }
                    let low = self.parse_expr_bp(46)?;
                    self.expect_kw("AND")?;
                    let high = self.parse_expr_bp(46)?;
                    lhs = Expr {
                        span: lhs.span.merge(high.span),
                        kind: ExprKind::Between {
                            expr: Box::new(lhs),
                            low: Box::new(low),
                            high: Box::new(high),
                            negated,
                            symmetric,
                        },
                    };
                    continue;
                }
                if self.eat_kw("LIKE") || self.eat_kw("ILIKE") {
                    let case_insensitive = self.tokens[self.pos - 1]
                        .kind
                        .describe()
                        .eq_ignore_ascii_case("ILIKE");
                    let pattern = self.parse_expr_bp(46)?;
                    let escape = if self.eat_kw("ESCAPE") {
                        Some(Box::new(self.parse_expr_bp(46)?))
                    } else {
                        None
                    };
                    let span = lhs.span.merge(self.prev_span());
                    lhs = Expr {
                        kind: ExprKind::Like {
                            expr: Box::new(lhs),
                            pattern: Box::new(pattern),
                            escape,
                            case_insensitive,
                            negated,
                        },
                        span,
                    };
                    continue;
                }
                if self.eat_kw("LIKE_REGEX") {
                    let pattern = self.parse_expr_bp(46)?;
                    let flag = if self.eat_kw("FLAG") {
                        Some(Box::new(self.parse_expr_bp(46)?))
                    } else {
                        None
                    };
                    let span = lhs.span.merge(self.prev_span());
                    lhs = Expr {
                        kind: ExprKind::LikeRegex {
                            expr: Box::new(lhs),
                            pattern: Box::new(pattern),
                            flag,
                            negated,
                        },
                        span,
                    };
                    continue;
                }
                self.pos = save;
            }

            // Period predicates: OVERLAPS, CONTAINS, EQUALS, PRECEDES, SUCCEEDS, LAGS, LEADS (precedence 45)
            if min_bp <= 45 {
                if let Some(kind) = self.try_parse_period_predicate_op() {
                    let right = self.parse_expr_bp(46)?;
                    let span = lhs.span.merge(right.span);
                    lhs = Expr {
                        kind: ExprKind::PeriodPredicate {
                            left: Box::new(lhs),
                            kind,
                            right: Box::new(right),
                        },
                        span,
                    };
                    continue;
                }
            }

            // Binary infix operators (and quantified comparisons `= ANY/SOME/ALL (...)`)
            let Some((op, l_bp, r_bp)) = self.peek_infix_op() else {
                break;
            };
            if l_bp < min_bp {
                break;
            }
            self.advance();
            if matches!(op, BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq)
                && (self.is_kw("ANY") || self.is_kw("SOME") || self.is_kw("ALL"))
            {
                let all = self.eat_kw("ALL");
                if !all {
                    self.advance();
                }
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
                lhs = Expr {
                    kind: ExprKind::Quantified {
                        left: Box::new(lhs),
                        op,
                        all,
                        right: Box::new(right),
                    },
                    span,
                };
                continue;
            }
            let rhs = self.parse_expr_bp(r_bp)?;
            let span = lhs.span.merge(rhs.span);
            lhs = Expr {
                kind: ExprKind::Binary {
                    op,
                    left: Box::new(lhs),
                    right: Box::new(rhs),
                },
                span,
            };
        }

        Ok(lhs)
    }

    fn peek_infix_op(&self) -> Option<(BinaryOp, u8, u8)> {
        if self.is_kw("OR") {
            return Some((BinaryOp::Or, 10, 11));
        }
        if self.is_kw("AND") {
            return Some((BinaryOp::And, 20, 21));
        }
        match self.current().kind {
            TokenKind::Punct(Punct::Equal) => Some((BinaryOp::Eq, 40, 41)),
            TokenKind::Punct(Punct::NotEqual | Punct::LtGt) => Some((BinaryOp::NotEq, 40, 41)),
            TokenKind::Punct(Punct::Lt) => Some((BinaryOp::Lt, 40, 41)),
            TokenKind::Punct(Punct::Le) => Some((BinaryOp::LtEq, 40, 41)),
            TokenKind::Punct(Punct::Gt) => Some((BinaryOp::Gt, 40, 41)),
            TokenKind::Punct(Punct::Ge) => Some((BinaryOp::GtEq, 40, 41)),
            TokenKind::Punct(Punct::Tilde) => Some((BinaryOp::RegexMatch, 45, 46)),
            TokenKind::Punct(Punct::PgRegexI) => Some((BinaryOp::RegexIMatch, 45, 46)),
            TokenKind::Punct(Punct::PgNotRegex) => Some((BinaryOp::RegexNotMatch, 45, 46)),
            TokenKind::Punct(Punct::PgNotRegexI) => Some((BinaryOp::RegexNotIMatch, 45, 46)),
            TokenKind::Punct(Punct::Concat) => Some((BinaryOp::Concat, 60, 61)),
            TokenKind::Punct(Punct::BitwiseOr) => Some((BinaryOp::BitOr, 52, 53)),
            TokenKind::Punct(Punct::BitwiseXor) => Some((BinaryOp::BitXor, 54, 55)),
            TokenKind::Punct(Punct::Ampersand) => Some((BinaryOp::BitAnd, 56, 57)),
            TokenKind::Punct(Punct::ShiftLeft) => Some((BinaryOp::ShiftLeft, 58, 59)),
            TokenKind::Punct(Punct::ShiftRight) => Some((BinaryOp::ShiftRight, 58, 59)),
            TokenKind::Punct(Punct::Plus) => Some((BinaryOp::Add, 70, 71)),
            TokenKind::Punct(Punct::Minus) => Some((BinaryOp::Sub, 70, 71)),
            TokenKind::Punct(Punct::Asterisk) => Some((BinaryOp::Mul, 80, 81)),
            TokenKind::Punct(Punct::Solidus) => Some((BinaryOp::Div, 80, 81)),
            TokenKind::Punct(Punct::Percent) => Some((BinaryOp::Mod, 80, 81)),
            TokenKind::Punct(Punct::JsonArrow) => Some((BinaryOp::JsonArrow, 95, 96)),
            TokenKind::Punct(Punct::JsonArrowText) => Some((BinaryOp::JsonArrowText, 95, 96)),
            TokenKind::Punct(Punct::JsonPath) => Some((BinaryOp::JsonPath, 95, 96)),
            TokenKind::Punct(Punct::JsonPathText) => Some((BinaryOp::JsonPathText, 95, 96)),
            _ => None,
        }
    }

    fn try_parse_period_predicate_op(&mut self) -> Option<PeriodPredicateKind> {
        let save = self.pos;
        if self.eat_kw("STRICTLY") {
            let kind = if self.eat_kw("CONTAINS") {
                PeriodPredicateKind::StrictlyContains
            } else if self.eat_kw("OVERLAPS") {
                PeriodPredicateKind::StrictlyOverlaps
            } else if self.eat_kw("PRECEDES") {
                PeriodPredicateKind::StrictlyPrecedes
            } else if self.eat_kw("SUCCEEDS") {
                PeriodPredicateKind::StrictlySucceeds
            } else if self.eat_kw("LAGS") {
                PeriodPredicateKind::StrictlyLags
            } else if self.eat_kw("LEADS") {
                PeriodPredicateKind::StrictlyLeads
            } else {
                self.pos = save;
                return None;
            };
            return Some(kind);
        }
        if self.eat_kw("IMMEDIATELY") {
            let kind = if self.eat_kw("PRECEDES") {
                PeriodPredicateKind::ImmediatelyPrecedes
            } else if self.eat_kw("SUCCEEDS") {
                PeriodPredicateKind::ImmediatelySucceeds
            } else if self.eat_kw("LAGS") {
                PeriodPredicateKind::ImmediatelyLags
            } else if self.eat_kw("LEADS") {
                PeriodPredicateKind::ImmediatelyLeads
            } else {
                self.pos = save;
                return None;
            };
            return Some(kind);
        }
        if self.eat_kw("OVERLAPS") {
            return Some(PeriodPredicateKind::Overlaps);
        }
        if self.eat_kw("CONTAINS") {
            return Some(PeriodPredicateKind::Contains);
        }
        if self.eat_kw("EQUALS") {
            return Some(PeriodPredicateKind::Equals);
        }
        if self.eat_kw("PRECEDES") {
            return Some(PeriodPredicateKind::Precedes);
        }
        if self.eat_kw("SUCCEEDS") {
            return Some(PeriodPredicateKind::Succeeds);
        }
        if self.eat_kw("LAGS") {
            return Some(PeriodPredicateKind::Lags);
        }
        if self.eat_kw("LEADS") {
            return Some(PeriodPredicateKind::Leads);
        }
        None
    }

    fn parse_prefix_expr(&mut self) -> Result<Expr, ParseError> {
        let start = self.current().span;

        // Unary operators
        if self.eat_kw("NOT") {
            if self.eat_kw("EXISTS") {
                self.expect_punct(Punct::LParen)?;
                let subquery = self.parse_query()?;
                let end = self.expect_punct(Punct::RParen)?;
                return Ok(Expr {
                    kind: ExprKind::Exists { subquery: Box::new(subquery), negated: true },
                    span: start.merge(end),
                });
            }
            let expr = self.parse_expr_bp(30)?;
            return Ok(Expr {
                span: start.merge(expr.span),
                kind: ExprKind::Unary { op: UnaryOp::Not, expr: Box::new(expr) },
            });
        }
        if self.eat_punct(Punct::Minus) {
            let expr = self.parse_expr_bp(90)?;
            return Ok(Expr {
                span: start.merge(expr.span),
                kind: ExprKind::Unary { op: UnaryOp::Minus, expr: Box::new(expr) },
            });
        }
        if self.eat_punct(Punct::Plus) {
            let expr = self.parse_expr_bp(90)?;
            return Ok(Expr {
                span: start.merge(expr.span),
                kind: ExprKind::Unary { op: UnaryOp::Plus, expr: Box::new(expr) },
            });
        }
        if self.eat_punct(Punct::Tilde) {
            let expr = self.parse_expr_bp(90)?;
            return Ok(Expr {
                span: start.merge(expr.span),
                kind: ExprKind::Unary { op: UnaryOp::BitNot, expr: Box::new(expr) },
            });
        }

        // EXISTS (query)
        if self.eat_kw("EXISTS") {
            self.expect_punct(Punct::LParen)?;
            let subquery = self.parse_query()?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Exists { subquery: Box::new(subquery), negated: false },
                span: start.merge(end),
            });
        }

        // NEST_ONE / NEST_MANY (query)
        if self.eat_kw("NEST_ONE") {
            self.expect_punct(Punct::LParen)?;
            let subquery = self.parse_query()?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::NestOne(Box::new(subquery)),
                span: start.merge(end),
            });
        }
        if self.eat_kw("NEST_MANY") {
            self.expect_punct(Punct::LParen)?;
            let subquery = self.parse_query()?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::NestMany(Box::new(subquery)),
                span: start.merge(end),
            });
        }

        // CASE ... END
        if self.eat_kw("CASE") {
            let operand = if !self.is_kw("WHEN") {
                Some(Box::new(self.parse_expr_bp(0)?))
            } else {
                None
            };
            let mut branches = Vec::new();
            while self.eat_kw("WHEN") {
                let cond = self.parse_expr_bp(0)?;
                self.expect_kw("THEN")?;
                let then = self.parse_expr_bp(0)?;
                branches.push((cond, then));
            }
            let otherwise = if self.eat_kw("ELSE") {
                Some(Box::new(self.parse_expr_bp(0)?))
            } else {
                None
            };
            let end = self.expect_kw("END")?;
            return Ok(Expr {
                kind: ExprKind::Case { operand, branches, otherwise },
                span: start.merge(end),
            });
        }

        // CAST (expr AS type)
        if self.eat_kw("CAST") {
            self.expect_punct(Punct::LParen)?;
            let expr = self.parse_expr_bp(0)?;
            self.expect_kw("AS")?;
            let data_type = self.parse_data_type()?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Cast { expr: Box::new(expr), data_type },
                span: start.merge(end),
            });
        }

        // EXTRACT (field FROM expr)
        if self.eat_kw("EXTRACT") {
            self.expect_punct(Punct::LParen)?;
            let field = self.parse_datetime_field()?;
            self.expect_kw("FROM")?;
            let expr = self.parse_expr_bp(0)?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Extract { field, expr: Box::new(expr) },
                span: start.merge(end),
            });
        }

        // POSITION (needle IN haystack [USING CHARACTERS|OCTETS]) — charged through ParseBudget (M2)
        if self.is_kw("POSITION") && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
            self.advance();
            self.budget.charge_work(8)?;
            self.expect_punct(Punct::LParen)?;
            let (needle, haystack, units) = self.parse_position_args()?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Position {
                    needle: Box::new(needle),
                    haystack: Box::new(haystack),
                    units,
                },
                span: start.merge(end),
            });
        }

        // SUBSTRING (expr [FROM x] [FOR y] [USING unit]) or SUBSTRING(a, b[, c]) or bare operands
        if self.is_kw("SUBSTRING") && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
            self.advance();
            self.expect_punct(Punct::LParen)?;
            let expr = self.parse_expr_bp(0)?;
            let (from, length, units) = if self.eat_kw("FROM") {
                let f = Some(Box::new(self.parse_expr_bp(0)?));
                let l = if self.eat_kw("FOR") {
                    Some(Box::new(self.parse_expr_bp(0)?))
                } else if !self.is_punct(Punct::RParen) && !self.is_kw("USING") && !self.is_punct(Punct::Comma) {
                    Some(Box::new(self.parse_expr_bp(0)?))
                } else {
                    None
                };
                let units = self.parse_optional_using_units()?;
                (f, l, units)
            } else if self.eat_kw("FOR") {
                let l = Some(Box::new(self.parse_expr_bp(0)?));
                let units = self.parse_optional_using_units()?;
                (None, l, units)
            } else if self.eat_punct(Punct::Comma) {
                let f = Some(Box::new(self.parse_expr_bp(0)?));
                let l = if self.eat_punct(Punct::Comma) {
                    Some(Box::new(self.parse_expr_bp(0)?))
                } else {
                    None
                };
                (f, l, None)
            } else if !self.is_punct(Punct::RParen) && !self.is_kw("USING") {
                let f = Some(Box::new(self.parse_expr_bp(0)?));
                let l = if self.eat_kw("FOR") {
                    Some(Box::new(self.parse_expr_bp(0)?))
                } else if !self.is_punct(Punct::RParen) && !self.is_kw("USING") && !self.is_punct(Punct::Comma) {
                    Some(Box::new(self.parse_expr_bp(0)?))
                } else {
                    None
                };
                let units = self.parse_optional_using_units()?;
                (f, l, units)
            } else {
                (None, None, None)
            };
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Substring { expr: Box::new(expr), from, length, units },
                span: start.merge(end),
            });
        }

        // OVERLAY (expr PLACING repl FROM start [FOR len] [USING unit])
        if self.is_kw("OVERLAY") && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
            self.advance();
            self.expect_punct(Punct::LParen)?;
            let expr = self.parse_expr_bp(0)?;
            self.expect_kw("PLACING")?;
            let placing = self.parse_expr_bp(0)?;
            self.expect_kw("FROM")?;
            let from = self.parse_expr_bp(0)?;
            let length = if self.eat_kw("FOR") {
                Some(Box::new(self.parse_expr_bp(0)?))
            } else {
                None
            };
            let units = self.parse_optional_using_units()?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Overlay {
                    expr: Box::new(expr),
                    placing: Box::new(placing),
                    from: Box::new(from),
                    length,
                    units,
                },
                span: start.merge(end),
            });
        }

        // TRIM ([LEADING|TRAILING|BOTH] [chars] FROM expr) or TRIM(expr)
        if self.is_kw("TRIM") && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
            self.advance();
            self.expect_punct(Punct::LParen)?;
            let side = if self.eat_kw("LEADING") {
                TrimSide::Leading
            } else if self.eat_kw("TRAILING") {
                TrimSide::Trailing
            } else if self.eat_kw("BOTH") {
                TrimSide::Both
            } else {
                TrimSide::Both
            };
            let (chars, expr) = if self.eat_kw("FROM") {
                (None, self.parse_expr_bp(0)?)
            } else {
                let first = self.parse_expr_bp(0)?;
                if self.eat_kw("FROM") {
                    (Some(Box::new(first)), self.parse_expr_bp(0)?)
                } else {
                    (None, first)
                }
            };
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Trim { side, chars, expr: Box::new(expr) },
                span: start.merge(end),
            });
        }

        // PERIOD (from, to)
        if self.is_kw("PERIOD") && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
            self.advance();
            self.expect_punct(Punct::LParen)?;
            let from = self.parse_expr_bp(0)?;
            self.expect_punct(Punct::Comma)?;
            let to = self.parse_expr_bp(0)?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Period { from: Box::new(from), to: Box::new(to) },
                span: start.merge(end),
            });
        }

        // ARRAY[...] or ARRAY (SELECT ...) or [...]
        if self.eat_kw("ARRAY") {
            if self.eat_punct(Punct::LParen) {
                let subquery = self.parse_query()?;
                let end = self.expect_punct(Punct::RParen)?;
                return Ok(Expr {
                    kind: ExprKind::ArraySubquery(Box::new(subquery)),
                    span: start.merge(end),
                });
            }
            self.expect_punct(Punct::LBracket)?;
            let items = self.parse_expr_list_until(Punct::RBracket)?;
            return Ok(Expr {
                kind: ExprKind::Array(items),
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_punct(Punct::LBracket) {
            let items = self.parse_expr_list_until(Punct::RBracket)?;
            return Ok(Expr {
                kind: ExprKind::Array(items),
                span: start.merge(self.prev_span()),
            });
        }

        // Record literal `{a: 1, b: 2}`, `OBJECT(a: 1, b: 2)`, or `RECORD(a: 1, b: 2)`
        if (self.is_kw("OBJECT") || self.is_kw("RECORD")) && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
            self.advance();
            self.expect_punct(Punct::LParen)?;
            let mut fields = Vec::new();
            if !self.is_punct(Punct::RParen) {
                loop {
                    let key = self.parse_any_ident()?;
                    self.expect_punct(Punct::Colon)?;
                    let val = self.parse_expr_bp(0)?;
                    fields.push((key, val));
                    if !self.eat_punct(Punct::Comma) {
                        break;
                    }
                }
            }
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Record(fields),
                span: start.merge(end),
            });
        }
        if self.eat_punct(Punct::LBrace) {
            let mut fields = Vec::new();
            if !self.is_punct(Punct::RBrace) {
                loop {
                    let key = self.parse_any_ident()?;
                    self.expect_punct(Punct::Colon)?;
                    let val = self.parse_expr_bp(0)?;
                    fields.push((key, val));
                    if !self.eat_punct(Punct::Comma) {
                        break;
                    }
                }
            }
            let end = self.expect_punct(Punct::RBrace)?;
            return Ok(Expr {
                kind: ExprKind::Record(fields),
                span: start.merge(end),
            });
        }

        // Contiguous XTDB binary literal `X('hex')` (no space between X, '(', string, ')')
        if let TokenKind::Word { raw, .. } = &self.current().kind
            && raw.eq_ignore_ascii_case("x")
            && self.peek(1).kind == TokenKind::Punct(Punct::LParen)
            && self.current().span.end == self.peek(1).span.start
            && matches!(&self.peek(2).kind, TokenKind::SingleQuotedString(s) if s.bytes().all(|b| b.is_ascii_hexdigit()))
            && self.peek(1).span.end == self.peek(2).span.start
            && self.peek(3).kind == TokenKind::Punct(Punct::RParen)
            && self.peek(2).span.end == self.peek(3).span.start
        {
            let prefix = raw.clone();
            let TokenKind::SingleQuotedString(hex) = self.peek(2).kind.clone() else { unreachable!() };
            let end = self.peek(3).span;
            self.advance();
            self.advance();
            self.advance();
            self.advance();
            return Ok(Expr {
                kind: ExprKind::BinaryString { prefix, hex },
                span: start.merge(end),
            });
        }

        // Parenthesized expression, tuple, or scalar subquery
        if self.eat_punct(Punct::LParen) {
            if self.starts_query_body() {
                let subquery = self.parse_query()?;
                let end = self.expect_punct(Punct::RParen)?;
                return Ok(Expr {
                    kind: ExprKind::Subquery(Box::new(subquery)),
                    span: start.merge(end),
                });
            }
            let first = self.parse_expr_bp(0)?;
            if self.eat_punct(Punct::Comma) {
                let mut items = vec![first];
                loop {
                    items.push(self.parse_expr_bp(0)?);
                    if !self.eat_punct(Punct::Comma) {
                        break;
                    }
                }
                let end = self.expect_punct(Punct::RParen)?;
                return Ok(Expr {
                    kind: ExprKind::Tuple(items),
                    span: start.merge(end),
                });
            }
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Nested(Box::new(first)),
                span: start.merge(end),
            });
        }

        // Parameters ($1, ?)
        if let TokenKind::PositionalParam(idx) = self.current().kind {
            self.advance();
            return Ok(Expr {
                kind: ExprKind::Parameter { index: Some(idx) },
                span: start,
            });
        }
        if self.eat_punct(Punct::Question) {
            return Ok(Expr {
                kind: ExprKind::Parameter { index: None },
                span: start,
            });
        }

        // Niladic SQL value functions (M1: closed AST enum, mapped by binder)
        if let Some(niladic) = self.try_parse_niladic() {
            return Ok(Expr {
                kind: ExprKind::Niladic(niladic),
                span: start.merge(self.prev_span()),
            });
        }

        // Literals (NULL, TRUE, FALSE, numbers, strings, typed strings, INTERVAL)
        if let Some(lit) = self.try_parse_literal()? {
            return Ok(Expr {
                kind: ExprKind::Literal(lit),
                span: start.merge(self.prev_span()),
            });
        }

        // Identifier or function call (including qualified `pg_catalog.foo(...)`)
        let ident = self.parse_ident_or_func_name()?;
        if self.is_punct(Punct::LParen) || (self.is_punct(Punct::Dot) && self.looks_like_qualified_call()) {
            let mut parts = vec![ident];
            while self.eat_punct(Punct::Dot) {
                parts.push(self.parse_any_ident()?);
            }
            let name = ObjectName {
                span: start.merge(self.prev_span()),
                parts,
            };
            return self.parse_call(name, start);
        }

        Ok(Expr {
            span: ident.span,
            kind: ExprKind::Ident(ident),
        })
    }

    fn looks_like_qualified_call(&self) -> bool {
        let mut idx = 0;
        while self.peek(idx).kind == TokenKind::Punct(Punct::Dot) {
            idx += 2;
        }
        self.peek(idx).kind == TokenKind::Punct(Punct::LParen)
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
    /// Scans top-level `IN` tokens (outside parens and `CASE..END`) so predicate needles like
    /// `TRUE = TRUE` and `TRUE IN (TRUE)` work in linear time.
    fn parse_position_args(&mut self) -> Result<(Expr, Expr, Option<Ident>), ParseError> {
        let start_pos = self.pos;
        let mut paren_depth = 0usize;
        let mut case_depth = 0usize;
        let mut in_positions = Vec::new();
        let mut scan = start_pos;
        while scan < self.tokens.len() {
            match &self.tokens[scan].kind {
                TokenKind::Punct(Punct::LParen) => paren_depth += 1,
                TokenKind::Punct(Punct::RParen) => {
                    if paren_depth == 0 {
                        break;
                    }
                    paren_depth -= 1;
                }
                TokenKind::Word { keyword: Some(kw), .. } if paren_depth == 0 && kw.canonical == "CASE" => {
                    case_depth += 1;
                }
                TokenKind::Word { keyword: Some(kw), .. } if paren_depth == 0 && kw.canonical == "END" => {
                    case_depth = case_depth.saturating_sub(1);
                }
                TokenKind::Word { keyword: Some(kw), .. }
                    if paren_depth == 0 && case_depth == 0 && kw.canonical == "IN" =>
                {
                    in_positions.push(scan);
                }
                TokenKind::Eof => break,
                _ => {}
            }
            scan += 1;
        }
        if in_positions.is_empty() {
            return Err(self.unexpected(Expected::Keyword("IN")));
        }
        let close_pos = scan;
        // Try candidate top-level `IN` splits from right to left (bounded by ParseBudget work).
        let mut last_err = None;
        for &in_pos in in_positions.iter().rev() {
            self.budget.charge_work(1)?;
            let needle_tokens: Vec<Token> = {
                let mut v = self.tokens[start_pos..in_pos].to_vec();
                let end = v.last().map_or(0, |t| t.span.end);
                v.push(Token { kind: TokenKind::Eof, span: Span::empty(end) });
                v
            };
            let mut sub = Parser::new(needle_tokens, self.budget);
            let needle = match sub.parse_expr_bp(0) {
                Ok(expr) if sub.is_eof() => expr,
                Ok(_) => {
                    last_err = Some(sub.unexpected(Expected::Keyword("IN")));
                    continue;
                }
                Err(ParseError::Budget(b)) => return Err(ParseError::Budget(b)),
                Err(e) => {
                    last_err = Some(e);
                    continue;
                }
            };
            self.pos = in_pos + 1;
            let haystack = match self.parse_expr_bp(0) {
                Ok(h) => h,
                Err(ParseError::Budget(b)) => return Err(ParseError::Budget(b)),
                Err(e) => {
                    last_err = Some(e);
                    continue;
                }
            };
            let units = match self.parse_optional_using_units() {
                Ok(u) => u,
                Err(ParseError::Budget(b)) => return Err(ParseError::Budget(b)),
                Err(e) => {
                    last_err = Some(e);
                    continue;
                }
            };
            if self.pos == close_pos {
                return Ok((needle, haystack, units));
            }
            last_err = Some(self.unexpected(Expected::Token(")")));
        }
        self.pos = start_pos;
        Err(last_err.unwrap_or_else(|| self.unexpected(Expected::Keyword("IN"))))
    }

    fn parse_call(&mut self, name: ObjectName, start: Span) -> Result<Expr, ParseError> {
        self.expect_punct(Punct::LParen)?;
        let distinct = if self.eat_kw("DISTINCT") {
            Some(true)
        } else if self.eat_kw("ALL") {
            Some(false)
        } else {
            None
        };
        let mut args = Vec::new();
        let mut order_by = Vec::new();
        let mut units = None;
        if !self.is_punct(Punct::RParen) {
            loop {
                if self.eat_punct(Punct::Asterisk) {
                    args.push(CallArg::Wildcard);
                } else {
                    args.push(CallArg::Expr(self.parse_expr_bp(0)?));
                }
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
            if self.eat_kw("ORDER") {
                self.expect_kw("BY")?;
                order_by = self.parse_order_by_list()?;
            } else if self.is_kw("USING") {
                units = self.parse_optional_using_units()?;
            }
        }
        self.expect_punct(Punct::RParen)?;

        let mut within_group = Vec::new();
        if self.eat_kw("WITHIN") {
            self.expect_kw("GROUP")?;
            self.expect_punct(Punct::LParen)?;
            self.expect_kw("ORDER")?;
            self.expect_kw("BY")?;
            within_group = self.parse_order_by_list()?;
            self.expect_punct(Punct::RParen)?;
        }

        let filter = if self.eat_kw("FILTER") {
            self.expect_punct(Punct::LParen)?;
            self.expect_kw("WHERE")?;
            let pred = self.parse_expr_bp(0)?;
            self.expect_punct(Punct::RParen)?;
            Some(Box::new(pred))
        } else {
            None
        };

        let null_treatment = if self.eat_kw("IGNORE") {
            self.expect_kw("NULLS")?;
            Some(NullTreatment::Ignore)
        } else if self.eat_kw("RESPECT") {
            self.expect_kw("NULLS")?;
            Some(NullTreatment::Respect)
        } else {
            None
        };

        let over = if self.eat_kw("OVER") {
            if self.is_punct(Punct::LParen) {
                Some(WindowRef::Inline(self.parse_window_spec()?))
            } else {
                Some(WindowRef::Named(self.parse_ident()?))
            }
        } else {
            None
        };

        Ok(Expr {
            kind: ExprKind::Call {
                name,
                distinct,
                args,
                units,
                order_by,
                within_group,
                filter,
                null_treatment,
                over,
            },
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_window_spec(&mut self) -> Result<WindowSpec, ParseError> {
        let start = self.expect_punct(Punct::LParen)?;
        let base_window = if !self.is_punct(Punct::RParen)
            && !self.is_kw("PARTITION")
            && !self.is_kw("ORDER")
            && !self.is_kw("ROWS")
            && !self.is_kw("RANGE")
            && !self.is_kw("GROUPS")
        {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let mut partition_by = Vec::new();
        if self.eat_kw("PARTITION") {
            self.expect_kw("BY")?;
            loop {
                partition_by.push(self.parse_expr_bp(0)?);
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
        }
        let mut order_by = Vec::new();
        if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            order_by = self.parse_order_by_list()?;
        }
        let frame = if self.is_kw("ROWS") || self.is_kw("RANGE") || self.is_kw("GROUPS") {
            Some(self.parse_window_frame()?)
        } else {
            None
        };
        let end = self.expect_punct(Punct::RParen)?;
        Ok(WindowSpec {
            base_window,
            partition_by,
            order_by,
            frame,
            span: start.merge(end),
        })
    }

    fn parse_window_frame(&mut self) -> Result<WindowFrame, ParseError> {
        let start = self.current().span;
        let units = if self.eat_kw("ROWS") {
            FrameUnits::Rows
        } else if self.eat_kw("RANGE") {
            FrameUnits::Range
        } else {
            self.expect_kw("GROUPS")?;
            FrameUnits::Groups
        };
        let (frame_start, frame_end) = if self.eat_kw("BETWEEN") {
            let s = self.parse_frame_bound()?;
            self.expect_kw("AND")?;
            let e = self.parse_frame_bound()?;
            (s, Some(e))
        } else {
            (self.parse_frame_bound()?, None)
        };
        let exclusion = if self.eat_kw("EXCLUDE") {
            if self.eat_kw("CURRENT") {
                self.expect_kw("ROW")?;
                Some(FrameExclusion::CurrentRow)
            } else if self.eat_kw("GROUP") {
                Some(FrameExclusion::Group)
            } else if self.eat_kw("TIES") {
                Some(FrameExclusion::Ties)
            } else if self.eat_kw("NO") {
                self.expect_kw("OTHERS")?;
                Some(FrameExclusion::NoOthers)
            } else {
                return Err(self.unexpected(Expected::Rule("frame exclusion")));
            }
        } else {
            None
        };
        Ok(WindowFrame {
            units,
            start: frame_start,
            end: frame_end,
            exclusion,
            span: start.merge(self.prev_span()),
        })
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
        if self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
            return None;
        }
        let kind = match &self.current().kind {
            TokenKind::Word { keyword: Some(kw), .. } => match kw.canonical {
                "CURRENT_CATALOG" => NiladicFunction::CurrentCatalog,
                "CURRENT_DATABASE" => NiladicFunction::CurrentDatabase,
                "CURRENT_DATE" => NiladicFunction::CurrentDate,
                "CURRENT_SCHEMA" => NiladicFunction::CurrentSchema,
                "CURRENT_TIME" => NiladicFunction::CurrentTime,
                "CURRENT_TIMESTAMP" => NiladicFunction::CurrentTimestamp,
                "CURRENT_USER" => NiladicFunction::CurrentUser,
                "LOCAL_DATE" => NiladicFunction::LocalDate,
                "LOCAL_TIME" => NiladicFunction::LocalTime,
                "LOCAL_TIMESTAMP" => NiladicFunction::LocalTimestamp,
                "USER" => NiladicFunction::User,
                _ => return None,
            },
            TokenKind::Word { raw, .. } if raw.eq_ignore_ascii_case("SESSION_USER") => {
                NiladicFunction::SessionUser
            }
            _ => return None,
        };
        self.advance();
        Some(kind)
    }

    fn try_parse_literal(&mut self) -> Result<Option<Literal>, ParseError> {
        if self.eat_kw("NULL") {
            return Ok(Some(Literal::Null));
        }
        if self.eat_kw("TRUE") {
            return Ok(Some(Literal::Bool(true)));
        }
        if self.eat_kw("FALSE") {
            return Ok(Some(Literal::Bool(false)));
        }
        match &self.current().kind {
            TokenKind::Number(n) => {
                let n = n.clone();
                self.advance();
                return Ok(Some(Literal::Number(n)));
            }
            TokenKind::SingleQuotedString(s)
            | TokenKind::EscapedString(s)
            | TokenKind::DollarQuotedString { value: s, .. } => {
                let s = s.clone();
                self.advance();
                return Ok(Some(Literal::String(s)));
            }
            _ => {}
        }

        // INTERVAL [+-] '...' [field [(prec)] [TO field [(prec)]]]
        if self.is_kw("INTERVAL") && (
            matches!(
                self.peek(1).kind,
                TokenKind::SingleQuotedString(_)
                    | TokenKind::EscapedString(_)
                    | TokenKind::DollarQuotedString { .. }
            ) || (matches!(self.peek(1).kind, TokenKind::Punct(Punct::Plus | Punct::Minus))
                && matches!(
                    self.peek(2).kind,
                    TokenKind::SingleQuotedString(_)
                        | TokenKind::EscapedString(_)
                        | TokenKind::DollarQuotedString { .. }
                ))
        ) {
            self.advance();
            let negative = if self.eat_punct(Punct::Minus) {
                true
            } else {
                let _ = self.eat_punct(Punct::Plus);
                false
            };
            let value_span = self.current().span;
            let value = self.parse_string_value()?;
            let leading = self.try_parse_datetime_field();
            let leading_precision = if leading.is_some() {
                self.parse_optional_type_len()?
            } else {
                None
            };
            let (trailing, fractional_precision) = if leading.is_some() && self.eat_kw("TO") {
                let t = self.parse_datetime_field()?;
                let p = self.parse_optional_type_len()?;
                (Some(t), p)
            } else {
                (None, None)
            };
            return Ok(Some(Literal::Interval {
                value,
                value_span,
                negative,
                leading,
                leading_precision,
                trailing,
                fractional_precision,
            }));
        }

        // Typed string literals: DATE '...', TIME '...', TIMESTAMP [WITH|WITHOUT TIME ZONE] '...', DURATION '...', UUID '...', URI '...', KEYWORD '...'
        let save = self.pos;
        if self.is_typed_literal_head() {
            let data_type = self.parse_data_type()?;
            if matches!(
                self.current().kind,
                TokenKind::SingleQuotedString(_)
                    | TokenKind::EscapedString(_)
                    | TokenKind::DollarQuotedString { .. }
            ) {
                let value_span = self.current().span;
                let value = self.parse_string_value()?;
                return Ok(Some(Literal::TypedString { data_type, value, value_span }));
            }
            self.pos = save;
        }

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
        let mut ty = if self.eat_kw("BOOL") || self.eat_kw("BOOLEAN") {
            DataType::Bool
        } else if self.eat_kw("SMALLINT") || self.eat_kw("INT2") {
            DataType::SmallInt
        } else if self.eat_kw("INT") || self.eat_kw("INTEGER") || self.eat_kw("INT4") {
            DataType::Int
        } else if self.eat_kw("BIGINT") || self.eat_kw("INT8") {
            DataType::BigInt
        } else if self.eat_kw("REAL") || self.eat_kw("FLOAT4") {
            DataType::Real
        } else if self.eat_kw("FLOAT") {
            DataType::Float(self.parse_optional_type_len()?)
        } else if self.eat_kw("DOUBLE") {
            let _ = self.eat_kw("PRECISION");
            DataType::Double
        } else if self.eat_kw("FLOAT8") {
            DataType::Double
        } else if self.eat_kw("DECIMAL") || self.eat_kw("DEC") || self.eat_kw("NUMERIC") {
            let (precision, scale) = if self.eat_punct(Punct::LParen) {
                let p = self.parse_u64_literal()?;
                let s = if self.eat_punct(Punct::Comma) {
                    Some(self.parse_i64_literal()?)
                } else {
                    None
                };
                self.expect_punct(Punct::RParen)?;
                (Some(p), s)
            } else {
                (None, None)
            };
            DataType::Decimal { precision, scale }
        } else if self.eat_kw("TEXT") {
            DataType::Text
        } else if self.eat_kw("VARCHAR") {
            DataType::Varchar
        } else if self.eat_kw("CHAR") {
            if self.is_word_ci("VARYING") {
                self.advance();
                DataType::Varchar
            } else {
                DataType::Char
            }
        } else if self.eat_kw("BPCHAR") {
            DataType::BpChar
        } else if self.eat_kw("NAME") {
            DataType::Name
        } else if self.eat_kw("BYTEA") || self.eat_kw("VARBINARY") {
            DataType::Bytea
        } else if self.eat_kw("DATE") {
            DataType::Date
        } else if self.eat_kw("TIMESTAMPTZ") {
            DataType::Timestamp { precision: None, with_time_zone: true, is_timestamptz: true }
        } else if self.eat_kw("TIMESTAMP") {
            let precision = self.parse_optional_type_len()?;
            let with_time_zone = self.eat_with_or_without_time_zone()?;
            DataType::Timestamp { precision, with_time_zone, is_timestamptz: false }
        } else if self.eat_kw("TIME") {
            let precision = self.parse_optional_type_len()?;
            let with_time_zone = self.eat_with_or_without_time_zone()?;
            DataType::Time { precision, with_time_zone }
        } else if self.eat_kw("INTERVAL") {
            let leading = self.try_parse_datetime_field();
            let trailing = if leading.is_some() && self.eat_kw("TO") {
                Some(self.parse_datetime_field()?)
            } else {
                None
            };
            let precision = self.parse_optional_type_len()?;
            DataType::Interval { leading, trailing, precision }
        } else if self.eat_kw("DURATION") {
            DataType::Duration(self.parse_optional_type_len()?)
        } else if self.eat_kw("UUID") {
            DataType::Uuid
        } else if self.eat_kw("URI") {
            DataType::Uri
        } else if self.eat_kw("KEYWORD") {
            DataType::Keyword
        } else if self.eat_kw("OID") {
            DataType::Oid
        } else if self.eat_kw("REGCLASS") {
            DataType::RegClass
        } else if self.eat_kw("REGPROC") {
            DataType::RegProc
        } else if self.eat_kw("TSTZRANGE") {
            DataType::TstzRange
        } else {
            DataType::Custom(self.parse_object_name()?)
        };

        loop {
            if self.is_punct(Punct::LBracket) && self.peek(1).kind == TokenKind::Punct(Punct::RBracket) {
                self.advance();
                self.advance();
                ty = DataType::Array(Box::new(ty));
            } else if self.eat_kw("ARRAY") {
                ty = DataType::Array(Box::new(ty));
            } else {
                break;
            }
        }
        Ok(ty)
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
        if self.eat_kw("WITH") {
            self.expect_kw("TIME")?;
            self.expect_kw("ZONE")?;
            Ok(true)
        } else if self.eat_kw("WITHOUT") {
            self.expect_kw("TIME")?;
            self.expect_kw("ZONE")?;
            Ok(false)
        } else {
            Ok(false)
        }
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
        let field = match &self.current().kind {
            TokenKind::Word { keyword: Some(kw), .. } => match kw.canonical {
                "MILLENNIUM" => DateTimeField::Millennium,
                "CENTURY" => DateTimeField::Century,
                "DECADE" => DateTimeField::Decade,
                "YEAR" => DateTimeField::Year,
                "QUARTER" => DateTimeField::Quarter,
                "MONTH" => DateTimeField::Month,
                "WEEK" => DateTimeField::Week,
                "DAY" => DateTimeField::Day,
                "HOUR" => DateTimeField::Hour,
                "MINUTE" => DateTimeField::Minute,
                "SECOND" => DateTimeField::Second,
                "MILLISECOND" => DateTimeField::Millisecond,
                "MICROSECOND" => DateTimeField::Microsecond,
                "NANOSECOND" => DateTimeField::Nanosecond,
                "DOW" => DateTimeField::Dow,
                "ISODOW" => DateTimeField::Isodow,
                "DOY" => DateTimeField::Doy,
                "EPOCH" => DateTimeField::Epoch,
                "TIMEZONE" => DateTimeField::Timezone,
                "TIMEZONE_HOUR" => DateTimeField::TimezoneHour,
                "TIMEZONE_MINUTE" => DateTimeField::TimezoneMinute,
                _ => return None,
            },
            _ => return None,
        };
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
                if keyword.is_some_and(|kw| kw.class == KeywordClass::Reserved)
                    && self.peek(1).kind != TokenKind::Punct(Punct::LParen)
                {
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
        let mut out = vec![self.parse_ident()?];
        while self.eat_punct(Punct::Comma) {
            out.push(self.parse_ident()?);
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
                   WITH cte AS MATERIALIZED (SELECT * EXCLUDE (_id) RENAME (a AS b) FROM docs FOR VALID_TIME ALL) \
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
