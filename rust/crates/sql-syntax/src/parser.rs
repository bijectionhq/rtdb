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
        if self.eat_kw("BEGIN") {
            return self.parse_begin_rest(start);
        }
        if self.eat_kw("START") {
            self.expect_kw("TRANSACTION")?;
            return self.parse_begin_rest(start);
        }
        if self.eat_kw("COMMIT") {
            let _ = self.eat_kw("TRANSACTION");
            return Ok(ControlStatement::Commit { span: start.merge(self.prev_span()) });
        }
        if self.eat_kw("ROLLBACK") {
            let _ = self.eat_kw("TRANSACTION");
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
            let name = self.parse_control_param_name()?;
            return Ok(ControlStatement::Show {
                name,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("RESET") {
            if self.eat_kw("CLOCK_TIME") {
                return Ok(ControlStatement::SetClockTime {
                    value: ClockTimeSetting::Default,
                    span: start.merge(self.prev_span()),
                });
            }
            if (self.is_kw("TIME") && self.is_kw_at(1, "ZONE")) || self.is_kw("TIMEZONE") {
                if self.eat_kw("TIME") {
                    self.expect_kw("ZONE")?;
                } else {
                    self.advance();
                }
                return Ok(ControlStatement::SetTimeZone {
                    local: false,
                    value: TimeZoneSetting::Default,
                    span: start.merge(self.prev_span()),
                });
            }
            let name = self.parse_control_param_name()?;
            return Ok(ControlStatement::SetGeneric {
                local: false,
                name,
                values: Vec::new(),
                is_default: true,
                span: start.merge(self.prev_span()),
            });
        }
        // SET ...
        self.expect_kw("SET")?;
        let local = self.eat_kw("LOCAL");
        if !local {
            let _ = self.eat_kw("SESSION");
        }
        if self.eat_kw("CLOCK_TIME") {
            if !self.eat_punct(Punct::Equal) {
                let _ = self.eat_kw("TO");
            }
            let value = if self.eat_kw("DEFAULT") {
                ClockTimeSetting::Default
            } else {
                ClockTimeSetting::Expr(self.parse_expr_bp(0)?)
            };
            return Ok(ControlStatement::SetClockTime {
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
                TimeZoneSetting::Expr(self.parse_expr_bp(0)?)
            };
            return Ok(ControlStatement::SetTimeZone {
                local,
                value,
                span: start.merge(self.prev_span()),
            });
        }
        if self.eat_kw("TIMEZONE") {
            let _ = self.eat_punct(Punct::Equal) || self.eat_kw("TO");
            let value = if self.eat_kw("DEFAULT") {
                TimeZoneSetting::Default
            } else if self.eat_kw("LOCAL") {
                TimeZoneSetting::Local
            } else {
                TimeZoneSetting::Expr(self.parse_expr_bp(0)?)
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
            let mut vals = vec![self.parse_expr_bp(0)?];
            while self.eat_punct(Punct::Comma) {
                vals.push(self.parse_expr_bp(0)?);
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

    fn parse_begin_rest(&mut self, start: Span) -> Result<ControlStatement, ParseError> {
        let mut modes = Vec::new();
        let _ = self.eat_kw("TRANSACTION");
        loop {
            if self.eat_kw("READ") {
                if self.eat_kw("ONLY") {
                    modes.push(TransactionMode::ReadOnly);
                } else if self.eat_kw("WRITE") {
                    modes.push(TransactionMode::ReadWrite);
                } else {
                    return Err(self.unexpected(Expected::Keyword("ONLY or WRITE")));
                }
            } else if self.eat_kw("ISOLATION") {
                self.expect_kw("LEVEL")?;
                let level = if self.eat_kw("SERIALIZABLE") {
                    IsolationLevel::Serializable
                } else if self.eat_kw("REPEATABLE") {
                    self.expect_kw("READ")?;
                    IsolationLevel::RepeatableRead
                } else if self.eat_kw("READ") {
                    if self.eat_kw("COMMITTED") {
                        IsolationLevel::ReadCommitted
                    } else if self.eat_kw("UNCOMMITTED") {
                        IsolationLevel::ReadUncommitted
                    } else {
                        return Err(self.unexpected(Expected::Keyword("COMMITTED or UNCOMMITTED")));
                    }
                } else {
                    return Err(self.unexpected(Expected::Rule("isolation level")));
                };
                modes.push(TransactionMode::IsolationLevel(level));
            } else if self.eat_kw("WITH") {
                self.expect_punct(Punct::LParen)?;
                loop {
                    if self.eat_kw("SNAPSHOT_TIME") {
                        self.expect_punct(Punct::Equal)?;
                        modes.push(TransactionMode::SnapshotTime(self.parse_expr_bp(0)?));
                    } else if self.eat_kw("SNAPSHOT_TOKEN") {
                        self.expect_punct(Punct::Equal)?;
                        modes.push(TransactionMode::SnapshotToken(self.parse_expr_bp(0)?));
                    } else if self.eat_kw("CLOCK_TIME") {
                        self.expect_punct(Punct::Equal)?;
                        modes.push(TransactionMode::ClockTime(self.parse_expr_bp(0)?));
                    } else if self.eat_kw("AWAIT_TOKEN") {
                        self.expect_punct(Punct::Equal)?;
                        modes.push(TransactionMode::AwaitToken(self.parse_expr_bp(0)?));
                    } else if self.eat_kw("TIMEZONE") || (self.is_kw("TIME") && self.is_kw_at(1, "ZONE")) {
                        if self.is_kw("TIME") {
                            self.advance();
                            self.advance();
                        }
                        self.expect_punct(Punct::Equal)?;
                        modes.push(TransactionMode::TimeZone(self.parse_expr_bp(0)?));
                    } else {
                        return Err(self.unexpected(Expected::Rule("transaction option")));
                    }
                    if !self.eat_punct(Punct::Comma) {
                        break;
                    }
                }
                self.expect_punct(Punct::RParen)?;
            } else {
                break;
            }
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(ControlStatement::Begin {
            modes,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_control_param_name(&mut self) -> Result<ObjectName, ParseError> {
        let start = self.current().span;
        if self.is_kw("TIME") && self.is_kw_at(1, "ZONE") {
            let a = self.advance().span;
            let b = self.advance().span;
            return Ok(ObjectName {
                parts: vec![Ident { value: "timezone".into(), quoted: false, span: a.merge(b) }],
                span: a.merge(b),
            });
        }
        let mut parts = vec![self.parse_any_ident()?];
        while self.eat_punct(Punct::Dot) {
            parts.push(self.parse_any_ident()?);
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
        let target = if self.eat_punct(Punct::LParen) {
            let query = self.parse_query()?;
            self.expect_punct(Punct::RParen)?;
            CopyTarget::Query(Box::new(query))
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
            let _ = self.parse_any_ident()?;
            CopyDirection::ToStdout
        } else {
            return Err(self.unexpected(Expected::Keyword("FROM or TO")));
        };
        let mut format = None;
        if self.eat_kw("WITH") {
            self.expect_punct(Punct::LParen)?;
            while !self.is_punct(Punct::RParen) {
                let key = self.parse_any_ident()?;
                let val = self.parse_any_ident()?;
                if key.normalized() == "format" {
                    format = Some(val);
                }
                if !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
            self.expect_punct(Punct::RParen)?;
        }
        Ok(CopyStatement {
            target,
            direction,
            format,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_embedded_xtql(&mut self) -> Result<EmbeddedXtql, ParseError> {
        let start = self.expect_kw("XTQL")?;
        let text = self.parse_string_value()?;
        Ok(EmbeddedXtql {
            text,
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
                    let period = if self.eat_kw("VALID_TIME") {
                        TemporalPeriod::ValidTime
                    } else if self.eat_kw("SYSTEM_TIME") {
                        TemporalPeriod::SystemTime
                    } else {
                        return Err(self.unexpected(Expected::Keyword("VALID_TIME or SYSTEM_TIME")));
                    };
                    let spec = if self.eat_kw("ALL") {
                        TemporalSpec::All
                    } else if self.eat_kw("AS") {
                        self.expect_kw("OF")?;
                        TemporalSpec::AsOf(self.parse_expr_bp(0)?)
                    } else {
                        return Err(self.unexpected(Expected::Keyword("ALL or AS OF")));
                    };
                    settings.push(Setting::DefaultTemporal {
                        period,
                        spec,
                        span: s_start.merge(self.prev_span()),
                    });
                } else {
                    let key = self.parse_any_ident()?;
                    let _ = self.eat_punct(Punct::Equal) || self.eat_kw("TO");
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
                let with_ties = if self.eat_kw("WITH") {
                    self.expect_kw("TIES")?;
                    true
                } else {
                    self.expect_kw("ONLY")?;
                    false
                };
                fetch = Some(Fetch {
                    count,
                    with_ties,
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

    fn parse_query_body(&mut self, min_prec: u8) -> Result<QueryBody, ParseError> {
        let start = self.current().span;
        let mut left = if self.is_kw("SELECT") {
            QueryBody::Select(Box::new(self.parse_select()?))
        } else if self.is_kw("VALUES") {
            QueryBody::Values(self.parse_values()?)
        } else if self.is_kw("XTQL") {
            QueryBody::Xtql(self.parse_embedded_xtql()?)
        } else if self.eat_punct(Punct::LParen) {
            let inner = self.parse_query()?;
            self.expect_punct(Punct::RParen)?;
            QueryBody::Parenthesized(Box::new(inner))
        } else {
            return Err(self.unexpected(Expected::Rule("SELECT, VALUES, or parenthesized query")));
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

    fn parse_values(&mut self) -> Result<Values, ParseError> {
        let start = self.expect_kw("VALUES")?;
        let mut rows = Vec::new();
        loop {
            self.expect_punct(Punct::LParen)?;
            let mut row = Vec::new();
            if !self.is_punct(Punct::RParen) {
                loop {
                    row.push(self.parse_expr_bp(0)?);
                    if !self.eat_punct(Punct::Comma) {
                        break;
                    }
                }
            }
            self.expect_punct(Punct::RParen)?;
            rows.push(row);
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(Values {
            rows,
            span: start.merge(self.prev_span()),
        })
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
                group_by.push(self.parse_expr_bp(0)?);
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
            } else {
                JoinConstraint::None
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
            if self.is_kw("SELECT") || self.is_kw("VALUES") || self.is_kw("WITH")
                || self.is_kw("SETTING") || self.is_kw("XTQL")
            {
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
            let inner = self.parse_table_with_joins()?;
            self.expect_punct(Punct::RParen)?;
            let alias = self.parse_optional_table_alias()?;
            return Ok(TableFactor::NestedJoin {
                inner: Box::new(inner),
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
        while self.is_kw("FOR") && (self.is_kw_at(1, "VALID_TIME") || self.is_kw_at(1, "SYSTEM_TIME") || self.is_kw_at(1, "ALL")) {
            let start = self.expect_kw("FOR")?;
            if self.eat_kw("ALL") {
                let axis = if self.eat_kw("VALID_TIME") {
                    TemporalAxis::ValidTime
                } else if self.eat_kw("SYSTEM_TIME") {
                    TemporalAxis::SystemTime
                } else {
                    return Err(self.unexpected(Expected::Keyword("VALID_TIME or SYSTEM_TIME")));
                };
                clauses.push(TemporalClause {
                    axis,
                    spec: TemporalSpec::All,
                    span: start.merge(self.prev_span()),
                });
                continue;
            }
            let axis = if self.eat_kw("VALID_TIME") {
                TemporalAxis::ValidTime
            } else {
                self.expect_kw("SYSTEM_TIME")?;
                TemporalAxis::SystemTime
            };
            let spec = if self.eat_kw("ALL") {
                TemporalSpec::All
            } else if self.eat_kw("AS") {
                self.expect_kw("OF")?;
                TemporalSpec::AsOf(self.parse_expr_bp(0)?)
            } else if self.eat_kw("FROM") {
                let from = self.parse_expr_bp(0)?;
                self.expect_kw("TO")?;
                let to = self.parse_expr_bp(0)?;
                TemporalSpec::FromTo { from, to }
            } else if self.eat_kw("BETWEEN") {
                let s = self.parse_expr_bp(0)?;
                self.expect_kw("AND")?;
                let e = self.parse_expr_bp(0)?;
                TemporalSpec::Between { start: s, end: e }
            } else {
                return Err(self.unexpected(Expected::Rule("temporal specification (AS OF, FROM..TO, BETWEEN..AND, ALL)")));
            };
            clauses.push(TemporalClause {
                axis,
                spec,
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
        let name = if has_as {
            self.parse_any_ident()?
        } else {
            self.parse_ident()?
        };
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

    fn parse_portion_clause(&mut self) -> Result<Option<PortionClause>, ParseError> {
        if !(self.is_kw("FOR") && self.is_kw_at(1, "PORTION")) {
            return Ok(None);
        }
        let start = self.expect_kw("FOR")?;
        self.expect_kw("PORTION")?;
        self.expect_kw("OF")?;
        self.expect_kw("VALID_TIME")?;
        let (from, to) = if self.eat_kw("FROM") {
            let from = self.parse_expr_bp(0)?;
            let to = if self.eat_kw("TO") {
                Some(self.parse_expr_bp(0)?)
            } else {
                None
            };
            (Some(from), to)
        } else if self.eat_kw("TO") {
            (None, Some(self.parse_expr_bp(0)?))
        } else if self.eat_kw("ALL") {
            (None, None)
        } else {
            return Err(self.unexpected(Expected::Keyword("FROM, TO, or ALL")));
        };
        Ok(Some(PortionClause {
            from,
            to,
            span: start.merge(self.prev_span()),
        }))
    }

    fn parse_update(&mut self) -> Result<Update, ParseError> {
        let start = self.expect_kw("UPDATE")?;
        let table = self.parse_object_name()?;
        let portion = self.parse_portion_clause()?;
        let alias = if self.eat_kw("AS") {
            Some(self.parse_any_ident()?)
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
            portion,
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
        let portion = self.parse_portion_clause()?;
        let alias = if self.eat_kw("AS") {
            Some(self.parse_any_ident()?)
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
            portion,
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
        let alias = if self.eat_kw("AS") {
            Some(self.parse_any_ident()?)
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
        let portion = self.parse_portion_clause()?;
        let source = self.parse_insert_source()?;
        let returning = self.parse_optional_returning()?;
        Ok(Patch {
            table,
            portion,
            source,
            returning,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_assert(&mut self) -> Result<Assert, ParseError> {
        let start = self.expect_kw("ASSERT")?;
        if self.is_kw("EXISTS") || (self.is_kw("NOT") && self.is_kw_at(1, "EXISTS")) {
            let negated = self.eat_kw("NOT");
            self.expect_kw("EXISTS")?;
            let query = self.parse_query()?;
            return Ok(Assert {
                kind: AssertKind::Exists { query: Box::new(query), negated },
                span: start.merge(self.prev_span()),
            });
        }
        let condition = self.parse_expr_bp(0)?;
        Ok(Assert {
            kind: AssertKind::Condition(Box::new(condition)),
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
        if self.eat_kw("TABLE") {
            let if_not_exists = self.eat_if_not_exists()?;
            let name = self.parse_object_name()?;
            let mut columns = Vec::new();
            if self.eat_punct(Punct::LParen) {
                if !self.is_punct(Punct::RParen) {
                    loop {
                        let col_start = self.current().span;
                        let col_name = self.parse_any_ident()?;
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
                }
                self.expect_punct(Punct::RParen)?;
            }
            let placement = if self.eat_kw("PLACE") {
                self.expect_kw("BY")?;
                let column = self.parse_ident()?;
                if self.eat_kw("GROUP") {
                    let group = self.parse_ident()?;
                    Some(PlacementSpec::Group { name: group, column })
                } else {
                    Some(PlacementSpec::PlaceBy { column })
                }
            } else {
                None
            };
            return Ok(Statement::CreateTable(Box::new(CreateTable {
                if_not_exists,
                name,
                columns,
                placement,
                span: start.merge(self.prev_span()),
            })));
        }

        // Generic `CREATE [<kind>] INDEX [IF NOT EXISTS] name ON table (cols) [WITH (k = lit, ...)]` (Pass I D3)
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
        self.expect_kw("ON")?;
        let _ = self.eat_kw("TABLE");
        let target = self.parse_object_name()?;
        self.expect_kw("TO")?;
        let grantee = self.parse_any_ident()?;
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
        self.expect_kw("ON")?;
        let _ = self.eat_kw("TABLE");
        let target = self.parse_object_name()?;
        self.expect_kw("FROM")?;
        let grantee = self.parse_any_ident()?;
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

            // Binary infix operators
            let Some((op, l_bp, r_bp)) = self.peek_infix_op() else {
                break;
            };
            if l_bp < min_bp {
                break;
            }
            self.advance();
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

        // POSITION (needle IN haystack) — charged through ParseBudget (M2)
        if self.eat_kw("POSITION") {
            self.budget.charge_work(8)?;
            self.expect_punct(Punct::LParen)?;
            let needle = self.parse_expr_bp(46)?;
            self.expect_kw("IN")?;
            let haystack = self.parse_expr_bp(0)?;
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Position { needle: Box::new(needle), haystack: Box::new(haystack) },
                span: start.merge(end),
            });
        }

        // SUBSTRING (expr [FROM x] [FOR y]) or SUBSTRING(a, b, c)
        if self.is_kw("SUBSTRING") && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
            self.advance();
            self.expect_punct(Punct::LParen)?;
            let expr = self.parse_expr_bp(0)?;
            let (from, length) = if self.eat_kw("FROM") {
                let f = Some(Box::new(self.parse_expr_bp(0)?));
                let l = if self.eat_kw("FOR") {
                    Some(Box::new(self.parse_expr_bp(0)?))
                } else {
                    None
                };
                (f, l)
            } else if self.eat_kw("FOR") {
                (None, Some(Box::new(self.parse_expr_bp(0)?)))
            } else if self.eat_punct(Punct::Comma) {
                let f = Some(Box::new(self.parse_expr_bp(0)?));
                let l = if self.eat_punct(Punct::Comma) {
                    Some(Box::new(self.parse_expr_bp(0)?))
                } else {
                    None
                };
                (f, l)
            } else {
                (None, None)
            };
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Substring { expr: Box::new(expr), from, length },
                span: start.merge(end),
            });
        }

        // OVERLAY (expr PLACING repl FROM start [FOR len])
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
            let end = self.expect_punct(Punct::RParen)?;
            return Ok(Expr {
                kind: ExprKind::Overlay {
                    expr: Box::new(expr),
                    placing: Box::new(placing),
                    from: Box::new(from),
                    length,
                },
                span: start.merge(end),
            });
        }

        // TRIM ([LEADING|TRAILING|BOTH] [chars] FROM expr) or TRIM(expr [, chars])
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
                } else if self.eat_punct(Punct::Comma) {
                    (Some(Box::new(self.parse_expr_bp(0)?)), first)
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

        // ARRAY[...] or [...]
        if self.eat_kw("ARRAY") {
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

        // Record literal `{a: 1, b: 2}` or `OBJECT(a: 1, b: 2)`
        if self.is_kw("OBJECT") && self.peek(1).kind == TokenKind::Punct(Punct::LParen) {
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

        // Parenthesized expression, tuple, or scalar subquery
        if self.eat_punct(Punct::LParen) {
            if self.is_kw("SELECT") || self.is_kw("VALUES") || self.is_kw("WITH")
                || self.is_kw("SETTING") || self.is_kw("XTQL")
            {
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
                kind: first.kind,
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

    fn parse_call(&mut self, name: ObjectName, start: Span) -> Result<Expr, ParseError> {
        self.expect_punct(Punct::LParen)?;
        let distinct = self.eat_kw("DISTINCT");
        if !distinct {
            let _ = self.eat_kw("ALL");
        }
        let mut args = Vec::new();
        let mut order_by = Vec::new();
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
                order_by,
                within_group,
                filter,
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
            TokenKind::HexString(h) => {
                let h = h.clone();
                self.advance();
                return Ok(Some(Literal::HexBytes(h)));
            }
            _ => {}
        }

        // INTERVAL '...' [field [TO field]]
        if self.eat_kw("INTERVAL") {
            let value = self.parse_string_value()?;
            let leading = self.try_parse_datetime_field();
            let trailing = if leading.is_some() && self.eat_kw("TO") {
                Some(self.parse_datetime_field()?)
            } else {
                None
            };
            return Ok(Some(Literal::Interval { value, leading, trailing }));
        }

        // Typed string literals: DATE '...', TIME '...', TIMESTAMP '...', TIMESTAMPTZ '...', DURATION '...', UUID '...', URI '...', KEYWORD '...'
        let save = self.pos;
        if self.is_typed_literal_head() {
            let data_type = self.parse_data_type()?;
            if matches!(
                self.current().kind,
                TokenKind::SingleQuotedString(_)
                    | TokenKind::EscapedString(_)
                    | TokenKind::DollarQuotedString { .. }
            ) {
                let value = self.parse_string_value()?;
                return Ok(Some(Literal::TypedString { data_type, value }));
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
        } else if self.eat_kw("DOUBLE") {
            let _ = self.eat_kw("PRECISION");
            DataType::Double
        } else if self.eat_kw("FLOAT") || self.eat_kw("FLOAT8") {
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
            DataType::Varchar(self.parse_optional_type_len()?)
        } else if self.eat_kw("CHAR") || self.eat_kw("CHARACTER") || self.eat_kw("BPCHAR") {
            if self.is_word_ci("VARYING") {
                self.advance();
                DataType::Varchar(self.parse_optional_type_len()?)
            } else {
                DataType::Char(self.parse_optional_type_len()?)
            }
        } else if self.eat_kw("BYTEA") || self.eat_kw("VARBINARY") {
            DataType::Bytea
        } else if self.eat_kw("DATE") {
            DataType::Date
        } else if self.eat_kw("TIMESTAMPTZ") {
            let precision = self.parse_optional_type_len()?;
            DataType::Timestamp { precision, with_time_zone: true }
        } else if self.eat_kw("TIMESTAMP") {
            let precision = self.parse_optional_type_len()?;
            let with_time_zone = self.eat_with_or_without_time_zone()?;
            DataType::Timestamp { precision, with_time_zone }
        } else if self.eat_kw("TIME") {
            let precision = self.parse_optional_type_len()?;
            let with_time_zone = self.eat_with_or_without_time_zone()?;
            DataType::Time { precision, with_time_zone }
        } else if self.eat_kw("INTERVAL") {
            DataType::Interval
        } else if self.eat_kw("DURATION") {
            DataType::Duration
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

        while self.is_punct(Punct::LBracket) && self.peek(1).kind == TokenKind::Punct(Punct::RBracket) {
            self.advance();
            self.advance();
            ty = DataType::Array(Box::new(ty));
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
        let mut out = vec![self.parse_any_ident()?];
        while self.eat_punct(Punct::Comma) {
            out.push(self.parse_any_ident()?);
        }
        Ok(out)
    }

    fn parse_object_name(&mut self) -> Result<ObjectName, ParseError> {
        let start = self.current().span;
        let mut parts = vec![self.parse_ident()?];
        while self.eat_punct(Punct::Dot) {
            parts.push(self.parse_any_ident()?);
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
            "CREATE TABLE t1 (a1 INTEGER PRIMARY KEY, b1 INTEGER NOT NULL, x1 VARCHAR(40)) PLACE BY a1",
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
            [Setting::DefaultTemporal { period: TemporalPeriod::ValidTime, spec: TemporalSpec::All, .. }]
        ));

        let q2 = parse_statement(
            "SETTING DEFAULT VALID_TIME AS OF TIMESTAMP '2026-01-01T00:00:00Z' SELECT * FROM docs",
            &mut budget(),
        )
        .unwrap();
        let Statement::Query(q2) = q2.statement else { panic!("expected Query") };
        assert!(matches!(
            q2.settings.as_slice(),
            [Setting::DefaultTemporal { period: TemporalPeriod::ValidTime, spec: TemporalSpec::AsOf(_), .. }]
        ));

        // OBJECT(k: v, ...) constructor (object-array.test)
        let obj = parse_expr("OBJECT(foo: 2, bar: OBJECT(baz: 'biff'))", &mut budget()).unwrap();
        let ExprKind::Record(fields) = obj.kind else { panic!("expected Record") };
        assert_eq!(fields.len(), 2);

        // ASSERT <expr> and ASSERT [NOT] EXISTS <query>
        let a1 = parse_statement("ASSERT CURRENT_TIMESTAMP < TIMESTAMP '2030-01-01T00:00:00Z'", &mut budget()).unwrap();
        assert!(matches!(a1.statement, Statement::Assert(a) if matches!(a.kind, AssertKind::Condition(_))));
        let a2 = parse_statement("ASSERT NOT EXISTS SELECT 1 FROM docs", &mut budget()).unwrap();
        assert!(matches!(a2.statement, Statement::Assert(a) if matches!(a.kind, AssertKind::Exists { negated: true, .. })));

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
