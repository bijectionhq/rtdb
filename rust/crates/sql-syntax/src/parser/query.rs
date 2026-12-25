//! The SQL query grammar for CTEs, selects, joins, and temporal table references.

use super::*;

impl Parser<'_> {
    pub(super) fn parse_with(&mut self) -> Result<With, ParseError> {
        let start = self.expect_kw("WITH")?;
        let recursive = self.eat_kw("RECURSIVE");
        let mut ctes = Vec::new();
        loop {
            let c_start = self.current().span;
            let materialized = self.eat_kw("MATERIALIZED").then_some(true);
            let alias = self.parse_ident()?;
            let columns = if self.eat_punct(Punct::LParen) {
                let cols = self.parse_ident_list()?;
                self.expect_punct(Punct::RParen)?;
                cols
            } else {
                Vec::new()
            };
            self.expect_kw("AS")?;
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
            // The definitions lie in a list here and nest in the plan, each around those after it.
            self.budget.grow_tree()?;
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

    pub(super) fn starts_query_body(&self) -> bool {
        self.is_kw("SELECT")
            || self.is_kw("FROM")
            || self.is_kw("VALUES")
            || self.is_kw("RECORDS")
            || self.is_kw("WITH")
            || self.is_kw("SETTING")
            || self.is_kw("XTQL")
    }

    pub(super) fn parse_query_body(&mut self, min_prec: u8) -> Result<QueryBody, ParseError> {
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
            self.budget.grow_tree()?;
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
            // The right side stands beside the chain, so it is a tree of its own and adds no level to it.
            let right = self.nested(|parser| parser.parse_query_body(prec + 1))?;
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
            self.budget.grow_tree()?;
            if self.eat_kw("WHERE") {
                tails.push(FromPipelineTail::Where(self.parse_expr_bp(0)?));
            } else if self.is_kw("SELECT") || self.is_kw("GROUP") || self.is_kw("HAVING") {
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
        let start = self.current().span;
        let group_by = self.parse_optional_group_by()?;
        let having = self.parse_optional_having()?;
        self.expect_kw("SELECT")?;
        let distinct = self.eat_kw("DISTINCT");
        if distinct && self.is_kw("ON") {
            return Err(self.detail_error(self.current().span, "DISTINCT ON is unsupported"));
        }
        if !distinct {
            let _ = self.eat_kw("ALL");
        }
        let projection = self.parse_select_projection(true)?;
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
            } else if self.is_punct(Punct::LParen) && self.peek(1).kind == TokenKind::Punct(Punct::RParen) {
                self.advance();
                let end = self.advance().span;
                rows.push(ValuesRow::Tuple { exprs: Vec::new(), span: row_start.merge(end) });
            } else {
                let expr = self.parse_expr_bp(0)?;
                match expr.kind {
                    ExprKind::Tuple(exprs) => rows.push(ValuesRow::Tuple { exprs, span: expr.span }),
                    _ => rows.push(ValuesRow::Scalar(expr)),
                }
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

    fn parse_optional_group_by(&mut self) -> Result<Vec<Expr>, ParseError> {
        if !self.eat_kw("GROUP") {
            return Ok(Vec::new());
        }
        self.expect_kw("BY")?;
        if !self.eat_kw("ALL") {
            self.eat_kw("DISTINCT");
        }
        let mut items = Vec::new();
        loop {
            items.push(self.parse_group_by_item()?);
            if !self.eat_punct(Punct::Comma) {
                return Ok(items);
            }
        }
    }

    fn parse_optional_having(&mut self) -> Result<Option<Expr>, ParseError> {
        if self.eat_kw("HAVING") {
            return self.parse_expr_bp(0).map(Some);
        }
        Ok(None)
    }

    fn parse_group_by_item(&mut self) -> Result<Expr, ParseError> {
        if (self.is_word_ci("ROLLUP") || self.is_word_ci("CUBE"))
            && self.peek(1).kind == TokenKind::Punct(Punct::LParen)
        {
            return Err(self.detail_error(self.current().span, "ROLLUP and CUBE grouping are unsupported"));
        }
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
        if distinct && self.is_kw("ON") {
            return Err(self.detail_error(self.current().span, "DISTINCT ON is unsupported"));
        }
        if !distinct {
            let _ = self.eat_kw("ALL");
        }
        let projection = self.parse_select_projection(false)?;

        let mut from = Vec::new();
        if self.eat_kw("FROM") {
            from = self.parse_from_list()?;
        }

        let selection = if self.eat_kw("WHERE") {
            Some(self.parse_expr_bp(0)?)
        } else {
            None
        };

        let group_by = self.parse_optional_group_by()?;
        let having = self.parse_optional_having()?;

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

    fn at_projection_end(&self) -> bool {
        self.is_eof() || self.is_punct(Punct::RParen) || self.is_punct(Punct::Semi)
            || ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "OFFSET", "LIMIT", "FETCH",
                "UNION", "EXCEPT", "INTERSECT", "SELECT"].iter().any(|keyword| self.is_kw(keyword))
    }

    fn parse_select_projection(&mut self, from_pipeline: bool) -> Result<Vec<SelectItem>, ParseError> {
        let mut projection = Vec::new();
        let mut first = true;
        loop {
            if from_pipeline && self.is_kw("SELECT") {
                let start = self.reader.place();
                match self.parse_select_item() {
                    Ok(item) if self.at_projection_end() || self.is_punct(Punct::Comma) => {
                        projection.push(item);
                    }
                    _ => {
                        self.reader.go_to(start);
                        break;
                    }
                }
            } else if self.at_projection_end() {
                break;
            } else if !self.is_punct(Punct::Comma) {
                let item = self.parse_select_item()?;
                if !first && matches!(&item, SelectItem::Wildcard { qualifier: None, .. })
                    && self.is_punct(Punct::Comma)
                {
                    return Err(self.unexpected(Expected::Token("end of projection")));
                }
                projection.push(item);
            }
            if !self.eat_punct(Punct::Comma) {
                break;
            }
            first = false;
        }
        Ok(projection)
    }

    pub(super) fn parse_select_items(&mut self) -> Result<Vec<SelectItem>, ParseError> {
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
            let modifiers = self.parse_wildcard_modifiers(false)?;
            return Ok(SelectItem::Wildcard {
                qualifier: None,
                modifiers,
                span: start.merge(self.prev_span()),
            });
        }
        // Check qualified wildcard `a.b.*`
        let save = self.reader.place();
        if let Some(qualifier) = self.try_parse_qualified_wildcard() {
            let modifiers = self.parse_wildcard_modifiers(true)?;
            return Ok(SelectItem::Wildcard {
                qualifier: Some(qualifier),
                modifiers,
                span: start.merge(self.prev_span()),
            });
        }
        self.reader.go_to(save);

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

    fn parse_wildcard_modifiers(&mut self, qualified: bool) -> Result<WildcardModifiers, ParseError> {
        let mut modifiers = WildcardModifiers::default();
        if self.eat_kw("EXCLUDE") {
            if self.eat_punct(Punct::LParen) {
                modifiers.exclude = self.parse_ident_list()?;
                self.expect_punct(Punct::RParen)?;
            } else {
                modifiers.exclude.push(self.parse_ident()?);
            }
        }
        if self.eat_kw("RENAME") {
            let grouped = self.eat_punct(Punct::LParen);
            loop {
                let old = self.parse_object_name()?;
                if qualified && old.parts.len() != 1 {
                    return Err(self.detail_error(old.span, "A qualified wildcard requires an unqualified RENAME source"));
                }
                self.eat_kw("AS");
                modifiers.rename.push((old, self.parse_ident()?));
                if !grouped || !self.eat_punct(Punct::Comma) {
                    break;
                }
            }
            if grouped {
                self.expect_punct(Punct::RParen)?;
            }
        }
        if self.is_kw("EXCLUDE") || self.is_kw("RENAME") {
            return Err(self.detail_error(self.current().span, "Wildcard modifiers allow one EXCLUDE followed by one RENAME"));
        }
        Ok(modifiers)
    }

    fn can_start_implicit_alias(&self) -> bool {
        match &self.current().kind {
            TokenKind::QuotedIdent(_) => true,
            TokenKind::Word { keyword: None, .. } => true,
            TokenKind::Word { keyword: Some(kw), .. } => {
                kw.class != KeywordClass::Reserved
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

    pub(super) fn parse_from_list(&mut self) -> Result<Vec<TableWithJoins>, ParseError> {
        let mut tables = Vec::new();
        loop {
            tables.push(self.parse_table_with_joins()?);
            // A comma is a join too.
            self.budget.grow_tree()?;
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(tables)
    }

    /// Parentheses reach this production again without passing through a query or an expression.
    fn parse_table_with_joins(&mut self) -> Result<TableWithJoins, ParseError> {
        self.nested(Self::parse_table_with_joins_inner)
    }

    fn parse_table_with_joins_inner(&mut self) -> Result<TableWithJoins, ParseError> {
        let start = self.current().span;
        let relation = self.parse_table_factor()?;
        let mut joins = Vec::new();
        loop {
            // Joins lie in a list here and nest to the left in the plan.
            self.budget.grow_tree()?;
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
        let expression_start = self.reader.place();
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
            if let Ok(inner) = self.parse_table_with_joins()
                && self.eat_punct(Punct::RParen)
            {
                let has_alias_after = self.is_kw("AS") || self.can_start_table_alias()
                    || (self.is_kw("WITH") && self.is_kw_at(1, "ORDINALITY"));
                let is_bare_name = matches!(&inner.relation,
                    TableFactor::Table { alias: None, temporal, .. } if temporal.is_empty());
                let is_bare_scalar = matches!(&inner.relation,
                    TableFactor::TableFunction { alias: None, with_ordinality: false, .. }
                    | TableFactor::ExpressionDerived { alias: None, with_ordinality: false, .. });
                let expression = inner.joins.is_empty() && (is_bare_name || is_bare_scalar)
                    && (has_alias_after || self.continues_scalar_expression());
                if !expression {
                    let alias = self.parse_optional_table_alias()?;
                    return Ok(TableFactor::NestedJoin {
                        inner: Box::new(inner),
                        alias,
                        span: start.merge(self.prev_span()),
                    });
                }
            }
            self.reader.go_to(expression_start);
            let expr = self.parse_expr_bp(0)?;
            return self.expression_table(expr, start);
        }

        // Ordinary names and unwrapped calls retain their own table syntax.
        if !lateral && let Ok(expr) = self.parse_expr_bp(0)
            && !matches!(expr.kind, ExprKind::Ident(_) | ExprKind::CompoundIdent(_) | ExprKind::Call { .. })
        {
            return self.expression_table(expr, start);
        }
        self.reader.go_to(expression_start);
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

    fn continues_scalar_expression(&self) -> bool {
        self.peek_infix_op().is_some()
            || matches!(self.current().kind, TokenKind::Punct(Punct::PgCast | Punct::LBracket | Punct::Dot))
    }

    fn expression_table(&mut self, expr: Expr, start: Span) -> Result<TableFactor, ParseError> {
        let with_ordinality = self.eat_with_ordinality()?;
        let alias = self.parse_optional_table_alias()?;
        Ok(TableFactor::ExpressionDerived {
            expr: Box::new(expr),
            with_ordinality,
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

    pub(super) fn parse_temporal_clauses(&mut self) -> Result<Vec<TemporalClause>, ParseError> {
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
                let s = self.parse_expr_bp(right(Level::And))?;
                self.expect_kw("AND")?;
                let e = self.parse_expr_bp(right(Level::And))?;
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
        if !has_as && self.is_word_ci("GLOBAL")
            && ["JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL"]
                .iter().any(|keyword| self.is_kw_at(1, keyword))
        {
            return Err(self.detail_error(start, "GLOBAL joins are unsupported"));
        }
        if !has_as && !self.can_start_table_alias() {
            return Ok(None);
        }
        let name = self.parse_ident()?;
        let columns = if self.eat_punct(Punct::LParen) {
            let cols = self.parse_identifier_list(|parser| {
                if parser.is_kw("SELECT") {
                    parser.parse_any_ident()
                } else {
                    parser.parse_ident()
                }
            })?;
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

    pub(super) fn can_start_table_alias(&self) -> bool {
        match &self.current().kind {
            TokenKind::QuotedIdent(_) => true,
            TokenKind::Word { keyword: None, .. } => true,
            TokenKind::Word { keyword: Some(kw), .. } => {
                matches!(kw.class, KeywordClass::Unreserved | KeywordClass::TypeName)
                    && !matches!(
                        kw.canonical,
                        "RETURNING" | "SETTING" | "SET" | "VALUES" | "RECORDS"
                    )
            }
            _ => false,
        }
    }
}
