//! The SQL query grammar for CTEs, selects, joins, and temporal table references.

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod query_step;
use query_step as clause;

impl Parser<'_> {
    pub(super) fn parse_with(&mut self) -> Result<With, ParseError> {
        let start = self.expect_kw("WITH")?;
        let recursive = self.eat_kw("RECURSIVE");
        let mut ctes = Vec::new();
        loop {
            ctes.push(self.parse_cte()?);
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

    fn parse_cte(&mut self) -> Result<Cte, ParseError> {
        let start = self.current().span;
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
        Ok(Cte { alias, columns, materialized, query: Box::new(query), span: start.merge(self.prev_span()) })
    }

    pub(super) fn starts_query_body(&self) -> bool {
        step::query_head(
            self.is_kw("SELECT"), self.is_kw("FROM"), self.is_kw("VALUES"), self.is_kw("RECORDS"),
            self.is_kw("WITH"), self.is_kw("SETTING"), self.is_kw("XTQL"),
        )
    }

    pub(super) fn parse_query_body(&mut self, min_prec: u8) -> Result<QueryBody, ParseError> {
        let start = self.current().span;
        let mut left = self.parse_query_operand()?;
        loop {
            self.budget.grow_tree()?;
            let Some(word) = clause::set_word(self.is_kw("UNION"), self.is_kw("EXCEPT"), self.is_kw("INTERSECT")) else { break };
            let prec = clause::set_precedence(word);
            if !clause::set_continues(prec, min_prec) {
                break;
            }
            self.advance();
            let all = self.take_pair(("ALL", true), ("DISTINCT", false)) == Some(true);
            // The right side stands beside the chain, so it is a tree of its own and adds no level to it.
            let right = self.nested(|parser| parser.parse_query_body(prec + 1))?;
            left = QueryBody::SetOperation {
                op: set_operator(word),
                all,
                left: Box::new(left),
                right: Box::new(right),
                span: start.merge(self.prev_span()),
            };
        }
        Ok(left)
    }

    /// One query of a chain of set operators.
    fn parse_query_operand(&mut self) -> Result<QueryBody, ParseError> {
        type Read<P> = fn(&mut P) -> Result<QueryBody, ParseError>;
        let read = step::first_rule::<Option<Read<Self>>>(
            (self.is_kw("SELECT"), Some(|p| p.parse_select().map(|s| QueryBody::Select(Box::new(s))))),
            (self.is_kw("FROM"), Some(|p| p.parse_from_pipeline().map(|s| QueryBody::FromPipeline(Box::new(s))))),
            (self.is_kw("VALUES"), Some(|p| p.parse_values().map(QueryBody::Values))),
            None,
        );
        if let Some(read) = read { return read(self); }
        self.parse_other_operand()
    }

    fn parse_other_operand(&mut self) -> Result<QueryBody, ParseError> {
        if self.eat_kw("RECORDS") {
            return Ok(QueryBody::Records(self.parse_operands()?));
        }
        if self.is_kw("XTQL") {
            return Ok(QueryBody::Xtql(self.parse_embedded_xtql()?));
        }
        if self.eat_punct(Punct::LParen) {
            let inner = self.parse_query()?;
            self.expect_punct(Punct::RParen)?;
            return Ok(QueryBody::Parenthesized(Box::new(inner)));
        }
        Err(self.unexpected(Expected::Rule("SELECT, FROM, VALUES, RECORDS, or parenthesized query")))
    }

    /// Expressions with a comma between them, at least one.
    fn parse_operands(&mut self) -> Result<Vec<Expr>, ParseError> {
        let mut operands = Vec::new();
        loop {
            operands.push(self.parse_expr_bp(0)?);
            if !self.eat_punct(Punct::Comma) {
                return Ok(operands);
            }
        }
    }

    /// The operands of a bracket that is already open, and the end of the bracket.
    fn parse_bracketed_operands(&mut self) -> Result<(Vec<Expr>, Span), ParseError> {
        let operands = if self.is_punct(Punct::RParen) { Vec::new() } else { self.parse_operands()? };
        Ok((operands, self.expect_punct(Punct::RParen)?))
    }

    fn parse_from_pipeline(&mut self) -> Result<FromPipeline, ParseError> {
        let start = self.expect_kw("FROM")?;
        let from = self.parse_from_list()?;
        let mut tails = Vec::new();
        loop {
            self.budget.grow_tree()?;
            if self.eat_kw("WHERE") {
                tails.push(FromPipelineTail::Where(self.parse_expr_bp(0)?));
            } else if step::pipeline_select(self.is_kw("SELECT"), self.is_kw("GROUP"), self.is_kw("HAVING")) {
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
        let distinct = self.parse_distinct()?;
        let projection = self.parse_select_projection(true)?;
        let named_windows = self.parse_named_windows()?;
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

    /// `DISTINCT` or `ALL` behind `SELECT`, and whether it is `DISTINCT`.
    fn parse_distinct(&mut self) -> Result<bool, ParseError> {
        let distinct = self.eat_kw("DISTINCT");
        if clause::distinct_on(distinct, self.is_kw("ON")) {
            return Err(self.detail_error(self.current().span, "DISTINCT ON is unsupported"));
        }
        if !distinct {
            self.eat_kw("ALL");
        }
        Ok(distinct)
    }

    fn parse_named_windows(&mut self) -> Result<Vec<NamedWindow>, ParseError> {
        let mut windows = Vec::new();
        if !self.eat_kw("WINDOW") {
            return Ok(windows);
        }
        loop {
            let start = self.current().span;
            let name = self.parse_ident()?;
            self.expect_kw("AS")?;
            let spec = self.parse_window_spec()?;
            windows.push(NamedWindow { name, spec, span: start.merge(self.prev_span()) });
            if !self.eat_punct(Punct::Comma) {
                return Ok(windows);
            }
        }
    }

    fn parse_values(&mut self) -> Result<Values, ParseError> {
        let start = self.expect_kw("VALUES")?;
        let mut rows = Vec::new();
        loop {
            rows.push(self.parse_values_row()?);
            if !self.eat_punct(Punct::Comma) {
                break;
            }
        }
        Ok(Values {
            rows,
            span: start.merge(self.prev_span()),
        })
    }

    fn parse_values_row(&mut self) -> Result<ValuesRow, ParseError> {
        let start = self.current().span;
        if clause::bracket_follows(self.is_kw("ROW"), self.peek(1).kind == TokenKind::Punct(Punct::LParen)) {
            self.advance();
            self.expect_punct(Punct::LParen)?;
            let (exprs, end) = self.parse_bracketed_operands()?;
            return Ok(ValuesRow::Tuple { exprs, span: start.merge(end) });
        }
        if self.at_empty_tuple() {
            self.advance();
            let end = self.advance().span;
            return Ok(ValuesRow::Tuple { exprs: Vec::new(), span: start.merge(end) });
        }
        let expr = self.parse_expr_bp(0)?;
        Ok(match expr.kind {
            ExprKind::Tuple(exprs) => ValuesRow::Tuple { exprs, span: expr.span },
            _ => ValuesRow::Scalar(expr),
        })
    }

    fn at_empty_tuple(&self) -> bool {
        clause::bracket_follows(self.is_punct(Punct::LParen), self.peek(1).kind == TokenKind::Punct(Punct::RParen))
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
        let bracket = self.peek(1).kind == TokenKind::Punct(Punct::LParen);
        if clause::grouping_refused(self.is_word_ci("ROLLUP"), self.is_word_ci("CUBE"), bracket) {
            return Err(self.detail_error(self.current().span, "ROLLUP and CUBE grouping are unsupported"));
        }
        if self.at_empty_tuple() {
            let start = self.advance().span;
            let end = self.advance().span;
            return Ok(Expr { kind: ExprKind::Tuple(Vec::new()), span: start.merge(end) });
        }
        self.parse_expr_bp(0)
    }

    fn parse_select(&mut self) -> Result<Select, ParseError> {
        let start = self.expect_kw("SELECT")?;
        let distinct = self.parse_distinct()?;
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

        let named_windows = self.parse_named_windows()?;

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
            let Some(item) = self.next_projection(from_pipeline, first)? else { break };
            projection.extend(item);
            if !self.eat_punct(Punct::Comma) {
                break;
            }
            first = false;
        }
        Ok(projection)
    }

    fn next_projection(&mut self, pipeline: bool, first: bool) -> Result<Option<Option<SelectItem>>, ParseError> {
        use step::Projection;
        let action = step::projection(pipeline, self.is_kw("SELECT"), self.at_projection_end(), self.is_punct(Punct::Comma));
        match action {
            Projection::Stop => Ok(None),
            Projection::Pipeline => Ok(self.try_parse_pipeline_item().map(Some)),
            Projection::Skip => Ok(Some(None)),
            Projection::Item => self.parse_projection_item(first).map(|item| Some(Some(item))),
        }
    }

    /// An item that begins with SELECT. It is one only where the projection goes on or ends behind it, else no token is read.
    fn try_parse_pipeline_item(&mut self) -> Option<SelectItem> {
        let start = self.reader.place();
        match self.parse_select_item() {
            Ok(item) if clause::item_ends(self.at_projection_end(), self.is_punct(Punct::Comma)) => Some(item),
            _ => {
                self.reader.go_to(start);
                None
            }
        }
    }

    fn parse_projection_item(&mut self, first: bool) -> Result<SelectItem, ParseError> {
        let item = self.parse_select_item()?;
        let wildcard = matches!(&item, SelectItem::Wildcard { qualifier: None, .. });
        if clause::late_wildcard(first, wildcard, self.is_punct(Punct::Comma)) {
            return Err(self.unexpected(Expected::Lexeme("end of projection")));
        }
        Ok(item)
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
        if let Some(qualifier) = self.wildcard_head() {
            let modifiers = self.parse_wildcard_modifiers(qualifier.is_some())?;
            return Ok(SelectItem::Wildcard { qualifier, modifiers, span: start.merge(self.prev_span()) });
        }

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

    fn wildcard_head(&mut self) -> Option<Option<ObjectName>> {
        if self.eat_punct(Punct::Asterisk) { return Some(None); }
        let save = self.reader.place();
        let name = self.try_parse_qualified_wildcard();
        if name.is_none() { self.reader.go_to(save); }
        name.map(Some)
    }

    fn try_parse_qualified_wildcard(&mut self) -> Option<ObjectName> {
        let start = self.current().span;
        let mut parts = Vec::new();
        loop {
            parts.push(self.parse_ident().ok()?);
            if !self.eat_punct(Punct::Dot) { return None; }
            if self.eat_punct(Punct::Asterisk) {
                return Some(ObjectName { span: start.merge(self.prev_span()), parts });
            }
        }
    }

    fn parse_wildcard_modifiers(&mut self, qualified: bool) -> Result<WildcardModifiers, ParseError> {
        let mut modifiers = WildcardModifiers::default();
        if self.eat_kw("EXCLUDE") {
            modifiers.exclude = self.wildcard_exclusions()?;
        }
        if self.eat_kw("RENAME") {
            modifiers.rename = self.parse_wildcard_renames(qualified)?;
        }
        if step::wildcard_modifier(self.is_kw("EXCLUDE"), self.is_kw("RENAME")) {
            return Err(self.detail_error(self.current().span, "Wildcard modifiers allow one EXCLUDE followed by one RENAME"));
        }
        Ok(modifiers)
    }

    fn wildcard_exclusions(&mut self) -> Result<Vec<Ident>, ParseError> {
        if !self.eat_punct(Punct::LParen) { return Ok(vec![self.parse_ident()?]); }
        let names = self.parse_ident_list()?;
        self.expect_punct(Punct::RParen)?;
        Ok(names)
    }

    fn parse_wildcard_renames(&mut self, qualified: bool) -> Result<Vec<(ObjectName, Ident)>, ParseError> {
        if !self.eat_punct(Punct::LParen) {
            return Ok(vec![self.wildcard_rename(qualified)?]);
        }
        let renames = self.comma_list(false, |p| p.wildcard_rename(qualified))?;
        self.expect_punct(Punct::RParen)?;
        Ok(renames)
    }

    fn wildcard_rename(&mut self, qualified: bool) -> Result<(ObjectName, Ident), ParseError> {
        let old = self.parse_object_name()?;
        if clause::rename_source_refused(qualified, old.parts.len()) {
            return Err(self.detail_error(old.span, "A qualified wildcard requires an unqualified RENAME source"));
        }
        self.eat_kw("AS");
        Ok((old, self.parse_ident()?))
    }

    fn can_start_implicit_alias(&self) -> bool {
        match &self.current().kind {
            TokenKind::QuotedIdent(_) => true,
            TokenKind::Word { keyword: None, .. } => true,
            TokenKind::Word { keyword: Some(kw), .. } => {
                let head = matches!(kw.canonical, "EXCLUDE" | "RENAME" | "RETURNING" | "SETTING");
                clause::alias_word(kw.class != KeywordClass::Reserved, head)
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
            let Some(join) = self.parse_join()? else { break };
            joins.push(join);
        }
        Ok(TableWithJoins {
            relation,
            joins,
            span: start.merge(self.prev_span()),
        })
    }

    /// The next join of a table, or none where no join follows.
    fn parse_join(&mut self) -> Result<Option<Join>, ParseError> {
        let start = self.current().span;
        let natural = self.eat_kw("NATURAL");
        let Some(kind) = self.parse_join_kind()? else {
            return if natural { Err(self.unexpected(Expected::Keyword("JOIN"))) } else { Ok(None) };
        };
        let relation = self.parse_table_factor()?;
        let constraint = self.parse_join_constraint(kind, natural)?;
        Ok(Some(Join { kind, natural, relation, constraint, span: start.merge(self.prev_span()) }))
    }

    /// The words of a join up to its table, or none where no join begins.
    fn parse_join_kind(&mut self) -> Result<Option<JoinKind>, ParseError> {
        if let Some(kind) = self.take_three(("LEFT", JoinKind::Left), ("RIGHT", JoinKind::Right), ("FULL", JoinKind::Full)) {
            self.eat_kw("OUTER");
            self.expect_kw("JOIN")?;
            return Ok(Some(kind));
        }
        if let Some(kind) = self.take_pair(("INNER", JoinKind::Inner), ("CROSS", JoinKind::Cross)) {
            self.expect_kw("JOIN")?;
            return Ok(Some(kind));
        }
        Ok(self.eat_kw("JOIN").then_some(JoinKind::Inner))
    }

    fn parse_join_constraint(&mut self, kind: JoinKind, natural: bool) -> Result<JoinConstraint, ParseError> {
        if self.eat_kw("ON") {
            return Ok(JoinConstraint::On(self.parse_expr_bp(0)?));
        }
        if self.eat_kw("USING") {
            self.expect_punct(Punct::LParen)?;
            let cols = self.parse_ident_list()?;
            self.expect_punct(Punct::RParen)?;
            return Ok(JoinConstraint::Using(cols));
        }
        if clause::join_unconstrained(kind == JoinKind::Cross, natural) {
            return Ok(JoinConstraint::None);
        }
        Err(self.unexpected(Expected::Keyword("ON or USING")))
    }

    fn parse_table_factor(&mut self) -> Result<TableFactor, ParseError> {
        let start = self.current().span;
        let lateral = self.eat_kw("LATERAL");
        if let Some(unnest) = step::keyword_pair((self.is_kw("XTQL"), false), (self.is_kw("UNNEST"), true)) {
            return self.parse_external_table(start, unnest);
        }
        let expression_start = self.reader.place();
        if self.eat_punct(Punct::LParen) {
            return self.parse_bracketed_table(lateral, start, expression_start);
        }
        if let Some(expr) = self.try_scalar_table(lateral) {
            return self.expression_table(expr, start);
        }
        self.reader.go_to(expression_start);
        self.parse_named_table(start)
    }

    fn parse_external_table(&mut self, start: Span, unnest: bool) -> Result<TableFactor, ParseError> {
        if unnest {
            self.advance();
            self.parse_unnest(start)
        } else {
            self.parse_xtql_table(start)
        }
    }
    fn try_scalar_table(&mut self, lateral: bool) -> Option<Expr> {
        if lateral { return None; }
        let Ok(expr) = self.parse_expr_bp(0) else { return None };
        let ordinary = matches!(expr.kind, ExprKind::Ident(_) | ExprKind::CompoundIdent(_) | ExprKind::Call { .. });
        step::scalar_candidate(lateral, ordinary).then_some(expr)
    }

    fn parse_xtql_table(&mut self, start: Span) -> Result<TableFactor, ParseError> {
        let xtql = self.parse_embedded_xtql()?;
        let alias = self.parse_optional_table_alias()?;
        Ok(TableFactor::Xtql { xtql, alias, span: start.merge(self.prev_span()) })
    }

    /// What follows an open bracket that stands at the place `bracket`: a subquery, a join, or an expression.
    fn parse_bracketed_table(&mut self, lateral: bool, start: Span, bracket: usize) -> Result<TableFactor, ParseError> {
        if self.starts_query_body() {
            return self.parse_derived_table(lateral, start);
        }
        if let Some(nested) = self.try_parse_nested_join(start)? {
            return Ok(nested);
        }
        self.reader.go_to(bracket);
        let expr = self.parse_expr_bp(0)?;
        self.expression_table(expr, start)
    }

    /// `UNNEST` behind its keyword.
    fn parse_unnest(&mut self, start: Span) -> Result<TableFactor, ParseError> {
        self.expect_punct(Punct::LParen)?;
        let expr = self.parse_expr_bp(0)?;
        self.expect_punct(Punct::RParen)?;
        let with_ordinality = self.eat_with_ordinality()?;
        let alias = self.parse_optional_table_alias()?;
        Ok(TableFactor::Unnest { expr: Box::new(expr), with_ordinality, alias, span: start.merge(self.prev_span()) })
    }

    /// A subquery whose bracket is already open.
    fn parse_derived_table(&mut self, lateral: bool, start: Span) -> Result<TableFactor, ParseError> {
        let subquery = self.parse_query()?;
        self.expect_punct(Punct::RParen)?;
        let alias = self.parse_optional_table_alias()?;
        Ok(TableFactor::Derived { lateral, subquery: Box::new(subquery), alias, span: start.merge(self.prev_span()) })
    }

    /// Distinguishes `(table_with_joins)` from `(<expr>) [WITH ORDINALITY] [AS alias]`, behind the open bracket. `None` for the
    /// second, and then the caller goes back to the bracket.
    /// Per XTDB SQL (`an_aliased_parenthesized_name_resolves_as_an_expression`):
    /// `(docs) AS d` is an ExpressionDerived (scalar table), while `(docs AS d)` or
    /// `(docs JOIN d2 ON ...)` is a NestedJoin!
    fn try_parse_nested_join(&mut self, start: Span) -> Result<Option<TableFactor>, ParseError> {
        if let Ok(inner) = self.parse_table_with_joins()
            && self.eat_punct(Punct::RParen)
            && !self.reads_as_scalar(&inner)
        {
            let alias = self.parse_optional_table_alias()?;
            return Ok(Some(TableFactor::NestedJoin { inner: Box::new(inner), alias, span: start.merge(self.prev_span()) }));
        }
        Ok(None)
    }

    /// Whether what stood in brackets, up to the current token, is an expression.
    fn reads_as_scalar(&self, inner: &TableWithJoins) -> bool {
        let alias = step::table_suffix(self.is_kw("AS"), self.can_start_table_alias(), self.at_with_ordinality());
        let name = matches!(&inner.relation, TableFactor::Table { alias: None, temporal, .. } if temporal.is_empty());
        let scalar = matches!(&inner.relation,
            TableFactor::TableFunction { alias: None, with_ordinality: false, .. }
            | TableFactor::ExpressionDerived { alias: None, with_ordinality: false, .. });
        clause::scalar_table(inner.joins.len(), name, scalar, alias, self.continues_scalar_expression())
    }

    /// A table by its name, or a call of a table function.
    fn parse_named_table(&mut self, start: Span) -> Result<TableFactor, ParseError> {
        let name = self.parse_object_name()?;
        if self.eat_punct(Punct::LParen) {
            let (args, _) = self.parse_bracketed_operands()?;
            let with_ordinality = self.eat_with_ordinality()?;
            let alias = self.parse_optional_table_alias()?;
            return Ok(TableFactor::TableFunction { name, args, with_ordinality, alias, span: start.merge(self.prev_span()) });
        }
        let temporal = self.parse_temporal_clauses()?;
        let alias = self.parse_optional_table_alias()?;
        Ok(TableFactor::Table { name, temporal, alias, span: start.merge(self.prev_span()) })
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

    fn at_with_ordinality(&self) -> bool {
        self.is_kw("WITH") && self.is_kw_at(1, "ORDINALITY")
    }

    fn eat_with_ordinality(&mut self) -> Result<bool, ParseError> {
        if self.at_with_ordinality() {
            self.advance();
            self.advance();
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(super) fn parse_temporal_clauses(&mut self) -> Result<Vec<TemporalClause>, ParseError> {
        let mut clauses = Vec::new();
        while self.at_temporal_clause() {
            let start = self.current().span;
            let next = self.parse_temporal_clause()?;
            if clauses.iter().any(|prev: &TemporalClause| prev.axis == next.axis) {
                return Err(self.detail_error(start, "Duplicate temporal dimension"));
            }
            clauses.push(next);
        }
        Ok(clauses)
    }

    fn at_temporal_clause(&self) -> bool {
        self.is_kw("FOR")
            && ["VALID_TIME", "SYSTEM_TIME", "ALL", "PORTION"].iter().any(|keyword| self.is_kw_at(1, keyword))
    }

    fn parse_temporal_clause(&mut self) -> Result<TemporalClause, ParseError> {
        let start = self.current().span;
        let (all, portion, axis) = self.parse_temporal_head()?;
        let clamp = self.eat_kw("ONLY");
        if clause::clamp_refused(clamp, all, portion, axis == TemporalAxis::SystemTime) {
            return Err(self.detail_error(start, "ONLY only applies to FOR VALID_TIME FROM ... TO ..."));
        }
        let spec = if all { TemporalSpec::All } else { self.parse_temporal_spec()? };
        self.check_temporal_range(start, &spec, clamp, portion)?;
        Ok(TemporalClause { axis, spec, clamp, portion, span: start.merge(self.prev_span()) })
    }

    fn check_temporal_range(&mut self, start: Span, spec: &TemporalSpec, clamp: bool, portion: bool) -> Result<(), ParseError> {
        let (range, closed) = match spec {
            TemporalSpec::FromTo { to, .. } => (true, to.is_some()),
            TemporalSpec::All | TemporalSpec::AsOf(_) | TemporalSpec::Between { .. } => (false, false),
        };
        if clause::range_refused(clamp, closed) {
            return Err(self.detail_error(start, "FOR VALID_TIME ONLY requires FROM ... TO ..."));
        }
        if clause::range_refused(portion, range) {
            return Err(self.detail_error(start, "FOR PORTION OF VALID_TIME requires FROM ... [TO ...]"));
        }
        Ok(())
    }

    /// `FOR` up to its axis: whether it is `FOR ALL`, whether it is `FOR PORTION OF`, and the axis.
    fn parse_temporal_head(&mut self) -> Result<(bool, bool, TemporalAxis), ParseError> {
        let start = self.expect_kw("FOR")?;
        let all = self.eat_kw("ALL");
        let portion = self.eat_kw("PORTION");
        if portion {
            self.expect_kw("OF")?;
        }
        let axis = self.parse_temporal_axis()?;
        match step::portion_error(all, portion, axis == TemporalAxis::SystemTime) {
            Some(true) => return Err(self.detail_error(start, "FOR ALL cannot be combined with PORTION OF")),
            Some(false) => return Err(self.detail_error(start, "FOR PORTION OF only applies to VALID_TIME")),
            None => {}
        }
        Ok((all, portion, axis))
    }

    fn parse_temporal_axis(&mut self) -> Result<TemporalAxis, ParseError> {
        if self.eat_kw("VALID_TIME") {
            return Ok(TemporalAxis::ValidTime);
        }
        if self.eat_kw("SYSTEM_TIME") {
            return Ok(TemporalAxis::SystemTime);
        }
        Err(self.unexpected(Expected::Keyword("VALID_TIME or SYSTEM_TIME")))
    }

    fn parse_temporal_spec(&mut self) -> Result<TemporalSpec, ParseError> {
        if let Some(spec) = self.try_temporal_point()? { return Ok(spec); }
        if self.eat_kw("FROM") {
            return self.temporal_range();
        }
        if self.eat_kw("BETWEEN") {
            let start = self.parse_expr_bp(right(Level::And))?;
            self.expect_kw("AND")?;
            let end = self.parse_expr_bp(right(Level::And))?;
            return Ok(TemporalSpec::Between { start, end });
        }
        Err(self.unexpected(Expected::Rule("temporal specification (AS OF, FROM..TO, BETWEEN..AND, ALL)")))
    }

    fn temporal_range(&mut self) -> Result<TemporalSpec, ParseError> {
        let from = self.parse_expr_bp(0)?;
        let to = if self.eat_kw("TO") { Some(self.parse_expr_bp(0)?) } else { None };
        Ok(TemporalSpec::FromTo { from, to })
    }

    fn parse_optional_table_alias(&mut self) -> Result<Option<TableAlias>, ParseError> {
        let start = self.current().span;
        let has_as = self.eat_kw("AS");
        let join = ["JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL"]
            .iter().any(|keyword| self.is_kw_at(1, keyword));
        if clause::global_join_refused(has_as, self.is_word_ci("GLOBAL"), join) {
            return Err(self.detail_error(start, "GLOBAL joins are unsupported"));
        }
        if clause::alias_absent(has_as, self.can_start_table_alias()) {
            return Ok(None);
        }
        let name = self.parse_ident()?;
        let columns = self.table_alias_columns()?;
        Ok(Some(TableAlias {
            name,
            columns,
            span: start.merge(self.prev_span()),
        }))
    }

    fn table_alias_columns(&mut self) -> Result<Vec<Ident>, ParseError> {
        if !self.eat_punct(Punct::LParen) { return Ok(Vec::new()); }
        let columns = self.parse_identifier_list(|p| {
            if p.is_kw("SELECT") { p.parse_any_ident() } else { p.parse_ident() }
        })?;
        self.expect_punct(Punct::RParen)?;
        Ok(columns)
    }

    pub(super) fn can_start_table_alias(&self) -> bool {
        match &self.current().kind {
            TokenKind::QuotedIdent(_) | TokenKind::Word { keyword: None, .. } => true,
            TokenKind::Word { keyword: Some(kw), .. } => {
                let head = matches!(kw.canonical, "RETURNING" | "SETTING" | "SET" | "VALUES" | "RECORDS");
                clause::alias_word(matches!(kw.class, KeywordClass::Unreserved | KeywordClass::TypeName), head)
            }
            _ => false,
        }
    }
}

fn set_operator(word: clause::SetWord) -> SetOperator {
    match word {
        clause::SetWord::Union => SetOperator::Union,
        clause::SetWord::Except => SetOperator::Except,
        clause::SetWord::Intersect => SetOperator::Intersect,
    }
}
