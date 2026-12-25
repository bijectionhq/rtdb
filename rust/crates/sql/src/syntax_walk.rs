//! One walk over a parsed statement, in the order in which its literals are reported.

use rtdb_sql_syntax::ast;

/// What a reader of a statement hears of, as the walk meets it. An error ends the walk.
pub(crate) trait SyntaxReader {
    type Stop;

    fn literal(&mut self, _literal: &ast::Literal) -> Result<(), Self::Stop> {
        Ok(())
    }

    /// One table of a FROM list, before its own parts.
    fn table(&mut self, _table: &ast::TableFactor) -> Result<(), Self::Stop> {
        Ok(())
    }

    /// An embedded XTQL query, whose text the walk does not enter.
    fn xtql(&mut self) -> Result<(), Self::Stop> {
        Ok(())
    }
}

pub(crate) fn read_statement<R: SyntaxReader>(reader: &mut R, statement: &ast::Statement) -> Result<(), R::Stop> {
    match statement {
        ast::Statement::Query(query) => read_query(reader, query),
        ast::Statement::Insert(insert) => {
            match &insert.source {
                ast::InsertSource::Query(query) => read_query(reader, query)?,
                ast::InsertSource::Records(records) => {
                    for expr in records {
                        read_expr(reader, expr)?;
                    }
                }
            }
            read_select_items(reader, &insert.returning)
        }
        ast::Statement::Update(update) => {
            for clause in &update.temporal {
                read_temporal(reader, &clause.spec)?;
            }
            for assignment in &update.assignments {
                read_expr(reader, &assignment.value)?;
            }
            for table in &update.from {
                read_table_with_joins(reader, table)?;
            }
            if let Some(sel) = &update.selection {
                read_expr(reader, sel)?;
            }
            read_select_items(reader, &update.returning)
        }
        ast::Statement::Delete(delete) => {
            for clause in &delete.temporal {
                read_temporal(reader, &clause.spec)?;
            }
            if let Some(sel) = &delete.selection {
                read_expr(reader, sel)?;
            }
            read_select_items(reader, &delete.returning)
        }
        ast::Statement::Erase(erase) => {
            for clause in &erase.temporal {
                read_temporal(reader, &clause.spec)?;
            }
            if let Some(sel) = &erase.selection {
                read_expr(reader, sel)?;
            }
            Ok(())
        }
        ast::Statement::Patch(patch) => {
            for clause in &patch.temporal {
                read_temporal(reader, &clause.spec)?;
            }
            match &patch.source {
                ast::InsertSource::Query(query) => read_query(reader, query),
                ast::InsertSource::Records(records) => {
                    for expr in records {
                        read_expr(reader, expr)?;
                    }
                    Ok(())
                }
            }
        }
        ast::Statement::Assert(assert) => read_expr(reader, &assert.expr),
        ast::Statement::Explain(explain) => read_statement(reader, &explain.statement),
        ast::Statement::CreateTable(_)
        | ast::Statement::CreateIndex(_)
        | ast::Statement::DropIndex(_)
        | ast::Statement::Grant(_)
        | ast::Statement::Revoke(_)
        | ast::Statement::AttachDatabase(_)
        | ast::Statement::DetachDatabase(_)
        | ast::Statement::AlterUser(_)
        | ast::Statement::Control(_)
        | ast::Statement::Copy(_) => Ok(()),
    }
}

fn read_query<R: SyntaxReader>(reader: &mut R, query: &ast::Query) -> Result<(), R::Stop> {
    for setting in &query.settings {
        match setting {
            ast::Setting::KeyValue { value, .. } => read_expr(reader, value)?,
            ast::Setting::DefaultTemporal { spec, .. } => read_temporal(reader, spec)?,
        }
    }
    if let Some(with) = &query.with {
        for cte in &with.ctes {
            read_query(reader, &cte.query)?;
        }
    }
    read_query_body(reader, &query.body)?;
    for order in &query.order_by {
        read_expr(reader, &order.expr)?;
    }
    if let Some(limit) = &query.limit {
        read_expr(reader, limit)?;
    }
    if let Some(offset) = &query.offset {
        read_expr(reader, offset)?;
    }
    if let Some(fetch) = &query.fetch
        && let Some(count) = &fetch.count
    {
        read_expr(reader, count)?;
    }
    Ok(())
}

fn read_query_body<R: SyntaxReader>(reader: &mut R, body: &ast::QueryBody) -> Result<(), R::Stop> {
    match body {
        ast::QueryBody::Select(select) => read_select(reader, select),
        ast::QueryBody::FromPipeline(pipeline) => {
            for table in &pipeline.from {
                read_table_with_joins(reader, table)?;
            }
            for tail in &pipeline.tails {
                match tail {
                    ast::FromPipelineTail::Where(expr) => read_expr(reader, expr)?,
                    ast::FromPipelineTail::Select(select) => read_select(reader, select)?,
                }
            }
            Ok(())
        }
        ast::QueryBody::Values(values) => {
            for row in &values.rows {
                for expr in row.exprs() {
                    read_expr(reader, expr)?;
                }
            }
            Ok(())
        }
        ast::QueryBody::Records(records) => {
            for expr in records {
                read_expr(reader, expr)?;
            }
            Ok(())
        }
        ast::QueryBody::SetOperation { left, right, .. } => {
            // A chain of set operations nests to the left.
            stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || read_query_body(reader, left))?;
            read_query_body(reader, right)
        }
        ast::QueryBody::Parenthesized(query) => read_query(reader, query),
        ast::QueryBody::Xtql(_) => reader.xtql(),
    }
}

fn read_select_items<R: SyntaxReader>(reader: &mut R, items: &[ast::SelectItem]) -> Result<(), R::Stop> {
    for item in items {
        if let ast::SelectItem::Expr { expr, .. } = item {
            read_expr(reader, expr)?;
        }
    }
    Ok(())
}

fn read_select<R: SyntaxReader>(reader: &mut R, select: &ast::Select) -> Result<(), R::Stop> {
    for table in &select.from {
        read_table_with_joins(reader, table)?;
    }
    if let Some(sel) = &select.selection {
        read_expr(reader, sel)?;
    }
    if let Some(having) = &select.having {
        read_expr(reader, having)?;
    }
    read_select_items(reader, &select.projection)?;
    for group in &select.group_by {
        read_expr(reader, group)?;
    }
    for window in &select.named_windows {
        read_window(reader, &window.spec)?;
    }
    Ok(())
}

fn read_table_with_joins<R: SyntaxReader>(reader: &mut R, table: &ast::TableWithJoins) -> Result<(), R::Stop> {
    read_table_factor(reader, &table.relation)?;
    for join in &table.joins {
        read_table_factor(reader, &join.relation)?;
        if let ast::JoinConstraint::On(expr) = &join.constraint {
            read_expr(reader, expr)?;
        }
    }
    Ok(())
}

fn read_table_factor<R: SyntaxReader>(reader: &mut R, factor: &ast::TableFactor) -> Result<(), R::Stop> {
    reader.table(factor)?;
    match factor {
        ast::TableFactor::Table { temporal, .. } => {
            for axis in [ast::TemporalAxis::ValidTime, ast::TemporalAxis::SystemTime] {
                if let Some(clause) = temporal.iter().find(|clause| clause.axis == axis) {
                    read_temporal(reader, &clause.spec)?;
                }
            }
            Ok(())
        }
        ast::TableFactor::Derived { subquery, .. } => read_query(reader, subquery),
        ast::TableFactor::Unnest { expr, .. } | ast::TableFactor::ExpressionDerived { expr, .. } => {
            read_expr(reader, expr)
        }
        ast::TableFactor::TableFunction { args, .. } => {
            for arg in args {
                read_expr(reader, arg)?;
            }
            Ok(())
        }
        ast::TableFactor::NestedJoin { inner, .. } => read_table_with_joins(reader, inner),
        ast::TableFactor::Xtql { .. } => reader.xtql(),
    }
}

fn read_temporal<R: SyntaxReader>(reader: &mut R, spec: &ast::TemporalSpec) -> Result<(), R::Stop> {
    match spec {
        ast::TemporalSpec::All => Ok(()),
        ast::TemporalSpec::AsOf(expr) => read_expr(reader, expr),
        ast::TemporalSpec::FromTo { from, to } => {
            read_expr(reader, from)?;
            if let Some(to) = to {
                read_expr(reader, to)?;
            }
            Ok(())
        }
        ast::TemporalSpec::Between { start, end } => {
            read_expr(reader, start)?;
            read_expr(reader, end)
        }
    }
}

fn read_window<R: SyntaxReader>(reader: &mut R, window: &ast::WindowSpec) -> Result<(), R::Stop> {
    for expr in &window.partition_by {
        read_expr(reader, expr)?;
    }
    for order in &window.order_by {
        read_expr(reader, &order.expr)?;
    }
    if let Some(frame) = &window.frame {
        for bound in std::iter::once(&frame.start).chain(&frame.end) {
            match bound {
                ast::FrameBound::Preceding(expr) | ast::FrameBound::Following(expr) => read_expr(reader, expr)?,
                ast::FrameBound::UnboundedPreceding | ast::FrameBound::CurrentRow | ast::FrameBound::UnboundedFollowing => {}
            }
        }
    }
    Ok(())
}

pub(crate) fn read_expr<R: SyntaxReader>(reader: &mut R, expr: &ast::Expr) -> Result<(), R::Stop> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || read_expr_parts(reader, expr))
}

fn read_exprs<'a, R: SyntaxReader>(reader: &mut R, exprs: impl IntoIterator<Item = &'a ast::Expr>) -> Result<(), R::Stop> {
    exprs.into_iter().try_for_each(|expr| read_expr(reader, expr))
}

fn read_expr_parts<R: SyntaxReader>(reader: &mut R, expr: &ast::Expr) -> Result<(), R::Stop> {
    match &expr.kind {
        ast::ExprKind::Literal(literal) => reader.literal(literal),
        ast::ExprKind::BinaryString { .. }
        | ast::ExprKind::Ident(_)
        | ast::ExprKind::CompoundIdent(_)
        | ast::ExprKind::Parameter { .. }
        | ast::ExprKind::Niladic(_) => Ok(()),
        ast::ExprKind::Nested(expr)
        | ast::ExprKind::Unary { expr, .. }
        | ast::ExprKind::Cast { expr, .. }
        | ast::ExprKind::IsTest { expr, .. }
        | ast::ExprKind::Extract { expr, .. }
        | ast::ExprKind::FieldAccess { expr, .. } => read_expr(reader, expr),
        ast::ExprKind::Binary { left, right, .. }
        | ast::ExprKind::Quantified { left, right, .. }
        | ast::ExprKind::IsDistinctFrom { left, right, .. }
        | ast::ExprKind::PeriodPredicate { left, right, .. }
        | ast::ExprKind::AtTimeZone { expr: left, zone: right }
        | ast::ExprKind::Position { needle: left, haystack: right, .. }
        | ast::ExprKind::Subscript { expr: left, index: right }
        | ast::ExprKind::Period { from: left, to: right } => read_exprs(reader, [left.as_ref(), right.as_ref()]),
        ast::ExprKind::Between { expr, low, high, .. } => read_exprs(reader, [expr.as_ref(), low.as_ref(), high.as_ref()]),
        ast::ExprKind::InList { expr, list, .. } => {
            read_expr(reader, expr)?;
            read_exprs(reader, list)
        }
        ast::ExprKind::InSubquery { expr, subquery, .. } => {
            read_expr(reader, expr)?;
            read_query(reader, subquery)
        }
        ast::ExprKind::Like { expr, pattern, escape: last, .. }
        | ast::ExprKind::LikeRegex { expr, pattern, flag: last, .. } => {
            read_exprs(reader, [expr.as_ref(), pattern.as_ref()].into_iter().chain(last.as_deref()))
        }
        ast::ExprKind::Case { operand, branches, otherwise } => {
            read_exprs(reader, operand.as_deref())?;
            read_exprs(reader, branches.iter().flat_map(|(condition, result)| [condition, result]))?;
            read_exprs(reader, otherwise.as_deref())
        }
        ast::ExprKind::Call { args, filter, order_by, within_group, over, .. } => {
            for arg in args {
                match arg {
                    ast::CallArg::Expr(expr) => read_expr(reader, expr)?,
                    ast::CallArg::Wildcard => {}
                }
            }
            read_exprs(reader, filter.as_deref())?;
            read_exprs(reader, order_by.iter().chain(within_group).map(|order| &order.expr))?;
            match over {
                Some(ast::WindowRef::Inline(window)) => read_window(reader, window),
                Some(ast::WindowRef::Named(_)) | None => Ok(()),
            }
        }
        ast::ExprKind::Substring { expr, from, length, .. } => {
            read_exprs(reader, std::iter::once(expr.as_ref()).chain(from.as_deref()).chain(length.as_deref()))
        }
        ast::ExprKind::Overlay { expr, placing, from, length, .. } => {
            read_exprs(reader, [expr.as_ref(), placing.as_ref(), from.as_ref()].into_iter().chain(length.as_deref()))
        }
        ast::ExprKind::Trim { chars, expr, .. } => read_exprs(reader, chars.as_deref().into_iter().chain([expr.as_ref()])),
        ast::ExprKind::Array(items) | ast::ExprKind::Tuple(items) => read_exprs(reader, items),
        ast::ExprKind::Record(fields) => read_exprs(reader, fields.iter().map(|(_, value)| value)),
        ast::ExprKind::Subquery(query)
        | ast::ExprKind::Exists { subquery: query, .. }
        | ast::ExprKind::NestOne(query)
        | ast::ExprKind::NestMany(query)
        | ast::ExprKind::ArraySubquery(query) => read_query(reader, query),
    }
}
