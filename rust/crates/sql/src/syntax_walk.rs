//! One walk over a parsed statement, in the order in which its literals are reported.

#[path = "syntax_walk_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod syntax_walk_step;

use rtdb_sql_syntax::ast;
use syntax_walk_step as walk;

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
    use ast::Statement::*;
    match statement {
        Query(query) => read_query(reader, query),
        Assert(assert) => read_expr(reader, &assert.expr),
        Explain(explain) => read_statement(reader, &explain.statement),
        Insert(_) | Update(_) | Delete(_) | Erase(_) | Patch(_) | CreateTable(_) | CreateIndex(_) | DropIndex(_) | Grant(_)
        | Revoke(_) | AttachDatabase(_) | DetachDatabase(_) | AlterUser(_) | Control(_) | Copy(_) => {
            read_temporal_change(reader, statement)
        }
    }
}

fn read_temporal_change<R: SyntaxReader>(reader: &mut R, statement: &ast::Statement) -> Result<(), R::Stop> {
    match statement {
        ast::Statement::Insert(insert) => {
            read_source(reader, &insert.source)?;
            read_select_items(reader, &insert.returning)
        }
        ast::Statement::Update(update) => read_update(reader, update),
        ast::Statement::Patch(patch) => {
            read_clauses(reader, &patch.temporal)?;
            read_source(reader, &patch.source)
        }
        other => read_removal(reader, other),
    }
}

fn read_removal<R: SyntaxReader>(reader: &mut R, statement: &ast::Statement) -> Result<(), R::Stop> {
    match statement {
        ast::Statement::Delete(delete) => {
            read_clauses(reader, &delete.temporal)?;
            read_exprs(reader, &delete.selection)?;
            read_select_items(reader, &delete.returning)
        }
        ast::Statement::Erase(erase) => {
            read_clauses(reader, &erase.temporal)?;
            read_exprs(reader, &erase.selection)
        }
        _ => Ok(()),
    }
}

fn read_update<R: SyntaxReader>(reader: &mut R, update: &ast::Update) -> Result<(), R::Stop> {
    read_clauses(reader, &update.temporal)?;
    read_exprs(reader, update.assignments.iter().map(|assignment| &assignment.value))?;
    read_tables(reader, &update.from)?;
    read_exprs(reader, &update.selection)?;
    read_select_items(reader, &update.returning)
}

fn read_clauses<R: SyntaxReader>(reader: &mut R, clauses: &[ast::TemporalClause]) -> Result<(), R::Stop> {
    clauses.iter().try_for_each(|clause| read_temporal(reader, &clause.spec))
}

fn read_source<R: SyntaxReader>(reader: &mut R, source: &ast::InsertSource) -> Result<(), R::Stop> {
    match source {
        ast::InsertSource::Query(query) => read_query(reader, query),
        ast::InsertSource::Records(records) => read_exprs(reader, records),
    }
}

fn read_query<R: SyntaxReader>(reader: &mut R, query: &ast::Query) -> Result<(), R::Stop> {
    for setting in &query.settings {
        match setting {
            ast::Setting::KeyValue { value, .. } => read_expr(reader, value)?,
            ast::Setting::DefaultTemporal { spec, .. } => read_temporal(reader, spec)?,
        }
    }
    for cte in query.with.iter().flat_map(|with| &with.ctes) {
        read_query(reader, &cte.query)?;
    }
    read_query_source(reader, &query.body)?;
    read_exprs(reader, query.order_by.iter().map(|order| &order.expr))?;
    let count = query.fetch.as_ref().and_then(|fetch| fetch.count.as_ref());
    read_slots(reader, walk::pagination(query.limit.as_ref(), query.offset.as_ref(), count))
}

fn read_tables<R: SyntaxReader>(reader: &mut R, tables: &[ast::TableWithJoins]) -> Result<(), R::Stop> {
    tables.iter().try_for_each(|table| read_table_with_joins(reader, table))
}

fn read_pipeline<R: SyntaxReader>(reader: &mut R, pipeline: &ast::FromPipeline) -> Result<(), R::Stop> {
    read_tables(reader, &pipeline.from)?;
    pipeline.tails.iter().try_for_each(|tail| match tail {
        ast::FromPipelineTail::Where(expr) => read_expr(reader, expr),
        ast::FromPipelineTail::Select(select) => read_select(reader, select),
    })
}

fn read_query_body<R: SyntaxReader>(reader: &mut R, body: &ast::QueryBody) -> Result<(), R::Stop> {
    match body {
        ast::QueryBody::Select(select) => read_select(reader, select),
        ast::QueryBody::FromPipeline(pipeline) => read_pipeline(reader, pipeline),
        ast::QueryBody::SetOperation { left, right, .. } => walk::binary(left.as_ref(), right.as_ref())
            .into_iter().try_for_each(|child| read_query_body(reader, child)),
        ast::QueryBody::Values(_) | ast::QueryBody::Records(_) | ast::QueryBody::Parenthesized(_)
        | ast::QueryBody::Xtql(_) => read_query_source(reader, body),
    }
}

fn read_query_source<R: SyntaxReader>(reader: &mut R, body: &ast::QueryBody) -> Result<(), R::Stop> {
    match body {
        ast::QueryBody::Values(values) => values.rows.iter().try_for_each(|row| read_exprs(reader, row.exprs())),
        ast::QueryBody::Records(records) => read_exprs(reader, records),
        ast::QueryBody::Parenthesized(query) => read_query(reader, query),
        ast::QueryBody::Xtql(_) => reader.xtql(),
        ast::QueryBody::Select(_) | ast::QueryBody::FromPipeline(_) | ast::QueryBody::SetOperation { .. } =>
            read_query_body(reader, body),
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
    read_tables(reader, &select.from)?;
    read_slots(reader, walk::filters(select.selection.as_ref(), select.having.as_ref()))?;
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
        ast::TableFactor::Table { temporal, .. } => read_axes(reader, temporal),
        ast::TableFactor::Derived { subquery, .. } => read_query(reader, subquery),
        ast::TableFactor::NestedJoin { inner, .. } => read_table_with_joins(reader, inner),
        ast::TableFactor::Xtql { .. } | ast::TableFactor::Unnest { .. } | ast::TableFactor::ExpressionDerived { .. }
        | ast::TableFactor::TableFunction { .. } => read_table_arguments(reader, factor),
    }
}

fn read_table_arguments<R: SyntaxReader>(reader: &mut R, factor: &ast::TableFactor) -> Result<(), R::Stop> {
    match factor {
        ast::TableFactor::Unnest { expr, .. } | ast::TableFactor::ExpressionDerived { expr, .. } => read_expr(reader, expr),
        ast::TableFactor::TableFunction { args, .. } => read_exprs(reader, args),
        ast::TableFactor::Xtql { .. } => reader.xtql(),
        _ => Ok(()),
    }
}

fn read_axes<R: SyntaxReader>(reader: &mut R, clauses: &[ast::TemporalClause]) -> Result<(), R::Stop> {
    for axis in walk::temporal_axes(ast::TemporalAxis::ValidTime, ast::TemporalAxis::SystemTime) {
        if let Some(clause) = clauses.iter().find(|clause| clause.axis == axis) {
            read_temporal(reader, &clause.spec)?;
        }
    }
    Ok(())
}

fn read_temporal<R: SyntaxReader>(reader: &mut R, spec: &ast::TemporalSpec) -> Result<(), R::Stop> {
    match spec {
        ast::TemporalSpec::All => Ok(()),
        ast::TemporalSpec::AsOf(expr) => read_expr(reader, expr),
        ast::TemporalSpec::FromTo { from, to } => read_slots(reader, walk::bounds(from, to.as_ref())),
        ast::TemporalSpec::Between { start, end } => read_exprs(reader, walk::binary(start, end)),
    }
}

fn read_window<R: SyntaxReader>(reader: &mut R, window: &ast::WindowSpec) -> Result<(), R::Stop> {
    read_exprs(reader, &window.partition_by)?;
    read_exprs(reader, window.order_by.iter().map(|order| &order.expr))?;
    if let Some(frame) = &window.frame {
        for bound in walk::bounds(&frame.start, frame.end.as_ref()).into_iter().flatten() {
            match bound {
                ast::FrameBound::Preceding(expr) | ast::FrameBound::Following(expr) => read_expr(reader, expr)?,
                ast::FrameBound::UnboundedPreceding | ast::FrameBound::CurrentRow | ast::FrameBound::UnboundedFollowing => {}
            }
        }
    }
    Ok(())
}

pub(crate) fn read_expr<R: SyntaxReader>(reader: &mut R, expr: &ast::Expr) -> Result<(), R::Stop> {
    const RED_ZONE: usize = 256 * 1024;
    stacker::maybe_grow(RED_ZONE, walk::walk_stack(RED_ZONE), || read_expr_parts(reader, expr))
}

fn read_exprs<'a, R: SyntaxReader>(reader: &mut R, exprs: impl IntoIterator<Item = &'a ast::Expr>) -> Result<(), R::Stop> {
    exprs.into_iter().try_for_each(|expr| read_expr(reader, expr))
}

fn read_slots<R: SyntaxReader, const N: usize>(reader: &mut R, slots: [Option<&ast::Expr>; N]) -> Result<(), R::Stop> {
    read_exprs(reader, slots.into_iter().flatten())
}

fn read_expr_parts<R: SyntaxReader>(reader: &mut R, expr: &ast::Expr) -> Result<(), R::Stop> {
    use ast::ExprKind::*;
    match &expr.kind {
        Literal(literal) => reader.literal(literal),
        Nested(expr) | Unary { expr, .. } | Cast { expr, .. } | IsTest { expr, .. }
        | Extract { expr, .. } | FieldAccess { expr, .. } => read_expr(reader, expr),
        Binary { left, right, .. } | Quantified { left, right, .. } | IsDistinctFrom { left, right, .. }
        | PeriodPredicate { left, right, .. } | AtTimeZone { expr: left, zone: right }
        | Position { needle: left, haystack: right, .. } | Subscript { expr: left, index: right }
        | Period { from: left, to: right } => read_exprs(reader, walk::binary(left.as_ref(), right.as_ref())),
        Subquery(_) | Exists { .. } | NestOne(_) | NestMany(_) | ArraySubquery(_)
        | Between { .. } | InList { .. } | InSubquery { .. } | Case { .. } | Call { .. }
        | Array(_) | Tuple(_) | Record(_) | Like { .. } | LikeRegex { .. } | Substring { .. }
        | Overlay { .. } | Trim { .. } | BinaryString { .. } | Ident(_) | CompoundIdent(_)
        | Parameter { .. } | Niladic(_) => read_compound(reader, &expr.kind),
    }
}

fn read_compound<R: SyntaxReader>(reader: &mut R, kind: &ast::ExprKind) -> Result<(), R::Stop> {
    match kind {
        ast::ExprKind::Between { expr, low, high, .. } =>
            read_exprs(reader, walk::between(expr.as_ref(), low.as_ref(), high.as_ref())),
        ast::ExprKind::InList { expr, list, .. } => read_exprs(reader, std::iter::once(expr.as_ref()).chain(list)),
        ast::ExprKind::InSubquery { expr, subquery, .. } => {
            read_expr(reader, expr)?;
            read_query(reader, subquery)
        }
        other => read_collection(reader, other),
    }
}

fn read_collection<R: SyntaxReader>(reader: &mut R, kind: &ast::ExprKind) -> Result<(), R::Stop> {
    match kind {
        ast::ExprKind::Case { operand, branches, otherwise } => {
            read_exprs(reader, operand.as_deref())?;
            read_exprs(reader, branches.iter().flat_map(|(condition, result)| walk::case_branch(condition, result)))?;
            read_exprs(reader, otherwise.as_deref())
        }
        ast::ExprKind::Array(items) | ast::ExprKind::Tuple(items) => read_exprs(reader, items),
        ast::ExprKind::Record(fields) => read_exprs(reader, fields.iter().map(|(_, value)| value)),
        other => read_function(reader, other),
    }
}

fn read_function<R: SyntaxReader>(reader: &mut R, kind: &ast::ExprKind) -> Result<(), R::Stop> {
    match kind {
        ast::ExprKind::Like { expr, pattern, escape: last, .. }
        | ast::ExprKind::LikeRegex { expr, pattern, flag: last, .. } =>
            read_slots(reader, walk::pattern(expr.as_ref(), pattern.as_ref(), last.as_deref())),
        ast::ExprKind::Substring { expr, from, length, .. } =>
            read_slots(reader, walk::substring(expr.as_ref(), from.as_deref(), length.as_deref())),
        ast::ExprKind::Overlay { expr, placing, from, length, .. } =>
            read_slots(reader, walk::overlay(expr.as_ref(), placing.as_ref(), from.as_ref(), length.as_deref())),
        other => read_call(reader, other),
    }
}

fn read_call<R: SyntaxReader>(reader: &mut R, kind: &ast::ExprKind) -> Result<(), R::Stop> {
    match kind {
        ast::ExprKind::Subquery(query) | ast::ExprKind::Exists { subquery: query, .. }
        | ast::ExprKind::NestOne(query) | ast::ExprKind::NestMany(query) | ast::ExprKind::ArraySubquery(query) =>
            read_query(reader, query),
        ast::ExprKind::Trim { chars, expr, .. } => read_slots(reader, walk::trim(chars.as_deref(), expr.as_ref())),
        ast::ExprKind::Call { args, filter, order_by, within_group, over, .. } => {
            read_arguments(reader, args)?;
            read_exprs(reader, filter.as_deref())?;
            let orders = walk::call_orders(order_by, within_group).into_iter().flatten();
            read_exprs(reader, orders.map(|order| &order.expr))?;
            read_over(reader, over.as_ref())
        }
        _ => Ok(()),
    }
}

fn read_arguments<R: SyntaxReader>(reader: &mut R, args: &[ast::CallArg]) -> Result<(), R::Stop> {
    args.iter().try_for_each(|arg| match arg {
        ast::CallArg::Expr(expr) => read_expr(reader, expr),
        ast::CallArg::Wildcard => Ok(()),
    })
}

fn read_over<R: SyntaxReader>(reader: &mut R, over: Option<&ast::WindowRef>) -> Result<(), R::Stop> {
    match over {
        Some(ast::WindowRef::Inline(window)) => read_window(reader, window),
        Some(ast::WindowRef::Named(_)) | None => Ok(()),
    }
}
