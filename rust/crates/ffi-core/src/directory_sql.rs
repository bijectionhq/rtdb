//! Bind a single directory read to the same typed query and cursor as the directory ABI.
#![forbid(unsafe_code)]

use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_domain::typed_tables::table_name::TableName;
use rtdb_sql_syntax::{ast, budget::ParseBudget, parser::parse_statement};
use rtdb_typed_model::{
    filter::{Predicate, ValidSelect},
    query::{Projection, Query, Shape},
};
use crate::{errors, fault::{Answer, Fault}};

pub(super) fn parse(source: &str, memory: &Arc<MemoryBudget>) -> Answer<Query> {
    let mut budget = ParseBudget::new(Arc::clone(memory));
    let parsed = parse_statement(source, &mut budget).map_err(|error| error.into_anomaly())?;
    bind(&parsed.statement).ok_or_else(|| Fault::refused(
        errors::UNSUPPORTED, "Directory SQL accepts SELECT * or SELECT COUNT(*) FROM app.<table>",
    ))
}

fn bind(statement: &ast::Statement) -> Option<Query> {
    let ast::Statement::Query(query) = statement else { return None };
    let ast::Query {
        settings, with: None, body: ast::QueryBody::Select(select), order_by, limit: None, offset: None, fetch: None, span: _,
    } = query.as_ref() else { return None };
    let ast::Select {
        distinct: false, projection, from, selection: None, group_by, having: None, named_windows, span: _,
    } = select.as_ref() else { return None };
    if !settings.is_empty() || !order_by.is_empty() || !group_by.is_empty() || !named_windows.is_empty() { return None; }
    let [ast::TableWithJoins {
        relation: ast::TableFactor::Table { name, temporal, alias: None, .. }, joins, ..
    }] = from.as_slice() else { return None };
    if !joins.is_empty() || !temporal.is_empty() { return None; }
    let [schema, name] = name.parts.as_slice() else { return None };
    if schema.normalized() != "app" { return None; }
    let table = TableName::new("app", &name.normalized())?;
    let shape = match projection.as_slice() {
        [ast::SelectItem::Wildcard { qualifier: None, modifiers, .. }]
            if modifiers.exclude.is_empty() && modifiers.rename.is_empty() =>
            Shape::Rows { project: Projection::All, order: Vec::new(), limit: 1024, after: None },
        [ast::SelectItem::Expr { expr, alias: None, .. }] if count_all(&expr.kind) => Shape::Count,
        _ => return None,
    };
    Some(Query {
        predicate: Predicate {
            table, partition_in: Default::default(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
        },
        shape, staged: Default::default(), section_after: None,
    })
}

fn count_all(expr: &ast::ExprKind) -> bool {
    let ast::ExprKind::Call {
        name, distinct: None, args, units: None, order_by, within_group, filter: None, null_treatment: None, over: None,
    } = expr else { return false };
    matches!(name.parts.as_slice(), [function] if function.normalized() == "count")
        && matches!(args.as_slice(), [ast::CallArg::Wildcard])
        && order_by.is_empty() && within_group.is_empty()
}
