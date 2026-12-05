use rtdb_value::error::Result;

use crate::{Expr, Field, Relation, RelationNode, Schema};

fn add(left: usize, right: usize) -> Result<usize> { left.checked_add(right).ok_or_else(|| invalid("runtime-schema-size", "Runtime schema allocation exceeds addressable memory")) }
fn multiply(value: usize, factor: usize) -> Result<usize> { value.checked_mul(factor).ok_or_else(|| invalid("runtime-schema-size", "Runtime schema allocation exceeds addressable memory")) }
fn field_bound(field: &Field) -> Result<usize> {
    let qualifier = field.qualifier.as_ref().map(|qualifier| qualifier.retained_bytes()).transpose()?.unwrap_or(0);
    add(multiply(field.data_type.retained_bytes()?, 4)?, add(multiply(add(field.name.len(), qualifier)?, 8)?, 2048)?)
}
pub fn schema_allocation_bound(schema: &Schema) -> Result<usize> {
    schema.fields().iter().try_fold(4096, |bytes, field| add(bytes, field_bound(field)?))
}
/// Bounds allocation for an expression and the values and types it owns.
pub fn expression_allocation_bound(expr: &Expr) -> Result<usize> {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || expression_bound_at(expr))
}
fn expression_bound_at(expr: &Expr) -> Result<usize> {
    let mut bytes = 2048;
    match expr {
        Expr::Literal(value) => bytes = add(bytes, multiply(value.retained_bytes()?, 4)?)?,
        Expr::DurationLiteral(_) => {},
        Expr::Column { data_type, .. } | Expr::Parameter { data_type, .. } | Expr::Correlated { data_type, .. } => bytes = add(bytes, multiply(data_type.retained_bytes()?, 4)?)?,
        Expr::Unary { expr, .. } => bytes = add(bytes, expression_allocation_bound(expr)?)?,
        Expr::Cast { expr, target } => { bytes = add(bytes, expression_allocation_bound(expr)?)?; bytes = add(bytes, cast_bound(target)?)?; }
        Expr::Field { expr, name, data_type } => { bytes = add(bytes, expression_allocation_bound(expr)?)?; bytes = add(bytes, add(multiply(name.len(), 8)?, multiply(data_type.retained_bytes()?, 4)?)?)?; }
        Expr::Binary { left, right, .. } => { bytes = add(bytes, expression_allocation_bound(left)?)?; bytes = add(bytes, expression_allocation_bound(right)?)?; }
        Expr::Call { name, args, return_type } => { bytes = add(bytes, add(multiply(name.spelling().len(), 8)?, multiply(return_type.retained_bytes()?, 4)?)?)?; for arg in args { bytes = add(bytes, expression_allocation_bound(arg)?)?; } }
        Expr::RegexReplace { source,recipe,return_type } => { bytes = add(bytes,add(multiply(recipe.work_bound()?,8)?,multiply(return_type.retained_bytes()?,32)?)?)?;bytes = add(bytes,expression_allocation_bound(source)?)?; }
        Expr::Coalesce(args) | Expr::List(args) => for arg in args { bytes = add(bytes, expression_allocation_bound(arg)?)?; },
        Expr::Between { operand,low,high,.. } => { bytes = add(bytes,add(expression_allocation_bound(operand)?,add(expression_allocation_bound(low)?,expression_allocation_bound(high)?)?)?)?; }
        Expr::SimpleCase { operand, branches, otherwise } => { bytes = add(bytes, expression_allocation_bound(operand)?)?; for (candidate, value) in branches { bytes = add(bytes, add(expression_allocation_bound(candidate)?, expression_allocation_bound(value)?)?)?; } bytes = add(bytes, expression_allocation_bound(otherwise)?)?; }
        Expr::Case { branches, otherwise } => { for (condition, value) in branches { bytes = add(bytes, add(expression_allocation_bound(condition)?, expression_allocation_bound(value)?)?)?; } bytes = add(bytes, expression_allocation_bound(otherwise)?)?; }
        Expr::Subscript { expr, index, data_type } => { bytes = add(bytes, expression_allocation_bound(expr)?)?; bytes = add(bytes, expression_allocation_bound(index)?)?; bytes = add(bytes, multiply(data_type.retained_bytes()?, 4)?)?; }
        Expr::Struct(fields) => for (name, expr) in fields { bytes = add(bytes, add(multiply(name.len(), 8)?, expression_allocation_bound(expr)?)?)?; },
        Expr::RowCopy(fields) => for field in fields { bytes = add(bytes, field_bound(field)?)?; },
        Expr::In { expr, values, .. } => { bytes = add(bytes, expression_allocation_bound(expr)?)?; for value in values { bytes = add(bytes, expression_allocation_bound(value)?)?; } }
        Expr::Like { expr, pattern, .. } => { bytes = add(bytes, expression_allocation_bound(expr)?)?; bytes = add(bytes, expression_allocation_bound(pattern)?)?; }
    }
    Ok(bytes)
}
fn cast_bound(target: &crate::CastTarget) -> Result<usize> {
    Ok(match target {
        crate::CastTarget::Fixed(ty) => multiply(ty.retained_bytes()?, 4)?,
        crate::CastTarget::List(element) => add(2048, cast_bound(element)?)?,
        crate::CastTarget::Checked { requested, target } => add(multiply(requested.retained_bytes()?, 4)?, cast_bound(target)?)?,
        crate::CastTarget::Temporal(target) => add(2048, match &target.kind { crate::TemporalKind::TimestampZone(crate::CastTimezone::Explicit(zone)) => multiply(zone.capacity(), 32)?, _ => 0 })?,
        crate::CastTarget::Deferred(target) => add(2048, multiply(target.retained_bytes()?, 4)?)?,
        _ => 2048,
    })
}
pub fn local_relation_allocation_bound(relation: &Relation) -> Result<usize> {
    let mut bytes = schema_allocation_bound(relation.schema())?;
    let mut expression = |expr: &Expr| { bytes = add(bytes, expression_allocation_bound(expr)?)?; Ok::<_, rtdb_value::error::Anomaly>(()) };
    match relation.node() {
        RelationNode::Values { rows } => for row in rows { for expr in row { expression(expr)?; } },
        RelationNode::LiteralPages { pages } => {
            for expr in pages.iter().flatten().flatten() { expression(expr)?; }
            bytes = add(bytes, multiply(pages.capacity(), std::mem::size_of::<Vec<Vec<Expr>>>())?)?;
            for page in pages { bytes = add(bytes, multiply(page.capacity(), std::mem::size_of::<Vec<Expr>>())?)?; }
        }
        RelationNode::Scan(scan) => {
            for filter in [&scan.valid_time, &scan.system_time] {
                match filter {
                    crate::TemporalFilter::At(at) => expression(at)?,
                    crate::TemporalFilter::FromTo { from, to } => { expression(from)?; expression(to)?; }
                    crate::TemporalFilter::Between { from, to } => { expression(from)?; expression(to)?; }
                    crate::TemporalFilter::Default | crate::TemporalFilter::All => {}
                }
            }
            for predicate in &scan.predicates { expression(predicate)?; }
            for name in [&scan.table.name.database, &scan.table.name.table.schema, &scan.table.name.table.table] { bytes = add(bytes, multiply(name.len(), 8)?)?; }
            for (name, ty) in &scan.table.columns { bytes = add(bytes, add(add(1024, multiply(name.len(), 8)?)?, multiply(ty.retained_bytes()?, 4)?)?)?; }
            if let Some(iids) = scan.access.points() { bytes = add(bytes, multiply(iids.len(), 64)?)?; }
        }
        RelationNode::Project { expressions, .. } | RelationNode::Extend { expressions, .. } | RelationNode::Rename { expressions, .. } => for named in expressions { expression(&named.expr)?; },
        RelationNode::Aggregate { groups, aggregates, .. } => {
            for group in groups { expression(&group.expr)?; }
            for aggregate in aggregates {
                if let Some(argument) = &aggregate.argument { expression(argument)?; }
                if let Some(filter) = &aggregate.filter { expression(filter)?; }
                for order in &aggregate.order_by { expression(&order.expr)?; }
            }
        }
        RelationNode::Unnest { expr, .. } | RelationNode::List { expr, .. } | RelationNode::ColumnTable { expr, .. } => expression(expr)?,
        RelationNode::Join { condition, .. } => if let Some(condition) = condition { expression(condition)?; },
        RelationNode::Apply { arguments, .. } => for (_, expr) in arguments { expression(expr)?; },
        RelationNode::Mark { arguments, condition, comparison, .. } => { for (_, expr) in arguments { expression(expr)?; } for expr in condition.iter().chain([comparison]) { expression(expr)?; } },
        RelationNode::Filter { predicate, .. } => expression(predicate)?,
        RelationNode::Sort { order_by, .. } | RelationNode::Window { order_by, .. } => for order in order_by { expression(&order.expr)?; },
        RelationNode::SortLimit { order_by, offset, fetch, .. } => {
            for order in order_by { expression(&order.expr)?; }
            for bound in [offset, fetch].into_iter().flatten() { expression(bound)?; }
        }
        RelationNode::Limit { offset, fetch, .. } => for bound in [offset, fetch].into_iter().flatten() { expression(bound)?; },
        RelationNode::PatchGaps { from, to, .. } => { expression(from)?; expression(to)?; }
        RelationNode::ArrowLiteralPages { .. } | RelationNode::Let { .. } | RelationNode::Reference { .. } | RelationNode::Set { .. } | RelationNode::Distinct { .. } | RelationNode::Ordinality { .. } => {}
    }
    match relation.node() {
        RelationNode::Aggregate { aggregates, .. } => for aggregate in aggregates { bytes = add(bytes, multiply(aggregate.function.retained_bytes()?, 8)?)?; },
        RelationNode::Rename { prefix, .. } => bytes = add(bytes, multiply(prefix.len(), 8)?)?,
        RelationNode::Let { binding, .. } | RelationNode::Reference { binding } => bytes = add(bytes, multiply(binding.name.len(), 8)?)?,
        _ => {}
    }
    Ok(bytes)
}
/// Bounds allocation across a relation tree, including expression and schema storage.
pub fn relation_allocation_bound(relation: &Relation) -> Result<usize> {
    let mut bytes = local_relation_allocation_bound(relation)?;
    for child in relation.children() { bytes = add(bytes, relation_allocation_bound(child)?)?; }
    if let RelationNode::Reference { binding } = relation.node() { bytes = add(bytes, relation_allocation_bound(&binding.relation)?)?; }
    Ok(bytes)
}

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}
