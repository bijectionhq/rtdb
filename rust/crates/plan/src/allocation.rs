use rtdb_value::error::Result;

use crate::{Expr, Field, Relation, RelationNode, Schema};

#[path = "allocation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod allocation_step;
use allocation_step as step;

fn add(left: usize, right: usize) -> Result<usize> { rtdb_storage_encoding::byte_sum::ByteSum::of(left).plus(right).bytes_or(oversized) }
fn oversized() -> rtdb_value::error::Anomaly { rtdb_value::error::Anomaly::from_code(crate::errors::RUNTIME_SCHEMA_SIZE, "Runtime schema allocation exceeds addressable memory") }

fn field_bound(field: &Field) -> Result<usize> {
    let qualifier = field.qualifier.as_ref().map(|name| name.retained_bytes()).transpose()?.unwrap_or(0);
    let ty = step::owned_bytes(field.data_type.retained_bytes()?).ok_or_else(oversized)?;
    let name = step::qualified_name(field.name.len(), qualifier).ok_or_else(oversized)?;
    step::field_bytes(ty, name).ok_or_else(oversized)
}

pub fn schema_allocation_bound(schema: &Schema) -> Result<usize> {
    fields_allocation_bound(schema.fields().iter())
}

impl Schema {
    /// Bounds the two sets of fields together, including the schema overhead once.
    pub fn appended_allocation_bound(&self, fields: &[Field]) -> Result<usize> {
        fields_allocation_bound(self.fields().iter().chain(fields))
    }
}

fn fields_allocation_bound<'a>(mut fields: impl Iterator<Item = &'a Field>) -> Result<usize> {
    fields.try_fold(4096, |bytes, field| add(bytes, field_bound(field)?))
}

/// Bounds allocation for an expression and the values and types it owns.
pub fn expression_allocation_bound(expr: &Expr) -> Result<usize> {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || expression_bound_at(expr))
}

fn expression_bound_at(expr: &Expr) -> Result<usize> {
    let bytes = match expr {
        Expr::Literal(value) => return step::typed_expression(value.retained_bytes()?).ok_or_else(oversized),
        Expr::Column { data_type, .. } | Expr::Parameter { data_type, .. } | Expr::Correlated { data_type, .. } =>
            return step::typed_expression(data_type.retained_bytes()?).ok_or_else(oversized),
        _ => expression_base(expr)?,
    };
    let bytes = expression_metadata(expr, bytes)?;
    expression_members(expr, bytes)
}

fn between_bound(operand: &Expr, low: &Expr, high: &Expr) -> Result<usize> {
    let value = expression_allocation_bound(operand)?;
    let bounds = add(expression_allocation_bound(low)?, expression_allocation_bound(high)?)?;
    add(2048, add(value, bounds)?)
}

fn expression_metadata(expr: &Expr, bytes: usize) -> Result<usize> {
    match expr {
        Expr::Cast { plan, .. } => add(bytes, step::typed_expression(plan.target.retained_bytes()?).ok_or_else(oversized)?),
        Expr::Field { name, data_type, .. } => {
            let name = step::expanded_bytes(name.len()).ok_or_else(oversized)?;
            add(bytes, add(name, step::owned_bytes(data_type.retained_bytes()?).ok_or_else(oversized)?)?)
        }
        Expr::Call { dispatch, return_type, .. } => {
            let name = step::expanded_bytes(dispatch.scalar_id().canonical_name().len()).ok_or_else(oversized)?;
            let ty = step::owned_bytes(return_type.retained_bytes()?).ok_or_else(oversized)?;
            add(bytes, add(name, ty)?)
        }
        _ => Ok(bytes),
    }
}

fn arguments_bound(bytes: usize, args: &[Expr]) -> Result<usize> {
    args.iter().try_fold(bytes, |total, arg| add(total, expression_allocation_bound(arg)?))
}

fn case_bound(mut bytes: usize, branches: &[(Expr, Expr)], otherwise: &Expr) -> Result<usize> {
    for (condition, value) in branches {
        bytes = add(bytes, add(expression_allocation_bound(condition)?, expression_allocation_bound(value)?)?)?;
    }
    add(bytes, expression_allocation_bound(otherwise)?)
}

fn expression_members(expr: &Expr, bytes: usize) -> Result<usize> {
    match expr {
        Expr::Call { args, .. } | Expr::Coalesce(args) | Expr::List(args) | Expr::In { values: args, .. } =>
            arguments_bound(bytes, args),
        Expr::Case { branches, otherwise } | Expr::SimpleCase { branches, otherwise, .. } =>
            case_bound(bytes, branches, otherwise),
        _ => expression_fields(expr, bytes),
    }
}

pub fn local_relation_allocation_bound(relation: &Relation) -> Result<usize> {
    let bytes = schema_allocation_bound(relation.schema())?;
    let total = match relation.node() {
        RelationNode::Scan(scan) => return scan_bound(bytes, scan),
        RelationNode::Values { rows } => rows.iter().try_fold(bytes, |sum, row| arguments_bound(sum, row))?,
        RelationNode::LiteralPages { pages } =>
            pages.iter().flatten().try_fold(bytes, |sum, row| arguments_bound(sum, row))?,
        _ => operator_expressions(bytes, relation)?,
    };
    relation_storage(total, relation.node())
}

fn operator_expressions(bytes: usize, relation: &Relation) -> Result<usize> {
    let mut total = Ok(bytes);
    relation.for_each_expression(|expr| {
        if let Ok(held) = &total {
            total = expression_allocation_bound(expr).and_then(|next| add(*held, next));
        }
    });
    total
}

fn relation_storage(bytes: usize, node: &RelationNode) -> Result<usize> {
    match node {
        RelationNode::LiteralPages { pages } => {
            let slots = step::page_slots(pages.capacity(), std::mem::size_of::<Vec<Vec<Expr>>>()).ok_or_else(oversized)?;
            pages.iter().try_fold(add(bytes, slots)?, |bytes, page| {
                let rows = step::page_slots(page.capacity(), std::mem::size_of::<Vec<Expr>>()).ok_or_else(oversized)?;
                add(bytes, rows)
            })
        }
        RelationNode::Aggregate { aggregates, .. } => aggregates.iter().try_fold(bytes, |bytes, aggregate| {
            add(bytes, step::expanded_bytes(aggregate.function.retained_bytes()?).ok_or_else(oversized)?)
        }),
        _ => relation_name_bytes(bytes, node),
    }
}

fn scan_bound(mut bytes: usize, scan: &crate::Scan) -> Result<usize> {
    for filter in [&scan.valid_time, &scan.system_time] {
        match filter {
            crate::TemporalFilter::At(at) => bytes = add(bytes, expression_allocation_bound(at)?)?,
            crate::TemporalFilter::FromTo { from, to } | crate::TemporalFilter::Between { from, to } => {
                bytes = add(bytes, expression_allocation_bound(from)?)?;
                bytes = add(bytes, expression_allocation_bound(to)?)?;
            }
            crate::TemporalFilter::Default | crate::TemporalFilter::All => {}
        }
    }
    scan_storage(arguments_bound(bytes, &scan.predicates)?, scan)
}

fn scan_storage(mut bytes: usize, scan: &crate::Scan) -> Result<usize> {
    for name in [&scan.table.name.database, &scan.table.name.table.schema, &scan.table.name.table.table] {
        bytes = add(bytes, step::expanded_bytes(name.len()).ok_or_else(oversized)?)?;
    }
    for (name, ty) in &scan.table.columns {
        let name = step::scan_column_name(name.len()).ok_or_else(oversized)?;
        bytes = add(bytes, add(name, step::owned_bytes(ty.retained_bytes()?).ok_or_else(oversized)?)?)?;
    }
    bytes = add(bytes, step::owned_bytes(scan.table.backfill_bytes()?).ok_or_else(oversized)?)?;
    if let Some(iids) = scan.access.points() {
        bytes = add(bytes, step::point_bytes(iids.len()).ok_or_else(oversized)?)?;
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

fn expression_base(expr: &Expr) -> Result<usize> {
    match expr {
        Expr::Binary { left, right, .. } | Expr::Subscript { expr: left, index: right, .. }
        | Expr::Like { expr: left, pattern: right, .. } =>
            add(add(2048, expression_allocation_bound(left)?)?, expression_allocation_bound(right)?),
        Expr::Between { operand, low, high, .. } => between_bound(operand, low, high),
        Expr::Unary { expr: first, .. } | Expr::Cast { expr: first, .. } | Expr::Field { expr: first, .. }
        | Expr::In { expr: first, .. } | Expr::SimpleCase { operand: first, .. } =>
            add(2048, expression_allocation_bound(first)?),
        _ => Ok(2048),
    }
}

fn expression_fields(expr: &Expr, bytes: usize) -> Result<usize> {
    match expr {
        Expr::Struct(fields) => fields.iter().try_fold(bytes, |bytes, (name, value)| {
            let name = step::expanded_bytes(name.len()).ok_or_else(oversized)?;
            add(bytes, add(name, expression_allocation_bound(value)?)?)
        }),
        Expr::RowCopy(fields) => fields.iter().try_fold(bytes, |bytes, field| add(bytes, field_bound(field)?)),
        _ => Ok(bytes),
    }
}

fn relation_name_bytes(bytes: usize, node: &RelationNode) -> Result<usize> {
    let len = match node {
        RelationNode::Rename { prefix, .. } => prefix.len(),
        RelationNode::Let { binding, .. } | RelationNode::Reference { binding } => binding.name.len(),
        _ => return Ok(bytes),
    };
    step::charge_name(bytes, len).ok_or_else(oversized)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn joined_field_bound_matches_the_materialized_schema() {
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
    let mut binder = crate::Binder::default();
    let ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let left = Schema::new(vec![binder.field("name", Some("people".into()), ty.clone()).unwrap()]).unwrap();
    let right = Schema::new(vec![binder.field("tags", None, LogicalType::list(ty)).unwrap()]).unwrap();
    let empty = Schema::default();
    for (a, b) in [(&empty, &empty), (&left, &empty), (&empty, &right), (&left, &right), (&right, &left)] {
        assert_eq!(a.appended_allocation_bound(b.fields()).unwrap(), schema_allocation_bound(&a.concat(b).unwrap()).unwrap());
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn name_charge_includes_the_base_and_refuses_overflow() {
    assert_eq!(step::charge_name(5, 3), Some(29));
    assert_eq!(step::charge_name(usize::MAX - 7, 1), None);
}
