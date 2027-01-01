//! A bound `plan::Dml` lowered to the rows of one table its row effects stage, and a bound `plan::Ddl` taken as bound
//! (pass E §3.6): `plan::Dml` and `plan::Ddl` are the one write vocabulary, so nothing restates them.
#[path = "dml_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod dml_w50_step;

#[path = "dml_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod dml_step;
use dml_step as step;

use std::collections::BTreeSet;
use std::sync::Arc;

use rtdb_schema_vocab::SystemColumn;
use rtdb_plan::*;
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::{LogicalType, ScalarType, TimeUnit}, value::Value}};

/// A bound statement lowered toward its effects: the rows one row statement stages in one table, an assertion over a
/// relation, or a catalog change as bound.
#[derive(Clone, Debug)]
pub enum Lowered {
    Rows(RowWrite),
    Assert { input: Arc<Relation>, message: Option<String> },
    Catalog(Ddl),
}

/// The rows a row statement stages in `table`, one per row `input` yields, each as a `kind` row effect.
#[derive(Clone, Debug)]
pub struct RowWrite {
    pub table: QualifiedTable,
    pub input: Arc<Relation>,
    pub kind: RowKind,
    pub returning: Option<Schema>,
}

/// The row effect each row of a [`RowWrite`] stages, and the shape its input has for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowKind {
    /// `input` exposes `_valid_from`, `_valid_to` and a `doc` struct carrying `_id`; the resolver keys each row by its
    /// `_id`. An update's put also exposes the field `read_at`, the iid each row it rewrites was read at: a row of a
    /// table placed by a column is keyed by its locality value as well as its `_id` (SHARD-v1 §7), so an update
    /// assigning it another locality value puts it at another iid, and the resolver deletes it at the one it left.
    Put { read_at: Option<ColumnId> },
    /// `input` exposes a `doc` struct carrying `_id`, and the `_valid_from` and `_valid_to` every row patches over; the
    /// resolver merges each document into the row it patches through [`patch`], with only the fields that `records` names
    /// for the document's row.
    Patch { records: Arc<[RecordFields]> },
    /// `input` exposes `_iid`, `_valid_from` and `_valid_to`.
    Delete,
    /// `input` exposes each distinct `_iid` once.
    Erase,
}

/// Lowers a bound transaction statement: a row statement to its rows, a catalog statement as bound.
pub fn statement(statement: Statement) -> Result<Lowered> {
    match statement {
        Statement::Dml(dml) => lower_dml(dml),
        Statement::Ddl(ddl) => Ok(Lowered::Catalog(ddl)),
        _ => Err(Anomaly::from_code(crate::errors::INVALID_SQL_TX_OP, "Invalid SQL query sent as transaction operation")),
    }
}

fn instant_type() -> LogicalType { LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }) }
fn timestamp_literal(value: i64) -> Expr { Expr::Literal(Value::instant(value, TimeUnit::Microsecond, "UTC")) }

fn lower_dml(dml: Dml) -> Result<Lowered> {
    let rows = |table, input, kind, returning| Lowered::Rows(RowWrite { table, input, kind, returning });
    Ok(match dml {
        Dml::Insert { table, input, returning } => {
            let (input, _) = put_columns(input, false, returning.as_ref())?;
            rows(table, input, RowKind::Put { read_at: None }, returning.map(|output| output.schema))
        }
        Dml::Update { table, input, returning, .. } => {
            let (input, read_at) = put_columns(input, true, returning.as_ref())?;
            rows(table, input, RowKind::Put { read_at }, returning.map(|output| output.schema))
        }
        Dml::Delete { table, input, returning, .. } => {
            let input = select(input, &["_iid", "_valid_from", "_valid_to"], returning.as_ref())?;
            rows(table, input, RowKind::Delete, returning.map(|output| output.schema))
        }
        Dml::Erase { table, input } => {
            let input = select(input, &["_iid"], None)?;
            rows(table, Arc::new(Relation::new(input.schema().clone(), RelationNode::Distinct { input })?), RowKind::Erase, None)
        }
        Dml::Assert { input, message } => Lowered::Assert { input, message },
        Dml::Patch { table, input, valid_time, records } => {
            let mut binder = allocator(&input)?;
            if !input.schema().fields().iter().any(|field| field.name == "_id") { return Err(invalid("PATCH requires _id")); }
            let (from, to) = patch_endpoints(valid_time)?;
            let doc = Expr::Struct(input.schema().fields().iter().map(|field| (field.name.clone(), field.expression())).collect());
            let expressions = [("doc", doc), ("_valid_from", instant_cast(from.to_expr(true)?)), ("_valid_to", instant_cast(to.to_expr(false)?))].into_iter()
                .map(|(name, expr)| Ok(NamedExpr { field: binder.field(name, None, expr.data_type())?, expr })).collect::<Result<_>>()?;
            rows(table, Arc::new(input.project(expressions)?), RowKind::Patch { records: records.into() }, None)
        }
    })
}

/// The put a patch of `table` lowers to: each document of `input`, which exposes `_iid` and a non-null `doc` struct,
/// merged into the row it patches over `valid_time`, gaps included. A supplied IID set covers every row of that input.
/// The put carries no `_iid`: the resolver keys each row by the patched document's `_id`.
pub fn patch(table: QualifiedTable, input: Arc<Relation>, valid_time: TemporalFilter, iids: Option<BTreeSet<Iid>>, catalog: &dyn Catalog) -> Result<RowWrite> {
    let (from, to) = patch_endpoints(valid_time)?;
    let from_expr = from.to_expr(true)?;
    let to_expr = to.to_expr(false)?;
    let new_iid = input.schema().fields().iter().find(|field| field.name == "_iid").ok_or_else(|| invalid("PATCH input has no IID"))?.expression();
    let new_doc = input.schema().fields().iter().find(|field| field.name == "doc").ok_or_else(|| invalid("PATCH input has no document"))?.expression();
    let mut binder = allocator(&input)?;
    let old = old_patch_rows(&table, catalog, &mut binder, iids, &from_expr, &to_expr)?;
    let [old_iid, old_from, old_to, old_doc]: [Field; 4] = old.schema().fields().to_vec().try_into().map_err(|_| invalid("PATCH old shape"))?;
    let old = Arc::new(old.sort(step::gap_order(old_iid.expression(), old_from.expression())
        .into_iter().map(|expr| SortExpr { expr, descending: false, nulls_first: false }).collect())?);
    let schema = Schema::new(old.schema().fields().iter().cloned().map(|mut field| { if step::gap_document(field.id.0, old_doc.id.0) { field.data_type = field.data_type.maybe(); } field }).collect())?;
    let old = Arc::new(Relation::new(schema, RelationNode::PatchGaps { input: old, iid: old_iid.id, valid_from: old_from.id, valid_to: old_to.id, document: old_doc.id, from, to })?);
    let schema = input.schema().concat(&old.schema().nullable()?)?;
    let joined = Arc::new(Relation::new(schema, RelationNode::Join { left: input, right: old, kind: JoinKind::Left, condition: Some(Expr::binary(BinaryOp::Eq, new_iid.clone(), old_iid.expression())) })?);
    let doc_args = Vec::from(step::patch_arguments(Expr::column(old_doc.id, old_doc.data_type.maybe()), new_doc));
    let doc = Expr::call(rtdb_plan::ScalarId::Patch, doc_args)?;
    let expressions = [("_valid_from", instant_cast(Expr::Coalesce(vec![old_from.expression(), from_expr]))), ("_valid_to", instant_cast(Expr::Coalesce(vec![old_to.expression(), to_expr]))), ("doc", doc)].into_iter().map(|(name, expr)| Ok(NamedExpr { field: binder.field(name, None, expr.data_type())?, expr })).collect::<Result<_>>()?;
    Ok(RowWrite { table, input: Arc::new(joined.project(expressions)?), kind: RowKind::Put { read_at: None }, returning: None })
}

fn old_patch_rows(
    table: &QualifiedTable, catalog: &dyn Catalog, binder: &mut Binder,
    iids: Option<BTreeSet<Iid>>, from_expr: &Expr, to_expr: &Expr,
) -> Result<Arc<Relation>> {
    let binding = catalog.table(table)?;
    let mut columns = match &binding { Some(table) => table.columns.clone(), None => Default::default() };
    columns.retain(|name, _| step::content_column(SystemColumn::from_name(name).map(|column| column == SystemColumn::Id)));
    let content: Vec<_> = columns.keys().cloned().collect();
    columns.insert("_iid".into(), LogicalType::Scalar(ScalarType::FixedSizeBinary(16)));
    columns.insert("_valid_from".into(), instant_type());
    columns.insert("_valid_to".into(), instant_type().maybe());
    let fields = columns.into_iter().map(|(name, ty)| binder.field(name, None, ty)).collect::<Result<Vec<_>>>()?;
    let old = match binding {
        Some(table) => Arc::new(Relation::scan(Scan { table, columns: fields, valid_time: TemporalFilter::FromTo { from: Box::new(from_expr.clone()), to: Box::new(to_expr.clone()) }, system_time: TemporalFilter::Default, clamp_valid_time: true, access: rtdb_plan::ScanAccess::from_points(iids), predicates: Vec::new(), nullness: Default::default(), includes_expired: false, })?),
        None => Arc::new(Relation::empty(Schema::new(fields)?)),
    };
    let find = |name: &str| write_field(&old, name, None).map(Field::expression).ok_or_else(|| invalid("PATCH old column is absent"));
    let old_doc = Expr::Struct(content.into_iter().map(|name| Ok((name.clone(), find(&name)?))).collect::<Result<_>>()?);
    let old = Arc::new(old.clone().project([("_iid", find("_iid")?), ("_valid_from", find("_valid_from")?), ("_valid_to", find("_valid_to")?), ("doc", old_doc)].into_iter().map(|(name, expr)| Ok(NamedExpr { field: binder.field(name, None, expr.data_type())?, expr })).collect::<Result<_>>()?)?);
    Ok(old)
}

/// Builds typed [`PatchEndpoint`]s directly from the valid-time clause (Pass I §3.6, M23).
/// Rejects arbitrary expressions and non-datetime literals (`false`, strings, numbers) with
/// `rtdb.plan/patch-endpoint`.
fn patch_endpoints(valid_time: TemporalFilter) -> Result<(PatchEndpoint, PatchEndpoint)> {
    match valid_time {
        TemporalFilter::Default => Ok((PatchEndpoint::CurrentTime, PatchEndpoint::Default)),
        TemporalFilter::All => Ok((
            PatchEndpoint::at_timestamp(rtdb_value::timestamp::Timestamp(step::unbounded(true))),
            PatchEndpoint::at_timestamp(rtdb_value::timestamp::Timestamp(step::unbounded(false))),
        )),
        TemporalFilter::FromTo { from, to } => Ok((
            bind_patch_endpoint(*from, step::unbounded(true))?,
            bind_patch_endpoint(*to, step::unbounded(false))?,
        )),
        _ => Err(invalid("PATCH requires ALL or FROM/TO valid time")),
    }
}

fn bind_patch_endpoint(expression: Expr, unbounded: i64) -> Result<PatchEndpoint> {
    match expression {
        Expr::Literal(value) => literal_endpoint(value, unbounded),
        Expr::Parameter { index, .. } => Ok(PatchEndpoint::parameter(index)),
        other => clock_endpoint(&other),
    }
}

fn literal_endpoint(value: Value, unbounded: i64) -> Result<PatchEndpoint> {
    match value {
        Value::Null => Ok(PatchEndpoint::at_timestamp(rtdb_value::timestamp::Timestamp(unbounded))),
        value => rtdb_plan::PatchDateTime::from_value(&value).map(PatchEndpoint::At),
    }
}

fn clock_endpoint(expression: &Expr) -> Result<PatchEndpoint> {
    let current = match expression {
        Expr::Call { dispatch, args, .. } => step::current_call(dispatch.scalar_id() == ScalarId::CurrentTimestamp, args.len()),
        Expr::Cast { expr, plan } => current_cast(&plan.target, expr),
        _ => false,
    };
    if current { return Ok(PatchEndpoint::CurrentTime); }
    Err(Anomaly::from_code(rtdb_plan::errors::PATCH_ENDPOINT, "Patch gap endpoints require a datetime literal, parameter or current timestamp"))
}

fn current_cast(target: &CastTarget, expr: &Expr) -> bool {
    let CastTarget::Timestamp { timezone, precision, .. } = target else { return false };
    let Expr::Call { dispatch, args, .. } = expr else { return false };
    step::current_cast(
        matches!(timezone, CastTimezone::Session | CastTimezone::Explicit(_)),
        precision.is_some(),
        step::current_call(dispatch.scalar_id() == ScalarId::CurrentTimestamp, args.len()),
    )
}

/// The put of the row image, including an update's read IID and the fields returned to a caller.
fn put_columns(input: Arc<Relation>, read_at: bool, returning: Option<&Returning>) -> Result<(Arc<Relation>, Option<ColumnId>)> {
    let mut allocator = allocator(&input)?;
    let find = |name: &str| write_field(&input, name, returning).map(Field::expression);
    let (from, to) = put_bounds(&find)?;
    let fields = input.schema().fields().iter().filter(|field| {
        let temporal_or_key = ["_iid", "_valid_from", "_valid_to", "_system_from", "_system_to", "_valid_time", "_system_time"].contains(&field.name.as_str());
        step::document_field(is_write_column(field, returning), temporal_or_key)
    }).cloned().collect();
    let mut expressions = [("_valid_from", from), ("_valid_to", to), ("doc", Expr::RowCopy(fields))].into_iter()
        .map(|(name, expr)| Ok(NamedExpr { field: allocator.field(name, None, expr.data_type())?, expr })).collect::<Result<Vec<_>>>()?;
    let read_at = match dml_w50_step::read_iid(read_at, find("_iid")) {
        Some(iid) => {
            let field = allocator.field("read_at", None, iid.data_type())?;
            let id = field.id;
            expressions.push(NamedExpr { field, expr: iid });
            Some(id)
        }
        None => None,
    };
    expressions.extend(returned_expressions(returning));
    Ok((Arc::new(input.project(expressions)?), read_at))
}

fn put_bounds(find: impl Fn(&str) -> Option<Expr>) -> Result<(Expr, Expr)> {
    let now = Expr::call(rtdb_plan::ScalarId::CurrentTimestamp, vec![])?;
    let from = instant_cast(Expr::Coalesce(vec![find("_valid_from").unwrap_or(Expr::Literal(Value::Null)), now]));
    let to = instant_cast(Expr::Coalesce(vec![find("_valid_to").unwrap_or(Expr::Literal(Value::Null)), timestamp_literal(i64::MAX)]));
    Ok((from, to))
}

fn instant_cast(expr: Expr) -> Expr { Expr::cast_target(expr, rtdb_plan::CastTarget::fixed(instant_type())) }
fn select(input: Arc<Relation>, names: &[&str], returning: Option<&Returning>) -> Result<Arc<Relation>> {
    let mut expressions = names.iter().map(|name| {
        let field = write_field(&input, name, returning).ok_or_else(|| invalid(format!("A row statement's input has no {name}")))?;
        Ok(NamedExpr { field: field.clone().unqualified(), expr: field.expression() })
    }).collect::<Result<Vec<_>>>()?;
    expressions.extend(returned_expressions(returning));
    Ok(Arc::new(input.project(expressions)?))
}

fn write_field<'a>(input: &'a Relation, name: &str, returning: Option<&Returning>) -> Option<&'a Field> {
    input.schema().fields().iter().find(|field| step::selected(field.name == name, is_write_column(field, returning)))
}

fn is_write_column(field: &Field, returning: Option<&Returning>) -> bool {
    returning.is_none_or(|output| output.source_columns.contains(&field.id))
}

fn returned_expressions(returning: Option<&Returning>) -> impl Iterator<Item = NamedExpr> + '_ {
    returning.into_iter().flat_map(|output| output.schema.fields()).map(|field| NamedExpr {
        field: field.clone(), expr: field.expression(),
    })
}

fn allocator(input: &Relation) -> Result<Binder> {
    Binder::after(input.schema())
}
fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, message) }
