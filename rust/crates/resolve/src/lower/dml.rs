//! A bound `plan::Dml` lowered to the rows of one table its row effects stage, and a bound `plan::Ddl` taken as bound
//! (pass E §3.6): `plan::Dml` and `plan::Ddl` are the one write vocabulary, so nothing restates them.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_plan::*;
use rtdb_value::{error::{Anomaly, Result}, id::Iid, logical::{LogicalType, ScalarType, TimeUnit}, value::Value};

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
}

/// The row effect each row of a [`RowWrite`] stages, and the shape its input has for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowKind {
    /// `input` exposes `_valid_from`, `_valid_to` and a `doc` struct carrying `_id`; the resolver keys each row by its
    /// `_id`. An update's put also exposes the field `read_at`, the iid each row it rewrites was read at: a row of a
    /// table placed by a column is keyed by its locality value as well as its `_id` (SHARD-v1 §7), so an update
    /// assigning it another locality value puts it at another iid, and the resolver deletes it at the one it left.
    Put { read_at: Option<ColumnId> },
    /// `input` exposes a `doc` struct carrying `_id`, and the `_valid_from` and `_valid_to` every row patches over; the
    /// resolver merges each document into the row it patches through [`patch`].
    Patch,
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
        _ => Err(Anomaly::incorrect("rtdb.sql/invalid-sql-tx-op", "Invalid SQL query sent as transaction operation")),
    }
}

fn instant_type() -> LogicalType { LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }) }
fn timestamp_literal(value: i64) -> Expr { Expr::Literal(Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }) }

fn lower_dml(dml: Dml) -> Result<Lowered> {
    let rows = |table, input, kind| Lowered::Rows(RowWrite { table, input, kind });
    Ok(match dml {
        Dml::Insert { table, input } => {
            if !input.schema().fields().iter().any(|field| field.name == "_id") { return Err(invalid("INSERT requires an _id column")); }
            rows(table, put(input)?, RowKind::Put { read_at: None })
        }
        Dml::Update { table, input, target_columns, assignments, .. } => {
            let mut allocator = allocator(&input)?;
            let old: BTreeMap<_, _> = input.schema().fields().iter().filter(|field| target_columns.contains(&field.id)).map(|field| (field.name.clone(), field.expression())).collect();
            let mut expressions = Vec::new();
            for field in input.schema().fields().iter().filter(|field| target_columns.contains(&field.id)) {
                if !assignments.iter().any(|(name, _)| name == &field.name) { expressions.push(NamedExpr { field: field.clone(), expr: field.expression() }); }
            }
            let mut evaluated = Vec::with_capacity(assignments.len());
            let mut differences = Vec::with_capacity(assignments.len());
            for (name, expression) in assignments {
                let field = allocator.field(name.clone(), None, expression.data_type())?;
                differences.push(Expr::unary(
                    UnaryOp::Not,
                    Expr::call(
                        rtdb_plan::ScalarId::StrictEq,
                        vec![field.expression(), old.get(&name).cloned().unwrap_or(Expr::Literal(Value::Null))],
                    )?,
                ));
                evaluated.push(NamedExpr { field: field.clone(), expr: expression });
                expressions.push(NamedExpr { field: field.clone(), expr: field.expression() });
            }
            let evaluated = if evaluated.is_empty() { input } else { Arc::new(input.extend(evaluated)?) };
            let differs = differences.into_iter().reduce(|left, right| Expr::binary(BinaryOp::Or, left, right)).unwrap_or(Expr::Literal(Value::Bool(false)));
            let changed = Arc::new(evaluated.filter(differs)?);
            let updated = Arc::new(changed.project(expressions)?);
            let (input, read_at) = update_put(updated)?;
            rows(table, input, RowKind::Put { read_at })
        }
        Dml::Delete { table, input, .. } => rows(table, select(input, &["_iid", "_valid_from", "_valid_to"])?, RowKind::Delete),
        Dml::Erase { table, input } => {
            let input = select(input, &["_iid"])?;
            rows(table, Arc::new(Relation::new(input.schema().clone(), RelationNode::Distinct { input })?), RowKind::Erase)
        }
        Dml::Assert { input, message } => Lowered::Assert { input, message },
        Dml::Patch { table, input, valid_time } => {
            let mut binder = allocator(&input)?;
            if !input.schema().fields().iter().any(|field| field.name == "_id") { return Err(invalid("PATCH requires _id")); }
            let (from, to) = patch_endpoints(valid_time)?;
            let doc = Expr::Struct(input.schema().fields().iter().map(|field| (field.name.clone(), field.expression())).collect());
            let expressions = [("doc", doc), ("_valid_from", instant_cast(from.to_expr(true))), ("_valid_to", instant_cast(to.to_expr(false)))].into_iter()
                .map(|(name, expr)| Ok(NamedExpr { field: binder.field(name, None, expr.data_type())?, expr })).collect::<Result<_>>()?;
            rows(table, Arc::new(input.project(expressions)?), RowKind::Patch)
        }
    })
}

/// The put a patch of `table` lowers to: each document of `input`, which exposes `_iid` and a non-null `doc` struct,
/// merged into the row it patches over `valid_time`, gaps included. A supplied IID set covers every row of that input.
/// The put carries no `_iid`: the resolver keys each row by the patched document's `_id`.
pub fn patch(table: QualifiedTable, input: Arc<Relation>, valid_time: TemporalFilter, iids: Option<BTreeSet<Iid>>, catalog: &dyn Catalog) -> Result<RowWrite> {
    let (from, to) = patch_endpoints(valid_time)?;
    let from_expr = from.to_expr(true);
    let to_expr = to.to_expr(false);
    let new_iid = input.schema().fields().iter().find(|field| field.name == "_iid").ok_or_else(|| invalid("PATCH input has no IID"))?.expression();
    let new_doc = input.schema().fields().iter().find(|field| field.name == "doc").ok_or_else(|| invalid("PATCH input has no document"))?.expression();
    let mut binder = allocator(&input)?;
    let binding = catalog.table(&table)?;
    let mut columns = binding.as_ref().map(|binding| binding.columns.clone()).unwrap_or_default();
    let content: Vec<_> = columns.keys().filter(|name| !["_iid", "_valid_from", "_valid_to", "_system_from", "_system_to"].contains(&name.as_str())).cloned().collect();
    columns.insert("_iid".into(), LogicalType::Scalar(ScalarType::FixedSizeBinary(16)));
    columns.insert("_valid_from".into(), instant_type());
    columns.insert("_valid_to".into(), instant_type().maybe());
    let fields = columns.into_iter().map(|(name, ty)| binder.field(name, None, ty)).collect::<Result<Vec<_>>>()?;
    let old = match binding {
        Some(table) => Arc::new(Relation::scan(Scan { table, columns: fields, valid_time: TemporalFilter::FromTo { from: from_expr.clone(), to: to_expr.clone() }, system_time: TemporalFilter::Default, clamp_valid_time: true, access: rtdb_plan::ScanAccess::from_points(iids), predicates: Vec::new(), nullness: Default::default(), })?),
        None => Arc::new(Relation::empty(Schema::new(fields)?)),
    };
    let find = |name: &str| old.schema().fields().iter().find(|field| field.name == name).map(Field::expression).ok_or_else(|| invalid("PATCH old column is absent"));
    let old_doc = Expr::Struct(content.into_iter().map(|name| Ok((name.clone(), find(&name)?))).collect::<Result<_>>()?);
    let old = Arc::new(old.clone().project([("_iid", find("_iid")?), ("_valid_from", find("_valid_from")?), ("_valid_to", find("_valid_to")?), ("doc", old_doc)].into_iter().map(|(name, expr)| Ok(NamedExpr { field: binder.field(name, None, expr.data_type())?, expr })).collect::<Result<_>>()?)?);
    let [old_iid, old_from, old_to, old_doc]: [Field; 4] = old.schema().fields().to_vec().try_into().map_err(|_| invalid("PATCH old shape"))?;
    let old = Arc::new(old.sort(vec![SortExpr { expr: old_iid.expression(), descending: false, nulls_first: false }, SortExpr { expr: old_from.expression(), descending: false, nulls_first: false }])?);
    let schema = Schema::new(old.schema().fields().iter().cloned().map(|mut field| { if field.id == old_doc.id { field.data_type = field.data_type.maybe(); } field }).collect())?;
    let old = Arc::new(Relation::new(schema, RelationNode::PatchGaps { input: old, iid: old_iid.id, valid_from: old_from.id, valid_to: old_to.id, document: old_doc.id, from, to })?);
    let schema = input.schema().concat(&old.schema().nullable()?)?;
    let joined = Arc::new(Relation::new(schema, RelationNode::Join { left: input, right: old, kind: JoinKind::Left, condition: Some(Expr::binary(BinaryOp::Eq, new_iid.clone(), old_iid.expression())) })?);
    let doc_args = vec![Expr::column(old_doc.id, old_doc.data_type.maybe()), new_doc];
    let doc = Expr::call(rtdb_plan::ScalarId::Patch, doc_args)?;
    let expressions = [("_valid_from", instant_cast(Expr::Coalesce(vec![old_from.expression(), from_expr]))), ("_valid_to", instant_cast(Expr::Coalesce(vec![old_to.expression(), to_expr]))), ("doc", doc)].into_iter().map(|(name, expr)| Ok(NamedExpr { field: binder.field(name, None, expr.data_type())?, expr })).collect::<Result<_>>()?;
    Ok(RowWrite { table, input: Arc::new(joined.project(expressions)?), kind: RowKind::Put { read_at: None } })
}

/// Builds typed [`PatchEndpoint`]s directly from the valid-time clause (Pass I §3.6, M23).
/// Rejects arbitrary expressions and non-datetime literals (`false`, strings, numbers) with
/// `rtdb.plan/patch-endpoint`.
fn patch_endpoints(valid_time: TemporalFilter) -> Result<(PatchEndpoint, PatchEndpoint)> {
    match valid_time {
        TemporalFilter::Default => Ok((PatchEndpoint::CurrentTime, PatchEndpoint::Default)),
        TemporalFilter::All => Ok((
            PatchEndpoint::at_timestamp(rtdb_value::timestamp::Timestamp(i64::MIN)),
            PatchEndpoint::at_timestamp(rtdb_value::timestamp::Timestamp(i64::MAX)),
        )),
        TemporalFilter::FromTo { from, to } => Ok((
            bind_patch_endpoint(from, i64::MIN)?,
            bind_patch_endpoint(to, i64::MAX)?,
        )),
        _ => Err(invalid("PATCH requires ALL or FROM/TO valid time")),
    }
}

fn bind_patch_endpoint(expression: Expr, unbounded: i64) -> Result<PatchEndpoint> {
    match expression {
        Expr::Literal(Value::Null) => Ok(PatchEndpoint::at_timestamp(rtdb_value::timestamp::Timestamp(unbounded))),
        Expr::Literal(value @ (Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) | Value::Timestamp { .. })) => {
            Ok(PatchEndpoint::At(rtdb_plan::PatchDateTime::from_value(&value)?))
        }
        Expr::Parameter { index, .. } => Ok(PatchEndpoint::parameter(index)),
        Expr::Call { dispatch, args, .. }
            if dispatch.scalar_id() == rtdb_plan::ScalarId::CurrentTimestamp && args.is_empty() =>
        {
            Ok(PatchEndpoint::CurrentTime)
        }
        Expr::Cast { expr, plan }
            if matches!(&plan.target, CastTarget::Timestamp { timezone: rtdb_plan::CastTimezone::Session | rtdb_plan::CastTimezone::Explicit(_), precision: None, .. })
                && matches!(expr.as_ref(), Expr::Call { dispatch, args, .. } if dispatch.scalar_id() == rtdb_plan::ScalarId::CurrentTimestamp && args.is_empty()) =>
        {
            Ok(PatchEndpoint::CurrentTime)
        }
        _ => Err(rtdb_value::error::Anomaly::incorrect(
            "rtdb.plan/patch-endpoint",
            "Patch gap endpoints require a datetime literal, parameter or current timestamp",
        )),
    }
}

/// The put of `input`'s rows: their valid time, defaulted, and their document.
fn put(input: Arc<Relation>) -> Result<Arc<Relation>> {
    let (put, _) = put_columns(input, false)?;
    Ok(put)
}

/// The put of an update's rows, which also keeps the `_iid` each row was read at as the field it names.
fn update_put(input: Arc<Relation>) -> Result<(Arc<Relation>, Option<ColumnId>)> {
    put_columns(input, true)
}

fn put_columns(input: Arc<Relation>, read_at: bool) -> Result<(Arc<Relation>, Option<ColumnId>)> {
    let mut allocator = allocator(&input)?;
    let find = |name: &str| input.schema().fields().iter().find(|field| field.name == name).map(Field::expression);
    let now = Expr::call(rtdb_plan::ScalarId::CurrentTimestamp, vec![])?;
    let from = instant_cast(Expr::Coalesce(vec![find("_valid_from").unwrap_or(Expr::Literal(Value::Null)), now]));
    let to = instant_cast(Expr::Coalesce(vec![find("_valid_to").unwrap_or(Expr::Literal(Value::Null)), timestamp_literal(i64::MAX)]));
    let fields = input.schema().fields().iter().filter(|field| !["_iid", "_valid_from", "_valid_to", "_system_from", "_system_to"].contains(&field.name.as_str())).cloned().collect();
    let mut expressions = [("_valid_from", from), ("_valid_to", to), ("doc", Expr::RowCopy(fields))].into_iter()
        .map(|(name, expr)| Ok(NamedExpr { field: allocator.field(name, None, expr.data_type())?, expr })).collect::<Result<Vec<_>>>()?;
    let read_at = match find("_iid").filter(|_| read_at) {
        Some(iid) => {
            let field = allocator.field("read_at", None, iid.data_type())?;
            let id = field.id;
            expressions.push(NamedExpr { field, expr: iid });
            Some(id)
        }
        None => None,
    };
    Ok((Arc::new(input.project(expressions)?), read_at))
}

fn instant_cast(expr: Expr) -> Expr { Expr::cast_target(expr, rtdb_plan::CastTarget::fixed(instant_type())) }
fn select(input: Arc<Relation>, names: &[&str]) -> Result<Arc<Relation>> {
    let expressions = names.iter().map(|name| {
        let field = input.schema().fields().iter().find(|field| field.name == *name).ok_or_else(|| invalid(format!("A row statement's input has no {name}")))?;
        Ok(NamedExpr { field: field.clone().unqualified(), expr: field.expression() })
    }).collect::<Result<_>>()?;
    Ok(Arc::new(input.project(expressions)?))
}
fn allocator(input: &Relation) -> Result<Binder> {
    Binder::after(input.schema())
}
fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("rtdb.sql/sql-error", message) }
