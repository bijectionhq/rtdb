use std::sync::Arc;

use rtdb_columnar::EntityIdRef;
use rtdb_plan::{Catalog, ColumnId, Expr, Field, QualifiedTable, Relation, Scan, TemporalFilter};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, RangeRelation, TableRef}, time::Interval, logical::TimeUnit, timestamp::Timestamp, position::TransactionKey, value::Value};

use crate::{PreparedQuery, QueryContext, QueryCursor};

fn owned_row_event_position(batch: &arrow_array::RecordBatch, row: usize) -> Result<rtdb_value::time::EventPosition> {
    use arrow_array::{Array, BinaryArray};

    let invalid = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/event-position",
        "The owned point has no original assertion position");
    let column = batch.column_by_name(rtdb_value::time::RANGE_EVENT_POSITION_COLUMN)
        .and_then(|column| column.as_any().downcast_ref::<BinaryArray>())
        .filter(|column| row < column.len() && column.is_valid(row)).ok_or_else(invalid)?;
    let position = rtdb_value::time::EventPosition::from_bytes(column.value(row).try_into().map_err(|_| invalid())?);
    if position.transaction.0 < 0 { return Err(invalid()); }
    Ok(position)
}

/// The iids of a table, under the key of the default database it lives in.
fn evidence_iids(context: &QueryContext, table: &TableRef) -> Result<rtdb_keys::lineage::TableIids> {
    context.catalog.database(context.catalog.default_database())?.iids(table)
}

pub(crate) async fn open_evidence_point(
    context: Arc<QueryContext>, table: TableRef, id: &EntityId, valid: Option<Interval>, fields: &[&str],
) -> Result<Option<QueryCursor>> {
    let locator = evidence_iids(&context, &table)?.of(id);
    let name = QualifiedTable { database: context.catalog.default_database().to_owned(), table };
    let context = context.for_evidence_table(name.clone());
    let Some(table) = context.catalog.table(&name)? else { return Ok(None); };
    let fields = fields.iter().copied().chain(
        ["_id", "_system_from"].into_iter().filter(|name| !fields.contains(name))
    );
    let columns = fields.enumerate().map(|(index, name)| Field {
        id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false,
        unnamed: false, data_type: table.scan_column_type(name),
    }).collect();
    let timestamp = |time: Timestamp| Expr::Literal(Value::Timestamp {
        value: time.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()),
    });
    let valid_time = valid.map_or(TemporalFilter::Default, |valid| TemporalFilter::FromTo {
        from: timestamp(valid.lower()), to: timestamp(valid.upper()),
    });
    let scan = Arc::new(Relation::scan(Scan {
        table, columns, valid_time, system_time: TemporalFilter::Default, clamp_valid_time: false,
        access: rtdb_plan::ScanAccess::from_points(Some([locator].into())), predicates: Vec::new(), nullness: Default::default(),
    })?);
    let query = PreparedQuery::new_in(scan, &context.memory)?;
    query.execute(context, Vec::new()).await.map(Some)
}

fn typed_owned_cell(cell: rtdb_columnar::ArrowCell<'_>) -> Option<rtdb_columnar::ArrowCell<'_>> {
    let selected = cell.physical().ok()?;
    if cell.field.data_type() != selected.field.data_type() {
        let logical = rtdb_columnar::from_field(cell.field).ok()?;
        let canonical = rtdb_columnar::to_field(cell.field.name(), &logical).ok()?;
        if canonical.data_type() != cell.field.data_type() { return None; }
    }
    Some(selected)
}

#[doc(hidden)]
fn owned_micros(cell: rtdb_columnar::ArrowCell<'_>) -> Option<Timestamp> {
    use arrow_array::{Array, TimestampMicrosecondArray};
    let cell = typed_owned_cell(cell)?;
    if cell.field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) { return None; }
    let array = cell.array.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
    array.is_valid(cell.row).then(|| Timestamp(array.value(cell.row)))
}

/// Interprets the winning revision only after checking the complete stored identity.
pub(crate) fn evidence_row_revision(
    batch: &arrow_array::RecordBatch,
    row: usize,
    expected_id: &rtdb_value::id::EntityId,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Timestamp> {
    owned_row_revision_for(batch, row, EntityIdRef::from(expected_id), memory)
}

#[doc(hidden)]
fn owned_row_revision_for(
    batch: &arrow_array::RecordBatch, row: usize, expected_id: EntityIdRef<'_>,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Timestamp> {
    owned_row_revision_with_identity(batch, row, expected_id, memory)
}

fn owned_row_revision_with_identity(
    batch: &arrow_array::RecordBatch, row: usize, expected_id: EntityIdRef<'_>,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Timestamp> {
    let schema = batch.schema_ref();
    let cell = rtdb_columnar::ArrowCell::named(batch, "_id", row)
        .ok_or_else(|| Anomaly::fault("rtdb.owned/row-identity", "Range evidence omitted its identity column"))?;
    let bound = rtdb_columnar::estimate_read_value_bytes(cell.field, cell.array, cell.row)?;
    let _scratch = memory.reserve(bound.checked_add(4096)
        .ok_or_else(|| Anomaly::fault("rtdb.owned/row-identity", "Owned identity allocation overflow"))?)?;
    let typed = typed_owned_cell(cell)
        .and_then(|cell| rtdb_columnar::read_owned_entity_id(cell.field, cell.array, cell.row).ok());
    let matches = match typed {
        Some(id) => id == expected_id,
        None => EntityIdRef::from(&rtdb_columnar::read_value(cell.field, cell.array, cell.row)?.owned_entity_id()?) == expected_id,
    };
    if !matches {
        return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Conflict, "rtdb.owned/iid-collision", "Evidence row locator resolves to a different complete identity"));
    }
    let (revision_column, revision_field) = schema.column_with_name("_system_from")
        .ok_or_else(|| Anomaly::fault("rtdb.owned/row-revision", "Evidence read omitted its revision column"))?;
    let array = batch.column(revision_column).as_ref();
    if let Some(revision) = owned_micros(rtdb_columnar::ArrowCell { field: revision_field, array, row }) {
        return Ok(revision);
    }
    match rtdb_columnar::read_value(revision_field, array, row)? {
        Value::Timestamp { value, unit: TimeUnit::Microsecond, .. } => Ok(Timestamp(value)),
        _ => Err(Anomaly::fault("rtdb.owned/row-revision", "Evidence row revision is not a microsecond timestamp")),
    }
}

/// The ordinal the definition version `key` was given when its row was applied, in the registry the read's cut holds.
pub fn definition_ordinal(context: &QueryContext, key: &rtdb_fold_persisted::table_catalog::DefinitionKey) -> Result<Option<u32>> {
    let database = context.catalog.database(context.catalog.default_database())?;
    Ok(database.partitions().iter().find_map(|snapshot| snapshot.table_catalog().definition_ordinal(key)))
}

pub async fn open_native_spatial_builds(context: Arc<QueryContext>, id: Option<&str>) -> Result<Option<QueryCursor>> {
    let catalog = TableRef::new("xt", rtdb_fold_persisted::ranked_build::SPATIAL_BUILD_CATALOG);
    open_private_catalog(context, catalog, &[
        "_id", "index_name", "schema_name", "table_name", "columns", "version", "geometry_encoding",
    ], id.map(|id| EntityId::String(id.into()))).await
}

async fn open_private_catalog(
    context: Arc<QueryContext>, catalog: TableRef, fields: &[&str], id: Option<EntityId>,
) -> Result<Option<QueryCursor>> {
    let iid = id.map(|id| evidence_iids(&context, &catalog).map(|iids| iids.of(&id))).transpose()?;
    let name = QualifiedTable { database: context.catalog.default_database().to_owned(), table: catalog };
    let Some(table) = context.catalog.table(&name)? else { return Ok(None); };
    let columns = fields.iter().copied().enumerate().map(|(index, name)| Field {
            id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false,
            unnamed: false, data_type: table.scan_column_type(name),
        }).collect();
    let scan = Arc::new(Relation::scan(Scan {
        table, columns, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
        clamp_valid_time: false, access: rtdb_plan::ScanAccess::from_points(iid.map(|iid| [iid].into())),
        predicates: Vec::new(), nullness: Default::default(),
    })?);
    let query = PreparedQuery::new_in(scan, &context.memory)?;
    query.execute(context, Vec::new()).await.map(Some)
}

pub struct OwnedChangeEntry {
    pub publication: TransactionKey,
    pub through_events: i64,
    pub value: Value,
    pub retained: Arc<rtdb_budget::memory::MemoryReservation>,
}

pub async fn read_owned_fixed_range_rule(
    context: Arc<QueryContext>, owner: &str, relation: &RangeRelation,
) -> Result<Option<rtdb_fold_persisted::range_evidence::FixedRangeRule>> {
    let id = EntityId::String("rule".into());
    let memory = Arc::clone(&context.memory);
    let Some(mut cursor) = open_evidence_point(
        context, relation.fixed_range_table(owner), &id, None, &["fixed_rule"],
    ).await? else { return Ok(None); };
    let mut rule = None;
    while let Some(batch) = cursor.next_batch().await? {
        let batch = batch.batch();
        for row in 0..batch.num_rows() {
            if rule.is_some() { return Err(rtdb_fold_core::change_feed_uncovered()); }
            let (column, field) = batch.schema_ref().column_with_name("fixed_rule")
                .ok_or_else(rtdb_fold_core::change_feed_uncovered)?;
            let values = batch.column(column).as_ref();
            let bytes = rtdb_columnar::estimate_read_value_bytes(field, values, row)?;
            let _scratch = memory.reserve(bytes.checked_mul(2).and_then(|n| n.checked_add(1024))
                .ok_or_else(rtdb_fold_core::change_feed_uncovered)?)?;
            evidence_row_revision(batch, row, &id, &memory)?;
            rule = Some(rtdb_fold_persisted::range_evidence::FixedRangeRule::from_value(&rtdb_columnar::read_value(field, values, row)?)?);
        }
    }
    Ok(rule)
}

pub async fn read_owned_change_entry(
    context: Arc<QueryContext>, owner: &str, relation: &RangeRelation, revision: i64,
) -> Result<OwnedChangeEntry> {
    try_read_owned_change_entry(context, owner, relation, revision).await?
        .ok_or_else(rtdb_fold_core::change_feed_uncovered)
}

pub async fn try_read_owned_change_entry(
    context: Arc<QueryContext>, owner: &str, relation: &RangeRelation, revision: i64,
) -> Result<Option<OwnedChangeEntry>> {
    read_owned_log_cell(context, owner, relation, revision, "entry").await
}

pub async fn read_owned_fixed_range_changes(
    context: Arc<QueryContext>, owner: &str, relation: &RangeRelation, revision: i64,
) -> Result<OwnedChangeEntry> {
    read_owned_log_cell(context, owner, relation, revision, "fixed_assertion_keys").await?
        .ok_or_else(rtdb_fold_core::change_feed_uncovered)
}

async fn read_owned_log_cell(
    context: Arc<QueryContext>, owner: &str, relation: &RangeRelation, revision: i64, cell: &str,
) -> Result<Option<OwnedChangeEntry>> {
    let id = EntityId::Integer(revision);
    let memory = Arc::clone(&context.memory);
    let db_log = relation.change_log(owner);
    let Some(mut cursor) = open_evidence_point(context, db_log, &id, None, &[cell, "through_events", rtdb_value::time::RANGE_EVENT_POSITION_COLUMN]).await? else {
        return Ok(None);
    };
    let mut entry = None;
    while let Some(batch) = cursor.next_batch().await? {
        let batch = batch.batch();
        for row in 0..batch.num_rows() {
            if entry.is_some() { return Ok(None); }
            let system_time = evidence_row_revision(batch, row, &id, &memory)?;
            let position = owned_row_event_position(batch, row)?;
            let Some((frontier_column, frontier_field)) = batch.schema_ref().column_with_name("through_events") else {
                return Ok(None);
            };
            let Value::I64(through) = rtdb_columnar::read_value(frontier_field, batch.column(frontier_column).as_ref(), row)?
                else { return Ok(None); };
            if through < 0 { return Ok(None); }
            let Some((index, field)) = batch.schema_ref().column_with_name(cell) else { return Ok(None); };
            let values = batch.column(index).as_ref();
            let size = rtdb_columnar::estimate_read_value_bytes(field, values, row)?;
            let Some(bytes) = size.checked_mul(2).and_then(|bytes| bytes.checked_add(4096)) else { return Ok(None); };
            let retained = memory.reserve(bytes)?;
            entry = Some(OwnedChangeEntry {
                publication: TransactionKey { tx_id: position.transaction, system_time },
                through_events: through, value: rtdb_columnar::read_value(field, values, row)?, retained,
            });
        }
    }
    Ok(entry)
}
