//! The operations a session transaction's resolved writes stand for, decided by the database's writer as one
//! [`Transact`](rtdb_tx::transact::Transact) like any other.

use rtdb_fold_persisted::snapshot::Snapshot;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_fold_persisted::live::{StagedWrite, TableWrite};
use rtdb_fold_persisted::live::RowSource;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, Iid, TableRef}, logical::LogicalType, time::Interval, ordered::StructFields, timestamp::Timestamp, value::Value},
    rtdb_fold_persisted::valid_time::{ValidTime, ValidTimeBound},
};

use rtdb_fold_persisted::meta::{IndexDefinition, RankedIndexDefinition, RankedIndexKind};
use rtdb_tx::{
    transact::{Cell, Declaration, Op, PlacedEntity, Row},
    transaction_api::submission::is_reserved_write_schema,
};

/// The schema a write's declared columns declare. Every row names its `_id`, so the schema's key is the declared type
/// without its null leg: SQL's `CREATE TABLE … (_id BIGINT …)` binds every column nullable, `_id` included.
fn declared_schema(columns: &StructFields<LogicalType>) -> StructFields<LogicalType> {
    let mut columns = columns.clone();
    if let Some(LogicalType::Maybe(key)) = columns.get("_id") {
        let key = (**key).clone();
        columns.insert("_id".to_owned(), key);
    }
    columns
}

/// The entities whose deletes or erases `staged` names by iid alone, by table: the caller names them by id.
/// An entity the same write puts is named by its document.
pub(super) fn unnamed_entities(staged: &StagedWrite) -> Result<BTreeMap<TableRef, BTreeSet<Iid>>> {
    let mut unnamed = BTreeMap::new();
    for (table, write) in staged.tables() {
        if is_reserved_write_schema(&table.schema) && !is_index_catalog(table) { continue; }
        let events = table_events(write)?;
        let named = put_ids(&events)?;
        let iids: BTreeSet<Iid> = events.iter()
            .filter(|event| !matches!(event.operation, StoredOperation::Put(_)) && !named.contains_key(&event.iid))
            .map(|event| event.iid).collect();
        if !iids.is_empty() { unnamed.insert(table.clone(), iids); }
    }
    Ok(unnamed)
}

/// The operations of `staged` in its order within each table, with the ids `ids` holds for the entities
/// [`unnamed_entities`] listed. A valid-time bound at the write's system time is relative to the writer's.
/// A put to an `xt` index catalog stands for that index's declaration, and a delete from one for dropping the index from
/// the table `index_table` names.
/// A delete or an erase of an entity `localities` holds a locality value for, a row of a table placed by another column
/// (SHARD-v1 §7), names it by `_id` and that value in an [`Op::DeletePlaced`] or an [`Op::ErasePlaced`], so the writer
/// deletes or erases it at its place. A delete of a row the same write puts is named by `_id` alone: the writer keys it
/// where the put keyed it.
pub(super) fn session_ops(
    staged: &StagedWrite, ids: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>, localities: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>,
    index_table: impl Fn(&str) -> Option<TableRef>,
) -> Result<Vec<Op>> {
    let resolved_at = staged.tx_key().system_time;
    let mut ops = Vec::new();
    for (table, write) in staged.tables() {
        let events = table_events(write)?;
        let named = put_ids(&events)?;
        let id_of = |iid: &Iid| named.get(iid).or_else(|| ids.get(table).and_then(|ids| ids.get(iid))).cloned()
            .ok_or_else(|| Anomaly::fault("rtdb.multi/session-identity", format!("A write to {table} names an entity by its iid alone")));
        if is_reserved_write_schema(&table.schema) {
            for event in &events {
                ops.push(match &event.operation {
                    StoredOperation::Delete if is_index_catalog(table) => {
                        let EntityId::String(name) = id_of(&event.iid)? else { return Err(catalog_row(table)) };
                        let target = index_table(&name).ok_or_else(|| Anomaly::new(AnomalyCategory::NotFound, "xtdb/index-not-found", format!("Index {name} does not exist")))?;
                        Op::Declare { table: target, change: Declaration::DropIndex(name) }
                    }
                    _ => index_declaration(table, event)?,
                });
            }
            continue;
        }
        if !write.placement().is_home() {
            ops.push(Op::Declare { table: table.clone(), change: Declaration::Place(write.placement().clone()) });
        }
        if !write.declared_columns().is_empty() {
            ops.push(Op::Declare { table: table.clone(), change: Declaration::Schema(declared_schema(write.declared_columns())) });
        }
        for event in events {
            match event.operation {
                StoredOperation::Put(document) => {
                    let id = id_of(&event.iid)?;
                    let valid = valid_time(event.valid_time, resolved_at)?;
                    let cells = document.into_iter().filter(|(name, value)| name != "_id" && !matches!(value, Value::Undefined))
                        .map(|(name, value)| (name, Cell::Value(value))).collect();
                    let row = Row { id, valid: Some(valid), cells, custody_group: None, protected_columns: Vec::new(), custody_payload: None };
                    match ops.last_mut() {
                        Some(Op::Put { table: last, rows, if_absent: false }) if last == table => rows.push(row),
                        _ => ops.push(Op::Put { table: table.clone(), rows: vec![row], if_absent: false }),
                    }
                }
                StoredOperation::Delete => {
                    let id = id_of(&event.iid)?;
                    let valid = valid_time(event.valid_time, resolved_at)?;
                    match localities.get(table).and_then(|localities| localities.get(&event.iid)).cloned() {
                        Some(locality) => {
                            let row = PlacedEntity { id, locality };
                            match ops.last_mut() {
                                Some(Op::DeletePlaced { table: last, rows, valid: Some(last_valid) }) if last == table && *last_valid == valid => rows.push(row),
                                _ => ops.push(Op::DeletePlaced { table: table.clone(), rows: vec![row], valid: Some(valid) }),
                            }
                        }
                        None => match ops.last_mut() {
                            Some(Op::Delete { table: last, ids, valid: Some(last_valid) }) if last == table && *last_valid == valid => ids.push(id),
                            _ => ops.push(Op::Delete { table: table.clone(), ids: vec![id], valid: Some(valid) }),
                        },
                    }
                }
                StoredOperation::Erase => {
                    let id = id_of(&event.iid)?;
                    match localities.get(table).and_then(|localities| localities.get(&event.iid)).cloned() {
                        Some(locality) => {
                            let row = PlacedEntity { id, locality };
                            match ops.last_mut() {
                                Some(Op::ErasePlaced { table: last, rows, permit_digest: None }) if last == table => rows.push(row),
                                _ => ops.push(Op::ErasePlaced { table: table.clone(), rows: vec![row], permit_digest: None }),
                            }
                        }
                        None => match ops.last_mut() {
                            Some(Op::Erase { table: last, ids, permit_digest: None }) if last == table => ids.push(id),
                            _ => ops.push(Op::Erase { table: table.clone(), ids: vec![id], permit_digest: None }),
                        },
                    }
                }
                StoredOperation::Redacted => {
                    return Err(Anomaly::fault("rtdb.multi/session-redacted", "A session write staged a redacted event"));
                }
            }
        }
    }
    Ok(ops)
}

fn is_index_catalog(table: &TableRef) -> bool {
    table.schema == "xt" && matches!(table.table.as_str(), "search_indexes" | "vector_indexes" | "ordered_indexes")
}

fn table_events(write: &TableWrite) -> Result<Vec<StoredEvent>> {
    let Some(batch) = write.batch() else { return Ok(Vec::new()) };
    (0..batch.len()).map(|row| RowSource { batch: Arc::clone(batch), row }.event()).collect()
}

fn put_ids(events: &[StoredEvent]) -> Result<BTreeMap<Iid, EntityId>> {
    let mut ids = BTreeMap::new();
    for event in events {
        if let StoredOperation::Put(document) = &event.operation
            && let Some(id) = document.get("_id")
        {
            ids.insert(event.iid, id.owned_entity_id()?);
        }
    }
    Ok(ids)
}

fn valid_time(valid: Interval, resolved_at: Timestamp) -> Result<ValidTime> {
    let bound = |at: Timestamp| if at == resolved_at { ValidTimeBound::TransactionMicros(0) } else { ValidTimeBound::Instant(at) };
    ValidTime::new(bound(valid.lower()), bound(valid.upper()))
}

/// The declaration a SQL index statement's put to its `xt` catalog stands for, on the table the row names.
fn index_declaration(catalog: &TableRef, event: &StoredEvent) -> Result<Op> {
    let StoredOperation::Put(row) = &event.operation else {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb/system-table", "System tables cannot be written by Transact"));
    };
    let name = text(row, "_id")?;
    let table = TableRef::new(text(row, "schema_name")?, text(row, "table_name")?);
    let change = match catalog.table.as_str() {
        "search_indexes" => Declaration::RankedIndex { name, definition: RankedIndexDefinition {
            columns: texts(row, "columns")?,
            kind: RankedIndexKind::Search { analyzer: text(row, "analyzer")?, history: matches!(row.get("history"), Some(Value::Bool(true))) },
        } },
        "vector_indexes" => {
            if !texts(row, "partition_columns")?.is_empty() {
                return Err(Anomaly::unsupported("rtdb.multi/vector-partition", "A database's writer serves vector indexes without partition columns"));
            }
            let (Some(Value::I64(dimensions)), Some(Value::F64(recall))) = (row.get("dimensions"), row.get("recall")) else {
                return Err(catalog_row(catalog));
            };
            let dimensions = u32::try_from(*dimensions).map_err(|_| catalog_row(catalog))?;
            Declaration::RankedIndex { name, definition: RankedIndexDefinition {
                columns: vec![text(row, "column_name")?],
                kind: RankedIndexKind::Ivf { dimensions, recall_bits: recall.to_bits() },
            } }
        }
        "ordered_indexes" => {
            let mut columns = texts(row, "columns")?.into_iter();
            let column = columns.next().ok_or_else(|| catalog_row(catalog))?;
            Declaration::Index(IndexDefinition { name, column, additional_columns: columns.collect() })
        }
        _ => return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb/system-table", "System tables cannot be written by Transact")),
    };
    Ok(Op::Declare { table, change })
}

fn text(row: &StructFields<Value>, column: &str) -> Result<String> {
    match row.get(column) {
        Some(Value::Utf8(text)) => Ok(text.clone()),
        _ => Err(Anomaly::fault("rtdb.multi/index-catalog-row", format!("An index catalog row has no {column}"))),
    }
}

fn texts(row: &StructFields<Value>, column: &str) -> Result<Vec<String>> {
    let missing = || Anomaly::fault("rtdb.multi/index-catalog-row", format!("An index catalog row has no {column} list"));
    let list = row.get(column).and_then(Value::list_view).ok_or_else(missing)?;
    (0..list.len()).map(|index| match list.get(index).as_deref() {
        Some(Value::Utf8(text)) => Ok(text.clone()),
        _ => Err(missing()),
    }).collect()
}

fn catalog_row(catalog: &TableRef) -> Anomaly {
    Anomaly::fault("rtdb.multi/index-catalog-row", format!("A row of {catalog} does not describe an index"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::PartitionState;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_value::position::{TransactionKey, TxId};

    fn buffer(system_time: Timestamp) -> TransactionBuffer<Snapshot> {
        let partition = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        TransactionBuffer::new(partition.snapshot(), TransactionKey { tx_id: TxId(0), system_time }, memory).unwrap()
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    #[test]
    fn a_bound_at_the_resolution_time_is_relative_to_the_writers_and_others_stay_literal() {
        let now = Timestamp(1_000);
        let mut buffer = buffer(now);
        let document = StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(7))]);
        buffer.put(docs(), document, Interval::new(now, Timestamp(5_000)).unwrap()).unwrap();
        buffer.delete(docs(), &EntityId::Integer(2), Interval::new(Timestamp(10), Timestamp::MAX).unwrap()).unwrap();
        let staged = buffer.stage().unwrap();
        let unnamed = unnamed_entities(&staged).unwrap();
        let two = rtdb_testkit::keys::lineage_keys().table(&docs()).of(&EntityId::Integer(2));
        assert_eq!(unnamed, BTreeMap::from([(docs(), BTreeSet::from([two]))]), "the deleted entity is named by iid alone");
        let ids = BTreeMap::from([(docs(), BTreeMap::from([(two, EntityId::Integer(2))]))]);
        let ops = session_ops(&staged, &ids, &BTreeMap::new(), |_| None).unwrap();
        let [Op::Put { rows, .. }, Op::Delete { ids, valid: Some(deleted), .. }] = ops.as_slice() else { panic!("{ops:?}") };
        assert_eq!(rows[0].id, EntityId::Integer(1));
        assert!(!rows[0].cells.contains_key("_id"));
        assert_eq!(rows[0].valid, Some(ValidTime::new(ValidTimeBound::TransactionMicros(0), ValidTimeBound::Instant(Timestamp(5_000))).unwrap()));
        assert_eq!(ids, &vec![EntityId::Integer(2)]);
        assert_eq!(*deleted, ValidTime::Literal(Interval::new(Timestamp(10), Timestamp::MAX).unwrap()));
    }

    #[test]
    fn a_sql_declaration_s_nullable_id_declares_a_non_null_key_and_keeps_every_other_column() {
        use rtdb_value::logical::{LogicalType, ScalarType};
        let declared = StructFields::from([
            ("_id".to_owned(), LogicalType::Scalar(ScalarType::I64).maybe()),
            ("customer".to_owned(), LogicalType::Scalar(ScalarType::I64).maybe()),
        ]);
        let schema = declared_schema(&declared);
        assert_eq!(schema.get("_id"), Some(&LogicalType::Scalar(ScalarType::I64)));
        assert_eq!(schema.get("customer"), declared.get("customer"), "only the key loses its null leg");
        let keyed = StructFields::from([("_id".to_owned(), LogicalType::Scalar(ScalarType::Utf8))]);
        assert_eq!(declared_schema(&keyed), keyed);
    }

    #[test]
    fn a_placed_declaration_precedes_the_schema_and_the_rows_it_keys() {
        let now = Timestamp(1_000);
        let orders = TableRef::new("public", "orders");
        let class = rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() };
        let mut buffer = buffer(now);
        buffer.declare_table(orders.clone(), ["_id".to_owned(), "customer".to_owned()]).unwrap();
        buffer.record_sql_declaration(&orders, &[("customer".into(), rtdb_value::logical::LogicalType::Nothing)]).unwrap();
        buffer.declare_placement(orders.clone(), class.clone()).unwrap();
        let order = StructFields::from([("_id".into(), Value::I64(1)), ("customer".into(), Value::Utf8("acme".into()))]);
        buffer.put(orders.clone(), order, Interval::new(now, Timestamp::MAX).unwrap()).unwrap();
        let ops = session_ops(&buffer.stage().unwrap(), &BTreeMap::new(), &BTreeMap::new(), |_| None).unwrap();
        let [Op::Declare { change: Declaration::Place(placed), .. }, Op::Declare { change: Declaration::Schema(_), .. }, Op::Put { rows, .. }] = ops.as_slice()
        else { panic!("{ops:?}") };
        assert_eq!(placed, &class);
        assert_eq!(rows[0].id, EntityId::Integer(1));

        let mut home = self::buffer(now);
        home.put(docs(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::new(now, Timestamp::MAX).unwrap()).unwrap();
        let ops = session_ops(&home.stage().unwrap(), &BTreeMap::new(), &BTreeMap::new(), |_| None).unwrap();
        assert!(matches!(ops.as_slice(), [Op::Put { .. }]), "an undeclared table declares no placement: {ops:?}");
    }

    #[test]
    fn an_erase_of_a_placed_row_names_its_locality_value_and_a_home_erase_its_id() {
        let now = Timestamp(1_000);
        let orders = TableRef::new("public", "orders");
        let keys = rtdb_testkit::keys::lineage_keys();
        let class = rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() };
        let placed = keys.table(&orders).at(keys.place_of(&class, &EntityId::String("acme".into())), &EntityId::Integer(1));
        let mut buffer = buffer(now);
        buffer.erase_iid(&orders, placed).unwrap();
        buffer.erase(docs(), &EntityId::Integer(2)).unwrap();
        let staged = buffer.stage().unwrap();
        let home = keys.table(&docs()).of(&EntityId::Integer(2));
        assert_eq!(unnamed_entities(&staged).unwrap(), BTreeMap::from([(orders.clone(), BTreeSet::from([placed])), (docs(), BTreeSet::from([home]))]));
        let ids = BTreeMap::from([
            (orders.clone(), BTreeMap::from([(placed, EntityId::Integer(1))])), (docs(), BTreeMap::from([(home, EntityId::Integer(2))])),
        ]);
        let localities = BTreeMap::from([(orders.clone(), BTreeMap::from([(placed, EntityId::String("acme".into()))]))]);
        let ops = session_ops(&staged, &ids, &localities, |_| None).unwrap();
        assert!(ops.iter().any(|op| matches!(op, Op::ErasePlaced { table, rows, permit_digest: None }
            if *table == orders && rows == &[PlacedEntity { id: EntityId::Integer(1), locality: EntityId::String("acme".into()) }])), "{ops:?}");
        assert!(ops.iter().any(|op| matches!(op, Op::Erase { table, ids, permit_digest: None } if *table == docs() && ids == &[EntityId::Integer(2)])),
            "a home table's erase names its id: {ops:?}");
    }

    #[test]
    fn a_delete_of_a_placed_row_names_its_locality_value_and_a_home_delete_its_id() {
        let now = Timestamp(1_000);
        let orders = TableRef::new("public", "orders");
        let keys = rtdb_testkit::keys::lineage_keys();
        let class = rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() };
        let placed = keys.table(&orders).at(keys.place_of(&class, &EntityId::String("acme".into())), &EntityId::Integer(1));
        let valid = Interval::new(Timestamp(10), Timestamp::MAX).unwrap();
        let mut buffer = buffer(now);
        buffer.delete_iid(&orders, placed, valid).unwrap();
        buffer.delete(docs(), &EntityId::Integer(2), valid).unwrap();
        let staged = buffer.stage().unwrap();
        let home = keys.table(&docs()).of(&EntityId::Integer(2));
        assert_eq!(unnamed_entities(&staged).unwrap(), BTreeMap::from([(orders.clone(), BTreeSet::from([placed])), (docs(), BTreeSet::from([home]))]));
        let ids = BTreeMap::from([
            (orders.clone(), BTreeMap::from([(placed, EntityId::Integer(1))])), (docs(), BTreeMap::from([(home, EntityId::Integer(2))])),
        ]);
        let localities = BTreeMap::from([(orders.clone(), BTreeMap::from([(placed, EntityId::String("acme".into()))]))]);
        let ops = session_ops(&staged, &ids, &localities, |_| None).unwrap();
        let literal = ValidTime::Literal(valid);
        assert!(ops.iter().any(|op| matches!(op, Op::DeletePlaced { table, rows, valid: Some(deleted) }
            if *table == orders && *deleted == literal && rows == &[PlacedEntity { id: EntityId::Integer(1), locality: EntityId::String("acme".into()) }])), "{ops:?}");
        assert!(ops.iter().any(|op| matches!(op, Op::Delete { table, ids, valid: Some(deleted) } if *table == docs() && *deleted == literal && ids == &[EntityId::Integer(2)])),
            "a home table's delete names its id: {ops:?}");
    }

    #[test]
    fn a_search_index_catalog_put_declares_the_index_on_its_table_and_a_catalog_delete_drops_it() {
        let now = Timestamp(1_000);
        let catalog = TableRef::new("xt", "search_indexes");
        let mut buffer = buffer(now);
        buffer.put(catalog.clone(), StructFields::from([
            ("_id".into(), Value::Utf8("body_text".into())), ("schema_name".into(), Value::Utf8("public".into())),
            ("table_name".into(), Value::Utf8("docs".into())), ("columns".into(), Value::list(vec![Value::Utf8("body".into())])),
            ("analyzer".into(), Value::Utf8("simple".into())), ("history".into(), Value::Bool(true)), ("version".into(), Value::I64(0)),
        ]), Interval::new(now, Timestamp::MAX).unwrap()).unwrap();
        let ops = session_ops(&buffer.stage().unwrap(), &BTreeMap::new(), &BTreeMap::new(), |_| None).unwrap();
        let [Op::Declare { table, change: Declaration::RankedIndex { name, definition } }] = ops.as_slice() else { panic!("{ops:?}") };
        assert_eq!((table, name.as_str()), (&docs(), "body_text"));
        assert_eq!(definition, &RankedIndexDefinition { columns: vec!["body".into()], kind: RankedIndexKind::Search { analyzer: "simple".into(), history: true } });

        let mut dropping = self::buffer(now);
        dropping.delete(catalog.clone(), &EntityId::String("body_text".into()), Interval::new(now, Timestamp::MAX).unwrap()).unwrap();
        let dropping = dropping.stage().unwrap();
        let unnamed = unnamed_entities(&dropping).unwrap();
        let iid = rtdb_testkit::keys::lineage_keys().table(&catalog).of(&EntityId::String("body_text".into()));
        assert_eq!(unnamed, BTreeMap::from([(catalog.clone(), BTreeSet::from([iid]))]));
        let ids = BTreeMap::from([(catalog, BTreeMap::from([(iid, EntityId::String("body_text".into()))]))]);
        let ops = session_ops(&dropping, &ids, &BTreeMap::new(), |name| (name == "body_text").then(docs)).unwrap();
        let [Op::Declare { table, change: Declaration::DropIndex(name) }] = ops.as_slice() else { panic!("{ops:?}") };
        assert_eq!((table, name.as_str()), (&docs(), "body_text"));
        assert_eq!(session_ops(&dropping, &ids, &BTreeMap::new(), |_| None).unwrap_err().code, "xtdb/index-not-found");
    }
}
