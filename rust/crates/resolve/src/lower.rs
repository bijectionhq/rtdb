//! The operations a session transaction's resolved writes stand for, decided by the database's writer as one
//! [`GuardedWrite`](rtdb_tx::transact::GuardedWrite) like any other.

pub(crate) mod dml;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lower_step;
use lower_step as step;

#[cfg(test)]
mod dml_tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_fold_persisted::live::{SqlIndexEdit, SqlTable, StagedWrite, TableWrite};
use rtdb_fold_persisted::live::RowSource;
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Iid, PlacementClass, TableRef}, logical::LogicalType, time::Interval,
    ordered::StructFields, timestamp::Timestamp, value::Value};
use rtdb_tx_contract::valid_time::{ValidTime, ValidTimeBound};

use rtdb_fold_persisted::meta::IndexDefinition;
use rtdb_schema_vocab::index_declaration::KindId;
use rtdb_tx::{
    transact::{CatalogEffect, Cell, Declaration, PlacedEntity, Row, RowEffect, SideIndexDeclaration},
};

const ORDERED_KIND: KindId = KindId::literal("ordered-index");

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

/// What the writer runs for one `CREATE TABLE`: its placement, which keys the rows, and then its schema.
fn table_effects(created: &SqlTable) -> impl Iterator<Item = CatalogEffect> + use<> {
    let (placed, stated) = step::declared(created.placement.is_home(), created.columns.is_empty());
    let place = placed.then(|| Declaration::Place(created.placement.clone()));
    let schema = stated.then(|| Declaration::Schema(declared_schema(&created.columns)));
    let table = created.table.clone();
    place.into_iter().chain(schema).map(move |change| CatalogEffect::Declare { table: table.clone(), change })
}

/// The entities whose deletes or erases `staged` names by iid alone, by table: the caller names them by id.
/// An entity the same write puts is named by its document.
pub(super) fn unnamed_entities(staged: &StagedWrite) -> Result<BTreeMap<TableRef, BTreeSet<Iid>>> {
    let mut unnamed = BTreeMap::new();
    for (table, write) in staged.tables() {
        let events = table_events(write)?;
        let named = put_ids(&events)?;
        let iids: BTreeSet<Iid> = events.iter()
            .filter(|event| step::is_unnamed(matches!(event.operation, StoredOperation::Put(_)), named.contains_key(&event.iid)))
            .map(|event| event.iid).collect();
        if !iids.is_empty() { unnamed.insert(table.clone(), iids); }
    }
    Ok(unnamed)
}

/// The typed catalog and row effects of `staged` in its order within each table, with the ids `ids` holds for the
/// entities [`unnamed_entities`] listed. A valid-time bound at the write's system time is relative to the writer's.
/// Each `CREATE TABLE`, and each declaration and drop of an index, lowers to its [`CatalogEffect::Declare`] effects in the order
/// of the statements, so the writer runs them as they were written.
/// A delete or an erase of an entity `localities` holds a locality value for, a row of a table placed by another column
/// (SHARD-v1 §7), names it by `_id` and that value in a [`RowEffect::DeletePlaced`] or a [`RowEffect::ErasePlaced`], so
/// the writer deletes or erases it at its place. [`put_localities`] holds the values of the rows the same write puts.
pub(super) fn session_ops(
    staged: &StagedWrite, ids: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>, localities: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>,
) -> Result<(Vec<CatalogEffect>, Vec<RowEffect>)> {
    let catalog = catalog_effects(staged)?;
    let rows = row_effects(staged, ids, localities)?;
    Ok((catalog, rows))
}

/// The declarations of `staged` in the order of its statements: each index edit after the tables created before it.
fn catalog_effects(staged: &StagedWrite) -> Result<Vec<CatalogEffect>> {
    let mut catalog = Vec::new();
    let mut tables = staged.sql_tables().iter().peekable();
    for (at, ((table, name), change)) in staged.index_changes().iter().enumerate() {
        while let Some(created) = tables.next_if(|created| step::created_before(created.after, at)) { catalog.extend(table_effects(created)); }
        catalog.push(CatalogEffect::Declare { table: table.clone(), change: index_edit(name, change)? });
    }
    catalog.extend(tables.flat_map(table_effects));
    Ok(catalog)
}

/// The declaration that one edit of the index `name` stands for.
fn index_edit(name: &str, change: &SqlIndexEdit) -> Result<Declaration> {
    Ok(match change {
        SqlIndexEdit::Install(decl) if decl.kind == ORDERED_KIND => {
            let mut columns = decl.columns.iter().cloned();
            let column = columns.next().ok_or_else(|| {
                Anomaly::from_code(crate::errors::INDEX_DECLARATION, "An ordered index declaration has no column")
            })?;
            Declaration::Index(IndexDefinition {
                name: name.to_owned(),
                column,
                additional_columns: columns.collect(),
            })
        }
        SqlIndexEdit::Install(decl) => Declaration::SideIndex(SideIndexDeclaration {
            prepare: None,
            name: decl.name.clone(),
            kind: decl.kind.clone(),
            columns: decl.columns.clone(),
            partition_columns: decl.partition_columns.clone(),
            spec: decl.spec.clone(),
        }),
        SqlIndexEdit::Prepare(stage) => {
            let decl = &stage.declaration;
            Declaration::SideIndex(SideIndexDeclaration {
                name: decl.name.clone(), kind: decl.kind.clone(), columns: decl.columns.clone(),
                partition_columns: decl.partition_columns.clone(), spec: decl.spec.clone(),
                prepare: Some(stage.lease.clone()),
            })
        }
        SqlIndexEdit::Drop => Declaration::DropIndex(name.to_owned()),
    })
}

/// The row effects of `staged` in its order within each table.
fn row_effects(
    staged: &StagedWrite, ids: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>, localities: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>,
) -> Result<Vec<RowEffect>> {
    let resolved_at = staged.tx_key().system_time;
    let mut rows = Vec::new();
    for (table, write) in staged.tables() {
        let events = table_events(write)?;
        let named = put_ids(&events)?;
        let id_of = |iid: &Iid| named.get(iid).or_else(|| ids.get(table).and_then(|ids| ids.get(iid))).cloned()
            .ok_or_else(|| Anomaly::from_code(crate::errors::SESSION_IDENTITY, format!("A write to {table} names an entity by its iid alone")));
        for event in events { push_event(&mut rows, table, event, resolved_at, &id_of, localities)?; }
    }
    Ok(rows)
}

fn push_event(
    rows: &mut Vec<RowEffect>, table: &TableRef, event: StoredEvent, resolved_at: Timestamp,
    id_of: &impl Fn(&Iid) -> Result<EntityId>, localities: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>,
) -> Result<()> {
    match event.operation {
        StoredOperation::Put(document) => {
            let id = id_of(&event.iid)?;
            let valid = valid_time(event.valid_time, resolved_at)?;
            push_put(rows, table, Row { id, valid: Some(valid), cells: row_cells(document) });
        }
        StoredOperation::Delete(_) => {
            let id = id_of(&event.iid)?;
            let valid = valid_time(event.valid_time, resolved_at)?;
            match localities.get(table).and_then(|localities| localities.get(&event.iid)).cloned() {
                Some(locality) => {
                    let row = PlacedEntity { id, locality };
                    push_placed_delete(rows, table, row, valid);
                }
                None => push_delete(rows, table, id, valid),
            }
        }
        StoredOperation::Erase => {
            let id = id_of(&event.iid)?;
            match localities.get(table).and_then(|localities| localities.get(&event.iid)).cloned() {
                Some(locality) => {
                    let row = PlacedEntity { id, locality };
                    push_placed_erase(rows, table, row);
                }
                None => push_erase(rows, table, id),
            }
        }
        StoredOperation::Redacted => {
            return Err(Anomaly::from_code(crate::errors::SESSION_REDACTED, "A session write staged a redacted event"));
        }
    }
    Ok(())
}

fn row_cells(document: StructFields<Value>) -> StructFields<Cell> {
    document.into_iter().filter(|(name, value)| step::states_cell(name == "_id", matches!(value, Value::Undefined)))
        .map(|(name, value)| (name, Cell::Value(value))).collect()
}

fn push_put(rows: &mut Vec<RowEffect>, table: &TableRef, row: Row) {
    match rows.last_mut() {
        Some(RowEffect::Put { table: last, rows: batch, if_absent: false }) if last == table => batch.push(row),
        _ => rows.push(RowEffect::Put { table: table.clone(), rows: vec![row], if_absent: false }),
    }
}

fn push_placed_delete(rows: &mut Vec<RowEffect>, table: &TableRef, row: PlacedEntity, valid: ValidTime) {
    match rows.last_mut() {
        Some(RowEffect::DeletePlaced { table: last, rows: batch, valid: Some(last_valid) }) if step::joins_batch(last == table, *last_valid == valid) => batch.push(row),
        _ => rows.push(RowEffect::DeletePlaced { table: table.clone(), rows: vec![row], valid: Some(valid) }),
    }
}

fn push_delete(rows: &mut Vec<RowEffect>, table: &TableRef, id: EntityId, valid: ValidTime) {
    match rows.last_mut() {
        Some(RowEffect::Delete { table: last, ids, valid: Some(last_valid) }) if step::joins_batch(last == table, *last_valid == valid) => ids.push(id),
        _ => rows.push(RowEffect::Delete { table: table.clone(), ids: vec![id], valid: Some(valid) }),
    }
}

fn push_placed_erase(rows: &mut Vec<RowEffect>, table: &TableRef, row: PlacedEntity) {
    match rows.last_mut() {
        Some(RowEffect::ErasePlaced { table: last, rows: batch, permit_digest: None }) if last == table => batch.push(row),
        _ => rows.push(RowEffect::ErasePlaced { table: table.clone(), rows: vec![row], permit_digest: None }),
    }
}

fn push_erase(rows: &mut Vec<RowEffect>, table: &TableRef, id: EntityId) {
    match rows.last_mut() {
        Some(RowEffect::Erase { table: last, ids, permit_digest: None }) if last == table => ids.push(id),
        _ => rows.push(RowEffect::Erase { table: table.clone(), ids: vec![id], permit_digest: None }),
    }
}

/// The locality value of each row `staged` puts in a table placed by a column other than `_id`, by table and iid, where
/// `placed` is a table's class before the write. A delete or an erase can come before the put at the same iid, so the
/// writer cannot take its place from that put.
pub(super) fn put_localities(
    staged: &StagedWrite, placed: impl Fn(&TableRef) -> PlacementClass,
) -> Result<BTreeMap<TableRef, BTreeMap<Iid, EntityId>>> {
    let mut localities = BTreeMap::new();
    for (table, write) in staged.tables() {
        let class = if write.placement().is_home() { placed(table) } else { write.placement().clone() };
        let Some(column) = class.column().filter(|column| *column != "_id") else { continue; };
        let mut values = BTreeMap::new();
        for event in table_events(write)? {
            if let StoredOperation::Put(document) = &event.operation && let Some(value) = document.get(column) {
                values.insert(event.iid, value.owned_entity_id()?);
            }
        }
        localities.insert(table.clone(), values);
    }
    Ok(localities)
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
    let bound = |at: Timestamp| step::literal_bound(at.0, resolved_at.0)
        .map_or(ValidTimeBound::TransactionMicros(0), |at| ValidTimeBound::Instant(Timestamp(at)));
    ValidTime::new(bound(valid.lower()), bound(valid.upper()))
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::snapshot::Snapshot;
    use super::*;
    use rtdb_fold_persisted::PartitionState;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_value::position::{TransactionKey, TxId};

    fn buffer(system_time: Timestamp) -> TransactionBuffer<Snapshot> {
        let partition = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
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
        let two = rtdb_keys::memory::lineage_keys().table(&docs()).of(&EntityId::Integer(2));
        assert_eq!(unnamed, BTreeMap::from([(docs(), BTreeSet::from([two]))]), "the deleted entity is named by iid alone");
        let ids = BTreeMap::from([(docs(), BTreeMap::from([(two, EntityId::Integer(2))]))]);
        let (catalog, ops) = session_ops(&staged, &ids, &BTreeMap::new()).unwrap();
        assert!(catalog.is_empty(), "{catalog:?}");
        let [RowEffect::Put { rows, .. }, RowEffect::Delete { ids, valid: Some(deleted), .. }] = ops.as_slice() else { panic!("{ops:?}") };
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
        buffer.create_sql_table(&orders, &[("customer".into(), rtdb_value::logical::LogicalType::Nothing)], class.clone()).unwrap();
        let order = StructFields::from([("_id".into(), Value::I64(1)), ("customer".into(), Value::Utf8("acme".into()))]);
        buffer.put(orders.clone(), order, Interval::new(now, Timestamp::MAX).unwrap()).unwrap();
        let (catalog, ops) = session_ops(&buffer.stage().unwrap(), &BTreeMap::new(), &BTreeMap::new()).unwrap();
        let [CatalogEffect::Declare { change: Declaration::Place(placed), .. }, CatalogEffect::Declare { change: Declaration::Schema(_), .. }] = catalog.as_slice()
        else { panic!("{catalog:?}") };
        let [RowEffect::Put { rows, .. }] = ops.as_slice() else { panic!("{ops:?}") };
        assert_eq!(placed, &class);
        assert_eq!(rows[0].id, EntityId::Integer(1));

        let mut home = self::buffer(now);
        home.put(docs(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::new(now, Timestamp::MAX).unwrap()).unwrap();
        let (catalog, ops) = session_ops(&home.stage().unwrap(), &BTreeMap::new(), &BTreeMap::new()).unwrap();
        assert!(catalog.is_empty(), "an undeclared table declares no placement: {catalog:?}");
        assert!(matches!(ops.as_slice(), [RowEffect::Put { .. }]), "an undeclared table declares no placement: {ops:?}");
    }

    #[test]
    fn an_erase_of_a_placed_row_names_its_locality_value_and_a_home_erase_its_id() {
        let now = Timestamp(1_000);
        let orders = TableRef::new("public", "orders");
        let keys = rtdb_keys::memory::lineage_keys();
        let class = rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() };
        let placed = keys.table(&orders).at(keys.place_of(&class, &EntityId::String("acme".into())), &EntityId::Integer(1));
        let mut buffer = buffer(now);
        buffer.append_to(&orders, rtdb_format::event::StoredEvent {
            admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: placed, system_from: now,
            valid_time: Interval::ALL, operation: rtdb_format::event::StoredOperation::Erase, recency: None,
        }).unwrap();
        buffer.erase(docs(), &EntityId::Integer(2)).unwrap();
        let staged = buffer.stage().unwrap();
        let home = keys.table(&docs()).of(&EntityId::Integer(2));
        assert_eq!(unnamed_entities(&staged).unwrap(), BTreeMap::from([(orders.clone(), BTreeSet::from([placed])), (docs(), BTreeSet::from([home]))]));
        let ids = BTreeMap::from([
            (orders.clone(), BTreeMap::from([(placed, EntityId::Integer(1))])), (docs(), BTreeMap::from([(home, EntityId::Integer(2))])),
        ]);
        let localities = BTreeMap::from([(orders.clone(), BTreeMap::from([(placed, EntityId::String("acme".into()))]))]);
        let (catalog, ops) = session_ops(&staged, &ids, &localities).unwrap();
        assert!(catalog.is_empty(), "{catalog:?}");
        assert!(ops.iter().any(|op| matches!(op, RowEffect::ErasePlaced { table, rows, permit_digest: None }
            if *table == orders && rows == &[PlacedEntity { id: EntityId::Integer(1), locality: EntityId::String("acme".into()) }])), "{ops:?}");
        assert!(ops.iter().any(|op| matches!(op, RowEffect::Erase { table, ids, permit_digest: None } if *table == docs() && ids == &[EntityId::Integer(2)])),
            "a home table's erase names its id: {ops:?}");
    }

    #[test]
    fn a_delete_of_a_placed_row_names_its_locality_value_and_a_home_delete_its_id() {
        let now = Timestamp(1_000);
        let orders = TableRef::new("public", "orders");
        let keys = rtdb_keys::memory::lineage_keys();
        let class = rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() };
        let placed = keys.table(&orders).at(keys.place_of(&class, &EntityId::String("acme".into())), &EntityId::Integer(1));
        let valid = Interval::new(Timestamp(10), Timestamp::MAX).unwrap();
        let mut buffer = buffer(now);
        buffer.append_to(&orders, rtdb_format::event::StoredEvent {
            admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: placed, system_from: now,
            valid_time: valid, operation: rtdb_format::event::StoredOperation::DELETE, recency: None,
        }).unwrap();
        buffer.delete(docs(), &EntityId::Integer(2), valid).unwrap();
        let staged = buffer.stage().unwrap();
        let home = keys.table(&docs()).of(&EntityId::Integer(2));
        assert_eq!(unnamed_entities(&staged).unwrap(), BTreeMap::from([(orders.clone(), BTreeSet::from([placed])), (docs(), BTreeSet::from([home]))]));
        let ids = BTreeMap::from([
            (orders.clone(), BTreeMap::from([(placed, EntityId::Integer(1))])), (docs(), BTreeMap::from([(home, EntityId::Integer(2))])),
        ]);
        let localities = BTreeMap::from([(orders.clone(), BTreeMap::from([(placed, EntityId::String("acme".into()))]))]);
        let (catalog, ops) = session_ops(&staged, &ids, &localities).unwrap();
        assert!(catalog.is_empty(), "{catalog:?}");
        let literal = ValidTime::Literal(valid);
        assert!(ops.iter().any(|op| matches!(op, RowEffect::DeletePlaced { table, rows, valid: Some(deleted) }
            if *table == orders && *deleted == literal && rows == &[PlacedEntity { id: EntityId::Integer(1), locality: EntityId::String("acme".into()) }])), "{ops:?}");
        assert!(ops.iter().any(|op| matches!(op, RowEffect::Delete { table, ids, valid: Some(deleted) } if *table == docs() && *deleted == literal && ids == &[EntityId::Integer(2)])),
            "a home table's delete names its id: {ops:?}");
    }

    #[test]
    fn staged_index_declarations_and_drops_lower_to_declare_ops() {
        use rtdb_schema_vocab::index_declaration::IndexDeclaration;
        let now = Timestamp(1_000);
        let mut buffer = buffer(now);
        buffer.declare_index(IndexDeclaration {
            table: docs(),
            name: "body_text".into(),
            kind: KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: Vec::new(),
            generation: 0,
            spec: vec![1, 0, 1],
        }).unwrap();
        buffer.declare_index(IndexDeclaration {
            table: docs(),
            name: "docs_key".into(),
            kind: ORDERED_KIND,
            columns: vec!["priority".into(), "_id".into()],
            partition_columns: Vec::new(),
            generation: 0,
            spec: vec![1],
        }).unwrap();
        let (ops, rows) = session_ops(&buffer.stage().unwrap(), &BTreeMap::new(), &BTreeMap::new()).unwrap();
        assert!(rows.is_empty(), "{rows:?}");
        assert_eq!(ops.len(), 2);
        let CatalogEffect::Declare { table, change: Declaration::SideIndex(side) } = &ops[0] else { panic!("{ops:?}") };
        assert_eq!(table, &docs());
        assert_eq!(side, &SideIndexDeclaration {
            prepare: None,
            name: "body_text".into(),
            kind: KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: Vec::new(),
            spec: vec![1, 0, 1],
        });
        let CatalogEffect::Declare { table, change: Declaration::Index(index) } = &ops[1] else { panic!("{ops:?}") };
        assert_eq!(table, &docs());
        assert_eq!(index, &IndexDefinition {
            name: "docs_key".into(),
            column: "priority".into(),
            additional_columns: vec!["_id".into()],
        });

        let mut dropping = self::buffer(now);
        dropping.drop_index(docs(), "body_text".into()).unwrap();
        let (ops, rows) = session_ops(&dropping.stage().unwrap(), &BTreeMap::new(), &BTreeMap::new()).unwrap();
        assert!(rows.is_empty(), "{rows:?}");
        let [CatalogEffect::Declare { table, change: Declaration::DropIndex(name) }] = ops.as_slice() else { panic!("{ops:?}") };
        assert_eq!((table, name.as_str()), (&docs(), "body_text"));

        dropping.declare_index(IndexDeclaration {
            table: docs(), name: "body_text".into(), kind: ORDERED_KIND, columns: vec!["body".into()],
            partition_columns: Vec::new(), generation: 0, spec: vec![1],
        }).unwrap();
        let (ops, _) = session_ops(&dropping.stage().unwrap(), &BTreeMap::new(), &BTreeMap::new()).unwrap();
        assert!(matches!(ops.as_slice(), [
            CatalogEffect::Declare { change: Declaration::DropIndex(dropped), .. },
            CatalogEffect::Declare { change: Declaration::Index(declared), .. },
        ] if dropped == "body_text" && declared.name == "body_text"), "{ops:?}");

        let made = TableRef::new("public", "made");
        let columns = [("_id".to_owned(), rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::I64))];
        dropping.declare_table(made.clone(), ["_id".to_owned()]).unwrap();
        dropping.create_sql_table(&made, &columns, Default::default()).unwrap();
        dropping.declare_index(IndexDeclaration {
            table: made.clone(), name: "made_key".into(), kind: ORDERED_KIND, columns: vec!["_id".into()],
            partition_columns: Vec::new(), generation: 0, spec: vec![1],
        }).unwrap();
        let (ops, _) = session_ops(&dropping.stage().unwrap(), &BTreeMap::new(), &BTreeMap::new()).unwrap();
        assert!(matches!(&ops[2..], [
            CatalogEffect::Declare { table: created, change: Declaration::Schema(_) },
            CatalogEffect::Declare { table: indexed, change: Declaration::Index(_) },
        ] if *created == made && *indexed == made), "a table is created before the index that follows it: {ops:?}");
    }
}
