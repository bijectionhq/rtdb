//! The operations a session transaction's resolved writes stand for, decided by the database's writer as one
//! [`GuardedWrite`](rtdb_tx::transact::GuardedWrite) like any other.

pub(crate) mod dml;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lower_step;
use lower_step as step;

#[cfg(test)]
mod dml_tests;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::event::StoredOperation;
use rtdb_fold_persisted::live::{SqlIndexEdit, SqlTable, StagedWrite, TableWrite};
use rtdb_storage_encoding::id::{Iid, PlacementClass};
use {rtdb_value::{
    error::{Anomaly, Result},
    time::Interval,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    id::{EntityId, TableRef},
    logical::LogicalType,
    ordered::StructFields,
    value::Value,
}};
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
    let schema = stated.then(|| Declaration::Schema(declared_schema(&created.columns), created.primary_key.clone()));
    let table = created.table.clone();
    place.into_iter().chain(schema).map(move |change| CatalogEffect::Declare { table: table.clone(), change })
}

struct SessionEvent {
    iid: Iid,
    valid_time: Interval,
    operation: StoredOperation,
    id: Option<EntityId>,
}

pub(super) struct SessionRows<'a> {
    staged: &'a StagedWrite,
    tables: Vec<(&'a TableRef, Vec<SessionEvent>)>,
}

/// Each event is decoded once.
/// Only removals without a naming put need a lookup on the original read.
pub(super) struct SessionInputs<'a> {
    pub(super) rows: SessionRows<'a>,
    pub(super) unnamed: BTreeMap<TableRef, BTreeSet<Iid>>,
    pub(super) localities: BTreeMap<TableRef, BTreeMap<Iid, EntityId>>,
}

pub(super) fn prepare_session<'a, 'p>(
    staged: &'a StagedWrite, placed: impl Fn(&TableRef) -> &'p PlacementClass,
) -> Result<SessionInputs<'a>> {
    // Validate placed tables before resolving any id, including a delete before its naming put.
    let mut localities = BTreeMap::new();
    let mut decoded = BTreeMap::new();
    for (table, write) in staged.tables() {
        let class = if write.placement().is_home() { placed(table) } else { write.placement() };
        let column = class.column().map(|name| (name, name == "_id"));
        let Some(column) = step::separate_locality(column) else { continue; };
        let events = table_events(write)?;
        localities.insert(table.clone(), put_values(&events, column)?);
        decoded.insert(table, events);
    }

    let mut tables = Vec::with_capacity(staged.tables().len());
    let mut unnamed = BTreeMap::new();
    for (table, write) in staged.tables() {
        let mut events = match decoded.remove(table) {
            Some(events) => events,
            None => table_events(write)?,
        };
        let iids = assign_names(&mut events)?;
        unnamed.extend(step::nonempty_group(iids.is_empty(), iids).map(|ids| (table.clone(), ids)));
        tables.push((table, events));
    }
    Ok(SessionInputs { rows: SessionRows { staged, tables }, unnamed, localities })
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
fn ordered_index(name: &str, columns: &[String]) -> Result<Declaration> {
    let mut columns = columns.iter().cloned();
    let column = columns.next().ok_or_else(|| {
        Anomaly::from_code(crate::errors::INDEX_DECLARATION, "An ordered index declaration has no column")
    })?;
    Ok(Declaration::Index(IndexDefinition { name: name.to_owned(), column, additional_columns: columns.collect() }))
}

fn index_edit(name: &str, change: &SqlIndexEdit) -> Result<Declaration> {
    Ok(match change {
        SqlIndexEdit::Install(decl) if decl.kind == ORDERED_KIND => ordered_index(name, &decl.columns)?,
        SqlIndexEdit::Install(decl) => Declaration::SideIndex(SideIndexDeclaration {
            name: decl.name.clone(),
            kind: decl.kind.clone(),
            columns: decl.columns.clone(),
            partition_columns: decl.partition_columns.clone(),
            spec: decl.spec.clone(),
        }),
        SqlIndexEdit::Drop => Declaration::DropIndex(name.to_owned()),
    })
}

impl SessionRows<'_> {
    /// Catalog effects follow statement order and row effects follow the write's order within each table.
    /// A valid-time bound at the resolution time is relative to the writer's time.
    pub(super) fn session_ops(
        self, ids: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>, localities: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>,
    ) -> Result<(Vec<CatalogEffect>, Vec<RowEffect>)> {
        let catalog = catalog_effects(self.staged)?;
        let resolved_at = self.staged.tx_key().system_time;
        let mut rows = Vec::new();
        for (table, events) in self.tables {
            let external = ids.get(table);
            for event in events { push_event(&mut rows, table, event, resolved_at, external, localities)?; }
        }
        Ok((catalog, rows))
    }
}

fn push_event(
    rows: &mut Vec<RowEffect>, table: &TableRef, event: SessionEvent, resolved_at: Timestamp,
    external: Option<&BTreeMap<Iid, EntityId>>, localities: &BTreeMap<TableRef, BTreeMap<Iid, EntityId>>,
) -> Result<()> {
    let id_of = |iid: &Iid| event.id.or_else(|| external.and_then(|ids| ids.get(iid)).cloned())
        .ok_or_else(|| Anomaly::from_code(crate::errors::SESSION_IDENTITY, format!("A write to {table} names an entity by its iid alone")));
    let locality = || localities.get(table).and_then(|values| values.get(&event.iid)).cloned();
    match event.operation {
        StoredOperation::Put(document) => {
            let id = id_of(&event.iid)?;
            let valid = valid_time(event.valid_time, resolved_at)?;
            push_put(rows, table, Row { id, valid: Some(valid), cells: row_cells(document) });
        }
        StoredOperation::Delete(_) => {
            let id = id_of(&event.iid)?;
            let valid = valid_time(event.valid_time, resolved_at)?;
            push_removal(rows, table, id, locality(), Some(valid));
        }
        StoredOperation::Erase => push_removal(rows, table, id_of(&event.iid)?, locality(), None),
        StoredOperation::Redacted => {
            return Err(Anomaly::from_code(crate::errors::SESSION_REDACTED, "A session write staged a redacted event"));
        }
    }
    Ok(())
}

fn push_removal(rows: &mut Vec<RowEffect>, table: &TableRef, id: EntityId, locality: Option<EntityId>, valid: Option<ValidTime>) {
    use step::Removal;
    match step::removal(locality, valid) {
        Removal::DeletePlaced(locality, valid) => push_placed_delete(rows, table, PlacedEntity { id, locality }, valid),
        Removal::Delete(valid) => push_delete(rows, table, id, valid),
        Removal::ErasePlaced(locality) => push_placed_erase(rows, table, PlacedEntity { id, locality }),
        Removal::Erase => push_erase(rows, table, id),
    }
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
        Some(RowEffect::ErasePlaced { table: last, rows: batch }) if last == table => batch.push(row),
        _ => rows.push(RowEffect::ErasePlaced { table: table.clone(), rows: vec![row] }),
    }
}

fn push_erase(rows: &mut Vec<RowEffect>, table: &TableRef, id: EntityId) {
    match rows.last_mut() {
        Some(RowEffect::Erase { table: last, ids }) if last == table => ids.push(id),
        _ => rows.push(RowEffect::Erase { table: table.clone(), ids: vec![id] }),
    }
}

fn table_events(write: &TableWrite) -> Result<Vec<SessionEvent>> {
    let Some(batch) = write.batch() else { return Ok(Vec::new()) };
    let mut events = Vec::with_capacity(batch.len());
    for row in 0..batch.len() {
        let event = batch.read_event(row)?;
        events.push(SessionEvent { iid: event.iid, valid_time: event.valid_time, operation: event.operation, id: None });
    }
    Ok(events)
}

/// The last naming put supplies the id for every operation on the iid, including earlier ones.
fn assign_names(events: &mut [SessionEvent]) -> Result<BTreeSet<Iid>> {
    let mut unnamed = BTreeSet::new();
    if let [event] = events {
        event.id = take_put_id(&mut event.operation)?;
        if step::is_unnamed(matches!(event.operation, StoredOperation::Put(_)), event.id.is_some()) {
            unnamed.insert(event.iid);
        }
        return Ok(unnamed);
    }
    let mut names = BTreeMap::<Iid, (usize, Option<EntityId>)>::new();
    for (at, event) in events.iter_mut().enumerate() {
        let put = take_put_id(&mut event.operation)?;
        match names.entry(event.iid) {
            std::collections::btree_map::Entry::Occupied(mut entry) => step::record_use(entry.get_mut(), at, put),
            std::collections::btree_map::Entry::Vacant(entry) => {
                if put.is_some() { entry.insert((at, put)); }
            }
        }
    }
    for (at, event) in events.iter_mut().enumerate() {
        event.id = names.get_mut(&event.iid).and_then(|(last, name)| {
            if step::final_use(at, *last) { name.take() } else { name.clone() }
        });
        if step::is_unnamed(matches!(event.operation, StoredOperation::Put(_)), event.id.is_some()) {
            unnamed.insert(event.iid);
        }
    }
    Ok(unnamed)
}

fn take_put_id(operation: &mut StoredOperation) -> Result<Option<EntityId>> {
    let StoredOperation::Put(document) = operation else { return Ok(None); };
    let Some(value) = document.get_mut("_id") else { return Ok(None); };
    into_owned_id(std::mem::replace(value, Value::Undefined)).map(Some)
}

/// Consumes a decoded cell with the same accepted types as [`Value::owned_entity_id`].
pub(super) fn into_owned_id(value: Value) -> Result<EntityId> {
    match value {
        Value::Utf8(text) => Ok(EntityId::String(text)),
        Value::Keyword(keyword) => Ok(EntityId::Keyword(keyword)),
        Value::Binary(bytes) => Ok(EntityId::Binary(bytes)),
        other => other.owned_entity_id(),
    }
}

fn put_values(events: &[SessionEvent], column: &str) -> Result<BTreeMap<Iid, EntityId>> {
    let mut ids = BTreeMap::new();
    for event in events {
        if let StoredOperation::Put(document) = &event.operation
            && let Some(id) = document.get(column)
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
    use rtdb_storage_encoding::position::{TransactionKey, TxId};

    fn buffer(system_time: Timestamp) -> TransactionBuffer<Snapshot> {
        let partition = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        TransactionBuffer::new(partition.snapshot(), TransactionKey { tx_id: TxId(0), system_time }, memory).unwrap()
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    static HOME: PlacementClass = PlacementClass::Home;

    fn lower_named(staged: &StagedWrite) -> (Vec<CatalogEffect>, Vec<RowEffect>) {
        let SessionInputs { rows, unnamed, localities } = prepare_session(staged, |_| &HOME).unwrap();
        assert!(unnamed.is_empty());
        rows.session_ops(&BTreeMap::new(), &localities).unwrap()
    }

    #[test]
    fn consuming_an_identity_cell_preserves_its_kind_and_refusals() {
        for value in [
            Value::Utf8("name".into()), Value::Keyword("name".to_owned().into()), Value::Binary(vec![1, 2]),
            Value::I8(-1), Value::I16(3), Value::I32(9), Value::I64(i64::MIN), Value::Uuid([5; 16]),
            Value::Bool(false), Value::Null, Value::Undefined, Value::DateDay(0), Value::U64(7),
        ] {
            let expected = value.owned_entity_id();
            assert_eq!(into_owned_id(value), expected);
        }
    }

    #[test]
    fn earlier_removals_use_the_last_naming_put_and_the_final_use_moves_its_id() {
        let iid = Iid([1; 16]);
        let event = |operation| SessionEvent { iid, valid_time: Interval::ALL, operation, id: None };
        let put = |id| event(StoredOperation::Put(StructFields::from([("_id".into(), id)])));
        let bytes = vec![3; 256];
        let pointer = bytes.as_ptr();
        let mut events = [
            event(StoredOperation::DELETE), put(Value::Utf8("first".into())), put(Value::Binary(bytes)), event(StoredOperation::Erase),
        ];
        assert!(assign_names(&mut events).unwrap().is_empty());
        for event in &events {
            assert_eq!(event.id, Some(EntityId::Binary(vec![3; 256])));
        }
        let Some(EntityId::Binary(moved)) = &events[3].id else { panic!() };
        assert_eq!(moved.as_ptr(), pointer);
        let text = "one".repeat(80);
        let pointer = text.as_ptr();
        let mut single = [put(Value::Utf8(text))];
        assert!(assign_names(&mut single).unwrap().is_empty());
        let Some(EntityId::String(moved)) = &single[0].id else { panic!() };
        assert_eq!(moved.as_ptr(), pointer);
        assert!(assign_names(&mut [put(Value::Bool(false)), put(Value::I64(4))]).is_err());
    }

    #[test]
    fn a_placed_put_validates_its_locality_even_without_removals() {
        let mut buffer = buffer(Timestamp(200));
        buffer.put(docs(), StructFields::from([
            ("_id".into(), Value::I64(1)), ("customer".into(), Value::Bool(false)),
        ]), Interval::ALL).unwrap();
        let staged = buffer.stage().unwrap();
        let class = PlacementClass::PartitionBy { column: "customer".into() };
        let error = prepare_session(&staged, |_| &class).err().unwrap();
        assert_eq!(error.code, Value::Bool(false).owned_entity_id().unwrap_err().code);
    }

    #[test]
    fn a_staged_put_names_and_places_an_earlier_delete_without_an_external_read() {
        let class = PlacementClass::PartitionBy { column: "customer".into() };
        let mut buffer = buffer(Timestamp(200));
        let id = EntityId::String("doc".into());
        let keys = rtdb_keys::memory::lineage_keys();
        let iid = keys.table(&docs()).of(&id);
        buffer.delete(docs(), &id, Interval::ALL).unwrap();
        let document = StructFields::from([
            ("_id".into(), Value::Utf8("doc".into())), ("customer".into(), Value::Utf8("acme".into())),
        ]);
        buffer.put(docs(), document, Interval::ALL).unwrap();
        let staged = buffer.stage().unwrap();
        let SessionInputs { rows, unnamed, localities } = prepare_session(&staged, |_| &class).unwrap();
        assert!(unnamed.is_empty());
        assert_eq!(localities[&docs()][&iid], EntityId::String("acme".into()));
        let (_, effects) = rows.session_ops(&BTreeMap::new(), &localities).unwrap();
        let [RowEffect::DeletePlaced { rows: deleted, .. }, RowEffect::Put { rows: put, .. }] = effects.as_slice()
            else { panic!("{effects:?}") };
        assert_eq!(put[0].id, id);
        assert_eq!(deleted, &[PlacedEntity { id, locality: EntityId::String("acme".into()) }]);
        assert!(!put[0].cells.contains_key("_id"));
        assert!(put[0].cells.contains_key("customer"));
    }

    #[test]
    fn a_bound_at_the_resolution_time_is_relative_to_the_writers_and_others_stay_literal() {
        let now = Timestamp(1_000);
        let mut buffer = buffer(now);
        let document = StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(7))]);
        buffer.put(docs(), document, Interval::new(now, Timestamp(5_000)).unwrap()).unwrap();
        buffer.delete(docs(), &EntityId::Integer(2), Interval::new(Timestamp(10), Timestamp::MAX).unwrap()).unwrap();
        let staged = buffer.stage().unwrap();
        let SessionInputs { rows, unnamed, localities } = prepare_session(&staged, |_| &HOME).unwrap();
        let two = rtdb_keys::memory::lineage_keys().table(&docs()).of(&EntityId::Integer(2));
        assert_eq!(unnamed, BTreeMap::from([(docs(), BTreeSet::from([two]))]), "the deleted entity is named by iid alone");
        let ids = BTreeMap::from([(docs(), BTreeMap::from([(two, EntityId::Integer(2))]))]);
        let (catalog, ops) = rows.session_ops(&ids, &localities).unwrap();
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
        use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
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
        let class = rtdb_storage_encoding::id::PlacementClass::PartitionBy { column: "customer".into() };
        let mut buffer = buffer(now);
        buffer.declare_table(orders.clone(), ["_id".to_owned(), "customer".to_owned()]).unwrap();
        buffer.create_sql_table(&orders, &[("customer".into(), rtdb_storage_encoding::logical::LogicalType::Nothing)], Vec::new(), class.clone()).unwrap();
        let order = StructFields::from([("_id".into(), Value::I64(1)), ("customer".into(), Value::Utf8("acme".into()))]);
        buffer.put(orders.clone(), order, Interval::new(now, Timestamp::MAX).unwrap()).unwrap();
        let (catalog, ops) = lower_named(&buffer.stage().unwrap());
        let [CatalogEffect::Declare { change: Declaration::Place(placed), .. }, CatalogEffect::Declare { change: Declaration::Schema(..), .. }] = catalog.as_slice()
        else { panic!("{catalog:?}") };
        let [RowEffect::Put { rows, .. }] = ops.as_slice() else { panic!("{ops:?}") };
        assert_eq!(placed, &class);
        assert_eq!(rows[0].id, EntityId::Integer(1));

        let mut home = self::buffer(now);
        home.put(docs(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::new(now, Timestamp::MAX).unwrap()).unwrap();
        let (catalog, ops) = lower_named(&home.stage().unwrap());
        assert!(catalog.is_empty(), "an undeclared table declares no placement: {catalog:?}");
        assert!(matches!(ops.as_slice(), [RowEffect::Put { .. }]), "an undeclared table declares no placement: {ops:?}");
    }

    #[test]
    fn an_erase_of_a_placed_row_names_its_locality_value_and_a_home_erase_its_id() {
        let now = Timestamp(1_000);
        let orders = TableRef::new("public", "orders");
        let keys = rtdb_keys::memory::lineage_keys();
        let class = rtdb_storage_encoding::id::PlacementClass::PartitionBy { column: "customer".into() };
        let placed = keys.table(&orders).at(keys.place_of(&class, &EntityId::String("acme".into())), &EntityId::Integer(1));
        let mut buffer = buffer(now);
        buffer.append_to(&orders, rtdb_format::event::StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: placed, system_from: now,
            valid_time: Interval::ALL, operation: rtdb_format::event::StoredOperation::Erase, recency: None,
        }).unwrap();
        buffer.erase(docs(), &EntityId::Integer(2)).unwrap();
        let staged = buffer.stage().unwrap();
        let home = keys.table(&docs()).of(&EntityId::Integer(2));
        let SessionInputs { rows, unnamed, .. } = prepare_session(&staged, |_| &HOME).unwrap();
        assert_eq!(unnamed, BTreeMap::from([(orders.clone(), BTreeSet::from([placed])), (docs(), BTreeSet::from([home]))]));
        let ids = BTreeMap::from([
            (orders.clone(), BTreeMap::from([(placed, EntityId::Integer(1))])), (docs(), BTreeMap::from([(home, EntityId::Integer(2))])),
        ]);
        let localities = BTreeMap::from([(orders.clone(), BTreeMap::from([(placed, EntityId::String("acme".into()))]))]);
        let (catalog, ops) = rows.session_ops(&ids, &localities).unwrap();
        assert!(catalog.is_empty(), "{catalog:?}");
        assert!(ops.iter().any(|op| matches!(op, RowEffect::ErasePlaced { table, rows }
            if *table == orders && rows == &[PlacedEntity { id: EntityId::Integer(1), locality: EntityId::String("acme".into()) }])), "{ops:?}");
        assert!(ops.iter().any(|op| matches!(op, RowEffect::Erase { table, ids } if *table == docs() && ids == &[EntityId::Integer(2)])),
            "a home table's erase names its id: {ops:?}");
    }

    #[test]
    fn a_delete_of_a_placed_row_names_its_locality_value_and_a_home_delete_its_id() {
        let now = Timestamp(1_000);
        let orders = TableRef::new("public", "orders");
        let keys = rtdb_keys::memory::lineage_keys();
        let class = rtdb_storage_encoding::id::PlacementClass::PartitionBy { column: "customer".into() };
        let placed = keys.table(&orders).at(keys.place_of(&class, &EntityId::String("acme".into())), &EntityId::Integer(1));
        let valid = Interval::new(Timestamp(10), Timestamp::MAX).unwrap();
        let mut buffer = buffer(now);
        buffer.append_to(&orders, rtdb_format::event::StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: placed, system_from: now,
            valid_time: valid, operation: rtdb_format::event::StoredOperation::DELETE, recency: None,
        }).unwrap();
        buffer.delete(docs(), &EntityId::Integer(2), valid).unwrap();
        let staged = buffer.stage().unwrap();
        let home = keys.table(&docs()).of(&EntityId::Integer(2));
        let SessionInputs { rows, unnamed, .. } = prepare_session(&staged, |_| &HOME).unwrap();
        assert_eq!(unnamed, BTreeMap::from([(orders.clone(), BTreeSet::from([placed])), (docs(), BTreeSet::from([home]))]));
        let ids = BTreeMap::from([
            (orders.clone(), BTreeMap::from([(placed, EntityId::Integer(1))])), (docs(), BTreeMap::from([(home, EntityId::Integer(2))])),
        ]);
        let localities = BTreeMap::from([(orders.clone(), BTreeMap::from([(placed, EntityId::String("acme".into()))]))]);
        let (catalog, ops) = rows.session_ops(&ids, &localities).unwrap();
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
        let (ops, rows) = lower_named(&buffer.stage().unwrap());
        assert!(rows.is_empty(), "{rows:?}");
        assert_eq!(ops.len(), 2);
        let CatalogEffect::Declare { table, change: Declaration::SideIndex(side) } = &ops[0] else { panic!("{ops:?}") };
        assert_eq!(table, &docs());
        assert_eq!(side, &SideIndexDeclaration {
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
        let (ops, rows) = lower_named(&dropping.stage().unwrap());
        assert!(rows.is_empty(), "{rows:?}");
        let [CatalogEffect::Declare { table, change: Declaration::DropIndex(name) }] = ops.as_slice() else { panic!("{ops:?}") };
        assert_eq!((table, name.as_str()), (&docs(), "body_text"));

        let mut redeclaring = self::buffer(now);
        redeclaring.drop_index(docs(), "body_text".into()).unwrap();
        redeclaring.declare_index(IndexDeclaration {
            table: docs(), name: "body_text".into(), kind: ORDERED_KIND, columns: vec!["body".into()],
            partition_columns: Vec::new(), generation: 0, spec: vec![1],
        }).unwrap();
        let (ops, _) = lower_named(&redeclaring.stage().unwrap());
        assert!(matches!(ops.as_slice(), [
            CatalogEffect::Declare { change: Declaration::DropIndex(dropped), .. },
            CatalogEffect::Declare { change: Declaration::Index(declared), .. },
        ] if dropped == "body_text" && declared.name == "body_text"), "{ops:?}");

        let made = TableRef::new("public", "made");
        let columns = [("_id".to_owned(), rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64))];
        let mut creating = self::buffer(now);
        creating.declare_table(made.clone(), ["_id".to_owned()]).unwrap();
        creating.create_sql_table(&made, &columns, Vec::new(), Default::default()).unwrap();
        creating.declare_index(IndexDeclaration {
            table: made.clone(), name: "made_key".into(), kind: ORDERED_KIND, columns: vec!["_id".into()],
            partition_columns: Vec::new(), generation: 0, spec: vec![1],
        }).unwrap();
        let (ops, _) = lower_named(&creating.stage().unwrap());
        assert!(matches!(ops.as_slice(), [
            CatalogEffect::Declare { table: created, change: Declaration::Schema(..) },
            CatalogEffect::Declare { table: indexed, change: Declaration::Index(_) },
        ] if *created == made && *indexed == made), "a table is created before the index that follows it: {ops:?}");
    }
}
