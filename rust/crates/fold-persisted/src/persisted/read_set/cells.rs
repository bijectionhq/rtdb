use super::*;

/// The document an entity's newest-first `events` show at `valid_at`; an erasure ends the history below it, while a
/// newer version written after the erase is visible.
pub(super) fn visible_at(events: &[StoredEvent], valid_at: Timestamp) -> Option<&StructFields<Value>> {
    visible::selected_event(events, valid_at, None)?.operation.document()
}

/// The rows one count counted and their erasure units: what a decision judging the count depends on, as it depends on
/// a row it read ([`ReadSet::dependencies`]). Receipt rows carry no application units and add none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Counted(Dependencies);

impl Counted {
    pub(super) fn extend_row(&mut self, table: &TableRef, iid: Iid, cells: &StructFields<Value>) {
        if *table == receipts_table() { return; }
        self.0.row(table, iid);
        self.0.units(rtdb_typed::erase::unit_columns(table).iter().filter_map(|column| cells.get(*column)).flat_map(attached_units));
    }

    /// Every put among `events`: an over-approximation of the counted version that never misses it.
    pub(super) fn extend_events(&mut self, table: &TableRef, events: &[StoredEvent]) {
        for event in events {
            if let StoredOperation::Put(cells) = &event.operation { self.extend_row(table, event.iid, cells); }
        }
    }

    pub(super) fn union(&mut self, other: Counted) { self.0.extend(other.0); }

    pub(super) fn dependencies(&self) -> &Dependencies { &self.0 }
}

/// The table whose rows a fold row of `table` counts, as its own cells name it: a bound's parent by its table column, a
/// constraint group's count by its key. `None` for a lent block, which names its bound by digest alone.
pub(super) fn folded_table(groups: &TableRef, table: &TableRef, cells: &StructFields<Value>) -> Option<TableRef> {
    if table == groups {
        let Some(Value::Binary(id)) = cells.get("_id") else { return None };
        return crate::history::CountedGroup::counted_table(id);
    }
    // A bound's parent, timeline and end name their table. A block does not.
    let Some(Value::Utf8(name)) = cells.get("table") else { return None };
    let (schema, name) = name.split_once('.')?;
    Some(TableRef::new(schema, name))
}

/// The raw unit ids an attachment cell lists: each binary entry of its list.
pub(super) fn attached_units(cell: &Value) -> Vec<Vec<u8>> {
    match cell {
        Value::List(list) => list.iter().filter_map(|unit| match unit.into_owned() {
            Value::Binary(unit) => Some(unit),
            _ => None,
        }).collect(),
        _ => Vec::new(),
    }
}

pub(super) fn unordered_id(table: &TableRef) -> Anomaly {
    Anomaly::from_code(crate::errors::UNORDERED_ID,
        format!("The table {table} holds an entity whose id is not bytes or a string, so a key range over it has no order"))
}

/// The binary ids in `[lo, hi)`, an empty `hi` unbounded above.
pub(super) fn byte_range(lo: &[u8], hi: &[u8]) -> Result<TypedRange> {
    let end = (!hi.is_empty()).then(|| EntityId::Binary(hi.to_vec()));
    TypedRange::between(&EntityId::Binary(lo.to_vec()), end.as_ref())
}

/// The key bytes a seek's entry names its entity by, as [`key_bytes`] reads them off `_id`.
pub(super) fn id_bytes(id: EntityId) -> Vec<u8> {
    match id {
        EntityId::Binary(bytes) => bytes,
        EntityId::String(text) => text.into_bytes(),
        other => other.handle_bytes(),
    }
}

pub(super) fn key_bytes(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Binary(key) | Value::FixedSizeBinary(key) => Some(key),
        Value::Utf8(key) => Some(key.as_bytes()),
        _ => None,
    }
}

pub(super) fn binary_cell(value: Option<&Value>) -> Option<&[u8]> {
    match value {
        Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => Some(bytes),
        _ => None,
    }
}

pub(super) fn time_cell(value: Option<&Value>) -> Option<Timestamp> {
    match value? {
        Value::I64(micros) | Value::Timestamp { value: micros, .. } => Some(Timestamp(*micros)),
        _ => None,
    }
}

/// Whether a scope that reads `read` could read a row that a batch with `label` changed.
pub(super) fn label_meets(label: &[u8], read: &BTreeSet<Vec<u8>>) -> bool {
    if label == rtdb_fold_core::temporal::time_map::UNKNOWN_LABEL { !read.is_empty() } else { read.contains(label) }
}

pub(super) fn labels_meet(labels: Option<&Value>, read: &BTreeSet<Vec<u8>>) -> bool {
    let meets = |label: &Value| binary_cell(Some(label)).is_some_and(|label| label_meets(label, read));
    match labels {
        Some(Value::List(labels)) => labels.iter().any(|label| meets(&label)),
        Some(Value::Set(labels)) => labels.iter().any(meets),
        _ => false,
    }
}
