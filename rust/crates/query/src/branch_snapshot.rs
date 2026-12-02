use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_columnar::MemoryBudget;
use rtdb_index::{
    IndexBatch, LiveIndex, Snapshot, StoredEvent, StoredOperation, TableCatalog, TransactionBuffer, TrieCatalog,
    branches::{BranchCut, BranchEvent, BranchView, RankedIndexKind, RowImage},
};
use rtdb_trie::TrieConfig;
use rtdb_types::{
    Anomaly, BlockIndex, EntityId, EventPosition, Interval, LogicalType, Result, ScalarType, StructFields, TableRef, Timestamp,
    TransactionKey, TxId, Value,
    rtdb_v1::{Basis, WRITTEN_BASIS_COLUMN},
};

pub fn branch_snapshot(view: &BranchView<'_>, memory: &Arc<MemoryBudget>) -> Result<Snapshot> {
    branch_snapshot_with_ranked_artefacts(view, memory, &BTreeSet::new())
}

pub fn branch_snapshot_with_ranked_artefacts(
    view: &BranchView<'_>, memory: &Arc<MemoryBudget>, ready: &BTreeSet<&str>,
) -> Result<Snapshot> {
    snapshot(view, memory, ready, Contents::All, clear_image)
}

pub fn branch_primary_snapshot(
    view: &BranchView<'_>, memory: &Arc<MemoryBudget>, tables: &BTreeSet<TableRef>,
) -> Result<Snapshot> {
    snapshot(view, memory, &BTreeSet::new(), Contents::Primary { tables, incarnation: None }, clear_image)
}

pub fn branch_primary_snapshot_in(
    view: &BranchView<'_>, memory: &Arc<MemoryBudget>, tables: &BTreeSet<TableRef>, incarnation: [u8; 16],
) -> Result<Snapshot> {
    snapshot(view, memory, &BTreeSet::new(), Contents::Primary { tables, incarnation: Some(incarnation) }, clear_image)
}

pub fn branch_sql_suffix(
    view: &BranchView<'_>, memory: &Arc<MemoryBudget>, after: Basis, changed: &BTreeMap<TableRef, BTreeSet<EntityId>>,
) -> Result<Snapshot> {
    snapshot(view, memory, &BTreeSet::new(), Contents::Suffix { after, changed }, clear_image)
}

pub fn branch_workload_clear_snapshot(
    view: &BranchView<'_>, memory: &Arc<MemoryBudget>, tables: &BTreeSet<TableRef>,
) -> Result<Snapshot> {
    snapshot(view, memory, &BTreeSet::new(), Contents::WorkloadClear(tables), clear_image)
}

pub fn branch_workload_custody_snapshot(
    view: &BranchView<'_>, memory: &Arc<MemoryBudget>, groups: &BTreeSet<[u8; 16]>,
) -> Result<Snapshot> {
    snapshot(view, memory, &BTreeSet::new(), Contents::WorkloadCustody(groups), clear_image)
}

pub fn branch_family_review_snapshot(
    view: &BranchView<'_>, memory: &Arc<MemoryBudget>, table: &TableRef, event: &BranchEvent,
) -> Result<Snapshot> {
    snapshot(view, memory, &BTreeSet::new(), Contents::FamilyReview(table, event), |image| {
        Ok(image.cells.get("_id").cloned().map(|id| ("_id".into(), id)).into_iter().collect())
    })
}

fn clear_image(image: &RowImage) -> Result<StructFields<Value>> {
    if image.custody_payload.is_some() {
        return Err(Anomaly::unsupported("rtdb/row-custody", "The query route has no protected value reader"));
    }
    Ok(image.cells.clone())
}

pub fn branch_snapshot_with(
    view: &BranchView<'_>, memory: &Arc<MemoryBudget>,
    open_image: impl FnMut(&RowImage) -> Result<StructFields<Value>>,
) -> Result<Snapshot> {
    snapshot(view, memory, &BTreeSet::new(), Contents::All, open_image)
}

#[derive(Clone, Copy)]
enum Contents<'a> {
    All,
    Primary { tables: &'a BTreeSet<TableRef>, incarnation: Option<[u8; 16]> },
    Suffix { after: Basis, changed: &'a BTreeMap<TableRef, BTreeSet<EntityId>> },
    WorkloadClear(&'a BTreeSet<TableRef>),
    WorkloadCustody(&'a BTreeSet<[u8; 16]>),
    FamilyReview(&'a TableRef, &'a BranchEvent),
}

fn snapshot(
    view: &BranchView<'_>, memory: &Arc<MemoryBudget>, ready: &BTreeSet<&str>, contents: Contents<'_>,
    mut open_image: impl FnMut(&RowImage) -> Result<StructFields<Value>>,
) -> Result<Snapshot> {
    let includes = |table: &TableRef| match contents {
        Contents::All | Contents::Suffix { .. } => true,
        Contents::Primary { tables, .. } | Contents::WorkloadClear(tables) => tables.contains(table),
        Contents::WorkloadCustody(_) => false,
        Contents::FamilyReview(selected, _) => selected == table,
    };
    let tables = Arc::new(TableCatalog::default());
    let tries = Arc::new(TrieCatalog::default());
    let block = if matches!(contents, Contents::Suffix { .. }) { BlockIndex(1) } else { BlockIndex(0) };
    let mut events = BTreeMap::new();
    for (table, _) in view.tables() {
        if !includes(table) { continue; }
        let ids = match contents {
            Contents::Suffix { changed, .. } => changed.get(table).map(|ids| ids.iter().collect()).unwrap_or_default(),
            _ => view.ids(table),
        };
        for id in ids {
            if matches!(contents, Contents::FamilyReview(_, selected) if id != &selected.id) { continue; }
            for event in view.history(table, id) {
                if matches!(contents, Contents::Suffix { after, .. } if event.cut.basis <= after) { continue; }
                if matches!(contents, Contents::FamilyReview(_, selected) if !std::ptr::eq(event, selected)) { continue; }
                let target: &mut Vec<_> = events.entry(event.cut.basis).or_default();
                let put_until = event.image.as_ref().map(|image| {
                    image.expires_at.unwrap_or(event.valid.upper()).clamp(event.valid.lower(), event.valid.upper())
                }).unwrap_or(event.valid.lower());
                if let Some(image) = &event.image
                    && put_until > event.valid.lower()
                {
                    target.push((table, id, Interval::new(event.valid.lower(), put_until)?, event.cut, Some((image.as_ref(), event.written_basis()))));
                }
                if put_until < event.valid.upper() {
                    target.push((table, id, Interval::new(put_until, event.valid.upper())?, event.cut, None));
                }
            }
        }
    }

    let head = view.cut();
    let mut table_events: BTreeMap<&TableRef, Vec<StoredEvent>> = BTreeMap::new();
    let mut scratch = memory.reserve(0)?;
    let mut scratch_bytes = 0usize;
    for (basis, basis_events) in events {
        let system_time = basis_events.first().map_or(head.system_time, |(_, _, _, cut, _)| cut.system_time);
        let transaction = tx_key(BranchCut { basis, system_time })?.tx_id;
        let mut ordinal = 0u64;
        for (table, id, valid_time, _, image) in basis_events {
            let operation = if let Some((image, written)) = image {
                let mut cells = open_image(image)?;
                let written = match contents {
                    Contents::Primary { incarnation: Some(incarnation), .. } =>
                        written.map(|basis| Basis::new(incarnation, basis.position())),
                    _ => written,
                };
                cells.insert(WRITTEN_BASIS_COLUMN.into(), written.map_or(Value::Null, basis_value));
                cells.values_mut().try_for_each(Value::admit_object_dates)?;
                let doc_bytes = Value::document_retained_bytes(&cells)?;
                scratch_bytes = scratch_bytes.checked_add(doc_bytes).and_then(|n| n.checked_add(128))
                    .ok_or_else(|| Anomaly::incorrect("rtdb/snapshot-size", "Snapshot event staging size overflow"))?;
                StoredOperation::Put(cells)
            } else {
                scratch_bytes = scratch_bytes.checked_add(128)
                    .ok_or_else(|| Anomaly::incorrect("rtdb/snapshot-size", "Snapshot event staging size overflow"))?;
                StoredOperation::Delete
            };
            if scratch_bytes > scratch.bytes() {
                Arc::get_mut(&mut scratch)
                    .expect("exclusive snapshot staging reservation")
                    .grow_to(scratch_bytes)?;
            }
            let event_ordinal = ordinal;
            ordinal = ordinal.checked_add(1)
                .ok_or_else(|| Anomaly::incorrect("rtdb/event-ordinal", "Event ordinal exhausted"))?;
            table_events.entry(table).or_default().push(StoredEvent {
                position: Some(EventPosition { transaction, ordinal: event_ordinal }),
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: view.physical_iid(table, id),
                system_from: system_time,
                valid_time,
                operation,
                recency: None,
            });
        }
    }

    let mut live_index = LiveIndex::new(block, None, TrieConfig::default());
    for (table, definition) in view.tables() {
        if !includes(table) { continue; }
        let mut columns = definition.schema.columns();
        if matches!(contents, Contents::FamilyReview(..)) {
            columns.retain(|name, _| name == "_id");
        }
        columns.insert(WRITTEN_BASIS_COLUMN.into(), LogicalType::Scalar(ScalarType::Binary));
        let batch = match table_events.remove(table).filter(|events| !events.is_empty()) {
            Some(events) => Some(IndexBatch::from_events(&events, &columns, memory)?),
            None => None,
        };
        live_index = live_index.with_snapshot_table(table.clone(), columns, batch, head.system_time)?;
    }
    drop(table_events);
    drop(scratch);
    let mut live = Arc::new(live_index);
    let before = Snapshot::new(Arc::clone(&tries), Arc::clone(&tables), Arc::clone(&live));
    let mut buffer = TransactionBuffer::new(before, tx_key(head)?, Arc::clone(memory))?;
    match contents {
        Contents::All | Contents::Suffix { .. } => {
            append_lineage(view, &mut buffer)?;
            append_ordered_indexes(view, &mut buffer, None)?;
            append_ranked_indexes(view, &mut buffer, ready)?;
            append_count_constraints(view, &mut buffer, None)?;
            append_custody_inventory(view, &mut buffer, None)?;
            append_custody_placements(view, &mut buffer, None)?;
        }
        Contents::WorkloadClear(tables) => {
            append_ordered_indexes(view, &mut buffer, Some(tables))?;
            append_count_constraints(view, &mut buffer, Some(tables))?;
        }
        Contents::WorkloadCustody(groups) => {
            append_custody_inventory(view, &mut buffer, Some(groups))?;
            append_custody_placements(view, &mut buffer, Some(groups))?;
        }
        Contents::Primary { .. } | Contents::FamilyReview(..) => {}
    }
    live = Arc::new(live.apply(&buffer.stage()?)?);
    Ok(Snapshot::new(tries, tables, live))
}

fn tx_key(cut: BranchCut) -> Result<TransactionKey> {
    let position = i64::try_from(cut.basis.position())
        .map_err(|_| Anomaly::unsupported("rtdb/query-basis", "SQL does not support this journal position"))?;
    Ok(TransactionKey { tx_id: TxId(position), system_time: cut.system_time })
}

fn append_lineage(view: &BranchView<'_>, buffer: &mut TransactionBuffer) -> Result<()> {
    let table = TableRef::new("xt", "branch_lineage");
    for row in view.lineage() {
        let (parent, base) = row.base.map_or((Value::Null, Value::Null), |(branch, base)| {
            (Value::Utf8(branch), basis_value(base))
        });
        let id = EntityId::String(row.branch.clone());
        let cells = StructFields::from([
            ("_id".into(), id.as_value()),
            ("branch".into(), Value::Utf8(row.branch)),
            ("base_branch".into(), parent),
            ("base_basis".into(), base),
            ("created_basis".into(), basis_value(row.created)),
            ("writable".into(), Value::Bool(row.writable)),
            ("expires_at".into(), row.expires_at.map_or(Value::Null, |at: Timestamp| Value::I64(at.0))),
            ("dropped_basis".into(), row.dropped.map_or(Value::Null, basis_value)),
        ]);
        buffer.put(table.clone(), cells, Interval::ALL)?;
    }
    Ok(())
}

fn append_ordered_indexes(
    view: &BranchView<'_>, buffer: &mut TransactionBuffer, tables: Option<&BTreeSet<TableRef>>,
) -> Result<()> {
    let catalog = TableRef::new("xt", "ordered_indexes");
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let columns = StructFields::from([
        ("_id".into(), text.clone()),
        ("schema_name".into(), text.clone()),
        ("table_name".into(), text.clone()),
        ("columns".into(), LogicalType::list(text)),
        ("version".into(), LogicalType::Scalar(ScalarType::I64)),
    ]);
    buffer.declare_table(catalog.clone(), columns.keys().cloned())?;
    buffer.declare_document_types(&catalog, &columns)?;
    for (table, definition) in view.tables() {
        if tables.is_some_and(|tables| !tables.contains(table)) { continue; }
        for index in definition.indexes.values() {
            let basis = view.index_version(table, index).ok_or_else(|| {
                Anomaly::fault("rtdb/index-version", "The index has no declaration at the selected cut")
            })?;
            let cells = StructFields::from([
                ("_id".into(), Value::Utf8(index.name.clone())),
                ("schema_name".into(), Value::Utf8(table.schema.clone())),
                ("table_name".into(), Value::Utf8(table.table.clone())),
                ("columns".into(), Value::list(index.columns().map(|name| Value::Utf8(name.into())).collect())),
                ("version".into(), Value::I64(tx_key(BranchCut { basis, system_time: view.cut().system_time })?.tx_id.0)),
            ]);
            buffer.put(catalog.clone(), cells, Interval::ALL)?;
        }
    }
    Ok(())
}

fn append_count_constraints(
    view: &BranchView<'_>, buffer: &mut TransactionBuffer, tables: Option<&BTreeSet<TableRef>>,
) -> Result<()> {
    let catalog = TableRef::new("xt", "count_constraints");
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let binary = LogicalType::Scalar(ScalarType::Binary);
    let columns = StructFields::from([
        ("_id".into(), text.clone()),
        ("schema_name".into(), text.clone()),
        ("table_name".into(), text.clone()),
        ("constraint_name".into(), text.clone()),
        ("index_name".into(), text.clone()),
        ("group_column".into(), text.clone()),
        ("predicate_columns".into(), LogicalType::list(text)),
        ("predicate_values".into(), LogicalType::list(binary.clone())),
        ("prefix_bytes".into(), LogicalType::Scalar(ScalarType::U64)),
        ("lower_key".into(), binary.clone()),
        ("upper_key".into(), binary),
        ("valid_at_micros".into(), LogicalType::Scalar(ScalarType::I64)),
        ("maximum".into(), LogicalType::Scalar(ScalarType::U64)),
    ]);
    buffer.declare_table(catalog.clone(), columns.keys().cloned())?;
    buffer.declare_document_types(&catalog, &columns)?;
    for (table, name, range) in view.count_constraints() {
        if tables.is_some_and(|tables| !tables.contains(table)) { continue; }
        let mut cells = count_constraint_row(table, name, range.valid_at, range.n);
        cells.insert("index_name".into(), Value::Utf8(range.index.clone()));
        cells.insert("lower_key".into(), range.lower.clone().map_or(Value::Null, Value::Binary));
        cells.insert("upper_key".into(), range.upper.clone().map_or(Value::Null, Value::Binary));
        buffer.put(catalog.clone(), cells, Interval::ALL)?;
    }
    for (table, name, rule) in view.grouped_constraints() {
        if tables.is_some_and(|tables| !tables.contains(table)) { continue; }
        let mut cells = count_constraint_row(table, name, rule.valid_at, rule.n);
        cells.insert("group_column".into(), Value::Utf8(rule.column.clone()));
        cells.insert("prefix_bytes".into(), rule.prefix_bytes.map_or(Value::Null, |width| Value::U64(width.into())));
        cells.insert("predicate_columns".into(), Value::list(rule.equals.keys().cloned().map(Value::Utf8).collect()));
        cells.insert("predicate_values".into(), Value::list(rule.equals.values().cloned().map(Value::Binary).collect()));
        buffer.put(catalog.clone(), cells, Interval::ALL)?;
    }
    Ok(())
}

fn append_ranked_indexes(view: &BranchView<'_>, buffer: &mut TransactionBuffer, ready: &BTreeSet<&str>) -> Result<()> {
    let catalog = TableRef::new("xt", "ranked_indexes");
    let search = TableRef::new("xt", "search_indexes");
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let integer = LogicalType::Scalar(ScalarType::I64);
    let boolean = LogicalType::Scalar(ScalarType::Bool);
    let shared = StructFields::from([
        ("_id".into(), text.clone()),
        ("schema_name".into(), text.clone()),
        ("table_name".into(), text.clone()),
        ("columns".into(), LogicalType::list(text.clone())),
        ("version".into(), integer.clone()),
    ]);
    let mut search_columns = shared.clone();
    search_columns.insert("analyzer".into(), text.clone());
    search_columns.insert("history".into(), boolean.clone());
    let mut catalog_columns = search_columns.clone();
    for field in ["kind", "geometry_encoding", "method", "serving_mode"] {
        catalog_columns.insert(field.into(), text.clone());
    }
    catalog_columns.insert("dimensions".into(), integer);
    catalog_columns.insert("recall".into(), LogicalType::Scalar(ScalarType::F64));
    catalog_columns.insert("artefacts_ready".into(), boolean.clone());
    catalog_columns.insert("approximate".into(), boolean);
    buffer.declare_table(catalog.clone(), catalog_columns.keys().cloned())?;
    buffer.declare_document_types(&catalog, &catalog_columns)?;
    for (table, definition) in view.tables() {
        for (name, declaration) in &definition.ranked_indexes {
            let ranked = &declaration.definition;
            let version = i64::try_from(declaration.position)
                .map_err(|_| Anomaly::unsupported("rtdb/query-basis", "SQL does not support this declaration position"))?;
            let mut row = StructFields::from([
                ("_id".into(), Value::Utf8(name.clone())),
                ("schema_name".into(), Value::Utf8(table.schema.clone())),
                ("table_name".into(), Value::Utf8(table.table.clone())),
                ("columns".into(), Value::list(ranked.columns.iter().cloned().map(Value::Utf8).collect())),
                ("version".into(), Value::I64(version)),
            ]);
            let kind = match &ranked.kind {
                RankedIndexKind::Search { analyzer, history } => {
                    row.insert("analyzer".into(), Value::Utf8(analyzer.clone()));
                    row.insert("history".into(), Value::Bool(*history));
                    buffer.put(search.clone(), row.clone(), Interval::ALL)?;
                    "search"
                }
                RankedIndexKind::Spatial { geometry_encoding } => {
                    row.insert("geometry_encoding".into(), Value::Utf8(geometry_encoding.clone()));
                    "spatial"
                }
                RankedIndexKind::Ivf { dimensions, recall_bits } => {
                    row.insert("method".into(), Value::Utf8("ivf".into()));
                    row.insert("dimensions".into(), Value::I64(i64::from(*dimensions)));
                    row.insert("recall".into(), Value::F64(f64::from_bits(*recall_bits)));
                    "vector"
                }
            };
            row.insert("kind".into(), Value::Utf8(kind.into()));
            row.insert("serving_mode".into(), Value::Utf8("exact-sql".into()));
            row.insert("artefacts_ready".into(), Value::Bool(ready.contains(name.as_str())));
            row.insert("approximate".into(), Value::Bool(false));
            buffer.put(catalog.clone(), row, Interval::ALL)?;
        }
    }
    Ok(())
}

fn count_constraint_row(table: &TableRef, name: &str, valid_at: Option<Timestamp>, maximum: u64) -> StructFields<Value> {
    let id = format!("{}:{}{}:{}{name}", table.schema.len(), table.schema, table.table.len(), table.table);
    StructFields::from([
        ("_id".into(), Value::Utf8(id)),
        ("schema_name".into(), Value::Utf8(table.schema.clone())),
        ("table_name".into(), Value::Utf8(table.table.clone())),
        ("constraint_name".into(), Value::Utf8(name.into())),
        ("valid_at_micros".into(), valid_at.map_or(Value::Null, |at| Value::I64(at.0))),
        ("maximum".into(), Value::U64(maximum)),
    ])
}

fn append_custody_inventory(
    view: &BranchView<'_>, buffer: &mut TransactionBuffer, groups: Option<&BTreeSet<[u8; 16]>>,
) -> Result<()> {
    let catalog = TableRef::new("xt", "custody_groups");
    let binary = LogicalType::Scalar(ScalarType::Binary);
    let columns = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ("inventory_sha256".into(), binary.clone()),
        ("placements".into(), LogicalType::Scalar(ScalarType::U64)),
        ("revoked_at".into(), binary),
    ]);
    buffer.declare_table(catalog.clone(), columns.keys().cloned())?;
    buffer.declare_document_types(&catalog, &columns)?;
    for entry in view.custody_inventories() {
        if groups.is_some_and(|groups| !groups.contains(&entry.group)) { continue; }
        let cells = StructFields::from([
            ("_id".into(), Value::Utf8(format!("{:032x}", u128::from_be_bytes(entry.group)))),
            ("inventory_sha256".into(), Value::Binary(entry.sha256.to_vec())),
            ("placements".into(), Value::U64(entry.placements)),
            ("revoked_at".into(), entry.revoked_at.map_or(Value::Null, basis_value)),
        ]);
        buffer.put(catalog.clone(), cells, Interval::ALL)?;
    }
    Ok(())
}

fn append_custody_placements(
    view: &BranchView<'_>, buffer: &mut TransactionBuffer, groups: Option<&BTreeSet<[u8; 16]>>,
) -> Result<()> {
    let catalog = TableRef::new("xt", "custody_placements");
    let binary = LogicalType::Scalar(ScalarType::Binary);
    let columns = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ("group_id".into(), binary.clone()),
        ("enrolled_basis".into(), binary.clone()),
        ("reservation_sha256".into(), binary.clone()),
        ("occurrence_sha256".into(), binary.clone()),
        ("carrier_sha256".into(), binary.clone()),
        ("written_basis".into(), binary.clone()),
        ("ordinal".into(), LogicalType::Scalar(ScalarType::U64)),
        ("reviewed_branch".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ("reviewed_basis".into(), binary.clone()),
        ("reviewed_valid_at_micros".into(), LogicalType::Scalar(ScalarType::I64)),
        ("reviewed_inventory_sha256".into(), binary.clone()),
        ("reviewed_original_sha256".into(), binary.clone()),
        ("reviewed_source_sha256".into(), binary.clone()),
        ("review_sha256".into(), binary.clone()),
        ("reviewed_carrier_sha256".into(), binary.clone()),
        ("reviewed_link_sha256".into(), binary.clone()),
        ("reviewed_link_id".into(), binary.clone()),
        ("reviewed_target_table".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ("reviewed_target_id".into(), binary.clone()),
        ("reviewed_written_valid_from_micros".into(), LogicalType::Scalar(ScalarType::I64)),
        ("reviewed_written_valid_to_micros".into(), LogicalType::Scalar(ScalarType::I64)),
        ("reviewed_envelope_sha256".into(), binary.clone()),
        ("reviewed_reserve_key".into(), binary.clone()),
        ("reviewed_activation_key".into(), binary),
    ]);
    buffer.declare_table(catalog.clone(), columns.keys().cloned())?;
    buffer.declare_document_types(&catalog, &columns)?;
    let binary = |bytes: [u8; 32]| Value::Binary(bytes.to_vec());
    for entry in view.custody_placements() {
        if groups.is_some_and(|groups| !groups.contains(&entry.group)) { continue; }
        let mut cells = StructFields::from([
            ("_id".into(), Value::Utf8(format!("{:032x}", u128::from_be_bytes(entry.placement_id)))),
            ("group_id".into(), Value::Binary(entry.group.to_vec())),
            ("enrolled_basis".into(), basis_value(entry.enrolled)),
            ("reservation_sha256".into(), entry.reservation.map_or(Value::Null, binary)),
            ("occurrence_sha256".into(), entry.occurrence.map_or(Value::Null, |occurrence| binary(occurrence.commitment(entry.group)))),
            ("carrier_sha256".into(), entry.occurrence.map_or(Value::Null, |occurrence| binary(occurrence.carrier_sha256))),
            ("written_basis".into(), entry.occurrence.map_or(Value::Null, |occurrence| basis_value(occurrence.written))),
            ("ordinal".into(), entry.occurrence.map_or(Value::Null, |occurrence| Value::U64(occurrence.ordinal))),
        ]);
        if let Some((reviewed, reservation)) = entry.reviewed {
            cells.extend([
                ("reviewed_branch".into(), Value::Utf8(reviewed.source.branch.clone())),
                ("reviewed_basis".into(), basis_value(reviewed.source.basis)),
                ("reviewed_valid_at_micros".into(), Value::I64(reviewed.source.valid_at.0)),
                ("reviewed_inventory_sha256".into(), binary(reviewed.source.inventory_sha256)),
                ("reviewed_original_sha256".into(), binary(reservation.original)),
                ("reviewed_source_sha256".into(), binary(reservation.source)),
                ("review_sha256".into(), binary(reservation.review_sha256)),
                ("reviewed_carrier_sha256".into(), binary(reservation.carrier_sha256)),
                ("reviewed_link_sha256".into(), binary(reservation.link_sha256)),
                ("reviewed_link_id".into(), Value::Binary(reservation.link.to_vec())),
                ("reviewed_target_table".into(), Value::Utf8(format!("{}.{}", reservation.target.table.schema, reservation.target.table.table))),
                ("reviewed_target_id".into(), Value::Binary(reservation.target.id.handle_bytes())),
                ("reviewed_reserve_key".into(), Value::Binary(reviewed.receipt_key.clone())),
            ]);
            if let Some(occurrence) = entry.occurrence {
                cells.extend([
                    ("reviewed_written_valid_from_micros".into(), Value::I64(occurrence.target.valid.lower().0)),
                    ("reviewed_written_valid_to_micros".into(), Value::I64(occurrence.target.valid.upper().0)),
                    ("reviewed_envelope_sha256".into(), binary(occurrence.envelope_sha256)),
                    ("reviewed_activation_key".into(), Value::Binary(occurrence.receipt_key.clone())),
                ]);
            }
        }
        buffer.put(catalog.clone(), cells, Interval::ALL)?;
    }
    Ok(())
}

fn basis_value(basis: Basis) -> Value { Value::Binary(basis.to_bytes().to_vec()) }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::branches::{BranchEffect, BranchIndex, WrittenVersion};
    use rtdb_types::rtdb_v1::{At, Layer, MAIN_BRANCH};

    fn write_row(
        index: &mut BranchIndex, position: u64, system_time: i64, id: i64, label: Option<&str>,
    ) -> Result<()> {
        let cut = BranchCut {
            basis: Basis::new(index.head().basis.incarnation(), position),
            system_time: Timestamp(system_time),
        };
        index.advance(cut)?;
        index.apply(BranchEffect::Write {
            branch: MAIN_BRANCH.into(),
            table: TableRef::new("public", "items"),
            event: BranchEvent {
                id: EntityId::Integer(id),
                valid: Interval::new(cut.system_time, Timestamp::MAX)?,
                cut,
                written: WrittenVersion::Branch,
                image: label.map(|label| Arc::new(RowImage {
                    cells: StructFields::from([
                        ("_id".into(), Value::I64(id)),
                        ("label".into(), Value::Utf8(label.into())),
                    ]),
                    expires_at: None,
                    custody_group: None,
                    custody_payload: None,
                })),
            },
        })
    }

    #[test]
    fn branch_snapshot_coalesces_multi_transaction_history_into_one_batch() -> Result<()> {
        let mut index = BranchIndex::new([7u8; 16]);
        for i in 1..=500u64 {
            write_row(&mut index, i, (i as i64) * 1_000, i as i64, Some(&format!("v1-{i}")))?;
        }
        write_row(&mut index, 501, 501_000, 1, Some("v2-1"))?;
        write_row(&mut index, 502, 502_000, 2, None)?;

        let memory = MemoryBudget::new(8 << 20);
        let view = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(600_000))?;
        let snap = branch_snapshot(&view, &memory)?;
        let retained = memory.used_bytes();
        assert!(retained < (512 << 10), "expected coalesced 502-tx snapshot < 512 KiB, got {retained} bytes");

        let segments = snap.segments(&TableRef::new("public", "items"));
        assert_eq!(segments.len(), 1);
        let table = &segments[0];
        assert_eq!(table.row_count(), 502);

        let id1_events: Vec<_> = table.iid_headers(EntityId::Integer(1).iid())?.collect();
        assert_eq!(id1_events.len(), 2);
        assert_eq!(id1_events[0].system_from, Timestamp(501_000));
        assert_eq!(id1_events[1].system_from, Timestamp(1_000));

        let id2_events: Vec<_> = table.iid_headers(EntityId::Integer(2).iid())?.collect();
        assert_eq!(id2_events.len(), 2);
        assert_eq!(id2_events[0].system_from, Timestamp(502_000));
        assert_eq!(id2_events[0].op, rtdb_types::EventOp::Delete);
        assert_eq!(id2_events[1].system_from, Timestamp(2_000));

        drop(segments);
        drop(snap);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }
}
