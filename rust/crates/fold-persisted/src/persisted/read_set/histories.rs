use super::*;

#[path = "histories_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod histories_step;
use histories_step as step;

/// Resolves the labels of the exact signed document versions selected by a bitemporal read, omitting those the reader
/// may not see and, where the read judges lifetimes, those expired at `live_at`.
/// The held snapshot supplies fork caps, erasures and private writes.
pub async fn label_index_versions(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, label_column: Option<&str>, live_at: Option<Timestamp>,
    mut versions: BTreeSet<rtdb_index::projection::VersionId>,
    visibility: &rtdb_domain::scope::StatementScope, cancellation: &CancellationToken,
) -> Result<BTreeMap<rtdb_index::projection::VersionId, rtdb_text_epochs::epochs::TextLabel>> {
    if step::complete(versions.len()) { return Ok(BTreeMap::new()); }
    let _reservation = memory.reserve(step::label_bytes(versions.len()))?;
    let iids: Vec<_> = versions.iter().map(|version| Iid(version.iid)).collect::<BTreeSet<_>>().into_iter().collect();
    let reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    let visibility_column = label_column.map(|column| rtdb_domain::scope::ScopeTagColumn { column: column.to_owned() });
    let columns: Vec<_> = label_column.into_iter().chain(live_at.map(|_| rtdb_schema::model::EXPIRES)).map(str::to_owned).collect();
    let mut admitted = BTreeMap::new();
    reader.visit_selected(table, EventSelection::Selected(&iids), Some(&columns), &mut |event| {
        if cancellation.is_cancelled() {
            return Err(Anomaly::from_code(rtdb_catalog::errors::CANCELLED, "Text statistics read cancelled"));
        }
        let version = crate::persisted::section_read::derive::version_of(&event);
        if let StoredOperation::Put(cells) = &event.operation
            && versions.remove(&version)
        {
            let label = visibility_column.as_ref().and_then(|visibility| visibility.label(cells));
            let live = label_live(cells, live_at)?;
            let visible = visibility.admits_winner().map_err(Anomaly::from)?;
            if step::show_label(visible, live) {
                admitted.insert(version, label.map(|label| snapshot.lineage_keys().text_statistics_label(label)));
            }
        }
        Ok(())
    }).await?;
    if !step::complete(versions.len()) { return Err(crate::persisted::section_read::section_missing(table)); }
    Ok(admitted)
}

fn label_live(cells: &StructFields<Value>, live_at: Option<Timestamp>) -> Result<bool> {
    match live_at {
        Some(at) => Ok(rtdb_domain::liveness::expiry_live_at(stored_expiry(cells)?, at.0)),
        None => Ok(true),
    }
}

/// When the lifetime of a stored document ends, `None` where it has none.
pub fn stored_expiry(cells: &StructFields<Value>) -> Result<Option<i64>> {
    match cells.get(rtdb_schema::model::EXPIRES) {
        None | Some(Value::Null | Value::Undefined) => Ok(None),
        Some(Value::Timestamp { value, unit, .. }) => unit.rescale_ticks(*value, rtdb_storage_encoding::logical::TimeUnit::Microsecond).map(Some),
        Some(_) => Err(Anomaly::from_code(crate::errors::EVENT_ROW, "A stored expiry is not a timestamp")),
    }
}

/// Projects retained puts, including versions in historical files, while their event pages are readable.
pub async fn retained_table_history<T: Send>(
    head: &crate::HeadState, storage: &Arc<BufferPool>, table: &TableRef, admission: &mut Admission,
    project: impl Fn(&EventRef<'_>) -> Result<Option<T>> + Send + Sync,
) -> Result<Vec<T>> {
    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(admission.reservation_mut().budget()))?;
    let open = reader.projection(table, &project);
    let mut charge = Charge { admission, bytes: 0 };
    let mut rows = BTreeMap::<Iid, Vec<ProjectedEvent<T>>>::new();
    let mut retain = |batch: &EventBatch, row, header: EventHeader| -> Result<()> {
        if !step::project_header(reader.admits_header(header), header.op == EventOp::Put, header.op == EventOp::Erase) {
            return Ok(());
        }
        let Some(event) = open(EventSource::Batch(batch), row, header)? else { return Ok(()); };
        let Some(document) = step::charge_document(event.put.is_some(), event.header.op == EventOp::Erase) else {
            return Ok(());
        };
        let bytes = if document { batch.borrow_event(row)?.document_allocation_bound()? } else { 0 };
        charge.hold(step::event_charge(EVENT_OVERHEAD, bytes))?;
        rtdb_storage_encoding::rows::push_under(&mut rows, header.iid, event);
        Ok(())
    };
    visit_history(&reader, storage, table, &mut retain).await?;
    Ok(retained_puts(rows))
}

async fn visit_history(
    reader: &Reader<'_>, storage: &Arc<BufferPool>, table: &TableRef,
    retain: &mut (impl FnMut(&EventBatch, usize, EventHeader) -> Result<()> + Send),
) -> Result<()> {
    for segment in reader.snapshot.iter_segments(table) {
        for row in segment.ordered_events()? {
            retain(row.source.batch.view(), row.source.row, row.header)?;
        }
    }
    if let Some(entry) = reader.snapshot.table_entry(table) {
        let cold_tries = reader.resolve_cold_files(table, None).await?;
        for trie in reader.files(table, None)?.into_iter().chain(cold_tries.iter()) {
            super::super::page_reader::visit_full_trie_events(
                storage, &reader.memory, &reader.cancellation, &entry.slug, trie, |batch| {
                    for row in 0..batch.len() {
                        let header = batch.header(row)?;
                        if let Some(header) = trie.clip_header(header) { retain(batch, row, header)?; }
                    }
                    Ok(())
                },
            ).await?;
        }
    }
    Ok(())
}

fn retained_puts<T>(rows: BTreeMap<Iid, Vec<ProjectedEvent<T>>>) -> Vec<T> {
    let mut puts = Vec::new();
    for mut events in rows.into_values() {
        events.sort_by_key(|event| std::cmp::Reverse(event.header.precedence()));
        puts.extend(events.into_iter().take_while(|event| step::before_erase(event.header.op == EventOp::Erase)).filter_map(|event| event.put));
    }
    puts
}

/// Every entity of `table` that some version at or below `head`'s cut put under one of `iids`, at any system or valid
/// time: deleted entities and those only a historical file holds included, those the lineage's erasures already hide
/// excepted. Every event matched is charged to `admission`.
pub async fn entities_ever(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, iids: &BTreeSet<Iid>, admission: &mut Admission,
) -> Result<BTreeMap<Iid, EntityId>> {
    let columns = ["_id".to_owned()];
    scan_entities(head, storage, table, iids, admission, &columns, |id, _| id).await
}

/// The entities of `table` that one of `iids` names, as [`entities_ever`] finds them, each with its value of the
/// `locality` column as the put that named it holds it: the locality value of a row of a table placed by that column
/// (SHARD-v1 §7). `None` where no `locality` is asked for, or where that put holds it null, absent or of a type no id
/// takes.
pub async fn located_entities_ever(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, locality: Option<&str>, iids: &BTreeSet<Iid>,
    admission: &mut Admission,
) -> Result<BTreeMap<Iid, (EntityId, Option<EntityId>)>> {
    let columns: Vec<String> = std::iter::once("_id".to_owned()).chain(locality.map(str::to_owned)).collect();
    let located = |cells: &StructFields<Value>| locality.and_then(|column| cells.get(column)?.owned_entity_id().ok());
    scan_entities(head, storage, table, iids, admission, &columns, |id, cells| (id, located(cells))).await
}

async fn scan_entities<T: Send>(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, iids: &BTreeSet<Iid>, admission: &mut Admission,
    columns: &[String], project: impl Fn(EntityId, &StructFields<Value>) -> T + Send + Sync,
) -> Result<BTreeMap<Iid, T>> {
    let named = BTreeSet::from([table.clone()]);
    let missing = head.unresident(&named);
    let resident;
    let head = if step::resident(missing.len()) { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let reader = Reader::history(head, storage, Arc::clone(admission.reservation_mut().budget()))?;
    let mut charge = Charge { admission, bytes: 0 };
    let mut found = BTreeMap::new();
    for iid in iids {
        reader.visit_selected(table, EventSelection::Span(*iid, *iid), Some(columns), &mut |event| {
            let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
            if let Some(id) = step::first_identity(cells.get("_id"), found.contains_key(&event.iid)) {
                charge.event(&event)?;
                found.insert(event.iid, project(id.owned_entity_id()?, cells));
            }
            Ok(())
        }).await?;
    }
    Ok(found)
}
