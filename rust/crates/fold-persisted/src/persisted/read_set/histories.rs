use super::*;

/// Resolves the labels of the exact signed document versions selected by a bitemporal read.
/// The held snapshot supplies fork caps, erasures and private writes.
pub async fn label_index_versions(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, label_column: &str,
    mut versions: BTreeSet<rtdb_index::projection::VersionId>,
    visibility: &rtdb_value::labels::ReadVisibility, cancellation: &CancellationToken,
) -> Result<BTreeMap<rtdb_index::projection::VersionId, rtdb_text_epochs::epochs::TextLabel>> {
    if versions.is_empty() { return Ok(BTreeMap::new()); }
    let _reservation = memory.reserve(versions.len().saturating_mul(96))?;
    let iids: Vec<_> = versions.iter().map(|version| Iid(version.iid)).collect::<BTreeSet<_>>().into_iter().collect();
    let reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    let visibility_column = rtdb_value::labels::Visibility { column: label_column.to_owned() };
    let mut admitted = BTreeMap::new();
    reader.visit_selected(table, EventSelection::Selected(&iids), Some(&[label_column.to_owned()]), &mut |event| {
        if cancellation.is_cancelled() {
            return Err(Anomaly::from_code(rtdb_catalog::errors::CANCELLED, "Text statistics read cancelled"));
        }
        let version = crate::index::derive::version_of(&event);
        if let StoredOperation::Put(cells) = &event.operation
            && versions.remove(&version)
        {
            let label = visibility_column.label(cells);
            if visibility.admits_winner(true, label).map_err(Anomaly::from)? {
                admitted.insert(version, label.map(|label| snapshot.lineage_keys().text_statistics_label(label)));
            }
        }
        Ok(())
    }).await?;
    if !versions.is_empty() { return Err(crate::index::section_missing(table)); }
    Ok(admitted)
}

/// Selected retained versions of a binary-keyed table, including versions in historical files.
/// Whole-entity erases accompany selected puts so a caller cannot recover a put the erase covered.
pub async fn retained_table_history(
    head: &crate::HeadState, storage: &Arc<BufferPool>, table: &TableRef, admission: &mut Admission,
    select: impl Fn(&StructFields<Value>) -> Result<bool> + Send + Sync,
) -> Result<Vec<(Vec<u8>, Vec<StoredEvent>)>> {
    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(admission.reservation_mut().budget()))?;
    let mut charge = Charge { admission, bytes: 0 };
    let mut rows = BTreeMap::<Iid, (Option<Vec<u8>>, Vec<StoredEvent>)>::new();
    reader.visit(table, (Iid::MIN, Iid::MAX), &mut |event| {
        let key = match &event.operation {
            StoredOperation::Put(cells) if select(cells)? => {
                Some(cells.get("_id").and_then(key_bytes).ok_or_else(|| unordered_id(table))?)
            }
            StoredOperation::Erase => None,
            _ => return Ok(()),
        };
        charge.event(&event)?;
        let row = rows.entry(event.iid).or_default();
        if row.0.is_none() {
            row.0 = key.map(<[u8]>::to_vec);
        }
        row.1.push(event);
        Ok(())
    }).await?;
    Ok(rows.into_values().filter_map(|(key, mut events)| {
        newest_first(&mut events);
        Some((key?, events))
    }).collect())
}

/// Every entity of `table` that some version at or below `head`'s cut put under one of `iids`, at any system or valid
/// time: deleted entities and those only a historical file holds included, those the lineage's erasures already hide
/// excepted. Every event matched is charged to `admission`.
pub async fn entities_ever(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, iids: &BTreeSet<Iid>, admission: &mut Admission,
) -> Result<BTreeMap<Iid, EntityId>> {
    let named = BTreeSet::from([table.clone()]);
    let missing = head.unresident(&named);
    let resident;
    let head = if missing.is_empty() { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let reader = Reader::history(head, storage, Arc::clone(admission.reservation_mut().budget()))?;
    let mut charge = Charge { admission, bytes: 0 };
    let mut found = BTreeMap::<Iid, EntityId>::new();
    let identity_column = ["_id".to_owned()];
    for iid in iids {
        reader.visit_selected(table, EventSelection::Span(*iid, *iid), Some(&identity_column), &mut |event| {
            let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
            let Some(id) = cells.get("_id") else { return Ok(()) };
            if !found.contains_key(&event.iid) {
                charge.event(&event)?;
                found.insert(event.iid, id.owned_entity_id()?);
            }
            Ok(())
        }).await?;
    }
    Ok(found)
}

/// The entities of `table` that one of `iids` names, as [`entities_ever`] finds them, each with its value of the
/// `locality` column as the put that named it holds it: the locality value of a row of a table placed by that column
/// (SHARD-v1 §7). `None` where no `locality` is asked for, or where that put holds it null, absent or of a type no id
/// takes.
pub async fn located_entities_ever(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, table: &TableRef, locality: Option<&str>, iids: &BTreeSet<Iid>,
    admission: &mut Admission,
) -> Result<BTreeMap<Iid, (EntityId, Option<EntityId>)>> {
    let named = BTreeSet::from([table.clone()]);
    let missing = head.unresident(&named);
    let resident;
    let head = if missing.is_empty() { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let reader = Reader::history(head, storage, Arc::clone(admission.reservation_mut().budget()))?;
    let mut charge = Charge { admission, bytes: 0 };
    let mut found = BTreeMap::<Iid, (EntityId, Option<EntityId>)>::new();
    let columns: Vec<String> = std::iter::once("_id".to_owned()).chain(locality.map(str::to_owned)).collect();
    let located = |cells: &StructFields<Value>| locality.and_then(|column| cells.get(column)?.owned_entity_id().ok());
    for iid in iids {
        reader.visit_selected(table, EventSelection::Span(*iid, *iid), Some(columns.as_slice()), &mut |event| {
            let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
            let Some(id) = cells.get("_id") else { return Ok(()) };
            if !found.contains_key(&event.iid) {
                charge.event(&event)?;
                found.insert(event.iid, (id.owned_entity_id()?, located(cells)));
            }
            Ok(())
        }).await?;
    }
    Ok(found)
}
