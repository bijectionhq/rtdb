//! Expired row evidence and retained total transfers.

use super::*;

pub(super) fn expired_put(key: &[u8], event: &StoredEvent, at: Timestamp) -> Result<Option<ExpiredEvent>> {
    let StoredOperation::Put(stored) = &event.operation else { return Ok(None); };
    let Some(deadline) = cells::expiry(stored)?.filter(|expiry| *expiry <= at.0) else { return Ok(None); };
    let version = expiry_event_version(event);
    Ok(Some(ExpiredEvent { key: key.to_vec(), version, deadline, group: None }))
}

fn expiry_event_version(event: &StoredEvent) -> rtdb_index::projection::VersionId {
    rtdb_index::projection::VersionId {
        iid: event.iid.0, system_from: event.system_from.0, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
    }
}

/// Authenticates a fold against the current unmasked predecessor, including the original expiry deadline.
pub(in crate::transact) fn expired_event(view: &View<'_>, table: &TableRef, key: &[u8], at: Timestamp) -> Result<Option<ExpiredEvent>> {
    let iid = view.reads.entity_iid(table, &entity_id(key))?;
    let events = unmasked(view, table, view.reads.believed(table, iid, at)?);
    match rtdb_fold_persisted::persisted::selected_event(&events, at, None) {
        Some(ended) => expired_put(key, ended, at),
        None => Ok(None),
    }
}

pub(in crate::transact) fn verify_expiry_transfers(
    view: &View<'_>, table: &TableName, projection: [u8; 32], claims: &BTreeSet<ExpiredEvent>, at: Timestamp,
) -> Result<bool> {
    let table_ref = table.table_ref();
    let Some(defined) = definitions(view)?.remove(table) else { return Ok(false); };
    for claim in claims {
        let key = &claim.key;
        let iid = view.reads.entity_iid(&table_ref, &entity_id(key))?;
        let events = unmasked(view, &table_ref, view.reads.believed(&table_ref, iid, at)?);
        let Some(ended) = rtdb_fold_persisted::persisted::selected_event(&events, at, None)
            else { return Ok(false); };
        let Some(mut event) = expired_put(key, ended, at)? else { return Ok(false); };
        event.group = expiry_group(&defined, projection, at, ended, &event)?;
        if &event != claim { return Ok(false); }
    }
    Ok(true)
}

pub(super) fn expiry_group(defined: &Defined, projection: [u8; 32], at: Timestamp, ended: &StoredEvent, event: &ExpiredEvent)
    -> Result<Option<rtdb_index::kept_total::KeptGroup>>
{
    let StoredOperation::Put(stored) = &ended.operation else { return Err(invalid_record()); };
    let row = cells::row(defined, &event.key, ended.valid_time, stored)?;
    let image = rtdb_typed::index_projection::Image { row, version: event.version };
    rtdb_typed::index_projection::expiry_group(defined, projection, at.0, &image)
}

/// The storage keys of the rows the expiry index names at a predicate's places.
pub(super) fn expiring_keys(view: &View<'_>, table: &TableName, predicate: &Predicate) -> Result<BTreeSet<Vec<u8>>> {
    seeks(view, &Index::Expires.of(table), PlaceSeeks::of(predicate).expiry_ranges())?.into_iter().flatten()
        .map(|(key, _)| super::rows::expiry_address(key)).collect()
}

/// Versions visible at a predicate's places that end after `live_at`: those of `basis`, or without one those of the head.
pub(super) fn expiring_rows(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, basis: Option<Cut>, live_at: Timestamp,
) -> Result<Vec<(rtdb_index::projection::VersionId, typed::Row)>> {
    let def = &defined.def;
    let table = def.table.table_ref();
    let keys = expiring_keys(view, &def.table, predicate)?;
    let histories = if basis.is_some() { points(view, &table, keys)? } else { standing(view, &table, keys)? };
    let mut rows = Vec::new();
    for (id, events) in histories {
        let history = unmasked(view, &table, events);
        let at_basis = history.iter().map(Cow::as_ref).filter(|event| basis.is_none_or(|basis| !event_after(event, basis)));
        rows.extend(cells::visible_versions(defined, &id, at_basis, |_| true)?.into_iter()
            .filter(|(_, row)| predicate.admits_place(&row.place) && typed::ends_by_time(row.expires, live_at.0))
            .map(|(event, row)| (rtdb_fold_persisted::index::derive::version_of(event), row)));
    }
    Ok(rows)
}
