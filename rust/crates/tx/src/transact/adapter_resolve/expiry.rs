//! Expired row evidence and retained total transfers.

use super::{*, predecessor_step::{ends_in, sought_ends}};

#[path = "expiry_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expiry_step;
use expiry_step as step;

pub(super) fn expired_put(key: &[u8], event: &StoredEvent, at: Timestamp) -> Result<Option<ExpiredEvent>> {
    let StoredOperation::Put(stored) = &event.operation else { return Ok(None); };
    let Some(deadline) = cells::expiry(stored)?.filter(|expiry| !rtdb_domain::liveness::expiry_live_at(Some(*expiry), at.0)) else { return Ok(None); };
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
    let definitions = definitions_arc(view)?;
    let Some(defined) = definitions.get(table) else { return Ok(false); };
    for claim in claims {
        let standing = standing_expiry(view, defined, projection, &claim.key, at)?;
        if standing.as_ref() != Some(claim) { return Ok(false); }
    }
    Ok(true)
}

/// The expired row that stands under `key` at `at`, with its group of the total `projection`.
fn standing_expiry(
    view: &View<'_>, defined: &Defined, projection: [u8; 32], key: &[u8], at: Timestamp,
) -> Result<Option<ExpiredEvent>> {
    let table = defined.def.table.table_ref();
    let iid = view.reads.entity_iid(&table, &entity_id(key))?;
    let events = unmasked(view, &table, view.reads.believed(&table, iid, at)?);
    let Some(ended) = rtdb_fold_persisted::persisted::selected_event(&events, at, None) else { return Ok(None); };
    let Some(mut event) = expired_put(key, ended, at)? else { return Ok(None); };
    event.group = expiry_group(defined, projection, at, ended, &event)?;
    Ok(Some(event))
}

pub(super) fn expiry_group(defined: &Defined, projection: [u8; 32], at: Timestamp, ended: &StoredEvent, event: &ExpiredEvent)
    -> Result<Option<rtdb_index::kept_total::KeptGroup>>
{
    let StoredOperation::Put(stored) = &ended.operation else { return Err(invalid_record()); };
    let row = cells::row(defined, &event.key, ended.valid_time, stored)?;
    let image = rtdb_typed_index::index_projection::Image { row, version: event.version };
    rtdb_typed_index::index_projection::expiry_group(defined, projection, at.0, &image)
}

/// The storage keys of the rows that the expiry index names at a predicate's places with an end after `after`, and not
/// after `through` where there is one.
pub(super) fn expiring_keys(
    view: &View<'_>, table: &TableName, predicate: &Predicate, after: Timestamp, through: Option<Timestamp>,
) -> Result<BTreeSet<Vec<u8>>> {
    let mut keys = BTreeSet::new();
    let through = through.map(|through| through.0);
    let Some((from, to)) = step::scan_bounds(sought_ends(after.0, through)) else { return Ok(keys) };
    let ranges = PartitionSeeks::of(predicate).expiry_ranges(from, to);
    for (entry, _) in seeks(view, &Index::Expires.of(table), ranges)?.into_iter().flatten() {
        keys.extend(ending_row(entry, predicate, after.0, through)?);
    }
    Ok(keys)
}

/// The key of the row that an entry of the expiry index names, where the row ends in the window at an admitted place.
fn ending_row(entry: &[u8], predicate: &Predicate, after: i64, through: Option<i64>) -> Result<Option<Vec<u8>>> {
    let (place, expires, id) = step::decoded(index::split_expires_key(entry)).map_err(|()| invalid_record())?;
    let admitted = ends_in(expires, after, through).then(|| predicate.admits_place(&place));
    let plan = step::entry_plan(admitted, place.len(), id.len());
    let address = step::take_address(plan, place, id).map_err(|()| invalid_record())?;
    Ok(address.map(|(place, id)| rtdb_storage_encoding::row_key::row_key(&place, id)))
}

/// Versions visible at a predicate's places that end after `live_at`: those of `basis`, or without one those of the head.
pub(super) fn expiring_rows(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, basis: Option<Cut>, live_at: Timestamp,
) -> Result<Vec<(rtdb_index::projection::VersionId, typed::Row)>> {
    let def = &defined.def;
    let table = def.table.table_ref();
    let keys = expiring_keys(view, &def.table, predicate, live_at, None)?;
    let histories = match basis {
        Some(basis) => changed_points(view, &table, keys, basis.basis.version())?,
        None => standing(view, &table, keys)?,
    };
    let mut rows = Vec::new();
    for (id, events) in histories {
        let history = unmasked(view, &table, events);
        rows.extend(cells::visible_versions(defined, &id, events_at(&history, basis), |_| true)?.into_iter()
            .filter(|(_, row)| ends_after(predicate, row, live_at))
            .map(|(event, row)| (rtdb_fold_persisted::index::derive::version_of(event), row)));
    }
    Ok(rows)
}

/// The events of a row that `basis` holds, or every one without a basis.
fn events_at<'e>(history: &'e [Cow<'e, StoredEvent>], basis: Option<Cut>) -> impl Iterator<Item = &'e StoredEvent> {
    history.iter().map(Cow::as_ref).filter(move |event| basis.is_none_or(|basis| !event_after(event, basis)))
}

fn ends_after(predicate: &Predicate, row: &typed::Row, live_at: Timestamp) -> bool {
    predicate.admits_place(&row.key.prefix) && rtdb_domain::liveness::ends_by_time(row.expires, live_at.0)
}
