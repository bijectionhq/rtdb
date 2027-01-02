//! Visible, selected and changed typed rows at retained cuts.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows_w41_step;

use rtdb_fold_core::erasure::{ErasedIids, LedgerTarget, RowBoundaries};
use rtdb_index::derive::row_changes::{Left, told};
use rtdb_read::filter::ErasedAddresses;
use rtdb_query::judge::judge_step;
use rtdb_query::judge::row_history::{self, changed_slices, Kind, Masks, Sought, Stored};

use super::{basis_held, counted_erase::{self, RowErase}, predecessor_step::{EditAt, edit_at}, whole_change::whole_change, *};
use crate::typed::derive::RowHistories;
use rtdb_storage_encoding::id::Iid;
use rtdb_storage_encoding::walks;

/// The events of one entity of `table`, newest first, as the lineage's erase ledgers leave them: without the versions
/// an erase of their entity hides or that were written before the table's current generation, and with each version an
/// erase by unit named exactly read as a tombstone over its own valid-time slice.
pub(super) fn unmasked<'e>(view: &View<'_>, table: &TableRef, events: &'e [StoredEvent]) -> Vec<Cow<'e, StoredEvent>> {
    retained_events(view, table, events).collect()
}

pub(super) fn retained_events<'e>(
    view: &View<'_>, table: &TableRef, events: &'e [StoredEvent],
) -> impl Iterator<Item = Cow<'e, StoredEvent>> {
    let generation = rows_step::table_generation(view.meta().table(table).map(|definition| definition.generation));
    retained_generation(view, table, generation, events)
}

pub(super) fn retained_generation<'e>(
    view: &View<'_>, table: &TableRef, generation: u64, events: &'e [StoredEvent],
) -> impl Iterator<Item = Cow<'e, StoredEvent>> {
    events.iter().filter_map(move |event| retained_event(view, table, generation, event))
}

fn retained_event<'e>(view: &View<'_>, table: &TableRef, generation: u64, event: &'e StoredEvent) -> Option<Cow<'e, StoredEvent>> {
    match &event.operation {
        StoredOperation::Erase => Some(Cow::Borrowed(event)),
        StoredOperation::Put(stored) if obsolete_event(view, table, generation, event, stored) => None,
        StoredOperation::Put(_) | StoredOperation::Delete(_) | StoredOperation::Redacted => masked_event(view, table, event),
    }
}

// Only an erase gets a version whose write position no reader decodes, and takes it as one of this table.
fn obsolete_event(view: &View<'_>, table: &TableRef, generation: u64, event: &StoredEvent, stored: &StructFields<Value>) -> bool {
    if !rtdb_fold_persisted::census::predates_generation(generation, cells::written_position(stored)) { return false; }
    !view.reads.aside_of(table, std::slice::from_ref(event)).contains(rtdb_schema_vocab::SystemColumn::WrittenBasis.name())
}

fn masked_event<'e>(view: &View<'_>, table: &TableRef, event: &'e StoredEvent) -> Option<Cow<'e, StoredEvent>> {
    let source = mark_of(event);
    match view.head.snapshot().lineage_erasures().slot(table, event.iid, source.time, source.version, source.ordinal) {
        None => Some(Cow::Borrowed(event)),
        Some(Slot::Tombstone) => Some(Cow::Owned(tombstone(event))),
        Some(Slot::Erased) => None,
    }
}

pub(super) fn unmasked_generation<'e>(view: &View<'_>, table: &TableRef, generation: u64, events: &'e [StoredEvent]) -> Vec<Cow<'e, StoredEvent>> {
    retained_generation(view, table, generation, events).collect()
}

/// An exactly erased version as every read takes it: a payload-free delete over its own valid-time slice, at its own
/// system time and ordinal.
fn tombstone(event: &StoredEvent) -> StoredEvent {
    StoredEvent {
        operation: StoredOperation::DELETE, iid: event.iid, valid_time: event.valid_time,
        system_from: event.system_from, position: event.position, commit_position: event.commit_position,
        origin: event.origin, recency: event.recency, entity_key: event.entity_key.clone(),
    }
}

pub(super) fn entity_rows(view: &View<'_>, defined: &Defined, id: &[u8]) -> Result<Vec<typed::Row>> {
    let table = defined.def.table.table_ref();
    let iid = view.reads.binary_iid(&table, id)?;
    let events = view.reads.believed(&table, iid, view.cut.system_time)?;
    let mut rows = Vec::new();
    append_rows(view, defined, &table, id, events, &mut rows, |_, row| Ok(row))?;
    Ok(rows)
}

fn append_rows<T>(
    view: &View<'_>, defined: &Defined, table: &TableRef, id: &[u8], events: &[StoredEvent],
    rows: &mut Vec<T>, map: impl FnMut(&StoredEvent, typed::Row) -> Result<T>,
) -> Result<()> {
    cells::append_visible(defined, retained_events(view, table, events),
        |_, valid, stored| cells::row(defined, id, valid, stored), rows, map)
}

/// The columns that `event`, a version of a row of the table of `defined`, does not tell ([`cells::untold_columns`]).
pub(super) fn untold(view: &View<'_>, defined: &Defined, table: &TableRef, event: &StoredEvent) -> BTreeSet<String> {
    cells::untold_columns(defined, view.reads.aside_of(table, std::slice::from_ref(event)))
}

/// [`entity_rows`] of a row that an erase takes, and the columns that one of those versions does not tell, because no reader
/// decodes its cells. No cell keeps a row from its erase.
pub(super) fn erased_rows(view: &View<'_>, defined: &Defined, id: &[u8]) -> Result<(Vec<typed::Row>, BTreeSet<String>)> {
    let table = defined.def.table.table_ref();
    let iid = view.reads.binary_iid(&table, id)?;
    let events = RowHistories::standing(view.reads, &table, iid, view.cut.system_time)?;
    let mut lacks = BTreeSet::new();
    let mut rows = Vec::new();
    cells::append_visible(defined, retained_events(view, &table, events), |event, valid, stored| {
        let untold = untold(view, defined, &table, event);
        let row = cells::erased_row(defined, id, valid, stored, &untold)?;
        lacks.extend(untold);
        Ok(row)
    }, &mut rows, |_, row| Ok(row))?;
    Ok((rows, lacks))
}

/// The entries of each of `ranges` of `table`, sought through its key index.
pub(super) fn seeks<'v>(view: &'v View<'_>, table: &TableRef, ranges: impl IntoIterator<Item = KeyRange>) -> Result<Vec<&'v [(Vec<u8>, Vec<StoredEvent>)]>> {
    all_read(ranges.into_iter().map(|(lo, hi)| view.reads.seek(table, &lo, &hi)))
}

/// The storage keys in each of `ranges` of `table`, without decoding event documents.
pub(super) fn keys_in_ranges<'v>(view: &'v View<'_>, table: &TableRef, ranges: impl IntoIterator<Item = KeyRange>) -> Result<Vec<&'v [Vec<u8>]>> {
    all_read(ranges.into_iter().map(|(lo, hi)| view.reads.keys(table, &lo, &hi)))
}

/// Every event of the row at each storage key of `keys` of `table`, newest first.
pub(super) fn points<'v>(view: &'v View<'_>, table: &TableRef, keys: BTreeSet<Vec<u8>>) -> Result<Vec<(Vec<u8>, &'v [StoredEvent])>> {
    all_read(keys.into_iter().map(|key| {
        let iid = view.reads.binary_iid(table, &key)?;
        Ok((key, view.reads.point(table, iid)?))
    }))
}

/// The events of the row at each storage key of `keys` of `table` after `since`, and those that stood there, newest first.
pub(super) fn changed_points<'v, K: AsRef<[u8]>>(
    view: &'v View<'_>, table: &TableRef, keys: impl IntoIterator<Item = K>, since: Version,
) -> Result<Vec<(K, &'v [StoredEvent])>> {
    all_read(keys.into_iter().map(|key| {
        let iid = view.reads.binary_iid(table, key.as_ref())?;
        Ok((key, view.reads.since(table, iid, since.0)?))
    }))
}

/// The events of each row of `table` with its storage key in `[lo, hi)` after `since`, and those that stood there, newest first. A
/// row that was deleted since is among them.
pub(super) fn rows_since<'v>(
    view: &'v View<'_>, table: &TableRef, (lo, hi): &KeyRange, since: Version,
) -> Result<Vec<(&'v [u8], &'v [StoredEvent])>> {
    // ReadSet supplies ascending keys. Keep the first of each run in the read set itself.
    let keys = view.reads.keys(table, lo, hi)?.chunk_by(|a, b| a == b);
    changed_points(view, table, keys.filter_map(|run| run.first().map(Vec::as_slice)), since)
}

/// The events that stand at the head of the row at each storage key of `keys` of `table`, newest first.
pub(super) fn standing<'v>(view: &'v View<'_>, table: &TableRef, keys: BTreeSet<Vec<u8>>) -> Result<Vec<(Vec<u8>, &'v [StoredEvent])>> {
    all_read(keys.into_iter().map(|key| {
        let iid = view.reads.binary_iid(table, &key)?;
        Ok((key, view.reads.believed(table, iid, Timestamp::MIN)?))
    }))
}

/// The key ranges of a predicate's rows: each explicit place's, each family member's the places index names, or the
/// whole table where it selects every place.
pub(super) fn selected_rows(view: &View<'_>, table: &TableName, predicate: &Predicate) -> Result<Vec<KeyRange>> {
    if predicate.partition_prefixes.is_empty() && !predicate.every_place() {
        return Ok(predicate.partition_in.iter().map(|place| rtdb_query::sections::index_seek::place_rows(place)).collect());
    }
    let selection = PartitionSeeks::of(predicate);
    let members = family_members(view, table, &selection)?;
    Ok(selection.row_ranges(members))
}

pub(super) fn family_members(view: &View<'_>, table: &TableName, selection: &PartitionSeeks) -> Result<Vec<Vec<u8>>> {
    if !matches!(selection, PartitionSeeks::Named { families, .. } if !families.is_empty()) {
        return Ok(Vec::new());
    }
    let families = keys_in_ranges(view, &Index::Places.of(table), selection.family_ranges())?;
    families.into_iter().flatten().map(|key| family_place(key)).collect()
}

fn family_place(key: &[u8]) -> Result<Vec<u8>> {
    rows_step::family_member(split_ordered_component(key).map(|(place, rest)| (place, rest.len()))).ok_or_else(invalid_record)
}

#[test]
fn an_unreadable_family_member_is_not_an_empty_family() {
    let mut key = index::places_key(b"a\0b");
    assert_eq!(family_place(&key).unwrap(), b"a\0b");
    assert!(family_place(&key[..key.len() - 1]).is_err());
    key.push(0);
    assert!(family_place(&key).is_err());
}

fn visible_points<R>(
    view: &View<'_>, defined: &Defined, table: &TableRef, keys: BTreeSet<Vec<u8>>,
    origin: impl Fn(&StoredEvent) -> Result<R>,
) -> Result<Vec<(typed::Row, R)>> {
    let mut rows = Vec::new();
    walks::each(&mut rows, standing(view, table, keys)?.into_iter(), |rows: &mut Vec<_>, (id, events)| -> Result<()> {
        append_rows(view, defined, table, &id, events, rows, |event, row| Ok((row, origin(event)?)))
    })?;
    Ok(rows)
}

/// The visible versions an `absent` guard may match ([`GuardSeek`]): the rows the entries of the required unit name at its
/// places, the rows the expiry index names where its filter bounds `_expires` above, and each selected place's own key
/// range, or the whole table for every place, otherwise.
pub(super) fn sought_rows(view: &View<'_>, defined: &Defined, predicate: &Predicate) -> Result<Vec<typed::Row>> {
    Ok(sought_versions(view, defined, predicate, |_| Ok(()))?.into_iter().map(|(row, ())| row).collect())
}

/// Keep each slice paired with what the comparison needs from its originating put.
pub(super) fn sought_versions<R>(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, origin: impl Fn(&StoredEvent) -> Result<R>,
) -> Result<Vec<(typed::Row, R)>> {
    let def = &defined.def;
    let table = def.table.table_ref();
    let rows = match GuardSeek::of(predicate, view.meta().visibility(&table)) {
        GuardSeek::Units(unit) => {
            visible_points(view, defined, &table, unit_keys(view, defined, predicate, &unit)?, origin)?
        }
        GuardSeek::Expires(from, to) => {
            let ranges = PartitionSeeks::of(predicate).expiry_ranges(from, Some(to));
            let keys = keys_in_ranges(view, &Index::Expires.of(&def.table), ranges)?.into_iter().flatten()
                .map(|key| expiry_address(key)).collect::<Result<_>>()?;
            visible_points(view, defined, &table, keys, origin)?
        }
        GuardSeek::Places => place_versions(view, defined, &table, predicate, origin)?,
    };
    Ok(row_history::sought_rows(rows, Sought::Any, |(row, _)| (predicate.admits_place(&row.key.prefix), row.expires)))
}

/// The keys of the rows that `unit` names, at the places that the predicate admits.
fn unit_keys(view: &View<'_>, defined: &Defined, predicate: &Predicate, unit: &[u8; 32]) -> Result<BTreeSet<Vec<u8>>> {
    let mut keys = BTreeSet::new();
    for entry in keys_in_ranges(view, &Index::Units.of(&defined.def.table), [index::digest_entries(unit)])?.into_iter().flatten() {
        let key = index::unit_row(entry).ok_or_else(invalid_record)?;
        let (place, _) = rtdb_storage_encoding::index_key::split_ordered_component_cow(&key).ok_or_else(invalid_record)?;
        if predicate.admits_place(&place) { keys.insert(key); }
    }
    Ok(keys)
}

pub(super) fn expiry_address(key: &[u8]) -> Result<Vec<u8>> {
    let (place, _, id) = index::split_expires_key(key).ok_or_else(invalid_record)?;
    if !rows_step::row_address_valid(place.len(), id.len()) { return Err(invalid_record()); }
    Ok(rtdb_storage_encoding::row_key::row_key(&place, id))
}

/// The storage keys of the rows the change index names at a predicate's places after `since`, or at every place.
pub(super) fn changed_rows(view: &View<'_>, table: &TableName, predicate: &Predicate, since: Version) -> Result<BTreeSet<Vec<u8>>> {
    let changes = Index::Changes.of(table);
    let through = view.cut.basis.position();
    let mut candidates = Vec::new();
    for key in changed_keys(view, &changes, predicate, since)? {
        let Some((position, row)) = change_address_after(key, through, since.0)? else { continue };
        candidates.push((key.as_slice(), position, row));
    }
    witnessed_keys(candidates, |key| {
        let iid = view.reads.entry_iid(&changes, key)?;
        view.reads.believed(&changes, iid, view.cut.system_time)
    })
}

/// The keys of the change index at a predicate's places after `since`, or at every place.
fn changed_keys<'v>(
    view: &'v View<'_>, changes: &TableRef, predicate: &Predicate, since: Version,
) -> Result<impl Iterator<Item = &'v Vec<u8>>> {
    // Request every range before examining entries. One explicit place needs no range list.
    let (one, many) = if let Some(place) = single_place(predicate) {
        let slice = if place.len() <= 48 && !place.contains(&0) {
            let from = since.0.saturating_add(1).to_be_bytes();
            let mut lo = [0u8; 64];
            let mut hi = [0u8; 64];
            let n = place.len();
            lo[..n].copy_from_slice(place);
            lo[n] = 0;
            lo[n + 1] = 1;
            lo[n + 2..n + 10].copy_from_slice(&from);
            hi[..n].copy_from_slice(place);
            hi[n] = 0;
            hi[n + 1] = 2;
            view.reads.keys(changes, &lo[..n + 10], &hi[..n + 2])?
        } else {
            let (lo, hi) = index::changed_after(place, since.0);
            view.reads.keys(changes, &lo, &hi)?
        };
        (Some(slice), Vec::new())
    } else {
        (None, keys_in_ranges(view, changes, predecessor::change_ranges(predicate, since.0))?)
    };
    Ok(one.into_iter().chain(many).flatten())
}

/// The only place that `predicate` can select, where its filter names one place and no family.
fn single_place(predicate: &Predicate) -> Option<&Vec<u8>> {
    if rows_step::names_one_place(predicate.partition_in.len(), predicate.partition_prefixes.len()) { predicate.partition_in.first() } else { None }
}

fn witnessed_keys<'e>(
    candidates: Vec<(&[u8], u64, Vec<u8>)>, mut read: impl FnMut(&[u8]) -> Result<&'e [StoredEvent]>,
) -> Result<BTreeSet<Vec<u8>>> {
    let mut keys = BTreeSet::new();
    // A missing or failed read takes precedence over a posting with no witness.
    let mut valid = true;
    read_round(candidates, |(key, position, row)| {
        let events = read(key)?;
        if valid {
            valid = events.iter().any(|event| witnesses_change(event, position, &row));
            if valid { keys.insert(row); }
        }
        Ok(())
    })?;
    valid.then_some(keys).ok_or_else(invalid_record)
}

#[test]
fn an_unwitnessed_posting_waits_for_the_entire_read_round() {
    let candidates = || vec![(b"one".as_slice(), 1, vec![1]), (b"two".as_slice(), 2, vec![2]), (b"end".as_slice(), 3, vec![3])];
    let mut asked = 0;
    let error = witnessed_keys(candidates(), |key| {
        asked += 1;
        if key == b"two" { Err(db_writer::need_reads()) } else { Ok(&[]) }
    }).unwrap_err();
    assert_eq!(asked, 3);
    assert!(db_writer::needs_reads(&error));
    assert_eq!(witnessed_keys(candidates(), |_| Ok(&[])).unwrap_err().code, invalid_record().code);
}

fn witnesses_change(event: &StoredEvent, position: u64, row: &[u8]) -> bool {
    let StoredOperation::Put(stored) = &event.operation else { return false; };
    if !rows_step::written_here(cells::written_position(stored), position) { return false; }
    let address = match stored.get(index::ROW_CELL) {
        Some(Value::Binary(bytes)) => Some(bytes.as_slice()),
        _ => None,
    };
    rows_step::index_witness(address, row)
}

/// Validates a `changes` index key (`ordered_component(place) || position_be8 || id`) without
/// re-encoding `changes_key`, and materializes the row key only when `position` falls in the
/// requested suffix (`position > since`).
///
/// Soundness relies on `rtdb_storage_encoding::index_key::component_is_its_form`: any key for which
/// `split_ordered_component_cow` succeeds equals `ordered_component(place) || rest`, so the encoded
/// place prefix in `key` is already the canonical leading component of `row_key(place, id)`.
fn change_address_after(key: &[u8], through: u64, since: u64) -> Result<Option<(u64, Vec<u8>)>> {
    let (place_len, rest) = rtdb_storage_encoding::index_key::split_ordered_component_len(key).ok_or_else(invalid_record)?;
    let (position_bytes, id) = rest.split_first_chunk::<8>().ok_or_else(invalid_record)?;
    let position = u64::from_be_bytes(*position_bytes);
    if !rows_step::change_valid(position, through, place_len, id.len()) {
        return Err(invalid_record());
    }
    if !rows_step::in_suffix(position, since) {
        return Ok(None);
    }
    let ordered_prefix = key.strip_suffix(rest).ok_or_else(invalid_record)?;
    let mut row = Vec::with_capacity(ordered_prefix.len() + id.len());
    row.extend_from_slice(ordered_prefix);
    row.extend_from_slice(id);
    Ok(Some((position, row)))
}

#[cfg(test)]
fn change_address(key: &[u8], through: u64) -> Result<(u64, Vec<u8>)> {
    change_address_after(key, through, 0)?.ok_or_else(invalid_record)
}

#[test]
fn change_lookup_requires_a_committed_coordinate_and_complete_place() {
    let key = index::changes_key(b"p\0x", 7, b"id");
    assert_eq!(change_address(&key, 7).unwrap(), (7, rtdb_storage_encoding::row_key::row_key(b"p\0x", b"id")));
    assert!(change_address(&key, 6).is_err());
    assert!(change_address(&key[..key.len() - 3], 7).is_err());
    assert!(change_address(&index::changes_key(b"p", 0, b"id"), 7).is_err());
}

pub(super) fn prefix_eligible(view: &View<'_>, definition: &Defined) -> bool {
    rows_step::prefix_safe(
        rtdb_bounds::bound::is_bound_table(&definition.def.table),
        definition.def.instant_series(), definition.def.expires,
        view.meta().visibility(&definition.def.table.table_ref()).is_some(),
    )
}

pub(super) fn definition_at_or_before(view: &View<'_>, table: &TableRef, through: u64) -> bool {
    view.meta().defined_at(table).is_some_and(|basis| {
        rows_step::definition_visible(basis.database_id() == view.cut.basis.database_id(), basis.position(), through)
    })
}

/// Fill one vacant predicate slot. Only a revalidated absence narrows the ordinary seek.
/// Missing reads propagate to the next round, and an empty suffix is a complete answer.
pub(super) fn staged_absence_rows(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, prefix: Option<&(u64, [u8; 32])>,
) -> Result<Vec<typed::Row>> {
    let Some(&(through, mask)) = prefix else { return sought_rows(view, defined, predicate); };
    let table = predicate.table.table_ref();
    if !absence_reusable(view, defined, &table, through, mask)? {
        return sought_rows(view, defined, predicate);
    }
    let keys = changed_rows(view, &predicate.table, predicate, Version(through))?;
    Ok(visible_points(view, defined, &table, keys, |_| Ok(()))?.into_iter().map(|(row, ())| row).collect())
}

fn absence_reusable(view: &View<'_>, defined: &Defined, table: &TableRef, through: u64, mask: [u8; 32]) -> Result<bool> {
    let eligible = rows_step::absence_prefix(
        through, view.cut.basis.position(), prefix_eligible(view, defined),
        definition_at_or_before(view, table, through), view.meta().restored_after(through),
    );
    if !rows_step::prefix_matches(eligible, mask == view.head.snapshot().lineage_erasures().read_fingerprint()) {
        return Ok(false);
    }
    Ok(change_basis_time(view, table, Version(through))?.is_ok())
}

fn matching_prefix(
    view: &View<'_>, defined: &Defined, since: Version, prefix: Option<&(u64, [u8; 32])>,
) -> Option<(u64, u64)> {
    let &(through, mask) = prefix?;
    let span = rows_step::prefix_span(since.0, through, view.cut.basis.position(), prefix_eligible(view, defined))?;
    rows_step::validated_span(span, mask == view.head.snapshot().lineage_erasures().read_fingerprint())
}

pub(super) fn staged_place_changes(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, since: Version, prefix: Option<&(u64, [u8; 32])>, commit: Timestamp,
) -> Result<std::result::Result<TableChanges, ChangeError>> {
    if let Some((basis, suffix)) = matching_prefix(view, defined, since, prefix) {
        match place_changes_after(view, defined, predicate, Version(basis), Version(suffix), commit)? {
            Ok(changes) if changes.wholesale.is_none() => return Ok(Ok(changes)),
            Err(error) => return Ok(Err(error)),
            Ok(_) => {}
        }
    }
    place_changes(view, defined, predicate, since, commit)
}

/// The time of the exact cut at `since`. A cut that needs more reads asks for them, and one that is gone is untold.
fn told_time(view: &View<'_>, since: Version) -> Result<std::result::Result<Timestamp, ChangeError>> {
    let head = view.cut.basis;
    let latest = view.cut.frontier(view.head.applied_version());
    match view.exact(Basis::new(head.database_id(), since.0)) {
        Ok(cut) => Ok(Ok(cut.system_time)),
        Err(error) => {
            if db_writer::needs_reads(&error) { Err(error) } else { Ok(Err(ChangeError::untold(since, latest))) }
        }
    }
}

/// The time of `since`, for a guard over `table`, also where a restore undid it. The guard then answers a conflict, since a
/// restore is a change of every table ([`whole_change`]), so its version is not refused here as undone.
pub(super) fn change_basis_time(view: &View<'_>, table: &TableRef, since: Version) -> Result<std::result::Result<Timestamp, ChangeError>> {
    let head = view.cut;
    let latest = head.frontier(view.head.applied_version());
    // No entry names the rows that an erase took once its entry is retired, so nothing here can tell whether a reader at `since`
    // saw one of them. The frontier names no table either. Rows of `table` that the masks left in the ledger are as unknown here:
    // the reader reads again and the write needs no ledger.
    let raised = view.meta().raised_floor().map(|floor| floor.position);
    let retired = view.head.erases_named_from(|named| named == table).map(|named| named.0);
    if let Some(floor) = basis_held::retired_floor(since.0, raised, retired, latest.0) {
        return Ok(Err(ChangeError::Retired { floor: Version(floor) }));
    }
    let after = match told_time(view, since)? {
        Ok(after) => after,
        Err(untold) => return Ok(Err(untold)),
    };
    let window = rows_w31_step::window_micros(view.meta().readable_window().as_micros());
    if judge_step::retired_basis(since.0, after.0, head.system_time.0, window) {
        return Ok(Err(ChangeError::Retired { floor: latest }));
    }
    Ok(Ok(after))
}

/// The changes at a predicate's places after `since`, over the rows the change index names there: for every row
/// written, deleted or erased after it, the image of each version written since, at its written position, and each
/// affected before-image at its edit, including the remaining slices of a temporal overwrite. An erase after `since` that took a
/// version of a selected address is a change at its own commit, whatever the store still holds of that version.
/// A restore that undid batches after `since`, a generation begun after it and a definition recorded after it change
/// the table as a whole.
/// `commit` is the time of the batch that asks: a row that ends after it is not named as one that time alone ended.
pub(super) fn place_changes(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, since: Version, commit: Timestamp,
) -> Result<std::result::Result<TableChanges, ChangeError>> {
    place_changes_after(view, defined, predicate, since, since, commit)
}

/// Time alone can exclude a strictly older image, but cannot attribute an edit to a commit.
fn change_position(event: &StoredEvent, basis: Cut, latest: Version) -> std::result::Result<Option<Version>, ChangeError> {
    let position = rows_step::source_position(event_version(event), stored_position(event));
    match edit_at(position, event.system_from.0, basis.basis.position(), basis.system_time.0, latest.0) {
        EditAt::Before => Ok(None),
        EditAt::Told(at) => Ok(Some(Version(at))),
        EditAt::Ahead => Err(ChangeError::Unavailable),
        EditAt::Untold => Err(ChangeError::untold(basis.basis.version(), latest)),
    }
}

/// What an erase left of a version.
fn left(slot: Option<Slot>) -> Left {
    match slot {
        None => Left::Whole,
        Some(Slot::Tombstone) => Left::Empty,
        Some(Slot::Erased) => Left::Nothing,
    }
}

/// What a slot leaves of a version.
fn slot_left(slot: Slot) -> Left { left(Some(slot)) }

fn mark_of(event: &StoredEvent) -> EraseMark {
    let header = event.header();
    EraseMark { time: event.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal() }
}

/// The erases that name the row at `key`, with the place of each on this history and whether the guard selects an address that it
/// took. The ledger tells them, so the answer is the same before and after a pass emptied the versions and a merge left them out.
/// A stored version still tells the valid time of what was erased. One that is not among `events` may have held at any time.
fn row_erases(
    meta: &rtdb_fold_persisted::history::DbHead, named: Option<&RowBoundaries>, staged: Option<&ErasedIids>, iid: Iid,
    events: &[StoredEvent], key: &[u8], addresses: &ErasedAddresses<'_>,
) -> Vec<RowErase> {
    let admits = |version: EraseMark| version_selected(events, version, key, addresses);
    let anywhere = || addresses.admits(key, &typed::ValidTime::ALWAYS);
    let named = named.map_or(&[][..], |rows| &rows[..]);
    let entered = named.iter().map(|boundary| ledger_row_erase(meta, boundary, &admits, &anywhere));
    let whole = staged.and_then(|masks| masks.mark(iid))
        .filter(|_| !ledger_names_mask(named, None))
        .map(|mark| RowErase { at: Some(mark.version), selected: anywhere() });
    let exact = staged.into_iter().flat_map(|masks| masks.versions_of(iid))
        .filter(|(version, _)| !ledger_names_mask(named, Some(*version)))
        .map(|(version, at)| RowErase { at: Some(at), selected: admits(version) });
    entered.chain(whole).chain(exact).collect()
}

fn place_versions<R>(
    view: &View<'_>, defined: &Defined, table: &TableRef, predicate: &Predicate, origin: impl Fn(&StoredEvent) -> Result<R>,
) -> Result<Vec<(typed::Row, R)>> {
    let mut rows = Vec::new();
    for (id, events) in seeks(view, table, selected_rows(view, &defined.def.table, predicate)?)?.into_iter().flatten() {
        append_rows(view, defined, table, id, events, &mut rows, |event, row| Ok((row, origin(event)?)))?;
    }
    Ok(rows)
}

fn version_selected(events: &[StoredEvent], version: EraseMark, key: &[u8], addresses: &ErasedAddresses<'_>) -> bool {
    let valid = events.iter().find(|event| mark_of(event) == version).map_or(typed::ValidTime::ALWAYS, |event| {
        typed::ValidTime::stored(event.valid_time.lower().0, event.valid_time.upper().0)
    });
    addresses.admits(key, &valid)
}

fn ledger_row_erase(
    meta: &rtdb_fold_persisted::history::DbHead, boundary: &rtdb_fold_core::erasure::LedgerBoundary,
    admits: impl Fn(EraseMark) -> bool, anywhere: impl Fn() -> bool,
) -> RowErase {
    RowErase {
        at: meta.erase_on_history(boundary.issuer, boundary.version.0).map(|at| at.0),
        selected: match &boundary.target {
            LedgerTarget::Exact(versions) => versions.iter().any(|version| admits(*version)),
            LedgerTarget::Whole { .. } => anywhere(),
        },
    }
}

fn stored_position(event: &StoredEvent) -> Option<u64> {
    let StoredOperation::Put(stored) = &event.operation else { return None; };
    cells::written_position(stored)
}

/// An older ledger entry for this row need not name the staged mask.
fn ledger_names_mask(named: &[rtdb_fold_core::erasure::LedgerBoundary], version: Option<EraseMark>) -> bool {
    named.iter().any(|boundary| {
        let exact = match &boundary.target {
            LedgerTarget::Whole { .. } => None,
            LedgerTarget::Exact(versions) => Some(version.is_some_and(|mark| versions.contains(&mark))),
        };
        rows_w31_step::same_mask(version.is_some(), exact)
    })
}

/// Adds the images of one row to `changes`: each slice that is shown at only one of the basis and the predecessor, at the
/// position of the edit that changed it, or of the first erase after the basis. `false` where the history cannot tell them.
fn row_images(
    changes: &mut TableChanges, defined: &Defined, id: &[u8], since: Version, clock: Timestamp,
    stored: &[Stored<&StoredEvent>], superseded: bool,
) -> Result<bool> {
    let Some(images) = changed_slices(stored, clock.0, since.0, superseded) else { return Ok(false); };
    for image in images {
        let StoredOperation::Put(row) = &image.written.operation else { return Ok(false); };
        let valid = Interval::from_micros(image.lo, image.hi)?;
        changes.images.push((Version(image.at), cells::row(defined, id, valid, row)?));
    }
    Ok(true)
}

/// The rows that the predecessor shows, that a predicate's places and ids admit, that were live at `clock` and that ended
/// by `commit`. A row of the basis that is no longer shown is an image of its change.
fn rows_that_expired(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, clock: Timestamp, commit: Timestamp,
) -> Result<Vec<typed::Row>> {
    let mut keys = super::expiry::expiring_keys(view, &defined.def.table, predicate, clock, Some(commit))?;
    if let Some(pinned) = predicate.pinned_keys() { keys.retain(|key| pinned.contains(key)); }
    let table = defined.def.table.table_ref();
    let mut rows = Vec::new();
    for (id, events) in standing(view, &table, keys)? {
        append_rows(view, defined, &table, &id, events, &mut rows, |_, row| Ok(row))?;
    }
    Ok(row_history::sought_rows(rows, Sought::Ending { clock: clock.0 }, |row| (predicate.admits_place(&row.key.prefix), row.expires)))
}

#[test]
fn a_clock_tie_needs_a_position_and_never_borrows_the_head() {
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};
    let basis = Cut { basis: Basis::new([1; 16], 4), system_time: Timestamp(10) };
    let mut event = StoredEvent {
        position: None, origin: None, entity_key: None, iid: rtdb_storage_encoding::id::Iid([1; 16]),
        system_from: basis.system_time, commit_position: 0, valid_time: rtdb_value::time::Interval::ALL,
        operation: StoredOperation::DELETE, recency: None,
    };
    assert_eq!(change_position(&event, basis, Version(8)), Err(ChangeError::Retired { floor: Version(8) }));
    event.position = Some(EventPosition { transaction: TxId(5), ordinal: 1 });
    assert_eq!(change_position(&event, basis, Version(8)), Ok(Some(Version(5))));
    assert_eq!(change_position(&event, basis, Version(4)), Err(ChangeError::Unavailable));
}

fn history_basis(view: &View<'_>, table: &TableRef, predicate: &Predicate, since: Version) -> Result<std::result::Result<Cut, ChangeError>> {
    Ok(change_basis_time(view, table, since)?.and_then(|system_time| {
        if inherited_erase_since(view, table, predicate, since) {
            return Err(ChangeError::untold(since, view.cut.frontier(view.head.applied_version())));
        }
        Ok(Cut { basis: Basis::new(view.cut.basis.database_id(), since.0), system_time })
    }))
}

/// Read only candidate keys that changed after the checked prefix, while keeping their original basis and images.
fn place_changes_after(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, since: Version, changed_after: Version, commit: Timestamp,
) -> Result<std::result::Result<TableChanges, ChangeError>> {
    let def = &defined.def;
    let table = def.table.table_ref();
    let basis = match history_basis(view, &table, predicate, since)? {
        Ok(basis) => basis,
        Err(error) => return Ok(Err(error)),
    };
    let latest = view.cut.frontier(view.head.applied_version());
    // What an erase, a redaction or compaction took from the history after the basis does not come back.
    let untold = ChangeError::untold(since, latest);
    let erasures = view.head.snapshot().lineage_erasures();
    let generation = rows_step::table_generation(view.meta().table(&table).map(|definition| definition.generation));
    let erased = erasures.table(&table);
    let meta = view.meta();
    let Ok(boundaries) = erasures.named_rows(&table, |left| ledger_erase_after(meta, left.issuer, left.position, since)) else {
        return Ok(Err(untold));
    };
    let history = RowHistory { view, defined, table, basis, latest, generation, erased, boundaries, untold };
    let keys = changed_rows(view, &def.table, predicate, changed_after)?;
    history.scan_changes(keys, predicate, commit)
}

/// The two ends of the guard's history and the masks visible between them.
struct RowHistory<'a, 'v> {
    view: &'a View<'v>,
    defined: &'a Defined,
    table: TableRef,
    basis: Cut,
    latest: Version,
    generation: u64,
    erased: Option<&'a ErasedIids>,
    boundaries: Option<&'a BTreeMap<Iid, RowBoundaries>>,
    untold: ChangeError,
}

fn image_explained(event: &StoredEvent, masks: Masks) -> bool {
    let explained = told(masks.basis, masks.later.map_or(Left::Whole, |hidden| hidden.left), masks.now);
    rows_w41_step::image_known(matches!(event.operation, StoredOperation::Redacted), explained)
}

impl RowHistory<'_, '_> {
    fn scan_changes(
        &self, keys: BTreeSet<Vec<u8>>, predicate: &Predicate, commit: Timestamp,
    ) -> Result<std::result::Result<TableChanges, ChangeError>> {
        let since = self.basis.basis.version();
        let mut changes = TableChanges::default();
        let addresses = predicate.erased_addresses();
        for (key, events) in changed_points(self.view, &self.table, keys, since)? {
            if let Err(error) = self.add_row(&mut changes, &key, events, &addresses)? {
                return Ok(Err(error));
            }
        }
        self.finish_changes(changes, predicate, commit)
    }

    fn row_redactions(
        &self, id: &[u8], events: &[StoredEvent], addresses: &ErasedAddresses<'_>,
    ) -> Result<Vec<RowErase>> {
        let iid = match events.first() { Some(event) => event.iid, None => self.view.reads.binary_iid(&self.table, id)? };
        let named = self.boundaries.and_then(|rows| rows.get(&iid));
        Ok(row_erases(self.view.meta(), named, self.erased, iid, events, id, addresses))
    }

    fn add_row(
        &self, changes: &mut TableChanges, id: &[u8], events: &[StoredEvent], addresses: &ErasedAddresses<'_>,
    ) -> Result<std::result::Result<(), ChangeError>> {
        let since = self.basis.basis.version();
        let untold = self.untold;
        let erases = self.row_redactions(id, events, addresses)?;
        if let Err(error) = self.record_erases(changes, &erases) { return Ok(Err(error)); }
        let (stored, superseded) = match self.read_versions(events)? {
            Ok(versions) => versions,
            Err(error) => return Ok(Err(error)),
        };
        // An erase after the basis can be all that the index names the row for: the version that it took shows at neither end, or a
        // merge left it out. Where the guard selects that version, the erase already counts.
        let erased_since = erases.iter().any(|erase| rows_w31_step::erased_after(erase.at, since.0));
        // The rows of a table without valid time hold at every instant, so each edit there meets the whole slice.
        let covered = rows_w41_step::gap_covered(superseded, erased_since);
        let known = row_images(changes, self.defined, id, since, self.basis.system_time, &stored, covered)?;
        Ok(rows_step::image_result(known, untold))
    }

    fn record_erases(&self, changes: &mut TableChanges, erases: &[RowErase]) -> std::result::Result<(), ChangeError> {
        match counted_erase::first_after(erases, self.basis.basis.position(), self.latest.0) {
            Ok(at) => {
                changes.redacted = rows_w41_step::first_of(changes.redacted.map(|v| v.0), at).map(Version);
                Ok(())
            }
            Err(counted_erase::Unplaced) => Err(self.unplaced_error(erases)),
        }
    }

    fn unplaced_error(&self, erases: &[RowErase]) -> ChangeError {
        if erases.iter().all(|erase| rows_w41_step::erase_known(erase.selected, erase.at.is_some())) {
            ChangeError::Unavailable
        } else {
            self.untold
        }
    }

    /// The ledger names masks at their original positions. Staged masks use this decision's version line.
    fn version_masks(&self, event: &StoredEvent) -> Option<Masks> {
        let erasures = self.view.head.snapshot().lineage_erasures();
        let source = mark_of(event);
        let masks = Masks::read(left(erasures.slot(&self.table, event.iid, source.time, source.version, source.ordinal)));
        if let Some(boundaries) = self.boundaries.and_then(|rows| rows.get(&event.iid)) {
            return self.ledger_masks(masks, boundaries, source);
        }
        Some(match self.erased {
            Some(erased) => staged_masks(masks, erased, event.iid, source, self.basis.basis.version()),
            None => masks,
        })
    }

    fn ledger_masks(&self, mut masks: Masks, boundaries: &RowBoundaries, source: EraseMark) -> Option<Masks> {
        let since = self.basis.basis.version();
        let latest = self.latest;
        let meta = self.view.meta();
        for boundary in boundaries {
            let Some(replacement) = meta.ledger_erase_slot(boundary, source) else { continue; };
            let at = meta.erase_on_history(boundary.issuer, boundary.version.0)?;
            judge_step::image_in_window(since.0, latest.0, at.0)?;
            masks = masks.erased(since.0, at.0, slot_left(replacement));
        }
        Some(masks)
    }

    fn read_versions<'e>(
        &self, events: &'e [StoredEvent],
    ) -> Result<std::result::Result<(Vec<Stored<&'e StoredEvent>>, bool), ChangeError>> {
        let mut superseded = false;
        let mut stored = Vec::with_capacity(events.len());
        for event in events.iter().rev() {
            match self.read_image(event)? {
                Ok(Some(image)) => stored.push(image),
                Ok(None) => superseded = true,
                Err(error) => return Ok(Err(error)),
            }
        }
        Ok(Ok((stored, superseded)))
    }

    fn read_image<'e>(&self, event: &'e StoredEvent) -> Result<std::result::Result<Option<Stored<&'e StoredEvent>>, ChangeError>> {
        let (kind, masks) = match self.version_kind(event)? {
            Ok(Some(version)) => version,
            Ok(None) => return Ok(Ok(None)),
            Err(error) => return Ok(Err(error)),
        };
        Ok(self.image_position(event, masks).map(|at| Some(Stored {
            lo: event.valid_time.lower().0, hi: event.valid_time.upper().0, kind, masks, at: at.map(|at| at.0), written: event,
        })))
    }

    fn put_version(
        &self, event: &StoredEvent, row: &StructFields<Value>,
    ) -> Result<std::result::Result<Option<(Kind, Masks)>, ChangeError>> {
        match rows_w31_step::standing_in(self.generation, cells::written_position(row)) {
            rows_w31_step::Standing::Current => {}
            rows_w31_step::Standing::Superseded => return Ok(Ok(None)),
            rows_w31_step::Standing::Untold => return Ok(Err(self.untold)),
        }
        let kind = Kind::Put { expires: cells::expiry(row)? };
        Ok(self.version_masks(event).map(|masks| Some((kind, masks))).ok_or(self.untold))
    }

    fn version_kind(
        &self, event: &StoredEvent,
    ) -> Result<std::result::Result<Option<(Kind, Masks)>, ChangeError>> {
        let untold = self.untold;
        let (kind, masks) = match &event.operation {
            StoredOperation::Put(row) => return self.put_version(event, row),
            StoredOperation::Delete(_) | StoredOperation::Redacted => (Kind::Blank, self.version_masks(event)),
            StoredOperation::Erase => (Kind::Erase, Some(Masks::read(Left::Whole))),
        };
        let Some(masks) = masks else { return Ok(Err(untold)); };
        Ok(Ok(Some((kind, masks))))
    }

    fn image_position(&self, event: &StoredEvent, masks: Masks) -> std::result::Result<Option<Version>, ChangeError> {
        let latest = self.latest;
        if rows_w31_step::erased_after(masks.later.map(|hidden| hidden.at), latest.0) { return Err(ChangeError::Unavailable); }
        // This read takes no mask, but a file written after the erase holds the version as its redaction. `changed_slices` then
        // no longer sees that it was a put.
        if !image_explained(event, masks) {
            return Err(self.untold);
        }
        match change_position(event, self.basis, latest) {
            Ok(position) => Ok(position),
            // Neither end takes a version that was gone at the basis, wherever it was written.
            Err(error) => rows_w41_step::hidden_position(masks.hidden_at_both_ends(), error),
        }
    }

    fn first_redefinition(&self) -> Result<std::result::Result<Option<u64>, ChangeError>> {
        let registry = cells::definitions_table_ref();
        let iid = rtdb_fold_persisted::typed_definition::with_definition_id(&self.defined.def.table, |id| {
            self.view.reads.binary_iid(registry, id)
        })?;
        let mut redefined = None;
        for event in self.view.reads.since(&registry, iid, self.basis.basis.position())? {
            match change_position(event, self.basis, self.latest) {
                Ok(at) => redefined = rows_w41_step::first_of(redefined, at.map(|at| at.0)),
                Err(error) => return Ok(Err(error)),
            }
        }
        Ok(Ok(redefined))
    }

    fn finish_changes(
        &self, mut changes: TableChanges, predicate: &Predicate, commit: Timestamp,
    ) -> Result<std::result::Result<TableChanges, ChangeError>> {
        let view = self.view;
        let def = &self.defined.def;
        let since = self.basis.basis.version();
        if def.expires {
            changes.expiring = rows_that_expired(view, self.defined, predicate, self.basis.system_time, commit)?;
        }
        let redefined = match self.first_redefinition()? {
            Ok(at) => at,
            Err(error) => return Ok(Err(error)),
        };
        let whole = whole_change(
            &view.meta().restore_links().collect::<Vec<_>>(), |restore| restore.marker.0, view.meta().table(&self.table).map(|definition| definition.generation),
            redefined, since.0,
        );
        changes.wholesale = whole.map(Version);
        Ok(Ok(changes))
    }
}

fn staged_masks(mut masks: Masks, erased: &ErasedIids, iid: Iid, source: EraseMark, since: Version) -> Masks {
    // In-flight, unledgered masks were authored on this decision's own version line.
    if let Some(mark) = erased.mark(iid).filter(|mark| mark.covers(source.time, source.version, source.ordinal)) {
        masks = masks.erased(since.0, mark.version, Left::Nothing);
    }
    if let Some((_, at)) = erased.tombstoned_at(iid, source.time, source.version, source.ordinal) {
        masks = masks.erased(since.0, at, Left::Empty);
    }
    masks
}
