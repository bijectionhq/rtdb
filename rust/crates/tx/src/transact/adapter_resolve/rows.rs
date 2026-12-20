//! Visible, selected and changed typed rows at retained cuts.

use super::*;

/// The events of one entity of `table`, newest first, as the lineage's erase ledgers leave them: without the versions
/// an erase of their entity hides or that were written before the table's current generation, and with each version an
/// erase by unit named exactly read as a tombstone over its own valid-time slice.
pub(super) fn unmasked<'e>(view: &View<'_>, table: &TableRef, events: &'e [StoredEvent]) -> Vec<Cow<'e, StoredEvent>> {
    let generation = view.meta().table(table).map_or(0, |definition| definition.generation);
    unmasked_generation(view, table, generation, events)
}

pub(super) fn unmasked_generation<'e>(view: &View<'_>, table: &TableRef, generation: u64, events: &'e [StoredEvent]) -> Vec<Cow<'e, StoredEvent>> {
    let erasures = view.head.snapshot().lineage_erasures();
    events.iter().filter_map(|event| match &event.operation {
        StoredOperation::Erase => Some(Cow::Borrowed(event)),
        StoredOperation::Put(stored) if generation > 0
            && cells::written_position(stored).is_none_or(|position| position < generation) => None,
        _ => match erasures.slot(table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal()) {
            None => Some(Cow::Borrowed(event)),
            Some(Slot::Tombstone) => Some(Cow::Owned(tombstone(event))),
            Some(Slot::Erased) => None,
        },
    }).collect()
}

/// An exactly erased version as every read takes it: a payload-free delete over its own valid-time slice, at its own
/// system time and ordinal.
fn tombstone(event: &StoredEvent) -> StoredEvent {
    StoredEvent {
        admission: None, operation: StoredOperation::DELETE, iid: event.iid, valid_time: event.valid_time,
        system_from: event.system_from, position: event.position, commit_position: event.commit_position,
        origin: event.origin, recency: event.recency, entity_key: event.entity_key.clone(),
    }
}

pub(super) fn entity_rows(view: &View<'_>, defined: &Defined, id: &[u8]) -> Result<Vec<typed::Row>> {
    let table = defined.def.table.table_ref();
    let iid = view.reads.entity_iid(&table, &entity_id(id))?;
    cells::visible_rows(defined, id, unmasked(view, &table, view.reads.point(&table, iid)?).iter().map(Cow::as_ref))
}

/// The entries of each of `ranges` of `table`, sought through its key index.
pub(super) fn seeks<'v>(view: &'v View<'_>, table: &TableRef, ranges: impl IntoIterator<Item = KeyRange>) -> Result<Vec<&'v [(Vec<u8>, Vec<StoredEvent>)]>> {
    all_read(ranges.into_iter().map(|(lo, hi)| view.reads.seek(table, &lo, &hi)))
}

/// Every event of the row at each storage key of `keys` of `table`, newest first.
pub(super) fn points<'v>(view: &'v View<'_>, table: &TableRef, keys: BTreeSet<Vec<u8>>) -> Result<Vec<(Vec<u8>, &'v [StoredEvent])>> {
    all_read(keys.into_iter().map(|key| {
        let iid = view.reads.entity_iid(table, &entity_id(&key))?;
        Ok((key, view.reads.point(table, iid)?))
    }))
}

/// The key ranges of a predicate's rows: each explicit place's, each family member's the places index names, or the
/// whole table where it selects every place.
pub(super) fn selected_rows(view: &View<'_>, table: &TableName, predicate: &Predicate) -> Result<Vec<KeyRange>> {
    let selection = PlaceSeeks::of(predicate);
    let members = family_members(view, table, &selection)?;
    Ok(selection.row_ranges(members))
}

pub(super) fn family_members(view: &View<'_>, table: &TableName, selection: &PlaceSeeks) -> Result<Vec<Vec<u8>>> {
    let families = seeks(view, &Index::Places.of(table), selection.family_ranges())?;
    families.into_iter().flatten().map(|(key, _)| family_place(key)).collect()
}

fn family_place(key: &[u8]) -> Result<Vec<u8>> {
    match split_ordered_place(key) {
        Some((place, [])) => Ok(place),
        _ => Err(invalid_record()),
    }
}

#[test]
fn an_unreadable_family_member_is_not_an_empty_family() {
    let mut key = index::places_key(b"a\0b");
    assert_eq!(family_place(&key).unwrap(), b"a\0b");
    assert!(family_place(&key[..key.len() - 1]).is_err());
    key.push(0);
    assert!(family_place(&key).is_err());
}

/// The visible versions an `absent` guard may match ([`GuardSeek`]): the rows the required unit's entries name at its
/// places, the rows the expiry index names where its filter bounds `_expires` above, and each selected place's own key
/// range, or the whole table for every place, otherwise.
pub(super) fn sought_rows(view: &View<'_>, defined: &Defined, predicate: &Predicate) -> Result<Vec<typed::Row>> {
    let def = &defined.def;
    let table = def.table.table_ref();
    let mut rows = Vec::new();
    match GuardSeek::of(predicate, view.meta().visibility(&table)) {
        GuardSeek::Units(unit) => {
            let mut keys = BTreeSet::new();
            for (entry, _) in seeks(view, &Index::Units.of(&def.table), [index::unit_entries(&unit)])?.into_iter().flatten() {
                let key = index::unit_row(entry).ok_or_else(invalid_record)?;
                let (place, _) = rtdb_value::place::split_key(&key).ok_or_else(invalid_record)?;
                if predicate.admits_place(place) { keys.insert(key); }
            }
            for (id, events) in points(view, &table, keys)? {
                rows.extend(cells::visible_rows(defined, &id, unmasked(view, &table, events).iter().map(Cow::as_ref))?);
            }
        }
        GuardSeek::Expires(from, to) => {
            let ranges = predicate.places.iter().map(|place| index::expiring_at(place, from, Some(to)))
                .chain(predicate.families.iter().map(|family| index::family_entries(family)));
            let keys = seeks(view, &Index::Expires.of(&def.table), ranges)?.into_iter().flatten()
                .map(|(key, _)| expiry_address(key)).collect::<Result<_>>()?;
            for (id, events) in points(view, &table, keys)? {
                rows.extend(cells::visible_rows(defined, &id, unmasked(view, &table, events).iter().map(Cow::as_ref))?);
            }
        }
        GuardSeek::Places => {
            for (id, events) in seeks(view, &table, selected_rows(view, &def.table, predicate)?)?.into_iter().flatten() {
                rows.extend(cells::visible_rows(defined, id, unmasked(view, &table, events).iter().map(Cow::as_ref))?);
            }
        }
    }
    Ok(rows.into_iter().filter(|row| predicate.admits_place(&row.place)).collect())
}

pub(super) fn expiry_address(key: &[u8]) -> Result<Vec<u8>> {
    let (place, _, id) = index::split_expires_key(key).ok_or_else(invalid_record)?;
    if id.is_empty() || u16::try_from(place.len()).is_err() { return Err(invalid_record()); }
    Ok(rtdb_value::place::row_key(&place, id))
}

/// The storage keys of the rows the change index names at a predicate's places after `since`, or at every place.
pub(super) fn changed_rows(view: &View<'_>, table: &TableName, predicate: &Predicate, since: Version) -> Result<BTreeSet<Vec<u8>>> {
    let changes = Index::Changes.of(table);
    // Every range is requested before any refuses, so one round fetches what each lacks.
    let entries = seeks(view, &changes, PlaceSeeks::of(predicate).change_ranges(since.0))?;
    let mut keys = BTreeSet::new();
    for (key, events) in entries.into_iter().flatten() {
        let (position, row) = change_address(key, view.cut.basis.position())?;
        if position <= since.0 { continue; }
        if !events.iter().any(|event| matches!(&event.operation, StoredOperation::Put(stored)
            if cells::written_position(stored) == Some(position)
                && matches!(stored.get(index::ROW_CELL), Some(Value::Binary(address)) if address == &row)))
        {
            return Err(invalid_record());
        }
        keys.insert(row);
    }
    Ok(keys)
}

fn change_address(key: &[u8], through: u64) -> Result<(u64, Vec<u8>)> {
    let (place, position, id) = index::split_changes_key(key).ok_or_else(invalid_record)?;
    if position == 0 || position > through || u16::try_from(place.len()).is_err()
        || id.is_empty() || index::changes_key(&place, position, id) != key
    {
        return Err(invalid_record());
    }
    Ok((position, rtdb_value::place::row_key(&place, id)))
}

#[test]
fn change_lookup_requires_a_committed_coordinate_and_complete_place() {
    let key = index::changes_key(b"p\0x", 7, b"id");
    assert_eq!(change_address(&key, 7).unwrap(), (7, rtdb_value::place::row_key(b"p\0x", b"id")));
    assert!(change_address(&key, 6).is_err());
    assert!(change_address(&key[..key.len() - 3], 7).is_err());
    assert!(change_address(&index::changes_key(b"p", 0, b"id"), 7).is_err());
}

pub(super) fn prefix_eligible(view: &View<'_>, definition: &Defined) -> bool {
    !rtdb_typed::bound::is_bound_table(&definition.def.table)
        && !definition.def.instant_series()
        && !definition.def.expires
        && view.meta().visibility(&definition.def.table.table_ref()).is_none()
}

pub(super) fn definition_at_or_before(view: &View<'_>, table: &TableRef, through: u64) -> bool {
    view.meta().defined_at(table).is_some_and(|basis| {
        basis.database_id() == view.cut.basis.database_id() && basis.position() <= through
    })
}

/// A checked absence only needs the current versions of keys changed since its known-empty cut.
pub(super) fn staged_absence_rows(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, prefix: Option<&(u64, [u8; 32])>,
) -> Result<Option<Vec<typed::Row>>> {
    let Some(&(through, mask)) = prefix else { return Ok(None); };
    let table = predicate.table.table_ref();
    if through > view.cut.basis.position()
        || !prefix_eligible(view, defined)
        || !definition_at_or_before(view, &table, through)
        || view.meta().restores().iter().any(|restore| restore.at > through)
        || mask != view.head.snapshot().lineage_erasures().read_fingerprint()
        || change_basis_time(view, Version(through))?.is_err()
    {
        return Ok(None);
    }
    let keys = changed_rows(view, &predicate.table, predicate, Version(through))?;
    let mut rows = Vec::new();
    for (id, events) in points(view, &table, keys)? {
        rows.extend(cells::visible_rows(defined, &id, unmasked(view, &table, events).iter().map(Cow::as_ref))?);
    }
    Ok(Some(rows))
}

pub(super) fn staged_place_changes(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, since: Version, prefix: Option<&(u64, [u8; 32])>,
) -> Result<std::result::Result<TableChanges, ChangeError>> {
    if let Some(&(through, mask)) = prefix
        && since.0 <= through && through <= view.cut.basis.position()
        && prefix_eligible(view, defined)
        && mask == view.head.snapshot().lineage_erasures().read_fingerprint()
    {
        match place_changes_after(view, defined, predicate, since, Version(through))? {
            Ok(changes) if changes.wholesale.is_none() => return Ok(Ok(changes)),
            Err(error) => return Ok(Err(error)),
            Ok(_) => {}
        }
    }
    place_changes(view, defined, predicate, since)
}

pub(super) fn change_basis_time(view: &View<'_>, since: Version) -> Result<std::result::Result<Timestamp, ChangeError>> {
    let head = view.cut;
    let after = match view.exact(Basis::new(head.basis.database_id(), since.0)) {
        Ok(cut) => cut.system_time,
        Err(error) if db_writer::needs_reads(&error) => return Err(error),
        Err(_) => return Ok(Err(ChangeError::Unavailable)),
    };
    let window = i64::try_from(view.meta().readable_window().as_micros()).unwrap_or(i64::MAX);
    if rtdb_typed::judge::judge_step::retired_basis(since.0, after.0, head.system_time.0, window) {
        return Ok(Err(ChangeError::Retired { floor: Version(head.basis.position()) }));
    }
    Ok(Ok(after))
}

/// The changes at a predicate's places after `since`, over the rows the change index names there: for every row
/// written, deleted or erased after it, the image of each version written since, at its written position, and each
/// affected before-image at its edit, including the remaining slices of a temporal overwrite. If an erase has removed a row's
/// payload, its address and valid slice still identify the affected selection.
/// A restore that undid batches after `since`, a generation begun after it and a definition recorded after it change
/// the table as a whole.
pub(super) fn place_changes(view: &View<'_>, defined: &Defined, predicate: &Predicate, since: Version) -> Result<std::result::Result<TableChanges, ChangeError>> {
    place_changes_after(view, defined, predicate, since, since)
}

/// Read only candidate keys that changed after the checked prefix, while keeping their original basis and images.
fn place_changes_after(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, since: Version, changed_after: Version,
) -> Result<std::result::Result<TableChanges, ChangeError>> {
    let def = &defined.def;
    let head = view.cut;
    let after = match change_basis_time(view, since)? {
        Ok(after) => after,
        Err(error) => return Ok(Err(error)),
    };
    let basis = Cut { basis: Basis::new(head.basis.database_id(), since.0), system_time: after };
    let latest = Version(head.basis.position());
    let table = def.table.table_ref();
    if inherited_erase_since(view, &table, predicate, since) {
        return Ok(Err(ChangeError::Unavailable));
    }
    let erasures = view.head.snapshot().lineage_erasures();
    let generation = view.meta().table(&table).map_or(0, |definition| definition.generation);
    let erased = erasures.table(&table);
    let boundaries = erasures.boundaries(&table);
    let meta = view.meta();
    let mut changes = TableChanges::default();
    let erased_addresses = predicate.erased_addresses();
    for (key, events) in points(view, &table, changed_rows(view, &def.table, predicate, changed_after)?)? {
        let id = &key;
        // An erase after the basis changes only the rows it hides: their versions stay in the images, so the guard
        // conflicts at their own places and nowhere else in the table. A version an erase by unit named at or before the
        // basis reads as the tombstone it is from then on.
        let mask = |event: &StoredEvent| {
            let header = event.header();
            let source = EraseMark {
                time: event.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal(),
            };
            let mut slot = None;
            let mut later = None;
            if let Some(boundaries) = boundaries.and_then(|rows| rows.get(&event.iid)) {
                for boundary in boundaries {
                    let Some(replacement) = meta.ledger_erase_slot(boundary, source) else { continue; };
                    match meta.erase_on_history(boundary.issuer, boundary.version.0) {
                        Some(at) if at <= since => {
                            if slot != Some(Slot::Erased) { slot = Some(replacement); }
                        }
                        at => later = later.into_iter().chain([at.unwrap_or(latest)]).min(),
                    }
                }
            } else if let Some(erased) = erased {
                // In-flight, unledgered masks were authored on this decision's own version line.
                if let Some(mark) = erased.mark(event.iid).filter(|mark| mark.covers(source.time, source.version, source.ordinal)) {
                    if mark.version <= since.0 { slot = Some(Slot::Erased); }
                    else { later = Some(Version(mark.version)); }
                }
                if let Some((_, at)) = erased.tombstoned_at(event.iid, source.time, source.version, source.ordinal) {
                    if at <= since.0 && slot != Some(Slot::Erased) { slot = Some(Slot::Tombstone); }
                    else if at > since.0 { later = later.into_iter().chain([Version(at)]).min(); }
                }
            }
            (slot, later)
        };
        let mut erased_since = None;
        let unmasked: Vec<Cow<'_, StoredEvent>> = events.iter().filter_map(|event| match &event.operation {
            StoredOperation::Erase => Some(Cow::Borrowed(event)),
            StoredOperation::Put(stored) if generation > 0
                && cells::written_position(stored).is_none_or(|position| position < generation) => None,
            _ => {
                let (slot, later) = mask(event);
                erased_since = erased_since.into_iter().chain(later).min();
                if slot.is_none() && matches!(event.operation, StoredOperation::Redacted) {
                    let to = event.valid_time.upper().0;
                    let valid = typed::ValidTime { from: event.valid_time.lower().0, to: (to < i64::MAX).then_some(to) };
                    if erased_addresses.admits(&key, &valid) {
                        let redacted = later.or_else(|| event_after(event, basis)
                            .then(|| event_version(event).map_or(latest, Version)));
                        changes.redacted = changes.redacted.into_iter().chain(redacted).min();
                    }
                }
                match slot {
                    Some(Slot::Erased) => None,
                    Some(Slot::Tombstone) => Some(Cow::Owned(tombstone(event))),
                    None => Some(Cow::Borrowed(event)),
                }
            }
        }).collect();
        let events: Vec<&StoredEvent> = unmasked.iter().map(Cow::as_ref).collect();
        let later: Vec<&StoredEvent> = events.iter().copied().filter(|event| event_after(event, basis)).collect();
        if later.is_empty() && erased_since.is_none() { continue; }
        let at = |event: &StoredEvent| {
            let position = event_version(event).or_else(|| match &event.operation {
                StoredOperation::Put(stored) => cells::written_position(stored),
                _ => None,
            });
            position.map_or(latest, Version)
        };
        if def.valid_time() {
            // Newest first. The suffix after each event is its actual predecessor, including
            // earlier ordinals in this commit. A disjoint edit must not acquire its competitor.
            for (i, event) in events.iter().enumerate().filter(|(_, event)| event_after(event, basis)) {
                let upper = event.valid_time.upper().0;
                let edit = if matches!(event.operation, StoredOperation::Erase) { typed::ValidTime::ALWAYS }
                    else { typed::ValidTime { from: event.valid_time.lower().0, to: (upper < i64::MAX).then_some(upper) } };
                for row in cells::visible_rows(defined, id, events[i + 1..].iter().copied())? {
                    if row.live_at(after.0) { changes.overwrite(at(event), row, edit); }
                }
            }
        }
        for event in &later {
            if let StoredOperation::Put(stored) = &event.operation {
                changes.images.push((at(event), cells::row(defined, id, event.valid_time, stored)?));
            }
        }
        // A version already expired at the basis was absent to the guard there, so a later removal of it (a sweep's
        // above all) changes nothing the guard saw.
        let first = later.iter().filter(|_| !def.valid_time()).map(|event| at(event)).chain(erased_since).min();
        if let Some(first) = first {
            let before = cells::visible_rows(defined, id, events.iter().copied().filter(|event| !event_after(event, basis)))?;
            changes.images.extend(before.into_iter().filter(|row| row.live_at(after.0)).map(|row| (first, row)));
        }
    }
    if def.expires {
        changes.expiring = expiring_rows(view, defined, predicate, basis, after)?.into_iter().map(|(_, row)| row).collect();
    }
    let restored = view.meta().restores().iter()
        .filter(|restore| restore.at > since.0)
        .map(|restore| Version(restore.at))
        .min();
    let regenerated = view.meta().table(&table)
        .filter(|definition| definition.generation > since.0)
        .map(|definition| Version(definition.generation));
    // An evolving definition keeps the table's generation, so its registry row says when the schema last changed.
    let registry = cells::definitions();
    let iid = view.reads.entity_iid(&registry, &entity_id(&cells::definition_id(&def.table)))?;
    let redefined = view.reads.point(&registry, iid)?.iter()
        .filter(|event| event_after(event, basis))
        .map(|event| event_version(event).or_else(|| match &event.operation {
            StoredOperation::Put(stored) => cells::written_position(stored).filter(|&pos| pos > since.0),
            _ => None,
        }).map_or(latest, Version))
        .min();
    changes.wholesale = restored.into_iter().chain(regenerated).chain(redefined).min();
    Ok(Ok(changes))
}
