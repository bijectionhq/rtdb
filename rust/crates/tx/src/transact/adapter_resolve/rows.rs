//! Visible, selected and changed typed rows at retained cuts.

use rtdb_index::derive::moves::{Change, Moved, Source, moved};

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

fn visible_points(view: &View<'_>, defined: &Defined, table: &TableRef, keys: BTreeSet<Vec<u8>>) -> Result<Vec<typed::Row>> {
    let mut rows = Vec::new();
    for (id, events) in points(view, table, keys)? {
        rows.extend(cells::visible_rows(defined, &id, unmasked(view, table, events).iter().map(Cow::as_ref))?);
    }
    Ok(rows)
}

/// The visible versions an `absent` guard may match ([`GuardSeek`]): the rows the required unit's entries name at its
/// places, the rows the expiry index names where its filter bounds `_expires` above, and each selected place's own key
/// range, or the whole table for every place, otherwise.
pub(super) fn sought_rows(view: &View<'_>, defined: &Defined, predicate: &Predicate) -> Result<Vec<typed::Row>> {
    let def = &defined.def;
    let table = def.table.table_ref();
    let rows = match GuardSeek::of(predicate, view.meta().visibility(&table)) {
        GuardSeek::Units(unit) => {
            let mut keys = BTreeSet::new();
            for (entry, _) in seeks(view, &Index::Units.of(&def.table), [index::unit_entries(&unit)])?.into_iter().flatten() {
                let key = index::unit_row(entry).ok_or_else(invalid_record)?;
                let (place, _) = rtdb_value::place::split_key(&key).ok_or_else(invalid_record)?;
                if predicate.admits_place(place) { keys.insert(key); }
            }
            visible_points(view, defined, &table, keys)?
        }
        GuardSeek::Expires(from, to) => {
            let ranges = GuardSeek::expiry_ranges(predicate, from, to);
            let keys = seeks(view, &Index::Expires.of(&def.table), ranges)?.into_iter().flatten()
                .map(|(key, _)| expiry_address(key)).collect::<Result<_>>()?;
            visible_points(view, defined, &table, keys)?
        }
        GuardSeek::Places => {
            let mut rows = Vec::new();
            for (id, events) in seeks(view, &table, selected_rows(view, &def.table, predicate)?)?.into_iter().flatten() {
                rows.extend(cells::visible_rows(defined, id, unmasked(view, &table, events).iter().map(Cow::as_ref))?);
            }
            rows
        }
    };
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

/// Fill one vacant predicate slot. Only a revalidated absence narrows the ordinary seek.
/// Missing reads propagate to the next round, and an empty suffix is a complete answer.
pub(super) fn staged_absence_rows(
    view: &View<'_>, defined: &Defined, predicate: &Predicate, prefix: Option<&(u64, [u8; 32])>,
) -> Result<Vec<typed::Row>> {
    let Some(&(through, mask)) = prefix else { return sought_rows(view, defined, predicate); };
    let table = predicate.table.table_ref();
    if through > view.cut.basis.position()
        || !prefix_eligible(view, defined)
        || !definition_at_or_before(view, &table, through)
        || view.meta().restores().iter().any(|restore| restore.at > through)
        || mask != view.head.snapshot().lineage_erasures().read_fingerprint()
        || change_basis_time(view, Version(through))?.is_err()
    {
        return sought_rows(view, defined, predicate);
    }
    let keys = changed_rows(view, &predicate.table, predicate, Version(through))?;
    visible_points(view, defined, &table, keys)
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
    // Below the raised floor compaction may have dropped the versions that a change left behind.
    if let Some(floor) = view.meta().raised_floor().filter(|floor| since.0 < floor.position) {
        return Ok(Err(ChangeError::Retired { floor: Version(floor.position) }));
    }
    let after = match view.exact(Basis::new(head.basis.database_id(), since.0)) {
        Ok(cut) => cut.system_time,
        Err(error) if db_writer::needs_reads(&error) => return Err(error),
        Err(_) => return Ok(Err(ChangeError::untold(since, Version(head.basis.position())))),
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

/// Time alone can exclude a strictly older image, but cannot attribute an edit to a commit.
fn change_position(event: &StoredEvent, basis: Cut, latest: Version) -> std::result::Result<Option<Version>, ChangeError> {
    let position = event_version(event).or_else(|| match &event.operation {
        StoredOperation::Put(stored) => cells::written_position(stored),
        _ => None,
    });
    match position {
        Some(at) if at > latest.0 => Err(ChangeError::Unavailable),
        Some(at) => Ok((at > basis.basis.position()).then_some(Version(at))),
        None if event.system_from < basis.system_time => Ok(None),
        None => Err(ChangeError::untold(basis.basis.version(), latest)),
    }
}

/// The images of one storage key's slices that its edits after the basis moved out of view or into it. Every slice shown
/// at only one of the two cuts is among them ([`moved`]), a newly exposed edge included, even when its payload did not
/// change. `before` holds the slices visible at the basis, in any order.
fn temporal_images(
    changes: &mut TableChanges, before: &[typed::Row], edits: &[(Version, typed::ValidTime, Option<typed::Row>)],
) {
    let span = |valid: typed::ValidTime| (valid.from, valid.to.unwrap_or(i64::MAX));
    let mut basis: Vec<&typed::Row> = before.iter().collect();
    basis.sort_unstable_by_key(|row| row.valid.from);
    let spans: Vec<_> = basis.iter().map(|row| span(row.valid)).collect();
    let steps: Vec<_> = edits.iter().map(|(_, valid, put)| {
        let (lo, hi) = span(*valid);
        Change { lo, hi, puts: put.is_some() }
    }).collect();
    changes.images.extend(moved(&spans, &steps).into_iter().filter_map(|Moved { slice, edit }| {
        let row = match slice.source {
            Source::Basis(index) => basis[index],
            Source::Put(index) => edits[index].2.as_ref()?,
        };
        let valid = typed::ValidTime { from: slice.lo, to: (slice.hi < i64::MAX).then_some(slice.hi) };
        Some((edits[edit].0, typed::Row { valid, ..row.clone() }))
    }));
}

#[test]
fn a_temporal_summary_preserves_first_matches_and_restarts_at_each_basis() {
    use typed::{Row, ValidTime};
    let slice = |from, to| ValidTime { from, to: Some(to) };
    let row = |valid| Row {
        id: b"a".to_vec(), place: b"tenant\0one".to_vec(), units: BTreeSet::new(),
        valid, expires: None, columns: BTreeMap::new(),
    };
    let original = row(slice(0, 10));
    let middle = row(slice(2, 8));
    let right = row(slice(8, 10));
    let left = row(slice(0, 2));
    let mut full = TableChanges::default();
    full.overwrite(Version(4), original.clone(), middle.valid);
    full.images.push((Version(4), middle.clone()));
    full.overwrite(Version(5), middle.clone(), middle.valid);
    full.images.push((Version(5), middle.clone()));
    for prior in [&left, &middle, &right] {
        full.overwrite(Version(6), prior.clone(), ValidTime::ALWAYS);
    }
    let mut compact = TableChanges::default();
    temporal_images(&mut compact, std::slice::from_ref(&original), &[
        (Version(3), slice(10, 12), None),
        (Version(4), middle.valid, Some(middle.clone())),
        (Version(5), middle.valid, Some(middle.clone())),
        (Version(6), ValidTime::ALWAYS, None),
    ]);
    let first = |changes: &TableChanges, selected: &Row| changes.images.iter()
        .filter_map(|(at, row)| (row == selected).then_some(*at)).min();
    assert!(compact.images.len() < full.images.len());
    for image in [&left, &middle, &right, &original] {
        assert_eq!(first(&compact, image), first(&full, image));
        assert_eq!(first(&compact, image), Some(Version(4)));
    }
    let mut fresh = TableChanges::default();
    temporal_images(&mut fresh, &[left, middle.clone(), right.clone()], &[
        (Version(5), middle.valid, Some(middle.clone())),
        (Version(6), ValidTime::ALWAYS, None),
    ]);
    assert_eq!(first(&fresh, &middle), Some(Version(5)));
    assert_eq!(first(&fresh, &right), Some(Version(6)));
    assert_eq!(first(&fresh, &original), None);

    let mut absent = TableChanges::default();
    temporal_images(&mut absent, &[], &[
        (Version(7), middle.valid, Some(middle.clone())),
        (Version(7), ValidTime::ALWAYS, None),
    ]);
    assert_eq!(absent.images, [(Version(7), middle)]);
}

#[test]
fn a_clock_tie_needs_a_position_and_never_borrows_the_head() {
    use rtdb_value::{position::TxId, time::EventPosition};
    let basis = Cut { basis: Basis::new([1; 16], 4), system_time: Timestamp(10) };
    let mut event = StoredEvent {
        admission: None, position: None, origin: None, entity_key: None, iid: rtdb_value::id::Iid([1; 16]),
        system_from: basis.system_time, commit_position: 0, valid_time: rtdb_value::time::Interval::ALL,
        operation: StoredOperation::DELETE, recency: None,
    };
    assert_eq!(change_position(&event, basis, Version(8)), Err(ChangeError::Retired { floor: Version(8) }));
    event.position = Some(EventPosition { transaction: TxId(5), ordinal: 1 });
    assert_eq!(change_position(&event, basis, Version(8)), Ok(Some(Version(5))));
    assert_eq!(change_position(&event, basis, Version(4)), Err(ChangeError::Unavailable));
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
    // What an erase, a redaction or compaction took from the history after the basis does not come back.
    let untold = ChangeError::untold(since, latest);
    if inherited_erase_since(view, &table, predicate, since) {
        return Ok(Err(untold));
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
                        Some(at) if at <= latest => later = later.into_iter().chain([at]).min(),
                        _ => return None,
                    }
                }
                // A mask that no ledger entry of this row explains is in flight, and its place in this history is unknown.
                if slot.is_none() && later.is_none()
                    && erased.is_some_and(|erased| erased.erases(event.iid, source.time, source.version, source.ordinal))
                {
                    return None;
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
            Some((slot, later))
        };
        let mut erased_since = None;
        let mut superseded = false;
        let mut earlier = Vec::new();
        let mut edits = Vec::new();
        let mut previous = since;
        for event in events.iter().rev() {
            if generation > 0 && let StoredOperation::Put(stored) = &event.operation {
                let Some(written) = cells::written_position(stored) else { return Ok(Err(untold)); };
                if written < generation { superseded = true; continue; }
            }
            let (slot, later) = if matches!(event.operation, StoredOperation::Erase) { (None, None) }
                else if let Some(masked) = mask(event) { masked }
                else { return Ok(Err(untold)); };
            if later.is_some_and(|at| at > latest) { return Ok(Err(ChangeError::Unavailable)); }
            erased_since = erased_since.into_iter().chain(later).min();
            if slot == Some(Slot::Erased) { continue; }
            let at = match change_position(event, basis, latest) {
                Ok(position) => position,
                Err(error) => return Ok(Err(error)),
            };
            let upper = event.valid_time.upper().0;
            let edit = if matches!(event.operation, StoredOperation::Erase) { typed::ValidTime::ALWAYS }
                else { typed::ValidTime { from: event.valid_time.lower().0, to: (upper < i64::MAX).then_some(upper) } };
            if slot.is_none() && matches!(event.operation, StoredOperation::Redacted) && erased_addresses.admits(&key, &edit) {
                changes.redacted = changes.redacted.into_iter().chain(later.or(at)).min();
            }
            let event = if slot == Some(Slot::Tombstone) { Cow::Owned(tombstone(event)) } else { Cow::Borrowed(event) };
            let Some(at) = at else {
                if previous != since { return Ok(Err(untold)); }
                earlier.push(event);
                continue;
            };
            if at < previous { return Ok(Err(untold)); }
            previous = at;
            let put = match &event.operation {
                StoredOperation::Put(stored) => Some(cells::row(defined, id, event.valid_time, stored)?),
                StoredOperation::Delete(_) | StoredOperation::Redacted | StoredOperation::Erase => None,
            };
            edits.push((at, edit, put));
        }
        match rtdb_typed::judge::judge_step::explained(!edits.is_empty(), erased_since.is_some(), superseded) {
            Some(true) => {}
            Some(false) => continue,
            None => return Ok(Err(untold)),
        }
        let mut before = cells::visible_rows(defined, id, earlier.iter().rev().map(Cow::as_ref))?;
        before.retain(|row| row.live_at(after.0));
        let first = if def.valid_time() {
            temporal_images(&mut changes, &before, &edits);
            erased_since
        } else {
            let first = edits.first().map(|edit| edit.0).into_iter().chain(erased_since).min();
            changes.images.extend(edits.into_iter().filter_map(|(at, _, put)| Some((at, put?))));
            first
        };
        if let Some(first) = first {
            changes.images.extend(before.into_iter().map(|row| (first, row)));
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
    let mut redefined = None;
    for event in view.reads.point(&registry, iid)? {
        match change_position(event, basis, latest) {
            Ok(at) => redefined = redefined.into_iter().chain(at).min(),
            Err(error) => return Ok(Err(error)),
        }
    }
    changes.wholesale = restored.into_iter().chain(regenerated).chain(redefined).min();
    Ok(Ok(changes))
}
