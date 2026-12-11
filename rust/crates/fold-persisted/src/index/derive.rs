//! Derivation of signed sections over stored event histories.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_index::{derive::{Asserted, IndexTarget, ProjectableImage}, projection::VersionId, section::{IndexDelta, Section}};
use rtdb_value::{error::Result, id::Iid, time::Interval};

pub fn version_of(event: &StoredEvent) -> VersionId {
    VersionId { iid: event.iid.0, system_from: event.system_from.0, ordinal: event.header().ordinal() }
}

fn span(valid: &Interval) -> (i64, i64) { (valid.lower().0, valid.upper().0) }

pub fn derive_event<I: ProjectableImage>(
    held: &mut Vec<Asserted<I>>, event: &StoredEvent, put: Option<I>, stamp: Option<(u64, i64)>,
    indexes: &[IndexTarget<'_, I::Backfill>], delta: &mut IndexDelta,
) {
    let span = if matches!(event.operation, StoredOperation::Erase) { (i64::MIN, i64::MAX) } else { span(&event.valid_time) };
    rtdb_index::derive::derive_event(held, span, put, stamp, indexes, delta);
}

/// Derives the signed effects of one file's events, using retained history to resolve their before-images.
/// Preceding events in other files establish the versions those effects retract.
pub fn derive_file<'a, I: ProjectableImage>(
    target: &IndexTarget<'_, I::Backfill>,
    file: &[StoredEvent],
    histories: &'a BTreeMap<Iid, Vec<StoredEvent>>,
    image: impl Fn(&'a StoredEvent) -> Result<Option<I>>,
) -> Result<Section> {
    let held: BTreeSet<_> = file.iter().map(|event| event.header().version()).collect();
    let mut derived = derive_events(
        std::slice::from_ref(target), histories.values().flatten(), |event| held.contains(&event.header().version()), image,
    )?;
    Ok(Section::new(derived.remove(&target.key).unwrap_or_default()))
}

/// Applies retained events in commit order, emitting only the events selected for the destination section.
pub fn derive_events<'a, I: ProjectableImage>(
    indexes: &[IndexTarget<'_, I::Backfill>],
    events: impl IntoIterator<Item = &'a StoredEvent>,
    emit: impl Fn(&StoredEvent) -> bool,
    image: impl Fn(&'a StoredEvent) -> Result<Option<I>>,
) -> Result<IndexDelta> {
    let mut delta: IndexDelta = indexes.iter().map(|target| (target.key.clone(), Vec::new())).collect();
    if indexes.is_empty() { return Ok(delta); }
    let mut events: Vec<_> = events.into_iter().collect();
    events.sort_by_key(|event| event.header().precedence());
    let mut rows: BTreeMap<Iid, Vec<Asserted<I>>> = BTreeMap::new();
    for event in events {
        let at = event.position.map_or(0, |position| u64::try_from(position.transaction.0).unwrap_or(0));
        let stamp = emit(event).then_some((at, event.system_from.0));
        let held = rows.entry(event.iid).or_default();
        derive_event(held, event, image(event)?, stamp, indexes, &mut delta);
    }
    Ok(delta)
}
