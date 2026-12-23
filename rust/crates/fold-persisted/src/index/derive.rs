//! Derivation of signed sections over stored event histories.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::event::{EncodedEvent, StoredEvent};
use rtdb_index::{derive::{Asserted, IndexTarget, ProjectableImage, claim::{Claim, claims}}, projection::VersionId, section::{IndexDelta, Section}};
use rtdb_value::{error::{Anomaly, Result}, id::Iid, time::{EventOp, Interval, RowVersion}, timestamp::Timestamp};

pub fn version_of(event: &StoredEvent) -> VersionId {
    event.header().version().into()
}

/// Distinct valid-time pieces can share the same source version.
pub(super) fn piece(event: &StoredEvent) -> (RowVersion, Timestamp) {
    (event.header().version(), event.valid_time.lower())
}

/// Validate the whole timeline before a section or a text checkpoint consumes any image.
pub(super) fn replay_events<'a, E: EncodedEvent + 'a>(
    events: impl IntoIterator<Item = &'a E>,
) -> Result<Vec<&'a E>> {
    let replay_order = |event: &E| {
        let header = event.header();
        (header.precedence(), header.valid_time.lower())
    };
    let mut events: Vec<_> = events.into_iter().collect();
    // A repeated before-image can change later retractions even when this file
    // owns neither copy. Equal pieces necessarily share both replay coordinates.
    events.sort_by_key(|event| replay_order(*event));
    for tied in events.chunk_by(|a, b| replay_order(*a) == replay_order(*b)) {
        if tied.len() == 1 { continue; }
        let mut iids = BTreeSet::new();
        if tied.iter().any(|event| !iids.insert(event.header().iid)) {
            return Err(Anomaly::from_code(crate::errors::CORRUPT_PAGE,
                "An index timeline contains a repeated version at the same valid start"));
        }
    }
    Ok(events)
}

fn span(valid: &Interval) -> (i64, i64) { (valid.lower().0, valid.upper().0) }

pub fn derive_event<I: ProjectableImage>(
    held: &mut Vec<Asserted<I>>, event: &impl EncodedEvent, put: Option<I>, stamp: Option<(u64, i64)>,
    indexes: &[IndexTarget<'_, I::Backfill>], delta: &mut IndexDelta,
) {
    let header = event.header();
    let span = if header.op == EventOp::Erase { (i64::MIN, i64::MAX) } else { span(&header.valid_time) };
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
    let inconsistent = || Anomaly::from_code(crate::errors::CORRUPT_PAGE,
        "An index repair could not match each file event exactly once in retained history");
    let mut owned = BTreeMap::new();
    for event in file {
        if owned.insert(piece(event), Some(event)).is_some() { return Err(inconsistent()); }
    }
    let mut derived = derive_events(
        std::slice::from_ref(target), histories.values().flatten(),
        |event| {
            let slot = owned.get_mut(&piece(event));
            let held = slot.is_some();
            let original = slot.and_then(Option::take);
            // Recency and physical field order can differ between the file and the history read.
            let same = match original {
                Some(original) => original.retained_history_fingerprint()? == event.retained_history_fingerprint()?,
                None => false,
            };
            match claims(held, original.is_some(), same) {
                Claim::Owned => Ok(true),
                Claim::Elsewhere => Ok(false),
                Claim::Refused => Err(inconsistent()),
            }
        },
        image,
    )?;
    if owned.values().any(Option::is_some) { return Err(inconsistent()); }
    Ok(Section::new(derived.remove(&target.key).unwrap_or_default()))
}

/// Applies retained events in commit order, emitting only the events selected for the destination section.
pub fn derive_events<'a, I: ProjectableImage, E: EncodedEvent + 'a>(
    indexes: &[IndexTarget<'_, I::Backfill>],
    events: impl IntoIterator<Item = &'a E>,
    mut emit: impl FnMut(&E) -> Result<bool>,
    image: impl Fn(&'a E) -> Result<Option<I>>,
) -> Result<IndexDelta> {
    let mut delta: IndexDelta = indexes.iter().map(|target| (target.key.clone(), Vec::new())).collect();
    if indexes.is_empty() { return Ok(delta); }
    let events = replay_events(events)?;
    let mut rows: BTreeMap<Iid, Vec<Asserted<I>>> = BTreeMap::new();
    for event in events {
        let header = event.header();
        let at = header.version().transaction_version().0;
        let stamp = emit(event)?.then_some((at, header.system_from.0));
        let held = rows.entry(header.iid).or_default();
        derive_event(held, event, image(event)?, stamp, indexes, &mut delta);
    }
    Ok(delta)
}
