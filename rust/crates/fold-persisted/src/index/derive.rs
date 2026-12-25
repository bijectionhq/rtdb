//! Derivation of signed sections over stored event histories.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::event::{EncodedEvent, StoredEvent};
use rtdb_index::{derive::{Asserted, IndexTarget, ProjectableImage, claim::{Claim, claims}}, projection::VersionId, section::{IndexDelta, Section, Sign, SignedEntry, Summary}};
use rtdb_value::{error::{Anomaly, Result}, id::Iid, time::{EventOp, Interval, RowVersion}, timestamp::Timestamp};

pub fn version_of(event: &StoredEvent) -> VersionId {
    event.header().version().into()
}

/// The section that a failed build stores to name the row of `event`: one entry with an empty key. An erase of that version finds
/// it as it finds the entries of every section.
pub fn naming(event: &StoredEvent) -> Section {
    Section::new(vec![SignedEntry {
        key: Vec::new(), version: version_of(event), at: event.commit_position, time: event.system_from.0,
        sign: Sign::Plus, payload: Vec::new(), summary: Summary::default(),
    }])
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
///
/// It stops at a row of `file` that stands in the history and that the index cannot hold ([`IndexTarget::unindexed`]): a search
/// would leave the row out in silence. Only the rows of `file` are judged, so that whoever derives one row at a time finds the
/// one to blame, though the histories hold others. A version that a later one replaced stops nothing, or a row that was put
/// right could never be indexed.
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
    let (mut derived, standing) = replay(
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
    for event in file {
        let versions = standing.get(&event.iid).into_iter().flatten();
        if let Some(error) = versions.filter_map(|version| target.unindexed(&version.image)).next() { return Err(error); }
    }
    Ok(Section::new(derived.remove(&target.key).unwrap_or_default()))
}

/// Applies retained events in commit order, emitting only the events selected for the destination section.
pub fn derive_events<'a, I: ProjectableImage, E: EncodedEvent + 'a>(
    indexes: &[IndexTarget<'_, I::Backfill>],
    events: impl IntoIterator<Item = &'a E>,
    emit: impl FnMut(&E) -> Result<bool>,
    image: impl Fn(&'a E) -> Result<Option<I>>,
) -> Result<IndexDelta> {
    replay(indexes, events, emit, image).map(|(delta, _)| delta)
}

/// As [`derive_events`], with the versions of each row that stand after the last event.
#[allow(clippy::type_complexity)]
fn replay<'a, I: ProjectableImage, E: EncodedEvent + 'a>(
    indexes: &[IndexTarget<'_, I::Backfill>],
    events: impl IntoIterator<Item = &'a E>,
    mut emit: impl FnMut(&E) -> Result<bool>,
    image: impl Fn(&'a E) -> Result<Option<I>>,
) -> Result<(IndexDelta, BTreeMap<Iid, Vec<Asserted<I>>>)> {
    let mut delta: IndexDelta = indexes.iter().map(|target| (target.key.clone(), Vec::new())).collect();
    if indexes.is_empty() { return Ok((delta, BTreeMap::new())); }
    let events = replay_events(events)?;
    let mut rows: BTreeMap<Iid, Vec<Asserted<I>>> = BTreeMap::new();
    for event in events {
        let header = event.header();
        let at = header.version().transaction_version().0;
        let stamp = emit(event)?.then_some((at, header.system_from.0));
        let held = rows.entry(header.iid).or_default();
        derive_event(held, event, image(event)?, stamp, indexes, &mut delta);
    }
    Ok((delta, rows))
}
