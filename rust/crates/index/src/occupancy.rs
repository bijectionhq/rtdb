//! Retained typed place occupancy. A put contributes its place and erasure identity for as long as that version is retained.

use std::{collections::BTreeMap, num::NonZeroUsize, ops::ControlFlow};

use sha2::{Digest, Sha256};

use rtdb_storage_encoding::{index_key::{KeyRange, ordered_component, split_ordered_component, successor}, key_id::KeyId};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::TableRef};

use crate::{projection::VersionId, section::{IndexRead, ScanDirection, SectionKey, Sign, SignedEntry, Summary}};

#[path = "occupancy_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod occupancy_step;

pub const MAX_PAGE_PLACES: usize = 256;

fn identity() -> [u8; 32] { Sha256::digest(b"rtdb.index/place-occupancy/v2\0").into() }

/// Occupancy is intrinsic to the table and survives changes to its declared projections.
/// The reader supplies the selected table generation's lower version bound.
pub fn key(table: TableRef) -> SectionKey { SectionKey { table, identity: identity(), generation: 0 } }

pub fn is_occupancy(key: &SectionKey) -> bool { occupancy_step::is_family(key.generation, key.identity == identity()) }

/// The assertion uses no application payload. Unit fingerprints allow an inherited unit closure to mask a posting
/// before the fork's own ledger names the exact version.
pub fn posting(
    place: &[u8], version: VersionId, at: u64, valid_from: i64, units: impl IntoIterator<Item = KeyId>,
) -> SignedEntry {
    let payload = valid_from.to_be_bytes().into_iter().chain(units.into_iter().flat_map(|unit| unit.0)).collect();
    SignedEntry {
        key: ordered_component(place), version, at, time: version.system_from, sign: Sign::Plus, payload,
        summary: Summary::default(),
    }
}

fn parts(entry: &SignedEntry) -> Result<(i64, &[[u8; 32]])> {
    let invalid = || Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Invalid retained occupancy posting");
    if !occupancy_step::is_put(entry.sign == Sign::Plus, entry.payload.len()) { return Err(invalid()); }
    let (from, payload) = entry.payload.split_first_chunk::<8>().ok_or_else(invalid)?;
    let (units, _) = payload.as_chunks::<32>();
    Ok((i64::from_be_bytes(*from), units))
}

/// A fork inherits even expired puts, but never a put starting after its inclusive valid-time cut.
pub fn valid_from(entry: &SignedEntry) -> Result<i64> { Ok(parts(entry)?.0) }

pub fn closed(entry: &SignedEntry, mut closes: impl FnMut(&[u8; 32]) -> bool) -> Result<bool> {
    let (_, units) = parts(entry)?;
    Ok(units.iter().any(&mut closes))
}

/// A resumable range of complete place keys.
pub fn after(place: Option<&[u8]>) -> KeyRange {
    (place.map_or_else(Vec::new, |place| successor(&ordered_component(place))), Vec::new())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Extent {
    pub place: Vec<u8>,
    pub first: u64,
    pub last: u64,
}

/// A bounded merge of sorted runs. Only the smallest distinct keys and their version extents stay resident.
pub struct Frontier {
    capacity: NonZeroUsize,
    entries: BTreeMap<Vec<u8>, (u64, u64)>,
}

impl Frontier {
    pub fn new(capacity: NonZeroUsize) -> Self {
        Self { capacity, entries: BTreeMap::new() }
    }

    pub fn for_page(limit: NonZeroUsize) -> Self { Self::new(limit.saturating_add(1)) }

    /// An admitted page covered at most this many occupied places at its cut.
    /// If additional places exist at the predecessor, one of these extents must start above that cut.
    pub fn for_guard() -> Self {
        Self::for_page(NonZeroUsize::MIN.saturating_add(MAX_PAGE_PLACES - 1))
    }

    pub fn offer_run<'a>(
        &mut self, entries: impl Iterator<Item = Result<&'a SignedEntry>>, generation: u64,
    ) -> Result<()> {
        for entry in entries {
            let entry = entry?;
            if occupancy_step::is_retained(entry.at, generation) && self.offer(entry).is_break() { break; }
        }
        Ok(())
    }

    pub fn has_new(self, since: u64) -> Result<bool> {
        for extent in self.extents() {
            if extent?.first > since { return Ok(true); }
        }
        Ok(false)
    }

    /// Offers a posting that has already passed time, erasure and custody admission.
    /// A break skips the remainder of this sorted run. Every other run must still be admitted.
    pub fn offer(&mut self, entry: &SignedEntry) -> ControlFlow<()> {
        let full = occupancy_step::is_full(self.entries.len(), self.capacity.get());
        let beyond = self.entries.last_key_value().map(|(last, _)| entry.key > *last);
        if occupancy_step::past_frontier(full, beyond) {
            return ControlFlow::Break(());
        }
        if let Some(extent) = self.entries.get_mut(&entry.key) {
            *extent = occupancy_step::widened(*extent, entry.at);
        } else {
            if full {
                self.entries.pop_last();
            }
            self.entries.insert(entry.key.clone(), (entry.at, entry.at));
        }
        ControlFlow::Continue(())
    }

    pub fn extents(self) -> impl Iterator<Item = Result<Extent>> {
        self.entries.into_iter().map(|(key, (first, last))| extent(&key, first, last))
    }
}

fn extent(key: &[u8], first: u64, last: u64) -> Result<Extent> {
    match split_ordered_component(key) {
        Some((place, rest)) if occupancy_step::ends_key(rest.len()) => Ok(Extent { place, first, last }),
        _ => Err(Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Invalid retained occupancy key")),
    }
}

/// Groups the surviving postings at the read's version into one extent per place.
pub fn extents<'a>(read: &'a IndexRead<'_>, range: &KeyRange, generation: u64) -> impl Iterator<Item = Result<Extent>> + 'a {
    let mut entries = read.entries(range, ScanDirection::Forward).filter(move |entry| occupancy_step::is_retained(entry.at, generation)).peekable();
    std::iter::from_fn(move || {
        let entry = entries.next()?;
        let mut held = (entry.at, entry.at);
        while let Some(next) = entries.next_if(|next| next.key == entry.key) {
            held = occupancy_step::widened(held, next.at);
        }
        Some(extent(&entry.key, held.0, held.1))
    })
}

/// A publication premise observes a place's first surviving put, rather than its latest put.
pub fn count_new(read: &IndexRead<'_>, range: &KeyRange, generation: u64, since: u64) -> Result<u64> {
    extents(read, range, generation).try_fold(0u64, |count, extent| {
        Ok(count + u64::from(extent?.first > since))
    })
}

/// Whether one admitted run has a surviving put of this table generation in the selected key range.
pub fn has_retained<'a>(entries: impl Iterator<Item = Result<&'a SignedEntry>>, generation: u64) -> Result<bool> {
    for entry in entries {
        if occupancy_step::is_retained(entry?.at, generation) { return Ok(true); }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::section::{EraseMask, Section};

    #[test]
    fn frontier_keeps_only_the_earliest_keys_and_merges_their_versions_across_runs() {
        let version = VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 3 };
        let mut frontier = Frontier::new(NonZeroUsize::new(3).unwrap());
        for run in [[(b"b", 9), (b"d", 6), (b"e", 4), (b"z", 1)], [(b"a", 5), (b"b", 2), (b"c", 7), (b"z", 3)]] {
            for (key, at) in run {
                if frontier.offer(&posting(key, version, at, i64::MIN, [])).is_break() { break; }
            }
            assert_eq!(frontier.entries.len(), 3);
        }
        assert_eq!(frontier.extents().collect::<Result<Vec<_>>>().unwrap(), [
            Extent { place: b"a".to_vec(), first: 5, last: 5 },
            Extent { place: b"b".to_vec(), first: 2, last: 9 },
            Extent { place: b"c".to_vec(), first: 7, last: 7 },
        ]);
    }

    #[test]
    fn guard_frontier_detects_the_first_new_place_after_a_full_page() {
        let version = VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 3 };
        let mut frontier = Frontier::for_guard();
        let entries = (0..=MAX_PAGE_PLACES).map(|key| {
            let at = if key == MAX_PAGE_PLACES { 2 } else { 1 };
            posting(&(key as u16).to_be_bytes(), version, at, i64::MIN, [])
        }).collect::<Vec<_>>();
        frontier.offer_run(entries.iter().map(Ok), 0).unwrap();
        assert!(frontier.has_new(1).unwrap());
    }

    #[test]
    fn retained_occupancy_separates_valid_start_from_opaque_attachments() {
        let unit = KeyId::of(b"closed unit");
        let version = VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 3 };
        let posting = posting(b"tenant\0branch", version, 6, -7, [unit]);
        assert_eq!(posting.key, ordered_component(b"tenant\0branch"));
        assert_eq!(posting.version, version);
        assert_eq!(posting.at, 6);
        assert_eq!(valid_from(&posting).unwrap(), -7);
        let mut malformed = posting.clone();
        malformed.payload.truncate(32);
        assert!(closed(&malformed, |_| false).is_err());
        assert!(valid_from(&malformed).is_err());
        assert_eq!(posting.summary, Summary::default());
        assert!(closed(&posting, |held| held == &unit.0).unwrap());
        assert!(!closed(&posting, |_| false).unwrap());
    }

    #[test]
    fn retained_occupancy_seeks_distinct_places_and_keeps_old_versions() {
        let version = |ordinal| VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal };
        let sections = [Section::new(vec![
            posting(b"a", version(0), 1, i64::MIN, []), posting(b"a", version(1), 2, i64::MIN, []),
            posting(b"a\0", version(2), 3, i64::MIN, []), posting(b"a\0", version(3), 5, i64::MIN, []),
            posting(b"b", version(4), 6, i64::MIN, []),
        ])];
        let mask = EraseMask::new([version(1)]);
        let read = IndexRead::new(&sections, 5, &mask);
        assert_eq!(extents(&read, &after(None), 0).collect::<Result<Vec<_>>>().unwrap(), [
            Extent { place: b"a".to_vec(), first: 1, last: 1 },
            Extent { place: b"a\0".to_vec(), first: 3, last: 5 },
        ]);
        assert_eq!(extents(&read, &after(Some(b"a")), 0).next().unwrap().unwrap().place, b"a\0");
        assert_eq!(extents(&read, &after(None), 3).count(), 1);
    }

    #[test]
    fn retained_occupancy_premise_distinguishes_new_places_from_new_puts() {
        let version = |ordinal| VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal };
        let sections = [Section::new(vec![
            posting(b"held", version(0), 1, i64::MIN, []), posting(b"held", version(1), 3, i64::MIN, []),
            posting(b"new", version(2), 4, i64::MIN, []), posting(b"new", version(3), 5, i64::MIN, []),
        ])];
        let mask = EraseMask::default();
        let range = after(None);
        assert_eq!(count_new(&IndexRead::new(&sections, 3, &mask), &range, 0, 2).unwrap(), 0);
        assert_eq!(count_new(&IndexRead::new(&sections, 5, &mask), &range, 0, 2).unwrap(), 1);
    }
}
