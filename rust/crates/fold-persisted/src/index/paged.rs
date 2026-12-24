//! Reads key ranges of a large run from the pages that hold them.
//!
//! A unit is sealed page by page, so a part of a run is as authentic as the whole of it, and one name never holds two contents.
//! The [`SectionOutline`] of a run is kept in the decoded cache, under its budget and until an erase of the unit. Every search
//! adds the keys that it met, so the next search of the run reads fewer pages.

use std::{
    borrow::Cow,
    ops::Range,
    sync::{Arc, atomic::{AtomicU64, Ordering}},
};

use futures::{StreamExt, TryStreamExt, stream};
use rtdb_blob::{error::Error as StorageError, key::ObjectKey};
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_index::section::{Section, SignedEntry, front::{Front, RangeFront, Reading}, part::{RestartKey, SectionEnds, SectionOutline, SectionPart, restart_key}};
use rtdb_unit_store::cache::{BufferPool, CacheLease, DecodedLease};
use rtdb_value::{error::{Anomaly, Result as Answer}, index_key::{KeyRange, KeyRanges}};

/// A run of at most this many stored bytes is read whole.
const SMALL_RUN: u64 = 4 << 20;

/// What a read of a few bytes costs, since a page of a unit opens as one.
const PAGE: u64 = 64 << 10;

/// The pages that the search for one range costs in a run of which nothing is known.
const SEARCH_PAGES: u64 = 16;

/// Reads of one run that are under way at once.
const SIDE_BY_SIDE: usize = 16;

/// The first read of a restart takes this much, which holds nearly every key.
const KEY_BYTES: u64 = 1 << 10;

/// A decoded run holds at most about this many times its stored bytes.
const DECODED_GROWTH: u64 = 8;

/// The first piece of the front of a range. Each further one is twice as large as the one before, up to the last size.
const FIRST_PIECE: u64 = 4 * PAGE;
const LAST_PIECE: u64 = 16 * PAGE;

/// The page of a run's outline in the decoded cache, beside page 0 of its decoded entries.
const OUTLINE: usize = 1;

/// Why a read by pages ended without an answer.
#[derive(Debug)]
pub(super) enum Stop {
    /// The run is missing or damaged, so its entries are derived again.
    Repair,
    Failed(Anomaly),
}

impl From<StorageError> for Stop {
    fn from(error: StorageError) -> Self { if super::repairable(&error) { Self::Repair } else { Self::Failed(error.into()) } }
}

impl From<Anomaly> for Stop {
    fn from(error: Anomaly) -> Self {
        if error.code.name == rtdb_index::errors::CORRUPT_SECTION.name { Self::Repair } else { Self::Failed(error) }
    }
}

type Result<T> = std::result::Result<T, Stop>;

/// The outline of a run in the decoded cache.
struct ResidentOutline {
    outline: SectionOutline,
    lease: DecodedLease,
    digest: [u8; 32],
    /// The stored bytes that reads by pages took since the run was last read whole.
    taken: AtomicU64,
}

/// One stored run.
#[derive(Clone, Copy)]
pub(super) struct StoredRun<'a> {
    pub(super) storage: &'a BufferPool,
    pub(super) key: &'a ObjectKey,
    pub(super) digest: [u8; 32],
    pub(super) length: u64,
    pub(super) memory: &'a Arc<MemoryBudget>,
}

impl StoredRun<'_> {
    /// The entries of the run in `ranges`, or `None` where reading the whole run costs less.
    pub(super) async fn read(self, ranges: &KeyRanges) -> Result<Option<Section>> {
        if self.length <= SMALL_RUN || (ranges.iter().len() as u64).saturating_mul(SEARCH_PAGES * PAGE) >= self.length { return Ok(None); }
        let held = self.held();
        if held.as_ref().is_some_and(|held| self.pays_whole(held)) { return Ok(None); }

        let taken = AtomicU64::new(0);
        let source = Source { run: self, taken: &taken };
        let (mut outline, mut lease) = match &held {
            Some(held) => (Cow::Borrowed(&held.outline), None),
            None => {
                let (outline, lease) = source.outline().await?;
                (Cow::Owned(outline), lease)
            }
        };
        let wanted: Vec<&KeyRange> = ranges.iter().filter(|range| outline.may_hold(range)).collect();
        let mut section = Some(Section::default());
        if let (Some(first), Some(last)) = (wanted.first(), wanted.last()) {
            let (first, stored) = source.search(&mut outline, &wanted, (*first, *last)).await?;
            lease = lease.or_else(|| stored.decoded_lease().cloned());
            let directory = outline.directory(&first, stored.as_slice())?;
            let parts: Vec<_> = wanted.iter().map(|range| outline.part(range)).collect();
            let bytes = parts.iter().map(|part| part.bytes().end - part.bytes().start).fold(0, u64::saturating_add);
            section = if bytes.saturating_mul(2) >= self.length {
                None
            } else {
                let mut admission = Admission::read(self.memory)?;
                let mut entries = Vec::new();
                let fetches: Vec<_> = parts.iter().map(|part| source.fetch(part.bytes())).collect();
                let mut fetched = stream::iter(fetches).buffered(SIDE_BY_SIDE);
                for (range, part) in wanted.iter().zip(&parts) {
                    let stored = fetched.try_next().await?.ok_or(Stop::Repair)?;
                    admission.charge(stored.as_slice().len() as u64)?;
                    outline.decode_part(&directory, part, stored.as_slice(), range, &mut entries, |extra| admission.charge(extra))?;
                }
                self.storage.budget().record_section_decode();
                Some(Section::new(entries))
            };
        }
        self.keep(held.as_deref(), outline, lease, taken.load(Ordering::Relaxed));
        Ok(section)
    }

    /// The front of each of `ranges` at `cut`, read piece by piece, so what ended before the cut costs pages and no memory.
    /// `None` where the run is read whole, which this read's memory then has room for. `counts` leaves out the entries that the
    /// file does not show.
    pub(super) async fn fronts(
        self, ranges: &[KeyRange], cut: u64, reading: Reading, counts: impl Fn(&SignedEntry) -> bool,
    ) -> Result<Option<Vec<RangeFront<Section>>>> {
        let searches = (ranges.len() as u64).saturating_mul(SEARCH_PAGES * PAGE);
        if self.length <= SMALL_RUN || searches >= self.length && self.has_room() { return Ok(None); }
        let held = self.held();
        if held.as_ref().is_some_and(|held| self.pays_whole(held)) { return Ok(None); }

        let taken = AtomicU64::new(0);
        let source = Source { run: self, taken: &taken };
        let (mut outline, mut lease) = match &held {
            Some(held) => (Cow::Borrowed(&held.outline), None),
            None => {
                let (outline, lease) = source.outline().await?;
                (Cow::Owned(outline), lease)
            }
        };
        let mut wanted: Vec<&KeyRange> = ranges.iter().filter(|range| outline.may_hold(range)).collect();
        wanted.sort_unstable();
        let ends = wanted.first().copied().zip(wanted.iter().copied().max_by_key(|range| (range.1.is_empty(), &range.1)));
        let mut fronts = Vec::with_capacity(ranges.len());
        let mut charged = Vec::with_capacity(ranges.len());
        if let Some(ends) = ends {
            let (first, stored) = source.search(&mut outline, &wanted, ends).await?;
            lease = lease.or_else(|| stored.decoded_lease().cloned());
            let directory = outline.directory(&first, stored.as_slice())?;
            for range in ranges {
                let mut front = Front::new(cut, reading);
                let mut kept = Admission::read(self.memory)?;
                let mut left = outline.may_hold(range).then(|| outline.part(range));
                let mut size = FIRST_PIECE;
                while let Some(part) = left {
                    let (piece, rest) = directory.split(&part, size, reading.direction)?;
                    let stored = source.fetch(piece.bytes()).await?;
                    let mut admission = Admission::read(self.memory)?;
                    admission.charge(stored.as_slice().len() as u64)?;
                    let mut entries = Vec::new();
                    outline.decode_part(&directory, &piece, stored.as_slice(), range, &mut entries, |extra| admission.charge(extra))?;
                    let more = front.take(entries.into_iter().filter(&counts));
                    kept = Admission::read(self.memory)?;
                    kept.charge(front.read_bytes())?;
                    left = rest.filter(|_| more);
                    size = size.saturating_mul(2).min(LAST_PIECE);
                }
                fronts.push(front.into_section());
                charged.push(kept);
            }
            self.storage.budget().record_section_decode();
        } else {
            fronts.extend(ranges.iter().map(|_| RangeFront { held: Section::default(), stop: None }));
        }
        self.keep(held.as_deref(), outline, lease, taken.load(Ordering::Relaxed));
        Ok(Some(fronts))
    }

    fn fingerprint(&self) -> u64 {
        let [a, b, c, d, e, f, g, h, ..] = self.digest;
        u64::from_le_bytes([a, b, c, d, e, f, g, h])
    }

    fn held(&self) -> Option<Arc<ResidentOutline>> {
        self.storage.get_decoded(self.key, OUTLINE, self.fingerprint(), |held: &ResidentOutline| {
            held.digest == self.digest && held.lease.admits(self.storage, self.key)
        })
    }

    /// Whether the reads by pages took as much as the whole run and the cache has room for it. So a run that is read again and
    /// again ends up in memory, and the reads before that cost about as much as the whole run.
    fn pays_whole(&self, held: &ResidentOutline) -> bool {
        let decoded = self.length.saturating_mul(DECODED_GROWTH);
        if held.taken.load(Ordering::Relaxed) < self.length || decoded > self.storage.budget().decoded_cache().max_bytes() as u64 / 4 { return false; }
        let room = self.has_room();
        if room { held.taken.store(0, Ordering::Relaxed); }
        room
    }

    /// Whether this read's memory has room for the whole run decoded.
    fn has_room(&self) -> bool {
        usize::try_from(self.length.saturating_mul(DECODED_GROWTH)).ok().and_then(|bytes| self.memory.try_reserve(bytes)).is_some()
    }

    /// Keeps what this read learned. An outline that an erase has overtaken is dropped.
    fn keep(&self, held: Option<&ResidentOutline>, outline: Cow<'_, SectionOutline>, lease: Option<DecodedLease>, taken: u64) {
        let before = held.map_or(0, |held| held.taken.fetch_add(taken, Ordering::Relaxed));
        let (Cow::Owned(outline), Some(lease)) = (outline, lease) else { return };
        let size = outline.held_bytes() + size_of::<ResidentOutline>();
        lease.publish(self.storage, self.key, || {
            if held.is_some_and(|held| !held.lease.admits(self.storage, self.key)) { return; }
            let resident = ResidentOutline { outline, lease: lease.clone(), digest: self.digest, taken: AtomicU64::new(before.saturating_add(taken)) };
            self.storage.insert_decoded(self.key.clone(), OUTLINE, self.fingerprint(), Arc::new(resident), size);
        });
    }
}

/// The parts of one run, counted by what they cost.
#[derive(Clone, Copy)]
struct Source<'a> {
    run: StoredRun<'a>,
    taken: &'a AtomicU64,
}

impl Source<'_> {
    async fn fetch(self, range: Range<u64>) -> Result<CacheLease> {
        let StoredRun { storage, key, length, memory, .. } = self.run;
        self.taken.fetch_add(range.end.saturating_sub(range.start).div_ceil(PAGE).saturating_mul(PAGE), Ordering::Relaxed);
        Ok(storage.scan_known_range(key, length, range, memory).await?)
    }

    /// Learns the restarts around the ends of `wanted`. `ends` are the range that starts first and the one that ends last.
    /// Returns the first part and the stored directory from there on.
    async fn search(
        self, outline: &mut Cow<'_, SectionOutline>, wanted: &[&KeyRange], ends: (&KeyRange, &KeyRange),
    ) -> Result<(SectionPart, CacheLease)> {
        let (first, last) = (outline.part(ends.0), outline.part(ends.1));
        let stored = self.fetch(outline.directory_of(&first, &last)).await?;
        let directory = outline.directory(&first, stored.as_slice())?;
        loop {
            let probes = outline.probes(wanted.iter().copied()).into_iter()
                .map(|slot| Ok((slot, directory.offset(slot)?))).collect::<Answer<Vec<_>>>()?;
            if probes.is_empty() { break; }
            let keys: Vec<_> = probes.into_iter().map(|(slot, offset)| self.restart(slot, offset)).collect();
            let keys: Vec<_> = stream::iter(keys).buffered(SIDE_BY_SIDE).try_collect().await?;
            for (slot, offset, key) in keys { outline.to_mut().learn(slot, offset, key)?; }
        }
        Ok((first, stored))
    }

    /// Reads both ends of the run, then its first key and its last entries.
    async fn outline(self) -> Result<(SectionOutline, Option<DecodedLease>)> {
        let length = self.run.length;
        let (head, tail) = futures::try_join!(self.fetch(0..length.min(PAGE)), self.fetch(length.saturating_sub(PAGE)..length))?;
        let ends = SectionEnds::read(length, head.as_slice(), tail.as_slice())?;
        let ((_, _, first), last) = futures::try_join!(self.restart(0, ends.entries().start), self.fetch(ends.last()))?;
        Ok((ends.outline(first, last.as_slice())?, head.decoded_lease().cloned()))
    }

    /// The slot, the offset and the key of a restart.
    async fn restart(self, slot: u64, offset: u64) -> Result<(u64, u64, Vec<u8>)> {
        let end = self.run.length;
        let stored = self.fetch(offset..end.min(offset.saturating_add(KEY_BYTES))).await?;
        let past = match restart_key(stored.as_slice())? {
            RestartKey::Whole(key) => return Ok((slot, offset, key.to_vec())),
            RestartKey::EndsAt(past) => offset.saturating_add(past),
        };
        if past > end { return Err(Stop::Repair); }
        let stored = self.fetch(offset..past).await?;
        match restart_key(stored.as_slice())? {
            RestartKey::Whole(key) => Ok((slot, offset, key.to_vec())),
            RestartKey::EndsAt(_) => Err(Stop::Repair),
        }
    }
}
