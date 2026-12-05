//! Where every kept extent of every object is, held under the cache's lock.
//! An extent is a byte range kept as one record. Extents of an object never overlap.

use std::{collections::{BTreeMap, BTreeSet, HashMap, VecDeque}, ops::Range, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use tokio::sync::watch;

use super::{Geometry, unversioned_key, fetch::{Fetch, Subscription}, policy::{Candidate, Fate, MAXIMUM_HITS, Policy}, region::{HEADER, Log, Placed, Region, Reopened}};
use rtdb_store::key::ObjectKey;
use crate::{ReadPriority, RetainedBytes};

const OBJECT_COST: usize = 160;
const EXTENT_COST: usize = 160;
/// Objects whose size is known but which have no extents yet, kept for the read that usually follows.
const SIZED_ONLY: usize = 4096;

/// An extent fetched and waiting for the writer.
pub(super) struct Buffered { pub bytes: RetainedBytes, pub seq: u64, pub log: Log }

/// An extent written to a region.
#[derive(Clone)]
pub(super) struct Stored { pub region: Arc<Region>, pub payload_offset: u64, pub checksums: Arc<[u32]> }

enum State { Fetching(watch::Receiver<()>), Pending(Arc<Fetch>), Buffered(Arc<Buffered>), Stored(Stored) }
struct Extent { end: u64, state: State, hits: u8 }
struct Object { size: u64, extents: BTreeMap<u64, Extent> }

struct RegionEntry { region: Arc<Region>, bytes: u64, sealed: bool, oldest_seq: u64, members: Vec<(ObjectKey, u64)> }

/// A step of a planned read: an extent beginning at byte `first`, a subscription, or a missing range.
pub(super) enum Piece {
    Memory { first: u64, bytes: RetainedBytes },
    Disk { first: u64, end: u64, stored: Stored },
    Wait(watch::Receiver<()>),
    Pending(Subscription),
    Fetch(Range<u64>),
}

pub(super) enum ReadSource {
    Memory { first: u64, bytes: RetainedBytes },
    Disk { first: u64, end: u64, stored: Stored },
    Pending(Subscription),
    Legacy(watch::Receiver<()>),
    Missing,
}

/// A buffered extent for the writer to append.
pub(super) struct Queued { pub key: ObjectKey, pub first: u64, pub object_size: u64, pub buffered: Arc<Buffered> }

/// An extent of an evicted region that earned another pass, to be read back and buffered again.
pub(super) struct Hot { pub key: ObjectKey, pub first: u64, pub end: u64, pub stored: Stored, hits: u8 }

pub(super) struct Index {
    geometry: Geometry,
    objects: BTreeMap<ObjectKey, Object>,
    regions: BTreeMap<u64, RegionEntry>,
    policy: Policy,
    next_seq: u64,
    next_region: u64,
    buffered_seqs: BTreeSet<u64>,
    buffered_bytes: u64,
    buffer_limit: u64,
    disk_bytes: u64,
    sized_only: VecDeque<ObjectKey>,
    charge: MemoryReservation,
    metadata_limit: usize,
    /// Whether a region has existed since opening, so that any key may have records on disk.
    written: bool,
}

impl Index {
    pub fn new(geometry: Geometry, charge: MemoryReservation, metadata_limit: usize, buffer_limit: u64) -> Self {
        Self {
            geometry, objects: BTreeMap::new(), regions: BTreeMap::new(), policy: Policy::new(metadata_limit / 32), next_seq: 0, next_region: 0,
            buffered_seqs: BTreeSet::new(), buffered_bytes: 0, buffer_limit, disk_bytes: 0, sized_only: VecDeque::new(), charge, metadata_limit, written: false,
        }
    }

    fn fund(&mut self, bytes: usize) -> bool {
        let total = self.charge.bytes().saturating_add(bytes);
        total <= self.metadata_limit && self.charge.grow_to(total).is_ok()
    }
    fn refund(&mut self, bytes: usize) { let _ = self.charge.shrink_to(self.charge.bytes().saturating_sub(bytes)); }
    fn object_cost(key: &ObjectKey) -> usize { OBJECT_COST + 2 * key.as_str().len() }
    fn extent_cost(&self, length: u64) -> usize {
        EXTENT_COST + 4 * length.div_ceil(self.geometry.block_bytes) as usize
    }

    pub(crate) fn disk_bytes(&self) -> u64 { self.disk_bytes }

    /// Indexes the records of reopened regions, the newest copy of each extent first, skipping records an invalidation followed and extents that overlap a newer one.
    /// Returns the oldest record sequence on disk.
    pub fn recover(&mut self, regions: Vec<Reopened>, tombstones: &HashMap<ObjectKey, u64>) -> u64 {
        let mut records = Vec::new();
        let mut oldest = u64::MAX;
        for Reopened { region, records: placed, length } in regions {
            let region = Arc::new(region);
            let region_oldest = placed.iter().map(|placed| placed.record.seq).min().unwrap_or(u64::MAX);
            oldest = oldest.min(region_oldest);
            self.next_region = self.next_region.max(region.id + 1);
            self.next_seq = self.next_seq.max(placed.iter().map(|placed| placed.record.seq + 1).max().unwrap_or(0));
            self.disk_bytes += length;
            self.written = true;
            self.regions.insert(region.id, RegionEntry { region: Arc::clone(&region), bytes: length, sealed: true, oldest_seq: region_oldest, members: Vec::new() });
            records.extend(placed.into_iter().map(|placed| (Arc::clone(&region), placed)));
        }
        self.next_seq = self.next_seq.max(tombstones.values().map(|seq| seq + 1).max().unwrap_or(0));
        records.sort_by_key(|(_, placed)| std::cmp::Reverse(placed.record.seq));
        for (region, Placed { record, payload_offset }) in records {
            let unversioned = unversioned_key(&record.key);
            if tombstones.get(unversioned.as_ref().unwrap_or(&record.key)).is_some_and(|tombstone| *tombstone > record.seq) { continue; }
            let (first, end) = (record.first, record.first + u64::from(record.payload_len));
            if !self.objects.contains_key(&record.key) {
                if !self.fund(Self::object_cost(&record.key)) { continue; }
                self.objects.insert(record.key.clone(), Object { size: record.object_size, extents: BTreeMap::new() });
            }
            let object = &self.objects[&record.key];
            let overlaps = object.size != record.object_size || object.extents.range(..end).next_back().is_some_and(|(_, extent)| extent.end > first);
            if overlaps || !self.fund(self.extent_cost(end - first)) { continue; }
            let stored = Stored { region: Arc::clone(&region), payload_offset, checksums: record.checksums.into() };
            self.objects.get_mut(&record.key).expect("indexed above").extents.insert(first, Extent { end, state: State::Stored(stored), hits: 0 });
            self.regions.get_mut(&region.id).expect("a reopened region").members.push((record.key, first));
        }
        let empty: Vec<ObjectKey> = self.objects.iter().filter(|(_, object)| object.extents.is_empty()).map(|(key, _)| key.clone()).collect();
        for key in empty { self.remove_object(&key); }
        oldest
    }

    pub(crate) fn known_size(&self, key: &ObjectKey) -> Option<u64> { self.objects.get(key).map(|object| object.size) }

    pub(crate) fn scan_part(&mut self, key: &ObjectKey, range: Range<u64>, priority: ReadPriority) -> (u64, ReadSource) {
        let Some(object) = self.objects.get_mut(key) else { return (range.end, ReadSource::Missing) };
        if let Some((&first, extent)) = object.extents.range_mut(..=range.start).next_back()
            && extent.end > range.start
        {
            let end = range.end.min(extent.end);
            let source = match &extent.state {
                State::Pending(fetch) => {
                    if let Some(subscription) = fetch.subscribe(priority) {
                        return (end, ReadSource::Pending(subscription));
                    }
                    self.remove_extent(key, first);
                    return (end, ReadSource::Missing);
                }
                State::Fetching(watch) => ReadSource::Legacy(watch.clone()),
                State::Buffered(buffered) => ReadSource::Memory { first, bytes: buffered.bytes.share() },
                State::Stored(stored) => ReadSource::Disk { first, end: extent.end, stored: stored.clone() },
            };
            extent.hits = (extent.hits + 1).min(MAXIMUM_HITS);
            return (end, source);
        }
        let end = object.extents.range(range.start..).next().map_or(range.end, |(&first, _)| range.end.min(first));
        (end, ReadSource::Missing)
    }

    /// The extent holding byte `at` of `key` in memory or on disk, without counting a hit.
    pub fn held(&self, key: &ObjectKey, at: u64) -> Option<ReadSource> {
        let object = self.objects.get(key)?;
        let (&first, extent) = object.extents.range(..=at).next_back().filter(|(_, extent)| extent.end > at)?;
        match &extent.state {
            State::Buffered(buffered) => Some(ReadSource::Memory { first, bytes: buffered.bytes.share() }),
            State::Stored(stored) => Some(ReadSource::Disk { first, end: extent.end, stored: stored.clone() }),
            State::Fetching(_) | State::Pending(_) => None,
        }
    }

    pub(crate) fn claim_scan(&mut self, key: &ObjectKey, size: u64, range: Range<u64>, fetch: &Arc<Fetch>) -> Result<(), usize> {
        let new_object = !self.objects.contains_key(key);
        let mut cost = self.extent_cost(range.end - range.start);
        if new_object { cost += Self::object_cost(key); }
        // In-flight coverage shares the node budget even when the retained cache index is full.
        self.charge.grow_to(self.charge.bytes().saturating_add(cost)).map_err(|_| cost)?;
        if new_object { self.objects.insert(key.clone(), Object { size, extents: BTreeMap::new() }); }
        let replaced = self.objects.get_mut(key).expect("the claimed object is indexed").extents.insert(range.start,
            Extent { end: range.end, state: State::Pending(Arc::clone(fetch)), hits: 0 });
        debug_assert!(replaced.is_none());
        Ok(())
    }

    pub(crate) fn coverage_at(&self, key: &ObjectKey, range: Range<u64>) -> (u64, bool) {
        let Some(object) = self.objects.get(key) else { return (range.end, false) };
        if let Some((_, extent)) = object.extents.range(..=range.start).next_back()
            && extent.end > range.start
        {
            return (range.end.min(extent.end), true);
        }
        let end = object.extents.range(range.start..).next().map_or(range.end, |(&first, _)| range.end.min(first));
        (end, false)
    }

    pub(crate) fn fetching_in(&self, key: &ObjectKey, range: Range<u64>) -> bool {
        self.objects.get(key).is_some_and(|object| {
            object.extents.range(..range.end).rev().take_while(|(_, extent)| extent.end > range.start)
                .any(|(_, extent)| matches!(extent.state, State::Pending(_) | State::Fetching(_)))
        })
    }

    pub(crate) fn finish_scan(&mut self, key: &ObjectKey, first: u64, fetch: &Arc<Fetch>, bytes: Option<RetainedBytes>) -> Option<Queued> {
        let extent = self.objects.get(key)?.extents.get(&first)?;
        if !matches!(&extent.state, State::Pending(current) if Arc::ptr_eq(current, fetch)) { return None; }
        let bytes = bytes.filter(|_| self.charge.bytes() <= self.metadata_limit);
        self.complete_extent(key, first, extent.end, bytes)
    }

    /// Remembers the size of an object, so that its reads need not ask the provider for it.
    pub(crate) fn note_size(&mut self, key: &ObjectKey, size: u64) {
        if self.objects.contains_key(key) || !self.fund(Self::object_cost(key)) { return; }
        self.objects.insert(key.clone(), Object { size, extents: BTreeMap::new() });
        self.sized_only.push_back(key.clone());
        while self.sized_only.len() > SIZED_ONLY && let Some(oldest) = self.sized_only.pop_front() {
            if self.objects.get(&oldest).is_some_and(|object| object.extents.is_empty()) { self.remove_object(&oldest); }
        }
    }

    /// Plans a read of `wanted` bytes of an object of `size` bytes, covering the extents of `span`: every missing run in `span` is fetched with the read.
    /// A run is claimed for `mine` where the index can fund it, and is fetched either way; a kept extent the read overlaps counts as read again.
    pub fn plan(&mut self, key: &ObjectKey, size: u64, wanted: Range<u64>, span: Range<u64>, mine: &watch::Receiver<()>, claimed: &mut Vec<u64>) -> Vec<Piece> {
        if !self.objects.contains_key(key) { self.note_size(key, size); }
        let extent_bytes = self.geometry.extent_bytes;
        let mut pieces = Vec::new();
        let mut offset = span.start;
        while offset < span.end {
            let kept = self.objects.get(key).and_then(|object| object.extents.range(..=offset).next_back()).filter(|(_, extent)| extent.end > offset).map(|(first, _)| *first);
            if let Some(first) = kept {
                let extent = self.objects.get_mut(key).and_then(|object| object.extents.get_mut(&first)).expect("found above");
                let overlaps = first < wanted.end && extent.end > wanted.start;
                if overlaps {
                    pieces.push(match &extent.state {
                        State::Fetching(other) if other.same_channel(mine) => Piece::Fetch(first..extent.end),
                        State::Fetching(other) => Piece::Wait(other.clone()),
                        State::Pending(fetch) => match fetch.subscribe(ReadPriority::Interactive) {
                            Some(subscription) => Piece::Pending(subscription),
                            None => {
                                self.remove_extent(key, first);
                                continue;
                            }
                        },
                        State::Buffered(buffered) => { extent.hits = (extent.hits + 1).min(MAXIMUM_HITS); Piece::Memory { first, bytes: buffered.bytes.share() } }
                        State::Stored(stored) => { extent.hits = (extent.hits + 1).min(MAXIMUM_HITS); Piece::Disk { first, end: extent.end, stored: stored.clone() } }
                    });
                }
                offset = extent.end;
                continue;
            }
            let next_kept = self.objects.get(key).and_then(|object| object.extents.range(offset..).next()).map(|(first, _)| *first).unwrap_or(u64::MAX);
            let end = span.end.min(next_kept).min((offset / extent_bytes + 1) * extent_bytes);
            if self.objects.contains_key(key) && self.fund(self.extent_cost(end - offset)) {
                self.objects.get_mut(key).expect("checked above").extents.insert(offset, Extent { end, state: State::Fetching(mine.clone()), hits: 0 });
                claimed.push(offset);
            }
            pieces.push(Piece::Fetch(offset..end));
            offset = end;
        }
        pieces
    }

    fn fetching<'a>(&'a self, key: &ObjectKey, first: u64, mine: &watch::Receiver<()>) -> Option<&'a Extent> {
        self.objects.get(key)?.extents.get(&first).filter(|extent| matches!(&extent.state, State::Fetching(other) if other.same_channel(mine)))
    }

    /// Buffers a fetched extent that `mine` claimed, returning it for the writer; where the write buffer is full the extent is not kept.
    pub fn complete(&mut self, key: &ObjectKey, first: u64, bytes: RetainedBytes, mine: &watch::Receiver<()>) -> Option<Queued> {
        let end = self.fetching(key, first, mine)?.end;
        self.complete_extent(key, first, end, Some(bytes))
    }

    fn complete_extent(&mut self, key: &ObjectKey, first: u64, end: u64, bytes: Option<RetainedBytes>) -> Option<Queued> {
        let Some(bytes) = bytes.filter(|bytes| self.buffered_bytes + bytes.len() as u64 <= self.buffer_limit) else {
            self.remove_extent(key, first);
            return None;
        };
        let size = self.objects[key].size;
        let log = self.policy.admit(key, first, end >= size);
        Some(self.buffer(key, first, bytes, log))
    }

    fn buffer(&mut self, key: &ObjectKey, first: u64, bytes: RetainedBytes, log: Log) -> Queued {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.buffered_bytes += bytes.len() as u64;
        self.buffered_seqs.insert(seq);
        let buffered = Arc::new(Buffered { bytes, seq, log });
        let object = self.objects.get_mut(key).expect("a buffered extent's object");
        object.extents.get_mut(&first).expect("a buffered extent").state = State::Buffered(Arc::clone(&buffered));
        Queued { key: key.clone(), first, object_size: object.size, buffered }
    }

    /// Releases the claims of a read that stopped before completing them.
    pub fn abandon(&mut self, key: &ObjectKey, claimed: &[u64], mine: &watch::Receiver<()>) {
        for first in claimed {
            if self.fetching(key, *first, mine).is_some() { self.remove_extent(key, *first); }
        }
    }

    fn remove_extent(&mut self, key: &ObjectKey, first: u64) {
        let Some(object) = self.objects.get_mut(key) else { return };
        let Some(extent) = object.extents.remove(&first) else { return };
        let empty = object.extents.is_empty();
        if let State::Buffered(buffered) = &extent.state { self.unbuffer(buffered); }
        self.refund(self.extent_cost(extent.end - first));
        if empty { self.remove_object(key); }
    }

    fn unbuffer(&mut self, buffered: &Buffered) {
        self.buffered_bytes -= buffered.bytes.len() as u64;
        self.buffered_seqs.remove(&buffered.seq);
    }

    fn remove_object(&mut self, key: &ObjectKey) -> bool {
        let Some(object) = self.objects.remove(key) else { return false };
        let mut cost = Self::object_cost(key);
        for (first, extent) in &object.extents {
            if let State::Buffered(buffered) = &extent.state { self.unbuffer(buffered); }
            cost += self.extent_cost(extent.end - first);
        }
        self.refund(cost);
        true
    }

    /// Drops every extent of `key`, returning the sequence of the tombstone a restart needs where a record of it may be on disk.
    pub fn invalidate(&mut self, key: &ObjectKey, versioned: &ObjectKey) -> Option<u64> {
        let first = ObjectKey::new(format!("{versioned}/-")).expect("encoded version namespace");
        let versions: Vec<_> = self.objects.range(first..).map(|(key, _)| key)
            .take_while(|key| key.is_under(versioned)).cloned().collect();
        let indexed = self.remove_object(key) || !versions.is_empty();
        for version in versions { self.remove_object(&version); }
        (indexed || self.written).then(|| { let seq = self.next_seq; self.next_seq += 1; seq })
    }

    /// Whether `queued` is still the buffered copy of its extent; one invalidated or dropped since is not written.
    pub fn wanted(&self, queued: &Queued) -> bool {
        self.objects.get(&queued.key).and_then(|object| object.extents.get(&queued.first))
            .is_some_and(|extent| matches!(&extent.state, State::Buffered(buffered) if Arc::ptr_eq(buffered, &queued.buffered)))
    }

    /// Records a written extent, storing it if it is still the buffered copy that was written.
    pub fn placed(&mut self, queued: &Queued, region: &Arc<Region>, placed: &Placed, length: u64) {
        let wanted = self.wanted(queued);
        let Some(entry) = self.regions.get_mut(&region.id).filter(|entry| Arc::ptr_eq(&entry.region, region)) else { return };
        self.disk_bytes += length.saturating_sub(entry.bytes);
        entry.bytes = entry.bytes.max(length);
        entry.oldest_seq = entry.oldest_seq.min(queued.buffered.seq);
        if !wanted { return; }
        entry.members.push((queued.key.clone(), queued.first));
        self.unbuffer(&queued.buffered);
        let stored = Stored { region: Arc::clone(region), payload_offset: placed.payload_offset, checksums: placed.record.checksums.clone().into() };
        self.objects.get_mut(&queued.key).and_then(|object| object.extents.get_mut(&queued.first)).expect("current above").state = State::Stored(stored);
    }

    /// Drops a buffered extent the writer could not write.
    pub fn discard(&mut self, queued: &Queued) { if self.wanted(queued) { self.remove_extent(&queued.key, queued.first); } }

    /// Drops every buffered extent, for a cache that will write no more.
    pub(crate) fn discard_buffered(&mut self) {
        let buffered: Vec<(ObjectKey, u64)> = self.objects.iter()
            .flat_map(|(key, object)| object.extents.iter().filter(|(_, extent)| matches!(extent.state, State::Buffered(_))).map(|(first, _)| (key.clone(), *first)))
            .collect();
        for (key, first) in buffered { self.remove_extent(&key, first); }
    }

    pub(crate) fn open_region(&mut self, directory: &std::path::Path, log: Log) -> rtdb_store::error::Result<Arc<Region>> {
        let id = self.next_region;
        self.next_region += 1;
        let region = Arc::new(Region::create(directory, id, log, self.geometry.block_bytes)?);
        self.written = true;
        self.disk_bytes += HEADER;
        self.regions.insert(id, RegionEntry { region: Arc::clone(&region), bytes: HEADER, sealed: false, oldest_seq: u64::MAX, members: Vec::new() });
        Ok(region)
    }

    pub fn sealed(&mut self, region: &Arc<Region>, length: u64) {
        if let Some(entry) = self.regions.get_mut(&region.id).filter(|entry| Arc::ptr_eq(&entry.region, region)) {
            self.disk_bytes += length.saturating_sub(entry.bytes);
            entry.bytes = entry.bytes.max(length);
            entry.sealed = true;
        }
    }

    /// The sealed region to evict next.
    pub(crate) fn victim(&self) -> Option<u64> {
        let candidates: Vec<Candidate> = self.regions.values()
            .map(|entry| Candidate { id: entry.region.id, log: entry.region.log, bytes: entry.bytes, sealed: entry.sealed }).collect();
        Policy::victim(&candidates)
    }

    /// Removes a region, dropping the extents of it the policy lets go and returning those that earned another pass.
    pub fn evict(&mut self, id: u64) -> Option<(Arc<Region>, Vec<Hot>)> {
        let entry = self.regions.remove(&id)?;
        self.disk_bytes = self.disk_bytes.saturating_sub(entry.bytes);
        let log = entry.region.log;
        let mut hot = Vec::new();
        for (key, first) in entry.members {
            let Some(extent) = self.objects.get(&key).and_then(|object| object.extents.get(&first)) else { continue };
            let State::Stored(stored) = &extent.state else { continue };
            if !Arc::ptr_eq(&stored.region, &entry.region) { continue; }
            let (stored, end, hits) = (stored.clone(), extent.end, extent.hits);
            match self.policy.evicted(log, &key, first, hits) {
                Fate::Rewrite { hits } => hot.push(Hot { key, first, end, stored, hits }),
                Fate::Drop => self.remove_extent(&key, first),
            }
        }
        Some((entry.region, hot))
    }

    /// Buffers a hot extent read back from its evicted region into main, or drops it where it could not be read or buffered.
    pub fn reinsert(&mut self, hot: Hot, bytes: Option<RetainedBytes>) -> Option<Queued> {
        let current = self.objects.get(&hot.key).and_then(|object| object.extents.get(&hot.first))
            .is_some_and(|extent| matches!(&extent.state, State::Stored(stored) if Arc::ptr_eq(&stored.region, &hot.stored.region)));
        if !current { return None; }
        match bytes.filter(|bytes| self.buffered_bytes + bytes.len() as u64 <= self.buffer_limit) {
            Some(bytes) => {
                let queued = self.buffer(&hot.key, hot.first, bytes, Log::Main);
                self.objects.get_mut(&hot.key).and_then(|object| object.extents.get_mut(&hot.first)).expect("buffered above").hits = hot.hits;
                Some(queued)
            }
            None => { self.remove_extent(&hot.key, hot.first); None }
        }
    }

    /// Forgets a stored extent whose blocks no longer match their checksums.
    pub(crate) fn discard_stored(&mut self, key: &ObjectKey, first: u64, region: &Arc<Region>) {
        let stored = self.objects.get(key).and_then(|object| object.extents.get(&first))
            .is_some_and(|extent| matches!(&extent.state, State::Stored(stored) if Arc::ptr_eq(&stored.region, region)));
        if stored { self.remove_extent(key, first); }
    }

    /// The oldest record sequence any region or buffered extent holds, or the next sequence where none does.
    pub(crate) fn oldest_record(&self) -> u64 {
        let regions = self.regions.values().map(|entry| entry.oldest_seq);
        regions.chain(self.buffered_seqs.first().copied()).min().unwrap_or(u64::MAX).min(self.next_seq)
    }
}

impl Hot {
    pub fn range(&self) -> Range<u64> { self.first..self.end }
}
