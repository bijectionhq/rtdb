//! Where each cached block of each object is, and the S3-FIFO policy that decides which blocks the block log keeps.
//! The disk cache holds this index under its lock and does the I/O it plans.

use std::{collections::{BTreeMap, HashMap, HashSet, VecDeque}, hash::{Hash, Hasher}, sync::Arc};

use rtdb_columnar::MemoryReservation;
use tokio::sync::watch;

use crate::{RetainedBytes, ObjectKey, block_log::{Log, Recovered, RecoveredRegion, Region, REGION_HEADER}};

/// The share of the block log that probation may hold before its oldest region is evicted ahead of main's.
const PROBATION_SHARE: u64 = 10;
/// Reads a block needs after it was admitted before it survives eviction from main once more.
const MAXIMUM_HITS: u8 = 3;
/// Objects whose size is known but which have no blocks yet, kept for the scan that usually follows a size read.
const SIZED_ONLY: usize = 4096;
const OBJECT_METADATA: usize = 160;
const BLOCK_METADATA: usize = 112;
/// A ghost's fingerprint in its set and its queue; the ghost holds at most this many per byte of the metadata share.
const GHOST_METADATA: usize = 32;

/// A block that is being fetched, waiting in memory to be written, or written to a region.
pub(crate) enum BlockState { Fetching(watch::Receiver<()>), Buffered(Arc<Buffered>), Stored(Stored) }
struct Slot { state: BlockState, hits: u8 }

pub(crate) struct Buffered { pub bytes: RetainedBytes, pub seq: u64, pub log: Log }
#[derive(Clone)]
pub(crate) struct Stored { pub region: Arc<Region>, pub offset: u64, pub length: u32, pub checksum: u32 }

struct Object { size: u64, blocks: HashMap<u64, Slot> }

struct RegionState { region: Arc<Region>, length: u64, created: u64, oldest_seq: u64, members: Vec<(ObjectKey, u64)> }

/// One step of a planned read.
pub(crate) enum Part { Memory(RetainedBytes), Disk(Stored), Wait(watch::Receiver<()>), Fetch }

/// A buffered block the writer takes to append.
pub(crate) struct Queued { pub key: ObjectKey, pub block: u64, pub object_size: u64, pub buffered: Arc<Buffered> }

/// A main-worthy block of an evicted region, to be read back and buffered again.
pub(crate) struct Hot { pub key: ObjectKey, pub block: u64, pub stored: Stored }

/// Blocks evicted from probation without a second read, so a later fetch of one enters main directly.
struct Ghost { members: HashSet<u64>, order: VecDeque<u64>, capacity: usize }
impl Ghost {
    fn insert(&mut self, fingerprint: u64) {
        if !self.members.insert(fingerprint) { return; }
        self.order.push_back(fingerprint);
        while self.order.len() > self.capacity { if let Some(oldest) = self.order.pop_front() { self.members.remove(&oldest); } }
    }
}

fn fingerprint(key: &ObjectKey, block: u64) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.as_str().hash(&mut hasher);
    block.hash(&mut hasher);
    hasher.finish()
}

fn block_cost(key: &ObjectKey) -> usize { BLOCK_METADATA + key.as_str().len() }
fn object_cost(key: &ObjectKey) -> usize { OBJECT_METADATA + 2 * key.as_str().len() }

pub(crate) struct BlockIndex {
    pub block_bytes: u64,
    pub region_bytes: u64,
    objects: HashMap<ObjectKey, Object>,
    regions: BTreeMap<u64, RegionState>,
    open: HashMap<Log, u64>,
    next_region: u64,
    next_seq: u64,
    queue: VecDeque<Queued>,
    buffered_bytes: u64,
    buffer_limit: u64,
    pub flushing: bool,
    ghost: Ghost,
    disk_bytes: u64,
    sized_only: VecDeque<ObjectKey>,
    charge: MemoryReservation,
    metadata_limit: usize,
    /// Whether a region has existed since opening, so that a record of any key may be on disk.
    written: bool,
}

impl BlockIndex {
    pub fn new(block_bytes: u64, region_bytes: u64, maximum_bytes: u64, charge: MemoryReservation, metadata_limit: usize, buffer_limit: u64) -> Self {
        let capacity = usize::try_from(maximum_bytes / block_bytes).unwrap_or(usize::MAX).min(metadata_limit / GHOST_METADATA).max(1);
        Self {
            block_bytes, region_bytes, objects: HashMap::new(), regions: BTreeMap::new(), open: HashMap::new(), next_region: 0, next_seq: 0,
            queue: VecDeque::new(), buffered_bytes: 0, buffer_limit, flushing: false,
            ghost: Ghost { members: HashSet::new(), order: VecDeque::new(), capacity }, disk_bytes: 0, sized_only: VecDeque::new(), charge, metadata_limit,
            written: false,
        }
    }

    pub fn disk_bytes(&self) -> u64 { self.disk_bytes }

    fn fund(&mut self, bytes: usize) -> bool {
        let total = self.charge.bytes().saturating_add(bytes);
        total <= self.metadata_limit && self.charge.grow_to(total).is_ok()
    }
    fn refund(&mut self, bytes: usize) {
        let total = self.charge.bytes().saturating_sub(bytes);
        let _ = self.charge.shrink_to(total);
    }

    /// Indexes the records of reopened regions, newest first per block, skipping those `skip` rejects or that an invalidation followed.
    /// Every region is sealed, so the writer opens new ones.
    pub fn recover(&mut self, regions: Vec<RecoveredRegion>, tombstones: &HashMap<ObjectKey, u64>, clock: impl Fn(std::time::SystemTime) -> u64,
        skip: impl Fn(&ObjectKey) -> bool) -> u64 {
        let mut newest: HashMap<(ObjectKey, u64), (u64, u64, Recovered)> = HashMap::new();
        let mut oldest = u64::MAX;
        let block_bytes = self.block_bytes;
        let expected = |record: &crate::block_log::Record| record.block.checked_mul(block_bytes)
            .filter(|start| *start < record.object_size)
            .is_some_and(|start| u64::from(record.payload_len) == block_bytes.min(record.object_size - start));
        for recovered in regions {
            self.written = true;
            let id = recovered.region.id;
            let region_oldest = recovered.records.iter().map(|record| record.record.seq).min().unwrap_or(u64::MAX);
            oldest = oldest.min(region_oldest);
            self.next_region = self.next_region.max(id + 1);
            for record in recovered.records {
                self.next_seq = self.next_seq.max(record.record.seq + 1);
                if tombstones.get(&record.key).is_some_and(|tombstone| *tombstone > record.record.seq) || skip(&record.key) || !expected(&record.record) { continue; }
                let slot = (record.key.clone(), record.record.block);
                if newest.get(&slot).is_none_or(|(seq, _, _)| *seq < record.record.seq) { newest.insert(slot, (record.record.seq, id, record)); }
            }
            self.disk_bytes += recovered.length;
            self.regions.insert(id, RegionState { region: Arc::new(recovered.region), length: recovered.length, created: clock(recovered.modified), oldest_seq: region_oldest, members: Vec::new() });
        }
        self.next_seq = self.next_seq.max(tombstones.values().map(|seq| seq + 1).max().unwrap_or(0));
        let mut records: Vec<_> = newest.into_values().collect();
        records.sort_by_key(|(seq, _, _)| std::cmp::Reverse(*seq));
        for (_, id, record) in records {
            let Recovered { key, record, payload_offset } = record;
            if !self.objects.contains_key(&key) {
                if !self.fund(object_cost(&key)) { continue; }
                self.objects.insert(key.clone(), Object { size: record.object_size, blocks: HashMap::new() });
            }
            if !self.fund(block_cost(&key)) { continue; }
            let region = self.regions.get_mut(&id).expect("a recovered record's region");
            region.members.push((key.clone(), record.block));
            let stored = Stored { region: Arc::clone(&region.region), offset: payload_offset, length: record.payload_len, checksum: record.payload_crc };
            self.objects.get_mut(&key).expect("funded above").blocks.insert(record.block, Slot { state: BlockState::Stored(stored), hits: 0 });
        }
        let empty: Vec<ObjectKey> = self.objects.iter().filter(|(_, object)| object.blocks.is_empty()).map(|(key, _)| key.clone()).collect();
        for key in empty { self.remove_object(&key); }
        oldest
    }

    pub fn known_size(&self, key: &ObjectKey) -> Option<u64> { self.objects.get(key).map(|object| object.size) }

    /// Remembers the size of an immutable object, so its scans need not ask the provider for it.
    pub fn note_size(&mut self, key: &ObjectKey, size: u64) {
        if self.objects.contains_key(key) || !self.fund(object_cost(key)) { return; }
        self.objects.insert(key.clone(), Object { size, blocks: HashMap::new() });
        self.sized_only.push_back(key.clone());
        while self.sized_only.len() > SIZED_ONLY {
            let Some(oldest) = self.sized_only.pop_front() else { break };
            if self.objects.get(&oldest).is_some_and(|object| object.blocks.is_empty()) { self.remove_object(&oldest); }
        }
    }

    /// Plans a read of `blocks`, claiming for `mine` each missing block the index can fund.
    /// A block it cannot fund is still fetched, only not kept; a stored or buffered block counts as read again.
    pub fn plan(&mut self, key: &ObjectKey, size: u64, blocks: impl IntoIterator<Item = u64>, mine: &watch::Receiver<()>, claimed: &mut Vec<u64>) -> Vec<(u64, Part)> {
        if !self.objects.contains_key(key) { self.note_size(key, size); }
        let mut parts = Vec::new();
        for block in blocks {
            let part = match self.objects.get_mut(key).and_then(|object| object.blocks.get_mut(&block)) {
                Some(slot) => match &slot.state {
                    BlockState::Fetching(other) if other.same_channel(mine) => Part::Fetch,
                    BlockState::Fetching(other) => Part::Wait(other.clone()),
                    BlockState::Buffered(buffered) => { slot.hits = (slot.hits + 1).min(MAXIMUM_HITS); Part::Memory(buffered.bytes.share()) }
                    BlockState::Stored(stored) => { slot.hits = (slot.hits + 1).min(MAXIMUM_HITS); Part::Disk(stored.clone()) }
                },
                None => {
                    if self.objects.contains_key(key) && self.fund(block_cost(key)) {
                        self.objects.get_mut(key).expect("checked above").blocks.insert(block, Slot { state: BlockState::Fetching(mine.clone()), hits: 0 });
                        claimed.push(block);
                    }
                    Part::Fetch
                }
            };
            parts.push((block, part));
        }
        parts
    }

    /// Buffers a fetched block that `mine` claimed and that is still wanted, queueing it for the writer.
    pub fn complete_fetch(&mut self, key: &ObjectKey, block: u64, bytes: RetainedBytes, mine: &watch::Receiver<()>) {
        let length = bytes.len() as u64;
        let last = self.objects.get(key).map(|object| object.size.saturating_sub(1) / self.block_bytes);
        let main = self.ghost.members.contains(&fingerprint(key, block)) || last == Some(block);
        let claimed = self.objects.get(key).and_then(|object| object.blocks.get(&block))
            .is_some_and(|slot| matches!(&slot.state, BlockState::Fetching(other) if other.same_channel(mine)));
        if !claimed { return; }
        if self.buffered_bytes + length > self.buffer_limit { self.remove_block(key, block); return; }
        self.buffer(key, block, bytes, if main { Log::Main } else { Log::Probation });
    }

    fn buffer(&mut self, key: &ObjectKey, block: u64, bytes: RetainedBytes, log: Log) {
        let seq = self.next_seq;
        self.next_seq += 1;
        let Some(object) = self.objects.get_mut(key) else { return };
        let Some(slot) = object.blocks.get_mut(&block) else { return };
        self.buffered_bytes += bytes.len() as u64;
        let buffered = Arc::new(Buffered { bytes, seq, log });
        slot.state = BlockState::Buffered(Arc::clone(&buffered));
        self.queue.push_back(Queued { key: key.clone(), block, object_size: object.size, buffered });
    }

    /// Releases the claims of a read that stopped before its fetches completed.
    pub fn abandon(&mut self, key: &ObjectKey, blocks: &[u64], mine: &watch::Receiver<()>) {
        for block in blocks {
            let fetching = self.objects.get(key).and_then(|object| object.blocks.get(block))
                .is_some_and(|slot| matches!(&slot.state, BlockState::Fetching(other) if other.same_channel(mine)));
            if fetching { self.remove_block(key, *block); }
        }
    }

    /// Forgets a stored block whose bytes no longer match their checksum.
    pub fn discard_stored(&mut self, key: &ObjectKey, block: u64, region: &Arc<Region>) {
        let stored = self.objects.get(key).and_then(|object| object.blocks.get(&block))
            .is_some_and(|slot| matches!(&slot.state, BlockState::Stored(stored) if Arc::ptr_eq(&stored.region, region)));
        if stored { self.remove_block(key, block); }
    }

    fn remove_block(&mut self, key: &ObjectKey, block: u64) {
        let Some(object) = self.objects.get_mut(key) else { return };
        let Some(slot) = object.blocks.remove(&block) else { return };
        if let BlockState::Buffered(buffered) = &slot.state { self.buffered_bytes -= buffered.bytes.len() as u64; }
        let empty = object.blocks.is_empty();
        self.refund(block_cost(key));
        if empty { self.remove_object(key); }
    }

    fn remove_object(&mut self, key: &ObjectKey) -> bool {
        let Some(object) = self.objects.remove(key) else { return false };
        let buffered: u64 = object.blocks.values().filter_map(|slot| match &slot.state { BlockState::Buffered(buffered) => Some(buffered.bytes.len() as u64), _ => None }).sum();
        self.buffered_bytes -= buffered;
        self.refund(object_cost(key) + object.blocks.len() * block_cost(key));
        true
    }

    /// Drops every block of `key`, returning the sequence a tombstone needs where a record of it may be on disk.
    pub fn invalidate(&mut self, key: &ObjectKey) -> Option<u64> {
        let indexed = self.remove_object(key);
        (indexed || self.written).then(|| { let seq = self.next_seq; self.next_seq += 1; seq })
    }

    /// Drops every block of `key` without a tombstone, for an object whose whole file now serves its reads.
    pub fn superseded(&mut self, key: &ObjectKey) { self.remove_object(key); }

    /// Buffered blocks still wanted, oldest first, up to about `bytes`.
    pub fn take_batch(&mut self, bytes: u64) -> Vec<Queued> {
        let mut batch = Vec::new();
        let mut taken = 0;
        while taken < bytes && let Some(queued) = self.queue.pop_front() {
            let current = self.objects.get(&queued.key).and_then(|object| object.blocks.get(&queued.block))
                .is_some_and(|slot| matches!(&slot.state, BlockState::Buffered(buffered) if Arc::ptr_eq(buffered, &queued.buffered)));
            if !current { continue; }
            taken += queued.buffered.bytes.len() as u64;
            batch.push(queued);
        }
        batch
    }

    /// The open region of `log` and the offset a record of `length` bytes would start at, if it fits.
    pub fn writable(&self, log: Log, length: u64) -> Option<(Arc<Region>, u64)> {
        let region = self.regions.get(self.open.get(&log)?)?;
        (region.length + length <= self.region_bytes).then(|| (Arc::clone(&region.region), region.length))
    }
    pub fn seal(&mut self, log: Log) { self.open.remove(&log); }
    /// The bytes the open regions may still grow by.
    pub fn open_headroom(&self) -> u64 {
        self.open.values().filter_map(|id| self.regions.get(id)).map(|state| self.region_bytes.saturating_sub(state.length)).sum()
    }
    pub fn next_region_id(&mut self) -> u64 { let id = self.next_region; self.next_region += 1; id }
    pub fn add_region(&mut self, region: Region, created: u64) -> (Arc<Region>, u64) {
        let region = Arc::new(region);
        self.written = true;
        self.open.insert(region.log, region.id);
        self.disk_bytes += REGION_HEADER;
        self.regions.insert(region.id, RegionState { region: Arc::clone(&region), length: REGION_HEADER, created, oldest_seq: u64::MAX, members: Vec::new() });
        (region, REGION_HEADER)
    }

    /// Records an appended record, and stores its block if it is still the buffered copy that was written.
    pub fn finish_write(&mut self, queued: &Queued, region: &Arc<Region>, payload_offset: u64, end: u64, checksum: u32) {
        let Some(state) = self.regions.get_mut(&region.id).filter(|state| Arc::ptr_eq(&state.region, region)) else { return };
        self.disk_bytes += end.saturating_sub(state.length);
        state.length = state.length.max(end);
        state.oldest_seq = state.oldest_seq.min(queued.buffered.seq);
        let Some(slot) = self.objects.get_mut(&queued.key).and_then(|object| object.blocks.get_mut(&queued.block)) else { return };
        if !matches!(&slot.state, BlockState::Buffered(buffered) if Arc::ptr_eq(buffered, &queued.buffered)) { return; }
        slot.state = BlockState::Stored(Stored { region: Arc::clone(region), offset: payload_offset, length: queued.buffered.bytes.len() as u32, checksum });
        self.buffered_bytes -= queued.buffered.bytes.len() as u64;
        state.members.push((queued.key.clone(), queued.block));
    }

    /// Drops a buffered block the writer could not write.
    pub fn discard_buffered(&mut self, queued: &Queued) {
        let current = self.objects.get(&queued.key).and_then(|object| object.blocks.get(&queued.block))
            .is_some_and(|slot| matches!(&slot.state, BlockState::Buffered(buffered) if Arc::ptr_eq(buffered, &queued.buffered)));
        if current { self.remove_block(&queued.key, queued.block); }
    }

    pub fn has_queue(&self) -> bool { !self.queue.is_empty() }

    /// Drops every buffered block, for a cache that will write no more.
    pub fn drop_buffered(&mut self) {
        let buffered: Vec<_> = self.queue.drain(..).collect();
        for queued in &buffered { self.discard_buffered(queued); }
    }

    /// The sealed region S3-FIFO evicts next, with the clock it was created at: probation's oldest while probation holds more than its share, else main's.
    pub fn victim(&self) -> Option<(u64, u64)> {
        let open: HashSet<u64> = self.open.values().copied().collect();
        let sealed = |log: Log| self.regions.values().find(|state| state.region.log == log && !open.contains(&state.region.id));
        let probation: u64 = self.regions.values().filter(|state| state.region.log == Log::Probation).map(|state| state.length).sum();
        let first = if probation * PROBATION_SHARE > self.disk_bytes { [Log::Probation, Log::Main] } else { [Log::Main, Log::Probation] };
        first.into_iter().find_map(sealed).map(|state| (state.region.id, state.created))
    }

    /// Removes a region from the index.
    /// Its blocks that earned another pass are returned for the caller to read back and `reinsert`, when `reinsert` asks for them;
    /// every other block is dropped now, and a probation block read only once is remembered as a ghost.
    pub fn evict_region(&mut self, id: u64, reinsert: bool) -> Option<(Arc<Region>, Vec<Hot>)> {
        let state = self.regions.remove(&id)?;
        self.open.retain(|_, open| *open != id);
        self.disk_bytes = self.disk_bytes.saturating_sub(state.length);
        let mut hot = Vec::new();
        for (key, block) in state.members {
            let Some(slot) = self.objects.get(&key).and_then(|object| object.blocks.get(&block)) else { continue };
            let BlockState::Stored(stored) = &slot.state else { continue };
            if !Arc::ptr_eq(&stored.region, &state.region) { continue; }
            if reinsert && slot.hits > 0 {
                hot.push(Hot { key, block, stored: stored.clone() });
                continue;
            }
            if state.region.log == Log::Probation && slot.hits == 0 { self.ghost.insert(fingerprint(&key, block)); }
            self.remove_block(&key, block);
        }
        Some((state.region, hot))
    }

    /// Buffers a hot block read back from its evicted region into main, or drops it where its bytes could not be read or buffered.
    pub fn reinsert(&mut self, hot: Hot, bytes: Option<RetainedBytes>) {
        let Some(slot) = self.objects.get_mut(&hot.key).and_then(|object| object.blocks.get_mut(&hot.block)) else { return };
        if !matches!(&slot.state, BlockState::Stored(stored) if Arc::ptr_eq(&stored.region, &hot.stored.region)) { return; }
        let from_main = hot.stored.region.log == Log::Main;
        match bytes.filter(|bytes| self.buffered_bytes + bytes.len() as u64 <= self.buffer_limit) {
            Some(bytes) => {
                slot.hits = if from_main { slot.hits - 1 } else { 0 };
                self.buffer(&hot.key, hot.block, bytes, Log::Main);
            }
            None => self.remove_block(&hot.key, hot.block),
        }
    }

    /// The oldest record sequence any region holds, or the next sequence where none holds one.
    pub fn oldest_record(&self) -> u64 {
        let queued = self.queue.iter().map(|queued| queued.buffered.seq).min();
        self.regions.values().map(|state| state.oldest_seq).chain(queued).min().unwrap_or(self.next_seq).min(self.next_seq)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ReadReservation, block_log::Record};
    use bytes::Bytes;

    fn index() -> BlockIndex {
        let charge = Arc::into_inner(rtdb_columnar::MemoryBudget::new(1 << 20).reserve(0).unwrap()).unwrap();
        BlockIndex::new(10, 1 << 16, 1 << 20, charge, 1 << 16, 1 << 16)
    }

    fn fetched(index: &mut BlockIndex, key: &ObjectKey, block: u64) -> Log {
        let (_sender, mine) = watch::channel(());
        let mut claimed = Vec::new();
        assert!(matches!(index.plan(key, 100, [block], &mine, &mut claimed)[..], [(_, Part::Fetch)]));
        index.complete_fetch(key, block, ReadReservation::new(10, ()).finish(Bytes::from(vec![block as u8; 10])).unwrap(), &mine);
        let BlockState::Buffered(buffered) = &index.objects[key].blocks[&block].state else { panic!("the block was buffered") };
        buffered.log
    }

    fn write_all(index: &mut BlockIndex, directory: &std::path::Path) -> Vec<u64> {
        let mut regions = Vec::new();
        for queued in index.take_batch(u64::MAX) {
            let log = queued.buffered.log;
            index.seal(log);
            let id = index.next_region_id();
            let (region, offset) = index.add_region(Region::create(directory, id, log, 10).unwrap(), id);
            let record = Record { seq: queued.buffered.seq, block: queued.block, object_size: 100, payload_len: 10, payload_crc: 0 };
            let (payload, end) = region.append(offset, &queued.key, &record, queued.buffered.bytes.as_slice()).unwrap();
            index.finish_write(&queued, &region, payload, end, 0);
            index.seal(log);
            regions.push(id);
        }
        regions
    }

    #[test]
    fn a_block_enters_main_when_it_is_the_last_of_its_object_or_returns_after_leaving_probation_unread() {
        let directory = tempfile::tempdir().unwrap();
        let key = ObjectKey::new("db/file").unwrap();
        let mut index = index();
        assert_eq!(fetched(&mut index, &key, 9), Log::Main, "the last block holds the footer");
        assert_eq!(fetched(&mut index, &key, 0), Log::Probation);
        assert_eq!(fetched(&mut index, &key, 1), Log::Probation);
        let regions = write_all(&mut index, directory.path());

        let (_sender, mine) = watch::channel(());
        assert!(matches!(index.plan(&key, 100, [1], &mine, &mut Vec::new())[..], [(_, Part::Disk(_))]), "a second read of block 1");
        let (_, hot) = index.evict_region(regions[1], true).unwrap();
        assert!(hot.is_empty(), "block 0 was read once");
        let (_, hot) = index.evict_region(regions[2], true).unwrap();
        assert_eq!(hot.iter().map(|hot| hot.block).collect::<Vec<_>>(), [1], "block 1 earned another pass");
        for hot in hot {
            let bytes = ReadReservation::new(10, ()).finish(Bytes::from(vec![1; 10])).unwrap();
            index.reinsert(hot, Some(bytes));
        }
        let BlockState::Buffered(buffered) = &index.objects[&key].blocks[&1].state else { panic!("block 1 was buffered again") };
        assert_eq!(buffered.log, Log::Main);
        assert_eq!(fetched(&mut index, &key, 0), Log::Main, "block 0 left probation unread, so its return enters main");
        assert_eq!(index.victim().map(|(id, _)| id), Some(regions[0]), "main's region is the only sealed one left");
    }
}
