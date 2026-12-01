use std::{collections::BTreeMap, ops::Range, path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, stream::BoxStream};
use rtdb_format::{ipc::SplitBuffer, page_directory::frame_digest};
use rtdb_storage::{ColumnNullness, Error, ObjectKey, ObjectReadAllocation, ObjectStore, ReadPriority, ReadReservation, RetainedBytes, ScanProjection, StoredObject};
use rtdb_storage::object_store::{ScanRange, ScanRead};
use rtdb_types::{MemoryBudget, PhysicalObjectVersion, Result};

use super::{invalid, read_only};

pub(super) struct SplitRun {
    length: u64,
    pieces: Vec<Piece>,
    pub(super) scan_key: ObjectKey,
    scan_length: u64,
    pub(super) remainder_length: u64,
}

struct Piece {
    source: Range<u64>,
    scan_offset: u64,
    remainder_offset: u64,
}

impl SplitRun {
    pub(super) fn covers_value(&self, range: &Range<u64>) -> bool {
        range.end <= self.length && self.pieces(range).is_empty()
    }

    pub(super) fn open(
        length: u64, scan_key: ObjectKey, scan_length: u64, buffers: impl IntoIterator<Item = SplitBuffer>,
    ) -> Result<Self> {
        let mut pieces = Vec::new();
        let (mut source_end, mut scan_end, mut selected) = (0u64, 0u64, 0u64);
        for buffer in buffers {
            let end = buffer.source_offset.checked_add(buffer.length).filter(|end| *end <= length)
                .ok_or_else(|| invalid("Checkpoint buffer exceeds its logical run"))?;
            let scan_next = buffer.scan_offset.checked_add(buffer.length).filter(|end| *end <= scan_length)
                .ok_or_else(|| invalid("Checkpoint buffer exceeds its scan run"))?;
            if buffer.length == 0 || buffer.source_offset < source_end || buffer.scan_offset < scan_end
                || !pieces.is_empty() && buffer.scan_offset - scan_end > buffer.source_offset - source_end
            {
                return Err(invalid("Invalid checkpoint buffer map"));
            }
            pieces.push(Piece {
                source: buffer.source_offset..end,
                scan_offset: buffer.scan_offset,
                remainder_offset: buffer.source_offset - selected,
            });
            source_end = end;
            scan_end = scan_next;
            selected += buffer.length;
        }
        if pieces.is_empty() || selected >= length { return Err(invalid("Empty checkpoint run lane")); }
        Ok(Self { length, pieces, scan_key, scan_length, remainder_length: length - selected })
    }

    fn pieces(&self, range: &Range<u64>) -> &[Piece] {
        let start = self.pieces.partition_point(|piece| piece.source.end <= range.start);
        let end = self.pieces.partition_point(|piece| piece.source.start < range.end);
        &self.pieces[start..end.max(start)]
    }

    fn scan_range(&self, range: &Range<u64>) -> Option<Range<u64>> {
        let pieces = self.pieces(range);
        let first = pieces.first()?;
        let last = pieces.last().expect("The first intersecting buffer exists");
        let start = first.scan_offset + range.start.saturating_sub(first.source.start);
        let end = last.scan_offset + last.source.end.min(range.end) - last.source.start;
        Some(start..end)
    }

    fn remainder_offset(&self, source: u64) -> u64 {
        let count = self.pieces.partition_point(|piece| piece.source.start < source);
        self.pieces[..count].last().map_or(source, |last| {
            last.remainder_offset + source.saturating_sub(last.source.end)
        })
    }

    fn remainder_range(&self, range: &Range<u64>) -> Range<u64> {
        self.remainder_offset(range.start)..self.remainder_offset(range.end)
    }

    fn copy_scan(&self, range: &Range<u64>, scan_start: u64, bytes: &[u8], output: &mut [u8]) {
        for piece in self.pieces(range) {
            let start = range.start.max(piece.source.start);
            let end = range.end.min(piece.source.end);
            let input = (piece.scan_offset + start - piece.source.start - scan_start) as usize;
            let length = (end - start) as usize;
            output[(start - range.start) as usize..(end - range.start) as usize].copy_from_slice(&bytes[input..input + length]);
        }
    }

    fn copy_remainder(&self, range: &Range<u64>, bytes: &[u8], output: &mut [u8]) {
        let mut source = range.start;
        let mut remaining = bytes;
        for piece in self.pieces(range) {
            let end = piece.source.start.max(source);
            let (gap, tail) = remaining.split_at((end - source) as usize);
            output[(source - range.start) as usize..(end - range.start) as usize].copy_from_slice(gap);
            source = piece.source.end.min(range.end);
            remaining = tail;
        }
        output[(source - range.start) as usize..].copy_from_slice(remaining);
    }

    pub(super) fn restore(&self, scan: &[u8], remainder: &[u8]) -> Result<Bytes> {
        if scan.len() as u64 != self.scan_length || remainder.len() as u64 != self.remainder_length {
            return Err(invalid("Checkpoint run lengths differ from their buffer map"));
        }
        let range = 0..self.length;
        let mut bytes = vec![0; usize::try_from(self.length).map_err(invalid)?];
        self.copy_scan(&range, 0, scan, &mut bytes);
        self.copy_remainder(&range, remainder, &mut bytes);
        Ok(bytes.into())
    }
}

pub(super) struct SplitRunStore {
    inner: Arc<dyn ObjectStore>,
    runs: BTreeMap<ObjectKey, SplitRun>,
    memory: Arc<MemoryBudget>,
}

impl SplitRunStore {
    pub(super) fn new(inner: Arc<dyn ObjectStore>, runs: BTreeMap<ObjectKey, SplitRun>, memory: Arc<MemoryBudget>) -> Self {
        Self { inner, runs, memory }
    }

    async fn read_lane(
        &self, key: &ObjectKey, length: u64, range: Range<u64>, reservation: &ReadReservation, priority: ReadPriority,
    ) -> rtdb_storage::Result<RetainedBytes> {
        if self.inner.supports_scan_ranges(key) {
            let bytes = (range.end - range.start) as usize;
            let nested = reservation.scratch_read(bytes, self.inner.scan_range_allocation(key, bytes)?)?;
            return self.inner.get_reserved_exact_scan_range(key, length, None, range, nested, priority).await;
        }
        let length = usize::try_from(length).map_err(|_| Error::Task("Checkpoint extent exceeds addressable memory".into()))?;
        let nested = reservation.scratch_read(length, self.inner.whole_object_allocation(key, length)?)?;
        let bytes = Bytes::from_owner(self.inner.get_reserved_object(key, nested).await?);
        reservation.retain_part(bytes.slice(range.start as usize..range.end as usize))
    }

    async fn read_split(
        &self, key: &ObjectKey, run: &SplitRun, range: Range<u64>, reservation: ReadReservation, priority: ReadPriority,
    ) -> rtdb_storage::Result<RetainedBytes> {
        reservation.check_range(&range)?;
        if range.end > run.length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: run.length });
        }
        if !reservation.covers(&self.scan_range_allocation(key, reservation.length())?) {
            return Err(Error::Closed("Checkpoint run read lacks scratch memory".into()));
        }
        if range.is_empty() { return reservation.finish(Bytes::new()); }
        let mut output = vec![0; reservation.length()];
        let mut remainder = run.remainder_range(&range);
        let mut scan = run.scan_range(&range);
        if priority == ReadPriority::Interactive && !remainder.is_empty()
            && let Some(selected) = &scan
            && self.inner.supports_scan_ranges(key) && self.inner.supports_scan_ranges(&run.scan_key)
        {
            let length = usize::try_from(selected.end - selected.start).map_err(|_| Error::Task("Checkpoint scan range is too large".into()))?;
            let allocation = self.inner.scan_range_allocation(&run.scan_key, length)?;
            if let Some(scan_reservation) = reservation.try_fund_additional_read(length, allocation) {
                let (remaining_bytes, scan_bytes) = tokio::join!(
                    self.read_lane(key, run.remainder_length, remainder.clone(), &reservation, priority),
                    self.inner.get_reserved_exact_scan_range(&run.scan_key, run.scan_length, None, selected.clone(), scan_reservation, priority),
                );
                if let Some(bytes) = admitted_bytes(remaining_bytes)? {
                    run.copy_remainder(&range, bytes.as_slice(), &mut output);
                    remainder.start = remainder.end;
                }
                if let Some(bytes) = admitted_bytes(scan_bytes)? {
                    run.copy_scan(&range, selected.start, bytes.as_slice(), &mut output);
                    scan = None;
                }
            }
        }
        if !remainder.is_empty() {
            let bytes = self.read_lane(key, run.remainder_length, remainder, &reservation, priority).await?;
            run.copy_remainder(&range, bytes.as_slice(), &mut output);
        }
        if let Some(scan) = scan {
            let start = scan.start;
            let bytes = self.read_lane(&run.scan_key, run.scan_length, scan, &reservation, priority).await?;
            run.copy_scan(&range, start, bytes.as_slice(), &mut output);
        }
        reservation.finish(output.into())
    }

    fn reserve_read(&self, key: &ObjectKey, length: usize, memory: &Arc<MemoryBudget>) -> rtdb_storage::Result<ReadReservation> {
        let allocation = self.scan_range_allocation(key, length)?;
        let reserve = |bytes| memory.try_reserve(bytes).ok_or_else(|| Error::MemoryLimit {
            requested: bytes, limit: memory.limit_bytes(), retained: memory.used_bytes(),
        });
        Ok(ReadReservation::funded(length, reserve(allocation.retained_bytes)?, Some(reserve(allocation.scratch_bytes)?)))
    }

    async fn scan_window(
        self: Arc<Self>, key: ObjectKey, ranges: Vec<ScanRange>, priority: ReadPriority,
        memory: Option<Arc<MemoryBudget>>,
    ) -> BoxStream<'static, rtdb_storage::Result<RetainedBytes>> {
        let run = &self.runs[&key];
        let start = ranges.first().expect("Scan windows have at least one range").range.start;
        let end = ranges.last().expect("Scan windows have at least one range").range.end;
        if ranges.len() > 1
            && let Some(memory) = &memory
            && let Ok(reservation) = self.reserve_read(&key, (end - start) as usize, memory)
            && let Ok(window) = self.read_split(&key, run, start..end, reservation, priority).await
        {
            return futures::stream::iter(ranges).map(move |range| {
                let bytes = &window.as_slice()[(range.range.start - start) as usize..(range.range.end - start) as usize];
                require_digest(&key, range.digest, bytes)?;
                range.reservation.finish(Bytes::copy_from_slice(bytes))
            }).boxed();
        }
        futures::stream::iter(ranges).then(move |ScanRange { range, digest, reservation }| {
            let store = Arc::clone(&self);
            let key = key.clone();
            async move {
                let bytes = store.read_split(&key, &store.runs[&key], range, reservation, priority).await?;
                require_digest(&key, digest, bytes.as_slice())?;
                Ok(bytes)
            }
        }).boxed()
    }
}

fn admitted_bytes(result: rtdb_storage::Result<RetainedBytes>) -> rtdb_storage::Result<Option<RetainedBytes>> {
    match result {
        Err(Error::IoLaneFull | Error::ReadQueueFull) => Ok(None),
        result => result.map(Some),
    }
}

fn require_digest(key: &ObjectKey, expected: Option<[u8; 32]>, bytes: &[u8]) -> rtdb_storage::Result<()> {
    if expected.is_some_and(|expected| expected != frame_digest([bytes])) {
        return Err(Error::ConflictingObject(key.to_string()));
    }
    Ok(())
}

#[async_trait]
impl ObjectStore for SplitRunStore {
    async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<StoredObject> {
        if let Some(run) = self.runs.get(key) { return Ok(StoredObject { key: key.clone(), size: run.length }); }
        self.inner.head(key).await
    }

    async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
        if let Some(run) = self.runs.get(key) { return self.get_range(key, 0..run.length).await; }
        self.inner.get(key).await
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<Bytes> {
        let Some(run) = self.runs.get(key) else { return self.inner.get_range(key, range).await; };
        let length = range.end.checked_sub(range.start).and_then(|length| usize::try_from(length).ok())
            .filter(|_| range.end <= run.length)
            .ok_or_else(|| Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: run.length })?;
        let reservation = self.reserve_read(key, length, &self.memory)?;
        Ok(Bytes::from_owner(self.read_split(key, run, range, reservation, ReadPriority::Interactive).await?))
    }

    fn scan_range_allocation(&self, key: &ObjectKey, length: usize) -> rtdb_storage::Result<ObjectReadAllocation> {
        let Some(run) = self.runs.get(key) else { return self.inner.scan_range_allocation(key, length); };
        let lane = |key, full_length| -> rtdb_storage::Result<usize> {
            let allocation = if self.inner.supports_scan_ranges(key) {
                self.inner.scan_range_allocation(key, length)?
            } else {
                let full_length = usize::try_from(full_length).map_err(|_| Error::Task("Checkpoint extent exceeds addressable memory".into()))?;
                self.inner.whole_object_allocation(key, full_length)?
            };
            allocation.retained_bytes.checked_add(allocation.scratch_bytes)
                .ok_or_else(|| Error::Task("Checkpoint run read allocation exceeds addressable memory".into()))
        };
        let scratch_bytes = lane(key, run.remainder_length)?.max(lane(&run.scan_key, run.scan_length)?);
        Ok(ObjectReadAllocation { retained_bytes: length, scratch_bytes })
    }

    fn whole_object_allocation(&self, key: &ObjectKey, length: usize) -> rtdb_storage::Result<ObjectReadAllocation> {
        if self.runs.contains_key(key) { return self.scan_range_allocation(key, length); }
        self.inner.whole_object_allocation(key, length)
    }

    fn exact_object_allocation(&self, key: &ObjectKey, length: usize) -> rtdb_storage::Result<ObjectReadAllocation> {
        let Some(run) = self.runs.get(key) else { return self.inner.exact_object_allocation(key, length); };
        if run.length != length as u64 { return Err(Error::ConflictingObject(key.to_string())); }
        let lane = |key, length| -> rtdb_storage::Result<usize> {
            let length = usize::try_from(length).map_err(|_| Error::Task("Checkpoint extent exceeds addressable memory".into()))?;
            let allocation = self.inner.exact_object_allocation(key, length)?;
            allocation.retained_bytes.checked_add(allocation.scratch_bytes)
                .ok_or_else(|| Error::Task("Checkpoint run read allocation exceeds addressable memory".into()))
        };
        let scratch_bytes = lane(key, run.remainder_length)?.checked_add(lane(&run.scan_key, run.scan_length)?)
            .ok_or_else(|| Error::Task("Checkpoint run read allocation exceeds addressable memory".into()))?;
        Ok(ObjectReadAllocation { retained_bytes: length, scratch_bytes })
    }

    fn supports_scan_ranges(&self, key: &ObjectKey) -> bool { self.inner.supports_scan_ranges(key) }
    fn keeps_scan_ranges(&self, key: &ObjectKey) -> bool { self.inner.keeps_scan_ranges(key) }
    fn authenticated_scan_alignment(&self, key: &ObjectKey) -> Option<u64> {
        if self.runs.contains_key(key) { return None; }
        self.inner.authenticated_scan_alignment(key)
    }
    fn scan_projection(&self, key: &ObjectKey, columns: &[String]) -> Option<ScanProjection> {
        self.inner.scan_projection(key, columns)
    }
    fn point_projection(&self, key: &ObjectKey, columns: &[String]) -> Option<rtdb_storage::PointProjection> {
        self.inner.point_projection(key, columns)
    }
    fn scan_column_nullness(&self, key: &ObjectKey, page: usize, column: &str) -> Option<(usize, ColumnNullness<'_>)> {
        self.inner.scan_column_nullness(key, page, column)
    }

    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> rtdb_storage::Result<RetainedBytes> {
        if let Some(run) = self.runs.get(key) { return self.read_split(key, run, range, reservation, ReadPriority::Interactive).await; }
        self.inner.get_reserved_range(key, range, reservation).await
    }

    async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> rtdb_storage::Result<RetainedBytes> {
        if let Some(run) = self.runs.get(key) {
            return self.read_split(key, run, 0..run.length, reservation, ReadPriority::Interactive).await;
        }
        self.inner.get_reserved_object(key, reservation).await
    }

    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> rtdb_storage::Result<Bytes> {
        if let Some(run) = self.runs.get(key) {
            if run.length != length as u64 { return Err(Error::ConflictingObject(key.to_string())); }
            let remaining = self.inner.get_fresh_exact(key, run.remainder_length as usize).await?;
            let selected = self.inner.get_fresh_exact(&run.scan_key, run.scan_length as usize).await?;
            return run.restore(&selected, &remaining).map_err(|error| Error::Task(error.to_string()));
        }
        self.inner.get_fresh_exact(key, length).await
    }

    async fn get_reserved_scan_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> rtdb_storage::Result<RetainedBytes> {
        if let Some(run) = self.runs.get(key) { return self.read_split(key, run, range, reservation, ReadPriority::Scan).await; }
        self.inner.get_reserved_scan_range(key, range, reservation).await
    }

    async fn get_reserved_exact_scan_range(
        &self, key: &ObjectKey, length: u64, version: Option<&PhysicalObjectVersion>,
        range: Range<u64>, reservation: ReadReservation, priority: ReadPriority,
    ) -> rtdb_storage::Result<RetainedBytes> {
        if let Some(run) = self.runs.get(key) {
            if run.length != length || version.is_some() { return Err(Error::ConflictingObject(key.to_string())); }
            return self.read_split(key, run, range, reservation, priority).await;
        }
        self.inner.get_reserved_exact_scan_range(key, length, version, range, reservation, priority).await
    }

    async fn get_reserved_scan_range_with_length(
        &self, key: &ObjectKey, length: u64, range: Range<u64>, reservation: ReadReservation,
    ) -> rtdb_storage::Result<RetainedBytes> {
        if self.runs.contains_key(key) {
            return self.get_reserved_exact_scan_range(key, length, None, range, reservation, ReadPriority::Scan).await;
        }
        self.inner.get_reserved_scan_range_with_length(key, length, range, reservation).await
    }

    fn get_reserved_scan_ranges(self: Arc<Self>, read: ScanRead) -> BoxStream<'static, rtdb_storage::Result<RetainedBytes>> {
        if !self.runs.contains_key(&read.key) { return Arc::clone(&self.inner).get_reserved_scan_ranges(read); }
        let ScanRead { key, length, version, priority, ranges, query_memory } = read;
        if version.is_some() || self.runs[&key].length != length {
            return futures::stream::once(async move { Err(Error::ConflictingObject(key.to_string())) }).boxed();
        }
        if ranges.iter().any(|page| page.range.end > length || page.reservation.check_range(&page.range).is_err()) {
            return futures::stream::once(async { Err(Error::Task("Invalid checkpoint scan range".into())) }).boxed();
        }
        let mut pages = ranges.into_iter().peekable();
        let windows = std::iter::from_fn(move || {
            const MAX_WINDOW: u64 = 2 << 20;
            let first = pages.next()?;
            let start = first.range.start;
            let mut end = first.range.end;
            let mut window = vec![first];
            while pages.peek().is_some_and(|next| next.range.start == end
                && next.range.end.checked_sub(start).is_some_and(|span| span <= MAX_WINDOW))
            {
                let next = pages.next().expect("Adjacent page was peeked");
                end = next.range.end;
                window.push(next);
            }
            Some(window)
        });
        futures::stream::iter(windows)
            .then(move |window| Arc::clone(&self).scan_window(key.clone(), window, priority, query_memory.clone()))
            .flatten().boxed()
    }

    async fn put(&self, _: &ObjectKey, _: Bytes) -> rtdb_storage::Result<()> { Err(read_only()) }
    async fn put_file(&self, _: &ObjectKey, _: &Path) -> rtdb_storage::Result<()> { Err(read_only()) }
    async fn delete(&self, _: &ObjectKey) -> rtdb_storage::Result<()> { Err(read_only()) }
    async fn list(&self, _: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<StoredObject>> { Err(read_only()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage::MemoryStore;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FixtureReads {
        store: Arc<MemoryStore>,
        both_reads: Option<tokio::sync::Barrier>,
        refused: Option<ObjectKey>,
        attempts: AtomicUsize,
    }

    #[async_trait]
    impl ObjectStore for FixtureReads {
        async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<StoredObject> { self.store.head(key).await }
        async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> { self.store.get(key).await }
        fn supports_scan_ranges(&self, _: &ObjectKey) -> bool { self.both_reads.is_some() }
        async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<Bytes> {
            let both_reads = self.both_reads.as_ref().ok_or_else(|| Error::Closed("Range reads are unavailable".into()))?;
            if self.attempts.fetch_add(1, Ordering::Relaxed) < 2 {
                both_reads.wait().await;
                if self.refused.as_ref() == Some(key) {
                    return Err(Error::IoLaneFull);
                }
            }
            self.store.get_range(key, range).await
        }
        async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> rtdb_storage::Result<RetainedBytes> {
            reservation.finish(self.get(key).await?)
        }
        async fn put(&self, _: &ObjectKey, _: Bytes) -> rtdb_storage::Result<()> { Err(read_only()) }
        async fn put_file(&self, _: &ObjectKey, _: &Path) -> rtdb_storage::Result<()> { Err(read_only()) }
        async fn delete(&self, _: &ObjectKey) -> rtdb_storage::Result<()> { Err(read_only()) }
        async fn list(&self, _: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<StoredObject>> { Err(read_only()) }
    }

    #[tokio::test]
    async fn split_run_reads_every_slice_of_the_original_bytes() {
        let data = ObjectKey::new("source").unwrap();
        let scan = ObjectKey::new("scan").unwrap();
        let original = b"abc1234def567ghi";
        let scan_bytes = b"AB1234567CD";
        let remainder = b"abcdefghi";
        let buffers = [
            SplitBuffer { source_offset: 3, scan_offset: 2, length: 4 },
            SplitBuffer { source_offset: 10, scan_offset: 6, length: 3 },
        ];
        let inner = Arc::new(MemoryStore::default());
        inner.put(&data, Bytes::from_static(remainder)).await.unwrap();
        inner.put(&scan, Bytes::from_static(scan_bytes)).await.unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let ranged: Arc<dyn ObjectStore> = inner.clone();
        for backing in [ranged, Arc::new(FixtureReads { store: inner, both_reads: None, refused: None, attempts: AtomicUsize::new(0) })] {
            let split = SplitRun::open(original.len() as u64, scan.clone(), scan_bytes.len() as u64, buffers).unwrap();
            assert_eq!(split.restore(scan_bytes, remainder).unwrap().as_ref(), original);
            let mut store = SplitRunStore::new(backing, BTreeMap::from([(data.clone(), split)]), Arc::clone(&memory));
            for start in 0..=original.len() {
                for end in start..=original.len() {
                    let bytes = store.get_range(&data, start as u64..end as u64).await.unwrap();
                    assert_eq!(bytes.as_ref(), &original[start..end], "{start}..{end}");
                }
            }
            assert_eq!(store.head(&data).await.unwrap().size, original.len() as u64);
            assert!(store.get_range(&data, 0..original.len() as u64 + 1).await.is_err());
            assert_eq!(memory.used_bytes(), 0);

            use rtdb_storage::cache::{BufferPool, CacheBudget};
            let exact = store.exact_object_allocation(&data, original.len()).unwrap();
            let exact_memory = MemoryBudget::new(exact.retained_bytes + exact.scratch_bytes);
            store.memory = Arc::clone(&exact_memory);
            let pool = BufferPool::with_budget(Arc::new(store), CacheBudget::with_memory(Arc::clone(&exact_memory)));
            let bytes = pool.get_fresh_exact_or(&data, original.len(), &exact_memory).await.unwrap();
            assert_eq!(bytes.as_slice(), original);
            assert_eq!(exact_memory.used_bytes(), original.len());
        }
    }

    #[tokio::test]
    async fn a_split_point_reads_both_extents_concurrently_when_memory_allows() {
        let data = ObjectKey::new("source").unwrap();
        let scan = ObjectKey::new("scan").unwrap();
        let original = b"abc1234";
        let inner = Arc::new(MemoryStore::default());
        inner.put(&data, Bytes::from_static(b"abc")).await.unwrap();
        inner.put(&scan, Bytes::from_static(b"1234")).await.unwrap();
        let run = || SplitRun::open(7, scan.clone(), 4, [
            SplitBuffer { source_offset: 3, scan_offset: 0, length: 4 },
        ]).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        for refused in [None, Some(data.clone()), Some(scan.clone())] {
            let attempts = 2 + usize::from(refused.is_some());
            let backing = Arc::new(FixtureReads {
                store: inner.clone(), both_reads: Some(tokio::sync::Barrier::new(2)), refused, attempts: AtomicUsize::new(0),
            });
            let store = SplitRunStore::new(backing.clone(), BTreeMap::from([(data.clone(), run())]), Arc::clone(&memory));
            let bytes = tokio::time::timeout(std::time::Duration::from_secs(2), store.get_range(&data, 0..7)).await.unwrap().unwrap();
            assert_eq!(bytes.as_ref(), original);
            assert_eq!(memory.used_bytes(), 7);
            assert_eq!(backing.attempts.load(Ordering::Relaxed), attempts);
        }

        let store = SplitRunStore::new(inner.clone(), BTreeMap::from([(data.clone(), run())]), memory);
        let allocation = store.scan_range_allocation(&data, 7).unwrap();
        let tight = MemoryBudget::new(allocation.scratch_bytes + allocation.retained_bytes);
        let sequential = SplitRunStore::new(inner, BTreeMap::from([(data.clone(), run())]), Arc::clone(&tight));
        let bytes = sequential.get_range(&data, 0..7).await.unwrap();
        assert_eq!(bytes.as_ref(), original);
        assert_eq!(tight.used_bytes(), 7);
    }

    #[test]
    fn split_run_rejects_overlaps_and_unbounded_scan_windows() {
        let scan = ObjectKey::new("scan").unwrap();
        let first = SplitBuffer { source_offset: 0, scan_offset: 2, length: 5 };
        for second in [
            SplitBuffer { source_offset: 4, scan_offset: 7, length: 5 },
            SplitBuffer { source_offset: 5, scan_offset: 6, length: 5 },
            SplitBuffer { source_offset: 5, scan_offset: 8, length: 5 },
            SplitBuffer { source_offset: 10, scan_offset: 12, length: 6 },
        ] {
            assert!(SplitRun::open(20, scan.clone(), 15, [first, second]).is_err());
        }
    }

    #[tokio::test]
    async fn split_run_yields_the_verified_prefix_before_a_later_page_fault() {
        let data = ObjectKey::new("source").unwrap();
        let scan = ObjectKey::new("scan").unwrap();
        for selected in [b"1234".as_slice(), b"1234567".as_slice()] {
            let original = b"abc1234def567ghi";
            let split = SplitRun::open(original.len() as u64, scan.clone(), 7, [
                SplitBuffer { source_offset: 3, scan_offset: 0, length: 4 },
                SplitBuffer { source_offset: 10, scan_offset: 4, length: 3 },
            ]).unwrap();
            let inner = Arc::new(MemoryStore::default());
            inner.put(&data, Bytes::from_static(b"abcdefghi")).await.unwrap();
            inner.put(&scan, Bytes::from_static(selected)).await.unwrap();
            let memory = MemoryBudget::new(1 << 20);
            let store = Arc::new(SplitRunStore::new(inner, BTreeMap::from([(data.clone(), split)]), Arc::clone(&memory)));
            let ranges = [(0..7, frame_digest([&original[..7]])), (7..16, [0; 32])].into_iter()
                .map(|(range, digest)| ScanRange {
                    reservation: store.reserve_read(&data, (range.end - range.start) as usize, &memory).unwrap(),
                    range, digest: Some(digest),
                }).collect();
            let mut pages = store.get_reserved_scan_ranges(ScanRead {
                priority: ReadPriority::Scan, key: data.clone(), length: original.len() as u64,
                version: None, ranges, query_memory: Some(memory),
            });
            assert_eq!(pages.next().await.unwrap().unwrap().as_slice(), &original[..7]);
            assert!(pages.next().await.unwrap().is_err());
        }
    }
}
