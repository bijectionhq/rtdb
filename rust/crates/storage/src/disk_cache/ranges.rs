use std::{collections::VecDeque, ops::Range, sync::Arc};

use bytes::Bytes;
use rtdb_types::PhysicalObjectVersion;

use super::{DiskCache, Geometry, MAX_FETCH_BYTES, cache_closed};
use super::fetch::{Completion, Fetch};
use super::index::{Index, ReadSource};
use super::writer::Command;
use crate::{Error, IoRegion, ObjectKey, ObjectStore, ReadReservation, Result, RetainedBytes, io_region::IoAdmission};

pub(super) struct ScanObject {
    pub key: ObjectKey,
    pub remote_key: ObjectKey,
    pub length: u64,
    pub version: Option<PhysicalObjectVersion>,
    pub remote: Arc<dyn ObjectStore>,
    pub query_memory: Option<Arc<rtdb_columnar::MemoryBudget>>,
}

impl ScanObject {
    fn reader_group(&self) -> usize {
        match &self.query_memory {
            Some(memory) => Arc::as_ptr(memory) as usize,
            None => std::ptr::from_ref(self) as usize,
        }
    }
}

pub(super) struct Part {
    blocks: Range<u64>,
    source: ReadSource,
}

impl Part {
    pub fn overlaps(&self, wanted: &Range<u64>) -> bool {
        self.blocks.start < wanted.end && self.blocks.end > wanted.start
    }
}

struct Job {
    fetch: Arc<Fetch>,
    completion: Completion,
    claims: Vec<Range<u64>>,
}

impl Job {
    fn claim(&mut self, index: &mut Index, object: &ScanObject, blocks: Range<u64>) -> std::result::Result<(), usize> {
        index.claim_scan(&object.key, object.length, blocks.clone(), &self.fetch)?;
        self.claims.push(blocks);
        Ok(())
    }
}

impl DiskCache {
    pub(super) fn plan_ranges(self: &Arc<Self>, object: &Arc<ScanObject>, ranges: &[Range<u64>], admission: &IoAdmission)
        -> Result<Vec<Arc<Part>>> {
        let keeping = self.keeping.as_ref().expect("published cache read has storage");
        let geometry = keeping.shared.geometry;
        let maximum = (self.memory.limit_bytes() / 8).min(MAX_FETCH_BYTES) as u64;
        let maximum_blocks = (maximum / geometry.block_bytes).max(1);
        let mut index = keeping.shared.index.lock();
        if index.known_size(&object.key).is_some_and(|length| length != object.length) {
            return Err(Error::Remote { key: object.remote_key.to_string(), message: "cached object differs from the published length".into() });
        }
        let mut parts = Vec::new();
        for mut blocks in requested_blocks(ranges, geometry) {
            while blocks.start < blocks.end {
                let (end, source) = index.scan_part(&object.key, blocks.clone());
                let end = if matches!(source, ReadSource::Missing) { end.min(blocks.start.saturating_add(maximum_blocks)) } else { end };
                parts.push(Part { blocks: blocks.start..end, source });
                blocks.start = end;
            }
        }
        let jobs = self.claim_ranges(&mut index, object, &mut parts, geometry, maximum_blocks)?;
        if let Some(first) = ranges.iter().find(|range| !range.is_empty()) {
            let demand = geometry.covering(first);
            for part in parts.iter().filter(|part| part.overlaps(&demand)) {
                if let ReadSource::Pending(subscription) = &part.source { subscription.prioritize(); }
            }
        }
        drop(index);
        for job in jobs {
            let cache = Arc::clone(self);
            let object = Arc::clone(object);
            let admission = admission.clone();
            tokio::spawn(IoRegion::inherit_reading(async move {
                IoRegion::retaining(Arc::new(admission), cache.run_fetch(object, job, geometry)).await;
            }));
        }
        Ok(parts.into_iter().map(Arc::new).collect())
    }

    fn claim_ranges(&self, index: &mut Index, object: &ScanObject, parts: &mut [Part], geometry: Geometry, maximum_blocks: u64)
        -> Result<Vec<Job>> {
        let mut groups: Vec<(Range<u64>, Vec<usize>)> = Vec::new();
        let mut gap_blocks = 0;
        for (position, part) in parts.iter().enumerate() {
            if !matches!(part.source, ReadSource::Missing) { continue; }
            if let Some((blocks, members)) = groups.last_mut()
                && let Some(gap) = part.blocks.start.checked_sub(blocks.end)
                && gap <= 1 - gap_blocks
                && part.blocks.end - blocks.start <= maximum_blocks
                && (gap == 0 || !index.fetching_in(&object.key, blocks.end..part.blocks.start))
            {
                members.push(position);
                blocks.end = part.blocks.end;
                gap_blocks += gap;
            } else {
                groups.push((part.blocks.clone(), vec![position]));
                gap_blocks = 0;
            }
        }
        let groups = groups.into_iter().map(|(blocks, members)| {
            let charge = self.reserve(std::mem::size_of::<Fetch>().saturating_add(members.len().saturating_mul(128)).saturating_add(256))?;
            let (fetch, first, completion) = Fetch::new(blocks, charge, self.cancellation.child_token());
            Ok((fetch, first, completion, members))
        }).collect::<Result<Vec<_>>>()?;
        let mut jobs = Vec::with_capacity(groups.len());
        let registered = groups.into_iter().try_for_each(|(fetch, first, completion, members)| {
            let mut first = Some(first);
            jobs.push(Job { fetch, completion, claims: Vec::new() });
            let job = jobs.last_mut().expect("the job was added");
            let mut last_end = job.fetch.blocks.start;
            for position in members {
                let part = &mut parts[position];
                if last_end < part.blocks.start && !index.has_block(&object.key, last_end) {
                    job.claim(index, object, last_end..part.blocks.start)?;
                }
                let mut start = part.blocks.start;
                while start < part.blocks.end {
                    let end = part.blocks.end.min(start.saturating_add(geometry.extent_blocks()));
                    job.claim(index, object, start..end)?;
                    start = end;
                }
                last_end = part.blocks.end;
                let subscription = first.take().or_else(|| job.fetch.subscribe()).expect("the plan owns its fetch");
                part.source = ReadSource::Pending(subscription);
            }
            Ok(())
        });
        if let Err(requested) = registered {
            for job in jobs {
                for blocks in job.claims { index.finish_scan(&object.key, blocks.start, &job.fetch, None); }
            }
            return Err(Error::MemoryLimit { requested, limit: self.memory.limit_bytes(), retained: self.memory.used_bytes() });
        }
        Ok(jobs)
    }

    async fn run_fetch(&self, object: Arc<ScanObject>, job: Job, geometry: Geometry) {
        let range = geometry.bytes(job.fetch.blocks.clone(), object.length);
        let result = self.dispatch_fetch(&object, &job.fetch, range.clone()).await;
        let keeping = self.keeping.as_ref().expect("published cache read has storage");
        let mut index = keeping.shared.index.lock();
        let mut writes = Vec::new();
        let interested = !job.fetch.idle.is_cancelled();
        for blocks in job.claims {
            let kept = geometry.bytes(blocks.clone(), object.length);
            let bytes = result.as_ref().ok().filter(|_| interested)
                .map(|bytes| bytes.slice((kept.start - range.start) as usize..(kept.end - range.start) as usize));
            if let Some(queued) = index.finish_scan(&object.key, blocks.start, &job.fetch, bytes) {
                writes.push(queued);
            } else if interested && result.is_ok() {
                self.unkept(kept.end - kept.start);
            }
        }
        drop(index);
        for queued in writes {
            if let Err(Command::Write(queued)) = keeping.writer.send(Command::Write(queued)) {
                keeping.shared.index.lock().discard(&queued);
                self.unkept(queued.buffered.bytes.len() as u64);
            }
        }
        job.completion.finish(result);
    }

    async fn dispatch_fetch(&self, object: &ScanObject, fetch: &Arc<Fetch>, range: Range<u64>) -> Result<RetainedBytes> {
        let queued = self.fetches.acquire(object.reader_group(), Some(Arc::clone(fetch)));
        let _slot = fetch.idle.run_until_cancelled(queued).await.flatten().ok_or_else(cache_closed)?;
        if fetch.idle.is_cancelled() { return Err(cache_closed()); }
        let length = (range.end - range.start) as usize;
        let allowance = object.remote.scan_range_allocation(&object.remote_key, length)?;
        let reservation = crate::cache::reserve_read(length, allowance, |bytes| self.reserve(bytes))?;
        let read = self.cancelled(IoRegion::cancelling_reads(fetch.idle.clone(), async {
            match &object.version {
                Some(version) => object.remote.get_reserved_versioned_scan_range(
                    &object.remote_key, version, object.length, range, reservation).await,
                None => object.remote.get_reserved_scan_range_with_length(&object.remote_key, object.length, range, reservation).await,
            }
        })).await?;
        if read.len() != length {
            return Err(Error::Remote { key: object.remote_key.to_string(), message: "provider returned a different scan range length".into() });
        }
        self.fetched(length as u64);
        Ok(read)
    }

    pub(super) async fn read_scan_range(self: &Arc<Self>, object: Arc<ScanObject>, range: Range<u64>, reservation: ReadReservation,
        admission: IoAdmission, parts: Vec<Arc<Part>>) -> Result<RetainedBytes> {
        let geometry = self.keeping.as_ref().expect("published cache read has storage").shared.geometry;
        let wanted = geometry.covering(&range);
        let mut parts = VecDeque::from(parts);
        let mut output = None;
        let mut next = range.start;
        while let Some(part) = parts.pop_front() {
            let blocks = part.blocks.start.max(wanted.start)..part.blocks.end.min(wanted.end);
            let portion = geometry.bytes(blocks.clone(), object.length);
            let from = next.max(portion.start);
            let to = range.end.min(portion.end);
            if from >= to { continue; }
            let bytes = self.read_part(&object, &part.source, blocks, geometry, &admission).await?;
            let Some((start, bytes)) = bytes else {
                for replacement in self.plan_ranges(&object, &[from..to], &admission)?.into_iter().rev() {
                    parts.push_front(replacement);
                }
                continue;
            };
            if from != next { return Err(Error::Task("cache read had incomplete coverage".into())); }
            let slice = (from - start) as usize..(to - start) as usize;
            if from == range.start && to == range.end {
                if bytes.len() / 2 <= reservation.length() {
                    return reservation.finish_sharing(bytes.slice(slice));
                }
                return reservation.finish(Bytes::copy_from_slice(&bytes.as_slice()[slice]));
            }
            let output = output.get_or_insert_with(|| Vec::with_capacity(reservation.length()));
            output.extend_from_slice(&bytes.as_slice()[slice]);
            next = to;
        }
        if next != range.end { return Err(Error::Task("cache read had incomplete coverage".into())); }
        reservation.finish(Bytes::from(output.unwrap_or_default()))
    }

    async fn read_part(&self, object: &ScanObject, source: &ReadSource, blocks: Range<u64>, geometry: Geometry,
        admission: &IoAdmission) -> Result<Option<(u64, RetainedBytes)>> {
        match source {
            ReadSource::Memory { first, bytes } => Ok(Some((*first * geometry.block_bytes, bytes.share()))),
            ReadSource::Pending(fetch) => {
                let bytes = self.cancelled(fetch.read()).await?;
                Ok(Some((fetch.blocks().start * geometry.block_bytes, bytes)))
            }
            ReadSource::Legacy(watch) => {
                let mut watch = watch.clone();
                self.cancellation.run_until_cancelled(watch.changed()).await.ok_or_else(cache_closed)?.ok();
                Ok(None)
            }
            ReadSource::Disk { first, stored } => {
                let range = geometry.bytes(blocks.clone(), object.length);
                let length = (range.end - range.start) as usize;
                let charge = self.reserve(length)?;
                let offset = stored.payload_offset + (blocks.start - first) * geometry.block_bytes;
                let stored = stored.clone();
                let checksums = (blocks.start - first) as usize..(blocks.end - first) as usize;
                let key = object.key.clone();
                let first = *first;
                let shared = Arc::clone(&self.keeping.as_ref().expect("published cache read has storage").shared);
                IoRegion::run_admitted(admission.clone(), move || {
                    match stored.region.read(offset, length, geometry.block_bytes, &stored.checksums[checksums]) {
                        Ok(Some(bytes)) => Ok(Some((range.start, ReadReservation::new(length, charge).finish(Bytes::from(bytes))?))),
                        _ => {
                            shared.index.lock().discard_stored(&key, first, &stored.region);
                            Ok(None)
                        }
                    }
                }).await
            }
            ReadSource::Missing => Err(Error::Task("cache read had an unclaimed range".into())),
        }
    }
}

fn requested_blocks(ranges: &[Range<u64>], geometry: Geometry) -> Vec<Range<u64>> {
    let mut blocks: Vec<_> = ranges.iter().filter(|range| !range.is_empty()).map(|range| geometry.covering(range)).collect();
    blocks.sort_unstable_by_key(|range| range.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(blocks.len());
    for range in blocks {
        if let Some(previous) = merged.last_mut() && range.start <= previous.end {
            previous.end = previous.end.max(range.end);
        } else {
            merged.push(range);
        }
    }
    merged
}
