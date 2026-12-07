use std::{
    collections::{BTreeSet, VecDeque}, ops::Range,
    sync::{Arc, atomic::{AtomicU64, Ordering}},
    time::Duration,
};

use bytes::Bytes;
use rtdb_budget::credit::{FundedVec, try_reserve};
use rtdb_value::position::PhysicalObjectVersion;

use super::{DiskCache, Geometry, MAX_FETCH_BYTES, cache_closed};
use super::fetch::{Completion, Fetch};
use super::index::{Index, ReadSource};
use super::writer::Command;
use rtdb_store::FrameRange;
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
use crate::{IoClass, IoRegion, ReadPriority, ReadReservation, RetainedBytes, io_region::IoAdmission, object_store::ScanFetch};

#[derive(Default)]
pub(super) struct FetchCost {
    request_micros: AtomicU64,
    bytes_per_millisecond: AtomicU64,
}

impl FetchCost {
    pub(crate) fn bridge_bytes(&self) -> u64 {
        self.request_micros.load(Ordering::Relaxed)
            .saturating_mul(self.bytes_per_millisecond.load(Ordering::Relaxed)) / 1000
    }

    fn observe(&self, length: usize, elapsed: Duration) {
        let elapsed = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX).max(1);
        let (estimate, sample) = if length <= 64 << 10 {
            (&self.request_micros, elapsed.clamp(50, 200_000))
        } else {
            let request_micros = self.request_micros.load(Ordering::Relaxed);
            let throughput = (length as u64).saturating_mul(1000) / elapsed.saturating_sub(request_micros).max(100);
            (&self.bytes_per_millisecond, throughput.clamp(1024, 512 * 1024))
        };
        let mut previous = estimate.load(Ordering::Relaxed);
        loop {
            let next = if previous == 0 { sample } else { (7 * previous + sample) / 8 };
            match estimate.compare_exchange_weak(previous, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(current) => previous = current,
            }
        }
    }
}

pub(super) struct ScanObject {
    pub priority: ReadPriority,
    pub key: ObjectKey,
    pub remote_key: ObjectKey,
    pub length: u64,
    pub version: Option<PhysicalObjectVersion>,
    pub remote: super::ReadProvider,
    pub query_memory: Option<Arc<rtdb_budget::memory::MemoryBudget>>,
    pub frames: Vec<FrameRange>,
    pub exact: bool,
}

impl ScanObject {
    fn has_frames(&self) -> bool { !self.frames.is_empty() }

    fn reader_group(&self) -> usize {
        match &self.query_memory {
            Some(memory) => Arc::as_ptr(memory) as usize,
            None => std::ptr::from_ref(self) as usize,
        }
    }
}

pub(super) struct Part {
    range: Range<u64>,
    source: ReadSource,
}

impl Part {
    pub fn overlaps(&self, wanted: &Range<u64>) -> bool {
        self.range.start < wanted.end && self.range.end > wanted.start
    }
}

struct Job {
    fetch: Arc<Fetch>,
    completion: Completion,
    claims: FundedVec<Range<u64>>,
}

impl Job {
    fn claim(&mut self, index: &mut Index, object: &ScanObject, range: Range<u64>, boundaries: &BTreeSet<u64>) -> std::result::Result<(), usize> {
        let mut start = range.start;
        for end in boundaries.range((std::ops::Bound::Excluded(range.start), std::ops::Bound::Excluded(range.end)))
            .copied().chain(std::iter::once(range.end))
        {
            // Admit the rollback record before installing the claim in the index.
            try_reserve(&mut self.claims, 1).map_err(|_| std::mem::size_of::<Range<u64>>())?;
            index.claim_scan(&object.key, object.length, start..end, &self.fetch)?;
            self.claims.push(start..end);
            start = end;
        }
        Ok(())
    }
}

struct VerifyFrames {
    key: ObjectKey,
    frames: VecDeque<FrameRange>,
    pending: Vec<(Range<u64>, RetainedBytes)>,
    completion: Completion,
}

impl VerifyFrames {
    fn receive(&mut self, range: Range<u64>, bytes: RetainedBytes) -> Result<()> {
        let Some(frame) = self.frames.front().filter(|frame| frame.range.start < range.end) else {
            return self.completion.publish(range, bytes);
        };
        if range.start < frame.range.start || range.end > frame.range.end {
            return Err(Error::Task("Provider chunk crosses a published frame boundary".into()));
        }
        let is_complete = range.end == frame.range.end;
        self.pending.push((range, bytes));
        if is_complete {
            let actual = rtdb_columnar::frame_digest::frame_digest(self.pending.iter().map(|(_, bytes)| bytes.as_slice()));
            if actual != frame.digest {
                return Err(Error::Remote { key: self.key.to_string(), message: "Arrow frame differs from its published digest".into() });
            }
            self.frames.pop_front();
            for (range, bytes) in self.pending.drain(..) { self.completion.publish(range, bytes)?; }
        }
        Ok(())
    }

    /// Publishes `bytes`, the whole of `range`, in chunks ending at `ends`, when the published frames cover the range
    /// exactly and every one matches its digest; otherwise publishes nothing.
    fn accept_whole(&mut self, range: &Range<u64>, ends: &[u64], bytes: &RetainedBytes) -> Result<bool> {
        let mut next = range.start;
        for frame in &self.frames {
            if frame.range.start != next { return Ok(false); }
            let within = (frame.range.start - range.start) as usize..(frame.range.end - range.start) as usize;
            if rtdb_columnar::frame_digest::frame_digest([&bytes.as_slice()[within]]) != frame.digest { return Ok(false); }
            next = frame.range.end;
        }
        if next != range.end || self.frames.is_empty() { return Ok(false); }
        self.frames.clear();
        let mut start = range.start;
        for &end in ends {
            self.completion.publish(start..end, bytes.slice((start - range.start) as usize..(end - range.start) as usize))?;
            start = end;
        }
        Ok(true)
    }
}

impl DiskCache {
    pub(super) fn plan_ranges(self: &Arc<Self>, object: &Arc<ScanObject>, ranges: &[Range<u64>], admission: &IoAdmission)
        -> Result<Vec<Arc<Part>>> {
        let keeping = self.keeping.as_ref().expect("published cache read has storage");
        let geometry = keeping.shared.geometry;
        let maximum = (self.memory.limit_bytes() / 8).min(MAX_FETCH_BYTES) as u64;
        let maximum_bytes = if object.has_frames() { maximum.max(geometry.block_bytes) }
            else { (maximum / geometry.block_bytes).max(1) * geometry.block_bytes };
        let mut index = keeping.shared.index.lock();
        if index.known_size(&object.key).is_some_and(|length| length != object.length) {
            return Err(Error::Remote { key: object.remote_key.to_string(), message: "cached object differs from the published length".into() });
        }
        let mut parts = Vec::new();
        for mut requested in requested_ranges(ranges, geometry, object) {
            while requested.start < requested.end {
                let (end, source) = index.scan_part(&object.key, requested.clone(), object.priority);
                let end = if matches!(source, ReadSource::Missing) { end.min(requested.start.saturating_add(maximum_bytes)) } else { end };
                parts.push(Part { range: requested.start..end, source });
                requested.start = end;
            }
        }
        let boundaries: BTreeSet<_> = ranges.iter().filter(|_| object.has_frames()).flat_map(|range| [range.start, range.end]).collect();
        let jobs = self.claim_ranges(&mut index, object, &mut parts, geometry, maximum_bytes, &boundaries)?;
        if let Some(first) = ranges.iter().find(|range| !range.is_empty()) {
            let demand = first.clone();
            for part in parts.iter().filter(|part| part.overlaps(&demand)) {
                if let ReadSource::Pending(subscription) = &part.source { subscription.prioritize(); }
            }
        }
        drop(index);
        self.fetches.dispatch();
        for job in jobs {
            let cache = Arc::clone(self);
            let object = Arc::clone(object);
            let admission = admission.clone();
            tokio::spawn(IoRegion::inherit_reading(async move {
                IoRegion::retaining(Arc::new(admission), cache.run_fetch(object, job)).await;
            }));
        }
        Ok(parts.into_iter().map(Arc::new).collect())
    }

    fn claim_ranges(&self, index: &mut Index, object: &ScanObject, parts: &mut [Part], geometry: Geometry, maximum_bytes: u64, boundaries: &BTreeSet<u64>)
        -> Result<Vec<Job>> {
        let mut groups: Vec<(Range<u64>, u64, Vec<usize>)> = Vec::new();
        let bridge_limit = self.fetch_cost.bridge_bytes();
        for (position, part) in parts.iter().enumerate() {
            if !matches!(part.source, ReadSource::Missing) { continue; }
            let needed = part.range.end - part.range.start;
            if let Some((wire, covered, members)) = groups.last_mut()
                && let Some(gap) = part.range.start.checked_sub(wire.end)
                && part.range.end - wire.start <= maximum_bytes
                && gap <= bridge_limit
                && (part.range.end - wire.start) - (*covered + needed) <= (*covered + needed) / 4
                && (gap == 0 || !index.fetching_in(&object.key, wire.end..part.range.start))
            {
                members.push(position);
                wire.end = part.range.end;
                *covered += needed;
            } else {
                groups.push((part.range.clone(), needed, vec![position]));
            }
        }
        let groups = groups.into_iter().map(|(wire, _, members)| {
            let charge = self.reserve(Fetch::state_bytes())?;
            let (fetch, first, completion) = Fetch::new(wire, charge, self.cancellation.child_token(), object.priority);
            Ok((fetch, first, completion, members))
        }).collect::<Result<Vec<_>>>()?;
        let mut jobs = Vec::with_capacity(groups.len());
        let registered = groups.into_iter().try_for_each(|(fetch, first, completion, members)| {
            let mut first = Some(first);
            let claims = FundedVec::new_in(fetch.allocator());
            jobs.push(Job { fetch, completion, claims });
            let job = jobs.last_mut().expect("the job was added");
            let mut last_end = job.fetch.range.start;
            for position in members {
                let part = &mut parts[position];
                while last_end < part.range.start {
                    let (end, present) = index.coverage_at(&object.key, last_end..part.range.start);
                    let end = end.min(last_end.saturating_add(geometry.extent_bytes));
                    if !present { job.claim(index, object, last_end..end, boundaries)?; }
                    last_end = end;
                }
                let mut start = part.range.start;
                while start < part.range.end {
                    let end = part.range.end.min(start.saturating_add(geometry.extent_bytes));
                    job.claim(index, object, start..end, boundaries)?;
                    start = end;
                }
                last_end = part.range.end;
                let subscription = first.take().or_else(|| job.fetch.subscribe(object.priority)).expect("the plan owns its fetch");
                part.source = ReadSource::Pending(subscription);
            }
            Ok(())
        });
        if let Err(requested) = registered {
            for job in jobs {
                for claim in job.claims { index.finish_scan(&object.key, claim.start, &job.fetch, None); }
            }
            return Err(Error::MemoryLimit { requested, limit: self.memory.limit_bytes(), retained: self.memory.used_bytes() });
        }
        Ok(jobs)
    }

    async fn run_fetch(&self, object: Arc<ScanObject>, job: Job) {
        let range = job.fetch.range.clone();
        let mut frames: Vec<_> = object.frames.iter()
            .filter(|frame| range.start <= frame.range.start && frame.range.end <= range.end).cloned().collect();
        frames.sort_by_key(|frame| frame.range.start);
        frames.dedup_by(|left, right| left.range == right.range && left.digest == right.digest);
        let ends = if object.has_frames() {
            job.claims.iter().flat_map(|claim| [claim.start, claim.end])
                .chain(frames.iter().flat_map(|frame| [frame.range.start, frame.range.end]))
                .filter(|end| *end > range.start).collect::<BTreeSet<_>>().into_iter().collect()
        } else {
            vec![range.end]
        };
        use rtdb_observe::storage_trace::{self, PointStorageRead};
        let sample = storage_trace::trace()
            .filter(|trace| object.priority == ReadPriority::Interactive && trace.point_enabled())
            .map(|trace| (trace, trace.point_now_ns(), range.start));
        let response_end = range.end;
        let verifier = VerifyFrames {
            key: object.remote_key.clone(), frames: frames.into(), pending: Vec::new(), completion: job.completion.clone(),
        };
        let result = self.dispatch_fetch(&object, &job.fetch, range, ends, verifier).await;
        let keeping = self.keeping.as_ref().expect("published cache read has storage");
        let mut index = keeping.shared.index.lock();
        let mut writes = Vec::new();
        for kept in job.claims {
            let bytes = (kept.end < response_end || result.is_ok()).then(|| job.fetch.covered(kept.clone())).flatten();
            let received = bytes.is_some();
            if let Some(queued) = index.finish_scan(&object.key, kept.start, &job.fetch, bytes) {
                writes.push(queued);
            } else if received {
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
        let ended_ns = sample.map(|(trace, _, _)| trace.point_now_ns());
        job.completion.finish(result);
        if let (Some((trace, started_ns, range_start)), Some(ended_ns)) = (sample, ended_ns) {
            use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
            let object = BuildHasherDefault::<DefaultHasher>::new().hash_one(object.key.as_str());
            trace.point_read(PointStorageRead { object, range_start, range_end: response_end, started_ns, ended_ns });
        }
    }

    async fn dispatch_fetch(
        &self, object: &ScanObject, fetch: &Arc<Fetch>, range: Range<u64>, ends: Vec<u64>, mut verifier: VerifyFrames,
    ) -> Result<()> {
        let length = (range.end - range.start) as usize;
        if self.served_by_peer(object, fetch, &range, &ends, &mut verifier).await? { return Ok(()); }
        let provider_admits = object.remote.admission == super::TransferAdmission::Provider;
        let queued = rtdb_observe::storage_trace::trace()
            .filter(|trace| !provider_admits && trace.authority_enabled())
            .map(|trace| (trace, self.clock.steady_now()));
        let permit = if provider_admits {
            None
        } else {
            let queued = self.fetches.acquire(object.reader_group(), length, Some(Arc::clone(fetch)));
            Some(fetch.idle.run_until_cancelled(queued).await.ok_or_else(cache_closed)??)
        };
        if fetch.idle.is_cancelled() { return Err(cache_closed()); }
        if let Some((trace, queued_at)) = queued {
            let elapsed_ns = self.clock.steady_now().saturating_duration_since(queued_at).as_nanos() as u64;
            let end_ns = self.clock.wall_now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos() as u64;
            trace.provider_queue(object.remote_key.as_str(), length, elapsed_ns, end_ns);
        }
        let allowance = object.remote.store.scan_range_allocation(&object.remote_key, length)?;
        let reservation = crate::object_store::reserve_read(length, allowance, |bytes| self.reserve(bytes))?;
        let started = self.clock.steady_now();
        let request = ScanFetch {
            key: object.remote_key.clone(), length: object.length, version: object.version.clone(), range, ends, reservation,
        };
        let work = object.remote.store.get_reserved_scan_chunks(request, Box::new(move |range, bytes| verifier.receive(range, bytes)));
        let work = IoRegion::cancelling_reads(fetch.idle.clone(), work);
        match permit {
            Some(permit) => self.cancelled(IoRegion::retaining(Arc::new(permit), work)).await?,
            None => {
                let class = if fetch.is_interactive() && fetch.is_demand() { IoClass::Foreground } else { IoClass::Background };
                self.cancelled(IoRegion::in_class(class, work)).await?;
            }
        }
        self.fetch_cost.observe(length, self.clock.steady_now().saturating_duration_since(started));
        self.fetched(length as u64);
        Ok(())
    }

    /// Whether the preferred zone peer answered `range` with bytes matching every published frame, which are then
    /// published as a provider's would be. A refusal, error, timeout, miss or mismatch leaves the range to the provider.
    async fn served_by_peer(&self, object: &ScanObject, fetch: &Arc<Fetch>, range: &Range<u64>, ends: &[u64], verifier: &mut VerifyFrames)
        -> Result<bool> {
        let Some(peers) = self.peers.get() else { return Ok(false) };
        if !object.has_frames() { return Ok(false); }
        let Some(answer) = fetch.idle.run_until_cancelled(peers.fetch(&object.key, range.clone())).await.flatten() else { return Ok(false) };
        let length = answer.bytes.len();
        let bytes = ReadReservation::new(length, self.reserve(length)?).finish(answer.bytes.clone())?;
        drop(answer);
        if verifier.accept_whole(range, ends, &bytes)? { return Ok(true); }
        tracing::warn!(target: "rtdb_cache::disk_cache::ranges", "A zone peer answered {} bytes {}..{} that differ from their published digests; reading the provider",
            object.key, range.start, range.end);
        Ok(false)
    }

    pub(super) async fn read_scan_range(self: &Arc<Self>, object: Arc<ScanObject>, range: Range<u64>, reservation: ReadReservation,
        admission: IoAdmission, parts: Vec<Arc<Part>>) -> Result<RetainedBytes> {
        let geometry = self.keeping.as_ref().expect("published cache read has storage").shared.geometry;
        let mut parts = VecDeque::from(parts);
        let mut output = None;
        let mut next = range.start;
        while let Some(part) = parts.pop_front() {
            let from = next.max(part.range.start);
            let to = range.end.min(part.range.end);
            if from >= to { continue; }
            let bytes = self.read_part(&object, &part.source, from..to, geometry, &admission).await?;
            let Some((start, bytes)) = bytes else {
                for replacement in self.plan_ranges(&object, &[from..to], &admission)?.into_iter().rev() {
                    parts.push_front(replacement);
                }
                continue;
            };
            if from != next { return Err(Error::Task("cache read had incomplete coverage".into())); }
            let available_end = to.min(start + bytes.len() as u64);
            if available_end < to { parts.push_front(part); }
            let to = available_end;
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

    async fn read_part(&self, object: &ScanObject, source: &ReadSource, wanted: Range<u64>, geometry: Geometry,
        admission: &IoAdmission) -> Result<Option<(u64, RetainedBytes)>> {
        match source {
            ReadSource::Memory { first, bytes } => Ok(Some((*first, bytes.share()))),
            ReadSource::Pending(fetch) => {
                Ok(Some(self.cancelled(fetch.read_at(wanted.start)).await?))
            }
            ReadSource::Legacy(watch) => {
                let mut watch = watch.clone();
                self.cancellation.run_until_cancelled(watch.changed()).await.ok_or_else(cache_closed)?.ok();
                Ok(None)
            }
            ReadSource::Disk { first, end, stored } => {
                let range = geometry.checksum_window(*first..*end, wanted);
                let length = (range.end - range.start) as usize;
                let charge = self.reserve(length)?;
                let offset = stored.payload_offset + range.start - first;
                let stored = stored.clone();
                let block_bytes = geometry.block_bytes;
                let checksums = ((range.start - first) / block_bytes) as usize..(range.end - first).div_ceil(block_bytes) as usize;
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

fn requested_ranges(ranges: &[Range<u64>], geometry: Geometry, object: &ScanObject) -> Vec<Range<u64>> {
    let mut requested: Vec<_> = ranges.iter().filter(|range| !range.is_empty()).map(|range| {
        if object.exact || object.has_frames() { range.clone() } else { geometry.align(range, object.length) }
    }).collect();
    requested.sort_unstable_by_key(|range| range.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(requested.len());
    for range in requested {
        if let Some(previous) = merged.last_mut() && range.start <= previous.end {
            previous.end = previous.end.max(range.end);
        } else {
            merged.push(range);
        }
    }
    merged
}
