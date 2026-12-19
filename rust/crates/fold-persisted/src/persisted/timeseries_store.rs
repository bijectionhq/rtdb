//! Persisted native columnar time-series blocks (`TimeSeriesBlock`) backed by `BufferPool`,
//! `MemoryBudget`, and O(1) [`PageZoneMap`] pruning.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use arrow_array::RecordBatch;
use parking_lot::RwLock;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{
    timeseries::{RetractionBitmap, TimeSeriesBlock, TimeSeriesValue},
    zone_map::{
        PageZoneMap, ZoneMapDecision, ZoneMapFilter, ZoneMapQuery, derive_zone_map_salt,
    },
};
use rtdb_layout::FIXED;
use rtdb_unit_store::{cache::BufferPool, unit_name::UnitName};
use rtdb_value::{error::Result, id::TableRef};

use super::page_reader::ZoneMapPruningStats;

/// Metadata for one immutable persisted [`TimeSeriesBlock`] object plus its in-memory retraction overlay.
#[derive(Clone, Debug)]
pub struct PersistedTimeSeriesBlock {
    pub key: ObjectKey,
    pub encoded_bytes: u64,
    pub row_count: usize,
    pub zone_map_salt: [u8; 32],
    pub zone_map: PageZoneMap,
    /// Overlay retractions merged via O(W) bitwise OR without rewriting the immutable persisted block.
    pub overlay_retractions: RetractionBitmap,
}

impl PersistedTimeSeriesBlock {
    pub fn may_match(&self, filter: &ZoneMapFilter<'_>) -> bool {
        self.zone_map.may_match(Some(&self.zone_map_salt), filter)
    }

    /// The inclusive last instant has no representable exclusive successor.
    /// A saturated page end can cover either of the last two instants.
    fn decision_for_span(&self, first: i64, last: i64, filter: &ZoneMapFilter<'_>) -> ZoneMapDecision {
        let map = &self.zone_map;
        if map.is_empty() {
            return ZoneMapDecision::SkipEmpty;
        }
        if map.min_valid_from > last || (map.max_valid_to != i64::MAX && map.max_valid_to <= first) {
            return ZoneMapDecision::SkipValidTime;
        }
        map.evaluate(Some(&self.zone_map_salt), filter)
    }

    fn decision_for_span_query(&self, first: i64, last: i64, query: &ZoneMapQuery) -> ZoneMapDecision {
        let map = &self.zone_map;
        if map.is_empty() {
            return ZoneMapDecision::SkipEmpty;
        }
        if map.min_valid_from > last || (map.max_valid_to != i64::MAX && map.max_valid_to <= first) {
            return ZoneMapDecision::SkipValidTime;
        }
        query.evaluate_page(map, &self.zone_map_salt)
    }

    pub async fn load(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(TimeSeriesBlock, Arc<MemoryReservation>)> {
        storage.record_batch_requested();
        let lease = storage
            .scan_known_range(&self.key, self.encoded_bytes, 0..self.encoded_bytes, memory)
            .await?;
        let mut block = TimeSeriesBlock::decode(lease.as_slice())?;
        let reservation = memory.reserve(block.estimated_memory_bytes())?;
        if self.overlay_retractions.retracted_count() > 0 {
            block.merge_retractions(&self.overlay_retractions)?;
        }
        Ok((block, reservation))
    }
}

/// Collection of persisted [`TimeSeriesBlock`] pages with O(1) zone-map pruning and bitmap retraction overlays.
#[derive(Clone, Debug, Default)]
pub struct PersistedTimeSeriesStore {
    blocks: Vec<PersistedTimeSeriesBlock>,
}

impl PersistedTimeSeriesStore {
    pub fn new() -> Self {
        Self { blocks: Vec::new() }
    }

    pub fn blocks(&self) -> &[PersistedTimeSeriesBlock] {
        &self.blocks
    }

    /// Encodes and persists one [`TimeSeriesBlock`] into `storage`, recording its salted [`PageZoneMap`].
    /// Returns the encoded byte length written to `storage`.
    pub async fn persist_block(
        &mut self,
        storage: &Arc<BufferPool>,
        key: ObjectKey,
        block: &TimeSeriesBlock,
        unit_salt: &[u8; 32],
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<usize> {
        let encoded = block.encode()?;
        let len = encoded.len();
        let unit = UnitName::new(key.clone())?;
        storage.object_store().put_unit(&unit, &FIXED, encoded.into()).await?;
        let zone_map_salt = derive_zone_map_salt(unit_salt);
        let zone_map = block.to_zone_map(&zone_map_salt, labels, units);
        self.blocks.push(PersistedTimeSeriesBlock {
            key,
            encoded_bytes: len as u64,
            row_count: block.len(),
            zone_map_salt,
            zone_map,
            overlay_retractions: block.retractions().clone(),
        });
        Ok(len)
    }

    /// Point lookup at timestamp `t`, skipping blocks ruled out by `PageZoneMap` BEFORE fetching or decoding.
    pub async fn point_at(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t: i64,
        filter: &ZoneMapFilter<'_>,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Option<TimeSeriesValue>> {
        if filter.valid_range.is_some_and(|range| t < range.from || t >= range.to) {
            return Ok(None);
        }
        for entry in self.blocks.iter().rev() {
            let decision = entry.decision_for_span(t, t, filter);
            if let Some(s) = stats.as_deref_mut() {
                s.record_decision(decision);
            }
            if !decision.may_match() {
                continue;
            }
            if let Some(s) = stats.as_deref_mut() {
                s.record_decoded();
            }
            let (block, _charge) = entry.load(storage, memory).await?;
            if let Some(row) = block.point_entry_at(t) {
                return Ok(row.map(|value| value.to_owned()));
            }
        }
        Ok(None)
    }

    /// Inclusive range scan `[t0, t1]` across persisted blocks, pruning non-overlapping / unreadable
    /// blocks via `PageZoneMap` BEFORE fetching or decoding.
    pub async fn range_scan(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t0: i64,
        t1: i64,
        filter: &ZoneMapFilter<'_>,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<(i64, Option<TimeSeriesValue>)>> {
        let (t0, t1) = match filter.valid_range {
            Some(range) if range.from >= range.to => return Ok(Vec::new()),
            Some(range) => (t0.max(range.from), t1.min(range.to - 1)),
            None => (t0, t1),
        };
        if t0 > t1 {
            return Ok(Vec::new());
        }

        let mut results = Vec::new();
        for entry in &self.blocks {
            let decision = entry.decision_for_span(t0, t1, filter);
            if let Some(s) = stats.as_deref_mut() {
                s.record_decision(decision);
            }
            if !decision.may_match() {
                continue;
            }
            if let Some(s) = stats.as_deref_mut() {
                s.record_decoded();
            }
            let (block, _charge) = entry.load(storage, memory).await?;
            for (ts, val) in block.range_scan(t0, t1) {
                results.push((ts, val.map(|v| v.to_owned())));
            }
        }
        results.sort_by_key(|(ts, _)| *ts);
        Ok(results)
    }

    /// Retracts a batch of timestamps across all intersecting blocks via O(W) [`RetractionBitmap::merge_or`].
    pub async fn retract_batch(
        &mut self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        timestamps: &[i64],
    ) -> Result<usize> {
        let Some((&min_ts, &max_ts)) = timestamps.iter().min().zip(timestamps.iter().max()) else {
            return Ok(0);
        };
        let mut total_retracted = 0usize;
        for entry in &mut self.blocks {
            if !entry.decision_for_span(min_ts, max_ts, &ZoneMapFilter::unrestricted()).may_match() {
                continue;
            }
            let (block, _charge) = entry.load(storage, memory).await?;
            let mask = block.build_retraction_mask(timestamps);
            total_retracted += entry.overlay_retractions.merge_or(&mask)?;
        }
        Ok(total_retracted)
    }

    /// Retracts all timestamps in inclusive `[t0, t1]` across intersecting blocks via bitmap overlays.
    pub async fn retract_range(
        &mut self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t0: i64,
        t1: i64,
    ) -> Result<usize> {
        if t0 > t1 {
            return Ok(0);
        }
        let mut total_retracted = 0usize;
        for entry in &mut self.blocks {
            if !entry.decision_for_span(t0, t1, &ZoneMapFilter::unrestricted()).may_match() {
                continue;
            }
            let (block, _charge) = entry.load(storage, memory).await?;
            let ts = block.timestamps();
            let lo = ts.partition_point(|&t| t < t0);
            let hi = lo + ts[lo..].partition_point(|&t| t <= t1);
            total_retracted += entry.overlay_retractions.retract_index_range(lo, hi);
        }
        Ok(total_retracted)
    }

    /// Persists an Arrow [`RecordBatch`] into a native `RTDBTS01` [`TimeSeriesBlock`].
    #[allow(clippy::too_many_arguments)]
    pub async fn persist_record_batch(
        &mut self,
        storage: &Arc<BufferPool>,
        key: ObjectKey,
        batch: &RecordBatch,
        ts_col: &str,
        value_col: &str,
        unit_salt: &[u8; 32],
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<usize> {
        let block = TimeSeriesBlock::from_record_batch(batch, ts_col, value_col)?;
        self.persist_block(storage, key, &block, unit_salt, labels, units).await
    }

    /// Salt-independent [`ZoneMapQuery`] point lookup at timestamp `t`.
    /// Safely prunes across blocks with independent per-block salts BEFORE fetching or decoding.
    pub async fn point_at_query(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t: i64,
        query: &ZoneMapQuery,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Option<TimeSeriesValue>> {
        if query.valid_range.is_some_and(|range| t < range.from || t >= range.to) {
            return Ok(None);
        }
        for entry in self.blocks.iter().rev() {
            let decision = entry.decision_for_span_query(t, t, query);
            if let Some(s) = stats.as_deref_mut() {
                s.record_decision(decision);
            }
            if !decision.may_match() {
                continue;
            }
            if let Some(s) = stats.as_deref_mut() {
                s.record_decoded();
            }
            let (block, _charge) = entry.load(storage, memory).await?;
            if let Some(row) = block.point_entry_at(t) {
                return Ok(row.map(|value| value.to_owned()));
            }
        }
        Ok(None)
    }

    /// Salt-independent [`ZoneMapQuery`] inclusive range scan `[t0, t1]`, pruning non-matching
    /// blocks via per-block `PageZoneMap`s BEFORE fetching or decoding.
    pub async fn range_scan_query(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t0: i64,
        t1: i64,
        query: &ZoneMapQuery,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<(i64, Option<TimeSeriesValue>)>> {
        let (t0, t1) = match query.valid_range {
            Some(range) if range.from >= range.to => return Ok(Vec::new()),
            Some(range) => (t0.max(range.from), t1.min(range.to - 1)),
            None => (t0, t1),
        };
        if t0 > t1 {
            return Ok(Vec::new());
        }
        let mut results = Vec::new();
        for entry in &self.blocks {
            let decision = entry.decision_for_span_query(t0, t1, query);
            if let Some(s) = stats.as_deref_mut() {
                s.record_decision(decision);
            }
            if !decision.may_match() {
                continue;
            }
            if let Some(s) = stats.as_deref_mut() {
                s.record_decoded();
            }
            let (block, _charge) = entry.load(storage, memory).await?;
            for (ts, val) in block.range_scan(t0, t1) {
                results.push((ts, val.map(|v| v.to_owned())));
            }
        }
        results.sort_by_key(|(ts, _)| *ts);
        Ok(results)
    }

    /// Exports live (non-retracted) rows matching inclusive `[t0, t1]` and `query` as Arrow [`RecordBatch`]es.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_record_batches(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t0: i64,
        t1: i64,
        value_col_name: &str,
        query: &ZoneMapQuery,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<RecordBatch>> {
        let (t0, t1) = match query.valid_range {
            Some(range) if range.from >= range.to => return Ok(Vec::new()),
            Some(range) => (t0.max(range.from), t1.min(range.to - 1)),
            None => (t0, t1),
        };
        if t0 > t1 {
            return Ok(Vec::new());
        }
        let mut batches = Vec::new();
        for entry in &self.blocks {
            let decision = entry.decision_for_span_query(t0, t1, query);
            if let Some(s) = stats.as_deref_mut() {
                s.record_decision(decision);
            }
            if !decision.may_match() {
                continue;
            }
            if let Some(s) = stats.as_deref_mut() {
                s.record_decoded();
            }
            let (block, _charge) = entry.load(storage, memory).await?;
            let batch = block.to_record_batch_range(t0, t1, value_col_name)?;
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
        Ok(batches)
    }
}

/// Identifies one `valid: "instant"` series within a table and place.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InstantSeriesKey {
    pub table: TableRef,
    pub place: Vec<u8>,
    pub series_id: Vec<u8>,
}

impl InstantSeriesKey {
    pub fn new(table: TableRef, place: impl Into<Vec<u8>>, series_id: impl Into<Vec<u8>>) -> Self {
        Self { table, place: place.into(), series_id: series_id.into() }
    }
}

/// Summary statistics for one persisted `valid: "instant"` series.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InstantSeriesStats {
    pub blocks: usize,
    pub total_rows: usize,
    pub retracted_rows: usize,
    pub live_rows: usize,
    pub encoded_bytes: u64,
}

/// Passive Object registry routing `valid: "instant"` series writes, zone-map-pruned scans,
/// and zero-marker-row-fan-out `RetractionBitmap` OR-overlay batch retractions onto `RTDBTS01` blocks.
#[derive(Debug, Default)]
pub struct InstantSeriesCatalog {
    registered_tables: RwLock<BTreeSet<TableRef>>,
    series: RwLock<BTreeMap<InstantSeriesKey, PersistedTimeSeriesStore>>,
    next_seq: AtomicU64,
}

impl InstantSeriesCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks `table` as a native `valid: "instant"` time-series table.
    pub fn register_table(&self, table: TableRef) {
        self.registered_tables.write().insert(table);
    }

    /// Returns whether `table` is registered as an instant-series table.
    pub fn is_instant_series_table(&self, table: &TableRef) -> bool {
        self.registered_tables.read().contains(table)
    }

    /// Returns current block/row/retraction statistics for `key`, if any blocks have been persisted.
    pub fn series_stats(&self, key: &InstantSeriesKey) -> Option<InstantSeriesStats> {
        let guard = self.series.read();
        let store = guard.get(key)?;
        let mut stats = InstantSeriesStats::default();
        for block in store.blocks() {
            stats.blocks += 1;
            stats.total_rows += block.row_count;
            stats.retracted_rows += block.overlay_retractions.retracted_count();
            stats.encoded_bytes += block.encoded_bytes;
        }
        stats.live_rows = stats.total_rows.saturating_sub(stats.retracted_rows);
        Some(stats)
    }

    /// Encodes and persists one [`TimeSeriesBlock`] into `storage` under a fresh per-block salt and
    /// object key, recording its salted [`PageZoneMap`]. Never holds a lock across `.await`.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_block(
        &self,
        storage: &Arc<BufferPool>,
        key: InstantSeriesKey,
        block: &TimeSeriesBlock,
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<usize> {
        let mut unit_salt = [0u8; 32];
        unit_salt[..16].copy_from_slice(&rtdb_effects::entropy::random_uuid_bytes());
        unit_salt[16..].copy_from_slice(&rtdb_effects::entropy::random_uuid_bytes());
        self.write_block_with_salt(storage, key, block, &unit_salt, labels, units).await
    }

    /// Encodes and persists one [`TimeSeriesBlock`] into `storage` under an explicit run-level
    /// erasure-puncturable `unit_salt`, recording its salted [`PageZoneMap`]. Never holds a lock across `.await`.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_block_with_salt(
        &self,
        storage: &Arc<BufferPool>,
        key: InstantSeriesKey,
        block: &TimeSeriesBlock,
        unit_salt: &[u8; 32],
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<usize> {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let obj_key = ObjectKey::new(&format!("~objects/ts/{}/{seq:016x}", uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()).simple()))?;

        let encoded = block.encode()?;
        let len = encoded.len();
        let unit = UnitName::new(obj_key.clone())?;
        storage.object_store().put_unit(&unit, &FIXED, encoded.into()).await?;

        let zone_map_salt = derive_zone_map_salt(unit_salt);
        let effective_labels: Vec<&[u8]> = if !labels.is_empty() {
            labels.to_vec()
        } else if !key.place.is_empty() {
            vec![key.place.as_slice()]
        } else {
            Vec::new()
        };
        let zone_map = block.to_zone_map(&zone_map_salt, &effective_labels, units);
        let entry = PersistedTimeSeriesBlock {
            key: obj_key,
            encoded_bytes: len as u64,
            row_count: block.len(),
            zone_map_salt,
            zone_map,
            overlay_retractions: block.retractions().clone(),
        };

        self.registered_tables.write().insert(key.table.clone());
        self.series.write().entry(key).or_default().blocks.push(entry);
        Ok(len)
    }

    /// Encodes and persists an Arrow [`RecordBatch`] directly into a native `RTDBTS01` block.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_record_batch(
        &self,
        storage: &Arc<BufferPool>,
        key: InstantSeriesKey,
        batch: &RecordBatch,
        ts_col: &str,
        value_col: &str,
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<usize> {
        let block = TimeSeriesBlock::from_record_batch(batch, ts_col, value_col)?;
        self.write_block(storage, key, &block, labels, units).await
    }

    /// Encodes and persists an Arrow [`RecordBatch`] directly into a native `RTDBTS01` block under
    /// an explicit `unit_salt`.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_record_batch_with_salt(
        &self,
        storage: &Arc<BufferPool>,
        key: InstantSeriesKey,
        batch: &RecordBatch,
        ts_col: &str,
        value_col: &str,
        unit_salt: &[u8; 32],
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<usize> {
        let block = TimeSeriesBlock::from_record_batch(batch, ts_col, value_col)?;
        self.write_block_with_salt(storage, key, &block, unit_salt, labels, units).await
    }

    /// O(log N) point lookup at timestamp `t` with O(1) per-block zone-map pruning.
    pub async fn point_at(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        t: i64,
        query: &ZoneMapQuery,
        stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Option<TimeSeriesValue>> {
        let snapshot = {
            let guard = self.series.read();
            guard.get(key).cloned()
        };
        let Some(store) = snapshot else {
            return Ok(None);
        };
        store.point_at_query(storage, memory, t, query, stats).await
    }

    /// Inclusive range scan `[t0, t1]` with O(1) per-block zone-map pruning.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        t0: i64,
        t1: i64,
        query: &ZoneMapQuery,
        stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<(i64, Option<TimeSeriesValue>)>> {
        let snapshot = {
            let guard = self.series.read();
            guard.get(key).cloned()
        };
        let Some(store) = snapshot else {
            return Ok(Vec::new());
        };
        store.range_scan_query(storage, memory, t0, t1, query, stats).await
    }

    /// Inclusive range scan `[t0, t1]` returning live Arrow [`RecordBatch`]es directly.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_record_batches(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        t0: i64,
        t1: i64,
        value_col_name: &str,
        query: &ZoneMapQuery,
        stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<RecordBatch>> {
        let snapshot = {
            let guard = self.series.read();
            guard.get(key).cloned()
        };
        let Some(store) = snapshot else {
            return Ok(Vec::new());
        };
        store
            .range_scan_record_batches(storage, memory, t0, t1, value_col_name, query, stats)
            .await
    }

    /// Batch-retracts `timestamps` across intersecting blocks via O(W) [`RetractionBitmap::merge_or`]
    /// overlays with zero per-point marker-row fan-out and without holding locks across `.await`.
    pub async fn retract_batch(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        timestamps: &[i64],
    ) -> Result<usize> {
        let Some((&min_ts, &max_ts)) = timestamps.iter().min().zip(timestamps.iter().max()) else {
            return Ok(0);
        };
        let candidates: Vec<(usize, PersistedTimeSeriesBlock)> = {
            let guard = self.series.read();
            let Some(store) = guard.get(key) else {
                return Ok(0);
            };
            store
                .blocks
                .iter()
                .enumerate()
                .filter(|(_, entry)| {
                    entry
                        .decision_for_span(min_ts, max_ts, &ZoneMapFilter::unrestricted())
                        .may_match()
                })
                .map(|(idx, entry)| (idx, entry.clone()))
                .collect()
        };
        let mut masks = Vec::with_capacity(candidates.len());
        for (idx, entry) in candidates {
            let (block, _charge) = entry.load(storage, memory).await?;
            let mask = block.build_retraction_mask(timestamps);
            masks.push((idx, mask));
        }
        let mut total_retracted = 0usize;
        let mut guard = self.series.write();
        if let Some(store) = guard.get_mut(key) {
            for (idx, mask) in masks {
                if let Some(entry) = store.blocks.get_mut(idx) {
                    total_retracted += entry.overlay_retractions.merge_or(&mask)?;
                }
            }
        }
        Ok(total_retracted)
    }

    /// Range-retracts all timestamps in inclusive `[t0, t1]` via bitmap overlays.
    pub async fn retract_range(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        t0: i64,
        t1: i64,
    ) -> Result<usize> {
        if t0 > t1 {
            return Ok(0);
        }
        let candidates: Vec<(usize, PersistedTimeSeriesBlock)> = {
            let guard = self.series.read();
            let Some(store) = guard.get(key) else {
                return Ok(0);
            };
            store
                .blocks
                .iter()
                .enumerate()
                .filter(|(_, entry)| {
                    entry
                        .decision_for_span(t0, t1, &ZoneMapFilter::unrestricted())
                        .may_match()
                })
                .map(|(idx, entry)| (idx, entry.clone()))
                .collect()
        };
        let mut ranges = Vec::with_capacity(candidates.len());
        for (idx, entry) in candidates {
            let (block, _charge) = entry.load(storage, memory).await?;
            let ts = block.timestamps();
            let lo = ts.partition_point(|&t| t < t0);
            let hi = lo + ts[lo..].partition_point(|&t| t <= t1);
            if lo < hi {
                ranges.push((idx, lo, hi));
            }
        }
        let mut total_retracted = 0usize;
        let mut guard = self.series.write();
        if let Some(store) = guard.get_mut(key) {
            for (idx, lo, hi) in ranges {
                if let Some(entry) = store.blocks.get_mut(idx) {
                    total_retracted += entry.overlay_retractions.retract_index_range(lo, hi);
                }
            }
        }
        Ok(total_retracted)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_format::zone_map::{ClosedUnitsFilter, ValidTimeRange, label_bit};
    use rtdb_value::unit_digest::UnitDigest;

    use super::*;

    async fn persist(blocks: &[TimeSeriesBlock]) -> (PersistedTimeSeriesStore, Arc<BufferPool>, Arc<MemoryBudget>) {
        let storage = Arc::new(BufferPool::new(
            rtdb_unit_store::memory::writer(), 8 << 20, rtdb_effects::system::monotonic(),
        ));
        let mut store = PersistedTimeSeriesStore::new();
        for (i, block) in blocks.iter().enumerate() {
            let key = ObjectKey::new(&format!("~objects/ts/series-{i}")).unwrap();
            store.persist_block(&storage, key, block, &[0x99; 32], &[], &[]).await.unwrap();
        }
        (store, storage, MemoryBudget::new(16 << 20))
    }

    #[tokio::test]
    async fn persisted_series_latest_null_shadows_an_older_value() {
        let older = TimeSeriesBlock::from_i64(vec![5], vec![17]).unwrap();
        let newer = TimeSeriesBlock::from_opt_i64(vec![5], &[None]).unwrap();
        let (store, storage, memory) = persist(&[older, newer]).await;
        let filter = ZoneMapFilter::unrestricted();
        let mut stats = ZoneMapPruningStats::default();
        assert_eq!(store.point_at(&storage, &memory, 5, &filter, Some(&mut stats)).await.unwrap(), None);
        assert_eq!(stats.pages_decoded, 1);
    }

    #[tokio::test]
    async fn persisted_series_clips_rows_inside_a_partially_matching_page() {
        let block = TimeSeriesBlock::from_i64(vec![1, 2, 3, 4], vec![10, 20, 30, 40]).unwrap();
        let (store, storage, memory) = persist(&[block]).await;
        let filter = ZoneMapFilter::unrestricted().with_valid_range(ValidTimeRange::half_open(2, 4).unwrap());
        assert_eq!(
            store.range_scan(&storage, &memory, 1, 4, &filter, None).await.unwrap(),
            vec![(2, Some(TimeSeriesValue::Int64(20))), (3, Some(TimeSeriesValue::Int64(30)))]
        );
        let mut stats = ZoneMapPruningStats::default();
        assert_eq!(store.point_at(&storage, &memory, 4, &filter, Some(&mut stats)).await.unwrap(), None);
        assert!(store.range_scan(&storage, &memory, 0, 1, &filter, Some(&mut stats)).await.unwrap().is_empty());
        assert_eq!(stats.pages_decoded, 0);
    }

    #[tokio::test]
    async fn persisted_series_includes_the_last_instant_in_reads_and_retractions() {
        let end = i64::MAX;
        let block = TimeSeriesBlock::from_i64(vec![end], vec![42]).unwrap();
        let (mut store, storage, memory) = persist(&[block]).await;
        let filter = ZoneMapFilter::unrestricted();
        let value = Some(TimeSeriesValue::Int64(42));
        assert_eq!(store.point_at(&storage, &memory, end, &filter, None).await.unwrap(), value);
        assert_eq!(store.range_scan(&storage, &memory, end - 1, end, &filter, None).await.unwrap(), vec![(end, value)]);
        let mut other = store.clone();
        assert_eq!(store.retract_range(&storage, &memory, end, end).await.unwrap(), 1);
        assert_eq!(other.retract_batch(&storage, &memory, &[end]).await.unwrap(), 1);
        for series in [store, other] {
            assert_eq!(series.point_at(&storage, &memory, end, &filter, None).await.unwrap(), None);
        }
    }

    #[tokio::test]
    async fn persisted_series_does_not_count_stored_retractions_again() {
        let mut block = TimeSeriesBlock::from_i64(vec![1, 2], vec![10, 20]).unwrap();
        assert_eq!(block.retract_point(1), 1);
        let (mut store, storage, memory) = persist(&[block]).await;
        let mut other = store.clone();
        assert_eq!(store.retract_range(&storage, &memory, 1, 2).await.unwrap(), 1);
        assert_eq!(other.retract_batch(&storage, &memory, &[1, 2]).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn persisted_timeseries_blocks_compress_prune_and_match_btreemap_across_retractions() {
        let store_backend = rtdb_unit_store::memory::writer();
        let storage = Arc::new(BufferPool::new(store_backend, 8 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(16 << 20);
        let mut store = PersistedTimeSeriesStore::new();

        // Persist 3 blocks covering 12,000 timestamps total (4,000 per block) with distinct labels/units/windows.
        let unit_salt = [0x99; 32];
        let mut reference = BTreeMap::<i64, i64>::new();
        let mut total_encoded_bytes = 0usize;

        let block_specs: [(&str, &[u8], &[u8], usize); 3] = [
            ("~objects/ts/block-0", b"sensor-a", b"unit-a", 0),
            ("~objects/ts/block-1", b"sensor-b", b"unit-b", 4_000),
            ("~objects/ts/block-2", b"sensor-c", b"unit-c", 8_000),
        ];

        for (key_name, label, unit, offset) in block_specs {
            let mut ts = Vec::with_capacity(4_000);
            let mut vals = Vec::with_capacity(4_000);
            for i in 0..4_000usize {
                let idx = offset + i;
                let t = 1_700_000_000_000_000i64 + (idx as i64) * 1_000 + ((idx % 5) as i64);
                let v = (idx as i64) * 11 + 7;
                ts.push(t);
                vals.push(v);
                reference.insert(t, v);
            }
            let block = TimeSeriesBlock::from_i64(ts, vals).unwrap();
            let key = ObjectKey::new(key_name).unwrap();
            let unit_digest = UnitDigest::of(unit).0;
            total_encoded_bytes += store
                .persist_block(&storage, key, &block, &unit_salt, &[label], &[unit_digest])
                .await
                .unwrap();
        }

        // Verify > 3x compression ratio over raw (i64, i64) pair storage across 12,000 points.
        let raw_bytes = 12_000 * 16;
        let ratio = raw_bytes as f64 / total_encoded_bytes as f64;
        assert!(ratio > 3.0, "expected >3x compression, got {ratio:.2}x");

        // Verify O(1) zone-map pruning skips unreadable label blocks with 0 decodes.
        let zm_salt = store.blocks()[0].zone_map_salt;
        let only_b = ZoneMapFilter::unrestricted().with_clearance(label_bit(&zm_salt, b"sensor-b"));
        let mut stats = ZoneMapPruningStats::default();
        let all_keys: Vec<i64> = reference.keys().copied().collect();
        let scanned_b = store
            .range_scan(&storage, &memory, all_keys[0], *all_keys.last().unwrap(), &only_b, Some(&mut stats))
            .await
            .unwrap();
        assert_eq!(scanned_b.len(), 4_000);
        assert_eq!(stats.pages_considered, 3);
        assert_eq!(stats.pages_skipped_label, 2);
        assert_eq!(stats.pages_decoded, 1);

        // Verify O(1) zone-map pruning skips out-of-window blocks on point_at with 0 unnecessary decodes.
        let mut pt_stats = ZoneMapPruningStats::default();
        let target_ts = all_keys[9_500];
        let val = store
            .point_at(&storage, &memory, target_ts, &ZoneMapFilter::unrestricted(), Some(&mut pt_stats))
            .await
            .unwrap();
        assert_eq!(val, Some(TimeSeriesValue::Int64(reference[&target_ts])));
        assert_eq!(pt_stats.pages_decoded, 1);

        // Verify O(1) closed-unit pruning skips block 0 completely.
        let closed_a = [UnitDigest::of(b"unit-a").0];
        let closed_filter = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed_a));
        let mut closed_stats = ZoneMapPruningStats::default();
        let after_closed = store
            .range_scan(&storage, &memory, all_keys[0], *all_keys.last().unwrap(), &closed_filter, Some(&mut closed_stats))
            .await
            .unwrap();
        assert_eq!(after_closed.len(), 8_000);
        assert_eq!(closed_stats.pages_skipped_erased, 1);
        assert_eq!(closed_stats.pages_decoded, 2);

        // Batch-retract 1,000 points across all 3 blocks via bitmap OR overlay + range-retract 500 points.
        let batch_ts: Vec<i64> = (0..1_000).map(|i| all_keys[i * 11 + 2]).collect();
        let removed_batch = store.retract_batch(&storage, &memory, &batch_ts).await.unwrap();
        assert_eq!(removed_batch, 1_000);
        for t in &batch_ts {
            reference.remove(t);
        }

        let r0 = all_keys[5_000];
        let r1 = all_keys[5_499];
        let mut expected_range = 0usize;
        let to_drop: Vec<i64> = reference.range(r0..=r1).map(|(&k, _)| k).collect();
        for k in to_drop {
            if reference.remove(&k).is_some() {
                expected_range += 1;
            }
        }
        let removed_range = store.retract_range(&storage, &memory, r0, r1).await.unwrap();
        assert_eq!(removed_range, expected_range);

        // Full scan matches reference BTreeMap identically!
        let got: Vec<(i64, i64)> = store
            .range_scan(&storage, &memory, all_keys[0], *all_keys.last().unwrap(), &ZoneMapFilter::unrestricted(), None)
            .await
            .unwrap()
            .into_iter()
            .map(|(t, v)| match v {
                Some(TimeSeriesValue::Int64(x)) => (t, x),
                other => panic!("unexpected value {other:?}"),
            })
            .collect();
        let expected: Vec<(i64, i64)> = reference.iter().map(|(&k, &v)| (k, v)).collect();
        assert_eq!(got, expected);

        // Spot-check retracted points return None on point_at.
        assert_eq!(
            store.point_at(&storage, &memory, batch_ts[0], &ZoneMapFilter::unrestricted(), None).await.unwrap(),
            None
        );
        assert_eq!(
            store.point_at(&storage, &memory, all_keys[5_250], &ZoneMapFilter::unrestricted(), None).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn instant_series_catalog_round_trips_writes_range_scans_and_1000_point_batch_retraction() {
        use rtdb_format::zone_map::{LabelDomain, ValidTimeRange};

        let storage = Arc::new(BufferPool::new(
            rtdb_unit_store::memory::writer(),
            16 << 20,
            rtdb_effects::system::monotonic(),
        ));
        let memory = MemoryBudget::new(32 << 20);
        let catalog = InstantSeriesCatalog::new();
        let table = TableRef::new("metrics", "cpu_instant");
        let series_key = InstantSeriesKey::new(table.clone(), b"us-east".to_vec(), b"host-01".to_vec());

        let mut reference = BTreeMap::<i64, i64>::new();
        let block_labels: [&[u8]; 4] = [b"zone-0", b"zone-1", b"zone-2", b"zone-3"];
        let block_salts: [[u8; 32]; 4] = [[0x11; 32], [0x22; 32], [0x33; 32], [0x44; 32]];
        for (b, label) in block_labels.iter().enumerate() {
            let mut ts = Vec::with_capacity(1_000);
            let mut vals = Vec::with_capacity(1_000);
            for i in 0..1_000usize {
                let idx = b * 1_000 + i;
                let t = 1_700_000_000_000_000i64 + (idx as i64) * 1_000;
                let v = (idx as i64) * 3 + 5;
                ts.push(t);
                vals.push(v);
                reference.insert(t, v);
            }
            let block = TimeSeriesBlock::from_i64(ts, vals).unwrap();
            if b == 3 {
                // Exercise direct Arrow RecordBatch ingestion on block 3.
                let batch = block.to_record_batch("value").unwrap();
                catalog
                    .write_record_batch_with_salt(&storage, series_key.clone(), &batch, "_valid_from", "value", &block_salts[b], &[*label], &[])
                    .await
                    .unwrap();
            } else {
                catalog
                    .write_block_with_salt(&storage, series_key.clone(), &block, &block_salts[b], &[*label], &[])
                    .await
                    .unwrap();
            }
        }
        // Also exercise the default fresh-random-salt write_block path on a second series.
        let aux_key = InstantSeriesKey::new(table.clone(), b"us-west".to_vec(), b"host-02".to_vec());
        let aux_block = TimeSeriesBlock::from_i64(vec![10, 20], vec![100, 200]).unwrap();
        catalog.write_block(&storage, aux_key.clone(), &aux_block, &[b"aux"], &[]).await.unwrap();
        assert_eq!(
            catalog.point_at(&storage, &memory, &aux_key, 20, &ZoneMapQuery::unrestricted(), None).await.unwrap(),
            Some(TimeSeriesValue::Int64(200))
        );
        assert!(catalog.is_instant_series_table(&table));
        let before_stats = catalog.series_stats(&series_key).unwrap();
        assert_eq!(before_stats.blocks, 4);
        assert_eq!(before_stats.total_rows, 4_000);
        assert_eq!(before_stats.live_rows, 4_000);

        let all_ts: Vec<i64> = reference.keys().copied().collect();

        // Salt-independent ZoneMapQuery prunes across 4 independently salted blocks.
        let only_zone_2 = ZoneMapQuery::unrestricted().with_labels(LabelDomain::Any, [b"zone-2".to_vec()]);
        let mut lbl_stats = ZoneMapPruningStats::default();
        let scanned_z2 = catalog
            .range_scan(&storage, &memory, &series_key, all_ts[0], *all_ts.last().unwrap(), &only_zone_2, Some(&mut lbl_stats))
            .await
            .unwrap();
        assert_eq!(scanned_z2.len(), 1_000);
        assert_eq!(lbl_stats.pages_skipped_label, 3);
        assert_eq!(lbl_stats.pages_decoded, 1);

        // Narrow valid-time range prunes non-overlapping blocks.
        let narrow = ZoneMapQuery::unrestricted()
            .with_valid_range(ValidTimeRange::half_open(all_ts[1_100], all_ts[1_200]).unwrap());
        let mut vt_stats = ZoneMapPruningStats::default();
        let batches = catalog
            .range_scan_record_batches(&storage, &memory, &series_key, all_ts[0], *all_ts.last().unwrap(), "value", &narrow, Some(&mut vt_stats))
            .await
            .unwrap();
        let batch_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(batch_rows, 100);
        assert_eq!(vt_stats.pages_skipped_valid_time, 3);
        assert_eq!(vt_stats.pages_decoded, 1);

        // Batch-retract 1,000 points across all 4 blocks via bitmap OR overlay (zero marker-row fan-out!).
        let to_retract: Vec<i64> = (0..1_000).map(|i| all_ts[i * 4 + (i % 4)]).collect();
        let retracted = catalog
            .retract_batch(&storage, &memory, &series_key, &to_retract)
            .await
            .unwrap();
        assert_eq!(retracted, 1_000);
        for t in &to_retract {
            reference.remove(t);
        }
        let after_stats = catalog.series_stats(&series_key).unwrap();
        assert_eq!(after_stats.blocks, 4, "batch retraction writes zero marker blocks");
        assert_eq!(after_stats.retracted_rows, 1_000);
        assert_eq!(after_stats.live_rows, 3_000);

        // Full range scan matches reference BTreeMap identically.
        let got: Vec<(i64, i64)> = catalog
            .range_scan(&storage, &memory, &series_key, all_ts[0], *all_ts.last().unwrap(), &ZoneMapQuery::unrestricted(), None)
            .await
            .unwrap()
            .into_iter()
            .map(|(t, v)| match v {
                Some(TimeSeriesValue::Int64(x)) => (t, x),
                other => panic!("unexpected value {other:?}"),
            })
            .collect();
        let expected: Vec<(i64, i64)> = reference.iter().map(|(&k, &v)| (k, v)).collect();
        assert_eq!(got, expected);

        // Retracted point returns None; live point returns exact value.
        assert_eq!(
            catalog.point_at(&storage, &memory, &series_key, to_retract[0], &ZoneMapQuery::unrestricted(), None).await.unwrap(),
            None
        );
        let live_ts = *reference.keys().next().unwrap();
        assert_eq!(
            catalog.point_at(&storage, &memory, &series_key, live_ts, &ZoneMapQuery::unrestricted(), None).await.unwrap(),
            Some(TimeSeriesValue::Int64(reference[&live_ts]))
        );
    }
}
