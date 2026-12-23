//! A series catalog that writes blocks itself, for tests. A database registers its blocks through its log and its folds.

use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use arrow_array::RecordBatch;
use parking_lot::RwLock;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{
    timeseries::{TimeSeriesBlock, TimeSeriesValue, VersionedRetractions},
    zone_map::{ZoneMapFilter, ZoneMapQuery, derive_zone_map_salt},
};
use rtdb_layout::FIXED;
use rtdb_unit_store::{cache::BufferPool, unit_name::UnitName};
use rtdb_value::{coord::Version, error::Result, id::TableRef};

use super::{
    BlockSource, InstantSeriesDelta, InstantSeriesKey, InstantSeriesManifest, InstantSeriesStats, PersistedTimeSeriesBlock,
    PersistedTimeSeriesStore, ZoneMapPruningStats, admit_cut,
};

#[cfg(test)]
impl PersistedTimeSeriesStore {
    /// Encodes and persists one [`TimeSeriesBlock`] into `storage` at MVCC version `committed_at`,
    /// recording its salted `PageZoneMap` and initial [`VersionedRetractions`].
    #[allow(clippy::too_many_arguments)]
    pub async fn persist_block(
        &mut self,
        storage: &Arc<BufferPool>,
        key: ObjectKey,
        block: &TimeSeriesBlock,
        committed_at: Version,
        unit_salt: &[u8; 32],
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<PersistedTimeSeriesBlock> {
        let encoded = block.encode()?;
        let block_id = TimeSeriesBlock::content_block_id(&encoded);
        let len = encoded.len();
        let unit = UnitName::new(key.clone())?;
        storage.object_store().put_unit(&unit, &FIXED, encoded.into()).await?;
        let zone_map_salt = derive_zone_map_salt(unit_salt);
        let zone_map = block.to_zone_map(&zone_map_salt, labels, units);
        let entry = PersistedTimeSeriesBlock {
            block_id,
            source: BlockSource::Object(key),
            encoded_bytes: len as u64,
            row_count: block.len(),
            created_at: committed_at,
            zone_map_salt,
            zone_map,
            retractions: VersionedRetractions::new(block.retractions().as_roaring().clone()),
        };
        self.append_entry(entry.clone())?;
        Ok(entry)
    }
}

/// Receipt returned when persisting one `RTDBTS03` block through [`InstantSeriesCatalog`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstantSeriesWriteReceipt {
    pub encoded_bytes: usize,
    pub block_id: [u8; 32],
    pub delta: InstantSeriesDelta,
}

/// Receipt returned when retracting timestamps at a cut through [`InstantSeriesCatalog`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InstantSeriesRetractReceipt {
    pub retracted_rows: usize,
    pub deltas: Vec<InstantSeriesDelta>,
}

/// Passive Object registry routing `valid: "instant"` series writes, MVCC cut-pinned zone-map-pruned
/// scans, and cut-stamped Roaring retraction deltas onto immutable `RTDBTS03` blocks.
#[derive(Debug, Default)]
pub struct InstantSeriesCatalog {
    manifest: RwLock<InstantSeriesManifest>,
    next_seq: AtomicU64,
}

impl InstantSeriesCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    /// Restores a catalog directly from a durable [`InstantSeriesManifest`] (e.g. from `DbHead` checkpoint or replay).
    pub fn from_manifest(manifest: InstantSeriesManifest) -> Self {
        let next_seq = manifest
            .series
            .values()
            .map(|s| s.blocks().len() as u64)
            .sum();
        Self {
            manifest: RwLock::new(manifest),
            next_seq: AtomicU64::new(next_seq),
        }
    }

    fn snapshot_at(&self, key: &InstantSeriesKey, cut: Version) -> Result<Option<PersistedTimeSeriesStore>> {
        let manifest = self.manifest.read();
        admit_cut(manifest.retained_floor, cut)?;
        Ok(manifest.series.get(key).cloned())
    }

    /// Captures a consistent durable [`InstantSeriesManifest`] snapshot for checkpoint persistence.
    pub fn snapshot_manifest(&self) -> InstantSeriesManifest {
        self.manifest.read().clone()
    }

    /// Replaces the in-memory manifest with a durably recovered or synced [`InstantSeriesManifest`].
    pub fn restore_manifest(&self, manifest: InstantSeriesManifest) {
        let count: u64 = manifest.series.values().map(|s| s.blocks().len() as u64).sum();
        *self.manifest.write() = manifest;
        self.next_seq.fetch_max(count, Ordering::Relaxed);
    }

    /// Deterministically replays a durable [`InstantSeriesDelta`].
    pub fn apply_delta(&self, delta: &InstantSeriesDelta) -> Result<()> {
        self.manifest.write().apply_delta(delta)
    }

    /// Deterministically replays a sequence of durable [`InstantSeriesDelta`]s.
    pub fn replay_deltas<'a>(&self, deltas: impl IntoIterator<Item = &'a InstantSeriesDelta>) -> Result<()> {
        let mut guard = self.manifest.write();
        for delta in deltas {
            guard.apply_delta(delta)?;
        }
        Ok(())
    }

    /// Marks `table` as a native `valid: "instant"` time-series table and returns the durable delta.
    pub fn register_table(&self, table: TableRef) -> InstantSeriesDelta {
        self.manifest.write().registered_tables.entry(table.clone()).or_insert(Version(0));
        InstantSeriesDelta::RegisterTable { table }
    }

    /// Returns whether `table` is registered as an instant-series table.
    pub fn is_instant_series_table(&self, table: &TableRef) -> bool {
        self.manifest.read().is_instant_series_table(table)
    }

    /// Returns block/row/retraction statistics for `key` at MVCC snapshot `cut`.
    pub fn series_stats_at(&self, key: &InstantSeriesKey, cut: Version) -> Result<Option<InstantSeriesStats>> {
        self.manifest.read().series_stats_at(key, cut)
    }

    /// Compacts all blocks' retraction deltas committed at or below `floor` into their base roaring bitmaps.
    pub fn compact_through(&self, floor: Version) -> Result<InstantSeriesDelta> {
        self.manifest.write().compact_through(floor)?;
        Ok(InstantSeriesDelta::CompactThrough { floor })
    }

    /// Encodes and persists one `RTDBTS03` [`TimeSeriesBlock`] into `storage` at MVCC version `committed_at`
    /// under a fresh per-block salt. Never holds a lock across `.await`.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_block(
        &self,
        storage: &Arc<BufferPool>,
        key: InstantSeriesKey,
        block: &TimeSeriesBlock,
        committed_at: Version,
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<InstantSeriesWriteReceipt> {
        let mut unit_salt = [0u8; 32];
        unit_salt[..16].copy_from_slice(&rtdb_effects::entropy::random_uuid_bytes());
        unit_salt[16..].copy_from_slice(&rtdb_effects::entropy::random_uuid_bytes());
        self.write_block_with_salt(storage, key, block, committed_at, &unit_salt, labels, units).await
    }

    /// Encodes and persists one `RTDBTS03` [`TimeSeriesBlock`] into `storage` at MVCC version `committed_at`
    /// under an explicit run-level erasure-puncturable `unit_salt`. Never holds a lock across `.await`.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_block_with_salt(
        &self,
        storage: &Arc<BufferPool>,
        key: InstantSeriesKey,
        block: &TimeSeriesBlock,
        committed_at: Version,
        unit_salt: &[u8; 32],
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<InstantSeriesWriteReceipt> {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let obj_key = ObjectKey::new(&format!(
            "~objects/ts/{}/{seq:016x}",
            uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()).simple()
        ))?;

        let encoded = block.encode()?;
        let block_id = TimeSeriesBlock::content_block_id(&encoded);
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
            block_id,
            source: BlockSource::Object(obj_key),
            encoded_bytes: len as u64,
            row_count: block.len(),
            created_at: committed_at,
            zone_map_salt,
            zone_map,
            retractions: VersionedRetractions::new(block.retractions().as_roaring().clone()),
        };

        let delta = InstantSeriesDelta::AppendBlock { key, block: entry };
        self.manifest.write().apply_delta(&delta)?;
        Ok(InstantSeriesWriteReceipt {
            encoded_bytes: len,
            block_id,
            delta,
        })
    }

    /// Encodes and persists an Arrow [`RecordBatch`] into a native `RTDBTS03` block under an explicit `unit_salt`.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub async fn write_record_batch_with_salt(
        &self,
        storage: &Arc<BufferPool>,
        key: InstantSeriesKey,
        batch: &RecordBatch,
        ts_col: &str,
        value_col: &str,
        committed_at: Version,
        unit_salt: &[u8; 32],
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<InstantSeriesWriteReceipt> {
        let block = TimeSeriesBlock::from_record_batch(batch, ts_col, value_col)?;
        self.write_block_with_salt(storage, key, &block, committed_at, unit_salt, labels, units).await
    }

    /// O(log N) MVCC point lookup at timestamp `t` as of `cut` with O(1) per-block zone-map pruning.
    #[allow(clippy::too_many_arguments)]
    pub async fn point_at(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        t: i64,
        cut: Version,
        query: &ZoneMapQuery,
        stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Option<TimeSeriesValue>> {
        let snapshot = self.snapshot_at(key, cut)?;
        let Some(store) = snapshot else {
            return Ok(None);
        };
        store.point_at_query(storage, memory, t, cut, query, stats).await
    }

    /// MVCC inclusive range scan `[t0, t1]` as of `cut` with O(1) per-block zone-map pruning.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        t0: i64,
        t1: i64,
        cut: Version,
        query: &ZoneMapQuery,
        stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<(i64, Option<TimeSeriesValue>)>> {
        let snapshot = self.snapshot_at(key, cut)?;
        let Some(store) = snapshot else {
            return Ok(Vec::new());
        };
        store.range_scan_query(storage, memory, t0, t1, cut, query, stats).await
    }

    /// MVCC inclusive range scan `[t0, t1]` as of `cut` returning live Arrow [`RecordBatch`]es for column 0.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_record_batches(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        t0: i64,
        t1: i64,
        cut: Version,
        value_col_name: &str,
        query: &ZoneMapQuery,
        stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<RecordBatch>> {
        let snapshot = self.snapshot_at(key, cut)?;
        let Some(store) = snapshot else {
            return Ok(Vec::new());
        };
        store
            .range_scan_record_batches(storage, memory, t0, t1, cut, value_col_name, query, stats)
            .await
    }

    /// MVCC inclusive range scan `[t0, t1]` as of `cut` returning live Arrow [`RecordBatch`]es for a
    /// multi-column `RTDBTS03` bundle (with optional column projection).
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_bundle_batches(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        t0: i64,
        t1: i64,
        cut: Version,
        projection: Option<&[&str]>,
        query: &ZoneMapQuery,
        stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<RecordBatch>> {
        let snapshot = self.snapshot_at(key, cut)?;
        let Some(store) = snapshot else {
            return Ok(Vec::new());
        };
        store
            .range_scan_bundle_batches(storage, memory, t0, t1, cut, projection, query, stats)
            .await
    }

    /// Batch-retracts `timestamps` at MVCC version `committed_at` across intersecting blocks created
    /// at or before `committed_at`, returning durable [`InstantSeriesDelta`]s without holding locks across `.await`.
    pub async fn retract_batch(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        timestamps: &[i64],
        committed_at: Version,
    ) -> Result<InstantSeriesRetractReceipt> {
        let Some((&min_ts, &max_ts)) = timestamps.iter().min().zip(timestamps.iter().max()) else {
            return Ok(InstantSeriesRetractReceipt::default());
        };
        let candidates: Vec<PersistedTimeSeriesBlock> = {
            let guard = self.manifest.read();
            let Some(store) = guard.series.get(key) else {
                return Ok(InstantSeriesRetractReceipt::default());
            };
            store
                .blocks
                .iter()
                .filter(|entry| {
                    entry.created_at <= committed_at
                        && entry
                            .decision_for_span(min_ts, max_ts, &ZoneMapFilter::unrestricted())
                            .may_match()
                })
                .cloned()
                .collect()
        };
        let mut masks = Vec::with_capacity(candidates.len());
        for entry in candidates {
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            let mask = block.build_retraction_mask(timestamps).into_roaring();
            if !mask.is_empty() {
                masks.push((entry.block_id, mask));
            }
        }
        let mut receipt = InstantSeriesRetractReceipt::default();
        let mut guard = self.manifest.write();
        if let Some(store) = guard.series.get_mut(key) {
            for (block_id, mask) in masks {
                if let Some(&index) = store.by_id.get(&block_id)
                    && let Some((added, cut_delta)) = store.block_mut(index)?.retract_at(committed_at, mask)?
                {
                    store.refresh_masks(index, &cut_delta.retracted);
                    receipt.retracted_rows += added;
                    receipt.deltas.push(InstantSeriesDelta::RetractBlock {
                        key: key.clone(),
                        delta: cut_delta,
                    });
                }
            }
        }
        Ok(receipt)
    }

    /// Range-retracts all timestamps in inclusive `[t0, t1]` at MVCC version `committed_at`,
    /// returning durable [`InstantSeriesDelta`]s without holding locks across `.await`.
    pub async fn retract_range(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        key: &InstantSeriesKey,
        t0: i64,
        t1: i64,
        committed_at: Version,
    ) -> Result<InstantSeriesRetractReceipt> {
        if t0 > t1 {
            return Ok(InstantSeriesRetractReceipt::default());
        }
        let candidates: Vec<PersistedTimeSeriesBlock> = {
            let guard = self.manifest.read();
            let Some(store) = guard.series.get(key) else {
                return Ok(InstantSeriesRetractReceipt::default());
            };
            store
                .blocks
                .iter()
                .filter(|entry| {
                    entry.created_at <= committed_at
                        && entry
                            .decision_for_span(t0, t1, &ZoneMapFilter::unrestricted())
                            .may_match()
                })
                .cloned()
                .collect()
        };
        let mut masks = Vec::with_capacity(candidates.len());
        for entry in candidates {
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            let mask = block.build_range_retraction_mask(t0, t1);
            if !mask.is_empty() {
                masks.push((entry.block_id, mask));
            }
        }
        let mut receipt = InstantSeriesRetractReceipt::default();
        let mut guard = self.manifest.write();
        if let Some(store) = guard.series.get_mut(key) {
            for (block_id, mask) in masks {
                if let Some(&index) = store.by_id.get(&block_id)
                    && let Some((added, cut_delta)) = store.block_mut(index)?.retract_at(committed_at, mask)?
                {
                    store.refresh_masks(index, &cut_delta.retracted);
                    receipt.retracted_rows += added;
                    receipt.deltas.push(InstantSeriesDelta::RetractBlock {
                        key: key.clone(),
                        delta: cut_delta,
                    });
                }
            }
        }
        Ok(receipt)
    }
}
