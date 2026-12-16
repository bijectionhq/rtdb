//! Persisted native columnar time-series blocks (`TimeSeriesBlock`) backed by `BufferPool`,
//! `MemoryBudget`, and O(1) [`PageZoneMap`] pruning.

use std::sync::Arc;

use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{
    timeseries::{RetractionBitmap, TimeSeriesBlock, TimeSeriesValue},
    zone_map::{PageZoneMap, ZoneMapDecision, ZoneMapFilter, derive_zone_map_salt},
};
use rtdb_layout::FIXED;
use rtdb_unit_store::{cache::BufferPool, unit_name::UnitName};
use rtdb_value::error::Result;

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
}
