//! Persisted native columnar time-series blocks (`TimeSeriesBlock`, `RTDBTS03`) backed by `BufferPool`,
//! `MemoryBudget`, O(1) [`PageZoneMap`] pruning, and durable MVCC cut-stamped roaring retractions.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use arrow_array::RecordBatch;
use rtdb_typed::instant::{Edit, Op, Reduction, Sample};
use rtdb_typed::read::series::range::Index;
use rtdb_format::timeseries::{TimeSeriesColumn, TimeSeriesValueRef, TimeSeriesValueType};
use parking_lot::RwLock;
use prost::Message;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{
    timeseries::{
        CutRetractionDelta, RoaringBitmap, TimeSeriesBlock, TimeSeriesExtents, TimeSeriesValue, VersionedRetractions,
    },
    zone_map::{
        PageZoneMap, ZoneMapDecision, ZoneMapFilter, ZoneMapQuery, derive_zone_map_salt,
    },
};
use rtdb_history::basis::UndoneSpan;
use rtdb_layout::FIXED;
use rtdb_unit_store::{cache::BufferPool, unit_name::UnitName};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    id::TableRef,
    schema::{Schema, SchemaId},
    unit_digest::UnitDigest,
};

use crate::{
    proto::{self, instant_series_delta as delta_wire, instant_series_manifest as manifest_wire},
    schemas::{
        INSTANT_SERIES_DELTA_ID, INSTANT_SERIES_DELTA_NAME, INSTANT_SERIES_MANIFEST_ID,
        INSTANT_SERIES_MANIFEST_NAME,
    },
};

use super::page_reader::ZoneMapPruningStats;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod block_dates;
use block_dates::{Repeat, Shape, MaskRefusal, mask_refusal, origin_fits, repeat, succeeds};
mod block_entry;
use block_entry::{Passed, Stated, agrees, is_sound, passed};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod owed_end;
use owed_end::{Settled, Unsettled, ends_with, settled};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod slot_end;
use slot_end::{SlotEnd, SlotEnds, mask_follows};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod undone;
use undone::UndoneVersions;

/// Transaction blocks travel inside the fold. Materialized blocks are addressed in the object store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlockSource {
    Object(ObjectKey),
    Inline(Arc<[u8]>),
}

/// Metadata for one immutable persisted `RTDBTS03` [`TimeSeriesBlock`] object plus its MVCC
/// cut-stamped [`VersionedRetractions`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedTimeSeriesBlock {
    pub block_id: [u8; 32],
    pub source: BlockSource,
    pub encoded_bytes: u64,
    pub row_count: usize,
    pub created_at: Version,
    pub zone_map_salt: [u8; 32],
    pub zone_map: PageZoneMap,
    /// MVCC cut-stamped retractions (base + per-Version roaring deltas) without rewriting the immutable block.
    pub retractions: VersionedRetractions,
}

impl PersistedTimeSeriesBlock {
    fn shape(&self) -> Shape {
        Shape { encoded_bytes: self.encoded_bytes, row_count: self.row_count, created_at: self.created_at }
    }

    fn stated(&self) -> Stated {
        let map = &self.zone_map;
        Stated { rows: self.row_count, empty: map.is_empty(), first: map.min_valid_from, end: map.max_valid_to }
    }

    /// Whether the decoded `block` has the rows that this entry states.
    fn describes(&self, block: &TimeSeriesBlock) -> bool {
        agrees(self.stated(), block.len(), block.timestamps().first().copied().zip(block.timestamps().last().copied()))
    }

    /// The name that a block of these bytes has.
    fn content_id(&self, bytes: &[u8]) -> [u8; 32] {
        match &self.source {
            BlockSource::Object(_) => TimeSeriesBlock::content_block_id(bytes),
            BlockSource::Inline(_) => transaction_block_id(self.created_at, bytes),
        }
    }

    /// A stored entry, or the block under it, that would lose samples or show wrong ones.
    fn corrupt(&self, message: &str) -> Anomaly {
        let error = Anomaly::from_code(crate::errors::CORRUPT_PAGE, message)
            .with_context("block", rtdb_value::ordered_hex::hex_bytes(&self.block_id).into());
        match &self.source {
            BlockSource::Object(key) => error.with_context("key", key.to_string().into()),
            BlockSource::Inline(_) => error,
        }
    }

    pub fn may_match(&self, filter: &ZoneMapFilter<'_>) -> bool {
        self.zone_map.may_match(Some(&self.zone_map_salt), filter)
    }

    pub fn validate(&self) -> Result<()> {
        if self.row_count > u32::MAX as usize {
            return Err(invalid("PersistedTimeSeriesBlock row count exceeds u32"));
        }
        self.zone_map.validate().map_err(invalid)?;
        if !is_sound(self.stated()) {
            return Err(invalid("PersistedTimeSeriesBlock zone map differs from its row count"));
        }
        self.retractions.validate_row_count(self.row_count)?;
        if let Some((committed_at, mask)) = self.retractions.deltas().first()
            && mask_refusal(self.created_at, self.row_count, *committed_at, mask.max()).is_some()
        {
            return Err(invalid("PersistedTimeSeriesBlock retraction delta predates block creation"));
        }
        Ok(())
    }

    /// The inclusive last instant has no representable exclusive successor.
    /// A saturated page end can cover either of the last two instants.
    fn decision_for_span(&self, first: i64, last: i64, filter: &ZoneMapFilter<'_>) -> ZoneMapDecision {
        match passed(self.stated(), first, last) {
            Some(Passed::Empty) => ZoneMapDecision::SkipEmpty,
            Some(Passed::Outside) => ZoneMapDecision::SkipValidTime,
            None => self.zone_map.evaluate(Some(&self.zone_map_salt), filter),
        }
    }

    fn decision_for_span_query(&self, first: i64, last: i64, query: &ZoneMapQuery) -> ZoneMapDecision {
        match passed(self.stated(), first, last) {
            Some(Passed::Empty) => ZoneMapDecision::SkipEmpty,
            Some(Passed::Outside) => ZoneMapDecision::SkipValidTime,
            None => query.evaluate_page(&self.zone_map, &self.zone_map_salt),
        }
    }

    pub fn overlaps(&self, first: i64, last: i64, query: &ZoneMapQuery) -> bool {
        first <= last && self.decision_for_span_query(first, last, query).may_match()
    }

    /// Loads and decodes the immutable `RTDBTS03` block without mutating its retractions in place.
    /// The bytes must be the ones that name the block, and must have the rows that the entry states.
    /// The declared lengths are reserved before the first column is decompressed, and the decoded block keeps its own.
    pub async fn load_raw(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(TimeSeriesBlock, Arc<MemoryReservation>)> {
        let key = match &self.source {
            BlockSource::Inline(bytes) => return self.admit(bytes, memory),
            BlockSource::Object(key) => key,
        };
        storage.record_batch_requested();
        let lease = storage
            .scan_known_range(key, self.encoded_bytes, 0..self.encoded_bytes, memory)
            .await?;
        self.admit(lease.as_slice(), memory)
    }

    fn admit(&self, bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<(TimeSeriesBlock, Arc<MemoryReservation>)> {
        if self.content_id(bytes) != self.block_id {
            return Err(self.corrupt("The bytes of a series block are not the ones that name it"));
        }
        let (block, mut reservation) = TimeSeriesExtents::read(bytes)?.decode_within(|need| memory.reserve(need))?;
        if !self.describes(&block) {
            return Err(self.corrupt("A series block differs from the rows that its entry states"));
        }
        let held = block.estimated_memory_bytes();
        if let Some(own) = Arc::get_mut(&mut reservation) {
            if held <= own.bytes() { own.shrink_to(held)?; } else { own.grow_to(held)?; }
        }
        Ok((block, reservation))
    }

    /// Records a cut-stamped retraction mask at `committed_at` and returns the newly retracted count
    /// plus a durable [`CutRetractionDelta`] when at least one row was newly retracted.
    pub fn retract_at(
        &mut self,
        committed_at: Version,
        retracted: RoaringBitmap,
    ) -> Result<Option<(usize, CutRetractionDelta)>> {
        let added = self.record_mask(committed_at, &retracted)?;
        if added == 0 {
            return Ok(None);
        }
        Ok(Some((
            added,
            CutRetractionDelta {
                block_id: self.block_id,
                committed_at,
                retracted,
            },
        )))
    }

    /// Deterministically applies a durable [`CutRetractionDelta`] onto this block.
    pub fn apply_retraction_delta(&mut self, delta: &CutRetractionDelta) -> Result<usize> {
        if delta.block_id != self.block_id {
            return Err(invalid("CutRetractionDelta block_id does not match target block"));
        }
        self.record_mask(delta.committed_at, &delta.retracted)
    }

    /// Records a mask that belongs to this block and returns how many rows it newly hides.
    fn record_mask(&mut self, committed_at: Version, retracted: &RoaringBitmap) -> Result<usize> {
        match mask_refusal(self.created_at, self.row_count, committed_at, retracted.max()) {
            None => Ok(self.retractions.record_delta(committed_at, retracted.clone())),
            Some(MaskRefusal::Predates) => Err(invalid("A retraction mask predates the creation of its block")),
            Some(MaskRefusal::OutOfBounds) => Err(invalid("A retraction mask names a row beyond its block")),
        }
    }

    /// Folds retraction deltas at or below `floor` into the base roaring bitmap.
    pub fn compact_through(&mut self, floor: Version) {
        self.retractions.compact_through(floor);
    }

    /// Returns a cloned entry whose MVCC retractions are capped at `cut`.
    pub fn truncated_at(&self, cut: Version) -> Self {
        Self {
            retractions: self.retractions.truncated_at(cut),
            ..self.clone()
        }
    }

    /// Rewinds MVCC retraction deltas strictly above `cut`.
    pub fn rewind(&mut self, cut: Version) {
        self.retractions.rewind(cut);
    }
}

/// Outcome of a cut-stamped batch or range retraction against a [`PersistedTimeSeriesStore`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoreRetractOutcome {
    pub retracted_rows: usize,
    pub deltas: Vec<CutRetractionDelta>,
}

/// The latest resolved inline view is also exact at every admitted cut
/// after the last creation or retraction. Base masks apply at every retained cut.
#[derive(Clone, Debug, PartialEq, Eq)]
struct InlineEvidence {
    since: Version,
    index: Index,
}

impl InlineEvidence {
    fn append<'a>(&mut self, entry: &PersistedTimeSeriesBlock, samples: impl Iterator<Item = (Version, &'a Sample)>) {
        self.since = self.since.max(entry.last_change());
        for (slot, (origin, sample)) in samples.enumerate() {
            // Admission requires the previous incarnation masked by this
            // creation. Its own last_change already included that mask,
            // or incremental displacement removed it before this append.
            if !entry.retractions.is_retracted_at(slot as u32, self.since) {
                self.index.put(origin, sample);
            }
        }
    }
}

impl PersistedTimeSeriesBlock {
    fn last_change(&self) -> Version {
        self.retractions.deltas().last().map_or(self.created_at, |(at, _)| *at)
    }
}

/// Immutable projection of one admitted inline block, shared by manifest clones.
#[derive(Clone, Debug, PartialEq, Eq)]
struct InlineExtent {
    decode_bytes: u64,
    starts: Arc<[i64]>,
}

/// Collection of persisted `RTDBTS03` [`TimeSeriesBlock`] pages with O(1) zone-map pruning
/// and MVCC cut-stamped roaring retraction overlays.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PersistedTimeSeriesStore {
    // Inherited from the manifest so detached Arrow scans retain the same cut boundary.
    retained_floor: u64,
    blocks: Vec<PersistedTimeSeriesBlock>,
    by_id: BTreeMap<[u8; 32], usize>,
    /// Derived only from admitted inline blocks. Each chain is in creation order.
    slots: BTreeMap<i64, Vec<(usize, u32)>>,
    /// Indexed by inline block number, derived in the same admission as slots.
    inline: Vec<InlineExtent>,
    evidence: Option<InlineEvidence>,
}

/// The columns of a transaction block, in the order [`PersistedTimeSeriesBlock::sample_columns`] writes them.
const SAMPLE_COLUMNS: [(&str, TimeSeriesValueType); 4] = [
    ("value", TimeSeriesValueType::Bytes), ("label", TimeSeriesValueType::Bytes),
    ("metadata", TimeSeriesValueType::Bytes), ("origin", TimeSeriesValueType::Int64),
];

/// The charge of a fold, a checkpoint and a rewrite of a head. Every replica must answer them alike, so no local budget may
/// refuse them. What they decode is bounded by the record that carried the samples and by [`SAMPLE_COLUMNS`].
fn held_by_the_head(_bytes: usize) -> Result<()> { Ok(()) }

fn admit_cut(floor: u64, cut: Version) -> Result<()> {
    if rtdb_value::cut_selection::cut_retired(floor, cut.0) {
        return Err(Anomaly::from_code(crate::errors::CUT_RETIRED, "The series cut is below the retained floor")
            .with_context("position", cut.0.into()).with_context("floor", floor.into()));
    }
    Ok(())
}

impl PersistedTimeSeriesStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn blocks(&self) -> &[PersistedTimeSeriesBlock] {
        &self.blocks
    }

    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// A block numbered by `by_id` or `slots`.
    #[allow(clippy::indexing_slicing, reason = "`append_registered` numbers a block as it adds it, and `rewind` drops the numbers of the blocks it drops.")]
    fn block(&self, index: usize) -> &PersistedTimeSeriesBlock { &self.blocks[index] }

    fn block_mut(&mut self, index: usize) -> Result<&mut PersistedTimeSeriesBlock> {
        self.blocks.get_mut(index).ok_or_else(|| invalid("A numbered block is absent from its series"))
    }

    /// Rewind can unmask old values. Reconstruct only from retained blocks.
    /// No partial index is available if a block cannot be decoded.
    fn rebuild_evidence(&mut self) {
        self.evidence = None;
        let Some(first) = self.blocks.first() else { return };
        if !matches!(first.source, BlockSource::Inline(_)) { return; }
        let mut evidence = InlineEvidence { since: first.created_at, index: Index::default() };
        for block in &self.blocks {
            let Ok(samples) = block.versioned_samples(held_by_the_head) else { return };
            evidence.append(block, samples.iter().map(|(origin, row)| (*origin, row)));
        }
        self.evidence = Some(evidence);
    }

    /// Called only after record_delta accepted a nonempty change. The supplied
    /// bitmap may include earlier masks, but never an unmasked slot at since.
    fn refresh_masks(&mut self, block: usize, mask: &RoaringBitmap) {
        let Some(evidence) = &mut self.evidence else { return };
        // Without the index a read searches the blocks. An index that missed a mask would show a retracted row.
        let (Some(masked), Some(extent)) = (self.blocks.get(block), self.inline.get(block)) else {
            self.evidence = None;
            return;
        };
        evidence.since = evidence.since.max(masked.last_change());
        for slot in mask.iter() {
            let Some(&at) = extent.starts.get(slot as usize) else {
                self.evidence = None;
                return;
            };
            if self.slots.get(&at).and_then(|chain| chain.last()) == Some(&(block, slot)) {
                evidence.index.remove(at, at);
            }
        }
    }

    /// Appends a validated [`PersistedTimeSeriesBlock`] (idempotent if an identical `block_id` already exists).
    pub fn append_entry(&mut self, entry: PersistedTimeSeriesBlock) -> Result<()> {
        self.append_registered(entry, Version(0))
    }

    fn append_registered(&mut self, entry: PersistedTimeSeriesBlock, registered_at: Version) -> Result<()> {
        entry.validate()?;
        if let Some(&index) = self.by_id.get(&entry.block_id) {
            let existing = self.block(index);
            // The base of a repeat is part of the content that names the block, and the held base only grows. Another base
            // would hide samples at every cut, and the merge below takes only what is dated.
            match repeat(existing.shape(), entry.shape(), existing.source == entry.source,
                entry.retractions.base().is_subset(existing.retractions.base())) {
                Repeat::Conflicts => return Err(invalid("Conflicting PersistedTimeSeriesBlock entry for same block_id")),
                Repeat::HidesUndated => return Err(invalid("A repeated block hides samples that the held one shows")),
                Repeat::Merges => (),
            }
            for (ver, bm) in entry.retractions.deltas() {
                if self.block_mut(index)?.retractions.record_delta(*ver, bm.clone()) != 0 {
                    self.refresh_masks(index, bm);
                }
            }
            return Ok(());
        }
        if self.blocks.first().is_some_and(|first| std::mem::discriminant(&first.source) != std::mem::discriminant(&entry.source)) {
            return Err(invalid("Cannot mix transaction and object blocks in one series"));
        }
        if let BlockSource::Inline(bytes) = &entry.source {
            if self.blocks.last().is_some_and(|prior| prior.created_at >= entry.created_at) {
                return Err(invalid("Invalid transaction block order"));
            }
            // The declared shape is judged first, so a block of any other shape is refused before a column is decompressed.
            let extents = TimeSeriesExtents::read(bytes)?;
            if extents.row_count() != entry.row_count || !extents.has_columns(&SAMPLE_COLUMNS) {
                return Err(invalid("Inconsistent transaction block descriptor"));
            }
            let payload_bytes = extents.payload_bytes();
            let (block, ()) = extents.decode_within(held_by_the_head)?;
            let mut origins = Vec::with_capacity(block.len());
            let mut samples = Vec::with_capacity(block.len());
            for slot in 0..block.len() {
                let (origin, sample) = PersistedTimeSeriesBlock::versioned_at(&block, slot, entry.created_at)?;
                origins.push(origin);
                samples.push(sample);
            }
            // A run packs consecutive, disjoint creation intervals. Purge can
            // remove its newest row without changing its physical upper bound.
            let prior = self.blocks.last().map(|prior| prior.created_at);
            if origins.iter().any(|&origin| !origin_fits(origin, registered_at, prior, entry.created_at, self.retained_floor))
                || (entry.created_at.0 > self.retained_floor && !entry.retractions.base().is_empty()) {
                return Err(invalid("Invalid packed transaction creation interval"));
            }
            let canonical = PersistedTimeSeriesBlock::sample_columns(&samples, origins.iter().map(|v| v.0 as i64).collect())?;
            let mut descriptor = PersistedTimeSeriesBlock::describe_samples(entry.created_at, &samples, &canonical, bytes.clone());
            descriptor.retractions = entry.retractions.clone();
            if canonical != block || descriptor != entry {
                return Err(invalid("Inconsistent transaction block descriptor"));
            }
            for sample in &samples {
                let before = self.slots.get(&sample.at_micros).and_then(|chain| chain.last());
                let hidden = before.map(|&(prior, slot)| self.block(prior).retractions.is_retracted_at(slot, entry.created_at));
                if !succeeds(hidden) {
                    return Err(invalid("Overlapping instant series incarnations"));
                }
            }
            // Parsed column buffers can coexist with the decoded columns.
            // Include the owned sample copies and both protobuf and tree unit storage.
            let decoded = payload_bytes.saturating_add(block.estimated_memory_bytes() as u64).saturating_add(1024);
            let held = samples.iter().fold(decoded, |bytes, sample| {
                let bytes = bytes.saturating_add(256).saturating_add(sample.label.len() as u64)
                    .saturating_add(sample.value.len() as u64);
                sample.units.iter().fold(bytes, |total, unit| total.saturating_add(512).saturating_add(unit.len() as u64))
            });
            if self.blocks.is_empty() {
                self.evidence = Some(InlineEvidence { since: entry.created_at, index: Index::default() });
            }
            if let Some(evidence) = &mut self.evidence { evidence.append(&entry, origins.into_iter().zip(&samples)); }
            self.inline.push(InlineExtent {
                decode_bytes: held,
                starts: samples.iter().map(|sample| sample.at_micros).collect(),
            });
            for (slot, sample) in samples.iter().enumerate() {
                self.slots.entry(sample.at_micros).or_default().push((self.blocks.len(), slot as u32));
            }
        }
        self.by_id.insert(entry.block_id, self.blocks.len());
        self.blocks.push(entry);
        Ok(())
    }

    /// Encodes and persists one [`TimeSeriesBlock`] into `storage` at MVCC version `committed_at`,
    /// recording its salted [`PageZoneMap`] and initial [`VersionedRetractions`].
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

    /// MVCC point lookup at timestamp `t` as of `cut`, skipping blocks created after `cut` or ruled out
    /// by `PageZoneMap` BEFORE fetching or decoding.
    pub async fn point_at(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t: i64,
        cut: Version,
        filter: &ZoneMapFilter<'_>,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Option<TimeSeriesValue>> {
        admit_cut(self.retained_floor, cut)?;
        if filter.valid_range.is_some_and(|range| t < range.from || t >= range.to) {
            return Ok(None);
        }
        for entry in self.blocks.iter().rev() {
            if entry.created_at > cut {
                continue;
            }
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
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            if let Some(row) = block.point_entry_at_cut(t, &entry.retractions, cut) {
                return Ok(row.map(|value| value.to_owned()));
            }
        }
        Ok(None)
    }

    /// MVCC inclusive range scan `[t0, t1]` as of `cut`, pruning blocks created after `cut` or ruled out
    /// by `PageZoneMap` BEFORE fetching or decoding.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t0: i64,
        t1: i64,
        cut: Version,
        filter: &ZoneMapFilter<'_>,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<(i64, Option<TimeSeriesValue>)>> {
        admit_cut(self.retained_floor, cut)?;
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
            if entry.created_at > cut {
                continue;
            }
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
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            for (ts, val) in block.range_scan_at(t0, t1, &entry.retractions, cut) {
                results.push((ts, val.map(|v| v.to_owned())));
            }
        }
        results.sort_by_key(|(ts, _)| *ts);
        Ok(results)
    }

    /// Retracts a batch of timestamps at `committed_at` across intersecting blocks created at or before
    /// `committed_at`, returning newly retracted row count and durable [`CutRetractionDelta`]s.
    pub async fn retract_batch(
        &mut self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        timestamps: &[i64],
        committed_at: Version,
    ) -> Result<StoreRetractOutcome> {
        let Some((&min_ts, &max_ts)) = timestamps.iter().min().zip(timestamps.iter().max()) else {
            return Ok(StoreRetractOutcome::default());
        };
        let mut outcome = StoreRetractOutcome::default();
        // Publish each mask and its evidence together before the next await.
        for index in 0..self.blocks.len() {
            let entry = self.block_mut(index)?;
            if entry.created_at > committed_at {
                continue;
            }
            if !entry.decision_for_span(min_ts, max_ts, &ZoneMapFilter::unrestricted()).may_match() {
                continue;
            }
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            let mask = block.build_retraction_mask(timestamps).into_roaring();
            if let Some((added, delta)) = entry.retract_at(committed_at, mask)? {
                self.refresh_masks(index, &delta.retracted);
                outcome.retracted_rows += added;
                outcome.deltas.push(delta);
            }
        }
        Ok(outcome)
    }

    /// Retracts all timestamps in inclusive `[t0, t1]` at `committed_at` across intersecting blocks
    /// created at or before `committed_at`, returning durable [`CutRetractionDelta`]s.
    pub async fn retract_range(
        &mut self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t0: i64,
        t1: i64,
        committed_at: Version,
    ) -> Result<StoreRetractOutcome> {
        if t0 > t1 {
            return Ok(StoreRetractOutcome::default());
        }
        let mut outcome = StoreRetractOutcome::default();
        // Publish each mask and its evidence together before the next await.
        for index in 0..self.blocks.len() {
            let entry = self.block_mut(index)?;
            if entry.created_at > committed_at {
                continue;
            }
            if !entry.decision_for_span(t0, t1, &ZoneMapFilter::unrestricted()).may_match() {
                continue;
            }
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            let mask = block.build_range_retraction_mask(t0, t1);
            if let Some((added, delta)) = entry.retract_at(committed_at, mask)? {
                self.refresh_masks(index, &delta.retracted);
                outcome.retracted_rows += added;
                outcome.deltas.push(delta);
            }
        }
        Ok(outcome)
    }

    /// Deterministically applies a durable [`CutRetractionDelta`] to the matching block.
    pub fn apply_retraction_delta(&mut self, delta: &CutRetractionDelta) -> Result<usize> {
        let &index = self.by_id.get(&delta.block_id)
            .ok_or_else(|| invalid("CutRetractionDelta references an unknown block_id"))?;
        let added = self.block_mut(index)?.apply_retraction_delta(delta)?;
        if added != 0 { self.refresh_masks(index, &delta.retracted); }
        Ok(added)
    }

    /// Salt-independent [`ZoneMapQuery`] MVCC point lookup at timestamp `t` as of `cut`.
    #[allow(clippy::too_many_arguments)]
    pub async fn point_at_query(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t: i64,
        cut: Version,
        query: &ZoneMapQuery,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Option<TimeSeriesValue>> {
        admit_cut(self.retained_floor, cut)?;
        if query.valid_range.is_some_and(|range| t < range.from || t >= range.to) {
            return Ok(None);
        }
        for entry in self.blocks.iter().rev() {
            if entry.created_at > cut {
                continue;
            }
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
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            if let Some(row) = block.point_entry_at_cut(t, &entry.retractions, cut) {
                return Ok(row.map(|value| value.to_owned()));
            }
        }
        Ok(None)
    }

    /// Salt-independent [`ZoneMapQuery`] MVCC inclusive range scan `[t0, t1]` as of `cut`.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_query(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t0: i64,
        t1: i64,
        cut: Version,
        query: &ZoneMapQuery,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<(i64, Option<TimeSeriesValue>)>> {
        admit_cut(self.retained_floor, cut)?;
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
            if entry.created_at > cut {
                continue;
            }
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
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            for (ts, val) in block.range_scan_at(t0, t1, &entry.retractions, cut) {
                results.push((ts, val.map(|v| v.to_owned())));
            }
        }
        results.sort_by_key(|(ts, _)| *ts);
        Ok(results)
    }

    /// Exports live rows of primary column 0 matching inclusive `[t0, t1]`, `cut`, and `query` as Arrow [`RecordBatch`]es.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_record_batches(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t0: i64,
        t1: i64,
        cut: Version,
        value_col_name: &str,
        query: &ZoneMapQuery,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<RecordBatch>> {
        admit_cut(self.retained_floor, cut)?;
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
            if entry.created_at > cut {
                continue;
            }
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
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            let batch = block.to_record_batch_range_renamed_at(t0, t1, value_col_name, &entry.retractions, cut)?;
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
        Ok(batches)
    }

    /// Exports live rows of a multi-column `RTDBTS03` measurement bundle matching `[t0, t1]`, `cut`,
    /// optional `projection`, and `query` as Arrow [`RecordBatch`]es.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_bundle_batches(
        &self,
        storage: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        t0: i64,
        t1: i64,
        cut: Version,
        projection: Option<&[&str]>,
        query: &ZoneMapQuery,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> Result<Vec<RecordBatch>> {
        admit_cut(self.retained_floor, cut)?;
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
            if entry.created_at > cut {
                continue;
            }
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
            let (block, _charge) = entry.load_raw(storage, memory).await?;
            let batch = match projection {
                Some(cols) => block.to_record_batch_projected_range_at(t0, t1, &entry.retractions, cut, cols)?,
                None => block.to_record_batch_range_at(t0, t1, &entry.retractions, cut)?,
            };
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
        Ok(batches)
    }

    /// The manifest admits the cut before changing any series.
    fn rewind(&mut self, cut: Version) {
        self.blocks.retain(|entry| entry.created_at <= cut);
        self.by_id = self.blocks.iter().enumerate().map(|(i, b)| (b.block_id, i)).collect();
        self.inline.truncate(self.blocks.len());
        // Inline blocks are strictly ordered, so rewind only removes a suffix.
        self.slots.retain(|_, chain| {
            chain.truncate(chain.partition_point(|(block, _)| *block < self.blocks.len()));
            !chain.is_empty()
        });
        for entry in &mut self.blocks {
            entry.rewind(cut);
        }
        if self.evidence.as_ref().is_some_and(|view| view.since > cut) { self.rebuild_evidence(); }
    }

    /// Compacts all blocks' retraction deltas committed at or below `floor` into their base roaring bitmaps.
    fn compact_through(&mut self, floor: Version) {
        self.retained_floor = floor.0;
        for entry in &mut self.blocks {
            entry.compact_through(floor);
        }
        if let Some(view) = &mut self.evidence
            && let Some(last) = self.blocks.iter().map(PersistedTimeSeriesBlock::last_change).max()
        {
            view.since = last;
        }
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

/// Summary statistics for one persisted `valid: "instant"` series at a specific MVCC cut.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InstantSeriesStats {
    pub blocks: usize,
    pub total_rows: usize,
    pub retracted_rows: usize,
    pub live_rows: usize,
    pub encoded_bytes: u64,
}

/// Durable WAL / log-fold delta for MVCC `valid: "instant"` series mutations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstantSeriesDelta {
    Transaction {
        version: Version,
        registrations: Vec<TableRef>,
        edits: Vec<Edit>,
    },
    RegisterTable {
        table: TableRef,
    },
    AppendBlock {
        key: InstantSeriesKey,
        block: PersistedTimeSeriesBlock,
    },
    RetractBlock {
        key: InstantSeriesKey,
        delta: CutRetractionDelta,
    },
    CompactThrough {
        floor: Version,
    },
}

impl Schema for InstantSeriesDelta {
    const NAME: &'static str = INSTANT_SERIES_DELTA_NAME;
    const ID: SchemaId = INSTANT_SERIES_DELTA_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let kind = match self {
            Self::Transaction { version, registrations, edits } =>
                delta_wire::Kind::Transaction(delta_wire::Transaction {
                    version: version.0,
                    registrations: registrations.iter().map(|table| delta_wire::RegisterTable {
                        schema: table.schema.clone(), table: table.table.clone(),
                    }).collect(),
                    edits: edits.iter().map(encode_edit).collect(),
                }),
            Self::RegisterTable { table } => {
                if table.schema.is_empty() || table.table.is_empty() {
                    return Err(invalid("InstantSeriesDelta table requires non-empty schema and table names"));
                }
                delta_wire::Kind::RegisterTable(delta_wire::RegisterTable {
                    schema: table.schema.clone(),
                    table: table.table.clone(),
                })
            }
            Self::AppendBlock { key, block } => {
                block.validate()?;
                delta_wire::Kind::AppendBlock(delta_wire::AppendBlock {
                    schema: key.table.schema.clone(),
                    table: key.table.table.clone(),
                    place: key.place.clone(),
                    series_id: key.series_id.clone(),
                    block: Some(encode_block_entry(block)?),
                })
            }
            Self::RetractBlock { key, delta } => delta_wire::Kind::RetractBlock(delta_wire::RetractBlock {
                schema: key.table.schema.clone(),
                table: key.table.table.clone(),
                place: key.place.clone(),
                series_id: key.series_id.clone(),
                cut_retraction_delta: delta.encode()?,
            }),
            Self::CompactThrough { floor } => delta_wire::Kind::CompactThrough(delta_wire::CompactThrough {
                floor: floor.0,
            }),
        };
        Ok(proto::InstantSeriesDelta { kind: Some(kind) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let msg = proto::InstantSeriesDelta::decode(bytes).map_err(malformed)?;
        let kind = msg.kind.ok_or_else(|| invalid("InstantSeriesDelta missing kind"))?;
        match kind {
            delta_wire::Kind::Transaction(tx) => Ok(Self::Transaction {
                version: Version(tx.version),
                registrations: tx.registrations.into_iter().map(|reg| decode_table_ref(reg.schema, reg.table)).collect::<Result<_>>()?,
                edits: tx.edits.into_iter().map(decode_edit).collect::<Result<_>>()?,
            }),
            delta_wire::Kind::RegisterTable(reg) => {
                let table = decode_table_ref(reg.schema, reg.table)?;
                Ok(Self::RegisterTable { table })
            }
            delta_wire::Kind::AppendBlock(app) => {
                let table = decode_table_ref(app.schema, app.table)?;
                let block = decode_block_entry(
                    app.block.ok_or_else(|| invalid("InstantSeriesDelta AppendBlock missing block entry"))?,
                )?;
                Ok(Self::AppendBlock {
                    key: InstantSeriesKey::new(table, app.place, app.series_id),
                    block,
                })
            }
            delta_wire::Kind::RetractBlock(ret) => {
                let table = decode_table_ref(ret.schema, ret.table)?;
                let delta = CutRetractionDelta::decode_exact(&ret.cut_retraction_delta)?;
                Ok(Self::RetractBlock {
                    key: InstantSeriesKey::new(table, ret.place, ret.series_id),
                    delta,
                })
            }
            delta_wire::Kind::CompactThrough(comp) => Ok(Self::CompactThrough {
                floor: Version(comp.floor),
            }),
        }
    }
}

/// Durable MVCC manifest of all `valid: "instant"` tables, immutable `RTDBTS03` block descriptors,
/// and cut-stamped roaring retraction deltas.
///
/// Carried on the sealed schema page of [`crate::history::IndexHead`] / [`crate::history::DbHead`]
/// (omitted completely from checkpoints when empty) and deterministically preserved across
/// recovery, checkpoint restore, fork inheritance, and in-place restore.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InstantSeriesManifest {
    retained_floor: u64,
    pub registered_tables: BTreeMap<TableRef, Version>,
    /// Ordered transaction edits at or above the feed floor. Purging never renumbers a surviving event.
    pub events: BTreeMap<Version, Vec<(u64, rtdb_typed::instant::Edit)>>,
    pub series: BTreeMap<InstantSeriesKey, PersistedTimeSeriesStore>,
    /// The newest erase at or above the feed floor that removed a sample of the place. No event tells of it, so the feed of
    /// a reader who may hold the sample ends there. A reaction of the place is woken by it.
    pub erased: BTreeMap<TableRef, BTreeMap<Vec<u8>, Version>>,
}

fn reduce_ops<'a>(ops: impl IntoIterator<Item = &'a Op>) -> Reduction {
    let mut reduction = Reduction::default();
    for op in ops { reduction.push(op); }
    reduction
}

impl PersistedTimeSeriesStore {
    /// Each live start carries the first physical mask still owed by a later edit.
    fn require_creations(
        &self, floor: Version, mut history: BTreeMap<Version, Vec<&Op>>,
        outside: &impl Fn(Version) -> bool, undone: &UndoneVersions,
    ) -> Result<()> {
        let anchor = reduce_ops(history.remove(&floor).unwrap_or_default());
        let count = self.blocks.iter().take_while(|block| block.created_at <= floor).count();
        let mut live = self.settled_ends(floor, count, anchor, outside, undone)?;
        let mut blocks = self.blocks.iter().skip(count);
        for (at, ops) in history {
            let change = reduce_ops(ops);
            for (lo, hi) in change.displaced() {
                while let Some((&start, &end)) = live.range(lo..=hi).next() {
                    if !ends_with(Some(end), at) {
                        return Err(invalid("Transaction mask differs from its first displacing edit"));
                    }
                    live.remove(&start);
                }
            }
            if change.append.is_empty() { continue; }
            let block = blocks.next().ok_or_else(|| invalid("Missing transaction block"))?;
            live.extend(block.created_ends(at, floor, change.append)?);
        }
        if blocks.next().is_some() || live.values().any(|end| !end.is_live()) {
            return Err(invalid("Transaction block or mask has no retained edit"));
        }
        Ok(())
    }

    /// The end of each start that the first `count` blocks, made at or below the floor, show at the floor.
    /// The floor has already absorbed its own displacements, but its Puts still
    /// have feed evidence and can share a block with much older starts.
    fn settled_ends(
        &self, floor: Version, count: usize, mut anchor: Reduction,
        outside: &impl Fn(Version) -> bool, undone: &UndoneVersions,
    ) -> Result<BTreeMap<i64, SlotEnd>> {
        let mut live = BTreeMap::<i64, SlotEnd>::new();
        let mut prior = 0u64;
        for (index, block) in self.blocks.iter().enumerate().take(count) {
            if outside(block.created_at) {
                return Err(invalid("Settled transaction creation outside selected history"));
            }
            let ends = block.inline_mask_positions(floor)?;
            let crossing = undone.reach(block.created_at.0, prior.saturating_add(1));
            let decoded = (crossing || block.created_at == floor).then(|| block.sample_block(held_by_the_head)).transpose()?;
            for (slot, &start) in self.inline.get(index).ok_or_else(|| invalid("Missing inline block extent"))?.starts.iter().enumerate() {
                let mut sample = None;
                if let Some(columns) = &decoded {
                    let (origin, row) = PersistedTimeSeriesBlock::versioned_at(columns, slot, block.created_at)?;
                    if outside(origin) {
                        return Err(invalid("Packed transaction sample belongs to an undone version"));
                    }
                    if origin == floor {
                        sample = Some(Settled::AtFloor { written: anchor.append.remove(&start).as_ref() == Some(&row) });
                    }
                }
                let sample = sample.unwrap_or_else(|| Settled::Older { displaced: anchor.masks(start) });
                let owed = settled(live.remove(&start), sample, ends.of(slot)).map_err(|unsettled| invalid(match unsettled {
                    Unsettled::NotWritten => "Packed floor sample differs from its creating edit",
                    Unsettled::NotSealed => "Missing sealed displacement of a retained start",
                }))?;
                if let Some(end) = owed { live.insert(start, end); }
            }
            prior = block.created_at.0;
        }
        if !anchor.append.is_empty() {
            return Err(invalid("Missing packed floor sample"));
        }
        Ok(live)
    }
}

impl PersistedTimeSeriesBlock {
    /// The end of each start of this block, which holds exactly what the edits at `at` put.
    fn created_ends(&self, at: Version, floor: Version, put: BTreeMap<i64, Sample>) -> Result<Vec<(i64, SlotEnd)>> {
        if self.created_at != at || self.row_count != put.len() {
            return Err(invalid("Transaction block differs from the creation sequence"));
        }
        let ends = self.inline_mask_positions(floor)?;
        let decoded = self.sample_block(held_by_the_head)?;
        put.into_iter().enumerate().map(|(slot, (start, row))| {
            if Self::sample_at(&decoded, slot)? != row {
                return Err(invalid("Transaction sample differs from its creating edit"));
            }
            Ok((start, ends.of(slot)))
        }).collect()
    }

    // Detached stores may receive older deltas late. Once a bit is set,
    // a later occurrence cannot change any cut, even after rewind.
    fn slot_ends(&self) -> SlotEnds {
        let mut ends = SlotEnds::live(self.row_count);
        for slot in self.retractions.base().iter() { ends.seal(slot); }
        for (at, bits) in self.retractions.deltas() {
            for slot in bits.iter() { ends.displace(slot, *at); }
        }
        ends
    }

    fn inline_mask_positions(&self, floor: Version) -> Result<SlotEnds> {
        if !matches!(self.source, BlockSource::Inline(_)) {
            return Err(invalid("Expected inline transaction history"));
        }
        let ends = self.slot_ends();
        for (at, bits) in self.retractions.deltas() {
            if !mask_follows(*at, floor, self.created_at) || bits.iter().any(|slot| !ends.of(slot as usize).is_at(*at)) {
                return Err(invalid("Expected a single first displacement after creation and floor"));
            }
        }
        Ok(ends)
    }
}

impl InstantSeriesManifest {
    /// Rewind physically discards undone starts and masks. A valid block
    /// descriptor alone cannot establish that its origins survived a restore.
    pub(crate) fn require_history(&self, head: Version, floor: u64, spans: impl Iterator<Item = UndoneSpan>) -> Result<()> {
        if self.retained_floor != floor {
            return Err(invalid("Instant series floor differs from the raised history floor"));
        }
        if self.is_empty() { return Ok(()); }
        let mut undone = UndoneVersions::new();
        for span in spans { undone.enter(span); }
        let outside = |v: Version| v > head || undone.undid(v.0);
        if self.events.keys().chain(self.registered_tables.values()).any(|&v| outside(v)) {
            return Err(invalid("Instant series checkpoint registration or event outside selected history"));
        }
        // A restore undoes the batch of an erase and not the erase, so its mark may lie in an undone interval.
        if self.erased.values().flat_map(BTreeMap::values).any(|&at| at > head) {
            return Err(invalid("Instant series erase above the head"));
        }
        // A series can disappear entirely after erasure, leaving point edits.
        // Walk the union, so omitting the last block cannot hide an owed Put.
        let mut edits = BTreeMap::<InstantSeriesKey, BTreeMap<Version, Vec<&Op>>>::new();
        for (&version, events) in &self.events {
            for (_, edit) in events {
                let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
                edits.entry(key).or_default().entry(version).or_default().push(&edit.op);
            }
        }
        for (key, store) in &self.series {
            let history = edits.remove(key).unwrap_or_default();
            store.require_creations(Version(floor), history, &outside, &undone)?;
        }
        for history in edits.into_values() {
            if history.into_values().any(|ops| !reduce_ops(ops).append.is_empty()) {
                return Err(invalid("Missing series for retained transaction starts"));
            }
        }
        Ok(())
    }

    /// A replay needs the original basis as well as today's selection.
    pub fn check_retained_version(&self, cut: Version) -> Result<()> {
        admit_cut(self.retained_floor, cut)
    }

    pub fn record_edits(&mut self, version: Version, edits: &[rtdb_typed::instant::Edit]) {
        if edits.is_empty() { return; }
        self.events.insert(version, edits.iter().cloned().enumerate().map(|(i, edit)| (i as u64, edit)).collect());
    }

    pub fn purge_events(&mut self, closed: impl Fn(&rtdb_value::unit_digest::UnitDigest) -> bool) {
        for (_, edit) in self.events.values_mut().flatten() {
            rtdb_typed::changes::purge_series_event(edit, &closed);
        }
    }

    pub fn select_samples(
        &self, query: &rtdb_typed::query::Query, at: Version, time: rtdb_value::timestamp::Timestamp,
        access: rtdb_value::labels::RowAccess<'_>, visibility: Option<&str>,
        closed: impl Fn(&rtdb_value::unit_digest::UnitDigest) -> bool, budget: &mut impl rtdb_typed::read::Admission,
        purpose: rtdb_typed::read::series::Purpose,
    ) -> Result<rtdb_typed::read::series::Selection> {
        self.check_retained_version(at)?;
        let mut zones = ZoneMapQuery::unrestricted();
        if visibility == Some("label") && let rtdb_value::labels::RowAccess::Labels(labels) = access {
            zones = zones.with_labels(rtdb_format::zone_map::LabelDomain::Any, labels.iter().cloned());
        }
        use rtdb_typed::read::series;
        let table = query.predicate.table.table_ref();
        series::select(query, |(place, id)| {
            let lower = InstantSeriesKey::new(table.clone(), place.clone(), id.clone());
            let (key, store) = self.series.range(lower..).next()?;
            (key.table == table).then(|| ((key.place.clone(), key.series_id.clone()), sample_retention::Cursor::new(store, at, &zones)))
        }, time, access, visibility, closed, budget, purpose)
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.retained_floor == 0 && self.events.is_empty() && self.registered_tables.is_empty() && self.series.is_empty()
            && self.erased.is_empty()
    }

    /// The places of `table` that lost a sample to an erase at or above the feed floor, each with the newest such erase.
    pub fn erased_places(&self, table: &TableRef) -> impl Iterator<Item = (&[u8], Version)> {
        self.erased.get(table).into_iter().flatten().map(|(place, &at)| (place.as_slice(), at))
    }

    /// The places that lost a sample to the erase at `version`, while it is the newest one of its place.
    pub fn erased_by(&self, version: Version) -> impl Iterator<Item = (&TableRef, &[u8])> {
        self.erased.iter().flat_map(move |(table, places)| places.iter()
            .filter(move |(_, at)| **at == version).map(move |(place, _)| (table, place.as_slice())))
    }

    fn retain_erased(&mut self, keep: impl Fn(Version) -> bool) {
        self.erased.retain(|_, places| {
            places.retain(|_, at| keep(*at));
            !places.is_empty()
        });
    }

    pub fn is_instant_series_table(&self, table: &TableRef) -> bool {
        self.registered_tables.contains_key(table)
    }

    pub fn series_store(&self, key: &InstantSeriesKey) -> Option<&PersistedTimeSeriesStore> {
        self.series.get(key)
    }

    /// All live immutable `RTDBTS03` block object keys referenced by this manifest.
    pub fn object_keys(&self) -> BTreeSet<ObjectKey> {
        self.series
            .values()
            .flat_map(|store| store.blocks().iter().filter_map(|b| match &b.source {
                BlockSource::Object(key) => Some(key.clone()),
                BlockSource::Inline(_) => None,
            }))
            .collect()
    }

    fn store_mut(&mut self, key: InstantSeriesKey) -> &mut PersistedTimeSeriesStore {
        self.series.entry(key).or_insert_with(|| PersistedTimeSeriesStore {
            retained_floor: self.retained_floor, ..Default::default()
        })
    }

    fn require_transaction_version(&self, version: Version) -> Result<()> {
        if version.0 <= self.retained_floor {
            return Err(invalid("Transaction does not follow the retained series floor"));
        }
        Ok(())
    }

    /// Deterministically applies one durable [`InstantSeriesDelta`].
    pub fn apply_delta(&mut self, delta: &InstantSeriesDelta) -> Result<()> {
        match delta {
            InstantSeriesDelta::Transaction { version, registrations, edits } => {
                self.require_transaction_version(*version)?;
                let mut next = self.clone();
                for table in registrations {
                    next.registered_tables.entry(table.clone()).or_insert(*version);
                }
                let mut reductions = BTreeMap::new();
                for edit in edits {
                    let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
                    if !edit.valid() || !next.is_instant_series_table(&key.table) {
                        return Err(invalid("Invalid or unregistered series edit"));
                    }
                    reductions.entry(key).or_insert_with(Reduction::default).push(&edit.op);
                }
                for (key, reduction) in reductions {
                    if let Some(store) = next.series.get_mut(&key) {
                        if store.blocks.last().is_some_and(|b| b.created_at >= *version)
                            || store.blocks.first().is_some_and(|b| matches!(b.source, BlockSource::Object(_)))
                        {
                            return Err(invalid("Expected ordered transaction blocks"));
                        }
                        let mut masks = BTreeMap::<usize, RoaringBitmap>::new();
                        for (first, last) in reduction.displaced() {
                            for (_, chain) in store.slots.range(first..=last) {
                                if let Some(&(index, slot)) = chain.last() {
                                    masks.entry(index).or_default().insert(slot);
                                }
                            }
                        }
                        for (index, mask) in masks {
                            if store.block_mut(index)?.retract_at(*version, mask)?.is_some()
                                && let Some(view) = &mut store.evidence
                            {
                                view.since = view.since.max(*version);
                            }
                        }
                        if let Some(view) = &mut store.evidence {
                            for (lo, hi) in reduction.displaced() { view.index.remove(lo, hi); }
                        }
                    }
                    if !reduction.append.is_empty() {
                        let samples = reduction.append.into_values().collect::<Vec<_>>();
                        let block = PersistedTimeSeriesBlock::from_samples(*version, &samples)?;
                        next.store_mut(key).append_entry(block)?;
                    }
                }
                next.record_edits(*version, edits);
                *self = next;
                Ok(())
            }
            InstantSeriesDelta::RegisterTable { table } => {
                self.registered_tables.entry(table.clone()).or_insert(Version(0));
                Ok(())
            }
            InstantSeriesDelta::AppendBlock { key, block } => {
                let registered = self.registered_tables.get(&key.table).copied().unwrap_or(block.created_at);
                self.store_mut(key.clone()).append_registered(block.clone(), registered)?;
                self.registered_tables.entry(key.table.clone()).or_insert(registered);
                Ok(())
            }
            InstantSeriesDelta::RetractBlock { key, delta } => {
                let store = self
                    .series
                    .get_mut(key)
                    .ok_or_else(|| invalid("InstantSeriesDelta RetractBlock names an absent series"))?;
                store.apply_retraction_delta(delta)?;
                Ok(())
            }
            InstantSeriesDelta::CompactThrough { floor } => {
                self.compact_through(*floor)
            }
        }
    }

    /// Reconstructs a manifest deterministically by replaying a sequence of [`InstantSeriesDelta`]s.
    pub fn replay<'a>(deltas: impl IntoIterator<Item = &'a InstantSeriesDelta>) -> Result<Self> {
        let mut manifest = Self::default();
        for delta in deltas {
            manifest.apply_delta(delta)?;
        }
        Ok(manifest)
    }

    /// Returns a cut-capped copy for fork inheritance at `cut`: retains only blocks created at or
    /// before `cut` and caps every block's [`VersionedRetractions`] at `cut`.
    pub fn through(&self, cut: Version) -> Result<Self> {
        let mut capped = self.clone();
        capped.rewind(cut)?;
        // The child's own cursors begin with its birth, and no cut of it shows a sample erased before.
        capped.retain_erased(|at| at <= cut);
        Ok(capped)
    }

    /// The restore to `cut`. An erase above it stays applied, and so does its mark.
    pub fn rewind(&mut self, cut: Version) -> Result<()> {
        admit_cut(self.retained_floor, cut)?;
        self.registered_tables.retain(|_, at| *at <= cut);
        let registered = &self.registered_tables;
        self.erased.retain(|table, _| registered.contains_key(table));
        self.events.retain(|at, _| *at <= cut);
        self.series.retain(|_, store| {
            store.rewind(cut);
            !store.is_empty()
        });
        Ok(())
    }

    /// Stage every replacement before dropping any feed history or installing a base mask.
    pub fn compact_through(&mut self, floor: Version) -> Result<()> {
        admit_cut(self.retained_floor, floor)?;
        let series = self.series.iter().map(|(key, store)| {
            Ok((key.clone(), store.merge_settled(floor)?))
        }).collect::<Result<BTreeMap<_, _>>>()?;
        self.series = series;
        self.retained_floor = floor.0;
        // A feed page may have stopped inside the floor commit. Its event
        // anchor still selects the rest of that commit after a restart.
        self.events.retain(|at, _| *at >= floor);
        self.retain_erased(|at| at >= floor);
        Ok(())
    }

    /// Returns block/row/retraction statistics for `key` as observed at MVCC `cut`.
    pub fn series_stats_at(&self, key: &InstantSeriesKey, cut: Version) -> Result<Option<InstantSeriesStats>> {
        admit_cut(self.retained_floor, cut)?;
        let Some(store) = self.series.get(key) else { return Ok(None) };
        let mut stats = InstantSeriesStats::default();
        for block in store.blocks() {
            if block.created_at > cut {
                continue;
            }
            stats.blocks += 1;
            stats.total_rows += block.row_count;
            stats.retracted_rows += block.retractions.retracted_count_at(cut);
            stats.encoded_bytes += block.encoded_bytes;
        }
        stats.live_rows = stats.total_rows.saturating_sub(stats.retracted_rows);
        Ok((stats.blocks > 0).then_some(stats))
    }

    /// Encodes this manifest (including an empty manifest) for standalone durable snapshot persistence.
    pub fn encode_standalone(&self) -> Result<Vec<u8>> {
        Ok(encode_manifest_proto(self)?.encode_to_vec())
    }

    /// Decodes a standalone encoded manifest (accepting an empty manifest).
    pub fn decode_standalone(bytes: &[u8]) -> Result<Self> {
        let msg = proto::InstantSeriesManifest::decode(bytes).map_err(malformed)?;
        decode_manifest_proto(msg)
    }

    /// Direct MVCC point lookup against this manifest at `cut`.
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
        admit_cut(self.retained_floor, cut)?;
        let Some(store) = self.series.get(key) else {
            return Ok(None);
        };
        store.point_at_query(storage, memory, t, cut, query, stats).await
    }

    /// Direct MVCC inclusive range scan `[t0, t1]` against this manifest at `cut`.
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
        admit_cut(self.retained_floor, cut)?;
        let Some(store) = self.series.get(key) else {
            return Ok(Vec::new());
        };
        store.range_scan_query(storage, memory, t0, t1, cut, query, stats).await
    }

    /// Direct MVCC Arrow `RecordBatch` range scan against this manifest at `cut`.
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
        admit_cut(self.retained_floor, cut)?;
        let Some(store) = self.series.get(key) else {
            return Ok(Vec::new());
        };
        store
            .range_scan_record_batches(storage, memory, t0, t1, cut, value_col_name, query, stats)
            .await
    }

    /// Direct MVCC multi-column Arrow `RecordBatch` bundle scan against this manifest at `cut`.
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
        admit_cut(self.retained_floor, cut)?;
        let Some(store) = self.series.get(key) else {
            return Ok(Vec::new());
        };
        store
            .range_scan_bundle_batches(storage, memory, t0, t1, cut, projection, query, stats)
            .await
    }
}

impl Schema for InstantSeriesManifest {
    const NAME: &'static str = INSTANT_SERIES_MANIFEST_NAME;
    const ID: SchemaId = INSTANT_SERIES_MANIFEST_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.is_empty() {
            return Err(invalid("An empty instant series manifest is omitted from checkpoints"));
        }
        Ok(encode_manifest_proto(self)?.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let msg = proto::InstantSeriesManifest::decode(bytes).map_err(malformed)?;
        let manifest = decode_manifest_proto(msg)?;
        if manifest.is_empty() {
            return Err(invalid("An instant series manifest checkpoint section must not be empty"));
        }
        Ok(manifest)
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
    #[cfg(any(test, feature = "test-support"))]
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

    /// Encodes and persists an Arrow [`RecordBatch`] directly into a native `RTDBTS03` block at `committed_at`.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_record_batch(
        &self,
        storage: &Arc<BufferPool>,
        key: InstantSeriesKey,
        batch: &RecordBatch,
        ts_col: &str,
        value_col: &str,
        committed_at: Version,
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<InstantSeriesWriteReceipt> {
        let block = TimeSeriesBlock::from_record_batch(batch, ts_col, value_col)?;
        self.write_block(storage, key, &block, committed_at, labels, units).await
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

fn encode_manifest_proto(manifest: &InstantSeriesManifest) -> Result<proto::InstantSeriesManifest> {
    let mut registered_tables = Vec::with_capacity(manifest.registered_tables.len());
    for (table, registered_at) in &manifest.registered_tables {
        if table.schema.is_empty() || table.table.is_empty() {
            return Err(invalid("InstantSeriesManifest table requires non-empty schema and table names"));
        }
        registered_tables.push(manifest_wire::TableName {
            registered_at: registered_at.0,
            schema: table.schema.clone(),
            table: table.table.clone(),
        });
    }
    let mut series = Vec::with_capacity(manifest.series.len());
    for (key, store) in &manifest.series {
        if store.retained_floor != manifest.retained_floor {
            return Err(invalid("Series retained floor disagrees with manifest"));
        }
        if key.table.schema.is_empty() || key.table.table.is_empty() {
            return Err(invalid("InstantSeriesManifest series requires non-empty schema and table names"));
        }
        let blocks = store
            .blocks()
            .iter()
            .map(encode_block_entry)
            .collect::<Result<Vec<_>>>()?;
        series.push(manifest_wire::SeriesEntry {
            schema: key.table.schema.clone(),
            table: key.table.table.clone(),
            place: key.place.clone(),
            series_id: key.series_id.clone(),
            blocks,
        });
    }
    let events = manifest.events.iter().flat_map(|(at, edits)| edits.iter().map(move |(ordinal, edit)| {
        manifest_wire::FeedEdit { version: at.0, ordinal: *ordinal, edit: Some(encode_edit(edit)) }
    })).collect();
    let erased = manifest.erased.iter().flat_map(|(table, places)| places.iter().map(|(place, at)| manifest_wire::ErasedPlace {
        schema: table.schema.clone(), table: table.table.clone(), place: place.clone(), erased_at: at.0,
    })).collect();
    Ok(proto::InstantSeriesManifest { retained_floor: manifest.retained_floor, registered_tables, series, events, erased })
}

fn decode_manifest_proto(msg: proto::InstantSeriesManifest) -> Result<InstantSeriesManifest> {
    let mut registered_tables = BTreeMap::new();
    for entry in msg.registered_tables {
        let table = decode_table_ref(entry.schema, entry.table)?;
        if registered_tables.insert(table, Version(entry.registered_at)).is_some() {
            return Err(invalid("InstantSeriesManifest repeats a registered table"));
        }
    }
    let mut series = BTreeMap::new();
    for entry in msg.series {
        let table = decode_table_ref(entry.schema, entry.table)?;
        let key = InstantSeriesKey::new(table, entry.place, entry.series_id);
        let mut store = PersistedTimeSeriesStore { retained_floor: msg.retained_floor, ..Default::default() };
        let registered_at = registered_tables.get(&key.table)
            .ok_or_else(|| invalid("Unregistered series in checkpoint"))?;
        for entry in entry.blocks {
            let block = decode_block_entry(entry)?;
            // A snapshot enumerates each physical descriptor once. Replay's
            // idempotent append would silently union deltas and ignore a second base.
            if store.by_id.contains_key(&block.block_id) {
                return Err(invalid("Repeated instant series block identity"));
            }
            store.append_registered(block, *registered_at)?;
        }
        if series.insert(key, store).is_some() {
            return Err(invalid("InstantSeriesManifest repeats a series key"));
        }
    }
    let mut manifest = InstantSeriesManifest { retained_floor: msg.retained_floor, registered_tables, series, events: BTreeMap::new(), erased: BTreeMap::new() };
    for mark in msg.erased {
        let table = decode_table_ref(mark.schema, mark.table)?;
        let at = Version(mark.erased_at);
        if mark.erased_at == 0 || mark.erased_at < msg.retained_floor
            || manifest.registered_tables.get(&table).is_none_or(|registered| *registered > at)
            || manifest.erased.entry(table).or_default().insert(mark.place, at).is_some()
        {
            return Err(invalid("Invalid instant series erase mark"));
        }
    }
    let mut previous = None;
    for event in msg.events {
        let edit = decode_edit(event.edit.ok_or_else(|| invalid("Missing instant series feed edit"))?)?;
        let at = Version(event.version);
        let position = (at, event.ordinal);
        if event.version == 0 || event.version < msg.retained_floor || previous.is_some_and(|prior| prior >= position)
            || manifest.registered_tables.get(&edit.table.table_ref()).is_none_or(|registered| *registered > at)
        {
            return Err(invalid("Invalid instant series feed position"));
        }
        previous = Some(position);
        manifest.events.entry(at).or_default().push((event.ordinal, edit));
    }
    Ok(manifest)
}

fn encode_block_entry(block: &PersistedTimeSeriesBlock) -> Result<manifest_wire::BlockEntry> {
    block.validate()?;
    let row_count = u32::try_from(block.row_count)
        .map_err(|_| invalid("PersistedTimeSeriesBlock row_count exceeds u32"))?;
    Ok(manifest_wire::BlockEntry {
        block_id: block.block_id.to_vec(),
        source: Some(match &block.source {
            BlockSource::Object(key) => manifest_wire::block_entry::Source::ObjectKey(key.as_str().to_owned()),
            BlockSource::Inline(bytes) => manifest_wire::block_entry::Source::Inline(bytes.to_vec()),
        }),
        encoded_bytes: block.encoded_bytes,
        row_count,
        created_at: block.created_at.0,
        zone_map_salt: block.zone_map_salt.to_vec(),
        zone_map: Some(manifest_wire::PageZoneMap {
            label_bloom_or_bitset: Some(block.zone_map.label_bloom_or_bitset),
            erasure_unit_bloom: Some(block.zone_map.erasure_unit_bloom),
            all_erased_before_epoch: block.zone_map.all_erased_before_epoch,
            min_valid_from: Some(block.zone_map.min_valid_from),
            max_valid_to: Some(block.zone_map.max_valid_to),
            flags: Some(u32::from(block.zone_map.flags)),
            single_unit_salted_tag: block.zone_map.single_unit_salted_tag.map(|tag| tag.to_vec()),
        }),
        versioned_retractions: block.retractions.encode()?,
    })
}

fn decode_block_entry(entry: manifest_wire::BlockEntry) -> Result<PersistedTimeSeriesBlock> {
    let block_id: [u8; 32] = entry
        .block_id
        .try_into()
        .map_err(|_| invalid("PersistedTimeSeriesBlock block_id must be 32 bytes"))?;
    let source = match entry.source.ok_or_else(|| invalid("Missing series block source"))? {
        manifest_wire::block_entry::Source::ObjectKey(key) => BlockSource::Object(ObjectKey::new(key)?),
        manifest_wire::block_entry::Source::Inline(bytes) => BlockSource::Inline(bytes.into()),
    };
    let zone_map_salt: [u8; 32] = entry
        .zone_map_salt
        .try_into()
        .map_err(|_| invalid("PersistedTimeSeriesBlock zone_map_salt must be 32 bytes"))?;
    let zm = entry
        .zone_map
        .ok_or_else(|| invalid("PersistedTimeSeriesBlock missing zone_map"))?;
    let stated = || invalid("PersistedTimeSeriesBlock zone_map must state its blooms, bounds and flags");
    let flags = u8::try_from(zm.flags.ok_or_else(stated)?)
        .map_err(|_| invalid("PersistedTimeSeriesBlock zone_map flags exceed u8"))?;
    let single_unit_salted_tag = zm
        .single_unit_salted_tag
        .map(|bytes| {
            <[u8; 16]>::try_from(bytes.as_slice())
                .map_err(|_| invalid("PersistedTimeSeriesBlock single_unit_salted_tag must be 16 bytes"))
        })
        .transpose()?;
    let zone_map = PageZoneMap {
        label_bloom_or_bitset: zm.label_bloom_or_bitset.ok_or_else(stated)?,
        erasure_unit_bloom: zm.erasure_unit_bloom.ok_or_else(stated)?,
        all_erased_before_epoch: zm.all_erased_before_epoch,
        min_valid_from: zm.min_valid_from.ok_or_else(stated)?,
        max_valid_to: zm.max_valid_to.ok_or_else(stated)?,
        flags,
        single_unit_salted_tag,
    };
    let retractions = VersionedRetractions::decode_exact(&entry.versioned_retractions)?;
    let block = PersistedTimeSeriesBlock {
        block_id,
        source,
        encoded_bytes: entry.encoded_bytes,
        row_count: entry.row_count as usize,
        created_at: Version(entry.created_at),
        zone_map_salt,
        zone_map,
        retractions,
    };
    block.validate().map_err(|refused| block.corrupt(refused.message.as_deref().unwrap_or("A stored series entry is not sound")))?;
    Ok(block)
}

/// The name of a block that travels in the fold. Equal payloads committed twice are different MVCC incarnations.
fn transaction_block_id(created_at: Version, bytes: &[u8]) -> [u8; 32] {
    TimeSeriesBlock::content_block_id(&[&created_at.0.to_be_bytes()[..], bytes].concat())
}

fn decode_table_ref(schema: String, table: String) -> Result<TableRef> {
    if schema.is_empty() || table.is_empty() {
        return Err(invalid("InstantSeries table entry requires non-empty schema and table names"));
    }
    Ok(TableRef::new(schema, table))
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SNAPSHOT, message.to_string())
}

fn malformed(error: prost::DecodeError) -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SNAPSHOT, format!("Malformed instant series protobuf: {error}"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_format::zone_map::{ClosedUnitsFilter, ValidTimeRange, label_bit};
    use rtdb_value::{schema::Framed, unit_digest::UnitDigest};

    use super::*;

    async fn persist(blocks: &[TimeSeriesBlock]) -> (PersistedTimeSeriesStore, Arc<BufferPool>, Arc<MemoryBudget>) {
        let storage = Arc::new(BufferPool::new(
            rtdb_unit_store::memory::writer(), 8 << 20, rtdb_effects::system::monotonic(),
        ));
        let mut store = PersistedTimeSeriesStore::new();
        for (i, block) in blocks.iter().enumerate() {
            let key = ObjectKey::new(&format!("~objects/ts/series-{i}")).unwrap();
            store
                .persist_block(&storage, key, block, Version((i + 1) as u64), &[0x99; 32], &[], &[])
                .await
                .unwrap();
        }
        (store, storage, MemoryBudget::new(16 << 20))
    }

    #[tokio::test]
    async fn a_block_is_funded_from_its_declared_lengths_before_it_is_decompressed() {
        let cell = vec![7; 1 << 20];
        let block = TimeSeriesBlock::from_bytes(vec![1], std::slice::from_ref(&cell)).unwrap();
        let (store, storage, memory) = persist(std::slice::from_ref(&block)).await;
        let entry = &store.blocks()[0];
        assert!(entry.encoded_bytes < 1 << 16);

        let room_for_one_copy = MemoryBudget::new((1 << 20) + (1 << 19));
        let refused = entry.load_raw(&storage, &room_for_one_copy).await.unwrap_err();
        assert!(refused.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
        assert_eq!(room_for_one_copy.used_bytes(), 0);

        let (loaded, charge) = entry.load_raw(&storage, &memory).await.unwrap();
        assert_eq!(loaded, block);
        assert!(memory.peak_bytes() >= 2 << 20);
        assert_eq!(charge.bytes(), block.estimated_memory_bytes());
    }

    #[tokio::test]
    async fn a_block_that_its_entry_does_not_describe_is_a_corrupt_object() -> Result<()> {
        let blocks = [TimeSeriesBlock::from_i64(vec![5, 9], vec![1, 2])?, TimeSeriesBlock::from_i64(vec![5, 8], vec![1, 2])?];
        let (store, storage, memory) = persist(&blocks).await;
        let [entry, other] = store.blocks() else { panic!("two blocks") };
        let edits: [&dyn Fn(&mut PersistedTimeSeriesBlock); 4] = [
            &|entry| (entry.source, entry.encoded_bytes) = (other.source.clone(), other.encoded_bytes),
            &|entry| entry.row_count = 3,
            &|entry| entry.zone_map.min_valid_from = 6,
            &|entry| entry.zone_map.max_valid_to = 9,
        ];
        for edit in edits {
            let mut wrong = entry.clone();
            edit(&mut wrong);
            let refused = wrong.load_raw(&storage, &memory).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::CORRUPT_PAGE);
            assert!(refused.context.contains_key("key") && refused.context.contains_key("block"));
        }
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn a_stored_entry_that_would_hide_its_block_is_a_corrupt_object() -> Result<()> {
        let (store, _, _) = persist(&[TimeSeriesBlock::from_i64(vec![5], vec![17])?]).await;
        let edits: [fn(&mut manifest_wire::BlockEntry); 5] = [
            |entry| entry.row_count = 0,
            |entry| entry.zone_map.as_mut().unwrap().flags = Some(0x80),
            |entry| entry.zone_map.as_mut().unwrap().flags = Some(u32::from(rtdb_format::zone_map::FLAG_EMPTY_PAGE)),
            |entry| entry.zone_map.as_mut().unwrap().single_unit_salted_tag = Some(vec![1; 16]),
            |entry| entry.zone_map.as_mut().unwrap().min_valid_from = Some(7),
        ];
        for edit in edits {
            let mut wire = encode_block_entry(&store.blocks()[0])?;
            edit(&mut wire);
            assert_eq!(decode_block_entry(wire).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        }
        Ok(())
    }

    #[tokio::test]
    async fn checkpoint_cannot_merge_two_masks_for_one_physical_block() -> Result<()> {
        let (store, _, _) = persist(&[TimeSeriesBlock::from_i64(vec![5], vec![17])?]).await;
        let key = InstantSeriesKey::new(TableRef::new("s", "t"), vec![1], vec![2]);
        let mut manifest = InstantSeriesManifest::new();
        manifest.registered_tables.insert(key.table.clone(), Version(1));
        manifest.series.insert(key, store);
        let mut wire = encode_manifest_proto(&manifest)?;
        let blocks = &mut wire.series[0].blocks;
        let mut other = blocks[0].clone();
        other.versioned_retractions = VersionedRetractions::new([0].into_iter().collect()).encode()?;
        blocks.push(other);
        assert!(decode_manifest_proto(wire).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn persisted_series_latest_null_shadows_an_older_value() {
        let older = TimeSeriesBlock::from_i64(vec![5], vec![17]).unwrap();
        let newer = TimeSeriesBlock::from_opt_i64(vec![5], &[None]).unwrap();
        let (store, storage, memory) = persist(&[older, newer]).await;
        let filter = ZoneMapFilter::unrestricted();
        let mut stats = ZoneMapPruningStats::default();
        assert_eq!(store.point_at(&storage, &memory, 5, Version(2), &filter, Some(&mut stats)).await.unwrap(), None);
        assert_eq!(stats.pages_decoded, 1);
        // Historical read at Version(1) still sees the older value before the Version(2) block existed!
        assert_eq!(
            store.point_at(&storage, &memory, 5, Version(1), &filter, None).await.unwrap(),
            Some(TimeSeriesValue::Int64(17))
        );
    }

    #[tokio::test]
    async fn persisted_series_clips_rows_inside_a_partially_matching_page() {
        let block = TimeSeriesBlock::from_i64(vec![1, 2, 3, 4], vec![10, 20, 30, 40]).unwrap();
        let (store, storage, memory) = persist(&[block]).await;
        let filter = ZoneMapFilter::unrestricted().with_valid_range(ValidTimeRange::half_open(2, 4).unwrap());
        assert_eq!(
            store.range_scan(&storage, &memory, 1, 4, Version(1), &filter, None).await.unwrap(),
            vec![(2, Some(TimeSeriesValue::Int64(20))), (3, Some(TimeSeriesValue::Int64(30)))]
        );
        let mut stats = ZoneMapPruningStats::default();
        assert_eq!(store.point_at(&storage, &memory, 4, Version(1), &filter, Some(&mut stats)).await.unwrap(), None);
        assert!(store.range_scan(&storage, &memory, 0, 1, Version(1), &filter, Some(&mut stats)).await.unwrap().is_empty());
        assert_eq!(stats.pages_decoded, 0);
    }

    #[tokio::test]
    async fn persisted_series_includes_the_last_instant_in_reads_and_retractions() {
        let end = i64::MAX;
        let block = TimeSeriesBlock::from_i64(vec![end], vec![42]).unwrap();
        let (mut store, storage, memory) = persist(&[block]).await;
        let filter = ZoneMapFilter::unrestricted();
        let value = Some(TimeSeriesValue::Int64(42));
        assert_eq!(store.point_at(&storage, &memory, end, Version(1), &filter, None).await.unwrap(), value);
        assert_eq!(store.range_scan(&storage, &memory, end - 1, end, Version(1), &filter, None).await.unwrap(), vec![(end, value)]);
        let mut other = store.clone();
        assert_eq!(store.retract_range(&storage, &memory, end, end, Version(2)).await.unwrap().retracted_rows, 1);
        assert_eq!(other.retract_batch(&storage, &memory, &[end], Version(2)).await.unwrap().retracted_rows, 1);
        for series in [store, other] {
            assert_eq!(series.point_at(&storage, &memory, end, Version(1), &filter, None).await.unwrap(), Some(TimeSeriesValue::Int64(42)));
            assert_eq!(series.point_at(&storage, &memory, end, Version(2), &filter, None).await.unwrap(), None);
        }
    }

    #[tokio::test]
    async fn persisted_series_does_not_count_stored_retractions_again() {
        let mut block = TimeSeriesBlock::from_i64(vec![1, 2], vec![10, 20]).unwrap();
        assert_eq!(block.retract_range(1, 1), 1);
        let (mut store, storage, memory) = persist(&[block]).await;
        let mut other = store.clone();
        assert_eq!(store.retract_range(&storage, &memory, 1, 2, Version(2)).await.unwrap().retracted_rows, 1);
        assert_eq!(other.retract_batch(&storage, &memory, &[1, 2], Version(2)).await.unwrap().retracted_rows, 1);
    }

    #[tokio::test]
    async fn persisted_timeseries_blocks_compress_prune_and_match_btreemap_across_retractions() {
        let store_backend = rtdb_unit_store::memory::writer();
        let storage = Arc::new(BufferPool::new(store_backend, 8 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(16 << 20);
        let mut store = PersistedTimeSeriesStore::new();

        let unit_salt = [0x99; 32];
        let mut reference = BTreeMap::<i64, i64>::new();
        let mut total_encoded_bytes = 0usize;

        let block_specs: [(&str, &[u8], &[u8], usize); 3] = [
            ("~objects/ts/block-0", b"sensor-a", b"unit-a", 0),
            ("~objects/ts/block-1", b"sensor-b", b"unit-b", 4_000),
            ("~objects/ts/block-2", b"sensor-c", b"unit-c", 8_000),
        ];

        for (i_blk, (key_name, label, unit, offset)) in block_specs.into_iter().enumerate() {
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
            let entry = store
                .persist_block(&storage, key, &block, Version((i_blk + 1) as u64), &unit_salt, &[label], &[unit_digest])
                .await
                .unwrap();
            total_encoded_bytes += entry.encoded_bytes as usize;
        }

        let raw_bytes = 12_000 * 16;
        let ratio = raw_bytes as f64 / total_encoded_bytes as f64;
        assert!(ratio > 3.0, "expected >3x compression, got {ratio:.2}x");

        let zm_salt = store.blocks()[0].zone_map_salt;
        let only_b = ZoneMapFilter::unrestricted().with_clearance(label_bit(&zm_salt, b"sensor-b"));
        let mut stats = ZoneMapPruningStats::default();
        let all_keys: Vec<i64> = reference.keys().copied().collect();
        let scanned_b = store
            .range_scan(&storage, &memory, all_keys[0], *all_keys.last().unwrap(), Version(3), &only_b, Some(&mut stats))
            .await
            .unwrap();
        assert_eq!(scanned_b.len(), 4_000);
        assert_eq!(stats.pages_considered, 3);
        assert_eq!(stats.pages_skipped_label, 2);
        assert_eq!(stats.pages_decoded, 1);

        let mut pt_stats = ZoneMapPruningStats::default();
        let target_ts = all_keys[9_500];
        let val = store
            .point_at(&storage, &memory, target_ts, Version(3), &ZoneMapFilter::unrestricted(), Some(&mut pt_stats))
            .await
            .unwrap();
        assert_eq!(val, Some(TimeSeriesValue::Int64(reference[&target_ts])));
        assert_eq!(pt_stats.pages_decoded, 1);

        let closed_a = [UnitDigest::of(b"unit-a").0];
        let closed_filter = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed_a));
        let mut closed_stats = ZoneMapPruningStats::default();
        let after_closed = store
            .range_scan(&storage, &memory, all_keys[0], *all_keys.last().unwrap(), Version(3), &closed_filter, Some(&mut closed_stats))
            .await
            .unwrap();
        assert_eq!(after_closed.len(), 8_000);
        assert_eq!(closed_stats.pages_skipped_erased, 1);
        assert_eq!(closed_stats.pages_decoded, 2);

        let snapshot_v3 = reference.clone();

        // Batch-retract 1,000 points at Version(8) + range-retract 500 points at Version(10).
        let batch_ts: Vec<i64> = (0..1_000).map(|i| all_keys[i * 11 + 2]).collect();
        let removed_batch = store.retract_batch(&storage, &memory, &batch_ts, Version(8)).await.unwrap();
        assert_eq!(removed_batch.retracted_rows, 1_000);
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
        let removed_range = store.retract_range(&storage, &memory, r0, r1, Version(10)).await.unwrap();
        assert_eq!(removed_range.retracted_rows, expected_range);

        // Historical read at Version(5) sees ALL 12,000 original points intact!
        let historical = store
            .range_scan(&storage, &memory, all_keys[0], *all_keys.last().unwrap(), Version(5), &ZoneMapFilter::unrestricted(), None)
            .await
            .unwrap();
        assert_eq!(historical.len(), snapshot_v3.len());
        assert_eq!(
            store.point_at(&storage, &memory, batch_ts[0], Version(5), &ZoneMapFilter::unrestricted(), None).await.unwrap(),
            Some(TimeSeriesValue::Int64(snapshot_v3[&batch_ts[0]]))
        );

        // Read at Version(10) matches post-retraction BTreeMap identically!
        let got: Vec<(i64, i64)> = store
            .range_scan(&storage, &memory, all_keys[0], *all_keys.last().unwrap(), Version(10), &ZoneMapFilter::unrestricted(), None)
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

        assert_eq!(
            store.point_at(&storage, &memory, batch_ts[0], Version(8), &ZoneMapFilter::unrestricted(), None).await.unwrap(),
            None
        );
        assert_eq!(
            store.point_at(&storage, &memory, all_keys[5_250], Version(8), &ZoneMapFilter::unrestricted(), None).await.unwrap(),
            Some(TimeSeriesValue::Int64(snapshot_v3[&all_keys[5_250]]))
        );
        assert_eq!(
            store.point_at(&storage, &memory, all_keys[5_250], Version(10), &ZoneMapFilter::unrestricted(), None).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn instant_series_catalog_mvcc_snapshot_isolation_durability_checkpoint_fork_and_restore() {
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

        let mut delta_log = Vec::new();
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
            let committed_at = Version((b + 1) as u64);
            let receipt = if b == 3 {
                let batch = block.to_record_batch("value").unwrap();
                catalog
                    .write_record_batch_with_salt(
                        &storage,
                        series_key.clone(),
                        &batch,
                        "_valid_from",
                        "value",
                        committed_at,
                        &block_salts[b],
                        &[*label],
                        &[],
                    )
                    .await
                    .unwrap()
            } else {
                catalog
                    .write_block_with_salt(
                        &storage,
                        series_key.clone(),
                        &block,
                        committed_at,
                        &block_salts[b],
                        &[*label],
                        &[],
                    )
                    .await
                    .unwrap()
            };
            delta_log.push(receipt.delta);
        }

        let all_ts: Vec<i64> = reference.keys().copied().collect();

        // Read at cut = Version(2) sees only blocks 0 and 1 (2,000 rows).
        assert_eq!(catalog.series_stats_at(&series_key, Version(2)).unwrap().unwrap().blocks, 2);
        assert_eq!(catalog.series_stats_at(&series_key, Version(2)).unwrap().unwrap().live_rows, 2_000);
        assert_eq!(catalog.series_stats_at(&series_key, Version(4)).unwrap().unwrap().live_rows, 4_000);

        // Salt-independent ZoneMapQuery prunes across 4 independently salted blocks.
        let only_zone_2 = ZoneMapQuery::unrestricted().with_labels(LabelDomain::Any, [b"zone-2".to_vec()]);
        let mut lbl_stats = ZoneMapPruningStats::default();
        let scanned_z2 = catalog
            .range_scan(&storage, &memory, &series_key, all_ts[0], *all_ts.last().unwrap(), Version(4), &only_zone_2, Some(&mut lbl_stats))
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
            .range_scan_record_batches(&storage, &memory, &series_key, all_ts[0], *all_ts.last().unwrap(), Version(4), "value", &narrow, Some(&mut vt_stats))
            .await
            .unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 100);
        assert_eq!(vt_stats.pages_skipped_valid_time, 3);
        assert_eq!(vt_stats.pages_decoded, 1);

        // Batch-retract 1,000 points at Version(8) across all 4 blocks.
        let to_retract: Vec<i64> = (0..1_000).map(|i| all_ts[i * 4 + (i % 4)]).collect();
        let retract_receipt = catalog
            .retract_batch(&storage, &memory, &series_key, &to_retract, Version(8))
            .await
            .unwrap();
        assert_eq!(retract_receipt.retracted_rows, 1_000);
        assert_eq!(retract_receipt.deltas.len(), 4);
        delta_log.extend(retract_receipt.deltas);

        // Snapshot at Version(5) STILL sees all 4,000 points!
        assert_eq!(catalog.series_stats_at(&series_key, Version(5)).unwrap().unwrap().live_rows, 4_000);
        assert_eq!(
            catalog.point_at(&storage, &memory, &series_key, to_retract[0], Version(5), &ZoneMapQuery::unrestricted(), None).await.unwrap(),
            Some(TimeSeriesValue::Int64(reference[&to_retract[0]]))
        );
        // Snapshot at Version(8) hides the 1,000 retracted points!
        assert_eq!(catalog.series_stats_at(&series_key, Version(8)).unwrap().unwrap().live_rows, 3_000);
        assert_eq!(
            catalog.point_at(&storage, &memory, &series_key, to_retract[0], Version(8), &ZoneMapQuery::unrestricted(), None).await.unwrap(),
            None
        );

        // Durable delta replay + Framed Schema checkpoint round-trip produce identical state.
        let decoded_deltas: Vec<InstantSeriesDelta> = delta_log
            .iter()
            .map(|d| Framed::encode(d).unwrap().decode().unwrap())
            .collect();
        let replayed = InstantSeriesManifest::replay(&decoded_deltas).unwrap();
        let snap = catalog.snapshot_manifest();
        assert_eq!(replayed, snap);

        let framed_manifest = Framed::encode(&snap).unwrap();
        let reloaded_manifest: InstantSeriesManifest = framed_manifest.decode().unwrap();
        assert_eq!(reloaded_manifest, snap);
        assert!(Framed::encode(&InstantSeriesManifest::default()).is_err());

        // Fork inheritance at Version(5) sees all 4 blocks without the Version(8) retraction.
        let forked = reloaded_manifest.through(Version(5)).unwrap();
        assert_eq!(forked.series_stats_at(&series_key, Version(5)).unwrap().unwrap().live_rows, 4_000);
        assert_eq!(forked.series_stats_at(&series_key, Version(10)).unwrap().unwrap().live_rows, 4_000);

        // In-place restore rewind to Version(2) drops blocks 2..3 and the Version(8) retraction.
        let mut rewound = reloaded_manifest.clone();
        rewound.rewind(Version(2)).unwrap();
        assert_eq!(rewound.series_stats_at(&series_key, Version(10)).unwrap().unwrap().blocks, 2);
        assert_eq!(rewound.series_stats_at(&series_key, Version(10)).unwrap().unwrap().live_rows, 2_000);

        // Compaction through Version(8) folds all deltas into base cleanly.
        let compact_delta = catalog.compact_through(Version(8)).unwrap();
        let mut compacted_replay = replayed.clone();
        compacted_replay.apply_delta(&compact_delta).unwrap();
        assert_eq!(compacted_replay, catalog.snapshot_manifest());
        assert_eq!(
            catalog.point_at(&storage, &memory, &series_key, to_retract[0], Version(8), &ZoneMapQuery::unrestricted(), None).await.unwrap(),
            None
        );
    }
}

fn encode_sample(row: &Sample) -> proto::instant_series_edit::Sample {
    proto::instant_series_edit::Sample {
        at_micros: row.at_micros, label: row.label.clone(), value: row.value.clone(),
        units: row.units.iter().cloned().collect(), accepted_micros: row.accepted_micros,
        expires_micros: row.expires_micros, expires_after_micros: row.expires_after_micros,
    }
}

fn decode_sample(row: proto::instant_series_edit::Sample) -> Result<Sample> {
    if !row.units.is_sorted_by(|left, right| left < right) {
        return Err(invalid("Noncanonical sample unit set"));
    }
    Ok(Sample {
        at_micros: row.at_micros, label: row.label, value: row.value, units: row.units.into_iter().collect(),
        accepted_micros: row.accepted_micros, expires_micros: row.expires_micros, expires_after_micros: row.expires_after_micros,
    })
}

pub fn encode_edit(edit: &Edit) -> proto::InstantSeriesEdit {
    use proto::instant_series_edit::{Op as Wire, Span};
    proto::InstantSeriesEdit {
        schema: edit.table.schema.clone(), table: edit.table.name.clone(),
        place: edit.place.clone(), series_id: edit.series_id.clone(),
        key_payload: edit.key_payload.clone(), label: edit.label.clone(),
        op: Some(match &edit.op {
            Op::Put(row) => Wire::Put(encode_sample(row)),
            Op::Point(t) => Wire::PointMicros(*t),
            Op::Span { from, to } => Wire::Span(Span { from_micros: *from, to_micros: *to }),
        }),
    }
}

pub fn decode_edit(wire: proto::InstantSeriesEdit) -> Result<Edit> {
    use proto::instant_series_edit::Op as Wire;
    let edit = Edit {
        table: rtdb_typed::model::TableName::new(&wire.schema, &wire.table).ok_or_else(|| invalid("Invalid series table"))?,
        place: wire.place, series_id: wire.series_id, key_payload: wire.key_payload, label: wire.label,
        op: match wire.op.ok_or_else(|| invalid("Missing series operation"))? {
            Wire::Put(row) => Op::Put(decode_sample(row)?),
            Wire::PointMicros(t) => Op::Point(t),
            Wire::Span(span) => Op::Span { from: span.from_micros, to: span.to_micros },
        },
    };
    if !edit.valid() { return Err(invalid("Malformed instant series operation")); }
    Ok(edit)
}

impl PersistedTimeSeriesBlock {
    /// Inline blocks are part of the same immutable log decision as their ordinary rows.
    /// No upload, mutable object pointer or second commit is needed to recover an acknowledged edit.
    pub fn from_samples(created_at: Version, samples: &[Sample]) -> Result<Self> {
        Self::from_versioned_samples(created_at, samples, vec![created_at.0 as i64; samples.len()])
    }

    fn versioned_at(block: &TimeSeriesBlock, slot: usize, created_at: Version) -> Result<(Version, Sample)> {
        let origin = match block.column("origin").and_then(|values| values.get(slot)) {
            Some(TimeSeriesValueRef::Int64(v)) if v as u64 <= created_at.0 => Version(v as u64),
            _ => return Err(invalid("Invalid transaction sample origin")),
        };
        Ok((origin, Self::sample_at(block, slot)?))
    }

    fn from_versioned_samples(created_at: Version, samples: &[Sample], origins: Vec<i64>) -> Result<Self> {
        let block = Self::sample_columns(samples, origins)?;
        Ok(Self::describe_samples(created_at, samples, &block, block.encode()?.into()))
    }

    fn sample_columns(samples: &[Sample], origins: Vec<i64>) -> Result<TimeSeriesBlock> {
        if samples.is_empty() || !samples.is_sorted_by(|left, right| left.at_micros < right.at_micros) {
            return Err(invalid("A transaction block requires distinct ordered instants"));
        }
        let values = samples.iter().map(|row| row.value.as_slice()).collect::<Vec<_>>();
        let labels = samples.iter().map(|row| row.label.as_slice()).collect::<Vec<_>>();
        let metadata = samples.iter().map(|row| {
            let mut fields = encode_sample(row);
            fields.value.clear();
            fields.label.clear();
            fields.at_micros = 0;
            fields.encode_to_vec()
        }).collect::<Vec<_>>();
        TimeSeriesBlock::from_columns(samples.iter().map(|row| row.at_micros).collect(), vec![
            ("value".into(), TimeSeriesColumn::from_bytes(&values)?),
            ("label".into(), TimeSeriesColumn::from_bytes(&labels)?),
            ("metadata".into(), TimeSeriesColumn::from_bytes(&metadata)?),
            ("origin".into(), TimeSeriesColumn::Int64(origins)),
        ])
    }

    fn describe_samples(created_at: Version, samples: &[Sample], block: &TimeSeriesBlock, bytes: Arc<[u8]>) -> Self {
        let labels = samples.iter().map(|row| row.label.as_slice()).collect::<Vec<_>>();
        let block_id = transaction_block_id(created_at, &bytes);
        let zone_map_salt = derive_zone_map_salt(&block_id);
        // A mixed page with unbound rows must never acquire an all-rows-bound certificate.
        let units = if samples.iter().any(|row| row.units.is_empty()) { Vec::new() } else {
            samples.iter().flat_map(|row| &row.units).map(|unit| rtdb_value::unit_digest::UnitDigest::of(unit).0).collect()
        };
        Self {
            block_id, created_at, encoded_bytes: bytes.len() as u64, row_count: samples.len(),
            source: BlockSource::Inline(bytes), zone_map_salt,
            zone_map: block.to_zone_map(&zone_map_salt, &labels, &units),
            retractions: VersionedRetractions::empty(),
        }
    }

    fn sample_block(&self, charge: impl FnOnce(usize) -> Result<()>) -> Result<TimeSeriesBlock> {
        let BlockSource::Inline(bytes) = &self.source else { return Err(invalid("Expected a transaction block")); };
        let (block, ()) = TimeSeriesExtents::read(bytes)?.decode_within(charge)?;
        if !self.describes(&block) || !block.timestamps().is_sorted_by(|left, right| left < right) {
            return Err(invalid("Invalid transaction block dimensions"));
        }
        Ok(block)
    }

    fn sample_at(block: &TimeSeriesBlock, slot: usize) -> Result<Sample> {
        let column = |name| match block.column(name).and_then(|values| values.get(slot)) {
            Some(TimeSeriesValueRef::Bytes(bytes)) => Ok(bytes),
            _ => Err(invalid("Missing binary sample column")),
        };
        let mut row = decode_sample(proto::instant_series_edit::Sample::decode(column("metadata")?).map_err(malformed)?)?;
        row.value = column("value")?.to_vec();
        row.label = column("label")?.to_vec();
        row.at_micros = *block.timestamps().get(slot).ok_or_else(|| invalid("Invalid transaction slot"))?;
        Ok(row)
    }

    /// Every sample of the block, masked ones included, once `charge` accepts the memory that decoding takes.
    pub fn samples(&self, charge: impl FnOnce(usize) -> Result<()>) -> Result<Vec<Sample>> {
        let block = self.sample_block(charge)?;
        (0..block.len()).map(|slot| Self::sample_at(&block, slot)).collect()
    }
}

impl InstantSeriesDelta {
    pub fn require_cut(&self, cut: rtdb_value::coord::TimedCut) -> Result<()> {
        let Self::Transaction { version, edits, .. } = self else {
            return Err(invalid("Only transaction series sections may enter history"));
        };
        if *version != cut.basis.version() || edits.iter().any(|edit| matches!(&edit.op,
            Op::Put(row) if row.accepted_micros != Some(cut.system_time.0) || row.expires_after_micros.is_some()
                || row.expires_micros.is_some_and(|end| end <= cut.system_time.0)))
        {
            return Err(invalid("Series transaction stamp differs from the ordered cut"));
        }
        Ok(())
    }

    pub fn admit(
        &self, admitted: &rtdb_history::admission::AdmittedSchemas, inventory: &rtdb_history::admission::SchemaInventory,
    ) -> Result<rtdb_history::admission::AdmittedSchemas> {
        let mut next = admitted.clone();
        for (family, id) in [(Self::NAME, Self::ID), (InstantSeriesManifest::NAME, InstantSeriesManifest::ID),
            (crate::sections::TxBatch::NAME, crate::sections::TxBatch::ID)]
        {
            if !next.schemas().any(|entry| entry == (family, id)) {
                next = next.apply(rtdb_history::admission::SchemaAdmitted::from_single(family, id), inventory)?;
            }
        }
        Ok(next)
    }
}
mod sample_retention;

#[test]
fn checkpoint_rejects_overlapping_incarnations_and_changed_block_identity() -> Result<()> {
    let table = TableRef::new("app", "samples");
    let key = InstantSeriesKey::new(table.clone(), vec![1], vec![2]);
    let sample = Sample {
        at_micros: 4, accepted_micros: Some(10), value: vec![1], label: vec![2],
        units: BTreeSet::new(), expires_micros: None, expires_after_micros: None,
    };
    let mut manifest = InstantSeriesManifest::default();
    manifest.registered_tables.insert(table, Version(1));
    let store = manifest.series.entry(key.clone()).or_default();
    store.append_entry(PersistedTimeSeriesBlock::from_samples(Version(1), std::slice::from_ref(&sample))?)?;
    let replacement = PersistedTimeSeriesBlock::from_samples(Version(2), std::slice::from_ref(&sample))?;
    assert!(store.append_entry(replacement.clone()).is_err());
    store.blocks.push(replacement);
    let restore = |manifest: &InstantSeriesManifest| InstantSeriesManifest::decode_standalone(&manifest.encode_standalone()?);
    assert!(restore(&manifest).is_err());
    let store = manifest.series.get_mut(&key).unwrap();
    let replacement = store.blocks.pop().unwrap();
    store.blocks[0].retract_at(Version(2), [0u32].into_iter().collect())?;
    store.append_entry(replacement)?;
    assert_eq!(restore(&manifest)?, manifest);
    // A valid descriptor can still alias the prior incarnation or the staged sentinel.
    for origin in [0, 1] {
        let replacement = PersistedTimeSeriesBlock::from_versioned_samples(
            Version(2), std::slice::from_ref(&sample), vec![origin],
        )?;
        let bytes = encode_block_entry(&replacement)?;
        let mut wire = encode_manifest_proto(&manifest)?;
        wire.retained_floor = 2;
        wire.series[0].blocks[1] = bytes;
        assert!(decode_manifest_proto(wire).is_err());
    }
    // What a zone map does not state would let a read skip its block.
    let forgets: [fn(&mut manifest_wire::PageZoneMap); 5] = [
        |map| map.label_bloom_or_bitset = None, |map| map.erasure_unit_bloom = None, |map| map.min_valid_from = None,
        |map| map.max_valid_to = None, |map| map.flags = None,
    ];
    for forget in forgets {
        let mut wire = encode_manifest_proto(&manifest)?;
        forget(wire.series[0].blocks[0].zone_map.as_mut().unwrap());
        assert!(decode_manifest_proto(wire).is_err());
    }
    manifest.series.get_mut(&key).unwrap().blocks[1].block_id[0] ^= 1;
    assert!(restore(&manifest).is_err());
    Ok(())
}

#[test]
fn a_repeated_block_never_drops_an_undated_mask() -> Result<()> {
    let sample = |at_micros| Sample {
        at_micros, accepted_micros: Some(10), value: vec![1], label: vec![2],
        units: BTreeSet::new(), expires_micros: None, expires_after_micros: None,
    };
    let block = PersistedTimeSeriesBlock::from_samples(Version(1), &[sample(0), sample(8)])?;
    let hiding = |slot: u32| {
        let mut entry = block.clone();
        entry.retractions = VersionedRetractions::new([slot].into_iter().collect());
        entry
    };
    let mut store = PersistedTimeSeriesStore { retained_floor: 1, ..Default::default() };
    store.append_entry(hiding(0))?;
    let before = store.clone();
    assert!(store.append_entry(hiding(1)).is_err());
    assert_eq!(store, before);
    store.append_entry(block.clone())?;
    store.append_entry(hiding(0))?;
    assert_eq!(store, before);
    Ok(())
}

#[test]
fn incremental_masks_follow_physical_slots_across_replacement_and_rewind() -> Result<()> {
    let sample = |at_micros| Sample {
        at_micros, accepted_micros: Some(10), value: vec![1], label: vec![2],
        units: BTreeSet::new(), expires_micros: None, expires_after_micros: None,
    };
    let mut store = PersistedTimeSeriesStore::new();
    let mut first = PersistedTimeSeriesBlock::from_samples(Version(1), &[sample(-4), sample(0), sample(8)])?;
    first.retract_at(Version(3), [0].into_iter().collect())?;
    store.append_entry(first.clone())?;
    store.append_entry(PersistedTimeSeriesBlock::from_samples(Version(4), &[sample(-4)])?)?;
    let delta = CutRetractionDelta {
        block_id: first.block_id, committed_at: Version(2), retracted: [0, 2].into_iter().collect(),
    };
    assert_eq!(store.apply_retraction_delta(&delta)?, 2);
    assert_eq!(store.apply_retraction_delta(&delta)?, 0);
    let compare = |store: &PersistedTimeSeriesStore| {
        let mut rebuilt = store.clone();
        rebuilt.rebuild_evidence();
        assert_eq!(store.evidence, rebuilt.evidence);
    };
    compare(&store);
    first.retract_at(Version(6), [1].into_iter().collect())?;
    store.append_entry(first)?;
    assert_eq!(store.evidence.as_ref().unwrap().since, Version(6));
    compare(&store);
    let before = store.clone();
    assert!(store.apply_retraction_delta(&CutRetractionDelta {
        retracted: [3].into_iter().collect(), ..delta
    }).is_err());
    assert_eq!(store, before);
    store.rewind(Version(2));
    assert_eq!(store.inline.len(), 1);
    compare(&store);
    Ok(())
}
