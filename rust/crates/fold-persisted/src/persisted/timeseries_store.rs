//! The instant series that a head holds: their samples in columnar blocks (`TimeSeriesBlock`, `RTDBTS03`), each with the masks
//! that hide its rows from a cut on. `sample_retention` reads them.

#[cfg(test)]
use std::collections::BTreeSet;
use std::{collections::BTreeMap, sync::Arc};

use rtdb_typed::changes::{EraseMarks, EraseSpan};
use rtdb_typed::instant::{Edit, Op, Reduction, Sample};
use rtdb_typed::read::series::range::Index;
use rtdb_format::timeseries::{TimeSeriesColumn, TimeSeriesValueRef, TimeSeriesValueType};
use prost::Message;
use rtdb_blob::key::ObjectKey;
use rtdb_format::{
    timeseries::{
        CutRetractionDelta, RoaringBitmap, TimeSeriesBlock, TimeSeriesExtents, VersionedRetractions,
    },
    zone_map::{
        PageZoneMap, ZoneMapDecision, ZoneMapQuery, derive_zone_map_salt,
    },
};
use rtdb_history::basis::UndoneSpan;
use rtdb_value::{
    coord::{TimedCut, Version},
    error::{Anomaly, Result},
    id::TableRef,
    schema::{Schema, SchemaId},
    timestamp::Timestamp,
};

use crate::{
    history::{folded_fields::{series_span, span_message, SpanFields}, snapshots::SNAPSHOT},
    proto::{self, instant_series_delta as delta_wire, instant_series_manifest as manifest_wire},
    schemas::{
        INSTANT_SERIES_DELTA_ID, INSTANT_SERIES_DELTA_NAME, INSTANT_SERIES_MANIFEST_ID,
        INSTANT_SERIES_MANIFEST_NAME,
    },
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admitted_cut;
pub use admitted_cut::AdmittedCut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod block_dates;
use block_dates::{Repeat, Shape, MaskRefusal, mask_refusal, origin_fits, repeat, succeeds};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod block_entry;
mod root_bytes;
mod series_masks;
pub use series_masks::{MasksAt, SeriesMasks};
pub use sample_retention::{Displaced, DisplacedSamples, LostSamples};
use block_entry::{Passed, Stated, agrees, is_sound, passed};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed_end;
use owed_end::{Settled, Unsettled, ends_with, settled};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot_end;
use slot_end::{SlotEnd, SlotEnds, mask_follows};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standing_slot;
use standing_slot::standing;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod undone;
use undone::UndoneVersions;

/// Transaction blocks travel inside the fold. Materialized blocks are addressed in the object store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlockSource {
    Object(ObjectKey),
    Inline(Arc<[u8]>),
}

/// Metadata for one immutable persisted `RTDBTS03` [`TimeSeriesBlock`] object plus its MVCC
/// cut-stamped [`SeriesMasks`].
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
    pub retractions: SeriesMasks,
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

    /// A stored entry, or the block under it, that would lose samples or show wrong ones.
    fn corrupt(&self, message: &str) -> Anomaly {
        let error = Anomaly::from_code(crate::errors::CORRUPT_PAGE, message)
            .with_context("block", rtdb_value::ordered_hex::hex_bytes(&self.block_id).into());
        match &self.source {
            BlockSource::Object(key) => error.with_context("key", key.to_string().into()),
            BlockSource::Inline(_) => error,
        }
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

    /// Rewinds MVCC retraction deltas strictly above `cut`.
    pub fn rewind(&mut self, cut: Version) {
        self.retractions.rewind(cut);
    }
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
            // `since` lies at or after every mask of the entry.
            if !entry.retractions.ever_hides(slot as u32) {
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

fn admit_cut(floor: u64, cut: Version) -> Result<AdmittedCut> {
    admitted_cut::admit(floor, cut).ok_or_else(|| {
        Anomaly::from_code(crate::errors::CUT_RETIRED, "The series cut is below the retained floor")
            .with_context("position", cut.0.into()).with_context("floor", floor.into())
    })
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

    /// `cut` for a read of the masks, or the refusal of a cut below the floor of this series.
    pub fn admit(&self, cut: Version) -> Result<AdmittedCut> { admit_cut(self.retained_floor, cut) }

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
                let hidden = before.map(|&(prior, slot)| self.block(prior).retractions.hid_for_successor(slot, entry.created_at));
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

    /// Deterministically applies a durable [`CutRetractionDelta`] to the matching block.
    pub fn apply_retraction_delta(&mut self, delta: &CutRetractionDelta) -> Result<usize> {
        let &index = self.by_id.get(&delta.block_id)
            .ok_or_else(|| invalid("CutRetractionDelta references an unknown block_id"))?;
        let added = self.block_mut(index)?.apply_retraction_delta(delta)?;
        if added != 0 { self.refresh_masks(index, &delta.retracted); }
        Ok(added)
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
                    version: Some(version.0),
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
                    place: Some(key.place.clone()),
                    series_id: Some(key.series_id.clone()),
                    block: Some(encode_block_entry(block)?),
                })
            }
            Self::RetractBlock { key, delta } => delta_wire::Kind::RetractBlock(delta_wire::RetractBlock {
                schema: key.table.schema.clone(),
                table: key.table.table.clone(),
                place: Some(key.place.clone()),
                series_id: Some(key.series_id.clone()),
                cut_retraction_delta: delta.encode()?,
            }),
            Self::CompactThrough { floor } => delta_wire::Kind::CompactThrough(delta_wire::CompactThrough {
                floor: Some(floor.0),
            }),
        };
        Ok(proto::InstantSeriesDelta { kind: Some(kind) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let msg = proto::InstantSeriesDelta::decode(bytes).map_err(malformed)?;
        let kind = msg.kind.ok_or_else(|| invalid("InstantSeriesDelta missing kind"))?;
        match kind {
            delta_wire::Kind::Transaction(tx) => Ok(Self::Transaction {
                version: Version(SNAPSHOT.required(tx.version, "the version of a series transaction")?),
                registrations: tx.registrations.into_iter().map(|reg| decode_table_ref(reg.schema, reg.table)).collect::<Result<_>>()?,
                edits: tx.edits.into_iter().map(decode_edit).collect::<Result<_>>()?,
            }),
            delta_wire::Kind::RegisterTable(reg) => {
                let table = decode_table_ref(reg.schema, reg.table)?;
                Ok(Self::RegisterTable { table })
            }
            delta_wire::Kind::AppendBlock(app) => {
                let key = series_key(decode_table_ref(app.schema, app.table)?, app.place, app.series_id)?;
                let block = decode_block_entry(
                    app.block.ok_or_else(|| invalid("InstantSeriesDelta AppendBlock missing block entry"))?,
                )?;
                Ok(Self::AppendBlock { key, block })
            }
            delta_wire::Kind::RetractBlock(ret) => {
                let key = series_key(decode_table_ref(ret.schema, ret.table)?, ret.place, ret.series_id)?;
                let delta = CutRetractionDelta::decode_exact(&ret.cut_retraction_delta)?;
                Ok(Self::RetractBlock { key, delta })
            }
            delta_wire::Kind::CompactThrough(comp) => Ok(Self::CompactThrough {
                floor: Version(SNAPSHOT.required(comp.floor, "the floor of a series compaction")?),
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
    /// Every erase at or above the feed floor that removed a sample of the table. No event tells of it, so the feed of a reader
    /// who may hold the sample ends there. A mark names no place, because a place can name a person. So the feed of another
    /// place of the table ends as well.
    pub erased: BTreeMap<TableRef, EraseMarks>,
    /// The system time of each commit in `events` that a head folded. The read floor is a time, and this says which of the
    /// commits it has passed.
    edit_times: BTreeMap<Version, Timestamp>,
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
        // The read floor can have settled the series above the last raise, and never above the head.
        if self.retained_floor < floor || self.retained_floor > head.0 {
            return Err(invalid("Instant series floor outside the raised history floor and the head"));
        }
        if self.is_empty() { return Ok(()); }
        let mut undone = UndoneVersions::new();
        for span in spans { undone.enter(span); }
        let outside = |v: Version| v > head || undone.undid(v.0);
        if self.events.keys().chain(self.edit_times.keys()).chain(self.registered_tables.values()).any(|&v| outside(v)) {
            return Err(invalid("Instant series checkpoint registration or event outside selected history"));
        }
        // A restore undoes the batch of an erase and not the erase, so its mark may lie in an undone interval.
        if self.erased.values().any(|marks| marks.newest() > head.0) {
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
            store.require_creations(self.retained_floor(), history, &outside, &undone)?;
        }
        for history in edits.into_values() {
            if history.into_values().any(|ops| !reduce_ops(ops).append.is_empty()) {
                return Err(invalid("Missing series for retained transaction starts"));
            }
        }
        Ok(())
    }

    /// The oldest cut that the series answer. It lies at the raised history floor or above it.
    pub fn retained_floor(&self) -> Version { Version(self.retained_floor) }

    /// A replay needs the original basis as well as today's selection.
    pub fn check_retained_version(&self, cut: Version) -> Result<AdmittedCut> {
        admit_cut(self.retained_floor, cut)
    }

    pub fn record_edits(&mut self, version: Version, edits: &[rtdb_typed::instant::Edit]) {
        if edits.is_empty() { return; }
        self.events.insert(version, edits.iter().cloned().enumerate().map(|(i, edit)| (i as u64, edit)).collect());
    }

    pub fn select_samples(
        &self, query: &rtdb_typed::query::Query, at: Version, time: Timestamp,
        access: rtdb_value::labels::RowAccess<'_>, visibility: Option<&str>,
        closed: impl Fn(&rtdb_value::unit_digest::UnitDigest) -> bool, budget: &mut impl rtdb_typed::read::Admission,
        purpose: rtdb_typed::read::series::Purpose,
    ) -> Result<rtdb_typed::read::series::Selection> {
        let at = self.check_retained_version(at)?;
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
            && self.erased.is_empty() && self.edit_times.is_empty()
    }

    /// The newest erase at or above the feed floor that took a sample of `table`.
    pub fn erased_at(&self, table: &TableRef) -> Option<Version> { self.erased.get(table).map(|marks| Version(marks.newest())) }

    pub fn is_instant_series_table(&self, table: &TableRef) -> bool {
        self.registered_tables.contains_key(table)
    }

    pub fn series_store(&self, key: &InstantSeriesKey) -> Option<&PersistedTimeSeriesStore> {
        self.series.get(key)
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

    /// Folds the series section of the commit at `cut`.
    pub(crate) fn fold_commit(&mut self, delta: &InstantSeriesDelta, cut: TimedCut) -> Result<()> {
        self.apply_delta(delta)?;
        let at = cut.basis.version();
        if self.events.contains_key(&at) { self.edit_times.insert(at, cut.system_time); }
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
    /// before `cut` and caps every block's [`SeriesMasks`] at `cut`.
    pub fn through(&self, cut: Version) -> Result<Self> {
        let mut capped = self.clone();
        capped.rewind(cut)?;
        // The child's own cursors begin with its birth, and no cut of it shows a sample erased before.
        capped.keep_marks(0, cut.0);
        Ok(capped)
    }

    /// The marks from `from` through `to`, and no table without one.
    fn keep_marks(&mut self, from: u64, to: u64) {
        self.erased = std::mem::take(&mut self.erased).into_iter()
            .filter_map(|(table, marks)| Some((table, marks.kept(from, to)?))).collect();
    }

    /// The restore to `cut`. An erase above it stays applied, and so does its mark.
    pub fn rewind(&mut self, cut: Version) -> Result<()> {
        admit_cut(self.retained_floor, cut)?;
        self.registered_tables.retain(|_, at| *at <= cut);
        let registered = &self.registered_tables;
        self.erased.retain(|table, _| registered.contains_key(table));
        self.events.retain(|at, _| *at <= cut);
        self.edit_times.retain(|at, _| *at <= cut);
        self.series.retain(|_, store| {
            store.rewind(cut);
            !store.is_empty()
        });
        Ok(())
    }

    /// The history without what no cut at or above the read floor needs, or none where it holds nothing of that. The newest
    /// commit before the floor that edited a series becomes the floor of the series: a read as of the floor shows the series
    /// as that commit left them, and every cut below it is retired. So each older edit goes without an ordered raise, and so
    /// does each older mark. The commit itself stays until a later one passes the floor.
    pub(crate) fn compact_below(&self, floor: Timestamp) -> Result<Option<Self>> {
        let settled = self.edit_times.iter().rev().find(|(_, time)| **time < floor).map(|(at, _)| *at);
        let Some(settled) = settled.filter(|at| at.0 > self.retained_floor) else { return Ok(None) };
        let mut next = self.clone();
        next.compact_through(settled)?;
        Ok(Some(next))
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
        self.keep_marks(floor.0, u64::MAX);
        self.edit_times.retain(|at, _| *at >= floor);
        Ok(())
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

fn encode_manifest_proto(manifest: &InstantSeriesManifest) -> Result<proto::InstantSeriesManifest> {
    let mut registered_tables = Vec::with_capacity(manifest.registered_tables.len());
    for (table, registered_at) in &manifest.registered_tables {
        if table.schema.is_empty() || table.table.is_empty() {
            return Err(invalid("InstantSeriesManifest table requires non-empty schema and table names"));
        }
        registered_tables.push(manifest_wire::TableName {
            registered_at: Some(registered_at.0),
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
            place: Some(key.place.clone()),
            series_id: Some(key.series_id.clone()),
            blocks,
        });
    }
    let events = manifest.events.iter().flat_map(|(at, edits)| edits.iter().map(move |(ordinal, edit)| {
        manifest_wire::FeedEdit { version: Some(at.0), ordinal: Some(*ordinal), edit: Some(encode_edit(edit)) }
    })).collect();
    let erased = manifest.erased.iter().map(|(table, marks)| manifest_wire::ErasedTable {
        schema: table.schema.clone(), table: table.table.clone(),
        spans: marks.spans().iter().map(|span| manifest_wire::EraseSpan { first: Some(span.first), last: Some(span.last) }).collect(),
    }).collect();
    let edit_times = manifest.edit_times.iter()
        .map(|(at, time)| manifest_wire::EditTime { version: Some(at.0), time: Some(time.0) }).collect();
    Ok(proto::InstantSeriesManifest {
        retained_floor: Some(manifest.retained_floor), registered_tables, series, events, erased, edit_times,
    })
}

fn decode_manifest_proto(msg: proto::InstantSeriesManifest) -> Result<InstantSeriesManifest> {
    let retained_floor = SNAPSHOT.required(msg.retained_floor, "the retained floor of the series")?;
    let mut registered_tables = BTreeMap::new();
    for entry in msg.registered_tables {
        let table = decode_table_ref(entry.schema, entry.table)?;
        let registered_at = Version(SNAPSHOT.required(entry.registered_at, "the registration of a series table")?);
        if registered_tables.insert(table, registered_at).is_some() {
            return Err(invalid("InstantSeriesManifest repeats a registered table"));
        }
    }
    let mut series = BTreeMap::new();
    for entry in msg.series {
        let key = series_key(decode_table_ref(entry.schema, entry.table)?, entry.place, entry.series_id)?;
        let mut store = PersistedTimeSeriesStore { retained_floor, ..Default::default() };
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
    let mut manifest = InstantSeriesManifest {
        retained_floor, registered_tables, series, events: BTreeMap::new(), erased: BTreeMap::new(),
        edit_times: BTreeMap::new(),
    };
    for mark in msg.erased {
        let table = decode_table_ref(mark.schema, mark.table)?;
        let spans = mark.spans.iter().map(|span| Ok(EraseSpan {
            first: SNAPSHOT.required(span.first, "the first erase of a series mark")?, last: SNAPSHOT.required(span.last, "the last erase of a series mark")?,
        })).collect::<Result<Vec<_>>>()?;
        let oldest = spans.first().map_or(0, |span| span.first);
        let Some(marks) = EraseMarks::read(spans) else { return Err(invalid("Invalid instant series erase marks")) };
        if oldest == 0 || oldest < retained_floor
            || manifest.registered_tables.get(&table).is_none_or(|registered| registered.0 > oldest)
            || manifest.erased.insert(table, marks).is_some()
        {
            return Err(invalid("Invalid instant series erase mark"));
        }
    }
    let mut previous = None;
    for event in msg.events {
        let edit = read_edit(event.edit.ok_or_else(|| invalid("Missing instant series feed edit"))?)?;
        let sound = if edit.names_no_series() { edit == Edit::erased(edit.table.clone()) } else { edit.valid() };
        if !sound { return Err(invalid("Malformed retained series edit")); }
        let at = Version(SNAPSHOT.required(event.version, "the version of a series edit")?);
        let ordinal = SNAPSHOT.required(event.ordinal, "the ordinal of a series edit")?;
        let position = (at, ordinal);
        if at.0 == 0 || at.0 < retained_floor || previous.is_some_and(|prior| prior >= position)
            || manifest.registered_tables.get(&edit.table.table_ref()).is_none_or(|registered| *registered > at)
        {
            return Err(invalid("Invalid instant series feed position"));
        }
        previous = Some(position);
        manifest.events.entry(at).or_default().push((ordinal, edit));
    }
    for edited in msg.edit_times {
        let at = Version(SNAPSHOT.required(edited.version, "the version of a series commit")?);
        let time = Timestamp(SNAPSHOT.required(edited.time, "the time of a series commit")?);
        if at.0 == 0 || at.0 < retained_floor
            || manifest.edit_times.last_key_value().is_some_and(|(last, held)| *last >= at || *held > time)
        {
            return Err(invalid("Invalid time of an instant series edit"));
        }
        manifest.edit_times.insert(at, time);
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
        encoded_bytes: Some(block.encoded_bytes),
        row_count: Some(row_count),
        created_at: Some(block.created_at.0),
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
    let retractions = SeriesMasks::from(VersionedRetractions::decode_exact(&entry.versioned_retractions)?);
    let block = PersistedTimeSeriesBlock {
        block_id,
        source,
        encoded_bytes: SNAPSHOT.required(entry.encoded_bytes, "the length of a series block")?,
        row_count: SNAPSHOT.required(entry.row_count, "the row count of a series block")? as usize,
        created_at: Version(SNAPSHOT.required(entry.created_at, "the version of a series block")?),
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

fn series_key(table: TableRef, place: Option<Vec<u8>>, series_id: Option<Vec<u8>>) -> Result<InstantSeriesKey> {
    Ok(InstantSeriesKey::new(table, SNAPSHOT.required(place, "the place of a series")?, SNAPSHOT.required(series_id, "the id of a series")?))
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SNAPSHOT, message.to_string())
}

fn malformed(error: prost::DecodeError) -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SNAPSHOT, format!("Malformed instant series protobuf: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A series of one stored block.
    fn stored(block: &TimeSeriesBlock) -> Result<PersistedTimeSeriesStore> {
        let encoded = block.encode()?;
        let zone_map_salt = derive_zone_map_salt(&[0x99; 32]);
        let mut store = PersistedTimeSeriesStore::new();
        store.append_entry(PersistedTimeSeriesBlock {
            block_id: TimeSeriesBlock::content_block_id(&encoded),
            source: BlockSource::Object(ObjectKey::new("~objects/ts/series")?),
            encoded_bytes: encoded.len() as u64,
            row_count: block.len(),
            created_at: Version(1),
            zone_map: block.to_zone_map(&zone_map_salt, &[], &[]),
            zone_map_salt,
            retractions: VersionedRetractions::new(block.retractions().as_roaring().clone()).into(),
        })?;
        Ok(store)
    }

    #[test]
    fn a_stored_entry_that_would_hide_its_block_is_a_corrupt_object() -> Result<()> {
        let store = stored(&TimeSeriesBlock::from_i64(vec![5], vec![17])?)?;
        let edits: [fn(&mut manifest_wire::BlockEntry); 5] = [
            |entry| entry.row_count = Some(0),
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

    #[test]
    fn checkpoint_cannot_merge_two_masks_for_one_physical_block() -> Result<()> {
        let store = stored(&TimeSeriesBlock::from_i64(vec![5], vec![17])?)?;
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
}

fn encode_sample(row: &Sample) -> proto::instant_series_edit::Sample {
    proto::instant_series_edit::Sample {
        at_micros: Some(row.at_micros), label: row.label.clone(), value: Some(row.value.clone()),
        units: row.units.iter().cloned().collect(), accepted_micros: row.accepted_micros,
        expires_micros: row.expires_micros, expires_after_micros: row.expires_after_micros,
    }
}

fn decode_sample(row: proto::instant_series_edit::Sample) -> Result<Sample> {
    if !row.units.is_sorted_by(|left, right| left < right) {
        return Err(invalid("Noncanonical sample unit set"));
    }
    Ok(Sample {
        at_micros: SNAPSHOT.required(row.at_micros, "the instant of a sample")?, label: row.label,
        value: SNAPSHOT.required(row.value, "the value of a sample")?, units: row.units.into_iter().collect(),
        accepted_micros: row.accepted_micros, expires_micros: row.expires_micros, expires_after_micros: row.expires_after_micros,
    })
}

pub fn encode_edit(edit: &Edit) -> proto::InstantSeriesEdit {
    use proto::instant_series_edit::Op as Wire;
    proto::InstantSeriesEdit {
        schema: edit.table.schema.clone(), table: edit.table.name.clone(),
        place: edit.place.clone(), series_id: edit.series_id.clone(),
        key_payload: Some(edit.key_payload.clone()), label: edit.label.clone(),
        op: Some(match &edit.op {
            Op::Put(row) => Wire::Put(encode_sample(row)),
            Op::Point(t) => Wire::PointMicros(*t),
            Op::Span { from, to } => Wire::Span(span_message(*from, *to)),
        }),
    }
}

pub fn decode_edit(wire: proto::InstantSeriesEdit) -> Result<Edit> {
    let edit = read_edit(wire)?;
    if !edit.valid() { return Err(invalid("Malformed instant series operation")); }
    Ok(edit)
}

fn read_edit(wire: proto::InstantSeriesEdit) -> Result<Edit> {
    use proto::instant_series_edit::Op as Wire;
    Ok(Edit {
        table: rtdb_typed::model::TableName::new(&wire.schema, &wire.table).ok_or_else(|| invalid("Invalid series table"))?,
        place: wire.place, series_id: wire.series_id, key_payload: SNAPSHOT.required(wire.key_payload, "the key of a series edit")?, label: wire.label,
        op: match wire.op.ok_or_else(|| invalid("Missing series operation"))? {
            Wire::Put(row) => Op::Put(decode_sample(row)?),
            Wire::PointMicros(t) => Op::Point(t),
            Wire::Span(span) => {
                let SpanFields { from, to } = series_span(&span);
                Op::Span {
                    from: from.ok_or_else(|| invalid("A series removal lost its start"))?,
                    to: to.ok_or_else(|| invalid("A series removal lost its end"))?,
                }
            }
        },
    })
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
            // Each has a column of its own, and `sample_at` puts them back.
            fields.value = None;
            fields.label.clear();
            fields.at_micros = None;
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
            retractions: SeriesMasks::default(),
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
        let mut row = proto::instant_series_edit::Sample::decode(column("metadata")?).map_err(malformed)?;
        row.value = Some(column("value")?.to_vec());
        row.label = column("label")?.to_vec();
        row.at_micros = Some(*block.timestamps().get(slot).ok_or_else(|| invalid("Invalid transaction slot"))?);
        decode_sample(row)
    }

    /// Every sample of the block, masked ones included, once `charge` accepts the memory that decoding takes.
    pub fn samples(&self, charge: impl FnOnce(usize) -> Result<()>) -> Result<Vec<Sample>> {
        let block = self.sample_block(charge)?;
        (0..block.len()).map(|slot| Self::sample_at(&block, slot)).collect()
    }
}

impl InstantSeriesDelta {
    pub fn require_cut(&self, cut: TimedCut) -> Result<()> {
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
        admitted.including([(Self::NAME, Self::ID), (InstantSeriesManifest::NAME, InstantSeriesManifest::ID),
            (crate::sections::TxBatch::NAME, crate::sections::TxBatch::ID)], inventory)
    }
}
mod sample_retention;
#[cfg(test)]
mod replay_model;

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
        entry.retractions = VersionedRetractions::new([slot].into_iter().collect()).into();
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
