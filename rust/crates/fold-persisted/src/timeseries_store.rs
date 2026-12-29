//! The instant series that a head holds: their samples in columnar blocks (`TimeSeriesBlock`, `RTDBTS04`), each with the masks
//! that hide its rows from a cut on. `sample_retention` reads them.

#[cfg(test)]
use std::collections::BTreeSet;
use std::{collections::BTreeMap, sync::Arc};

use rtdb_changes::changes::{EraseMarks, EraseSpan};
use rtdb_schema::instant::Sample;
use rtdb_series::instant::{Edit, Op, Reduction};
use rtdb_read::read::series::range::Index;
use rtdb_format::timeseries::{TimeSeriesColumn, TimeSeriesValueRef, TimeSeriesValueType};
use prost::Message;
use rtdb_format::{
    timeseries::{
        RoaringBitmap, TimeSeriesBlock, TimeSeriesExtents, VersionedRetractions,
    },
    zone_map::{
        PageZoneMap, ZoneMapDecision, ZoneMapQuery, derive_zone_map_salt,
    },
};
use rtdb_history::basis::UndoneSpan;
use rtdb_storage_encoding::{coord::{TimedCut, Version}, schema::{Schema, SchemaId}};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use crate::{
    folded_fields::{series_span, span_message, SpanFields},
    snapshot_refusal::SNAPSHOT,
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
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod block_dates;
use block_dates::{MaskRefusal, all_fit, mask_refusal, succeeds};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod block_entry;
mod revisions;
pub use revisions::{Blocks, ErasedTables, Revisions};
use imbl::OrdMap;
mod values;
pub(crate) use values::ValueDelta;
mod records;
pub(crate) use records::SeriesRecords;
mod budget;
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod store_step;
use store_step::Registration;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timeseries_store_w39_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timeseries_store_w43_step;
use timeseries_store_w43_step as history_step;
use timeseries_store_w39_step as packing_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod undone;
use undone::UndoneVersions;

/// One immutable `RTDBTS04` [`TimeSeriesBlock`], what a read knows of it without decoding it, and its MVCC
/// cut-stamped [`SeriesMasks`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedTimeSeriesBlock {
    pub block_id: [u8; 32],
    /// The encoded columns. Checkpoint slots carry value commitments through the manifest cut.
    pub bytes: Arc<[u8]>,
    pub encoded_bytes: u64,
    pub row_count: usize,
    pub created_at: Version,
    pub zone_map_salt: [u8; 32],
    pub zone_map: PageZoneMap,
    /// MVCC cut-stamped retractions (base + per-Version roaring deltas) without rewriting the immutable block.
    pub retractions: SeriesMasks,
}

impl PersistedTimeSeriesBlock {
    fn stated(&self) -> Stated {
        let map = &self.zone_map;
        Stated { rows: self.row_count, empty: map.is_empty(), first: map.min_valid_from, end: map.max_valid_to }
    }

    /// Whether the decoded `block` has the rows that this entry states.
    fn describes(&self, block: &TimeSeriesBlock) -> bool {
        agrees(self.stated(), block.len(), block.timestamps().first().copied().zip(block.timestamps().last().copied()))
    }

    /// A stored entry that would lose samples or show wrong ones.
    fn corrupt(&self, message: &str) -> Anomaly {
        Anomaly::from_code(crate::errors::CORRUPT_PAGE, message)
            .with_context("block", rtdb_storage_encoding::ordered_hex::hex_bytes(&self.block_id).into())
    }

    pub fn validate(&self) -> Result<()> {
        if !store_step::block_row_count_fits_u32(self.row_count) {
            return Err(invalid("PersistedTimeSeriesBlock row count exceeds u32"));
        }
        self.zone_map.validate().map_err(invalid)?;
        if !is_sound(self.stated()) {
            return Err(invalid("PersistedTimeSeriesBlock zone map differs from its row count"));
        }
        self.retractions.validate_row_count(self.row_count)?;
        // Bound iteration over compressed runs before checking individual positions.
        let mut masks = std::iter::once(self.retractions.base()).chain(self.retractions.deltas().iter().map(|(_, bits)| bits));
        if masks.try_fold(self.row_count as u64, |left, mask| history_step::remaining_slots(left, mask.len())).is_none() {
            return Err(invalid("More retractions than series slots"));
        }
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

    pub fn overlaps_time(&self, first: i64, last: i64) -> bool {
        self.overlaps(first, last, &ZoneMapQuery::unrestricted())
    }

    pub fn overlaps(&self, first: i64, last: i64, query: &ZoneMapQuery) -> bool {
        history_step::span_matches(first, last, || self.decision_for_span_query(first, last, query).may_match())
    }

    /// Hides the rows `retracted` from `committed_at` on, and returns how many of them no mask hid by then.
    pub fn retract_at(&mut self, committed_at: Version, retracted: RoaringBitmap) -> Result<usize> {
        match mask_refusal(self.created_at, self.row_count, committed_at, retracted.max()) {
            None => Ok(self.retractions.record_delta(committed_at, retracted)),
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
    fn append<'a>(&mut self, value_through: u64, entry: &PersistedTimeSeriesBlock, samples: impl Iterator<Item = (Version, &'a Sample)>) -> Result<()> {
        self.since = Version(history_step::evidence_since(self.since.0, entry.last_change().0));
        for (slot, (origin, sample)) in samples.enumerate() {
            // Admission requires the previous incarnation masked by this
            // creation. Its own last_change already included that mask,
            // or incremental displacement removed it before this append.
            // `since` lies at or after every mask of the entry.
            let hidden = entry.retractions.ever_hides(slot as u32);
            match history_step::evidence_row(hidden, packing_step::is_referenced(origin.0, value_through)) {
                history_step::EvidenceRow::Hidden => {}
                history_step::EvidenceRow::Referenced => {
                    self.index.put_value(origin, sample, &values::reference(&sample.value)?.0);
                }
                history_step::EvidenceRow::Inline => { self.index.put(origin, sample); }
            }
        }
        Ok(())
    }
}

impl PersistedTimeSeriesBlock {
    fn last_change(&self) -> Version {
        Version(store_step::last_change_at(self.created_at.0, self.retractions.deltas().last().map(|(at, _)| at.0)))
    }
}

/// Immutable projection of one admitted inline block, shared by manifest clones.
#[derive(Clone, Debug)]
struct InlineExtent {
    decode_bytes: u64,
    packing_bytes: u64,
    slots: Arc<[SlotImage]>,
    catalog_bytes: usize,
    /// Only a projected extent remembers its input. The cut distinguishes
    /// value references from byte-identical client values in a packed block.
    projected_from: Option<([u8; 32], u64)>,
}

// Projection provenance is local to the writer and absent on cold restore.
impl PartialEq for InlineExtent {
    fn eq(&self, other: &Self) -> bool {
        timeseries_store_w43_step::same_extent(
            (self.decode_bytes, self.packing_bytes, self.catalog_bytes),
            (other.decode_bytes, other.packing_bytes, other.catalog_bytes),
            || self.slots == other.slots,
        )
    }
}
impl Eq for InlineExtent {}

/// Derived during the one authenticated decode. History validation and page binding
/// can then check even masked slots without decompressing the columns again.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SlotImage {
    start: i64,
    origin: Version,
    sample: [u8; 32],
    value: Option<([u8; 32], u64)>,
}

impl SlotImage {
    fn digest(sample: &Sample) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        Sha256::digest(encode_sample(sample).encode_to_vec()).into()
    }

    fn new(origin: Version, row: &Sample, through: u64) -> Result<Self> {
        let value = packing_step::is_referenced(origin.0, through).then(|| values::reference(&row.value)).transpose()?;
        Ok(Self { start: row.at_micros, origin, sample: Self::digest(row), value })
    }

    /// Takes this settled sample, which ends at `end`, out of what `anchor` put, and leaves in `live` the end that its start
    /// still owes.
    fn settle(&self, floor: Version, anchor: &mut Reduction, end: SlotEnd, live: &mut BTreeMap<i64, SlotEnd>) -> Result<()> {
        let sample = if history_step::floor_creation(self.origin.0, floor.0) {
            Settled::AtFloor { written: anchor.append.remove(&self.start).is_some_and(|row| Self::digest(&row) == self.sample) }
        } else {
            Settled::Older { displaced: anchor.masks(self.start) }
        };
        let owed = settled(live.remove(&self.start), sample, end).map_err(|unsettled| invalid(match unsettled {
            Unsettled::NotWritten => "Packed floor sample differs from its creating edit",
            Unsettled::NotSealed => "Missing sealed displacement of a retained start",
        }))?;
        if let Some(end) = owed { live.insert(self.start, end); }
        Ok(())
    }
}

/// Collection of persisted `RTDBTS04` [`TimeSeriesBlock`] pages with O(1) zone-map pruning
/// and MVCC cut-stamped roaring retraction overlays.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PersistedTimeSeriesStore {
    blocks: Blocks,
    /// Derived only from admitted inline blocks. Each chain is in creation order.
    slots: Arc<BTreeMap<i64, Vec<(usize, u32)>>>,
    /// Indexed by creation version, derived in the same admission as slots.
    inline: Revisions<Version, InlineExtent>,
    catalog_bytes: usize,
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

/// Cold open reserves the growing index and the current block's working
/// space together. Rewrites of already admitted decisions stay deterministic.
pub(crate) enum DecodeBudget<'a> {
    Resident,
    Opening {
        held: usize,
        require: &'a (dyn Fn(usize, usize) -> Result<()> + Sync),
    },
}

impl DecodeBudget<'_> {
    /// Replace the previous working space while carrying the growing index and
    /// the fields still owned by the record accumulator forward.
    pub(crate) fn charge(&mut self, more: usize, scratch: usize) -> Result<()> {
        if let Self::Opening { held, require } = self {
            let next = store_step::root_add(*held, more);
            require(next, scratch)?;
            *held = next;
        }
        Ok(())
    }

    fn release(&mut self, bytes: usize) -> Result<()> {
        if let Self::Opening { held, require } = self {
            match store_step::release_charge(*held, bytes) {
                store_step::Release::Unchanged => (),
                store_step::Release::Underflow => return Err(invalid("Inconsistent series decode charge")),
                store_step::Release::Settle(next) => {
                    *held = next;
                    require(next, 0)?;
                }
            }
        }
        Ok(())
    }

    fn block(&mut self, rows: usize, decoded: usize) -> Result<()> {
        // The slot chains, inline images and evidence nodes coexist with
        // labels, owned samples, canonical columns and the decode buffers.
        let (index, scratch) = store_step::block_charge(rows, decoded);
        self.charge(index, scratch)
    }

    fn units(&mut self, block: &TimeSeriesBlock, decoded: usize) -> Result<()> {
        let Self::Opening { .. } = self else { return Ok(()) };
        // Count fields without allocating. Even an invalid repeated unit
        // list must fit before prost and the ordered set expand it.
        let mut units = 0usize;
        for slot in 0..block.len() {
            let Some(TimeSeriesValueRef::Bytes(mut bytes)) = block.column("metadata").and_then(|values| values.get(slot)) else {
                return Err(invalid("Missing binary sample column"));
            };
            while !bytes.is_empty() {
                let (tag, wire) = prost::encoding::decode_key(&mut bytes).map_err(malformed)?;
                prost::encoding::skip_field(wire, tag, &mut bytes, Default::default()).map_err(malformed)?;
                units = store_step::count_unit(units, tag);
            }
        }
        let (resident, scratch) = store_step::unit_charge(units, decoded);
        self.charge(resident, scratch)
    }
}

fn admit_cut(floor: u64, cut: Version) -> Result<AdmittedCut> {
    admitted_cut::admit(floor, cut).ok_or_else(|| {
        Anomaly::from_code(crate::errors::CUT_RETIRED, "The series cut is below the retained floor")
            .with_context("position", cut.0.into()).with_context("floor", floor.into())
    })
}

/// The manifest owns both cuts. Advancing either one leaves every
/// unaffected store and its revision identity intact.
#[derive(Clone, Copy, Default)]
struct BlockCut {
    floor: u64,
    through: u64,
}

impl PersistedTimeSeriesStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn blocks(&self) -> &Blocks {
        &self.blocks
    }

    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// A block numbered by `slots`.
    #[allow(clippy::indexing_slicing, reason = "`append_registered` numbers a block as it adds it, and `rewind` drops the numbers of the blocks it drops.")]
    fn block(&self, index: usize) -> &PersistedTimeSeriesBlock { &self.blocks[index] }

    fn block_mut(&mut self, index: usize) -> Result<&mut PersistedTimeSeriesBlock> {
        self.blocks.get_mut(index).ok_or_else(|| invalid("A numbered block is absent from its series"))
    }

    /// Rewind can unmask old values. Reconstruct only from retained blocks.
    /// No partial index is available if a block cannot be decoded.
    fn rebuild_evidence(&mut self, through: u64) {
        self.evidence = None;
        let Some(first) = self.blocks.first() else { return };
        let mut evidence = InlineEvidence { since: first.created_at, index: Index::default() };
        for block in self.blocks.iter() {
            let Ok(samples) = block.versioned_samples(held_by_the_head) else { return };
            if evidence.append(through, block, samples.iter().map(|(origin, row)| (*origin, row))).is_err() { return; }
        }
        self.evidence = Some(evidence);
    }

    /// Appends a validated [`PersistedTimeSeriesBlock`]. Each is newer than the one before it, so none comes twice.
    #[cfg(test)]
    fn append_entry(&mut self, entry: PersistedTimeSeriesBlock) -> Result<()> {
        self.append_registered(entry, Version(0), BlockCut::default())
    }

    fn decode_block_samples(
        entry: &PersistedTimeSeriesBlock, budget: &mut DecodeBudget<'_>,
    ) -> Result<(u64, TimeSeriesBlock, Vec<Version>, Vec<Sample>)> {
        // The declared shape is judged first, so a block of any other shape is refused before a column is decompressed.
        let extents = TimeSeriesExtents::read(&entry.bytes)?;
        if !store_step::block_extents_match(extents.row_count(), entry.row_count, extents.has_columns(&SAMPLE_COLUMNS)) {
            return Err(invalid("Inconsistent transaction block descriptor"));
        }
        let payload_bytes = extents.payload_bytes();
        let (block, decoded) = extents.decode_within(|bytes| {
            budget.block(entry.row_count, bytes)?;
            Ok(bytes)
        })?;
        budget.units(&block, decoded)?;
        let mut origins = Vec::with_capacity(block.len());
        let mut samples = Vec::with_capacity(block.len());
        for slot in 0..block.len() {
            let (origin, sample) = PersistedTimeSeriesBlock::versioned_at(&block, slot, entry.created_at)?;
            origins.push(origin);
            samples.push(sample);
        }
        Ok((payload_bytes, block, origins, samples))
    }

    fn verify_registered_block(
        &self,
        entry: &PersistedTimeSeriesBlock,
        block: &TimeSeriesBlock,
        origins: &[Version],
        samples: &[Sample],
        registered_at: Version,
        floor: u64,
    ) -> Result<()> {
        // A run packs consecutive, disjoint creation intervals. Purge can
        // remove its newest row without changing its physical upper bound.
        let prior = self.blocks.last().map(|prior| prior.created_at);
        let origins_fit = all_fit(origins, registered_at, prior, entry.created_at, floor);
        match store_step::block_registration_step(
            origins_fit, entry.created_at.0, floor, entry.retractions.base().is_empty(), entry.retractions.deltas().len(),
        ) {
            Registration::InvalidInterval => return Err(invalid("Invalid packed transaction creation interval")),
            // Establish one displacement per slot before copying masks or settling the reservation.
            Registration::CheckPositions => { entry.inline_mask_positions(Version(floor))?; }
            Registration::NoDeltas => {}
        }
        let canonical = PersistedTimeSeriesBlock::sample_columns(samples, origins.iter().map(|v| v.0 as i64).collect())?;
        let mut descriptor = PersistedTimeSeriesBlock::describe_samples(entry.created_at, samples, &canonical, entry.bytes.clone());
        descriptor.retractions = entry.retractions.clone();
        if !store_step::canonical_block(canonical == *block, || descriptor == *entry) {
            return Err(invalid("Inconsistent transaction block descriptor"));
        }
        for sample in samples {
            let before = self.slots.get(&sample.at_micros).and_then(|chain| chain.last());
            let hidden = before.map(|&(prior, slot)| self.block(prior).retractions.hid_for_successor(slot, entry.created_at));
            if !succeeds(hidden) {
                return Err(invalid("Overlapping instant series incarnations"));
            }
        }
        Ok(())
    }

    fn estimate_inline_decode_bytes(payload_bytes: u64, block: &TimeSeriesBlock, samples: &[Sample]) -> u64 {
        // Parsed column buffers can coexist with the decoded columns.
        // Include the owned sample copies and both protobuf and tree unit storage.
        let decoded = store_step::decode_charge(payload_bytes, block.estimated_memory_bytes() as u64);
        samples.iter().fold(decoded, |bytes, sample| {
            let bytes = store_step::sample_charge(bytes, sample.label.len() as u64, sample.value.len() as u64);
            sample.units.iter().fold(bytes, |total, unit| store_step::sample_unit_charge(total, unit.len() as u64))
        })
    }

    fn append_registered(&mut self, entry: PersistedTimeSeriesBlock, registered_at: Version, cut: BlockCut) -> Result<()> {
        self.append_within(entry, registered_at, cut, &mut DecodeBudget::Resident)
    }

    fn append_within(
        &mut self, entry: PersistedTimeSeriesBlock, registered_at: Version, cut: BlockCut, budget: &mut DecodeBudget<'_>,
    ) -> Result<()> {
        entry.validate()?;
        if !store_step::block_strictly_newer(self.blocks.last().map(|prior| prior.created_at.0), entry.created_at.0) {
            return Err(invalid("A series block repeats the one before it, or is older"));
        }
        let (payload_bytes, block, origins, samples) = Self::decode_block_samples(&entry, budget)?;
        self.verify_registered_block(&entry, &block, &origins, &samples, registered_at, cut.floor)?;
        let held = Self::estimate_inline_decode_bytes(payload_bytes, &block, &samples);
        let extent = Self::inline_extent(held, cut.through, &origins, &samples)?;
        if self.blocks.is_empty() {
            self.evidence = Some(InlineEvidence { since: entry.created_at, index: Index::default() });
        }
        if let Some(evidence) = &mut self.evidence { evidence.append(cut.through, &entry, origins.into_iter().zip(&samples))?; }
        self.catalog_bytes = store_step::root_add(self.catalog_bytes, extent.catalog_bytes);
        self.inline.insert(entry.created_at, extent);
        for (slot, sample) in samples.iter().enumerate() {
            Arc::make_mut(&mut self.slots).entry(sample.at_micros).or_default().push((self.blocks.len(), slot as u32));
        }
        self.blocks.push(entry);
        Ok(())
    }

    /// The projection of a block's samples, and what the block costs a root, a decode (`held`) and a packing.
    fn inline_extent(held: u64, value_through: u64, origins: &[Version], samples: &[Sample]) -> Result<InlineExtent> {
        // Packing boundaries must agree between log replay and an installed checkpoint.
        let mut packing_bytes = 1024u64;
        let block = store_step::root_charge(store_step::RootPart::Block { payload: 256 });
        let masks = store_step::root_charge(store_step::RootPart::Masks { rows: samples.len() });
        let mut catalog_bytes = store_step::root_add(block, masks);
        let mut slots = Vec::with_capacity(samples.len());
        for (&origin, sample) in origins.iter().zip(samples) {
            let image = SlotImage::new(origin, sample, value_through)?;
            let length = history_step::value_length(sample.value.len() as u64, image.value.map(|(_, len)| len));
            catalog_bytes = store_step::root_add(catalog_bytes, budget::sample_bytes(sample, length));
            slots.push(image);
            let units = sample.units.iter().map(|unit| 512 + unit.len() as u64).sum::<u64>();
            packing_bytes = packing_step::packed_bytes(packing_bytes, sample.label.len() as u64, units, length);
        }
        Ok(InlineExtent { catalog_bytes, decode_bytes: held, packing_bytes, slots: slots.into(), projected_from: None })
    }

    fn reuse_blocks(&mut self, old: &Self) {
        self.blocks.entries.reuse(&old.blocks.entries, |a, b| {
            timeseries_store_w43_step::reusable(a.block_id == b.block_id, || a.retractions == b.retractions)
        });
        self.inline.reuse(&old.inline, |a, b| a == b);
    }

    fn truncate_blocks(&mut self, cut: Version) {
        if self.blocks.last().is_none_or(|entry| !store_step::after_cut(entry.created_at.0, cut.0)) { return; }
        while self.blocks.last().is_some_and(|entry| store_step::after_cut(entry.created_at.0, cut.0)) {
            if let Some(entry) = self.blocks.pop() { self.inline.remove(&entry.created_at); }
        }
        self.catalog_bytes = self.inline.values().map(|extent| extent.catalog_bytes).fold(0, usize::saturating_add);
        // Inline blocks are strictly ordered, so rewind only removes a suffix.
        Arc::make_mut(&mut self.slots).retain(|_, chain| {
            chain.truncate(chain.partition_point(|(block, _)| store_step::slot_survives(*block, self.blocks.len())));
            !chain.is_empty()
        });
    }

    /// The manifest admits the cut before changing any series.
    fn rewind(&mut self, cut: Version, through: u64) {
        self.truncate_blocks(cut);
        for (index, entry) in self.blocks.clone().iter().enumerate() {
            if store_step::after_cut(entry.last_change().0, cut.0) && let Some(entry) = self.blocks.get_mut(index) { entry.rewind(cut); }
        }
        if self.evidence.as_ref().is_some_and(|view| store_step::after_cut(view.since.0, cut.0)) { self.rebuild_evidence(through); }
    }

    /// Compacts all blocks' retraction deltas committed at or below `floor` into their base roaring bitmaps.
    fn compact_through(&mut self, floor: Version) {
        for (index, entry) in self.blocks.clone().iter().enumerate() {
            if store_step::fold_masks(entry.retractions.deltas().first().map(|(at, _)| at.0), floor.0)
                && let Some(entry) = self.blocks.get_mut(index)
            {
                entry.compact_through(floor);
            }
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

/// What one transaction changes in the `valid: "instant"` series, as its log entry carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstantSeriesDelta {
    pub version: Version,
    pub registrations: Vec<TableRef>,
    pub edits: Vec<Edit>,
}

impl Schema for InstantSeriesDelta {
    const NAME: &'static str = INSTANT_SERIES_DELTA_NAME;
    const ID: SchemaId = INSTANT_SERIES_DELTA_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let transaction = delta_wire::Transaction {
            version: Some(self.version.0),
            registrations: self.registrations.iter().map(|table| delta_wire::RegisterTable {
                schema: table.schema.clone(), table: table.table.clone(),
            }).collect(),
            edits: self.edits.iter().map(encode_edit).collect(),
        };
        Ok(proto::InstantSeriesDelta { transaction: Some(transaction) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let msg = proto::InstantSeriesDelta::decode(bytes).map_err(malformed)?;
        let tx = SNAPSHOT.required(msg.transaction, "the transaction of a series section")?;
        Ok(Self {
            version: Version(SNAPSHOT.required(tx.version, "the version of a series transaction")?),
            registrations: tx.registrations.into_iter().map(|reg| decode_table_ref(reg.schema, reg.table)).collect::<Result<_>>()?,
            edits: tx.edits.into_iter().map(decode_edit).collect::<Result<_>>()?,
        })
    }
}

/// Durable MVCC manifest of all `valid: "instant"` tables, immutable `RTDBTS04` block descriptors,
/// and cut-stamped roaring retraction deltas.
///
/// Carried in the paged series register of [`crate::history::IndexHead`] / [`crate::history::DbHead`]
/// (omitted completely from checkpoints when empty) and deterministically preserved across
/// recovery, checkpoint restore, fork inheritance, and in-place restore.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InstantSeriesManifest {
    pub(crate) pages: crate::series_pages::SeriesPages,
    value_through: u64,
    retained_floor: u64,
    /// Cached cost of registrations, stores and erase marks. Feed and header costs are separate.
    catalog_bytes: usize,
    registered_tables: OrdMap<TableRef, Version>,
    /// Ordered transaction edits at or above the feed floor. Purging never renumbers a surviving event.
    pub(crate) events: Revisions<Version, Revisions<u64, Edit>>,
    feed_bytes: usize,
    pub(crate) series: Revisions<InstantSeriesKey, PersistedTimeSeriesStore>,
    /// Every erase at or above the feed floor that removed a sample of the table. No event tells of it, so the feed of a reader
    /// who may hold the sample ends there. A mark names no place, because a place can name a person. So the feed of another
    /// place of the table ends as well.
    erased: ErasedTables,
    /// The system time of each commit in `events` that a head folded. The read floor is a time, and this says which of the
    /// commits it has passed.
    edit_times: OrdMap<(Timestamp, Version), ()>,
}

fn reduce_ops<'a>(ops: impl IntoIterator<Item = &'a Op>) -> Reduction {
    let mut reduction = Reduction::default();
    for op in ops { reduction.push(op); }
    reduction
}

impl PersistedTimeSeriesStore {
    fn retire_displaced_ends(live: &mut BTreeMap<i64, SlotEnd>, change: &Reduction, at: Version) -> Result<()> {
        for (lo, hi) in change.displaced() {
            while let Some((&start, &end)) = live.range(lo..=hi).next() {
                if !ends_with(Some(end), at) {
                    return Err(invalid("Transaction mask differs from its first displacing edit"));
                }
                live.remove(&start);
            }
        }
        Ok(())
    }

    /// Each live start carries the first physical mask still owed by a later edit.
    fn require_creations(
        &self, floor: Version, mut history: BTreeMap<Version, Vec<&Op>>,
        outside: &impl Fn(Version) -> bool, undone: &UndoneVersions,
    ) -> Result<()> {
        if !history_step::complete_extents(self.inline.len(), self.blocks.len()) {
            return Err(invalid("Missing inline block extent"));
        }
        let anchor = reduce_ops(history.remove(&floor).into_iter().flatten());
        let count = self.blocks.iter().take_while(|block| history_step::settled_prefix(block.created_at.0, floor.0)).count();
        let mut live = self.settled_ends(floor, count, anchor, outside, undone)?;
        let mut blocks = self.blocks.iter().zip(self.inline.values()).skip(count);
        for (at, ops) in history {
            let change = reduce_ops(ops);
            Self::retire_displaced_ends(&mut live, &change, at)?;
            if change.append.is_empty() { continue; }
            let (block, extent) = blocks.next().ok_or_else(|| invalid("Missing transaction block"))?;
            live.extend(block.created_ends(at, floor, change.append, extent)?);
        }
        if !packing_step::is_spent(blocks.next().is_some(), live.values().any(|end| !end.is_live())) {
            return Err(invalid("Transaction block or mask has no retained edit"));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn settle_block_ends(
        &self,
        block: &PersistedTimeSeriesBlock,
        floor: Version,
        anchor: &mut Reduction,
        outside: &impl Fn(Version) -> bool,
        undone: &UndoneVersions,
        prior: u64,
        live: &mut BTreeMap<i64, SlotEnd>,
    ) -> Result<()> {
        if outside(block.created_at) {
            return Err(invalid("Settled transaction creation outside selected history"));
        }
        let ends = block.inline_mask_positions(floor)?;
        let crossing = undone.reach(block.created_at.0, history_step::first_after(prior));
        let inspect = store_step::settled_sample_decode_needed(crossing, block.created_at.0, floor.0);
        let extent = self.inline.get(&block.created_at).ok_or_else(|| invalid("Missing inline block extent"))?;
        for (slot, image) in extent.slots.iter().enumerate() {
            if history_step::inspect_origin(inspect, || outside(image.origin)) {
                return Err(invalid("Packed transaction sample belongs to an undone version"));
            }
            image.settle(floor, anchor, ends.of(slot), live)?;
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
        for block in self.blocks.iter().take(count) {
            self.settle_block_ends(block, floor, &mut anchor, outside, undone, prior, &mut live)?;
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
    fn created_ends(&self, at: Version, floor: Version, put: BTreeMap<i64, Sample>, extent: &InlineExtent) -> Result<Vec<(i64, SlotEnd)>> {
        if !store_step::creation_matches(self.created_at.0, at.0, self.row_count, put.len()) {
            return Err(invalid("Transaction block differs from the creation sequence"));
        }
        let ends = self.inline_mask_positions(floor)?;
        put.into_iter().enumerate().map(|(slot, (start, row))| {
            let matches_digest = extent.slots.get(slot).map(|image| image.sample == SlotImage::digest(&row));
            if !history_step::created_sample(matches_digest) {
                return Err(invalid("Transaction sample differs from its creating edit"));
            }
            Ok((start, ends.of(slot)))
        }).collect()
    }

    // Once a bit is set, a later occurrence cannot change any cut, even after rewind.
    fn slot_ends(&self) -> SlotEnds {
        let mut ends = SlotEnds::live(self.row_count);
        for slot in self.retractions.base().iter() { ends.seal(slot); }
        for (at, bits) in self.retractions.deltas() {
            for slot in bits.iter() { ends.displace(slot, *at); }
        }
        ends
    }

    fn inline_mask_positions(&self, floor: Version) -> Result<SlotEnds> {
        let ends = self.slot_ends();
        for (at, bits) in self.retractions.deltas() {
            if !history_step::valid_displacements(mask_follows(*at, floor, self.created_at), || {
                bits.iter().any(|slot| !ends.of(slot as usize).is_at(*at))
            }) {
                return Err(invalid("Expected a single first displacement after creation and floor"));
            }
        }
        Ok(ends)
    }
}

impl InstantSeriesManifest {
    fn verify_manifest_versions(&self, head: Version, outside: &impl Fn(Version) -> bool) -> Result<()> {
        if self.events.keys().chain(self.edit_times.keys().map(|(_, at)| at)).chain(self.registered_tables.values()).any(|&v| outside(v)) {
            return Err(invalid("Instant series checkpoint registration or event outside selected history"));
        }
        // A restore undoes the batch of an erase and not the erase, so its mark may lie in an undone interval.
        if self.erased.by_table.values().any(|marks| store_step::after_cut(marks.newest(), head.0)) {
            return Err(invalid("Instant series erase above the head"));
        }
        Ok(())
    }

    fn collect_manifest_edits(&self) -> BTreeMap<InstantSeriesKey, BTreeMap<Version, Vec<&Op>>> {
        let mut edits = BTreeMap::<InstantSeriesKey, BTreeMap<Version, Vec<&Op>>>::new();
        for (&version, events) in self.events.iter() {
            for edit in events.values() {
                let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
                edits.entry(key).or_default().entry(version).or_default().push(&edit.op);
            }
        }
        edits
    }

    fn verify_manifest_creations(
        &self,
        mut edits: BTreeMap<InstantSeriesKey, BTreeMap<Version, Vec<&Op>>>,
        outside: &impl Fn(Version) -> bool,
        undone: &UndoneVersions,
    ) -> Result<()> {
        for (key, store) in self.series.iter() {
            let history = match edits.remove(key) {
                Some(history) => history,
                None => BTreeMap::new(),
            };
            store.require_creations(self.retained_floor(), history, outside, undone)?;
        }
        for history in edits.into_values() {
            if history.into_values().any(|ops| history_step::needs_block(reduce_ops(ops).append.len())) {
                return Err(invalid("Missing series for retained transaction starts"));
            }
        }
        Ok(())
    }

    /// Rewind physically discards undone starts and masks. A valid block
    /// descriptor alone cannot establish that its origins survived a restore.
    pub(crate) fn require_history(&self, head: Version, floor: u64, spans: impl Iterator<Item = UndoneSpan>) -> Result<()> {
        // The read floor can have settled the series above the last raise, and never above the head.
        if !store_step::history_floor_in_bounds(self.retained_floor, floor, head.0) {
            return Err(invalid("Instant series floor outside the raised history floor and the head"));
        }
        if self.is_empty() { return Ok(()); }
        let mut undone = UndoneVersions::new();
        for span in spans { undone.enter(span); }
        let outside = |v: Version| history_step::outside_history(v.0, head.0, || undone.undid(v.0));
        self.verify_manifest_versions(head, &outside)?;
        // A series can disappear entirely after erasure, leaving point edits.
        // Walk the union, so omitting the last block cannot hide an owed Put.
        let edits = self.collect_manifest_edits();
        self.verify_manifest_creations(edits, &outside, &undone)
    }

    /// The register codec checks the floor against retention. The catalog
    /// installs the independently authenticated block and feed index afterwards.
    pub(crate) fn floor_snapshot(&self) -> Self {
        Self { retained_floor: self.retained_floor, value_through: self.value_through, ..Self::default() }
    }

    /// The oldest cut that the series answer. It lies at the raised history floor or above it.
    pub fn retained_floor(&self) -> Version { Version(self.retained_floor) }

    /// A replay needs the original basis as well as today's selection.
    pub fn check_retained_version(&self, cut: Version) -> Result<AdmittedCut> {
        admit_cut(self.retained_floor, cut)
    }

    pub fn record_edits(&mut self, version: Version, edits: &[rtdb_series::instant::Edit]) {
        if edits.is_empty() { return; }
        let mut batch = Revisions::default();
        for (i, edit) in edits.iter().enumerate() { batch.insert(i as u64, edit.clone()); }
        let previous = self.events.insert(version, batch);
        if previous { self.recount_feed(); } else { self.charge_edits(version, edits); }
    }

    /// Ordering uses only commitments and the visibility index.
    pub fn select_samples(
        &self, query: &rtdb_read::query::Query, at: Version, time: Timestamp,
        access: rtdb_domain::scope::RowAccess, visibility: Option<&str>,
        closed: impl Fn(&rtdb_storage_encoding::key_id::KeyId) -> bool, budget: &mut impl rtdb_budget::admission::Admission,
        purpose: rtdb_read::read::series::Purpose,
    ) -> Result<rtdb_read::read::series::Selection> {
        rtdb_read::read::series::resident(self.read_samples(query, at, time, access, visibility, closed, budget, purpose))
    }

    pub async fn read_samples(
        &self, query: &rtdb_read::query::Query, at: Version, time: Timestamp,
        access: rtdb_domain::scope::RowAccess, visibility: Option<&str>,
        closed: impl Fn(&rtdb_storage_encoding::key_id::KeyId) -> bool, budget: &mut impl rtdb_budget::admission::Admission,
        purpose: rtdb_read::read::series::Purpose,
    ) -> Result<rtdb_read::read::series::Selection> {
        let at = self.check_retained_version(at)?;
        let zones = if access.is_allowed() {
            ZoneMapQuery::unrestricted()
        } else {
            ZoneMapQuery::unrestricted().with_labels(rtdb_format::zone_map::ScopeDomain::Any, std::iter::empty())
        };
        use rtdb_read::read::series;
        let table = query.predicate.table.table_ref();
        series::select_with(self, query, |(place, id)| {
            let lower = InstantSeriesKey::new(table.clone(), place.clone(), id.clone());
            let (key, store) = self.series.range(lower..).next()?;
            let (key, store) = history_step::read_candidate(key.table == table, (key, store))?;
            Some(((key.place.clone(), key.series_id.clone()), sample_retention::Cursor::new(store, at, &zones)))
        }, time, access, visibility, closed, budget, purpose).await
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        store_step::manifest_is_empty_state(
            self.retained_floor,
            self.events.is_empty(),
            self.registered_tables.is_empty(),
            self.series.is_empty(),
            self.erased.is_empty(),
            self.edit_times.is_empty(),
        )
    }

    /// The newest erase at or above the feed floor that took a sample of `table`.
    pub fn erased_at(&self, table: &TableRef) -> Option<Version> { self.erased.get(table).map(|marks| Version(marks.newest())) }

    pub fn has_tables(&self) -> bool { store_step::has_registrations(self.registered_tables.len()) }

    pub fn erased(&self) -> &ErasedTables { &self.erased }

    pub fn events(&self) -> &Revisions<Version, Revisions<u64, Edit>> { &self.events }

    pub fn series(&self) -> &Revisions<InstantSeriesKey, PersistedTimeSeriesStore> { &self.series }

    pub fn is_instant_series_table(&self, table: &TableRef) -> bool {
        self.registered_tables.contains_key(table)
    }

    pub fn series_store(&self, key: &InstantSeriesKey) -> Option<&PersistedTimeSeriesStore> {
        self.series.get(key)
    }

    /// Installs a block in an inherited series image.
    #[cfg(any(test, feature = "test-support"))]
    pub fn append_inherited(&mut self, key: InstantSeriesKey, block: PersistedTimeSeriesBlock) -> Result<()> {
        let mut next = self.clone();
        next.append_block(key, block)?;
        next.update_catalog(self);
        *self = next;
        Ok(())
    }

    fn block_cut(&self) -> BlockCut { BlockCut { floor: self.retained_floor, through: self.value_through } }

    fn append_block(&mut self, key: InstantSeriesKey, block: PersistedTimeSeriesBlock) -> Result<()> {
        let cut = self.block_cut();
        self.series.ensure(key, Default::default).append_registered(block, Version(0), cut)
    }

    fn require_transaction_version(&self, version: Version) -> Result<()> {
        if !store_step::transaction_follows_floor(version.0, self.retained_floor) {
            return Err(invalid("Transaction does not follow the retained series floor"));
        }
        Ok(())
    }

    /// Folds the series section of the commit at `cut`.
    pub(crate) fn fold_commit(&mut self, delta: &InstantSeriesDelta, cut: TimedCut) -> Result<()> {
        self.apply_delta(delta)?;
        let at = cut.basis.version();
        if self.events.contains_key(&at) { self.edit_times.insert((cut.system_time, at), ()); }
        Ok(())
    }

    fn collect_delta_reductions(
        edits: &[Edit],
        manifest: &InstantSeriesManifest,
    ) -> Result<BTreeMap<InstantSeriesKey, Reduction>> {
        let mut reductions = BTreeMap::new();
        for edit in edits {
            let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
            if !store_step::registered_edit(edit.valid(), || manifest.is_instant_series_table(&key.table)) {
                return Err(invalid("Invalid or unregistered series edit"));
            }
            reductions.entry(key).or_insert_with(Reduction::default).push(&edit.op);
        }
        Ok(reductions)
    }

    fn collect_displaced_masks(
        store: &PersistedTimeSeriesStore,
        reduction: &Reduction,
    ) -> BTreeMap<usize, RoaringBitmap> {
        let mut masks = BTreeMap::<usize, RoaringBitmap>::new();
        for (first, last) in reduction.displaced() {
            for (_, chain) in store.slots.range(first..=last) {
                if let Some((index, slot)) = history_step::newest_slot(chain) {
                    masks.entry(index).or_default().insert(slot);
                }
            }
        }
        masks
    }

    fn apply_store_displacements(
        store: &mut PersistedTimeSeriesStore,
        version: Version,
        reduction: &Reduction,
    ) -> Result<()> {
        if !store_step::block_strictly_newer(store.blocks.last().map(|b| b.created_at.0), version.0) {
            return Err(invalid("Expected ordered transaction blocks"));
        }
        let masks = Self::collect_displaced_masks(store, reduction);
        for (index, mask) in masks {
            let newly_hidden = store.block_mut(index)?.retract_at(version, mask)?;
            if let Some(view) = &mut store.evidence {
                view.since = Version(history_step::displaced_since(view.since.0, version.0, newly_hidden));
            }
        }
        if let Some(view) = &mut store.evidence {
            for (lo, hi) in reduction.displaced() { view.index.remove(lo, hi); }
        }
        Ok(())
    }

    /// Deterministically applies one durable [`InstantSeriesDelta`].
    pub fn apply_delta(&mut self, delta: &InstantSeriesDelta) -> Result<()> {
        let InstantSeriesDelta { version, registrations, edits } = delta;
        self.require_transaction_version(*version)?;
        if !store_step::after_cut(version.0, self.value_through) { return Err(invalid("Series transaction precedes checkpoint")); }
        let mut next = self.clone();
        for table in registrations {
            next.registered_tables.entry(table.clone()).or_insert(*version);
        }
        let reductions = Self::collect_delta_reductions(edits, &next)?;
        for (key, reduction) in reductions {
            if let Some(store) = next.series.get_mut(&key) {
                Self::apply_store_displacements(store, *version, &reduction)?;
            }
            if history_step::needs_block(reduction.append.len()) {
                let samples = reduction.append.into_values().collect::<Vec<_>>();
                let block = PersistedTimeSeriesBlock::from_samples(*version, &samples)?;
                next.append_block(key, block)?;
            }
        }
        next.record_edits(*version, edits);
        next.update_catalog(self);
        *self = next;
        Ok(())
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
        for (table, marks) in capped.erased.clone().by_table.iter() {
            if !store_step::after_cut(marks.newest(), cut.0) { continue; }
            if let Some(kept) = marks.kept(0, cut.0) { capped.erased.insert(table.clone(), kept); }
            else { capped.erased.remove(table); }
        }
        capped.update_catalog(self);
        Ok(capped)
    }

    /// The restore to `cut`. An erase above it stays applied, and so does its mark.
    pub fn rewind(&mut self, cut: Version) -> Result<()> {
        admit_cut(self.retained_floor, cut)?;
        self.value_through = store_step::checkpoint_at_cut(self.value_through, cut.0);
        for (table, at) in self.registered_tables.clone().iter() {
            if store_step::after_cut(at.0, cut.0) {
                self.registered_tables.remove(table);
                self.erased.remove(table);
            }
        }
        self.events.retain(|at, _| !store_step::after_cut(at.0, cut.0));
        self.recount_feed();
        while let Some((key, _)) = self.edit_times.get_max().copied().filter(|((_, at), _)| store_step::after_cut(at.0, cut.0)) {
            self.edit_times.remove(&key);
        }
        self.rewind_series(cut);
        self.recount_catalog();
        Ok(())
    }

    fn rewind_series(&mut self, cut: Version) {
        for (key, old) in self.series.clone().iter() {
            let mut store = old.clone();
            store.rewind(cut, self.value_through);
            match history_step::rewound_store(store.is_empty(), || store != *old) {
                history_step::Rewind::Remove => self.series.remove(key),
                history_step::Rewind::Replace => { self.series.insert(key.clone(), store); }
                history_step::Rewind::Keep => {}
            }
        }
    }

    /// Whether any retained series edit below `floor` has not yet been settled.
    pub(crate) fn needs_compact_below(&self, floor: Timestamp) -> bool {
        self.settlement_below(floor).is_some()
    }

    fn settlement_below(&self, floor: Timestamp) -> Option<Version> {
        let latest = self.edit_times.range(..(floor, Version(0))).next_back().map(|((_, at), _)| at.0);
        store_step::settlement_target(latest, self.retained_floor).map(Version)
    }

    /// The history without what no cut at or above the read floor needs, or none where it holds nothing of that. The newest
    /// commit before the floor that edited a series becomes the floor of the series: a read as of the floor shows the series
    /// as that commit left them, and every cut below it is retired. So each older edit goes without an ordered raise, and so
    /// does each older mark. The commit itself stays until a later one passes the floor.
    pub(crate) fn compact_below(&self, floor: Timestamp) -> Result<Option<Self>> {
        let Some(settled) = self.settlement_below(floor) else { return Ok(None) };
        // A creation or displacement above the last floor must have a
        // surviving edit. An erased sentinel never masks a surviving slot.
        let mut touched = std::collections::BTreeSet::new();
        for (_, edits) in self.events.range((std::ops::Bound::Excluded(self.retained_floor()), std::ops::Bound::Included(settled))) {
            for edit in edits.values() {
                if !edit.names_no_series() {
                    touched.insert(InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone()));
                }
            }
        }
        let mut next = self.clone();
        next.settle(settled, touched.iter())?;
        Ok(Some(next))
    }

    /// Stage every replacement before dropping any feed history or installing a base mask.
    pub fn compact_through(&mut self, floor: Version) -> Result<()> {
        admit_cut(self.retained_floor, floor)?;
        let series = self.series.clone();
        self.settle(floor, series.keys())
    }

    fn settle<'a>(&mut self, floor: Version, keys: impl Iterator<Item = &'a InstantSeriesKey>) -> Result<()> {
        let old = self.clone();
        let mut series = self.series.clone();
        for key in keys {
            let Some(store) = self.series.get(key) else { continue };
            let packed = store.merge_settled(self.block_cut(), floor)?;
            if packed != *store { series.insert(key.clone(), packed); }
        }
        self.series = series;
        self.retained_floor = floor.0;
        // A feed page may have stopped inside the floor commit.
        self.retire_before(floor);
        self.erased.retire_before(floor.0);
        self.update_catalog(&old);
        while let Some((key, _)) = self.edit_times.get_min().copied().filter(|((_, at), _)| store_step::retire_edit_time(at.0, floor.0)) {
            self.edit_times.remove(&key);
        }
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

fn encode_registered_tables(manifest: &InstantSeriesManifest) -> Result<Vec<manifest_wire::TableName>> {
    let mut registered_tables = Vec::with_capacity(manifest.registered_tables.len());
    for (table, registered_at) in &manifest.registered_tables {
        if !store_step::table_names_nonempty(table.schema.len(), table.table.len()) {
            return Err(invalid("InstantSeriesManifest table requires non-empty schema and table names"));
        }
        registered_tables.push(manifest_wire::TableName {
            registered_at: Some(registered_at.0),
            schema: table.schema.clone(),
            table: table.table.clone(),
        });
    }
    Ok(registered_tables)
}

fn encode_manifest_series(manifest: &InstantSeriesManifest) -> Result<Vec<manifest_wire::SeriesEntry>> {
    let mut series = Vec::with_capacity(manifest.series.len());
    for (key, store) in manifest.series.iter() {
        if !store_step::table_names_nonempty(key.table.schema.len(), key.table.table.len()) {
            return Err(invalid("InstantSeriesManifest series requires non-empty schema and table names"));
        }
        let blocks = store.blocks().iter().map(encode_block_entry).collect::<Result<Vec<_>>>()?;
        series.push(manifest_wire::SeriesEntry {
            schema: key.table.schema.clone(),
            table: key.table.table.clone(),
            place: Some(key.place.clone()),
            series_id: Some(key.series_id.clone()),
            blocks,
        });
    }
    Ok(series)
}

fn encode_manifest_proto(manifest: &InstantSeriesManifest) -> Result<proto::InstantSeriesManifest> {
    let registered_tables = encode_registered_tables(manifest)?;
    let series = encode_manifest_series(manifest)?;
    let events = manifest.events.iter().flat_map(|(at, edits)| edits.iter().map(move |(ordinal, edit)| {
        manifest_wire::FeedEdit { version: Some(at.0), ordinal: Some(*ordinal), edit: Some(encode_edit(edit)) }
    })).collect();
    let erased = manifest.erased.by_table.iter().map(|(table, marks)| records::encode_marks(table, marks)).collect();
    let edit_times = manifest.edit_times.iter()
        .map(|((time, at), _)| manifest_wire::EditTime { version: Some(at.0), time: Some(time.0) }).collect();
    Ok(proto::InstantSeriesManifest {
        retained_floor: Some(manifest.retained_floor), registered_tables, series, events, erased, edit_times,
        erased_count: Some(manifest.erased.len() as u64), value_through: Some(manifest.value_through),
    })
}

fn decode_registered_tables(entries: Vec<manifest_wire::TableName>) -> Result<OrdMap<TableRef, Version>> {
    let mut registered_tables = OrdMap::new();
    for entry in entries {
        let table = decode_table_ref(entry.schema, entry.table)?;
        let registered_at = Version(SNAPSHOT.required(entry.registered_at, "the registration of a series table")?);
        if registered_tables.insert(table, registered_at).is_some() {
            return Err(invalid("InstantSeriesManifest repeats a registered table"));
        }
    }
    Ok(registered_tables)
}

fn decode_manifest_series(
    entries: Vec<manifest_wire::SeriesEntry>,
    value_through: u64,
    retained_floor: u64,
    registered_tables: &OrdMap<TableRef, Version>,
    budget: &mut DecodeBudget<'_>,
) -> Result<Revisions<InstantSeriesKey, PersistedTimeSeriesStore>> {
    let mut series = Revisions::default();
    for entry in entries {
        let key = series_key(decode_table_ref(entry.schema, entry.table)?, entry.place, entry.series_id)?;
        let mut store = PersistedTimeSeriesStore::default();
        let registered_at = registered_tables.get(&key.table)
            .ok_or_else(|| invalid("Unregistered series in checkpoint"))?;
        for entry in entry.blocks {
            // The wire buffers coexist with the inline Arc, frames and decoded masks.
            let inline = entry.inline.as_ref().map_or(0, Vec::len);
            let (masks, scratch) = store_step::retraction_charge(entry.versioned_retractions.len(), inline);
            budget.charge(masks, scratch)?;
            let block = decode_block_entry(entry)?;
            store.append_within(block, *registered_at, BlockCut { floor: retained_floor, through: value_through }, budget)?;
            budget.charge(0, 0)?;
        }
        if series.insert(key, store) {
            return Err(invalid("InstantSeriesManifest repeats a series key"));
        }
    }
    Ok(series)
}

fn decode_manifest_erased(
    manifest: &mut InstantSeriesManifest,
    erased_count: Option<u64>,
    erased: Vec<manifest_wire::ErasedTable>,
    budget: &mut DecodeBudget<'_>,
) -> Result<()> {
    // A reader of the feed learns from these marks that samples went. One that got lost would leave it with the old ones.
    let marks = rtdb_storage_encoding::needed::whole("erased", erased_count, erased)
        .map_err(|refused| invalid(format!("InstantSeriesManifest's {refused}")))?;
    for mark in marks {
        let count = mark.spans.len();
        let bytes = history_step::erase_allocation(size_of::<(TableRef, EraseMarks)>(), count, size_of::<EraseSpan>());
        budget.charge(bytes, 0)?;
        let table = decode_table_ref(mark.schema, mark.table)?;
        let mut spans = Vec::with_capacity(count);
        for span in mark.spans {
            spans.push(EraseSpan {
                first: SNAPSHOT.required(span.first, "the first erase of a series mark")?,
                last: SNAPSHOT.required(span.last, "the last erase of a series mark")?,
            });
        }
        budget.release(records::repeated_bytes::<manifest_wire::EraseSpan>(count))?;
        let oldest = spans.first().map_or(0, |span| span.first);
        let Some(marks) = EraseMarks::read(spans) else { return Err(invalid("Invalid instant series erase marks")) };
        let reg = manifest.registered_tables.get(&table).map(|v| v.0);
        let dup = manifest.erased.by_table.contains_key(&table);
        if !store_step::erase_mark_valid(oldest, manifest.retained_floor, reg, dup) {
            return Err(invalid("Invalid instant series erase mark"));
        }
        manifest.erased.insert(table, marks);
    }
    Ok(())
}

fn decode_manifest_events(
    manifest: &mut InstantSeriesManifest,
    events: Vec<manifest_wire::FeedEdit>,
    budget: &mut DecodeBudget<'_>,
) -> Result<()> {
    let mut previous: Option<(u64, u64)> = None;
    for event in events {
        let wire = event.edit.ok_or_else(|| invalid("Missing instant series feed edit"))?;
        // read_edit moves the owned fields into a new edit and ordered set.
        let units = match &wire.op {
            Some(rtdb_tx_contract::fold::instant_series_edit::Op::Put(row)) => row.units.len(),
            _ => 0,
        };
        budget.charge(history_step::feed_allocation(size_of::<Edit>(), store_step::unit_charge(units, 0).0), 0)?;
        let edit = read_edit(wire)?;
        budget.release(records::repeated_bytes::<Vec<u8>>(units))?;
        let sound = store_step::settled_edit_is_sound(
            edit.names_no_series(),
            edit == Edit::erased(edit.table.clone()),
            edit.valid(),
        );
        if !sound { return Err(invalid("Malformed retained series edit")); }
        let at = Version(SNAPSHOT.required(event.version, "the version of a series edit")?);
        let ordinal = SNAPSHOT.required(event.ordinal, "the ordinal of a series edit")?;
        let reg = manifest.registered_tables.get(&edit.table.table_ref()).map(|v| v.0);
        if !store_step::feed_event_position_valid(at.0, ordinal, manifest.retained_floor, previous, reg) {
            return Err(invalid("Invalid instant series feed position"));
        }
        previous = Some((at.0, ordinal));
        manifest.events.ensure(at, Default::default).insert(ordinal, edit);
    }
    Ok(())
}

fn decode_manifest_edit_times(
    manifest: &mut InstantSeriesManifest,
    edit_times: Vec<manifest_wire::EditTime>,
) -> Result<()> {
    for edited in edit_times {
        let at = Version(SNAPSHOT.required(edited.version, "the version of a series commit")?);
        let time = Timestamp(SNAPSHOT.required(edited.time, "the time of a series commit")?);
        let last = manifest.edit_times.get_max().map(|((held, last), _)| (last.0, held.0));
        if !store_step::edit_time_monotonic(at.0, time.0, manifest.retained_floor, last) {
            return Err(invalid("Invalid time of an instant series edit"));
        }
        manifest.edit_times.insert((time, at), ());
    }
    Ok(())
}

fn decode_manifest_proto(msg: proto::InstantSeriesManifest) -> Result<InstantSeriesManifest> {
    decode_manifest_within(msg, &mut DecodeBudget::Resident)
}

fn decode_manifest_within(msg: proto::InstantSeriesManifest, budget: &mut DecodeBudget<'_>) -> Result<InstantSeriesManifest> {
    let retained_floor = SNAPSHOT.required(msg.retained_floor, "the retained floor of the series")?;
    let registered_tables = decode_registered_tables(msg.registered_tables)?;
    let value_through = SNAPSHOT.required(msg.value_through, "the series value cut")?;
    let series = decode_manifest_series(msg.series, value_through, retained_floor, &registered_tables, budget)?;
    let mut manifest = InstantSeriesManifest {
        value_through, pages: Default::default(), retained_floor, registered_tables, series, events: Revisions::default(), erased: ErasedTables::default(),
        edit_times: OrdMap::new(), feed_bytes: 0, catalog_bytes: 0,
    };
    let marks = records::repeated_bytes::<manifest_wire::ErasedTable>(msg.erased.len());
    decode_manifest_erased(&mut manifest, msg.erased_count, msg.erased, budget)?;
    budget.release(marks)?;
    let edits = records::repeated_bytes::<manifest_wire::FeedEdit>(msg.events.len());
    decode_manifest_events(&mut manifest, msg.events, budget)?;
    budget.release(edits)?;
    manifest.recount_feed();
    decode_manifest_edit_times(&mut manifest, msg.edit_times)?;
    manifest.recount_catalog();
    Ok(manifest)
}

fn encode_block_entry(block: &PersistedTimeSeriesBlock) -> Result<manifest_wire::BlockEntry> {
    block.validate()?;
    let row_count = history_step::wire_rows(block.row_count)
        .ok_or_else(|| invalid("PersistedTimeSeriesBlock row_count exceeds u32"))?;
    Ok(manifest_wire::BlockEntry {
        block_id: block.block_id.to_vec(),
        inline: Some(block.bytes.to_vec()),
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
    let bytes = SNAPSHOT.required(entry.inline, "the bytes of a series block")?.into();
    let zone_map_salt: [u8; 32] = entry
        .zone_map_salt
        .try_into()
        .map_err(|_| invalid("PersistedTimeSeriesBlock zone_map_salt must be 32 bytes"))?;
    let zm = entry
        .zone_map
        .ok_or_else(|| invalid("PersistedTimeSeriesBlock missing zone_map"))?;
    let stated = || invalid("PersistedTimeSeriesBlock zone_map must state its blooms, bounds and flags");
    let flags = history_step::zone_flags(zm.flags.ok_or_else(stated)?)
        .ok_or_else(|| invalid("PersistedTimeSeriesBlock zone_map flags exceed u8"))?;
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
        bytes,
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
    if !store_step::table_names_nonempty(schema.len(), table.len()) {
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

    /// The block of a transaction that put one sample.
    fn stored() -> Result<PersistedTimeSeriesBlock> {
        PersistedTimeSeriesBlock::from_samples(Version(1), &[Sample {
            at_micros: 5, accepted_micros: Some(10), value: vec![17], label: vec![2],
            units: BTreeSet::new(), expires_micros: None, expires_after_micros: None,
        }])
    }

    fn series_image(block: &PersistedTimeSeriesBlock) -> Result<proto::InstantSeriesManifest> {
        Ok(proto::InstantSeriesManifest {
            registered_tables: vec![manifest_wire::TableName {
                schema: "app".into(), table: "samples".into(), registered_at: Some(1),
            }],
            series: vec![manifest_wire::SeriesEntry {
                schema: "app".into(), table: "samples".into(), place: Some(vec![1]), series_id: Some(vec![2]),
                blocks: vec![encode_block_entry(block)?],
            }],
            value_through: Some(0), retained_floor: Some(0), erased_count: Some(0), ..Default::default()
        })
    }

    #[test]
    fn packed_singleton_deltas_need_room_before_the_first_mask_is_decoded() -> Result<()> {
        use rtdb_budget::{errors::MEMORY_BUDGET_EXCEEDED, memory::MemoryBudget};
        use rtdb_scalar::varint;

        let mut image = series_image(&stored()?)?;
        let mut bitmap = Vec::new();
        RoaringBitmap::from_iter([0]).serialize_into(&mut bitmap).unwrap();
        let mut wire = vec![0];
        let count = 16_384u64;
        varint::append(&mut wire, count);
        for at in 2..count + 2 {
            wire.extend_from_slice(&at.to_le_bytes());
            varint::append(&mut wire, bitmap.len() as u64);
            wire.extend_from_slice(&bitmap);
        }
        image.series[0].blocks[0].versioned_retractions = wire;
        let held = image.encoded_len();
        let node = MemoryBudget::new(3 * held);
        let require = |index: usize, scratch| node.reserve(index.saturating_add(scratch)).map(drop);
        let mut budget = DecodeBudget::Opening { held, require: &require };
        assert_eq!(decode_manifest_within(image.clone(), &mut budget).unwrap_err().code, MEMORY_BUDGET_EXCEEDED);
        assert_eq!(decode_manifest_proto(image).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        Ok(())
    }

    fn two_slots() -> Result<PersistedTimeSeriesBlock> {
        let sample = stored()?.samples(held_by_the_head)?.pop().unwrap();
        PersistedTimeSeriesBlock::from_samples(Version(1), &[
            sample.clone(), Sample { at_micros: 6, ..sample },
        ])
    }

    #[test]
    fn disjoint_deltas_stay_charged_after_the_frame_scratch_is_released() -> Result<()> {
        let mut block = two_slots()?;
        block.retract_at(Version(2), [0].into_iter().collect())?;
        block.retract_at(Version(3), [1].into_iter().collect())?;
        let image = series_image(&block)?;
        let wire = image.series[0].blocks[0].versioned_retractions.len();
        let charges = parking_lot::Mutex::new(Vec::new());
        let require = |held, scratch| {
            charges.lock().push((held, scratch));
            Ok(())
        };
        let mut budget = DecodeBudget::Opening { held: 0, require: &require };
        let decoded = decode_manifest_within(image, &mut budget)?;
        let store = decoded.series.values().next().unwrap();
        assert_eq!(store.blocks()[0], block);
        let charges = charges.lock();
        let (masks, scratch) = charges[0];
        assert_eq!(masks, 128 + 8 * wire);
        assert!(scratch >= block.bytes.len() + 2 * size_of::<(Version, &[u8])>());
        assert!(charges.iter().all(|&(held, _)| held >= masks));
        assert_eq!(charges.last().unwrap().1, 0);
        let samples = block.samples(held_by_the_head)?;
        let fields: usize = samples.iter().map(|row| budget::sample_bytes(row, row.value.len() as u64)).sum();
        assert_eq!(store.catalog_bytes - fields, 512 + 128 + 2 * 256);
        Ok(())
    }

    #[test]
    fn a_repeated_slot_is_refused_even_when_the_mask_cardinalities_fit() -> Result<()> {
        let mut image = series_image(&two_slots()?)?;
        let mut overlapping = VersionedRetractions::empty();
        for at in [3, 2] { overlapping.record_delta(Version(at), [0].into_iter().collect()); }
        assert_eq!(overlapping.deltas().len(), 2);
        image.series[0].blocks[0].versioned_retractions = overlapping.encode()?;
        assert!(decode_manifest_proto(image.clone()).is_err());
        overlapping.compact_through(Version(2));
        image.retained_floor = Some(2);
        image.series[0].blocks[0].versioned_retractions = overlapping.encode()?;
        assert!(decode_manifest_proto(image).is_err());
        Ok(())
    }

    #[test]
    fn a_stored_entry_that_would_hide_its_block_is_a_corrupt_object() -> Result<()> {
        let block = stored()?;
        let edits: [fn(&mut manifest_wire::BlockEntry); 5] = [
            |entry| entry.row_count = Some(0),
            |entry| entry.zone_map.as_mut().unwrap().flags = Some(0x80),
            |entry| entry.zone_map.as_mut().unwrap().flags = Some(u32::from(rtdb_format::zone_map::FLAG_EMPTY_PAGE)),
            |entry| entry.zone_map.as_mut().unwrap().single_unit_salted_tag = Some(vec![1; 16]),
            |entry| entry.zone_map.as_mut().unwrap().min_valid_from = Some(7),
        ];
        for edit in edits {
            let mut wire = encode_block_entry(&block)?;
            edit(&mut wire);
            assert_eq!(decode_block_entry(wire).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        }
        Ok(())
    }

    #[test]
    fn checkpoint_cannot_merge_two_masks_for_one_physical_block() -> Result<()> {
        let mut store = PersistedTimeSeriesStore::new();
        store.append_entry(stored()?)?;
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

fn encode_sample(row: &Sample) -> rtdb_tx_contract::fold::instant_series_edit::Sample {
    rtdb_tx_contract::fold::instant_series_edit::Sample {
        at_micros: Some(row.at_micros), label: row.label.clone(), value: Some(row.value.clone()),
        units: row.units.iter().cloned().collect(), accepted_micros: row.accepted_micros,
        expires_micros: row.expires_micros, expires_after_micros: row.expires_after_micros,
    }
}

fn decode_sample(row: rtdb_tx_contract::fold::instant_series_edit::Sample) -> Result<Sample> {
    if !row.units.is_sorted_by(|left, right| left < right) {
        return Err(invalid("Noncanonical sample unit set"));
    }
    Ok(Sample {
        at_micros: SNAPSHOT.required(row.at_micros, "the instant of a sample")?, label: row.label,
        value: SNAPSHOT.required(row.value, "the value of a sample")?, units: row.units.into_iter().collect(),
        accepted_micros: row.accepted_micros, expires_micros: row.expires_micros, expires_after_micros: row.expires_after_micros,
    })
}

pub fn encode_edit(edit: &Edit) -> rtdb_tx_contract::fold::InstantSeriesEdit {
    use rtdb_tx_contract::fold::instant_series_edit::Op as Wire;
    rtdb_tx_contract::fold::InstantSeriesEdit {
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

pub fn decode_edit(wire: rtdb_tx_contract::fold::InstantSeriesEdit) -> Result<Edit> {
    let edit = read_edit(wire)?;
    if !edit.valid() { return Err(invalid("Malformed instant series operation")); }
    Ok(edit)
}

fn read_edit(wire: rtdb_tx_contract::fold::InstantSeriesEdit) -> Result<Edit> {
    use rtdb_tx_contract::fold::instant_series_edit::Op as Wire;
    Ok(Edit {
        table: rtdb_schema::model::TableName::new(&wire.schema, &wire.table).ok_or_else(|| invalid("Invalid series table"))?,
        place: wire.place, series_id: wire.series_id, key_payload: SNAPSHOT.required(wire.key_payload, "the key of a series edit")?, label: wire.label,
        op: match wire.op.ok_or_else(|| invalid("Missing series operation"))? {
            Wire::Put(row) => Op::Put(decode_sample(row)?),
            Wire::PointMicros(t) => Op::Point(t),
            Wire::Span(span) => {
                let SpanFields { from, to } = series_span(&span);
                let (from, to) = history_step::removal_span(from, to).map_err(|missing| match missing {
                    history_step::MissingBound::Start => invalid("A series removal lost its start"),
                    history_step::MissingBound::End => invalid("A series removal lost its end"),
                })?;
                Op::Span { from, to }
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
            Some(TimeSeriesValueRef::Int64(v)) => store_step::sample_origin(v as u64, created_at.0),
            _ => None,
        }.map(Version).ok_or_else(|| invalid("Invalid transaction sample origin"))?;
        Ok((origin, Self::sample_at(block, slot)?))
    }

    fn from_versioned_samples(created_at: Version, samples: &[Sample], origins: Vec<i64>) -> Result<Self> {
        let block = Self::sample_columns(samples, origins)?;
        Ok(Self::describe_samples(created_at, samples, &block, block.encode()?.into()))
    }

    fn sample_columns(samples: &[Sample], origins: Vec<i64>) -> Result<TimeSeriesBlock> {
        if !store_step::ordered_block(samples.len(), || samples.is_sorted_by(|left, right| {
            history_step::increasing_instants(left.at_micros, right.at_micros)
        })) {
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
        let unbound = samples.iter().any(|row| row.units.is_empty());
        let units = match history_step::unit_certificate(unbound, samples) {
            None => Vec::new(),
            Some(bound) => bound.iter().flat_map(|row| &row.units).map(|unit| rtdb_storage_encoding::key_id::KeyId::of(unit).0).collect(),
        };
        Self {
            block_id, created_at, encoded_bytes: bytes.len() as u64, row_count: samples.len(), bytes, zone_map_salt,
            zone_map: block.to_zone_map(&zone_map_salt, &labels, &units),
            retractions: SeriesMasks::default(),
        }
    }

    fn sample_block(&self, charge: impl FnOnce(usize) -> Result<()>) -> Result<TimeSeriesBlock> {
        let (block, ()) = TimeSeriesExtents::read(&self.bytes)?.decode_within(charge)?;
        if !store_step::decoded_block(self.describes(&block), || block.timestamps().is_sorted_by(|&left, &right| {
            history_step::increasing_instants(left, right)
        })) {
            return Err(invalid("Invalid transaction block dimensions"));
        }
        Ok(block)
    }

    fn sample_at(block: &TimeSeriesBlock, slot: usize) -> Result<Sample> {
        let column = |name| match block.column(name).and_then(|values| values.get(slot)) {
            Some(TimeSeriesValueRef::Bytes(bytes)) => Ok(bytes),
            _ => Err(invalid("Missing binary sample column")),
        };
        let mut row = rtdb_tx_contract::fold::instant_series_edit::Sample::decode(column("metadata")?).map_err(malformed)?;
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
        if !history_step::cut_agrees(self.version.0, cut.basis.version().0) {
            return Err(invalid("Series transaction stamp differs from the ordered cut"));
        }
        for edit in &self.edits {
            let Op::Put(row) = &edit.op else { continue; };
            if !store_step::delta_put_stamp_valid(
                row.accepted_micros == Some(cut.system_time.0),
                row.expires_after_micros.is_some(),
                row.expires_micros,
                cut.system_time.0,
            ) {
                return Err(invalid("Series transaction stamp differs from the ordered cut"));
            }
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
    let store = manifest.series.ensure(key.clone(), Default::default);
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
    manifest.recount_catalog();
    assert_eq!(restore(&manifest)?, manifest);
    // A valid descriptor can still alias the prior incarnation or the staged sentinel.
    for origin in [0, 1] {
        let replacement = PersistedTimeSeriesBlock::from_versioned_samples(
            Version(2), std::slice::from_ref(&sample), vec![origin],
        )?;
        let bytes = encode_block_entry(&replacement)?;
        let mut wire = encode_manifest_proto(&manifest)?;
        wire.retained_floor = Some(2);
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
fn incremental_masks_follow_physical_slots_across_replacement_and_rewind() -> Result<()> {
    let sample = |at_micros| Sample {
        at_micros, accepted_micros: Some(10), value: vec![1], label: vec![2],
        units: BTreeSet::new(), expires_micros: None, expires_after_micros: None,
    };
    let mut store = PersistedTimeSeriesStore::new();
    let mut first = PersistedTimeSeriesBlock::from_samples(Version(1), &[sample(-4), sample(0), sample(8)])?;
    first.retract_at(Version(3), [0].into_iter().collect())?;
    store.append_entry(first.clone())?;
    let before = store.clone();
    assert!(store.append_entry(first).is_err(), "a block comes once");
    assert_eq!(store, before);
    store.append_entry(PersistedTimeSeriesBlock::from_samples(Version(4), &[sample(-4)])?)?;
    let compare = |store: &PersistedTimeSeriesStore| {
        let mut rebuilt = store.clone();
        rebuilt.rebuild_evidence(0);
        assert_eq!(store.evidence, rebuilt.evidence);
    };
    compare(&store);
    store.rewind(Version(2), 0);
    assert_eq!(store.inline.len(), 1);
    compare(&store);
    Ok(())
}
