#![forbid(unsafe_code)]

//! Compact, erasure-safe per-page IFC label-bitset, erasure-unit, and bitemporal valid-time zone maps.
//!
//! Zone maps live strictly inside the sealed, erasure-puncturable [`crate::page_directory::PageDirectory`]
//! and derive all label and erasure-unit bits from a per-run salt destroyed upon cryptographic erasure.
//! No raw plaintext label, key, or un-erased PII is ever stored in a [`PageZoneMap`].

use std::{collections::BTreeSet, sync::Arc};

use rtdb_value::{
    error::{Anomaly, Result},
    time::{EventHeader, EventOp},
    unit_digest::{UNITS, UnitDigest, attached},
    value::Value,
};
use sha2::{Digest, Sha256};

use crate::{
    batch::EventBatch,
    event::{EncodedEvent, EventRef, StoredEvent, StoredOperation, encoded_units},
    label_slots::Stems,
    page_facts::{PageFold, Seen},
    tag_marks::{Tag as Stem, joined, tag_mark},
};

pub use crate::page_facts::{
    FLAG_ALL_ROWS_UNIT_BOUND, FLAG_EMPTY_PAGE, FLAG_EXACT_UNIT_BITSET, FLAG_HAS_ALL_ERASED_BEFORE_EPOCH,
    FLAG_HAS_UNLABELED_OR_CONTROL, FLAG_PLACE_LABELS, FLAG_SINGLE_UNIT_TAG,
};
pub use crate::zone_skip::ZoneMapDecision;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod compiled;
pub use compiled::{CompiledZoneMapQuery, IndexedPage, IndexedZoneMaps, PageDirectoryZoneMaps};
use compiled::{CompiledClearance, LabelClauseMask};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entry;
pub use entry::{PAGE_ZONE_MAP_LEN, PageZoneMap};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lattice;
pub(crate) use lattice::CompiledLabelLattice;
use lattice::{read_lattice, write_lattice};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod question;
pub use question::{LabelDomain, ValidTimeRange, ZoneMapQuery};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod summaries;
use summaries::read_summaries;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod summary;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_map_step;

const _: () = assert!(entry::EPOCH == FLAG_HAS_ALL_ERASED_BEFORE_EPOCH);
const _: () = assert!(entry::EMPTY == FLAG_EMPTY_PAGE);
const _: () = assert!(lattice::UNLABELED == FLAG_HAS_UNLABELED_OR_CONTROL);
const _: () = assert!(entry::TAG == FLAG_SINGLE_UNIT_TAG);
const _: () = assert!(
    entry::FREE == FLAG_HAS_UNLABELED_OR_CONTROL | FLAG_ALL_ROWS_UNIT_BOUND | FLAG_EXACT_UNIT_BITSET | FLAG_EMPTY_PAGE | FLAG_PLACE_LABELS
);

/// Derives a domain-separated 32-byte zone-map salt from an erasure-puncturable run salt.
pub fn derive_zone_map_salt(unit_salt: &[u8; 32]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(b"rtdb/zone-map-salt/v1\0");
    hash.update(unit_salt);
    hash.finalize().into()
}

/// Maps a label or place identifier to a single salted bit in a 64-bit bloom/bitset.
///
/// Uses a domain-separated SHA-256 keyed by the erasure-puncturable `zone_map_salt`,
/// so raw label plaintext is never exposed and cryptographic erasure destroys linkability.
pub fn label_bit(zone_map_salt: &[u8; 32], label: &[u8]) -> u64 {
    tag_mark(&label_stem(zone_map_salt, label))
}

fn label_stem(zone_map_salt: &[u8; 32], label: &[u8]) -> Stem {
    let mut hash = Sha256::new_with_prefix(b"rtdb/zone-map-label/v1\0");
    hash.update(zone_map_salt);
    hash.update((label.len() as u64).to_be_bytes());
    hash.update(label);
    hash.finalize().into()
}

/// Computes the 64-bit union mask for an iterator of labels or place bytes under `zone_map_salt`.
pub fn label_mask<I, B>(zone_map_salt: &[u8; 32], labels: I) -> u64
where
    I: IntoIterator<Item = B>,
    B: AsRef<[u8]>,
{
    labels
        .into_iter()
        .fold(0, |marks, label| joined(marks, label_bit(zone_map_salt, label.as_ref())))
}

/// Maps an exact interned label or unit slot (`0..64`) to its bit position in a 64-bit bitset.
#[cfg(test)]
pub const fn interned_bit(slot: u8) -> u64 {
    1u64 << (slot & 63)
}

/// Maps an erasure-unit 32-byte digest to a single salted bit in `erasure_unit_bloom`.
pub fn unit_bit(zone_map_salt: &[u8; 32], unit_digest: &[u8; 32]) -> u64 {
    let mut hash = Sha256::new_with_prefix(b"rtdb/zone-map-unit/v1\0");
    hash.update(zone_map_salt);
    hash.update(unit_digest);
    tag_mark(&hash.finalize().into())
}

/// Computes the 64-bit union mask for an iterator of erasure-unit 32-byte digests.
pub fn unit_mask<'a>(zone_map_salt: &[u8; 32], unit_digests: impl IntoIterator<Item = &'a [u8; 32]>) -> u64 {
    unit_digests
        .into_iter()
        .fold(0, |marks, unit| joined(marks, unit_bit(zone_map_salt, unit)))
}

/// Computes the salted 128-bit commitment tag for a single common erasure unit on a page.
pub fn salted_unit_tag(zone_map_salt: &[u8; 32], unit_digest: &[u8; 32]) -> [u8; 16] {
    let mut hash = Sha256::new_with_prefix(b"rtdb/zone-map-single-unit/v1\0");
    hash.update(zone_map_salt);
    hash.update(unit_digest);
    // The tag is the first half of the digest.
    let mut tag = [0; 16];
    for (to, from) in tag.iter_mut().zip(hash.finalize()) { *to = from; }
    tag
}

/// Closed erasure-unit criteria passed to [`PageZoneMap::evaluate`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClosedUnitsFilter<'a> {
    /// Current erasure epoch of the read; pages with `all_erased_before_epoch <= Some(epoch)` are skipped.
    pub erasure_epoch: Option<u64>,
    /// Exact interned 64-bit bitset of closed erasure units (applied only to pages carrying `FLAG_EXACT_UNIT_BITSET`).
    pub exact_closed_unit_bitset: Option<u64>,
    /// Exact 32-byte digests of closed erasure units (matched against `single_unit_salted_tag` under `zone_map_salt`).
    pub closed_unit_digests: &'a [[u8; 32]],
}

impl<'a> ClosedUnitsFilter<'a> {
    pub const fn empty() -> Self {
        Self {
            erasure_epoch: None,
            exact_closed_unit_bitset: None,
            closed_unit_digests: &[],
        }
    }

    #[cfg(test)]
    pub const fn with_epoch(mut self, epoch: u64) -> Self {
        self.erasure_epoch = Some(epoch);
        self
    }

    #[cfg(test)]
    pub const fn with_exact_bitset(mut self, closed_bits: u64) -> Self {
        self.exact_closed_unit_bitset = Some(closed_bits);
        self
    }

    pub const fn with_digests(mut self, digests: &'a [[u8; 32]]) -> Self {
        self.closed_unit_digests = digests;
        self
    }
}

/// Composite pruning filter evaluated in O(1) against a [`PageZoneMap`] before fetching or decoding a page.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ZoneMapFilter<'a> {
    /// Reader's 64-bit clearance bitset (`None` = unrestricted reader).
    pub clearance_mask: Option<u64>,
    /// Optional half-open valid-time query window `[from, to)`.
    pub valid_range: Option<ValidTimeRange>,
    /// Closed erasure-unit / epoch filter.
    pub closed_units: ClosedUnitsFilter<'a>,
}

impl<'a> ZoneMapFilter<'a> {
    pub const fn unrestricted() -> Self {
        Self {
            clearance_mask: None,
            valid_range: None,
            closed_units: ClosedUnitsFilter::empty(),
        }
    }

    pub const fn with_clearance(mut self, mask: u64) -> Self {
        self.clearance_mask = Some(mask);
        self
    }

    pub const fn with_valid_range(mut self, range: ValidTimeRange) -> Self {
        self.valid_range = Some(range);
        self
    }

    pub const fn with_closed_units(mut self, closed_units: ClosedUnitsFilter<'a>) -> Self {
        self.closed_units = closed_units;
        self
    }
}

impl ZoneMapQuery {
    pub fn unrestricted() -> Self {
        Self::default()
    }

    pub fn with_places(self, places: impl IntoIterator<Item = Vec<u8>>) -> Self {
        self.with_labels(LabelDomain::Place, places)
    }

    pub fn with_visibility_labels(self, labels: impl IntoIterator<Item = Vec<u8>>) -> Self {
        self.with_labels(LabelDomain::VisibilityLabel, labels)
    }

    /// The labels ascend, so that a [`ZoneMapQuery::union`] has each of them once.
    pub fn with_labels(mut self, domain: LabelDomain, labels: impl IntoIterator<Item = Vec<u8>>) -> Self {
        let labels: BTreeSet<Vec<u8>> = labels.into_iter().collect();
        self.labels = Some((domain, labels.into_iter().collect()));
        self
    }

    pub fn with_valid_range(mut self, range: ValidTimeRange) -> Self {
        self.valid_range = Some(range);
        self
    }

    #[cfg(test)]
    pub fn with_erasure_epoch(mut self, epoch: u64) -> Self {
        self.erasure_epoch = Some(epoch);
        self
    }

    pub fn with_closed_units(mut self, digests: Vec<[u8; 32]>) -> Self {
        self.prune_closed_units = zone_map_step::closed_units_enabled(digests.is_empty());
        self.closed_unit_digests = digests;
        self
    }

    pub fn with_closed_unit_pruning(mut self, enabled: bool) -> Self {
        self.prune_closed_units = enabled;
        self
    }

    /// Pre-hashes label and closed-unit masks once for a single directory's `zone_map_salt`.
    pub fn compile(&self, zone_map_salt: &[u8; 32]) -> CompiledZoneMapQuery {
        self.compile_with(zone_map_salt, None)
    }

    fn compile_with(&self, salt: &[u8; 32], lattice: Option<&CompiledLabelLattice>) -> CompiledZoneMapQuery {
        let mask = if self.prune_closed_units { unit_mask(salt, self.closed_unit_digests.iter()) } else { 0 };
        let closed_unit_bloom = zone_map_step::compile_closed_unit_bloom(self.prune_closed_units, mask);
        compiled::compiled(
            self, lattice, *salt, |label| label_stem(salt, label), |unit| salted_unit_tag(salt, unit), closed_unit_bloom,
        )
    }

    /// Evaluates this query against one [`PageZoneMap`] under `zone_map_salt`.
    pub fn evaluate_page(&self, zm: &PageZoneMap, zone_map_salt: &[u8; 32]) -> ZoneMapDecision {
        self.compile(zone_map_salt).evaluate(zm)
    }
}

impl CompiledZoneMapQuery {
    /// Whether the labels alone decide on this page. A read then leaves out its own test of the page's visibility, which can
    /// only make it open more pages.
    pub fn covers_labels(&self, zm: &PageZoneMap) -> bool {
        let (has_clause, domain_matches) = match self.clearance.as_ref() {
            Some(c) => (c.clause.is_some(), c.domain.matches_flags(zm.flags)),
            None => (false, false),
        };
        zone_map_step::covers_labels_valid(has_clause, domain_matches, zm.flags.into(), FLAG_HAS_UNLABELED_OR_CONTROL.into())
    }

    /// Evaluates a standalone page using the conservative salted Bloom summary.
    pub fn evaluate(&self, zm: &PageZoneMap) -> ZoneMapDecision {
        self.judge(zm, None, false)
    }

    /// The slots of this question are those of `lattice` only where both share the dictionary itself.
    fn shares_slots(&self, lattice: &CompiledLabelLattice) -> bool {
        let (both_compact, same_stems) = match (lattice, self.clearance.as_ref().and_then(|clearance| clearance.clause.as_ref())) {
            (CompiledLabelLattice::Compact { stems, .. }, Some(LabelClauseMask::Compact { stems: dictionary, .. })) =>
                (true, Arc::ptr_eq(stems, dictionary)),
            _ => (false, false),
        };
        zone_map_step::shares_compact_slots(both_compact, same_stems)
    }
}

impl ZoneMapDecision {
    #[inline]
    pub fn may_match(self) -> bool {
        zone_map_step::decision_may_match(matches!(self, Self::MayMatch))
    }
}

impl PageZoneMap {
    /// Constructs a zone map with exact interned label/unit bitsets and valid-time bounds.
    #[cfg(test)]
    pub const fn exact_bitset(
        label_bitset: u64,
        erasure_unit_bitset: u64,
        all_rows_unit_bound: bool,
        all_erased_before_epoch: Option<u64>,
        min_valid_from: i64,
        max_valid_to: i64,
    ) -> Self {
        let mut flags = FLAG_EXACT_UNIT_BITSET;
        if all_rows_unit_bound {
            flags |= FLAG_ALL_ROWS_UNIT_BOUND;
        }
        if all_erased_before_epoch.is_some() {
            flags |= FLAG_HAS_ALL_ERASED_BEFORE_EPOCH;
        }
        Self {
            label_bloom_or_bitset: label_bitset,
            erasure_unit_bloom: erasure_unit_bitset,
            all_erased_before_epoch,
            min_valid_from,
            max_valid_to,
            flags,
            single_unit_salted_tag: None,
        }
    }

    /// Marks this page as fully erased at or before `epoch`.
    #[cfg(test)]
    pub const fn with_all_erased_before_epoch(mut self, epoch: u64) -> Self {
        self.all_erased_before_epoch = Some(epoch);
        self.flags |= FLAG_HAS_ALL_ERASED_BEFORE_EPOCH;
        self
    }

    /// Builds a salted [`PageZoneMap`] directly from one decoded [`EventBatch`].
    ///
    /// When `label_column` is `Some(name)`, row labels are read from `Put` cell `name`;
    /// otherwise the row's `_place` (or the place prefix of `_id`) is used and `FLAG_PLACE_LABELS` is set.
    pub fn from_event_batch(
        events: &EventBatch,
        zone_map_salt: &[u8; 32],
        label_column: Option<&str>,
    ) -> Result<Self> {
        Ok(Self::indexed_batch(events, zone_map_salt, label_column)?.page)
    }

    pub(crate) fn indexed_batch(events: &EventBatch, zone_map_salt: &[u8; 32], label_column: Option<&str>) -> Result<IndexedPage> {
        let mut builder = PageZoneMapBuilder::new(zone_map_salt);
        for row in 0..events.len() {
            let event = events.borrow_event(row)?;
            builder.observe_event_ref(&event, label_column);
        }
        Ok(builder.finish_indexed())
    }

    /// Builds a salted [`PageZoneMap`] from a slice of [`StoredEvent`]s.
    pub fn from_stored_events(
        events: &[StoredEvent],
        zone_map_salt: &[u8; 32],
        label_column: Option<&str>,
    ) -> Self {
        if zone_map_step::stored_events_is_empty(events.len()) {
            return Self::empty();
        }
        let mut builder = PageZoneMapBuilder::new(zone_map_salt);
        for event in events {
            builder.observe_event(event, label_column);
        }
        builder.finish()
    }

    /// Returns true iff this page may contain at least one row attached to any erasure unit in `units`.
    ///
    /// Used by erasure-scanning paths (such as `held_versions_of`) to skip unrelated pages in O(1)
    /// with zero false negatives. A page that names no unit but states that its rows have one contradicts itself, so it
    /// is read.
    pub fn may_contain_any_erasure_unit(&self, zone_map_salt: &[u8; 32], units: &[[u8; 32]]) -> bool {
        zone_map_step::may_contain_units_check(
            units.is_empty(),
            summary::may_hold(self, unit_mask(zone_map_salt, units.iter())),
        )
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        zone_map_step::page_is_empty(self.flags.into(), FLAG_EMPTY_PAGE.into())
    }

    /// Refuses a stored summary that no writer makes: with an unknown flag, with a flag that says other than its field, or
    /// with bounds out of order. A read passes over pages by a summary, so a wrong one hides rows.
    pub fn validate(&self) -> std::result::Result<(), &'static str> {
        entry::check(self).map_err(|why| why.reason())
    }

    /// Evaluates whether this page may contain rows matching `filter` in O(1) time.
    ///
    /// Guarantees zero false negatives.
    pub fn evaluate(&self, zone_map_salt: Option<&[u8; 32]>, filter: &ZoneMapFilter<'_>) -> ZoneMapDecision {
        let closed = &filter.closed_units;
        let closed_unit_tags = zone_map_salt.map_or_else(Vec::new, |salt| {
            closed.closed_unit_digests.iter().map(|digest| salted_unit_tag(salt, digest)).collect()
        });
        CompiledZoneMapQuery {
            salt: zone_map_salt.copied().unwrap_or_default(),
            clearance: filter.clearance_mask.map(|bloom| CompiledClearance { domain: LabelDomain::Any, bloom, clause: None }),
            valid_range: filter.valid_range,
            erasure_epoch: closed.erasure_epoch,
            closed_slots: closed.exact_closed_unit_bitset,
            closed_unit_bloom: u64::MAX,
            closed_unit_tags,
        }.evaluate(self)
    }

    /// Returns `true` iff this page may contain rows matching `filter`.
    #[inline]
    pub fn may_match(&self, zone_map_salt: Option<&[u8; 32]>, filter: &ZoneMapFilter<'_>) -> bool {
        self.evaluate(zone_map_salt, filter).may_match()
    }

    /// Encodes this zone map into `bytes` using the fixed [`PAGE_ZONE_MAP_LEN`]-byte layout.
    pub fn encode_into(&self, bytes: &mut Vec<u8>) { entry::write_entry(bytes, self) }

    /// The zone maps of `count` pages, one entry behind the other.
    pub(crate) fn decode_all(entries: &mut &[u8], count: usize) -> Result<Vec<Self>> {
        read_summaries(entries, count).map_err(|why| damaged(why.reason()))
    }
}

/// Evaluates whether a page with optional [`PageZoneMap`] may match the given pruning predicates.
///
/// Legacy pages (`zone_map == None`, e.g. from `RTDBDIR1` or `RTDBDIR2`) always return `true`
/// so reads conservatively scan the page with zero false negatives.
#[cfg(test)]
pub fn may_match_zone_map(
    zone_map: Option<&PageZoneMap>,
    zone_map_salt: Option<&[u8; 32]>,
    clearance_mask: Option<u64>,
    valid_range: Option<ValidTimeRange>,
    closed_units: &ClosedUnitsFilter<'_>,
) -> bool {
    let Some(zm) = zone_map else {
        return true;
    };
    let filter = ZoneMapFilter {
        clearance_mask,
        valid_range,
        closed_units: *closed_units,
    };
    zm.may_match(zone_map_salt, &filter)
}

impl CompiledLabelLattice {
    pub(crate) fn encode(&self, bytes: &mut Vec<u8>) -> Result<()> {
        write_lattice(self, bytes).map_err(|why| invalid(why.write_reason()))
    }

    pub(crate) fn decode(rest: &mut &[u8], summaries: &[PageZoneMap]) -> Result<Self> {
        read_lattice(rest, summaries).map_err(|why| damaged(why.read_reason()))
    }
}

impl IndexedPage {
    pub(crate) fn conservative(salt: [u8; 32]) -> Self {
        Self { page: PageZoneMap::conservative_all(), salt, tags: Stems::new() }
    }
}

impl IndexedZoneMaps {
    pub fn maps(&self) -> &PageDirectoryZoneMaps { &self.maps }

    pub fn from_indexed(zone_map_salt: [u8; 32], indexed: Vec<IndexedPage>) -> Result<Self> {
        if !compiled::of_one_salt(&indexed, &zone_map_salt) {
            return Err(invalid("Page labels use a different directory salt"));
        }
        let (pages, tags) = indexed.into_iter().map(|entry| (entry.page, entry.tags)).unzip();
        Ok(Self { maps: PageDirectoryZoneMaps { zone_map_salt, pages }, lattice: CompiledLabelLattice::new(tags) })
    }

    pub fn compile(&self, query: &ZoneMapQuery) -> CompiledZoneMapQuery {
        query.compile_with(&self.maps.zone_map_salt, Some(&self.lattice))
    }

    pub fn evaluate(&self, page: usize, query: &CompiledZoneMapQuery) -> ZoneMapDecision {
        self.judge(page, query, query.shares_slots(&self.lattice))
    }
}

/// Incremental builder that folds events from one page into a [`PageZoneMap`].
pub struct PageZoneMapBuilder {
    zone_map_salt: [u8; 32],
    fold: PageFold,
    erasure_unit_bloom: u64,
    /// The column that the first row's label was read from.
    label_column: Option<String>,
}

impl PageZoneMapBuilder {
    pub fn new(zone_map_salt: &[u8; 32]) -> Self {
        Self {
            zone_map_salt: *zone_map_salt, fold: PageFold::new(), erasure_unit_bloom: 0, label_column: None,
        }
    }

    pub fn observe_event(&mut self, event: &StoredEvent, label_column: Option<&str>) {
        let label = event.operation.document().and_then(|cells| match label_column {
            Some(column) => cells.get(column).and_then(value_as_label_bytes),
            None => cells.get("_place").and_then(value_as_label_bytes).or_else(|| {
                let raw_key = match cells.get("_id") {
                    Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => bytes.as_slice(),
                    _ => event.entity_key.as_deref()?,
                };
                place_of(raw_key)
            }),
        });
        let units = match &event.operation {
            StoredOperation::Put(cells) => attached(cells.get(UNITS), |unit| UnitDigest::of(unit).0),
            StoredOperation::Delete(held) => Some(held.iter().map(|unit| UnitDigest::of(unit).0).collect()),
            StoredOperation::Erase | StoredOperation::Redacted => Some(Vec::new()),
        };
        self.observe(event.header(), label_column, label, units.as_deref());
    }

    /// Zero-copy observation of one borrowed [`EventRef`] directly from an [`EventBatch`].
    pub fn observe_event_ref(&mut self, event: &EventRef<'_>, label_column: Option<&str>) {
        let units = match event.put_column(UNITS) {
            Some((field, array, row)) => rtdb_columnar::ColumnReader::new(field)
                .and_then(|reader| reader.read(array, row)).ok()
                .and_then(|cell| attached(Some(&cell), UnitDigest::of)),
            None => Some(Vec::new()),
        };
        self.observe_borrowed(event, label_column, units.as_deref());
    }

    /// Zero-copy observation of one borrowed [`EventRef`] with caller-resolved erasure unit digests
    /// (allowing compaction to include table-specific unit columns such as `sys.held`).
    pub fn observe_event_ref_with_units(
        &mut self,
        event: &EventRef<'_>,
        label_column: Option<&str>,
        units: &[UnitDigest],
    ) {
        self.observe_borrowed(event, label_column, Some(units));
    }

    fn observe_borrowed(&mut self, event: &EventRef<'_>, label_column: Option<&str>, units: Option<&[UnitDigest]>) {
        let header = event.header();
        if header.op != EventOp::Put {
            let units: Vec<Stem> = event.delete_units().into_iter().flat_map(encoded_units)
                .map(|unit| UnitDigest::of(unit).0).collect();
            return self.observe(header, label_column, None, Some(&units));
        }
        let label = match label_column {
            Some(column) => event
                .put_column(column)
                .and_then(|(field, array, row)| arrow_cell_as_label_bytes(rtdb_columnar::ArrowCell { field, array, row })),
            None => event
                .put_column("_place")
                .and_then(|(field, array, row)| arrow_cell_as_label_bytes(rtdb_columnar::ArrowCell { field, array, row }))
                .or_else(|| {
                    let raw_key = event
                        .put_column("_id")
                        .and_then(|(field, array, row)| (rtdb_columnar::ArrowCell { field, array, row }).binary())
                        .or_else(|| event.physical_entity_key())?;
                    place_of(raw_key)
                }),
        };
        let units: Option<Vec<Stem>> = units.map(|units| units.iter().map(|unit| unit.0).collect());
        self.observe(header, label_column, label, units.as_deref());
    }

    /// One row, whatever it was read from. A delete names its units for an erasure scan only. A label from another column
    /// than the first row's counts as none. `units` are `None` where the row has units that nobody can read: it may have
    /// any, so every erasure scan opens the page, and no closed unit hides it.
    fn observe(&mut self, header: EventHeader, label_column: Option<&str>, label: Option<&[u8]>, units: Option<&[Stem]>) {
        if self.fold.is_empty() { self.label_column = label_column.map(str::to_owned); }
        self.erasure_unit_bloom = summary::with_units(
            self.erasure_unit_bloom, units, |unit| unit_bit(&self.zone_map_salt, unit),
        );
        let units = units.unwrap_or_default();
        let same_col = self.label_column.as_deref() == label_column;
        let label = label.filter(|label| zone_map_step::observe_label_valid(label.is_empty(), same_col))
            .map(|label| label_stem(&self.zone_map_salt, label));
        let seen = match zone_map_step::observe_op_kind(header.op == EventOp::Put, header.op == EventOp::Erase) {
            zone_map_step::ObserveOpKind::Put => Seen::Put { label: label.as_ref(), units },
            zone_map_step::ObserveOpKind::Control => Seen::Control,
            zone_map_step::ObserveOpKind::Erase => Seen::Erase,
        };
        self.fold.observe(header.valid_time.lower().0, header.valid_time.upper().0, seen);
    }

    pub fn finish_indexed(self) -> IndexedPage {
        let tags = self.fold.labels();
        IndexedPage { salt: self.zone_map_salt, page: self.finish(), tags }
    }

    pub fn finish(self) -> PageZoneMap {
        summary::summary_of(
            &self.fold, self.erasure_unit_bloom, self.label_column.is_none(), |unit| salted_unit_tag(&self.zone_map_salt, unit),
        )
    }
}

fn place_of(raw_key: &[u8]) -> Option<&[u8]> {
    let (place, _) = rtdb_value::place::split_key(raw_key)?;
    zone_map_step::place_bytes_valid(place.is_empty()).then_some(place)
}

fn read_cell_label_bytes<'a>(cell: rtdb_columnar::ArrowCell<'a>) -> Option<&'a [u8]> {
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType;

    match cell.field.data_type() {
        DataType::Binary => Some(cell.array.as_binary::<i32>().value(cell.row)),
        DataType::LargeBinary => Some(cell.array.as_binary::<i64>().value(cell.row)),
        DataType::FixedSizeBinary(_) => Some(cell.array.as_fixed_size_binary().value(cell.row)),
        DataType::Utf8 => Some(cell.array.as_string::<i32>().value(cell.row).as_bytes()),
        DataType::LargeUtf8 => Some(cell.array.as_string::<i64>().value(cell.row).as_bytes()),
        _ => None,
    }
}

fn arrow_cell_as_label_bytes<'a>(cell: rtdb_columnar::ArrowCell<'a>) -> Option<&'a [u8]> {
    let Ok(cell) = cell.physical() else { return None };
    let Ok(is_null) = cell.is_null() else { return None };
    let Ok(is_undef) = cell.is_undefined() else { return None };
    if !zone_map_step::cell_label_present(is_null, is_undef) {
        return None;
    }
    read_cell_label_bytes(cell)
}

fn value_as_label_bytes(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => Some(bytes.as_slice()),
        Value::Utf8(s) | Value::Uri(s) => Some(s.as_bytes()),
        _ => None,
    }
}

fn damaged(message: impl rtdb_value::error::Wording) -> Anomaly { crate::errors::CORRUPT_PAGE_DIRECTORY.says(message) }

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::PAGE_DIRECTORY, message.to_string())
}

#[cfg(test)]
mod tests {
    use rtdb_value::{
        id::Iid,
        ordered::StructFields,
        time::Interval,
        timestamp::Timestamp,
        unit_digest::UnitDigest,
        value::Value,
    };

    use super::*;

    fn put_event(
        id: u8,
        valid: (i64, i64),
        label: Option<&[u8]>,
        units: &[&[u8]],
    ) -> StoredEvent {
        let mut cells = StructFields::new();
        cells.insert("_id".into(), Value::Binary(vec![id]));
        if let Some(label) = label {
            cells.insert("label".into(), Value::Binary(label.to_vec()));
        }
        if !units.is_empty() {
            cells.insert(
                "_units".into(),
                Value::List(units.iter().map(|u| Value::Binary(u.to_vec())).collect::<Vec<_>>().into()),
            );
        }
        StoredEvent {
            admission: None,
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([id; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
            operation: StoredOperation::Put(cells),
            recency: None,
        }
    }

    #[test]
    fn label_lattice_round_trips_and_matches_byte_clauses() {
        let salt = [42; 32];
        let mut state = 17u64;
        let mut next = || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            state
        };
        for width in [1usize, 7, 64, 127, 128, 129, 193] {
            let labels: Vec<_> = (0..width).map(|i| (i as u64).to_le_bytes().to_vec()).collect();
            let pages: Vec<_> = labels.chunks(5).collect();
            let indexed = IndexedZoneMaps::from_indexed(salt, pages.iter().map(|page| {
                let mut builder = PageZoneMapBuilder::new(&salt);
                for tag in page.iter().rev().chain(page.iter()) {
                    builder.observe_event(&put_event(1, (0, 10), Some(tag), &[]), Some("label"));
                }
                builder.finish_indexed()
            }).collect()).unwrap();
            assert_eq!(matches!(indexed.lattice, CompiledLabelLattice::Compact { .. }), width <= 128);
            let mut bytes = vec![];
            indexed.lattice.encode(&mut bytes).unwrap();
            assert_eq!(indexed.lattice.encoded_len(), Some(bytes.len()));
            let mut input = bytes.as_slice();
            assert_eq!(CompiledLabelLattice::decode(&mut input, &indexed.maps.pages).unwrap(), indexed.lattice);
            assert!(input.is_empty());
            assert!(CompiledLabelLattice::decode(&mut &bytes[..bytes.len()-1], &indexed.maps.pages).is_err());
            for _ in 0..24 {
                let clauses: Vec<Vec<_>> = (0..3).map(|_| labels.iter().filter(|_| next() >> 61 == 0).cloned().collect()).collect();
                let queries: Vec<_> = clauses.iter().map(|clause| {
                    indexed.compile(&ZoneMapQuery::unrestricted().with_visibility_labels(clause.clone()))
                }).collect();
                for (i, page) in pages.iter().enumerate() {
                    let actual: Vec<_> = queries.iter().map(|q| indexed.evaluate(i, q).may_match()).collect();
                    let expected: Vec<_> = clauses.iter().map(|c| page.iter().any(|tag| c.contains(tag))).collect();
                    assert_eq!(actual, expected);
                }
            }
        }
    }

    #[test]
    fn incomplete_dictionary_masks_and_overflow_lists_cannot_exclude_a_page() {
        let salt = [7; 32];
        let mut builder = PageZoneMapBuilder::new(&salt);
        builder.observe_event(&put_event(1, (0, 10), Some(b"a"), &[]), Some("label"));
        let summary = builder.finish();
        for incomplete in [CompiledLabelLattice::new(vec![Stems::new()]), CompiledLabelLattice::Overflow(vec![Stems::new()])] {
            let mut bytes = Vec::new();
            incomplete.encode(&mut bytes).unwrap();
            assert!(CompiledLabelLattice::decode(&mut bytes.as_slice(), &[summary.clone()]).is_err());
        }
    }

    #[test]
    fn mixed_label_columns_never_supply_negative_evidence() {
        let salt = [7; 32];
        let event = put_event(1, (0, 10), Some(b"a"), &[]);
        let mut builder = PageZoneMapBuilder::new(&salt);
        builder.observe_event(&event, Some("label"));
        builder.observe_event(&event, Some("_id"));
        let index = IndexedZoneMaps::from_indexed(salt, vec![builder.finish_indexed()]).unwrap();
        let query = index.compile(&ZoneMapQuery::unrestricted().with_visibility_labels([]));
        assert!(!query.covers_labels(&index.maps.pages[0]));
        assert!(index.evaluate(0, &query).may_match());
    }

    #[test]
    fn label_lattice_never_reinterprets_other_directory_slots() {
        let salt = [7; 32];
        let page = |tag: &[u8]| {
            let mut builder = PageZoneMapBuilder::new(&salt);
            builder.observe_event(&put_event(1, (0, 10), Some(tag), &[]), Some("label"));
            builder.finish_indexed()
        };
        assert!(IndexedZoneMaps::from_indexed([8; 32], vec![page(b"a")]).is_err());
        let first = IndexedZoneMaps::from_indexed(salt, vec![page(b"a")]).unwrap();
        let other = IndexedZoneMaps::from_indexed(salt, vec![page(b"b")]).unwrap();
        let query = first.compile(&ZoneMapQuery::unrestricted().with_visibility_labels([b"b".to_vec()]));
        assert!(!first.evaluate(0, &query).may_match());
        assert!(other.evaluate(0, &query).may_match());
    }

    #[test]
    fn label_lattice_retains_control_and_mismatched_domains() {
        let salt = [9; 32];
        let mut builder = PageZoneMapBuilder::new(&salt);
        builder.observe_event(&put_event(1, (0, 10), Some(b"a"), &[]), Some("label"));
        let labeled = builder.finish_indexed();
        let mut builder = PageZoneMapBuilder::new(&salt);
        builder.observe_event(&put_event(2, (0, 10), None, &[]), Some("label"));
        let maps = IndexedZoneMaps::from_indexed(salt, vec![labeled, builder.finish_indexed()]).unwrap();
        let places = maps.compile(&ZoneMapQuery::unrestricted().with_places([]));
        let labels = maps.compile(&ZoneMapQuery::unrestricted().with_visibility_labels([]));
        assert!(maps.evaluate(0, &places).may_match());
        assert!(!maps.evaluate(0, &labels).may_match());
        assert!(maps.evaluate(1, &labels).may_match());
        assert!(!labels.covers_labels(&maps.maps.pages[1]));
    }

    #[test]
    fn a_page_with_a_unit_that_nobody_can_read_is_searched_for_every_unit() {
        let salt = derive_zone_map_salt(&[0x42; 32]);
        let closed = UnitDigest::of(b"closed").0;
        let query = ZoneMapQuery::unrestricted().with_closed_units(vec![closed]);
        let cells = [
            Value::Binary(b"closed".to_vec()), Value::list(vec![Value::I64(1)]),
            Value::list(vec![Value::Binary(b"other".to_vec()), Value::Null]),
        ];
        for cell in cells {
            let fields = StructFields::from([
                ("_id".into(), Value::Binary(vec![1]).logical_type()), ("_units".into(), cell.logical_type()),
            ]);
            let mut damaged = put_event(1, (100, 200), None, &[]);
            if let StoredOperation::Put(cells) = &mut damaged.operation { cells.insert("_units".into(), cell); }
            let events = [damaged];
            let batch = EventBatch::new(crate::batch::build_event_batch(&events, Some(fields), None).unwrap()).unwrap();
            for zone in [
                PageZoneMap::from_stored_events(&events, &salt, Some("label")),
                PageZoneMap::from_event_batch(&batch, &salt, Some("label")).unwrap(),
            ] {
                assert!(zone.may_contain_any_erasure_unit(&salt, &[closed]));
                assert_eq!(query.compile(&salt).evaluate(&zone), ZoneMapDecision::MayMatch);
            }
        }
    }

    #[test]
    fn a_page_holding_a_delete_is_never_skipped_for_the_closed_unit_it_carries() {
        let salt = derive_zone_map_salt(&[0x42; 32]);
        let closed = UnitDigest::of(b"closed").0;
        let put = put_event(1, (100, 200), Some(b"tenant"), &[b"closed"]);
        let delete = StoredEvent {
            iid: Iid([2; 16]), operation: StoredOperation::Delete(crate::event::DeleteUnits::of([b"closed".as_slice()]).unwrap()), ..put.clone()
        };
        let query = ZoneMapQuery::unrestricted().with_closed_units(vec![closed]);
        for (events, skipped) in [(vec![put.clone()], true), (vec![delete.clone()], false), (vec![delete, put.clone()], false)] {
            let fields = StructFields::from([
                ("_id".into(), Value::Binary(vec![1]).logical_type()), ("label".into(), Value::Binary(vec![1]).logical_type()),
                ("_units".into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
            ]);
            let batch = EventBatch::new(crate::batch::build_event_batch(&events, Some(fields), None).unwrap()).unwrap();
            for zone in [
                PageZoneMap::from_stored_events(&events, &salt, Some("label")),
                PageZoneMap::from_event_batch(&batch, &salt, Some("label")).unwrap(),
            ] {
                assert!(zone.may_contain_any_erasure_unit(&salt, &[closed]));
                assert_eq!(query.compile(&salt).evaluate(&zone) == ZoneMapDecision::SkipAllErased, skipped);
            }
        }
    }

    #[test]
    fn zone_map_round_trip_preserves_all_fields() {
        let salt = derive_zone_map_salt(&[0x42; 32]);
        let events = [
            put_event(1, (100, 200), Some(b"tenant-a"), &[b"unit-1"]),
            put_event(2, (150, 350), Some(b"tenant-b"), &[b"unit-1", b"unit-2"]),
        ];
        let zm = PageZoneMap::from_stored_events(&events, &salt, Some("label"))
            .with_all_erased_before_epoch(99);
        assert_eq!(zm.min_valid_from, 100);
        assert_eq!(zm.max_valid_to, 350);
        assert_eq!(zm.all_erased_before_epoch, Some(99));
        assert!(zm.single_unit_salted_tag.is_some());

        let mut encoded = Vec::new();
        zm.encode_into(&mut encoded);
        assert_eq!(encoded.len(), PAGE_ZONE_MAP_LEN);
        let decoded = PageZoneMap::decode_all(&mut encoded.as_slice(), 1).unwrap();
        assert_eq!(decoded, zm);
    }

    #[test]
    fn zone_map_salts_prevent_cross_run_plaintext_linkability() {
        let salt_a = derive_zone_map_salt(&[0x11; 32]);
        let salt_b = derive_zone_map_salt(&[0x22; 32]);
        let events = [put_event(1, (10, 20), Some(b"secret-pii-label"), &[b"secret-unit"])];
        let zm_a = PageZoneMap::from_stored_events(&events, &salt_a, Some("label"));
        let zm_b = PageZoneMap::from_stored_events(&events, &salt_b, Some("label"));

        let mut enc_a = Vec::new();
        zm_a.encode_into(&mut enc_a);
        assert!(!enc_a.windows(b"secret".len()).any(|w| w == b"secret"));
        assert_ne!(zm_a.single_unit_salted_tag, zm_b.single_unit_salted_tag);
    }

    #[test]
    fn zone_map_prunes_labels_valid_time_and_closed_units_with_zero_false_negatives() {
        let salt = derive_zone_map_salt(&[0x77; 32]);
        let unit_closed = UnitDigest::of(b"unit-closed").0;
        let unit_open = UnitDigest::of(b"unit-open").0;
        let events = [
            put_event(1, (1000, 2000), Some(b"secret"), &[b"unit-closed"]),
            put_event(2, (1500, 2500), Some(b"secret"), &[b"unit-closed", b"unit-open"]),
        ];
        let zm = PageZoneMap::from_stored_events(&events, &salt, Some("label"));

        // Matching clearance + overlapping valid range -> MayMatch
        let secret_mask = label_bit(&salt, b"secret");
        let matching_filter = ZoneMapFilter::unrestricted()
            .with_clearance(secret_mask)
            .with_valid_range(ValidTimeRange::half_open(1999, 2001).unwrap());
        assert_eq!(zm.evaluate(Some(&salt), &matching_filter), ZoneMapDecision::MayMatch);

        // Disjoint valid range -> SkipValidTime
        let before = ZoneMapFilter::unrestricted()
            .with_valid_range(ValidTimeRange::half_open(0, 1000).unwrap());
        assert_eq!(zm.evaluate(Some(&salt), &before), ZoneMapDecision::SkipValidTime);
        let after = ZoneMapFilter::unrestricted()
            .with_valid_range(ValidTimeRange::half_open(2500, 3000).unwrap());
        assert_eq!(zm.evaluate(Some(&salt), &after), ZoneMapDecision::SkipValidTime);

        // Zero clearance -> SkipLabelClearance
        let empty_clearance = ZoneMapFilter::unrestricted().with_clearance(0);
        assert_eq!(zm.evaluate(Some(&salt), &empty_clearance), ZoneMapDecision::SkipLabelClearance);

        // Closed common unit -> SkipAllErased
        let closed_slice = [unit_closed];
        let closed_filter = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed_slice));
        assert_eq!(zm.evaluate(Some(&salt), &closed_filter), ZoneMapDecision::SkipAllErased);

        // Non-common unit closed does NOT skip because row 1 does not carry `unit-open`
        let open_slice = [unit_open];
        let open_filter = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_digests(&open_slice));
        assert_eq!(zm.evaluate(Some(&salt), &open_filter), ZoneMapDecision::MayMatch);

        // Erasure-unit bloom check for held_versions_of
        assert!(zm.may_contain_any_erasure_unit(&salt, &[unit_closed]));
        assert!(zm.may_contain_any_erasure_unit(&salt, &[unit_open]));

        // Legacy None zone map conservatively scans
        assert!(may_match_zone_map(
            None,
            None,
            Some(0),
            ValidTimeRange::half_open(0, 1),
            &ClosedUnitsFilter::empty().with_epoch(u64::MAX),
        ));
    }

    #[test]
    fn exact_interned_unit_bitset_skips_only_when_every_unit_is_closed() {
        let u0 = interned_bit(0);
        let u1 = interned_bit(1);
        let u2 = interned_bit(2);
        let zm = PageZoneMap::exact_bitset(interned_bit(5), u0 | u1, true, None, 10, 50);

        let partial = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_exact_bitset(u0));
        assert_eq!(zm.evaluate(None, &partial), ZoneMapDecision::MayMatch);

        let complete = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_exact_bitset(u0 | u1 | u2));
        assert_eq!(zm.evaluate(None, &complete), ZoneMapDecision::SkipAllErased);

        // Epoch skip
        let zm_epoch = zm.with_all_erased_before_epoch(42);
        let before_epoch = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_epoch(41));
        assert_eq!(zm_epoch.evaluate(None, &before_epoch), ZoneMapDecision::MayMatch);
        let at_epoch = ZoneMapFilter::unrestricted()
            .with_closed_units(ClosedUnitsFilter::empty().with_epoch(42));
        assert_eq!(zm_epoch.evaluate(None, &at_epoch), ZoneMapDecision::SkipAllErased);

        // Salted-digest unit membership conservatively returns true on exact interned bitsets.
        let salt = derive_zone_map_salt(&[0x99; 32]);
        assert!(zm.may_contain_any_erasure_unit(&salt, &[UnitDigest::of(b"any-unit").0]));
    }

    #[test]
    fn a_page_that_contradicts_itself_about_units_is_read() {
        let salt = derive_zone_map_salt(&[0x99; 32]);
        let unit = UnitDigest::of(b"unit").0;
        let none = PageZoneMap::exact_bitset(interned_bit(5), 0, false, None, 10, 50);
        assert!(!none.may_contain_any_erasure_unit(&salt, &[unit]));
        let bound = PageZoneMap::exact_bitset(interned_bit(5), 0, true, None, 10, 50);
        assert!(bound.may_contain_any_erasure_unit(&salt, &[unit]));
        let tagged = PageZoneMap { single_unit_salted_tag: Some([7; 16]), ..none };
        assert!(tagged.may_contain_any_erasure_unit(&salt, &[unit]));
    }

    #[test]
    fn a_union_keeps_what_either_question_keeps() {
        let range = |from, to| ValidTimeRange::half_open(from, to).unwrap();
        let question = |labels: &[&[u8]], range, epoch, closed: &[u8]| ZoneMapQuery::unrestricted()
            .with_visibility_labels(labels.iter().map(|label| label.to_vec())).with_valid_range(range)
            .with_erasure_epoch(epoch).with_closed_units(closed.iter().map(|unit| [*unit; 32]).collect());
        let mine = question(&[b"c", b"a"], range(10, 20), 7, &[3, 1, 2]);
        let theirs = question(&[b"b", b"c"], range(30, 40), 5, &[2, 3, 9]);
        assert_eq!(mine.union(&theirs), question(&[b"a", b"b", b"c"], range(10, 40), 5, &[3, 2]));
        assert_eq!(mine.union(&question(&[], range(0, 1), 9, &[4])), question(&[b"a", b"c"], range(0, 20), 7, &[]));
        let places = ZoneMapQuery::unrestricted().with_places([b"a".to_vec()]);
        assert!(mine.union(&places).is_unrestricted());
        assert!(!mine.is_unrestricted());
    }

    #[test]
    fn randomized_trials_have_zero_false_negatives() {
        // Deterministic LCG for reproducible randomized verification.
        let mut seed: u64 = 0x5EED_CAFE_1234_ABCD;
        let mut next = || -> u64 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            seed
        };

        let salt = derive_zone_map_salt(&[0xAB; 32]);
        let label_pool: Vec<Vec<u8>> = (0..32).map(|i| format!("label-{i:02}").into_bytes()).collect();
        let unit_pool: Vec<Vec<u8>> = (0..16).map(|i| format!("unit-{i:02}").into_bytes()).collect();

        let mut total_pages = 0usize;
        let mut skipped_pages = 0usize;

        for _trial in 0..250 {
            let n_rows = (next() % 12) as usize + 1;
            let mut events = Vec::with_capacity(n_rows);
            for r in 0..n_rows {
                let start = (next() % 10_000) as i64;
                let end = start + (next() % 1_000) as i64 + 1;
                let lbl = &label_pool[(next() % label_pool.len() as u64) as usize];
                let u_idx = (next() % unit_pool.len() as u64) as usize;
                events.push(put_event(r as u8, (start, end), Some(lbl), &[&unit_pool[u_idx]]));
            }
            let zm = PageZoneMap::from_stored_events(&events, &salt, Some("label"));

            // Generate random query filter.
            let q_start = (next() % 12_000) as i64;
            let q_end = q_start + (next() % 1_500) as i64 + 1;
            let q_range = ValidTimeRange::half_open(q_start, q_end).unwrap();

            let clearance_count = (next() % 4) as usize;
            let mut clearance_labels = BTreeSet::new();
            for _ in 0..clearance_count {
                clearance_labels.insert(label_pool[(next() % label_pool.len() as u64) as usize].clone());
            }
            let c_mask = label_mask(&salt, &clearance_labels);

            let closed_count = (next() % 3) as usize;
            let mut closed_digests = Vec::new();
            for _ in 0..closed_count {
                let u = &unit_pool[(next() % unit_pool.len() as u64) as usize];
                closed_digests.push(UnitDigest::of(u).0);
            }

            let filter = ZoneMapFilter::unrestricted()
                .with_clearance(c_mask)
                .with_valid_range(q_range)
                .with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed_digests));

            // Ground truth: does ANY event in `events` satisfy valid range, clearance, AND not closed?
            let ground_truth_matches = events.iter().any(|ev| {
                let valid_ok = ev.valid_time.lower().0 < q_range.to && q_range.from < ev.valid_time.upper().0;
                let StoredOperation::Put(cells) = &ev.operation else {
                    return valid_ok;
                };
                let label_ok = match cells.get("label") {
                    Some(Value::Binary(b)) => clearance_labels.contains(b),
                    _ => true,
                };
                let closed = match cells.get("_units") {
                    Some(Value::List(list)) => list.iter().any(|item| match item.as_ref() {
                        Value::Binary(b) => closed_digests.contains(&UnitDigest::of(b).0),
                        _ => false,
                    }),
                    _ => false,
                };
                valid_ok && label_ok && !closed
            });

            total_pages += 1;
            let admitted = zm.may_match(Some(&salt), &filter);
            if !admitted {
                skipped_pages += 1;
            }
            if ground_truth_matches {
                assert!(
                    admitted,
                    "FALSE NEGATIVE detected in randomized trial! zm={zm:?}, filter={filter:?}"
                );
            }
        }
        assert!(skipped_pages > 0 && skipped_pages < total_pages);
    }

    #[test]
    fn zone_map_query_respects_label_domains_and_never_skips_erase_pages() {
        let salt = derive_zone_map_salt(&[0x55; 32]);
        let mut place_cells = StructFields::new();
        place_cells.insert("_id".into(), Value::Binary(rtdb_value::place::row_key(b"place-a", b"k1")));
        place_cells.insert("_place".into(), Value::Binary(b"place-a".to_vec()));
        let place_event = StoredEvent {
            admission: None,
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([1; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::new(Timestamp(100), Timestamp(200)).unwrap(),
            operation: StoredOperation::Put(place_cells),
            recency: None,
        };
        let zm_place = PageZoneMap::from_stored_events(&[place_event], &salt, None);
        assert_ne!(zm_place.flags & FLAG_PLACE_LABELS, 0);

        // Place query skips non-matching place on a place-indexed page.
        let other_place = ZoneMapQuery::unrestricted().with_places([b"place-b".to_vec()]);
        assert_eq!(other_place.evaluate_page(&zm_place, &salt), ZoneMapDecision::SkipLabelClearance);
        let same_place = ZoneMapQuery::unrestricted().with_places([b"place-a".to_vec()]);
        assert_eq!(same_place.evaluate_page(&zm_place, &salt), ZoneMapDecision::MayMatch);

        // Visibility-label query conservatively admits a place-indexed page (zero false negatives).
        let vis_query = ZoneMapQuery::unrestricted().with_visibility_labels([b"secret".to_vec()]);
        assert_eq!(vis_query.evaluate_page(&zm_place, &salt), ZoneMapDecision::MayMatch);

        // Conversely, a place query conservatively admits a visibility-label-indexed page.
        let zm_vis = PageZoneMap::from_stored_events(&[put_event(1, (100, 200), Some(b"secret"), &[])], &salt, Some("label"));
        assert_eq!(zm_vis.flags & FLAG_PLACE_LABELS, 0);
        assert_eq!(other_place.evaluate_page(&zm_vis, &salt), ZoneMapDecision::MayMatch);
        let other_vis = ZoneMapQuery::unrestricted().with_visibility_labels([b"public".to_vec()]);
        assert_eq!(other_vis.evaluate_page(&zm_vis, &salt), ZoneMapDecision::SkipLabelClearance);

        // History resolution keeps the place, and drops the valid range, visibility labels and closed units.
        let hist_vis = other_vis
            .clone()
            .with_erasure_epoch(7)
            .with_valid_range(ValidTimeRange::half_open(150, 160).unwrap())
            .with_closed_units(vec![UnitDigest::of(b"u1").0])
            .for_history_resolution();
        assert!(hist_vis.labels.is_none());
        assert!(!hist_vis.prune_closed_units);
        assert!(hist_vis.is_unrestricted());

        let hist_place = other_place
            .clone()
            .with_valid_range(ValidTimeRange::half_open(150, 160).unwrap())
            .for_history_resolution();
        assert!(hist_place.valid_range.is_none());
        // One reader of a table that names no bound leaves nothing to prune by.
        assert!(other_place.union(&ZoneMapQuery::unrestricted()).is_unrestricted());
        assert!(ZoneMapQuery::unrestricted().union(&other_place).is_unrestricted());
        assert_eq!(hist_place.evaluate_page(&zm_place, &salt), ZoneMapDecision::SkipLabelClearance);

        // Erase event widens valid-time bounds to all valid time so narrow windows never skip it.
        let erase_event = StoredEvent {
            admission: None,
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([2; 16]),
            system_from: Timestamp(20),
            valid_time: Interval::new(Timestamp(10), Timestamp(20)).unwrap(),
            operation: StoredOperation::Erase,
            recency: None,
        };
        let zm_erase = PageZoneMap::from_stored_events(&[erase_event], &salt, None);
        let narrow = ZoneMapQuery::unrestricted().with_valid_range(ValidTimeRange::half_open(5000, 5001).unwrap());
        assert_eq!(narrow.evaluate_page(&zm_erase, &salt), ZoneMapDecision::MayMatch);
    }
}
