#![forbid(unsafe_code)]

//! Compact, erasure-safe per-page IFC label-bitset, erasure-unit, and bitemporal valid-time zone maps.
//!
//! Zone maps live strictly inside the sealed, erasure-puncturable [`crate::page_directory::PageDirectory`]
//! and derive all label and erasure-unit bits from a per-run salt destroyed upon cryptographic erasure.
//! No raw plaintext label, key, or un-erased PII is ever stored in a [`PageZoneMap`].

use std::{collections::BTreeSet, sync::Arc};

use rtdb_value::{
    error::{Anomaly, Result},
    time::EventOp,
    unit_digest::UnitDigest,
    value::Value,
};
use sha2::{Digest, Sha256};

use crate::{
    batch::EventBatch,
    event::{EncodedEvent, EventRef, StoredEvent, StoredOperation, encoded_units},
    field,
    tag_marks::{Tag as Stem, joined, marks_of, meet, tag_mark},
};

/// Fixed serialized width of one [`PageZoneMap`] entry in `RTDBDIR3`.
pub const PAGE_ZONE_MAP_LEN: usize = 57;

/// Page carries `all_erased_before_epoch = Some(..)`.
pub const FLAG_HAS_ALL_ERASED_BEFORE_EPOCH: u8 = 0x01;
/// Page contains at least one row without an explicit label/place, or a non-Put control event
/// (`Delete`, `Erase`, `Redacted`). Clearance pruning conservatively admits such pages so there
/// are never false negatives on deletes, erases, or public rows.
pub const FLAG_HAS_UNLABELED_OR_CONTROL: u8 = 0x02;
/// Every row on the page carries at least one erasure-unit attachment.
pub const FLAG_ALL_ROWS_UNIT_BOUND: u8 = 0x04;
/// Bits in `erasure_unit_bloom` are exact collision-free interned slot IDs (`0..64`).
pub const FLAG_EXACT_UNIT_BITSET: u8 = 0x08;
/// Page holds zero rows.
pub const FLAG_EMPTY_PAGE: u8 = 0x10;
/// Every row on the page shares a common erasure unit committed via `single_unit_salted_tag`.
pub const FLAG_SINGLE_UNIT_TAG: u8 = 0x20;
/// `label_bloom_or_bitset` hashes row `_place` bytes (`label_column == None`) rather than an IFC visibility column.
pub const FLAG_PLACE_LABELS: u8 = 0x40;

const KNOWN_FLAGS: u8 = FLAG_HAS_ALL_ERASED_BEFORE_EPOCH
    | FLAG_HAS_UNLABELED_OR_CONTROL
    | FLAG_ALL_ROWS_UNIT_BOUND
    | FLAG_EXACT_UNIT_BITSET
    | FLAG_EMPTY_PAGE
    | FLAG_SINGLE_UNIT_TAG
    | FLAG_PLACE_LABELS;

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
#[inline]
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
    let digest = hash.finalize();
    digest[..16].try_into().expect("SHA-256 has 32 bytes")
}

/// Half-open valid-time query window `[from, to)` in microseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValidTimeRange {
    pub from: i64,
    pub to: i64,
}

impl ValidTimeRange {
    /// Constructs a half-open range `[from, to)`. Returns `None` when `from >= to`.
    pub const fn half_open(from: i64, to: i64) -> Option<Self> {
        if from < to {
            Some(Self { from, to })
        } else {
            None
        }
    }

    /// Constructs a point-in-time query matching intervals containing `at` (`lower <= at < upper`).
    pub const fn point(at: i64) -> Self {
        Self {
            from: at,
            to: at.saturating_add(1),
        }
    }

    /// Returns true iff `[self.from, self.to)` overlaps `[min_valid_from, max_valid_to)`.
    #[inline]
    pub const fn intersects(&self, min_valid_from: i64, max_valid_to: i64) -> bool {
        self.from < self.to && min_valid_from < self.to && self.from < max_valid_to
    }
}

/// Closed erasure-unit criteria passed to [`PageZoneMap::evaluate`] and [`may_match_zone_map`].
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

    pub const fn with_epoch(mut self, epoch: u64) -> Self {
        self.erasure_epoch = Some(epoch);
        self
    }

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

/// Which label namespace a [`ZoneMapQuery`]'s clearance labels belong to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LabelDomain {
    /// Matches any [`PageZoneMap`] regardless of `FLAG_PLACE_LABELS` (used by direct callers & time-series blocks).
    Any,
    /// Matches only [`PageZoneMap`]s built over `_place` (`FLAG_PLACE_LABELS` set); others conservatively match.
    Place,
    /// Matches only [`PageZoneMap`]s built over an IFC visibility column (`FLAG_PLACE_LABELS` clear); others conservatively match.
    VisibilityLabel,
}

impl LabelDomain {
    #[inline]
    pub const fn matches_flags(self, flags: u8) -> bool {
        match self {
            Self::Any => true,
            Self::Place => (flags & FLAG_PLACE_LABELS) != 0,
            Self::VisibilityLabel => (flags & FLAG_PLACE_LABELS) == 0,
        }
    }
}

/// Salt-independent zone-map pruning query constructed from a read's place/clearance scope,
/// bitemporal valid-time window, and active closed erasure units.
///
/// Materialized once per persisted directory against that directory's per-run `zone_map_salt`
/// via [`ZoneMapQuery::compile`], so one query safely prunes across multiple independently salted runs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ZoneMapQuery {
    /// Optional clearance labels (`None` = unrestricted).
    pub labels: Option<(LabelDomain, Vec<Vec<u8>>)>,
    /// Optional half-open valid-time query window `[from, to)`.
    pub valid_range: Option<ValidTimeRange>,
    /// Optional erasure epoch (`all_erased_before_epoch <= epoch`).
    pub erasure_epoch: Option<u64>,
    /// Closed erasure-unit 32-byte digests.
    pub closed_unit_digests: Vec<[u8; 32]>,
    /// Whether closed-unit pruning is enabled for this phase (safe for nomination/direct scans;
    /// cleared by [`Self::for_history_resolution`] so redacted newer versions still cover older versions).
    pub prune_closed_units: bool,
}

impl ZoneMapQuery {
    pub fn unrestricted() -> Self {
        Self::default()
    }

    pub fn is_unrestricted(&self) -> bool {
        self.labels.is_none()
            && self.valid_range.is_none()
            && self.erasure_epoch.is_none()
            && (!self.prune_closed_units || self.closed_unit_digests.is_empty())
    }

    pub fn with_places(mut self, places: impl IntoIterator<Item = Vec<u8>>) -> Self {
        self.labels = Some((LabelDomain::Place, places.into_iter().collect()));
        self
    }

    pub fn with_visibility_labels(mut self, labels: impl IntoIterator<Item = Vec<u8>>) -> Self {
        self.labels = Some((LabelDomain::VisibilityLabel, labels.into_iter().collect()));
        self
    }

    pub fn with_labels(mut self, domain: LabelDomain, labels: impl IntoIterator<Item = Vec<u8>>) -> Self {
        self.labels = Some((domain, labels.into_iter().collect()));
        self
    }

    pub fn with_valid_range(mut self, range: ValidTimeRange) -> Self {
        self.valid_range = Some(range);
        self
    }

    pub fn with_erasure_epoch(mut self, epoch: u64) -> Self {
        self.erasure_epoch = Some(epoch);
        self
    }

    pub fn with_closed_units(mut self, digests: Vec<[u8; 32]>) -> Self {
        self.prune_closed_units = !digests.is_empty();
        self.closed_unit_digests = digests;
        self
    }

    pub fn with_closed_unit_pruning(mut self, enabled: bool) -> Self {
        self.prune_closed_units = enabled;
        self
    }

    /// Derives the sound pruning query for history-coverage resolution (Pass 2):
    /// - Retains `LabelDomain::Place` (an entity's `_place` is immutable across all its versions).
    /// - Drops `valid_range`: a newer version outside the range covers no instant of it, but still ends or starts the
    ///   slice an older version shows there, and that slice is answered with its whole extent.
    /// - Drops `LabelDomain::VisibilityLabel`, `closed_unit_digests` and `erasure_epoch` so newer higher-label, unit-redacted or
    ///   erased puts still cover older puts.
    pub fn for_history_resolution(&self) -> Self {
        let labels = match &self.labels {
            Some((LabelDomain::Place, places)) => Some((LabelDomain::Place, places.clone())),
            _ => None,
        };
        Self {
            labels,
            valid_range: None,
            erasure_epoch: None,
            closed_unit_digests: Vec::new(),
            prune_closed_units: false,
        }
    }

    /// Conservative union of two queries targeting the same table (zero false negatives for both).
    pub fn union(&self, other: &Self) -> Self {
        let labels = match (&self.labels, &other.labels) {
            (Some((d1, l1)), Some((d2, l2))) if d1 == d2 => {
                let mut merged: BTreeSet<Vec<u8>> = l1.iter().cloned().collect();
                merged.extend(l2.iter().cloned());
                Some((*d1, merged.into_iter().collect()))
            }
            _ => None,
        };
        let valid_range = match (self.valid_range, other.valid_range) {
            (Some(a), Some(b)) => Some(ValidTimeRange {
                from: a.from.min(b.from),
                to: a.to.max(b.to),
            }),
            _ => None,
        };
        let erasure_epoch = match (self.erasure_epoch, other.erasure_epoch) {
            (Some(a), Some(b)) => Some(a.min(b)),
            _ => None,
        };
        let (prune_closed_units, closed_unit_digests) = if self.prune_closed_units && other.prune_closed_units {
            let right: BTreeSet<[u8; 32]> = other.closed_unit_digests.iter().copied().collect();
            let inter: Vec<[u8; 32]> = self
                .closed_unit_digests
                .iter()
                .copied()
                .filter(|d| right.contains(d))
                .collect();
            (!inter.is_empty(), inter)
        } else {
            (false, Vec::new())
        };
        Self {
            labels,
            valid_range,
            erasure_epoch,
            closed_unit_digests,
            prune_closed_units,
        }
    }

    /// Pre-hashes label and closed-unit masks once for a single directory's `zone_map_salt`.
    pub fn compile(&self, zone_map_salt: &[u8; 32]) -> CompiledZoneMapQuery {
        self.compile_with(zone_map_salt, None)
    }

    fn compile_with(&self, salt: &[u8; 32], lattice: Option<&CompiledLabelLattice>) -> CompiledZoneMapQuery {
        let clearance = self.labels.as_ref().map(|(domain, labels)| {
            let Some(index) = lattice else {
                return CompiledClearance { domain: *domain, bloom: label_mask(salt, labels), clause: None };
            };
            let mut bloom = 0;
            let tags = labels.iter().map(|label| label_stem(salt, label))
                .inspect(|tag| bloom = joined(bloom, tag_mark(tag)));
            let clause = Some(index.compile(tags));
            CompiledClearance { domain: *domain, bloom, clause }
        });
        let (closed_unit_bloom, closed_unit_tags) =
            if self.prune_closed_units && !self.closed_unit_digests.is_empty() {
                let bloom = unit_mask(salt, self.closed_unit_digests.iter());
                let tags = self
                    .closed_unit_digests
                    .iter()
                    .map(|digest| salted_unit_tag(salt, digest))
                    .collect();
                (bloom, tags)
            } else {
                (0, Vec::new())
            };
        CompiledZoneMapQuery {
            salt: *salt,
            clearance,
            valid_range: self.valid_range,
            erasure_epoch: self.erasure_epoch,
            closed_unit_bloom,
            closed_unit_tags,
        }
    }

    /// Evaluates this query against one [`PageZoneMap`] under `zone_map_salt`.
    pub fn evaluate_page(&self, zm: &PageZoneMap, zone_map_salt: &[u8; 32]) -> ZoneMapDecision {
        self.compile(zone_map_salt).evaluate(zm)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CompiledClearance {
    domain: LabelDomain,
    bloom: u64,
    clause: Option<LabelClauseMask>,
}

/// Directory-scoped compiled [`ZoneMapQuery`] for page pruning across every page
/// sharing one `zone_map_salt` without recomputing SHA-256 hashes per page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledZoneMapQuery {
    salt: [u8; 32],
    clearance: Option<CompiledClearance>,
    valid_range: Option<ValidTimeRange>,
    erasure_epoch: Option<u64>,
    closed_unit_bloom: u64,
    closed_unit_tags: Vec<[u8; 16]>,
}

impl CompiledZoneMapQuery {
    /// Whether this directory query covers the page's full visibility domain.
    pub fn covers_labels(&self, zm: &PageZoneMap) -> bool {
        self.clearance.as_ref().is_some_and(|c| c.clause.is_some() && c.domain.matches_flags(zm.flags))
            && zm.flags & FLAG_HAS_UNLABELED_OR_CONTROL == 0
    }

    /// Evaluates a standalone page using the conservative salted Bloom summary.
    pub fn evaluate(&self, zm: &PageZoneMap) -> ZoneMapDecision {
        self.evaluate_with(zm, None)
    }

    fn evaluate_with(&self, zm: &PageZoneMap, index: Option<(&CompiledLabelLattice, usize)>) -> ZoneMapDecision {
        if zm.is_empty() {
            return ZoneMapDecision::SkipEmpty;
        }
        if let Some(valid_range) = self.valid_range {
            if !valid_range.intersects(zm.min_valid_from, zm.max_valid_to) {
                return ZoneMapDecision::SkipValidTime;
            }
        }
        if let (Some(erased_before), Some(current_epoch)) = (zm.all_erased_before_epoch, self.erasure_epoch) {
            if current_epoch >= erased_before {
                return ZoneMapDecision::SkipAllErased;
            }
        }
        if !self.closed_unit_tags.is_empty()
            && (zm.flags & FLAG_ALL_ROWS_UNIT_BOUND) != 0
            && let Some(tag) = zm.single_unit_salted_tag
        {
            let bloom_may_hit = (zm.flags & FLAG_EXACT_UNIT_BITSET) != 0
                || meet(zm.erasure_unit_bloom, self.closed_unit_bloom);
            if bloom_may_hit && self.closed_unit_tags.contains(&tag) {
                return ZoneMapDecision::SkipAllErased;
            }
        }
        if let Some(clearance) = &self.clearance {
            if clearance.domain.matches_flags(zm.flags)
                && (zm.flags & FLAG_HAS_UNLABELED_OR_CONTROL) == 0
                && match (index, &clearance.clause) {
                    (Some((lattice, page)), Some(clause)) => !lattice.intersects(page, clause),
                    _ => !meet(zm.label_bloom_or_bitset, clearance.bloom),
                }
            {
                return ZoneMapDecision::SkipLabelClearance;
            }
        }
        ZoneMapDecision::MayMatch
    }
}

/// Exact outcome of evaluating a [`PageZoneMap`] against a [`ZoneMapFilter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ZoneMapDecision {
    /// Page may contain matching readable rows and must be opened.
    MayMatch,
    /// Page is empty.
    SkipEmpty,
    /// Page has zero intersection with the reader's IFC clearance bitset.
    SkipLabelClearance,
    /// Page's `[min_valid_from, max_valid_to)` bounds do not intersect the requested valid-time window.
    SkipValidTime,
    /// Every row on the page belongs to closed/erased units or was erased before the query epoch.
    SkipAllErased,
}

impl ZoneMapDecision {
    #[inline]
    pub const fn may_match(self) -> bool {
        matches!(self, Self::MayMatch)
    }
}

/// Compact, erasure-safe per-page summary stored inside a sealed `PageDirectory`.
///
/// Guarantees zero false negatives: whenever a page contains at least one readable row
/// matching a filter, [`PageZoneMap::may_match`] is guaranteed to return `true`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageZoneMap {
    /// 64-bit bloom/bitset of salted/hashed or interned label/place IDs present in this page.
    pub label_bloom_or_bitset: u64,
    /// 64-bit bloom/bitset of salted/hashed or interned erasure units referenced by rows in this page.
    pub erasure_unit_bloom: u64,
    /// If `Some(epoch)`, every row in this page is logically erased at or before `epoch`.
    pub all_erased_before_epoch: Option<u64>,
    /// Minimum `_valid_from` timestamp (microseconds) across rows in this page (`i64::MAX` when empty).
    pub min_valid_from: i64,
    /// Maximum `_valid_to` timestamp (microseconds) across rows in this page (`i64::MIN` when empty).
    pub max_valid_to: i64,
    /// Compact soundness flags (`FLAG_*`).
    pub flags: u8,
    /// Optional salted 128-bit digest of an erasure unit attached to every row on the page.
    pub single_unit_salted_tag: Option<[u8; 16]>,
}

impl PageZoneMap {
    /// Constructs a zone map representing an empty page.
    pub const fn empty() -> Self {
        Self {
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: 0,
            all_erased_before_epoch: None,
            min_valid_from: i64::MAX,
            max_valid_to: i64::MIN,
            flags: FLAG_EMPTY_PAGE,
            single_unit_salted_tag: None,
        }
    }

    /// Constructs a conservative zone map that matches every query (zero false negatives).
    pub const fn conservative_all() -> Self {
        Self {
            label_bloom_or_bitset: u64::MAX,
            erasure_unit_bloom: u64::MAX,
            all_erased_before_epoch: None,
            min_valid_from: i64::MIN,
            max_valid_to: i64::MAX,
            flags: FLAG_HAS_UNLABELED_OR_CONTROL,
            single_unit_salted_tag: None,
        }
    }

    /// Constructs a zone map with exact interned label/unit bitsets and valid-time bounds.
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
        if events.is_empty() {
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
    /// with zero false negatives.
    pub fn may_contain_any_erasure_unit(&self, zone_map_salt: &[u8; 32], units: &[[u8; 32]]) -> bool {
        if self.is_empty() || units.is_empty() {
            return false;
        }
        if self.erasure_unit_bloom == 0 {
            return false;
        }
        if (self.flags & FLAG_EXACT_UNIT_BITSET) != 0 {
            return true;
        }
        let query_mask = unit_mask(zone_map_salt, units.iter());
        meet(self.erasure_unit_bloom, query_mask)
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        (self.flags & FLAG_EMPTY_PAGE) != 0
    }

    /// Evaluates whether this page may contain rows matching `filter` in O(1) time.
    ///
    /// Guarantees zero false negatives.
    pub fn evaluate(&self, zone_map_salt: Option<&[u8; 32]>, filter: &ZoneMapFilter<'_>) -> ZoneMapDecision {
        if self.is_empty() {
            return ZoneMapDecision::SkipEmpty;
        }

        // 1. Valid-time min-max range check.
        if let Some(valid_range) = filter.valid_range {
            if !valid_range.intersects(self.min_valid_from, self.max_valid_to) {
                return ZoneMapDecision::SkipValidTime;
            }
        }

        // 2. Erasure-epoch and closed-unit pruning.
        if let (Some(erased_before), Some(current_epoch)) =
            (self.all_erased_before_epoch, filter.closed_units.erasure_epoch)
        {
            if current_epoch >= erased_before {
                return ZoneMapDecision::SkipAllErased;
            }
        }
        if (self.flags & FLAG_ALL_ROWS_UNIT_BOUND) != 0 {
            if (self.flags & FLAG_EXACT_UNIT_BITSET) != 0 {
                if let Some(closed_bits) = filter.closed_units.exact_closed_unit_bitset {
                    if self.erasure_unit_bloom != 0 && (self.erasure_unit_bloom & !closed_bits) == 0 {
                        return ZoneMapDecision::SkipAllErased;
                    }
                }
            }
            if let (Some(tag), Some(salt)) = (self.single_unit_salted_tag, zone_map_salt) {
                if !filter.closed_units.closed_unit_digests.is_empty()
                    && filter
                        .closed_units
                        .closed_unit_digests
                        .iter()
                        .any(|digest| salted_unit_tag(salt, digest) == tag)
                {
                    return ZoneMapDecision::SkipAllErased;
                }
            }
        }

        // 3. IFC label/place clearance bitset intersection.
        if let Some(clearance_mask) = filter.clearance_mask {
            if (self.flags & FLAG_HAS_UNLABELED_OR_CONTROL) == 0
                && !meet(self.label_bloom_or_bitset, clearance_mask)
            {
                return ZoneMapDecision::SkipLabelClearance;
            }
        }

        ZoneMapDecision::MayMatch
    }

    /// Returns `true` iff this page may contain rows matching `filter`.
    #[inline]
    pub fn may_match(&self, zone_map_salt: Option<&[u8; 32]>, filter: &ZoneMapFilter<'_>) -> bool {
        self.evaluate(zone_map_salt, filter).may_match()
    }

    /// Encodes this zone map into `bytes` using the fixed [`PAGE_ZONE_MAP_LEN`]-byte layout.
    pub fn encode_into(&self, bytes: &mut Vec<u8>) {
        let mut wire_flags = self.flags & KNOWN_FLAGS;
        if self.all_erased_before_epoch.is_some() {
            wire_flags |= FLAG_HAS_ALL_ERASED_BEFORE_EPOCH;
        } else {
            wire_flags &= !FLAG_HAS_ALL_ERASED_BEFORE_EPOCH;
        }
        if self.single_unit_salted_tag.is_some() {
            wire_flags |= FLAG_SINGLE_UNIT_TAG;
        } else {
            wire_flags &= !FLAG_SINGLE_UNIT_TAG;
        }

        bytes.extend_from_slice(&self.label_bloom_or_bitset.to_le_bytes());
        bytes.extend_from_slice(&self.erasure_unit_bloom.to_le_bytes());
        bytes.extend_from_slice(&self.all_erased_before_epoch.unwrap_or(0).to_le_bytes());
        bytes.extend_from_slice(&self.min_valid_from.to_le_bytes());
        bytes.extend_from_slice(&self.max_valid_to.to_le_bytes());
        bytes.push(wire_flags);
        bytes.extend_from_slice(&self.single_unit_salted_tag.unwrap_or([0u8; 16]));
    }

    /// Decodes one fixed-width [`PAGE_ZONE_MAP_LEN`]-byte zone map entry.
    pub fn decode(slice: &[u8; PAGE_ZONE_MAP_LEN]) -> Result<Self> {
        let truncated = || invalid("Truncated PageZoneMap");
        let mut input = slice.as_slice();
        let label_bloom_or_bitset = field::u64_le(&mut input).ok_or_else(truncated)?;
        let erasure_unit_bloom = field::u64_le(&mut input).ok_or_else(truncated)?;
        let raw_epoch = field::u64_le(&mut input).ok_or_else(truncated)?;
        let min_valid_from = field::array(&mut input).map(i64::from_le_bytes).ok_or_else(truncated)?;
        let max_valid_to = field::array(&mut input).map(i64::from_le_bytes).ok_or_else(truncated)?;
        let [flags] = field::array(&mut input).ok_or_else(truncated)?;
        let tag = field::array(&mut input).ok_or_else(truncated)?;
        if (flags & !KNOWN_FLAGS) != 0 {
            return Err(invalid("Unknown PageZoneMap flags"));
        }
        let is_empty = (flags & FLAG_EMPTY_PAGE) != 0;
        if !is_empty && min_valid_from > max_valid_to {
            return Err(invalid("PageZoneMap valid-time bounds are inverted"));
        }
        let all_erased_before_epoch = ((flags & FLAG_HAS_ALL_ERASED_BEFORE_EPOCH) != 0).then_some(raw_epoch);
        let single_unit_salted_tag = ((flags & FLAG_SINGLE_UNIT_TAG) != 0).then_some(tag);
        Ok(Self {
            label_bloom_or_bitset,
            erasure_unit_bloom,
            all_erased_before_epoch,
            min_valid_from,
            max_valid_to,
            flags,
            single_unit_salted_tag,
        })
    }
}

/// Evaluates whether a page with optional [`PageZoneMap`] may match the given pruning predicates.
///
/// Legacy pages (`zone_map == None`, e.g. from `RTDBDIR1` or `RTDBDIR2`) always return `true`
/// so reads conservatively scan the page with zero false negatives.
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

/// Per-directory collection of salted [`PageZoneMap`]s stored inside `RTDBDIR3`.
///
/// Lives inside the sealed `PageDirectory` so cryptographic erasure of the metadata unit
/// destroys both `zone_map_salt` and every page's zone map simultaneously.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageDirectoryZoneMaps {
    pub zone_map_salt: [u8; 32],
    pub pages: Vec<PageZoneMap>,
}

/// Sealed directory metadata keeps the page order and label dictionary together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexedZoneMaps {
    pub(crate) maps: PageDirectoryZoneMaps,
    pub(crate) lattice: CompiledLabelLattice,
}

/// Directory-local tag identities are full salted digests of opaque label bytes.
/// A colon in an RTDB label has no special meaning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CompiledLabelLattice {
    Compact { stems: Arc<[Stem]>, pages: Vec<u128> },
    Overflow(Vec<Vec<Stem>>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum LabelClauseMask {
    Compact { stems: Arc<[Stem]>, bits: u128 },
    Overflow(Vec<Stem>),
}

fn mask(stems: &[Stem], labels: impl IntoIterator<Item = Stem>) -> u128 {
    labels.into_iter().filter_map(|tag| stems.binary_search(&tag).ok())
        .fold(0, |bits, index| bits | (1u128 << index))
}

impl CompiledLabelLattice {
    fn new(pages: Vec<Vec<Stem>>) -> Self {
        let mut stems = BTreeSet::new();
        for tag in pages.iter().flatten() {
            stems.insert(*tag);
            if stems.len() > u128::BITS as usize {
                return Self::Overflow(pages);
            }
        }
        let stems: Vec<_> = stems.into_iter().collect();
        let pages = pages.into_iter().map(|tags| mask(&stems, tags)).collect();
        Self::Compact { stems: stems.into(), pages }
    }

    fn compile(&self, labels: impl IntoIterator<Item = Stem>) -> LabelClauseMask {
        match self {
            Self::Compact { stems, .. } => LabelClauseMask::Compact { stems: Arc::clone(stems), bits: mask(stems, labels) },
            Self::Overflow(_) => LabelClauseMask::Overflow(labels.into_iter().collect::<BTreeSet<_>>().into_iter().collect()),
        }
    }

    fn intersects(&self, page: usize, query: &LabelClauseMask) -> bool {
        match (self, query) {
            (Self::Compact { stems, pages }, LabelClauseMask::Compact { stems: dictionary, bits }) =>
                !Arc::ptr_eq(stems, dictionary) || pages.get(page).is_none_or(|tags| tags & bits != 0),
            (Self::Overflow(pages), LabelClauseMask::Overflow(tags)) =>
                pages.get(page).is_none_or(|labels| labels.iter().any(|tag| {
                    if tags.len() <= 4 {
                        tags.iter().any(|candidate| crate::probe::equal_tag(candidate, tag))
                    } else {
                        tags.binary_search(tag).is_ok()
                    }
                })),
            _ => true,
        }
    }

    pub(crate) fn encoded_len(&self) -> Option<usize> {
        match self {
            Self::Compact { stems, pages } => pages.len().checked_mul(16)?.checked_add(1 + stems.len() * 32),
            Self::Overflow(pages) => pages.iter().try_fold(1usize, |n, tags| n.checked_add(4)?.checked_add(tags.len().checked_mul(32)?)),
        }
    }

    pub(crate) fn encode(&self, bytes: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Compact { stems, pages } => {
                bytes.push(u8::try_from(stems.len()).map_err(invalid)?);
                bytes.extend_from_slice(stems.as_flattened());
                for bits in pages { bytes.extend_from_slice(&bits.to_le_bytes()); }
            }
            Self::Overflow(pages) => {
                bytes.push(129);
                for tags in pages {
                    bytes.extend_from_slice(&u32::try_from(tags.len()).map_err(invalid)?.to_le_bytes());
                    bytes.extend_from_slice(tags.as_flattened());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn decode(rest: &mut &[u8], summaries: &[PageZoneMap]) -> Result<Self> {
        // Agreement catches missing or misplaced slots. It cannot authenticate
        // coverage: distinct full tags can still share a Bloom bit.
        fn check(summary: &PageZoneMap, bloom: u64) -> Result<()> {
            if !summary.is_empty() && summary.flags & FLAG_HAS_UNLABELED_OR_CONTROL == 0
                && (bloom == 0 || bloom != summary.label_bloom_or_bitset)
            {
                return Err(invalid("Label lattice disagrees with page summary"));
            }
            Ok(())
        }
        fn truncated() -> Anomaly { invalid("Truncated label lattice") }
        let count = summaries.len();
        fn take<'a>(rest: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
            field::take(rest, n).ok_or_else(truncated)
        }
        fn tags(rest: &mut &[u8], n: usize) -> Result<Vec<Stem>> {
            let bytes = take(rest, n.checked_mul(32).ok_or_else(|| invalid("Label lattice length overflow"))?)?;
            let tags = bytes.as_chunks::<32>().0;
            if !tags.windows(2).all(|pair| pair[0] < pair[1]) {
                return Err(invalid("Noncanonical label lattice"));
            }
            Ok(tags.to_vec())
        }
        let width = take(rest, 1)?[0];
        match width {
            0..=128 => {
                let stems = tags(rest, usize::from(width))?;
                let mut pages = Vec::with_capacity(count);
                for summary in summaries {
                    let bits = field::array(rest).map(u128::from_le_bytes).ok_or_else(truncated)?;
                    if bits.checked_shr(u32::from(width)).unwrap_or(0) != 0 {
                        return Err(invalid("Unknown label slot"));
                    }
                    let mut slots = bits;
                    let mut bloom = 0;
                    while slots != 0 {
                        let tag = stems[slots.trailing_zeros() as usize];
                        bloom = joined(bloom, tag_mark(&tag));
                        slots &= slots - 1;
                    }
                    check(summary, bloom)?;
                    pages.push(bits);
                }
                Ok(Self::Compact { stems: stems.into(), pages })
            }
            129 => {
                let mut pages = Vec::with_capacity(count);
                for summary in summaries {
                    let n = field::u32_le(rest).ok_or_else(truncated)?;
                    let labels = tags(rest, n as usize)?;
                    check(summary, marks_of(&labels))?;
                    pages.push(labels);
                }
                Ok(Self::Overflow(pages))
            }
            _ => Err(invalid("Invalid label lattice width")),
        }
    }
}

/// A page and its distinct salted tags before directory-wide interning.
pub struct IndexedPage {
    pub(crate) page: PageZoneMap,
    salt: [u8; 32],
    tags: Vec<Stem>,
}

impl IndexedPage {
    pub(crate) fn conservative(salt: [u8; 32]) -> Self {
        Self { page: PageZoneMap::conservative_all(), salt, tags: Vec::new() }
    }
}

impl IndexedZoneMaps {
    pub fn maps(&self) -> &PageDirectoryZoneMaps { &self.maps }

    pub fn from_indexed(zone_map_salt: [u8; 32], indexed: Vec<IndexedPage>) -> Result<Self> {
        if indexed.iter().any(|page| page.salt != zone_map_salt) {
            return Err(invalid("Page labels use a different directory salt"));
        }
        let (pages, tags) = indexed.into_iter().map(|entry| (entry.page, entry.tags)).unzip();
        Ok(Self { maps: PageDirectoryZoneMaps { zone_map_salt, pages }, lattice: CompiledLabelLattice::new(tags) })
    }

    pub fn compile(&self, query: &ZoneMapQuery) -> CompiledZoneMapQuery {
        query.compile_with(&self.maps.zone_map_salt, Some(&self.lattice))
    }

    pub fn evaluate(&self, page: usize, query: &CompiledZoneMapQuery) -> ZoneMapDecision {
        if self.maps.zone_map_salt != query.salt { return ZoneMapDecision::MayMatch; }
        let Some(zm) = self.maps.pages.get(page) else { return ZoneMapDecision::MayMatch; };
        query.evaluate_with(zm, Some((&self.lattice, page)))
    }
}

/// Incremental builder that folds events from one page into a [`PageZoneMap`].
pub struct PageZoneMapBuilder {
    zone_map_salt: [u8; 32],
    row_count: usize,
    labels: BTreeSet<Stem>,
    label_bloom_or_bitset: u64,
    erasure_unit_bloom: u64,
    min_valid_from: i64,
    max_valid_to: i64,
    has_unlabeled_or_control: bool,
    all_rows_unit_bound: bool,
    label_column: Option<String>,
    common_units: Option<BTreeSet<[u8; 32]>>,
}

impl PageZoneMapBuilder {
    pub fn new(zone_map_salt: &[u8; 32]) -> Self {
        Self {
            zone_map_salt: *zone_map_salt,
            row_count: 0,
            labels: BTreeSet::new(),
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: 0,
            min_valid_from: i64::MAX,
            max_valid_to: i64::MIN,
            has_unlabeled_or_control: false,
            all_rows_unit_bound: true,
            label_column: None,
            common_units: None,
        }
    }

    fn begin_row(&mut self, label_column: Option<&str>) {
        if self.row_count == 0 {
            self.label_column = label_column.map(str::to_owned);
        } else if self.label_column.as_deref() != label_column {
            self.has_unlabeled_or_control = true;
        }
        self.row_count += 1;
    }

    pub fn observe_event(&mut self, event: &StoredEvent, label_column: Option<&str>) {
        self.begin_row(label_column);
        if matches!(event.operation, StoredOperation::Erase) {
            self.min_valid_from = i64::MIN;
            self.max_valid_to = i64::MAX;
        } else {
            self.min_valid_from = self.min_valid_from.min(event.valid_time.lower().0);
            self.max_valid_to = self.max_valid_to.max(event.valid_time.upper().0);
        }

        let StoredOperation::Put(cells) = &event.operation else {
            // A delete names its units for an erasure scan. It never makes the page skippable for a closed unit: a skip
            // would drop the delete and uncover what it removed.
            if let StoredOperation::Delete(units) = &event.operation {
                for unit in units.iter() { self.mark_unit(&UnitDigest::of(unit).0); }
            }
            self.has_unlabeled_or_control = true;
            self.all_rows_unit_bound = false;
            self.common_units = Some(BTreeSet::new());
            return;
        };

        // 1. Extract label or place bytes.
        let label_bytes: Option<&[u8]> = if let Some(col) = label_column {
            cells.get(col).and_then(value_as_label_bytes)
        } else {
            let explicit_place = cells.get("_place").and_then(value_as_label_bytes);
            explicit_place.or_else(|| {
                let raw_key = match cells.get("_id") {
                    Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => bytes.as_slice(),
                    _ => event.entity_key.as_deref()?,
                };
                let (place, _) = rtdb_value::place::split_key(raw_key)?;
                (!place.is_empty()).then_some(place)
            })
        };

        self.record_label(label_bytes);

        // 2. Extract erasure unit digests from `_units`.
        let mut row_units = BTreeSet::<[u8; 32]>::new();
        if let Some(Value::List(list) | Value::FixedSizeList(list)) = cells.get("_units") {
            for item in list.iter() {
                if let Value::Binary(bytes) | Value::FixedSizeBinary(bytes) = item.as_ref() {
                    let digest = UnitDigest::of(bytes).0;
                    self.mark_unit(&digest);
                    row_units.insert(digest);
                }
            }
        }
        self.record_row_units(row_units);
    }

    /// Zero-copy observation of one borrowed [`EventRef`] directly from an [`EventBatch`].
    pub fn observe_event_ref(&mut self, event: &EventRef<'_>, label_column: Option<&str>) {
        let mut units = Vec::new();
        if event.header().op == EventOp::Put
            && let Some((field, array, row)) = event.put_column("_units")
            && let Some(list) = (rtdb_columnar::ArrowCell { field, array, row }).sequence()
        {
            for item in list {
                if let Some(bytes) = item.binary() {
                    units.push(UnitDigest::of(bytes));
                }
            }
        }
        self.observe_event_ref_with_units(event, label_column, &units);
    }

    /// Zero-copy observation of one borrowed [`EventRef`] with caller-resolved erasure unit digests
    /// (allowing compaction to include table-specific unit columns such as `sys.held`).
    pub fn observe_event_ref_with_units(
        &mut self,
        event: &EventRef<'_>,
        label_column: Option<&str>,
        units: &[UnitDigest],
    ) {
        self.begin_row(label_column);
        let header = event.header();
        if header.op == EventOp::Erase {
            self.min_valid_from = i64::MIN;
            self.max_valid_to = i64::MAX;
        } else {
            self.min_valid_from = self.min_valid_from.min(header.valid_time.lower().0);
            self.max_valid_to = self.max_valid_to.max(header.valid_time.upper().0);
        }

        if header.op != EventOp::Put {
            for unit in event.delete_units().into_iter().flat_map(encoded_units) {
                self.mark_unit(&UnitDigest::of(unit).0);
            }
            self.has_unlabeled_or_control = true;
            self.all_rows_unit_bound = false;
            self.common_units = Some(BTreeSet::new());
            return;
        }

        let label_bytes: Option<&[u8]> = if let Some(col) = label_column {
            event
                .put_column(col)
                .and_then(|(field, array, row)| arrow_cell_as_label_bytes(rtdb_columnar::ArrowCell { field, array, row }))
        } else {
            let explicit_place = event
                .put_column("_place")
                .and_then(|(field, array, row)| arrow_cell_as_label_bytes(rtdb_columnar::ArrowCell { field, array, row }));
            explicit_place.or_else(|| {
                let raw_key = event
                    .put_column("_id")
                    .and_then(|(field, array, row)| (rtdb_columnar::ArrowCell { field, array, row }).binary())
                    .or_else(|| event.physical_entity_key())?;
                let (place, _) = rtdb_value::place::split_key(raw_key)?;
                (!place.is_empty()).then_some(place)
            })
        };
        self.record_label(label_bytes);

        let mut row_units = BTreeSet::<[u8; 32]>::new();
        for unit in units {
            self.mark_unit(&unit.0);
            row_units.insert(unit.0);
        }
        self.record_row_units(row_units);
    }

    fn mark_unit(&mut self, digest: &[u8; 32]) {
        self.erasure_unit_bloom = joined(self.erasure_unit_bloom, unit_bit(&self.zone_map_salt, digest));
    }

    fn record_label(&mut self, label_bytes: Option<&[u8]>) {
        match label_bytes {
            Some(bytes) if !bytes.is_empty() => {
                let stem = label_stem(&self.zone_map_salt, bytes);
                self.label_bloom_or_bitset = joined(self.label_bloom_or_bitset, tag_mark(&stem));
                self.labels.insert(stem);
            }
            _ => {
                self.has_unlabeled_or_control = true;
            }
        }
    }

    fn record_row_units(&mut self, row_units: BTreeSet<[u8; 32]>) {
        if row_units.is_empty() {
            self.all_rows_unit_bound = false;
            self.common_units = Some(BTreeSet::new());
        } else {
            match &mut self.common_units {
                None => self.common_units = Some(row_units),
                Some(common) => common.retain(|digest| row_units.contains(digest)),
            }
        }
    }

    pub fn finish_indexed(mut self) -> IndexedPage {
        let labels = std::mem::take(&mut self.labels);
        IndexedPage { salt: self.zone_map_salt, page: self.finish(), tags: labels.into_iter().collect() }
    }

    pub fn finish(self) -> PageZoneMap {
        if self.row_count == 0 {
            return PageZoneMap::empty();
        }
        let mut flags = 0u8;
        if self.has_unlabeled_or_control {
            flags |= FLAG_HAS_UNLABELED_OR_CONTROL;
        }
        if self.all_rows_unit_bound {
            flags |= FLAG_ALL_ROWS_UNIT_BOUND;
        }
        if self.label_column.is_none() {
            flags |= FLAG_PLACE_LABELS;
        }
        let single_unit_salted_tag = self
            .common_units
            .and_then(|common| common.into_iter().next())
            .map(|digest| salted_unit_tag(&self.zone_map_salt, &digest));
        if single_unit_salted_tag.is_some() {
            flags |= FLAG_SINGLE_UNIT_TAG;
        }
        PageZoneMap {
            label_bloom_or_bitset: self.label_bloom_or_bitset,
            erasure_unit_bloom: self.erasure_unit_bloom,
            all_erased_before_epoch: None,
            min_valid_from: self.min_valid_from,
            max_valid_to: self.max_valid_to,
            flags,
            single_unit_salted_tag,
        }
    }
}

fn arrow_cell_as_label_bytes<'a>(cell: rtdb_columnar::ArrowCell<'a>) -> Option<&'a [u8]> {
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType;

    let cell = cell.physical().ok()?;
    if cell.is_null().unwrap_or(true) || cell.is_undefined().unwrap_or(true) {
        return None;
    }
    match cell.field.data_type() {
        DataType::Binary => Some(cell.array.as_binary::<i32>().value(cell.row)),
        DataType::LargeBinary => Some(cell.array.as_binary::<i64>().value(cell.row)),
        DataType::FixedSizeBinary(_) => Some(cell.array.as_fixed_size_binary().value(cell.row)),
        DataType::Utf8 => Some(cell.array.as_string::<i32>().value(cell.row).as_bytes()),
        DataType::LargeUtf8 => Some(cell.array.as_string::<i64>().value(cell.row).as_bytes()),
        _ => None,
    }
}

fn value_as_label_bytes(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => Some(bytes.as_slice()),
        Value::Utf8(s) | Value::Uri(s) => Some(s.as_bytes()),
        _ => None,
    }
}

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
        for incomplete in [CompiledLabelLattice::new(vec![vec![]]), CompiledLabelLattice::Overflow(vec![vec![]])] {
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
    fn a_page_holding_a_delete_is_never_skipped_for_the_closed_unit_it_carries() {
        let salt = derive_zone_map_salt(&[0x42; 32]);
        let closed = UnitDigest::of(b"closed").0;
        let put = put_event(1, (100, 200), Some(b"tenant"), &[b"closed"]);
        let delete = StoredEvent {
            iid: Iid([2; 16]), operation: StoredOperation::Delete(crate::event::DeleteUnits::of([b"closed".as_slice()])), ..put.clone()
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
        let decoded = PageZoneMap::decode(encoded.as_slice().try_into().unwrap()).unwrap();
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
                let valid_ok = q_range.intersects(ev.valid_time.lower().0, ev.valid_time.upper().0);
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
