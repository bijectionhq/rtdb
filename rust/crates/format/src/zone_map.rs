#![forbid(unsafe_code)]

//! Compact, erasure-safe per-page IFC label-bitset, erasure-unit, and bitemporal valid-time zone maps.
//!
//! Zone maps live strictly inside the sealed, erasure-puncturable [`crate::page_directory::PageDirectory`]
//! and derive all label and erasure-unit bits from a per-run salt destroyed upon cryptographic erasure.
//! No raw plaintext label, key, or un-erased PII is ever stored in a [`PageZoneMap`].

use std::collections::BTreeSet;

use rtdb_value::{
    error::{Anomaly, Result},
    unit_digest::UnitDigest,
    value::Value,
};
use sha2::{Digest, Sha256};

use crate::{
    batch::EventBatch,
    event::{StoredEvent, StoredOperation},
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

const KNOWN_FLAGS: u8 = FLAG_HAS_ALL_ERASED_BEFORE_EPOCH
    | FLAG_HAS_UNLABELED_OR_CONTROL
    | FLAG_ALL_ROWS_UNIT_BOUND
    | FLAG_EXACT_UNIT_BITSET
    | FLAG_EMPTY_PAGE
    | FLAG_SINGLE_UNIT_TAG;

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
    let mut hash = Sha256::new_with_prefix(b"rtdb/zone-map-label/v1\0");
    hash.update(zone_map_salt);
    hash.update((label.len() as u64).to_be_bytes());
    hash.update(label);
    let digest = hash.finalize();
    1u64 << (digest[0] & 63)
}

/// Computes the 64-bit union mask for an iterator of labels or place bytes under `zone_map_salt`.
pub fn label_mask<I, B>(zone_map_salt: &[u8; 32], labels: I) -> u64
where
    I: IntoIterator<Item = B>,
    B: AsRef<[u8]>,
{
    labels
        .into_iter()
        .fold(0u64, |acc, label| acc | label_bit(zone_map_salt, label.as_ref()))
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
    let digest = hash.finalize();
    1u64 << (digest[0] & 63)
}

/// Computes the 64-bit union mask for an iterator of erasure-unit 32-byte digests.
pub fn unit_mask<'a>(zone_map_salt: &[u8; 32], unit_digests: impl IntoIterator<Item = &'a [u8; 32]>) -> u64 {
    unit_digests
        .into_iter()
        .fold(0u64, |acc, unit| acc | unit_bit(zone_map_salt, unit))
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
    /// otherwise the row's `_place` (or the place prefix of `_id`) is used.
    pub fn from_event_batch(
        events: &EventBatch,
        zone_map_salt: &[u8; 32],
        label_column: Option<&str>,
    ) -> Result<Self> {
        if events.is_empty() {
            return Ok(Self::empty());
        }
        let mut builder = PageZoneMapBuilder::new(zone_map_salt);
        for row in 0..events.len() {
            let event = events.read_event(row)?;
            builder.observe_event(&event, label_column);
        }
        Ok(builder.finish())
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
        let query_mask = unit_mask(zone_map_salt, units.iter());
        (self.erasure_unit_bloom & query_mask) != 0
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
                && (self.label_bloom_or_bitset & clearance_mask) == 0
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
        let label_bloom_or_bitset = u64::from_le_bytes(slice[0..8].try_into().expect("8 bytes"));
        let erasure_unit_bloom = u64::from_le_bytes(slice[8..16].try_into().expect("8 bytes"));
        let raw_epoch = u64::from_le_bytes(slice[16..24].try_into().expect("8 bytes"));
        let min_valid_from = i64::from_le_bytes(slice[24..32].try_into().expect("8 bytes"));
        let max_valid_to = i64::from_le_bytes(slice[32..40].try_into().expect("8 bytes"));
        let flags = slice[40];
        if (flags & !KNOWN_FLAGS) != 0 {
            return Err(invalid("Unknown PageZoneMap flags"));
        }
        let is_empty = (flags & FLAG_EMPTY_PAGE) != 0;
        if !is_empty && min_valid_from > max_valid_to {
            return Err(invalid("PageZoneMap valid-time bounds are inverted"));
        }
        let all_erased_before_epoch = ((flags & FLAG_HAS_ALL_ERASED_BEFORE_EPOCH) != 0).then_some(raw_epoch);
        let single_unit_salted_tag = if (flags & FLAG_SINGLE_UNIT_TAG) != 0 {
            Some(slice[41..57].try_into().expect("16 bytes"))
        } else {
            None
        };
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

/// Incremental builder that folds events from one page into a [`PageZoneMap`].
pub struct PageZoneMapBuilder {
    zone_map_salt: [u8; 32],
    row_count: usize,
    label_bloom_or_bitset: u64,
    erasure_unit_bloom: u64,
    min_valid_from: i64,
    max_valid_to: i64,
    has_unlabeled_or_control: bool,
    all_rows_unit_bound: bool,
    common_units: Option<BTreeSet<[u8; 32]>>,
}

impl PageZoneMapBuilder {
    pub fn new(zone_map_salt: &[u8; 32]) -> Self {
        Self {
            zone_map_salt: *zone_map_salt,
            row_count: 0,
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: 0,
            min_valid_from: i64::MAX,
            max_valid_to: i64::MIN,
            has_unlabeled_or_control: false,
            all_rows_unit_bound: true,
            common_units: None,
        }
    }

    pub fn observe_event(&mut self, event: &StoredEvent, label_column: Option<&str>) {
        self.row_count += 1;
        self.min_valid_from = self.min_valid_from.min(event.valid_time.lower().0);
        self.max_valid_to = self.max_valid_to.max(event.valid_time.upper().0);

        let StoredOperation::Put(cells) = &event.operation else {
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

        match label_bytes {
            Some(bytes) if !bytes.is_empty() => {
                self.label_bloom_or_bitset |= label_bit(&self.zone_map_salt, bytes);
            }
            _ => {
                self.has_unlabeled_or_control = true;
            }
        }

        // 2. Extract erasure unit digests from `_units`.
        let mut row_units = BTreeSet::<[u8; 32]>::new();
        if let Some(Value::List(list) | Value::FixedSizeList(list)) = cells.get("_units") {
            for item in list.iter() {
                if let Value::Binary(bytes) | Value::FixedSizeBinary(bytes) = item.as_ref() {
                    let digest = UnitDigest::of(bytes).0;
                    self.erasure_unit_bloom |= unit_bit(&self.zone_map_salt, &digest);
                    row_units.insert(digest);
                }
            }
        }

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
}
