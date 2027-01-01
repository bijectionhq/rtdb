//! Signed, version-exact index entries, the sections that hold them and the exact additive summaries over them
//! (round-27 E1).
//!
//! A commit that puts a version asserts its entries (`+`); a commit that supersedes or deletes it retracts them (`−`).
//! Each entry names its version and the commit that wrote it, so a read at any retained cut nets the entries written at
//! or before the cut: a version's entries are visible exactly while the version is.
//! Summaries are sums of signed contributions, so a row count, a sum, a text index's document count and total length,
//! and a term's document frequency are exact at any cut with no correction and no row read.

use std::{
    borrow::Borrow,
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    ops::Range,
    sync::{Arc, OnceLock},
};

use rtdb_storage_encoding::exact_sum::coefficient::{self, Coefficient};
use rtdb_storage_encoding::index_key::{KeyRange, KeyRanges, KeySpan, consumed, skip_ordered_component};
use {rtdb_storage_encoding::{byte_reader::Reader, field::array as take}, rtdb_value::error::{Anomaly, Result}};
use sha2::{Digest, Sha256};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use crate::section_layout as layout;
use rtdb_scalar::big_endian;

use super::moved_entry::{self, EntryStamps, Stamp};
use super::{derive_step, version::VersionId};
use blocks::BLOCK as SUMMARY_BLOCK_ENTRIES;
use selection::{Edit, Mark, Net, Pair, Selection, Slice, Window};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod blocks;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod clock;
pub mod front;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_order;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_rows;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod run_read;
pub mod part;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_w35_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_w50_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection;

pub use clock::clock_at_valid_boundary;
pub use key::SectionKey;

/// The signed entries one write derives, by section: a key with no entry is still present for every index of every
/// typed table the write writes, so the segment its rows go to holds a section for each.
pub type IndexDelta = BTreeMap<SectionKey, Vec<SignedEntry>>;

/// Whether an entry asserts or retracts its version's entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Sign {
    Minus,
    Plus,
}

/// The additive summary of a set of entries: rows, a length (a text document's token count, or a term's frequency)
/// and one unscaled sum per measure. A stored entry uses the 128-bit contribution type.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Summary {
    pub rows: i64,
    pub length: i64,
    pub sums: Vec<i128>,
}

/// Wide arithmetic holds the sum of any addressable number of stored contributions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WideSummary {
    pub rows: i128,
    pub length: i128,
    pub sums: Vec<Coefficient>,
}

impl Summary {
    pub fn widen(&self) -> WideSummary {
        WideSummary {
            rows: i128::from(self.rows),
            length: i128::from(self.length),
            sums: self.sums.iter().copied().map(coefficient::widen).collect(),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    sign is Plus ==> out == value as int,
    sign is Minus ==> out == -(value as int),
))]
fn signed_count(value: i64, sign: Sign) -> i128 {
    match sign {
        Sign::Plus => value as i128,
        Sign::Minus => -(value as i128),
    }
}

/// A count in a section or prefix sums at most usize::MAX signed i64 contributions.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    requires i128::MIN <= (total as int) + (delta as int) <= i128::MAX,
    ensures out == (total as int) + (delta as int),
))]
fn add_count(total: i128, delta: i128) -> i128 { total + delta }

impl WideSummary {
    /// Recover full-width contributions without narrowing through a stored entry.
    pub fn from_le_sums(rows: i128, length: i128, sums: Vec<[u8; 32]>) -> Self {
        Self { rows, length, sums: sums.into_iter().map(Coefficient::from_le_bytes).collect() }
    }

    /// The summary of no entries, with `sums` summed columns.
    pub fn zero(sums: usize) -> Self { Self { rows: 0, length: 0, sums: vec![Coefficient::default(); sums] } }

    pub fn add(&self, other: &Self) -> Self {
        let width = self.sums.len().max(other.sums.len());
        let at = |sums: &[Coefficient], index: usize| sums.get(index).copied().unwrap_or_default();
        Self {
            rows: self.rows + other.rows,
            length: self.length + other.length,
            sums: (0..width).map(|index| coefficient::add(at(&self.sums, index), at(&other.sums, index))).collect(),
        }
    }

    /// Missing measures are zero. Only a wider contribution needs more storage.
    fn add_values(&mut self, rows: i128, length: i128, mut sums: impl ExactSizeIterator<Item = Coefficient>) {
        self.rows = add_count(self.rows, rows);
        self.length = add_count(self.length, length);
        for value in &mut self.sums {
            let Some(next) = sums.next() else { return };
            *value = coefficient::add(*value, next);
        }
        if sums.len() != 0 {
            self.sums.reserve_exact(sums.len());
            self.sums.extend(sums);
        }
    }

    fn add_stored(&mut self, summary: &Summary, sign: Sign) {
        let sums = summary.sums.iter().copied().map(coefficient::widen).map(|value| match sign {
            Sign::Plus => value,
            Sign::Minus => coefficient::negate(value),
        });
        self.add_values(signed_count(summary.rows, sign), signed_count(summary.length, sign), sums);
    }

    pub fn add_expiry(&self, other: &Self) -> rtdb_value::error::Result<Self> {
        let invalid = || rtdb_value::error::Anomaly::from_code(crate::errors::CORRUPT_SECTION,
            "An expiry summary changes measure width or exceeds the admitted row count");
        // An expiry carry can be persisted in an existing signed-64-bit checkpoint slot.
        let rows = section_step::add_expiry_rows(self.sums.len(), other.sums.len(), self.rows, other.rows).ok_or_else(invalid)?;
        Ok(Self { rows, length: 0, sums: self.sums.iter().zip(&other.sums).map(|(left, right)| coefficient::add(*left, *right)).collect() })
    }

    pub fn negate(&self) -> Self {
        Self {
            rows: -self.rows,
            length: -self.length,
            sums: self.sums.iter().copied().map(coefficient::negate).collect(),
        }
    }
}

impl std::ops::AddAssign<&WideSummary> for WideSummary {
    fn add_assign(&mut self, other: &Self) {
        self.add_values(other.rows, other.length, other.sums.iter().copied());
    }
}

/// One signed entry: its key, the version it derives from, the commit position and system time that wrote it, its sign,
/// the payload the scan checks (filter fields and the kind's residual input), and its summary contribution.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SignedEntry {
    pub key: Vec<u8>,
    pub version: VersionId,
    pub at: u64,
    pub time: i64,
    pub sign: Sign,
    pub payload: Vec<u8>,
    pub summary: Summary,
}

impl SignedEntry {
    /// The entry’s valid slice and expiration time, when it carries temporal bounds.
    pub fn temporal_bounds(&self) -> Option<(ValidSlice, i64)> { temporal_bounds(self) }

    /// The entry's contribution to a summary: its summary, negated for a retraction.
    pub fn signed_summary(&self) -> WideSummary {
        let mut total = WideSummary::default();
        total.add_stored(&self.summary, self.sign);
        total
    }

    fn stamps(&self) -> EntryStamps {
        EntryStamps {
            written: Stamp { position: self.at, time: self.time },
            version: Stamp { position: self.version.version, time: self.version.system_from },
        }
    }

    /// Whether the record at `old` wrote this entry, so that [`Self::restamp`] can move it. `sliced` says that the section keeps
    /// the version and the valid slice in its keys.
    pub fn carries(&self, old: Stamp, sliced: bool) -> bool {
        moved_entry::moved(self.stamps(), old, old).is_some()
            && (!section_step::restamp_needs_key_replace(sliced, self.version.version, old.position)
                || moved_entry::holds_version(&self.key, &self.version.to_bytes()))
    }

    /// Moves this entry from the record at `old` to the one at `new`, as the derivation gives it there. `false` where it does
    /// not carry `old` ([`Self::carries`]); it is unchanged then.
    #[must_use]
    pub fn restamp(&mut self, old: Stamp, new: Stamp, sliced: bool) -> bool {
        let Some(EntryStamps { written, version: Stamp { position: version, time: system_from } }) =
            moved_entry::moved(self.stamps(), old, new) else { return false };
        let moved = VersionId { version, system_from, ..self.version };
        if section_step::restamp_needs_key_replace(sliced, self.version.version, old.position)
            && !moved_entry::replace_version(&mut self.key, &self.version.to_bytes(), &moved.to_bytes())
        {
            return false;
        }
        (self.at, self.time, self.version) = (written.position, written.time, moved);
        true
    }

    fn order(&self) -> (&[u8], VersionId, u64, Sign) { (&self.key, self.version, self.at, self.sign) }
}

impl crate::zone_map::SectionZoneMap {
    /// Summarizes every one of `entries`, which are in key order, under `zone_map_salt`.
    pub fn from_entries(entries: &[SignedEntry], zone_map_salt: &[u8; 32]) -> Self {
        Self::from_keys(entries.iter().map(|entry| {
            let slice = entry.temporal_bounds().map(|(slice, _)| crate::zone_map::interval(slice.from, slice.to));
            (entry.key.as_slice(), slice)
        }), zone_map_salt)
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl crate::zone_map::SectionZoneMap {
    /// Returns `true` iff this section may contain entries matching `scope_mask` and `valid_window`.
    ///
    /// Guarantees zero false negatives.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        ({
            let bounds = match valid_window {
                Some(window) => Some((window.from, window.to)),
                None => None,
            };
            forall|entry: crate::zone_rules::Zoned| self.holds(entry)
                && #[trigger] crate::zone_rules::counts(entry, scope_mask, bounds) ==> out
        }),
    ))]
    pub fn may_match(&self, scope_mask: Option<u64>, valid_window: Option<ValidSlice>) -> bool {
        let bounds = match valid_window {
            Some(window) => Some(crate::zone_map::interval(window.from, window.to)),
            None => None,
        };
        self.may_count(scope_mask, bounds)
    }
}

/// A fixed-width, additive fingerprint of the admitted summary occurrences.
/// The immutable version identifies the write, including its release and unit attachments.
/// Retractions name the original version and subtract its contribution.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ContributorDigest([u8; 32]);

impl ContributorDigest {
    pub fn bytes(self) -> [u8; 32] { self.0 }

    pub fn combine(self, other: Self) -> Self {
        Self(coefficient::add(Coefficient::from_le_bytes(self.0), Coefficient::from_le_bytes(other.0)).to_le_bytes())
    }

    pub fn signed(entry: &SignedEntry) -> Self {
        if entry.summary.rows == 0 { return Self::default(); }
        let place = section_step::digest_place(place_prefix(&entry.key), &entry.key);
        let mut digest = Sha256::new_with_prefix(b"rtdb.index/count-contributor/v1\0");
        digest.update(entry.version.to_bytes());
        if let Some((slice, _)) = entry.temporal_bounds() {
            digest.update([1]);
            digest.update(slice.from.to_be_bytes());
            digest.update(slice.to.to_be_bytes());
        } else {
            digest.update([0]);
        }
        digest.update(place);
        let contribution = Coefficient::from_le_bytes(digest.finalize().into());
        Self(match entry.sign {
            Sign::Plus => contribution,
            Sign::Minus => coefficient::negate(contribution),
        }.to_le_bytes())
    }
}

#[derive(Clone, Debug, Default)]
struct SectionSummary {
    values: WideSummary,
    contributors: ContributorDigest,
}

/// Both prefix tables can borrow the same stored measures and share the occurrence digest.
#[derive(Clone, Copy)]
struct Contribution<'a> {
    entry: &'a SignedEntry,
    digest: ContributorDigest,
}

impl<'a> Contribution<'a> {
    fn of(entry: &'a SignedEntry) -> Self {
        Self { entry, digest: ContributorDigest::signed(entry) }
    }
}

impl SectionSummary {
    fn add(&mut self, delta: Contribution<'_>) {
        self.values.add_stored(&delta.entry.summary, delta.entry.sign);
        self.contributors = self.contributors.combine(delta.digest);
    }
}

/// The range walk admits the same entries and cached prefixes for every requested result.
trait SummarySink {
    fn add_entry(&mut self, entry: &SignedEntry);
    fn add_prefix(&mut self, prefix: &SectionSummary);
}

impl SummarySink for SectionSummary {
    fn add_entry(&mut self, entry: &SignedEntry) { self.add(Contribution::of(entry)); }

    fn add_prefix(&mut self, prefix: &Self) {
        self.values += &prefix.values;
        self.contributors = self.contributors.combine(prefix.contributors);
    }
}

impl SummarySink for WideSummary {
    fn add_entry(&mut self, entry: &SignedEntry) { self.add_stored(&entry.summary, entry.sign); }

    fn add_prefix(&mut self, prefix: &SectionSummary) { *self += &prefix.values; }
}

#[derive(Default)]
struct CountEvidence {
    rows: i128,
    contributors: ContributorDigest,
}

impl SummarySink for CountEvidence {
    fn add_entry(&mut self, entry: &SignedEntry) {
        self.rows = add_count(self.rows, signed_count(entry.summary.rows, entry.sign));
        self.contributors = self.contributors.combine(ContributorDigest::signed(entry));
    }

    fn add_prefix(&mut self, prefix: &SectionSummary) {
        self.rows = add_count(self.rows, prefix.values.rows);
        self.contributors = self.contributors.combine(prefix.contributors);
    }
}

/// The valid-time slice over which a ranked entry asserts or retracts its version.
/// The slice is a key suffix, so compaction can cancel entries only over the same slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct ValidSlice {
    pub from: i64,
    pub to: i64,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl ValidSlice {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(
        ensures final(key)@ == layout::append_slice(old(key)@, big_endian::bytes(self.from as u64), big_endian::bytes(self.to as u64)),
    ))]
    pub fn append(self, key: &mut Vec<u8>) {
        rtdb_storage_encoding::field::put(key, &big_endian::encode(self.from as u64));
        rtdb_storage_encoding::field::put(key, &big_endian::encode(self.to as u64));
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out is Some <==> layout::has_slice(key@.len() as int),
        out matches Some((prefix, slice)) ==> prefix@ == layout::valid_prefix(key@)
            && slice.from == big_endian::value(key@.skip(key@.len() - 16)) as i64
            && slice.to == big_endian::value(key@.skip(key@.len() - 8)) as i64,
    ))]
    pub fn split(key: &[u8]) -> Option<(&[u8], Self)> {
        let end = derive_step::key_end(key.len(), 16)?;
        let (prefix, tail) = key.split_at_checked(end)?;
        let (from, last) = big_endian::split(tail)?;
        let (to, _) = big_endian::split(last)?;
        #[cfg(all(verus_keep_ghost, feature = "verus"))]
        proof! {
            assert(prefix@ =~= key@.take(end as int));
            assert(tail@ =~= key@.skip(end as int));
            assert(last@ =~= key@.skip(key@.len() - 8));
        }
        Some((prefix, Self { from: from as i64, to: to as i64 }))
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out == layout::interval_width(self.from as int, self.to as int),
    ))]
    pub fn width(self) -> i128 { section_step::slice_width(self.from, self.to) }

    /// Exact for a decoded slice and an upper bound for a block's enclosing slice and latest expiry.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out == blocks::shown(self.from as int, self.to as int, window.from as int, window.to as int, now as int, expiry as int),
        out == layout::unexpired_width(self.from as int, self.to as int, window.from as int, window.to as int, now as int, expiry as int),
    ))]
    fn live_width(self, window: Self, now: i64, expiry: i64) -> i128 {
        blocks::live_width(self.from, self.to, window.from, window.to, now, expiry)
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out is Some ==> live_at < out->0,
        forall|at: int| #[trigger] clock::shown_moving(self.from as int, self.to as int, expiry as int, live_at as int, valid_at as int, at)
            == ({
                let instant = layout::moving_instant(live_at as int, valid_at as int, at);
                layout::unexpired_width(self.from as int, self.to as int, instant, instant + 1, at, expiry as int)
            }),
        forall|at: int| clock::before(out, live_at as int, valid_at as int, at) ==>
            #[trigger] clock::shown_moving(self.from as int, self.to as int, expiry as int, live_at as int, valid_at as int, at)
                == clock::shown_moving(self.from as int, self.to as int, expiry as int, live_at as int, valid_at as int, live_at as int),
    ))]
    fn moving_boundary(self, valid_at: i64, live_at: i64, expiry: i64) -> Option<i64> {
        clock::moving_boundary(self.from, self.to, expiry, valid_at, live_at)
    }

    /// The width of this valid slice inside the requested window.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out == layout::overlap_width(self.from as int, self.to as int, window.from as int, window.to as int),
    ))]
    pub fn within(self, window: Self) -> i128 {
        let (from, to) = section_step::slice_within_bounds(self.from, self.to, window.from, window.to);
        Self { from, to }.width()
    }
}

/// The versions a logical erase removed: every entry and every retraction naming one is hidden, at every cut, from the
/// erase on. A retraction is hidden too, because its key discloses the erased version's content.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseMask {
    erased: BTreeSet<VersionId>,
}

impl EraseMask {
    pub fn for_sections(sections: &[Section], hidden: impl Fn(&VersionId) -> bool) -> Self {
        Self::new(sections.iter().flat_map(|section| section.entries().iter().map(|entry| entry.version)).filter(hidden))
    }

    pub fn new(erased: impl IntoIterator<Item = VersionId>) -> Self { Self { erased: erased.into_iter().collect() } }

    pub fn hides(&self, version: &VersionId) -> bool { self.erased.contains(version) }

    /// Adds the versions a later erase removed.
    pub fn extend(&mut self, erased: impl IntoIterator<Item = VersionId>) { self.erased.extend(erased); }

    pub fn is_empty(&self) -> bool { self.erased.is_empty() }
}

#[derive(Debug)]
struct SectionData {
    entries: Vec<SignedEntry>,
    blocks: Vec<EntryBlock>,
    zone_map: OnceLock<([u8; 32], crate::zone_map::SectionZoneMap)>,
    read_bytes: u64,
}

/// An immutable sorted run of signed entries: one segment's section, or a snapshot materialized from a [`HeadSection`].
///
/// Backed by an immutable [`Arc`] so cloning shares entries, lazy [`SummaryBlock`]s, and cached [`crate::zone_map::SectionZoneMap`]s in O(1).
/// A section opened as a [`Section::view`] holds only its window of the shared run, and no reader of it sees an entry outside.
#[derive(Clone, Debug)]
pub struct Section {
    data: Arc<SectionData>,
    window: Range<usize>,
}

impl Default for Section {
    fn default() -> Self {
        static EMPTY: OnceLock<Arc<SectionData>> = OnceLock::new();
        Self {
            data: Arc::clone(EMPTY.get_or_init(|| {
                Arc::new(SectionData {
                    entries: Vec::new(),
                    blocks: Vec::new(),
                    zone_map: OnceLock::new(),
                    read_bytes: 0,
                })
            })),
            window: 0..0,
        }
    }
}

trait EntryOrderKey {
    fn key_parts(&self) -> (&[u8], VersionId, u64, Sign);
}

impl PartialEq for dyn EntryOrderKey + '_ {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}

impl Eq for dyn EntryOrderKey + '_ {}

impl PartialOrd for dyn EntryOrderKey + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

impl Ord for dyn EntryOrderKey + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key_parts().cmp(&other.key_parts())
    }
}

#[derive(Clone, Debug)]
struct OrderedEntry(Arc<SignedEntry>);

impl EntryOrderKey for OrderedEntry {
    fn key_parts(&self) -> (&[u8], VersionId, u64, Sign) { self.0.order() }
}

impl<'a> std::borrow::Borrow<dyn EntryOrderKey + 'a> for OrderedEntry {
    fn borrow(&self) -> &(dyn EntryOrderKey + 'a) { self }
}

impl PartialEq for OrderedEntry {
    fn eq(&self, other: &Self) -> bool { self.0.order() == other.0.order() }
}

impl Eq for OrderedEntry {}

impl PartialOrd for OrderedEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

impl Ord for OrderedEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.0.order().cmp(&other.0.order()) }
}

/// The first possible entry for a key, including a retraction at cut zero.
struct EntryOrderRef<'a>(&'a [u8]);

impl EntryOrderKey for EntryOrderRef<'_> {
    fn key_parts(&self) -> (&[u8], VersionId, u64, Sign) {
        let version = VersionId { iid: [0; 16], system_from: i64::MIN, version: 0, ordinal: 0 };
        (self.0, version, 0, Sign::Minus)
    }
}

/// One live segment's head section of one index: its entries in key order, shared copy-on-write across snapshots.
#[derive(Clone, Debug, Default)]
pub struct HeadSection {
    entries: imbl::OrdSet<OrderedEntry>,
}

impl PartialEq for HeadSection {
    fn eq(&self, other: &Self) -> bool {
        self.entries.ptr_eq(&other.entries) || (self.entries.len() == other.entries.len() && self.entries().eq(other.entries()))
    }
}

impl Eq for HeadSection {}

impl HeadSection {
    /// This section with `delta`, one commit's entries, added incrementally in key order.
    pub fn applied(&self, delta: &[SignedEntry]) -> Self {
        let mut entries = self.entries.clone();
        for entry in delta {
            entries.insert(OrderedEntry(Arc::new(entry.clone())));
        }
        Self { entries }
    }

    /// Adds `delta` in place in key order.
    pub fn apply(&mut self, delta: &[SignedEntry]) {
        for entry in delta {
            self.entries.insert(OrderedEntry(Arc::new(entry.clone())));
        }
    }

    /// Every entry in key order, as an immutable section.
    pub fn section(&self) -> Section { Section::sorted(self.entries.iter().map(|entry| (*entry.0).clone()).collect()) }

    /// Writes the same bytes as [`Section::encode`] directly from the frozen tree.
    pub fn encode(&self) -> Vec<u8> {
        Section::encode_entries(self.entries.iter().map(|entry| entry.0.as_ref()))
    }

    /// The entries whose keys lie in `range`, as an immutable section.
    pub fn within(&self, range: &KeyRange) -> Section {
        Section::sorted(self.entries_in(range).cloned().collect())
    }

    /// The entries whose keys lie in `ranges`, as an immutable section.
    pub fn selecting(&self, ranges: &KeyRanges) -> Section {
        Section::sorted(ranges.iter().flat_map(|range| self.entries_in(range)).cloned().collect())
    }

    /// Every entry in key order.
    pub fn entries(&self) -> impl Iterator<Item = &SignedEntry> { self.entries.iter().map(|entry| entry.0.as_ref()) }

    /// The entries whose keys lie in `range`, in key order.
    pub fn entries_in<'a>(&'a self, range: &KeyRange) -> impl DoubleEndedIterator<Item = &'a SignedEntry> + use<'a> {
        use std::ops::Bound;

        let entries = KeySpan::of(range).is_open().then(|| {
            let start = EntryOrderRef(&range.0);
            let end = EntryOrderRef(&range.1);
            let lower: Bound<&dyn EntryOrderKey> = Bound::Included(&start);
            let upper: Bound<&dyn EntryOrderKey> = if range.1.is_empty() { Bound::Unbounded } else { Bound::Excluded(&end) };
            self.entries.range::<_, dyn EntryOrderKey>((lower, upper))
        });
        entries.into_iter().flatten().map(|entry| entry.0.as_ref())
    }

    /// This section without the entries of versions its flush masks.
    pub fn masking(&self, hides: impl Fn(&VersionId) -> bool) -> Self {
        self.retaining(|entry| !hides(&entry.version))
    }

    /// This section keeping only the entries accepted by `keep`.
    pub fn retaining(&self, mut keep: impl FnMut(&SignedEntry) -> bool) -> Self {
        let mut rest = self.entries.iter();
        let Some(first_removed) = rest.position(|entry| !keep(&entry.0)) else { return self.clone() };
        let prefix = self.entries.iter().take(first_removed);
        let entries = prefix.chain(rest.filter(|entry| keep(&entry.0))).cloned().collect();
        Self { entries }
    }

    pub fn len(&self) -> usize { self.entries.len() }

    pub fn is_empty(&self) -> bool { self.entries.is_empty() }
}

impl PartialEq for Section {
    fn eq(&self, other: &Self) -> bool {
        (Arc::ptr_eq(&self.data, &other.data) && self.window == other.window) || self.entries() == other.entries()
    }
}

impl Eq for Section {}

fn entry_read_bytes(entry: &SignedEntry) -> usize {
    let sums = entry.summary.sums.capacity().saturating_mul(std::mem::size_of::<i128>() + 2 * std::mem::size_of::<Coefficient>());
    let prefixes = 2 * std::mem::size_of::<(u64, SectionSummary)>() + std::mem::size_of::<(ValidSlice, i64, CutSummary)>();
    entry.key.capacity()
        .saturating_add(entry.payload.capacity())
        .saturating_add(sums)
        .saturating_add(prefixes)
        .saturating_add(4 * std::mem::size_of::<VersionId>())
}

fn entries_read_bytes(entries: &[SignedEntry], entries_cap: usize, blocks_cap: usize) -> u64 {
    let structures = entries_cap.saturating_mul(std::mem::size_of::<SignedEntry>())
        .saturating_add(blocks_cap.saturating_mul(std::mem::size_of::<EntryBlock>()));
    entries.iter().fold(structures, |bytes, entry| bytes.saturating_add(entry_read_bytes(entry))) as u64
}

impl Section {
    pub fn new(mut entries: Vec<SignedEntry>) -> Self {
        entries.sort_by(|left, right| left.order().cmp(&right.order()));
        Self::sorted(entries)
    }

    fn sorted(entries: Vec<SignedEntry>) -> Self {
        if entries.is_empty() {
            return Self::default();
        }
        let blocks: Vec<EntryBlock> =
            entries.chunks(SUMMARY_BLOCK_ENTRIES).map(EntryBlock::new).collect();
        let read_bytes = entries_read_bytes(&entries, entries.capacity(), blocks.capacity());
        let window = 0..entries.len();
        Self {
            data: Arc::new(SectionData {
                entries,
                blocks,
                zone_map: OnceLock::new(),
                read_bytes,
            }),
            window,
        }
    }

    fn holds_whole_run(&self) -> bool { self.window == (0..self.data.entries.len()) }

    pub fn entries(&self) -> &[SignedEntry] { self.run(self.window.clone()) }

    #[allow(clippy::indexing_slicing, reason = "Every range is cut inside the window of a run that never changes.")]
    fn run(&self, range: Range<usize>) -> &[SignedEntry] { &self.data.entries[range] }

    #[allow(clippy::indexing_slicing, reason = "`blocks::covering` names only blocks that hold an entry of a range of the run.")]
    fn block(&self, index: usize) -> &EntryBlock { &self.data.blocks[index] }

    pub fn into_entries(self) -> Vec<SignedEntry> {
        if !self.holds_whole_run() { return self.entries().to_vec(); }
        match Arc::try_unwrap(self.data) {
            Ok(data) => data.entries,
            Err(shared) => shared.entries.clone(),
        }
    }

    pub fn is_empty(&self) -> bool { self.window.is_empty() }

    /// Compact salted place/label bitset and valid-time zone map for O(1) section pruning.
    ///
    /// Lazily computed once per immutable run and reused across reads with the same salt.
    /// A view answers with its whole run's map, which covers every entry of the view and so prunes it only soundly.
    pub fn zone_map(&self, zone_map_salt: &[u8; 32]) -> crate::zone_map::SectionZoneMap {
        let compute = || crate::zone_map::SectionZoneMap::from_entries(&self.data.entries, zone_map_salt);
        let (cached_salt, cached) = self.data.zone_map.get_or_init(|| (*zone_map_salt, compute()));
        if cached_salt == zone_map_salt { *cached } else { compute() }
    }

    /// The entry allocation and space for its lazy summaries when the section is held by a reader.
    /// A view counts its own entries; the owner of the shared run holds the charge for the rest.
    pub fn read_bytes(&self) -> u64 {
        if self.holds_whole_run() { return self.data.read_bytes; }
        let entries = self.entries();
        if entries.is_empty() { return 0; }
        entries_read_bytes(entries, entries.len(), entries.len().div_ceil(SUMMARY_BLOCK_ENTRIES))
    }

    /// The entries whose keys lie in `range`, as a section of their own that retains no other entry.
    pub fn within(&self, range: &KeyRange) -> Section {
        let slice = self.indexes_in_range(range);
        if slice == (0..self.data.entries.len()) {
            return self.clone();
        }
        Self::sorted(self.run(slice).to_vec())
    }

    /// The entries whose keys lie in `ranges`, as a section of their own that retains no other entry.
    pub fn selecting(&self, ranges: &KeyRanges) -> Section {
        match ranges.only() {
            Some(range) => self.within(range),
            None => Self::sorted(ranges.iter().flat_map(|range| self.in_range(range)).cloned().collect()),
        }
    }

    /// The entries whose keys lie in `range`, sharing this run's storage, summaries and zone map.
    /// The view keeps the whole run allocated, so its holder must also hold the run's own charge.
    pub fn view(&self, range: &KeyRange) -> Section {
        Self { data: Arc::clone(&self.data), window: self.indexes_in_range(range) }
    }

    /// This section without the entries `keep` refuses, as an erase rewrites a segment's section.
    pub fn retaining(&self, mut keep: impl FnMut(&SignedEntry) -> bool) -> Section {
        Self::sorted(self.entries().iter().filter(|entry| keep(entry)).cloned().collect())
    }

    /// The stored form of this section, which [`Section::decode`] reads back: a format tag, the entry count, each entry
    /// in order, then the restart directory.
    pub fn encode(&self) -> Vec<u8> { Self::encode_entries(self.entries().iter()) }

    fn encode_entries<'a>(entries: impl ExactSizeIterator<Item = &'a SignedEntry>) -> Vec<u8> {
        let mut out = Vec::with_capacity(ENTRIES_START + FIXED_ENTRY_BYTES * entries.len() + size_of::<u64>());
        out.extend_from_slice(SECTION_FORMAT);
        out.extend_from_slice(&(entries.len() as u64).to_be_bytes());
        let mut previous: &[u8] = &[];
        let mut block = BlockWriter::default();
        let mut restarts = RestartPlan::default();
        let mut directory = Vec::with_capacity(entries.len().div_ceil(RESTART_INTERVAL));
        for (index, entry) in entries.enumerate() {
            let continuing = block.frame.continuing(&entry.key);
            let restart = restarts.restarts(index, continuing);
            if restart { directory.push((index as u64, out.len() as u64)); }
            let shared = section_step::encoded_shared_prefix(restart, shared_prefix(previous, &entry.key));
            encode_entry(entry, shared, continuing, &mut block, &mut out);
            previous = &entry.key;
        }
        encode_directory(&directory, &mut out);
        out
    }

    /// Reads a stored section back, refusing `rtdb.index/corrupt-section` for bytes [`Section::encode`] did not write:
    /// another format tag, a truncated or trailing entry, entries out of order or a restart directory that disagrees
    /// with the entries.
    pub fn decode(bytes: &[u8]) -> Result<Section> {
        Self::decode_charging(bytes, |_| Ok(()))
    }

    /// The caller already holds the stored bytes. Charge each omitted prefix before expanding it.
    pub fn decode_charging(bytes: &[u8], charge: impl FnMut(u64) -> Result<()>) -> Result<Section> {
        Self::decode_range(bytes, None, charge)
    }

    /// The entries whose keys lie in `ranges`. Each range is sought by itself, so what lies between two of them is neither
    /// kept nor checked, beyond the block that a range starts in.
    pub fn decode_ranges(bytes: &[u8], ranges: &KeyRanges, mut charge: impl FnMut(u64) -> Result<()>) -> Result<Section> {
        let (count, restarts) = Self::directory(bytes)?;
        let mut entries = Vec::new();
        for range in ranges {
            let (rest, restarts) = restarts.opening(bytes, restarts.seek(bytes, &range.0)?)?;
            Self::decode_run(rest, &restarts, count, Some(range), &mut entries, &mut charge)?;
        }
        Ok(Self::sorted(entries))
    }

    /// Without a range, validate the complete sealed stream and its restart directory.
    /// With a range, seek to the last restart whose key lies strictly below the range start, decode forward and stop
    /// at the first key at or past the range end: only the directory and the visited entries are validated, and only
    /// selected payloads and summaries are expanded.
    /// Callers that can change keys (fork clipping) must decode without a range and select after that transformation.
    fn decode_range(bytes: &[u8], range: Option<&KeyRange>, mut charge: impl FnMut(u64) -> Result<()>) -> Result<Section> {
        let (count, restarts) = Self::directory(bytes)?;
        let slot = match range {
            Some((lo, _)) => restarts.seek(bytes, lo)?,
            None => 0,
        };
        let (rest, restarts) = restarts.opening(bytes, slot)?;
        let mut entries = Vec::new();
        Self::decode_run(rest, &restarts, count, range, &mut entries, &mut charge)?;
        Ok(Self::sorted(entries))
    }

    /// The number of entries and the checked restart directory.
    fn directory(bytes: &[u8]) -> Result<(u64, Restarts<'_>)> {
        let mut rest = bytes.strip_prefix(SECTION_FORMAT.as_slice()).ok_or_else(|| corrupt("An index section has another format"))?;
        let count = u64::from_be_bytes(take_entry::<8>(&mut rest)?);
        Ok((count, Restarts::read(bytes, count)?))
    }

    /// Appends the entries of `range` in `rest` to `entries`, whose keys all lie below it. `rest` holds the entries from the
    /// first of `restarts` to `restarts.end`, and `count` entries of the section stand before that end.
    fn decode_run(
        rest: &[u8], restarts: &Restarts<'_>, count: u64, range: Option<&KeyRange>, entries: &mut Vec<SignedEntry>,
        charge: &mut impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let read = Self::read_stored_run::<run_read::EntryBody>(rest, restarts, count, range, charge)?
            .into_iter().map(SignedEntry::from);
        // The first run keeps its allocation.
        if entries.is_empty() { *entries = read.collect(); } else { entries.extend(read); }
        Ok(())
    }

    fn read_stored_run<B: run_read::ReadBody>(
        rest: &[u8], restarts: &Restarts<'_>, count: u64, range: Option<&KeyRange>, charge: &mut impl FnMut(u64) -> Result<()>,
    ) -> Result<Vec<run_read::Read<B>>> {
        // A count from disk is a sizing hint only for a complete run whose fixed fields can fit.
        let room = (rest.len() / FIXED_ENTRY_BYTES).min(isize::MAX as usize / size_of::<run_read::Read<B>>());
        let (lo, hi, whole) = run_read::run_bounds(range);
        let capacity = run_read::run_capacity(whole, count, room);
        let run = run_read::Run { bytes: rest, end: restarts.end, count, whole, capacity };
        let mut stored = StoredRun { restarts, block: BlockReader::default(), plan: RestartPlan::default(), charge };
        run_read::read_run(&mut stored, run, restarts.record(0), lo, hi, MAX_PREFIX)
    }

    /// The entries whose keys lie in `range`: entries are sorted by key, so they are one run.
    pub fn in_range(&self, range: &KeyRange) -> &[SignedEntry] { self.run(self.indexes_in_range(range)) }

    /// Positions in the shared run, confined to this section's window.
    fn indexes_in_range(&self, range: &KeyRange) -> Range<usize> {
        let held = self.entries();
        let starts = KeySpan::new(&range.0, &[]);
        let (first, past) = key_run::run(held, |entry| !starts.holds(&entry.key), |entry| KeySpan::of(range).reaches(&entry.key));
        self.window.start + first..self.window.start + past
    }

    fn is_sliced(&self, range: &KeyRange) -> bool {
        let span = self.indexes_in_range(range);
        let (from, to) = blocks::covering(span.start, span.end);
        (from..to).all(|index| self.block(index).sliced || {
            let clip = blocks::clip(index, span.start, span.end, self.data.entries.len());
            self.run(clip.first..clip.past).iter().all(|entry| temporal_bounds(entry).is_some())
        })
    }

    /// Clip to the view before yielding either end of a run. A whole-block exclusion
    /// also excludes any fragment of that block, including a partial key group.
    fn candidates<'a>(&'a self, range: &KeyRange, cut: u64, selection: Selection) -> impl DoubleEndedIterator<Item = &'a SignedEntry> + use<'a> {
        let span = self.indexes_in_range(range);
        let (from, to) = blocks::covering(span.start, span.end);
        (from..to).filter(move |&i| selection.may_meet(cut, &self.block(i).reach)).flat_map(move |i| {
            let clip = blocks::clip(i, span.start, span.end, self.data.entries.len());
            self.run(clip.first..clip.past)
        })
    }

    fn summarize(&self, range: &KeyRange, read: &IndexRead<'_>, window: Option<(ValidSlice, i64)>, total: &mut impl SummarySink) {
        let range = self.indexes_in_range(range);
        let selection = selection::summary_selection(window.map(|(slice, now)| (slice.into(), now)));
        let (from, to) = blocks::covering(range.start, range.end);
        for index in from..to {
            if !selection.may_meet(read.cut, &self.block(index).reach) { continue; }
            let clip = blocks::clip(index, range.start, range.end, self.data.entries.len());
            let entries = self.run(clip.first..clip.past);
            if read.can_sum_block(clip.whole, selection, entries) {
                let block = self.block(index).summary.get_or_init(|| SummaryBlock::new(entries));
                block.add_at(read.cut, window, total);
            } else {
                read.add_selected(selection, entries, total);
            }
        }
    }

    /// Merges sections in key order (compaction). An assertion and its retraction cancel only where both were written
    /// at or before `horizon`, the system time below which no reader takes a cut; above it both stay, so every retained
    /// cut reads as before. A version asserted or retracted twice is a fault.
    pub fn merge(sections: impl IntoIterator<Item = Section>, horizon: i64) -> Result<Section> {
        let together = |a: &SignedEntry, b: &SignedEntry| section_step::same_run(a.key == b.key, a.version == b.version);
        let mut sections = sections.into_iter().filter(|section| !section.is_empty()).peekable();
        let Some(first) = sections.next() else { return Ok(Self::default()) };
        // A whole sorted run without adjacent matches has no pair to judge and no outside entries to retain.
        if sections.peek().is_none() && first.holds_whole_run()
            && first.entries().array_windows::<2>().all(|[a, b]| !together(a, b))
        {
            return Ok(first);
        }
        let runs = std::iter::once(first).chain(sections).map(|section| section.into_entries().into_iter());
        let mut entries = MergedRuns::new(runs, ScanDirection::Forward).peekable();
        let mut kept = Vec::new();
        while let Some(first) = entries.next() {
            let same_version = |entry: &SignedEntry| together(entry, &first);
            let Some(second) = entries.next_if(same_version) else {
                kept.push(first);
                continue;
            };
            let more = entries.peek().is_some_and(same_version);
            merge_pair(&mut kept, first, second, more, horizon)?;
        }
        Ok(Self::sorted(kept))
    }
}

fn merge_pair(kept: &mut Vec<SignedEntry>, first: SignedEntry, second: SignedEntry, more: bool, horizon: i64) -> Result<()> {
    let mark = |entry: &SignedEntry| Mark { asserts: entry.sign == Sign::Plus, time: entry.time };
    match selection::pair(mark(&first), mark(&second), more, horizon) {
        Pair::Twice => return Err(Anomaly::from_code(
            crate::errors::DUPLICATE_INDEX_ENTRY, "An index version was asserted or retracted twice")),
        Pair::Kept => kept.extend([first, second]),
        Pair::Dropped => {}
    }
    Ok(())
}

/// Signed prefix sums by commit position, including all signs written by a commit before publishing its prefix.
#[derive(Clone, Debug, Default)]
struct CutSummary(Vec<(u64, SectionSummary)>);

impl CutSummary {
    fn from_deltas(mut deltas: Vec<(u64, Contribution<'_>)>) -> Self {
        deltas.sort_unstable_by_key(|(at, _)| *at);
        let ends = blocks::prefixes(&deltas);
        let mut total = SectionSummary::default();
        let mut taken = 0;
        let mut rest = deltas.iter();
        Self(ends.into_iter().map(|(at, end)| {
            for (_, delta) in rest.by_ref().take(end - taken) { total.add(*delta); }
            taken = end;
            (at, if end == deltas.len() { std::mem::take(&mut total) } else { total.clone() })
        }).collect())
    }

    fn add_at(&self, cut: u64, total: &mut impl SummarySink) {
        let end = blocks::standing(&self.0, cut);
        if let Some((_, standing)) = end.checked_sub(1).and_then(|last| self.0.get(last)) {
            total.add_prefix(standing);
        }
    }
}

/// Immutable extrema include both signs. A zero signed total would not suffice:
/// a retraction and an unrelated replacement can cancel in the total alone.
#[derive(Debug)]
struct EntryBlock {
    reach: blocks::Reach,
    /// Every entry has temporal bounds.
    sliced: bool,
    summary: OnceLock<SummaryBlock>,
}

impl EntryBlock {
    fn new(entries: &[SignedEntry]) -> Self {
        let mut sliced = true;
        let reach = entries.iter().fold(blocks::Reach::nothing(), |reach, entry| {
            let edit = edit(entry, true);
            sliced &= edit.slice.is_some();
            selection::taking(reach, edit)
        });
        Self { reach, sliced, summary: OnceLock::new() }
    }
}

/// A contiguous key block. Temporal prefixes are grouped by their exact valid slice and expiry, so a query can
/// select summaries using the same overlap test for assertions and their retractions.
#[derive(Clone, Debug)]
struct SummaryBlock {
    all: CutSummary,
    temporal: TemporalPrefixes,
}

#[derive(Clone, Debug)]
enum TemporalPrefixes {
    /// Every entry has these bounds, so its prefix is the whole block's.
    Uniform(ValidSlice, i64),
    ByBounds(Vec<(ValidSlice, i64, CutSummary)>),
}

impl SummaryBlock {
    fn new(entries: &[SignedEntry]) -> Self {
        let mut all = Vec::with_capacity(entries.len());
        let mut temporal: BTreeMap<_, Vec<_>> = BTreeMap::new();
        let mut common = None;
        for entry in entries {
            let delta = (entry.at, Contribution::of(entry));
            let bounds = temporal_bounds(entry);
            if all.is_empty() { common = bounds; }
            if bounds != common && let Some(previous) = common.take() {
                temporal.insert(previous, all.clone());
            }
            if common.is_none() && let Some(bounds) = bounds {
                temporal.entry(bounds).or_default().push(delta);
            }
            all.push(delta);
        }
        let temporal = match common {
            Some((slice, expiry)) => TemporalPrefixes::Uniform(slice, expiry),
            None => TemporalPrefixes::ByBounds(temporal.into_iter().map(|((slice, expiry), deltas)| {
                (slice, expiry, CutSummary::from_deltas(deltas))
            }).collect()),
        };
        Self { all: CutSummary::from_deltas(all), temporal }
    }

    fn add_at(&self, cut: u64, window: Option<(ValidSlice, i64)>, total: &mut impl SummarySink) {
        let Some((window, now)) = window else { return self.all.add_at(cut, total); };
        match &self.temporal {
            TemporalPrefixes::Uniform(slice, expiry) => {
                if slice.live_width(window, now, *expiry) > 0 { self.all.add_at(cut, total); }
            }
            TemporalPrefixes::ByBounds(groups) => {
                for (slice, expiry, summary) in groups {
                    if slice.from >= window.to { break; }
                    if slice.live_width(window, now, *expiry) > 0 { summary.add_at(cut, total); }
                }
            }
        }
    }
}

/// The tag every stored section starts with.
const SECTION_FORMAT: &[u8; 8] = b"rtdbix\x00\x05";

// Two tags, the key and sum widths, the version and four fixed-width numbers.
const FIXED_ENTRY_BYTES: usize = 2 + 2 * size_of::<u32>() + VersionId::ENCODED + 4 * size_of::<u64>();

// The sign byte leaves seven bits. Keep expansion below the fixed bytes per entry
// even for arbitrarily long, identical keys. No prefix crosses a sealed section.
const MAX_PREFIX: usize = 80;

fn shared_prefix(previous: &[u8], key: &[u8]) -> usize {
    let limit = MAX_PREFIX.min(previous.len()).min(key.len());
    let (left, left_tail) = previous.split_at(limit).0.as_chunks::<8>();
    let (right, right_tail) = key.split_at(limit).0.as_chunks::<8>();
    for (i, (a, b)) in left.iter().zip(right).enumerate() {
        // The first differing byte is the least significant nonzero byte on every host.
        let different = u64::from_le_bytes(*a) ^ u64::from_le_bytes(*b);
        if different != 0 { return i * 8 + different.trailing_zeros() as usize / 8; }
    }
    left.len() * 8 + left_tail.iter().zip(right_tail).take_while(|(a, b)| a == b).count()
}

/// Where the entries start: after the format tag and the entry count.
const ENTRIES_START: usize = SECTION_FORMAT.len() + size_of::<u64>();

/// A restart opens at the first payload block boundary at least this many entries after the previous restart.
const RESTART_INTERVAL: usize = 32;

/// The tag bit of a payload delta against the preceding slot of its block rather than the block's literal anchor.
const PREVIOUS: u8 = 0x80;

/// Which entries are restarts: the first, then the first payload block boundary at least [`RESTART_INTERVAL`]
/// entries after the previous restart. A restart stores its whole key and a literal payload, so decoding can begin
/// there with no predecessor.
#[derive(Default)]
struct RestartPlan {
    last: Option<usize>,
}

impl RestartPlan {
    fn restarts(&mut self, index: usize, continuing: bool) -> bool {
        let (has_last, last) = match self.last {
            Some(last) => (true, last),
            None => (false, 0),
        };
        let restart = section_step::restart_fires(has_last, last, index, continuing, RESTART_INTERVAL);
        if restart { self.last = Some(index); }
        restart
    }
}

fn encode_entry<'a>(entry: &'a SignedEntry, shared: usize, continuing: bool, block: &mut BlockWriter<'a>, out: &mut Vec<u8>) {
    out.push(section_step::entry_header_byte(shared, entry.sign == Sign::Plus));
    let (_, suffix) = entry.key.split_at(shared);
    out.extend_from_slice(&(suffix.len() as u32).to_be_bytes());
    out.extend_from_slice(suffix);
    entry.version.encode(out);
    out.extend_from_slice(&entry.at.to_be_bytes());
    out.extend_from_slice(&entry.time.to_be_bytes());
    block.write(continuing, &entry.payload, out);
    out.extend_from_slice(&entry.summary.rows.to_be_bytes());
    out.extend_from_slice(&entry.summary.length.to_be_bytes());
    out.extend_from_slice(&(entry.summary.sums.len() as u32).to_be_bytes());
    for sum in &entry.summary.sums { out.extend_from_slice(&sum.to_be_bytes()); }
}

fn encode_directory(directory: &[(u64, u64)], out: &mut Vec<u8>) {
    for (index, offset) in directory {
        out.extend_from_slice(&index.to_be_bytes());
        out.extend_from_slice(&offset.to_be_bytes());
    }
    out.extend_from_slice(&(directory.len() as u64).to_be_bytes());
}

/// The restart directory a section ends with: one `(entry index, byte offset)` pair per restart, then their count.
/// The directory holds no keys: a restart's entry stores its whole key, which a seek reads in place.
struct Restarts<'a> {
    table: &'a [u8],
    /// Where the entries end and the directory begins.
    end: usize,
}

impl<'a> Restarts<'a> {
    const RECORD: usize = 2 * size_of::<u64>();

    /// Read and check the directory: the first restart is the first entry, and indexes and offsets increase
    /// strictly inside the entries.
    fn read(bytes: &'a [u8], count: u64) -> Result<Self> {
        let (body, restarts) = bytes.split_last_chunk::<{ size_of::<u64>() }>().filter(|(body, _)| body.len() >= ENTRIES_START)
            .ok_or_else(|| corrupt("An index section ends before its restart directory"))?;
        let restarts = u64::from_be_bytes(*restarts);
        let end = section_step::restart_table_end(body.len(), restarts, Self::RECORD, ENTRIES_START)
            .ok_or_else(|| corrupt("An index section's restart directory exceeds the section"))?;
        let (entries, table) = body.split_at_checked(end)
            .ok_or_else(|| corrupt("An index section's restart directory exceeds the section"))?;
        let directory = Self { table, end: entries.len() };
        let (has_first, first_index, first_offset) = match directory.record(0) {
            Some((index, offset)) => (true, index, offset),
            None => (false, 0, 0),
        };
        if !section_step::restart_header_valid(count, restarts, has_first, first_index, first_offset, ENTRIES_START) {
            return Err(corrupt("An index section's first restart is not its first entry"));
        }
        directory.in_order(count)?;
        Ok(directory)
    }

    /// Refuses indexes and offsets that do not increase strictly inside the `count` entries.
    fn in_order(&self, count: u64) -> Result<()> {
        let mut previous: Option<(u64, usize)> = None;
        let mut slot = 0;
        while let Some((index, offset)) = self.record(slot) {
            let (has_prev, prev_index, prev_offset) = match previous {
                Some((i, o)) => (true, i, o),
                None => (false, 0, 0),
            };
            if !section_step::restart_entry_in_order(index, offset, count, ENTRIES_START, self.end, has_prev, prev_index, prev_offset) {
                return Err(corrupt("An index section's restart directory is out of order"));
            }
            previous = Some((index, offset));
            slot += 1;
        }
        Ok(())
    }

    /// The entries from the restart in `slot` on, and the restarts from there on.
    fn opening(&self, bytes: &'a [u8], slot: usize) -> Result<(&'a [u8], Self)> {
        let offset = self.record(slot).map_or(ENTRIES_START, |(_, offset)| offset);
        let exceeds = || corrupt("An index section's restart directory exceeds the section");
        let rest = bytes.get(offset..self.end).ok_or_else(exceeds)?;
        let table = slot.checked_mul(Self::RECORD).and_then(|from| self.table.get(from..)).ok_or_else(exceeds)?;
        Ok((rest, Self { table, end: self.end }))
    }

    fn len(&self) -> usize { self.table.len() / Self::RECORD }

    /// The entry index and byte offset of the restart in `slot`, if the directory has one.
    fn record(&self, slot: usize) -> Option<(u64, usize)> {
        let mut record = self.table.get(slot.checked_mul(Self::RECORD)?..)?;
        let index = u64::from_be_bytes(take(&mut record)?);
        let offset = u64::from_be_bytes(take(&mut record)?);
        Some((index, usize::try_from(offset).unwrap_or(usize::MAX)))
    }

    /// The whole key a restart's entry stores.
    fn key(&self, bytes: &'a [u8], slot: usize) -> Result<&'a [u8]> {
        let (_, offset) = self.record(slot).ok_or_else(|| corrupt("An index restart is missing"))?;
        let mut rest = bytes.get(offset..self.end).ok_or_else(|| corrupt("An index restart is missing"))?;
        let [header] = take_entry::<1>(&mut rest)?;
        if !section_step::restart_key_header_valid(header) { return Err(corrupt("An index restart does not start its entry")); }
        take_bytes(&mut rest)
    }

    /// The last restart whose key lies strictly below `lo`, or the first. Every entry before it has a key at or
    /// below its key, so none of them can lie in a range starting at `lo`.
    fn seek(&self, bytes: &'a [u8], lo: &[u8]) -> Result<usize> {
        key_run::seek(self.len(), |slot| self.key(bytes, slot), lo)
    }
}

/// The stored section that the entries of a run are read from.
struct StoredRun<'r, 'a, C> {
    restarts: &'r Restarts<'r>,
    block: BlockReader<'a>,
    plan: RestartPlan,
    charge: &'r mut C,
}

impl<'a, C: FnMut(u64) -> Result<()>> run_read::Stored<'a> for StoredRun<'_, 'a, C> {
    type Refusal = Anomaly;

    fn restart(&self, slot: usize) -> Option<(u64, usize)> { self.restarts.record(slot) }

    fn continuing(&mut self, key: &[u8]) -> bool { self.block.frame.continuing(key) }

    fn planned(&mut self, index: u64, continuing: bool) -> bool {
        self.plan.restarts(usize::try_from(index).unwrap_or(usize::MAX), continuing)
    }

    fn charge(&mut self, bytes: usize) -> Result<()> { (self.charge)(bytes as u64) }

    fn payload(&mut self, continuing: bool, rest: &'a [u8], selected: bool) -> Result<(usize, Vec<u8>)> {
        let mut left = rest;
        let payload = self.block.read(continuing, &mut left, selected, self.charge)?;
        Ok((rest.len() - left.len(), payload))
    }

    fn damage(&self, what: &'static str) -> Anomaly { corrupt(what) }
}

impl From<run_read::Read<run_read::EntryBody>> for SignedEntry {
    fn from(read: run_read::Read<run_read::EntryBody>) -> Self {
        let run_read::Read { key, body } = read;
        let run_read::EntryBody { tail, time, payload, rows, length, sums } = body;
        let run_read::Tail { iid, system_from, version, ordinal, at, plus } = tail;
        SignedEntry {
            key, version: VersionId { iid, system_from, version, ordinal }, at, time,
            sign: if plus { Sign::Plus } else { Sign::Minus }, payload, summary: Summary { rows, length, sums },
        }
    }
}

/// The key up to the end of its place, where the key has a place.
fn place_prefix(key: &[u8]) -> Option<&[u8]> { consumed(key, skip_ordered_component(key)?) }

/// The payload block an entry belongs to. A block opens at a place boundary or after 32 entries of one place.
/// Unframed keys stand alone. A block never crosses a restart or a sealed section.
#[derive(Default)]
struct BlockFrame {
    place: Vec<u8>,
    remaining: u8,
}

impl BlockFrame {
    fn continuing(&mut self, key: &[u8]) -> bool {
        let matches_place = !self.place.is_empty() && key.starts_with(&self.place);
        let place = (!matches_place).then(|| place_prefix(key)).flatten();
        let (cont, next_remaining) = section_step::block_frame_next(self.remaining, matches_place, matches_place || place.is_some());
        self.remaining = next_remaining;
        if let Some(place) = place {
            self.place.clear();
            self.place.extend_from_slice(place);
        }
        cont
    }
}

/// The bytes of `payload` that differ from `base`, as a bit per byte, and the stored size of that delta, when both
/// have one width of at most 64 bytes and the delta is shorter than a literal.
fn change_mask(payload: &[u8], base: &[u8]) -> Option<(u64, usize)> {
    let mut mask = 0_u64;
    if payload.len() == base.len() && payload.len() <= 64 {
        for (i, (value, base)) in payload.iter().zip(base).enumerate() {
            if value != base { mask |= 1 << i; }
        }
    }
    let size = section_step::delta_size_fits(payload.len(), base.len(), mask.count_ones() as usize)?;
    Some((mask, size))
}

/// Writes each payload of a block as the shortest of a literal, a delta against the block's literal anchor and a
/// delta against the preceding slot. Ties prefer the anchor, then the preceding slot.
#[derive(Default)]
struct BlockWriter<'a> {
    frame: BlockFrame,
    anchor: &'a [u8],
    previous: &'a [u8],
}

impl<'a> BlockWriter<'a> {
    fn write(&mut self, continuing: bool, payload: &'a [u8], out: &mut Vec<u8>) {
        let previous = self.previous;
        self.previous = payload;
        if !continuing {
            self.anchor = payload;
            return write_literal_payload(payload, out);
        }
        let anchor = change_mask(payload, self.anchor);
        // A mask with no changes is already as short as any delta of this width.
        let prior = if matches!(anchor, Some((0, _))) || std::ptr::eq(self.anchor, previous) {
            None
        } else {
            change_mask(payload, previous)
        };
        match section_step::delta_plan(anchor, prior) {
            None => write_literal_payload(payload, out),
            Some((prior, mask)) => write_delta_payload(if prior { PREVIOUS } else { 0 }, mask, payload, out),
        }
    }
}

fn write_literal_payload(payload: &[u8], out: &mut Vec<u8>) {
    out.push(0);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
}

#[allow(clippy::indexing_slicing, reason = "`change_mask` admits a payload of 1 to 64 bytes and sets a bit only for one of them.")]
fn write_delta_payload(base: u8, mut mask: u64, payload: &[u8], out: &mut Vec<u8>) {
    let bytes = payload.len().div_ceil(8);
    out.push(base | bytes as u8);
    out.extend_from_slice(&mask.to_le_bytes()[..bytes]);
    while mask != 0 {
        out.push(payload[mask.trailing_zeros() as usize]);
        mask &= mask - 1;
    }
}

/// The preceding slot of a block as the reader holds it: a literal borrowed from the section or a reconstructed
/// delta of at most 64 bytes.
#[derive(Clone, Copy)]
enum Slot<'a> {
    Literal(&'a [u8]),
    Rebuilt([u8; 64], usize),
}

impl Default for Slot<'_> {
    fn default() -> Self { Self::Literal(&[]) }
}

impl Slot<'_> {
    #[allow(clippy::indexing_slicing, reason = "The reader rebuilds a slot of at most 64 bytes.")]
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Literal(bytes) => bytes,
            Self::Rebuilt(bytes, width) => &bytes[..*width],
        }
    }
}

/// Reads the payloads [`BlockWriter`] wrote. Every slot is reconstructed into fixed scratch, since the next slot
/// may refer to it, but only a selected slot is copied out and charged.
#[derive(Default)]
struct BlockReader<'a> {
    frame: BlockFrame,
    anchor: &'a [u8],
    previous: Slot<'a>,
}

impl<'a> BlockReader<'a> {
    fn read(&mut self, continuing: bool, rest: &mut &'a [u8], selected: bool, charge: &mut impl FnMut(u64) -> Result<()>) -> Result<Vec<u8>> {
        let [tag] = take_entry::<1>(rest)?;
        let (base, bytes) = match section_step::classify_payload_tag(tag, continuing) {
            section_step::PayloadTag::Literal => return self.read_literal(continuing, rest, selected),
            section_step::PayloadTag::DeltaAnchor(bytes) => (self.anchor, usize::from(bytes)),
            section_step::PayloadTag::DeltaPrevious(bytes) => (self.previous.bytes(), usize::from(bytes)),
            section_step::PayloadTag::Invalid => return Err(corrupt("Invalid section payload reference")),
        };
        let (rebuilt, width, changes) = read_delta_payload(base, bytes, rest)?;
        self.previous = Slot::Rebuilt(rebuilt, width);
        finalize_rebuilt_payload(&rebuilt, width, changes, selected, charge)
    }

    fn read_literal(&mut self, continuing: bool, rest: &mut &'a [u8], selected: bool) -> Result<Vec<u8>> {
        let literal = take_bytes(rest)?;
        if !continuing { self.anchor = literal; }
        self.previous = Slot::Literal(literal);
        Ok(if selected { literal.to_vec() } else { Vec::new() })
    }
}

#[allow(clippy::indexing_slicing, reason = "The width is at most 64 bytes, its bitmap at most 8, and no mask bit lies at or past the width.")]
fn read_delta_payload(base: &[u8], bytes: usize, rest: &mut &[u8]) -> Result<([u8; 64], usize, usize)> {
    let width = base.len();
    if !section_step::delta_header_valid(width, bytes) {
        return Err(corrupt("Invalid section payload reference"));
    }
    let mut bits = [0; 8];
    let (bitmap, tail) = rest.split_at_checked(bytes).ok_or_else(|| corrupt("Truncated payload mask"))?;
    bits[..bytes].copy_from_slice(bitmap);
    let mask = u64::from_le_bytes(bits);
    let changes = mask.count_ones() as usize;
    let high_bits_zero = section_step::within_width(mask, width);
    if !section_step::delta_mask_valid(width, bytes, high_bits_zero, changes) {
        return Err(corrupt("Invalid section payload mask"));
    }
    let (values, tail) = tail.split_at_checked(changes).ok_or_else(|| corrupt("Truncated payload delta"))?;
    *rest = tail;
    Ok((rebuild_delta(base, mask, values), width, changes))
}

fn rebuild_delta(base: &[u8], mut mask: u64, values: &[u8]) -> [u8; 64] {
    let mut rebuilt = [0; 64];
    for (dst, src) in rebuilt.iter_mut().zip(base) { *dst = *src; }
    for value in values {
        if let Some(dst) = rebuilt.get_mut(mask.trailing_zeros() as usize) { *dst = *value; }
        mask &= mask - 1;
    }
    rebuilt
}

#[allow(clippy::indexing_slicing, reason = "The caller validated width <= 64.")]
fn finalize_rebuilt_payload(
    rebuilt: &[u8; 64], width: usize, changes: usize, selected: bool, charge: &mut impl FnMut(u64) -> Result<()>,
) -> Result<Vec<u8>> {
    if !selected { return Ok(Vec::new()); }
    charge((width - changes) as u64)?;
    Ok(rebuilt[..width].to_vec())
}

fn corrupt(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::CORRUPT_SECTION, message) }

fn take_entry<const N: usize>(rest: &mut &[u8]) -> Result<[u8; N]> {
    take(rest).ok_or_else(|| corrupt("An index section ends inside an entry"))
}

fn take_bytes<'a>(rest: &mut &'a [u8]) -> Result<&'a [u8]> {
    let mut input = Reader::new(*rest);
    let field = input.prefixed32_be(usize::MAX).map_err(|_| corrupt("An index section ends inside an entry"))?;
    *rest = input.left();
    Ok(field)
}

/// Optional O(1) section-level zone-map pruning filter attached to an [`IndexRead`].
#[derive(Clone, Copy)]
struct ZoneMapFilter<'a> {
    maps: &'a [crate::zone_map::SectionZoneMap],
    scope_mask: Option<u64>,
    valid_window: Option<ValidSlice>,
}

/// One read of an index at a cut: every section of every level and the head section, the cut, and the erase mask.
/// Coverage is exact: the sections hold every version visible at the cut, so there is no tail to scan and nothing to
/// decline.
#[derive(Clone, Copy)]
pub struct IndexRead<'a> {
    sections: &'a [Section],
    cut: u64,
    mask: &'a EraseMask,
    admitted: Option<&'a BTreeSet<VersionId>>,
    zone_filter: Option<ZoneMapFilter<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanDirection {
    Forward,
    Reverse,
}

/// One run's unread entries, with the next entry ordered first in the read's direction.
struct Run<I: Iterator> {
    head: I::Item,
    rest: I,
    direction: ScanDirection,
}

impl<I: DoubleEndedIterator> Run<I> {
    fn new(mut rest: I, direction: ScanDirection) -> Option<Self> {
        let head = Self::pull(&mut rest, direction)?;
        Some(Self { head, rest, direction })
    }

    fn pull(rest: &mut I, direction: ScanDirection) -> Option<I::Item> {
        match direction {
            ScanDirection::Forward => rest.next(),
            ScanDirection::Reverse => rest.next_back(),
        }
    }
}

impl<I: Iterator<Item: Borrow<SignedEntry>>> Ord for Run<I> {
    fn cmp(&self, other: &Self) -> Ordering {
        let left = self.head.borrow().order();
        let right = other.head.borrow().order();
        match (self.direction, other.direction) {
            (ScanDirection::Forward, ScanDirection::Forward) => right.cmp(&left),
            (ScanDirection::Reverse, ScanDirection::Reverse) => left.cmp(&right),
            (ScanDirection::Forward, ScanDirection::Reverse) => Ordering::Less,
            (ScanDirection::Reverse, ScanDirection::Forward) => Ordering::Greater,
        }
    }
}

impl<I: Iterator<Item: Borrow<SignedEntry>>> PartialOrd for Run<I> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl<I: Iterator<Item: Borrow<SignedEntry>>> PartialEq for Run<I> {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}

impl<I: Iterator<Item: Borrow<SignedEntry>>> Eq for Run<I> {}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    out <==> priority == Ordering::Greater,
))]
fn changes_lead(priority: Ordering) -> bool {
    match priority {
        Ordering::Greater => true,
        Ordering::Equal | Ordering::Less => false,
    }
}

struct MergedRuns<I: Iterator> {
    first: Option<Run<I>>,
    others: BinaryHeap<Run<I>>,
}

impl<I: DoubleEndedIterator<Item: Borrow<SignedEntry>>> MergedRuns<I> {
    fn new(runs: impl IntoIterator<Item = I>, direction: ScanDirection) -> Self {
        let mut runs = runs.into_iter().filter_map(|run| Run::new(run, direction));
        let Some(mut first) = runs.next() else { return Self { first: None, others: BinaryHeap::new() }; };
        let mut others = runs.collect();
        Self::order(&mut first, &mut others);
        Self { first: Some(first), others }
    }

    /// Keep the leading run out of the heap. Only a change of lead needs a sift.
    fn order(first: &mut Run<I>, others: &mut BinaryHeap<Run<I>>) {
        if let Some(mut next) = others.peek_mut()
            && changes_lead((*next).cmp(first))
        {
            std::mem::swap(first, &mut *next);
        }
    }
}

impl<I: DoubleEndedIterator<Item: Borrow<SignedEntry>>> Iterator for MergedRuns<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let first = self.first.as_mut()?;
        match Run::pull(&mut first.rest, first.direction) {
            Some(next) => {
                let head = std::mem::replace(&mut first.head, next);
                Self::order(first, &mut self.others);
                Some(head)
            }
            None => std::mem::replace(&mut self.first, self.others.pop()).map(|run| run.head),
        }
    }
}

impl<'a> IndexRead<'a> {
    pub fn new(sections: &'a [Section], cut: u64, mask: &'a EraseMask) -> Self {
        Self { sections, cut, mask, admitted: None, zone_filter: None }
    }

    /// Attaches per-section [`crate::zone_map::SectionZoneMap`] summaries for sound O(1) section pruning.
    ///
    /// A section is skipped only when its zone map proves zero assertions or retractions in that section
    /// can match `scope_mask` and `valid_window`.
    pub fn with_zone_maps(
        self,
        maps: &'a [crate::zone_map::SectionZoneMap],
        scope_mask: Option<u64>,
        valid_window: Option<ValidSlice>,
    ) -> Self {
        Self {
            zone_filter: Some(ZoneMapFilter { maps, scope_mask, valid_window }),
            ..self
        }
    }

    /// Returns `(sections_considered, sections_pruned)` under the attached zone-map filter.
    pub fn zone_map_counts(&self) -> (usize, usize) {
        let considered = self.sections.len();
        let kept = self.active_sections().count();
        (considered, considered.saturating_sub(kept))
    }

    /// Returns the underlying sections backing this read.
    pub fn sections(&self) -> &'a [Section] {
        self.sections
    }

    fn section_matches(&self, index: usize) -> bool {
        match self.zone_filter {
            Some(filter) => filter
                .maps
                .get(index)
                .is_none_or(|map| map.may_match(filter.scope_mask, filter.valid_window)),
            None => true,
        }
    }

    fn active_sections<'read>(&'read self) -> impl Iterator<Item = &'a Section> + use<'a, 'read> {
        self.sections
            .iter()
            .enumerate()
            .filter(move |(idx, _)| self.section_matches(*idx))
            .map(|(_, section)| section)
    }

    /// Whether every entry in `range` names the valid time it holds over. A scan by valid time would pass over one that does
    /// not, and leave its version out of the answer.
    pub fn is_sliced(&self, range: &KeyRange) -> bool {
        self.sections.iter().all(|section| section.is_sliced(range))
    }

    /// Restrict a held historical section view to an earlier inclusive version.
    pub fn through(&self, cut: u64) -> Self {
        Self { cut: self.cut.min(cut), ..*self }
    }

    /// Applies to assertions and retractions alike, before any statistics are computed.
    pub fn with_admitted_versions(self, admitted: Option<&'a BTreeSet<VersionId>>) -> Self {
        Self { admitted, ..self }
    }

    // Only selected occurrences can disqualify a whole block. Never cache a reader's admission.
    fn can_sum_block(&self, whole: bool, selection: Selection, entries: &[SignedEntry]) -> bool {
        use section_w50_step::BlockUse;
        match section_w50_step::block_use(whole, self.mask.is_empty(), self.admitted.is_none()) {
            BlockUse::Entries => false,
            BlockUse::Sum => true,
            BlockUse::Check => {
                let selected = |entry: &SignedEntry| weight(selection, self.cut, entry) > 0;
                entries.iter().all(|entry| !selected(entry) || self.admits_version(entry))
            }
        }
    }

    fn add_selected(&self, selection: Selection, entries: &[SignedEntry], total: &mut impl SummarySink) {
        for entry in entries {
            if weight(selection, self.cut, entry) > 0 && self.admits_version(entry) {
                total.add_entry(entry);
            }
        }
    }

    fn counted(&self, entry: &SignedEntry) -> bool { self.amount(Selection::All, entry) > 0 }

    /// What an entry adds to this read, before its sign.
    fn amount(&self, selection: Selection, entry: &SignedEntry) -> i128 {
        let weight = weight(selection, self.cut, entry);
        section_step::entry_amount(weight, weight > 0 && self.admits_version(entry))
    }

    fn admits_version(&self, entry: &SignedEntry) -> bool {
        let (has_admitted, in_admitted) = match self.admitted {
            Some(admitted) => (true, admitted.contains(&entry.version)),
            None => (false, false),
        };
        section_step::version_admitted(self.mask.hides(&entry.version), has_admitted, in_admitted)
    }

    /// Signed writes after the admitted basis up to this cut, with version admission and erase masks applied.
    /// Consumers assemble all entries of a commit before matching, and take lifecycle invalidations from the ordered
    /// history alongside the sections. This streams entries by section and key.
    pub fn signed_writes<'read>(
        &'read self, range: &'read KeyRange, after: u64,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        let selection = Selection::Writes { after };
        self.active_sections().flat_map(move |section| section.candidates(range, self.cut, selection))
            .filter(move |entry| self.amount(selection, entry) > 0)
    }

    /// Pulls visible entries from the range in the requested direction, netting each key and version as it arrives.
    pub fn entries<'read>(
        &'read self, range: &KeyRange, direction: ScanDirection,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        self.entries_by(range, direction, |key| key, Selection::All)
    }

    /// The ranked entries live at the cut and valid in `window`. The time slice follows the version in the key,
    /// so the merge nets all slices of that version in one group, including partial retractions.
    pub fn scan_valid<'read>(
        &'read self, range: &KeyRange, window: ValidSlice, now: i64,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        self.entries_valid(range, ScanDirection::Forward, window, now)
    }

    /// The live slices in `window`, netting each exact slice independently.
    pub fn scan_valid_slices<'read>(
        &'read self, range: &KeyRange, window: ValidSlice, now: i64,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        self.entries_valid_slices(range, ScanDirection::Forward, window, now)
    }

    /// The live slices in `window`, netting each exact slice independently in either scan direction.
    pub fn entries_valid_slices<'read>(
        &'read self, range: &KeyRange, direction: ScanDirection, window: ValidSlice, now: i64,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        self.entries_by(range, direction, |key| key, Selection::Valid { window: window.into(), now })
    }

    /// Short-circuits at the first live, non-erased, non-expired entry in `range`.
    pub fn exists(&self, range: &KeyRange, temporal: Option<(ValidSlice, i64)>) -> bool {
        self.exists_matching(range, ScanDirection::Forward, temporal, |_| true)
    }

    /// Short-circuits at the first live, non-erased, non-expired entry in `range` satisfying `predicate`.
    pub fn exists_matching(
        &self,
        range: &KeyRange,
        direction: ScanDirection,
        temporal: Option<(ValidSlice, i64)>,
        mut predicate: impl FnMut(&SignedEntry) -> bool,
    ) -> bool {
        match temporal {
            Some((window, now)) => self.entries_valid_slices(range, direction, window, now).any(|entry| predicate(entry)),
            None => self.entries(range, direction).any(|entry| predicate(entry)),
        }
    }

    /// The first clock boundary that can change the total without a new commit. It may be early and never late
    /// (spec/read.allium `UnchangedMeansTheSameAnswer`).
    pub fn total_boundary(&self, range: &KeyRange, window: ValidSlice, live_at: i64, moving: bool) -> Option<i64> {
        if !moving {
            return self.scan_valid(range, window, live_at).filter_map(temporal_bounds)
                .map(|(_, expiry)| clock::expiry_boundary(expiry)).fold(None, clock::earliest);
        }
        self.active_sections().flat_map(|section| section.candidates(range, self.cut, Selection::All))
            .filter(|entry| self.counted(entry))
            .filter_map(temporal_bounds)
            .map(|(slice, expiry)| slice.moving_boundary(window.from, live_at, expiry))
            .fold(None, clock::earliest)
    }

    /// Produces each live version once, in either index direction.
    pub fn entries_valid<'read>(
        &'read self, range: &KeyRange, direction: ScanDirection, window: ValidSlice, now: i64,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        self.entries_by(range, direction, valid_key, Selection::Valid { window: window.into(), now })
    }

    /// Produces each version visible during both requested windows, up to the captured cut.
    ///
    /// A version's valid-time coverage can only shrink after its original assertion.
    /// Its first possible instant in the system window therefore suffices, even if later writes split or end its valid
    /// slices. Entries from every section must be netted at that instant before the version can qualify.
    pub fn entries_bitemporal<'read>(
        &'read self,
        range: &KeyRange,
        direction: ScanDirection,
        bounds: rtdb_value::time::TemporalBounds,
        now: i64,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        let valid = Window { from: bounds.valid_time.lower().0, to: bounds.valid_time.upper().0 };
        let system = Window { from: bounds.system_time.lower().0, to: bounds.system_time.upper().0 };
        self.entries_by(range, direction, valid_key, Selection::Bitemporal { window: valid, now, system })
    }

    fn entries_by<'read>(
        &'read self, range: &KeyRange, direction: ScanDirection, key_of: fn(&[u8]) -> &[u8], selection: Selection,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        let runs = self.active_sections().map(|section| section.candidates(range, self.cut, selection));
        let mut entries = MergedRuns::new(runs, direction).peekable();
        let same_version = move |left: &SignedEntry, right: &SignedEntry| {
            section_step::same_run(key_of(&left.key) == key_of(&right.key), left.version == right.version)
        };
        std::iter::from_fn(move || {
            while let Some(first) = entries.next() {
                let mut next = Some(first);
                let mut net = Net::nothing();
                while let Some(entry) = next {
                    net = net.with(self.amount(selection, entry), entry.sign == Sign::Plus, entry);
                    next = entries.next_if(|entry| same_version(first, entry));
                }
                if let Some(entry) = net.standing() { return Some(entry); }
            }
            None
        })
    }

    /// The visible entries in ascending key order.
    pub fn scan(&self, range: &KeyRange) -> Vec<&'a SignedEntry> {
        self.entries(range, ScanDirection::Forward).collect()
    }

    /// The next key with signed contributions at the cut, used to identify a prefix to summarize.
    /// Retracted entries may name the prefix; only the summary decides its admitted count.
    pub fn first_counted_key(&self, range: &KeyRange) -> Option<&'a [u8]> {
        self.active_sections().filter_map(|section| {
            section.candidates(range, self.cut, Selection::All).find(|entry| self.counted(entry))
        }).map(|entry| entry.key.as_slice()).min()
    }

    /// The exact summary of the entries in `range` visible at the cut: the sum of every counted entry's signed
    /// contribution, with no netting needed.
    pub fn summary(&self, range: &KeyRange, sums: usize) -> WideSummary {
        self.summarize_into(range, None, WideSummary::zero(sums))
    }

    /// Exact signed totals for ranked entries at the same system cut and valid instant as `scan_valid`.
    pub fn summary_valid(&self, range: &KeyRange, window: ValidSlice, now: i64) -> WideSummary {
        if section_w35_step::sums_answer(window.width()) {
            return self.summary_slices(range, window, now, 0);
        }
        let mut total = WideSummary::default();
        for entry in self.scan_valid(range, window, now) { total.add_stored(&entry.summary, Sign::Plus); }
        total
    }

    /// Totals whose retractions name the whole asserted slice.
    /// At any valid window a retraction removes exactly the contribution of the slice it names.
    pub fn summary_slices(&self, range: &KeyRange, window: ValidSlice, now: i64, sums: usize) -> WideSummary {
        self.summarize_into(range, Some((window, now)), WideSummary::zero(sums))
    }

    /// Fold the signed slices of all requested ranges into one value at this cut.
    pub fn summary_slice_ranges(&self, ranges: &[KeyRange], window: ValidSlice, now: i64, sums: usize) -> WideSummary {
        ranges.iter().fold(WideSummary::zero(sums), |total, range| self.summarize_into(range, Some((window, now)), total))
    }

    /// Count and contributor evidence use the same cut, validity and erase admission.
    pub fn count(&self, range: &KeyRange, window: Option<(ValidSlice, i64)>) -> (i128, ContributorDigest) {
        let total = self.summarize_into(range, window, CountEvidence::default());
        (total.rows, total.contributors)
    }

    /// The value and occurrences from a single admitted signed fold.
    pub fn summary_evidence(&self, range: &KeyRange, window: Option<(ValidSlice, i64)>, sums: usize) -> (WideSummary, ContributorDigest) {
        self.add_summary_evidence(range, window, (WideSummary::zero(sums), ContributorDigest::default()))
    }

    /// Add this range to the same wide totals and signed occurrence digest as the preceding ranges.
    pub fn add_summary_evidence(
        &self, range: &KeyRange, window: Option<(ValidSlice, i64)>, (values, contributors): (WideSummary, ContributorDigest),
    ) -> (WideSummary, ContributorDigest) {
        let total = self.summarize_into(range, window, SectionSummary { values, contributors });
        (total.values, total.contributors)
    }

    fn summarize_into<T: SummarySink>(&self, range: &KeyRange, window: Option<(ValidSlice, i64)>, mut total: T) -> T {
        for section in self.active_sections() {
            section.summarize(range, self, window, &mut total);
        }
        total
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    out@ == layout::valid_prefix(key@),
))]
fn valid_key(key: &[u8]) -> &[u8] {
    match ValidSlice::split(key) {
        Some((prefix, _)) => prefix,
        None => key,
    }
}

impl From<ValidSlice> for Window {
    fn from(slice: ValidSlice) -> Self { Self { from: slice.from, to: slice.to } }
}

/// What a read asks of an entry. The slice is decoded only for a read that asks for it.
fn edit(entry: &SignedEntry, sliced: bool) -> Edit {
    let bounds = if sliced { temporal_bounds(entry) } else { None };
    Edit {
        at: entry.at, system_from: entry.version.system_from, time: entry.time,
        slice: bounds.map(|(slice, expiry)| Slice { from: slice.from, to: slice.to, expiry }),
    }
}

fn weight(selection: Selection, cut: u64, entry: &SignedEntry) -> i128 {
    selection.weight(cut, edit(entry, selection.reads_slices()))
}

fn temporal_bounds(entry: &SignedEntry) -> Option<(ValidSlice, i64)> {
    let (key, slice) = ValidSlice::split(&entry.key)?;
    let version = VersionId::decode(key.last_chunk::<{ VersionId::ENCODED }>()?);
    let expiry = i64::from_be_bytes(*entry.payload.last_chunk::<8>()?);
    (version == entry.version).then_some((slice, expiry))
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::index_key::prefix_range;

    use super::*;

    #[test]
    fn a_sliced_key_preserves_the_prefix_and_big_endian_version_and_times() {
        let id = VersionId {
            iid: *b"0123456789abcdef", system_from: -2, version: 0x0102_0304_0506_0708, ordinal: u64::MAX,
        };
        let slice = ValidSlice { from: i64::MIN, to: i64::MAX };
        let mut key = b"row".to_vec();
        let mut expected = key.clone();
        expected.extend_from_slice(&id.iid);
        expected.extend_from_slice(&id.system_from.to_be_bytes());
        expected.extend_from_slice(&id.version.to_be_bytes());
        expected.extend_from_slice(&id.ordinal.to_be_bytes());
        id.encode(&mut key);
        assert_eq!(key, expected);
        assert_eq!(VersionId::decode(&id.to_bytes()), id);

        slice.append(&mut key);
        assert_eq!(ValidSlice::split(&key), Some((expected.as_slice(), slice)));
        expected.extend_from_slice(&slice.from.to_be_bytes());
        expected.extend_from_slice(&slice.to.to_be_bytes());
        assert_eq!(key, expected);
        assert_eq!(sliced_entry_key(&key), Some(b"row".as_slice()));
        assert_eq!(ValidSlice::split(&[0; 15]), None);
        assert_eq!(sliced_entry_key(&[0; 55]), None);
        assert_eq!(sliced_entry_key(&[0; 56]), Some(b"".as_slice()));
    }

    fn entry(key: &[u8], version: u8, at: u64, sign: Sign, rows_sum: i128) -> SignedEntry {
        SignedEntry {
            key: key.to_vec(), version: VersionId { iid: [version; 16], system_from: i64::from(version), version: 0, ordinal: 0 }, at,
            time: i64::try_from(at).unwrap_or(i64::MAX) * 10, sign, payload: Vec::new(),
            summary: Summary { rows: 1, length: 0, sums: vec![rows_sum] },
        }
    }

    fn read<'a>(sections: &'a [Section], cut: u64, mask: &'a EraseMask) -> IndexRead<'a> { IndexRead::new(sections, cut, mask) }

    #[test]
    fn selected_keys_keep_their_own_signed_body_across_payload_deltas() {
        let section = Section::new((0..40u8).map(|id| {
            let sign = if id % 2 == 0 { Sign::Plus } else { Sign::Minus };
            let mut item = entry(&[b'a', 0, 1, id / 2], id, u64::from(id), sign, -i128::from(id));
            item.payload = vec![3; 63];
            item.payload.push(id);
            item.summary.sums.extend([i128::MIN, i128::MAX]);
            item.summary.length = i64::from(id);
            item
        }).collect());
        let bytes = section.encode();
        assert_eq!(Section::decode(&bytes).unwrap(), section);
        let range = (vec![b'a', 0, 1, 3], vec![b'a', 0, 1, 19]);
        let selected = Section::decode_ranges(&bytes, &KeyRanges::from(&range), |_| Ok(())).unwrap();
        assert_eq!(selected.entries(), section.in_range(&range));
        assert_eq!(selected.entries().len(), 32);
    }

    #[test]
    fn whole_runs_and_measure_vectors_reserve_only_their_stored_widths() {
        let section = Section::new((0..129u8).map(|id| {
            let mut item = entry(&[id], id, 1, Sign::Plus, 0);
            item.summary.sums = (0..id % 11).map(|n| i128::MIN + i128::from(n)).collect();
            item
        }).collect());
        let mut bytes = section.encode();
        let decoded = Section::decode(&bytes).unwrap();
        assert_eq!(decoded, section);
        assert_eq!(decoded.data.entries.capacity(), 129);
        for item in decoded.entries() {
            assert_eq!(item.summary.sums.capacity(), item.summary.sums.len());
        }
        let range = (vec![70], vec![71]);
        let selected = Section::decode_ranges(&bytes, &KeyRanges::from(&range), |_| Ok(())).unwrap();
        assert_eq!(selected.entries(), section.in_range(&range));
        assert!(selected.data.entries.capacity() < section.entries().len());
        bytes[SECTION_FORMAT.len()..ENTRIES_START].copy_from_slice(&u64::MAX.to_be_bytes());
        assert_eq!(Section::decode(&bytes).unwrap_err().code, crate::errors::CORRUPT_SECTION);
    }

    #[test]
    fn a_contributor_digest_distinguishes_transaction_versions_at_the_same_system_time() {
        let first = entry(b"a", 1, 5, Sign::Plus, 10);
        let mut second = first.clone();
        second.version.version += 1;
        assert_ne!(ContributorDigest::signed(&first), ContributorDigest::signed(&second));

        let retraction = SignedEntry { sign: Sign::Minus, at: 6, ..first.clone() };
        assert_eq!(
            ContributorDigest::signed(&first).combine(ContributorDigest::signed(&retraction)),
            ContributorDigest::default(),
        );
    }

    #[test]
    fn a_superseded_version_is_visible_before_its_retraction_and_hidden_from_it() {
        let older = Section::new(vec![entry(b"a1", 1, 5, Sign::Plus, 10)]);
        let newer = Section::new(vec![entry(b"a1", 1, 9, Sign::Minus, 10), entry(b"a2", 2, 9, Sign::Plus, 3)]);
        let sections = [older, newer];
        let mask = EraseMask::default();
        let all = prefix_range(b"a".to_vec());
        assert_eq!(read(&sections, 6, &mask).scan(&all).len(), 1);
        assert_eq!(read(&sections, 9, &mask).scan(&all).iter().map(|entry| entry.key.clone()).collect::<Vec<_>>(), [b"a2".to_vec()]);
        assert_eq!(read(&sections, 6, &mask).summary(&all, 1), Summary { rows: 1, length: 0, sums: vec![10] }.widen());
        assert_eq!(read(&sections, 9, &mask).summary(&all, 1), Summary { rows: 1, length: 0, sums: vec![3] }.widen());
    }

    #[test]
    fn equal_run_heads_keep_the_current_leader_in_both_directions() {
        let first = entry(b"x", 1, 1, Sign::Plus, 7);
        let tied = entry(b"x", 1, 1, Sign::Plus, 9);
        for direction in [ScanDirection::Forward, ScanDirection::Reverse] {
            let runs = [std::iter::once(&first), std::iter::once(&tied)];
            let mut merged = MergedRuns::new(runs, direction);
            assert_eq!(merged.next(), Some(&first));
            assert_eq!(merged.next(), Some(&tied));
        }
    }

    #[test]
    fn a_single_nonempty_range_needs_no_heap_and_multiple_runs_match_the_full_order() {
        let empty = Section::default();
        let single = Section::new(vec![entry(b"x", 1, 2, Sign::Minus, 7), entry(b"x", 1, 1, Sign::Plus, 7)]);
        for direction in [ScanDirection::Forward, ScanDirection::Reverse] {
            let runs = [&empty, &single, &empty].into_iter().map(|section| section.entries().iter());
            let mut merged = MergedRuns::new(runs, direction);
            assert_eq!(merged.others.capacity(), 0);
            assert_eq!(merged.by_ref().count(), 2);
            assert!(merged.next().is_none());
            assert_eq!(merged.others.capacity(), 0);
        }

        let mut sections = Vec::new();
        for lane in 0..11u8 {
            let mut items: Vec<_> = (0..lane * 2).map(|key| {
                let sign = if lane % 2 == 0 { Sign::Plus } else { Sign::Minus };
                entry(&[key / 2], lane / 2, u64::from(key % 2), sign, 0)
            }).collect();
            items.push(entry(&[100 + lane], lane, 7, Sign::Plus, 1));
            sections.push(Section::new(items));
        }
        let mut ordered: Vec<_> = sections.iter().flat_map(Section::entries).collect();
        ordered.sort_by(|left, right| left.order().cmp(&right.order()));
        for direction in [ScanDirection::Forward, ScanDirection::Reverse] {
            if direction == ScanDirection::Reverse { ordered.reverse(); }
            let borrowed = sections.iter().map(|section| section.entries().iter());
            assert!(MergedRuns::new(borrowed, direction).eq(ordered.iter().copied()));
            let owned = sections.iter().map(|section| section.entries().to_vec().into_iter());
            assert!(MergedRuns::new(owned, direction).eq(ordered.iter().map(|entry| (**entry).clone())));
        }
    }

    #[test]
    fn a_section_merge_streams_visible_keys_in_either_direction() {
        let sections = [
            Section::new(vec![
                entry(b"a0", 1, 1, Sign::Plus, 0), entry(b"a1", 2, 1, Sign::Plus, 0),
                entry(b"a3", 3, 1, Sign::Plus, 0), entry(b"b", 4, 1, Sign::Plus, 0),
            ]),
            Section::new(vec![
                entry(b"a0", 1, 2, Sign::Minus, 0), entry(b"a2", 5, 2, Sign::Plus, 0),
                entry(b"a3", 7, 4, Sign::Plus, 0),
            ]),
            Section::new(vec![
                entry(b"a1", 2, 4, Sign::Minus, 0), entry(b"a3", 3, 4, Sign::Minus, 0),
            ]),
        ];
        let mask = EraseMask::new([VersionId { iid: [5; 16], system_from: 5, version: 0, ordinal: 0 }]);
        let range = prefix_range(b"a".to_vec());
        let historical = read(&sections, 3, &mask);
        assert_eq!(historical.entries(&range, ScanDirection::Forward)
            .map(|hit| hit.key.as_slice()).collect::<Vec<_>>(), [b"a1", b"a3"]);
        assert_eq!(historical.entries(&range, ScanDirection::Reverse)
            .map(|hit| hit.key.as_slice()).collect::<Vec<_>>(), [b"a3", b"a1"]);
        let latest = read(&sections, 4, &mask);
        assert_eq!(latest.entries(&range, ScanDirection::Reverse).map(|hit| hit.version.iid).collect::<Vec<_>>(), [[7; 16]]);
    }

    #[test]
    fn an_erase_mask_hides_a_versions_entries_and_retractions_so_summaries_stay_exact() {
        let sections = [Section::new(vec![
            entry(b"a1", 1, 5, Sign::Plus, 10), entry(b"a1", 1, 9, Sign::Minus, 10), entry(b"a2", 2, 9, Sign::Plus, 3),
        ])];
        let mask = EraseMask::new([VersionId { iid: [2; 16], system_from: 2, version: 0, ordinal: 0 }]);
        let all = prefix_range(b"a".to_vec());
        assert!(read(&sections, 9, &mask).scan(&all).is_empty());
        assert_eq!(read(&sections, 9, &mask).summary(&all, 1), WideSummary::zero(1));
        let erased_first = EraseMask::new([VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 }]);
        assert_eq!(read(&sections, 6, &erased_first).summary(&all, 1), WideSummary::zero(1));
    }

    #[test]
    fn candidate_blocks_skip_only_impossible_signed_inputs_in_both_directions() {
        let window = ValidSlice { from: 4, to: 5 };
        let selection = Selection::Valid { window: window.into(), now: 7 };
        let posting = |key: u8, at, slice: ValidSlice, expiry: i64| {
            let mut item = entry(&[key], key, at, Sign::Plus, 0);
            item.version.encode(&mut item.key);
            slice.append(&mut item.key);
            item.payload = expiry.to_be_bytes().to_vec();
            item
        };
        let mut items = Vec::new();
        for group in 0..4 {
            for id in 0..SUMMARY_BLOCK_ENTRIES {
                let mut item = match group {
                    0 => posting(0, 3, window, 8),
                    1 => posting(1, 1, ValidSlice { from: 0, to: 4 }, 8),
                    2 => posting(2, 1, window, 7),
                    _ => posting(3, 1, window, 8),
                };
                item.key.insert(1, id as u8);
                items.push(item);
            }
        }
        let section = Section::decode(&Section::new(items).encode()).unwrap();
        let all = (vec![], vec![]);
        let view = section.view(&(vec![0, 10], vec![3, 11]));
        let expected = view.entries().iter().filter(|e| weight(selection, 2, e) > 0);
        assert_eq!(view.candidates(&all, 2, selection).count(), 11);
        assert!(view.candidates(&all, 2, selection).eq(expected.clone()));
        assert!(view.candidates(&all, 2, selection).rev().eq(expected.rev()));
        assert_eq!(section.candidates(&all, 3, selection).count(), 2 * SUMMARY_BLOCK_ENTRIES);
        assert_eq!(section.candidates(&all, 2, Selection::All).count(), 3 * SUMMARY_BLOCK_ENTRIES);
        let mask = EraseMask::default();
        let held = [section];
        let index = read(&held, 2, &mask);
        assert_eq!(index.summary_valid(&all, window, 7).rows, SUMMARY_BLOCK_ENTRIES as i128);
        assert!(held[0].data.blocks[..3].iter().all(|block| block.summary.get().is_none()));
    }

    #[test]
    fn temporal_exclusion_does_not_transfer_to_adjacent_windows_or_signed_writes() {
        let mut item = entry(b"a", 1, 1, Sign::Plus, 0);
        item.version.encode(&mut item.key);
        ValidSlice { from: 10, to: 20 }.append(&mut item.key);
        item.payload = 30_i64.to_be_bytes().to_vec();
        let erased = EraseMask::new([item.version]);
        let sections = [Section::new(vec![item])];
        let mask = EraseMask::default();
        let index = read(&sections, 1, &mask);
        let all = (vec![], vec![]);
        let before = ValidSlice { from: 0, to: 10 };
        let adjacent = ValidSlice { from: 10, to: 11 };
        assert_eq!(index.summary_slices(&all, before, 12, 0).rows, 0);
        assert_eq!(index.scan_valid(&all, before, 12).count(), 0);
        assert_eq!(index.signed_writes(&all, 0).count(), 1);
        assert_eq!(index.summary_valid(&all, adjacent, 12).rows, 1);
        assert_eq!(index.scan_valid(&all, adjacent, 12).count(), 1);
        assert_eq!(read(&sections, 1, &erased).summary_valid(&all, adjacent, 12).rows, 0);
    }

    #[test]
    fn zero_totals_can_replace_a_winner_and_expiry_cannot_resurrect_it() {
        let all = (vec![], vec![]);
        let window = ValidSlice { from: 4, to: 5 };
        let mut old = entry(b"a", 1, 1, Sign::Plus, 0);
        old.version.encode(&mut old.key);
        window.append(&mut old.key);
        old.payload = 9_i64.to_be_bytes().to_vec();
        let mut replacement = entry(b"b", 2, 2, Sign::Plus, 0);
        replacement.version.encode(&mut replacement.key);
        window.append(&mut replacement.key);
        replacement.payload = 8_i64.to_be_bytes().to_vec();
        let retract = SignedEntry { at: 2, sign: Sign::Minus, ..old.clone() };
        let sections = [Section::new(vec![old.clone()]), Section::new(vec![retract, replacement.clone()])];
        let mask = EraseMask::default();
        let current = read(&sections, 2, &mask);
        assert_eq!(read(&sections[1..], 2, &mask).summary_valid(&all, window, 7).rows, 0);
        for direction in [ScanDirection::Forward, ScanDirection::Reverse] {
            assert!(current.entries_valid(&all, direction, window, 7).eq([&replacement]));
            assert!(current.entries_valid(&all, direction, window, 8).next().is_none());
            assert!(read(&sections, 1, &mask).entries_valid(&all, direction, window, 7).eq([&old]));
        }
        let admitted = BTreeSet::from([old.version]);
        assert!(current.with_admitted_versions(Some(&admitted)).scan_valid(&all, window, 7).next().is_none());
        let erased = EraseMask::new([replacement.version]);
        assert!(read(&sections, 2, &erased).scan_valid(&all, window, 7).next().is_none());
    }

    #[test]
    fn temporal_prefix_reuse_requires_the_same_slice_and_expiry_on_every_sign() {
        let early = ValidSlice { from: -5, to: 5 };
        let late = ValidSlice { from: 5, to: 10 };
        let posting = |key, at, sign, slice: ValidSlice, expiry: i64| {
            let mut item = entry(&[key], key, at, sign, i128::from(key));
            item.version.encode(&mut item.key);
            slice.append(&mut item.key);
            item.payload = expiry.to_be_bytes().to_vec();
            item
        };
        let uniform = vec![
            posting(1, 1, Sign::Plus, early, 10),
            posting(1, 2, Sign::Minus, early, 10),
            posting(2, 1, Sign::Plus, early, 10),
        ];
        let mut cases = vec![uniform.clone()];
        for extra in [entry(b"x", 8, 2, Sign::Plus, 7), posting(3, 1, Sign::Plus, late, 10), posting(4, 1, Sign::Plus, early, 11)] {
            for index in 0..=uniform.len() {
                let mut items = uniform.clone();
                items.insert(index, extra.clone());
                cases.push(items);
            }
        }
        for (case, entries) in cases.into_iter().enumerate() {
            let block = SummaryBlock::new(&entries);
            assert_eq!(matches!(&block.temporal, TemporalPrefixes::Uniform(..)), case == 0);
            for cut in 0..=2 {
                for window in [None, Some((early, 9)), Some((late, 9)), Some((early, 10)), Some((late, 10))] {
                    let mut answer = SectionSummary::default();
                    block.add_at(cut, window, &mut answer);
                    let mut expected = SectionSummary::default();
                    for item in &entries {
                        if item.at <= cut && window.is_none_or(|(wanted, now)| item.temporal_bounds()
                            .is_some_and(|(slice, expiry)| now < expiry && slice.within(wanted) > 0)) {
                            expected.add(Contribution::of(item));
                        }
                    }
                    assert_eq!(answer.values, expected.values);
                    assert_eq!(answer.contributors, expected.contributors);
                }
            }
        }
    }

    #[test]
    fn block_summaries_match_signed_entries_at_partial_cuts_ranges_and_masks() {
        let expired = 30_i64;
        let slice = ValidSlice { from: -2, to: 8 };
        let mut older = Vec::new();
        let mut newer = Vec::new();
        for key in 0..=u8::MAX {
            let mut assertion = entry(&[key], key, 2, Sign::Plus, i128::from(key));
            assertion.version.encode(&mut assertion.key);
            slice.append(&mut assertion.key);
            assertion.payload = expired.to_be_bytes().to_vec();
            if key % 2 == 0 {
                let mut retraction = assertion.clone();
                retraction.at = 3;
                retraction.sign = Sign::Minus;
                newer.push(retraction);
            }
            older.push(assertion);
        }
        let sections = [Section::new(older), Section::new(newer)];
        let spans = [(vec![], vec![]), (vec![8], vec![211])];
        let windows = [slice, ValidSlice { from: 6, to: 9 }, ValidSlice { from: 8, to: 9 }];
        let masks = [EraseMask::default(), EraseMask::new([sections[0].entries()[131].version])];
        for range in &spans {
            for cut in 1..=4 {
                for mask in &masks {
                    for window in windows {
                        for now in [expired - 1, expired] {
                            let admitted = sections.iter().flat_map(|section| section.in_range(range))
                                .filter(|entry| {
                                    let selection = Selection::Valid { window: window.into(), now };
                                    !mask.hides(&entry.version) && weight(selection, cut, entry) > 0
                                });
                            let expected = admitted.clone().fold(WideSummary::zero(1), |sum, entry| sum.add(&entry.signed_summary()));
                            let contributors = admitted.fold(ContributorDigest::default(), |digest, entry| {
                                digest.combine(ContributorDigest::signed(entry))
                            });
                            assert_eq!(read(&sections, cut, mask).summary_slices(range, window, now, 1), expected);
                            assert_eq!(read(&sections, cut, mask).count(range, Some((window, now))), (expected.rows, contributors));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn count_and_value_reads_share_full_prefixes_and_project_the_same_clipped_entries() {
        let entries = (0..=u8::MAX).map(|key| {
            let sign = if key % 3 == 0 { Sign::Minus } else { Sign::Plus };
            let mut item = entry(&[key], key, u64::from(key % 4) + 1, sign, i128::MIN);
            item.summary.sums.extend([i128::MAX, i128::from(key)]);
            item.summary.rows = if key % 7 == 0 { i64::MIN } else { 1 };
            item.summary.length = i64::MAX;
            item
        }).collect();
        let sections = [Section::new(entries)];
        let erased = EraseMask::new([sections[0].entries()[9].version]);
        let allowed: BTreeSet<_> = sections[0].entries().iter().step_by(2).map(|item| item.version).collect();
        let empty = EraseMask::default();
        let all = (vec![], vec![]);
        let clipped = (vec![3], vec![251]);
        let full = read(&sections, 4, &empty);
        let count = full.count(&all, None);
        assert!(sections[0].data.blocks.iter().all(|block| block.summary.get().is_some()));
        let values = full.summary(&all, 4);
        assert_eq!(count.0, values.rows);
        assert_eq!(full.summary_evidence(&all, None, 4), (values, count.1));
        for cut in 0..=4 {
            for mask in [&empty, &erased] {
                for admission in [None, Some(&allowed)] {
                    let selected = read(&sections, cut, mask).with_admitted_versions(admission);
                    for range in [&clipped, &all] {
                        let (values, digest) = selected.summary_evidence(range, None, 4);
                        assert_eq!(selected.summary(range, 4), values);
                        assert_eq!(selected.count(range, None), (values.rows, digest));
                    }
                }
            }
        }
    }

    #[test]
    fn section_rows_and_lengths_remain_exact_through_a_wide_intermediate_total() {
        let mut first = entry(b"a", 1, 1, Sign::Plus, 0);
        first.summary.rows = i64::MAX;
        first.summary.length = i64::MAX;
        let mut second = entry(b"b", 2, 2, Sign::Plus, 0);
        second.summary.length = 1;
        let retraction = SignedEntry { at: 3, sign: Sign::Minus, ..second.clone() };
        let sections = [Section::new(vec![first]), Section::new(vec![second, retraction])];
        let mask = EraseMask::default();
        let all = (Vec::new(), Vec::new());
        let ordinary = i128::from(i64::MAX);
        let wide = read(&sections, 2, &mask).summary(&all, 0);
        assert_eq!((wide.rows, wide.length), (ordinary + 1, ordinary + 1));
        let settled = read(&sections, 3, &mask).summary(&all, 0);
        assert_eq!((settled.rows, settled.length), (ordinary, ordinary));
    }

    #[test]
    fn signed_prefixes_widen_before_negation_and_reuse_the_widest_measure_buffer() {
        let mut first = entry(b"a", 1, 2, Sign::Plus, i128::MIN);
        first.summary.rows = i64::MIN;
        first.summary.length = i64::MAX;
        let mut wide = entry(b"b", 2, 1, Sign::Plus, i128::MAX);
        wide.summary.sums.extend([i128::MIN, 17]);
        let mut narrow = entry(b"c", 3, 2, Sign::Minus, 0);
        narrow.summary.sums.clear();
        let entries = [first.clone(), wide, narrow, SignedEntry { sign: Sign::Minus, at: 3, ..first }];
        let expected = |entry: &SignedEntry| match entry.sign {
            Sign::Plus => entry.summary.widen(),
            Sign::Minus => entry.summary.widen().negate(),
        };
        let mut total = WideSummary::zero(3);
        let storage = total.sums.as_ptr();
        let mut reference = WideSummary::zero(3);
        for item in &entries {
            let signed = expected(item);
            assert_eq!(item.signed_summary(), signed);
            reference = reference.add(&signed);
            total.add_stored(&item.summary, item.sign);
            assert_eq!(total, reference);
            assert_eq!(total.sums.as_ptr(), storage);
        }
        let prefix = CutSummary::from_deltas(entries.iter().map(|item| (item.at, Contribution::of(item))).collect());
        assert_eq!(prefix.0.len(), 3);
        for cut in 0..=4 {
            let mut answer = SectionSummary::default();
            prefix.add_at(cut, &mut answer);
            let mut sums = WideSummary::default();
            let mut digest = ContributorDigest::default();
            for item in entries.iter().filter(|item| item.at <= cut) {
                sums = sums.add(&expected(item));
                digest = digest.combine(ContributorDigest::signed(item));
            }
            assert_eq!((answer.values, answer.contributors), (sums, digest));
        }
    }

    #[test]
    fn a_retraction_widens_before_negating_an_i64_minimum() {
        let mut retraction = entry(b"a", 1, 1, Sign::Minus, 0);
        retraction.summary.rows = i64::MIN;
        retraction.summary.length = i64::MIN;
        let signed = retraction.signed_summary();
        let expected = -i128::from(i64::MIN);
        assert_eq!((signed.rows, signed.length), (expected, expected));
    }

    #[test]
    fn a_cached_summary_keeps_large_intermediate_coefficients_through_retraction() {
        let large = 10i128.pow(38) - 1;
        let section = Section::new(vec![
            entry(b"a", 1, 1, Sign::Plus, large),
            entry(b"b", 2, 1, Sign::Plus, large),
            entry(b"b", 2, 2, Sign::Minus, large),
        ]);
        let sections = [Section::decode(&section.encode()).unwrap()];
        let mask = EraseMask::default();
        let all = (Vec::new(), Vec::new());
        assert_eq!(read(&sections, 1, &mask).summary(&all, 1).sums, [coefficient::add(coefficient::widen(large), coefficient::widen(large))]);
        assert_eq!(read(&sections, 2, &mask).summary(&all, 1).sums, [coefficient::widen(large)]);
    }

    #[test]
    fn only_selected_occurrences_gate_prefix_reuse_and_each_reader_rechecks_them() {
        let window = ValidSlice { from: 4, to: 5 };
        let piece = |id, birth, at, sign, expiry: i64| {
            let mut item = entry(&[id], id, at, sign, -7);
            item.version.system_from = birth;
            item.version.encode(&mut item.key);
            window.append(&mut item.key);
            item.payload = expiry.to_be_bytes().to_vec();
            item
        };
        let old = piece(1, 10, 1, Sign::Plus, 40);
        let peer = piece(2, 10, 1, Sign::Plus, 40);
        let replacement = piece(1, 20, 2, Sign::Plus, 40);
        let expired = piece(4, 10, 1, Sign::Plus, 30);
        let allowed = BTreeSet::from([old.version, peer.version]);
        let mask = EraseMask::new([expired.version]);
        let sections = [Section::new(vec![
            old.clone(), peer.clone(), piece(1, 10, 2, Sign::Minus, 40), replacement.clone(), expired,
        ])];
        let cached = &sections[0].data.blocks[0].summary;
        let range = (Vec::new(), Vec::new());
        let evidence = |cut, admission| read(&sections, cut, &mask).with_admitted_versions(admission)
            .summary_evidence(&range, Some((window, 30)), 1);
        let single = (peer.signed_summary(), ContributorDigest::signed(&peer));
        assert_eq!(evidence(2, Some(&allowed)), single);
        assert!(cached.get().is_none());
        let before = evidence(1, Some(&allowed));
        assert!(cached.get().is_some());
        assert_eq!(before, (single.0.add(&old.signed_summary()), single.1.combine(ContributorDigest::signed(&old))));
        let after = evidence(2, None);
        assert_eq!(after.0, before.0);
        assert_eq!(after.1, single.1.combine(ContributorDigest::signed(&replacement)));
        assert_ne!(before.1, after.1);
        assert_eq!(evidence(2, Some(&allowed)), single);
        let empty = BTreeSet::new();
        assert_eq!(evidence(2, Some(&empty)), (WideSummary::zero(1), ContributorDigest::default()));
    }

    #[test]
    fn cached_index_summaries_apply_the_same_version_admission_as_scans() {
        let valid = ValidSlice { from: 4, to: 5 };
        let temporal_entry = |key: u8, at, sign, sum| {
            let mut assertion = entry(&[key], key, at, sign, sum);
            assertion.version.encode(&mut assertion.key);
            valid.append(&mut assertion.key);
            assertion.payload = 40_i64.to_be_bytes().to_vec();
            assertion
        };
        let admitted = temporal_entry(b'a', 1, Sign::Plus, 7);
        let hidden = temporal_entry(b'b', 1, Sign::Plus, 100);
        let retracted = temporal_entry(b'c', 1, Sign::Plus, 11);
        let retraction = temporal_entry(b'c', 2, Sign::Minus, 11);
        let allowed = BTreeSet::from([admitted.version, retracted.version]);
        let sections = [Section::new(vec![admitted, hidden, retracted, retraction])];
        let mask = EraseMask::default();
        let index = read(&sections, 2, &mask);
        let all = (Vec::new(), Vec::new());
        assert_eq!(index.summary_slices(&all, valid, 30, 1).sums, [coefficient::widen(107)]);
        let index = index.with_admitted_versions(Some(&allowed));
        assert_eq!(index.scan_valid(&all, valid, 30).count(), 1);
        for summary in [index.summary(&all, 1), index.summary_slices(&all, valid, 30, 1), index.summary_valid(&all, valid, 30)] {
            assert_eq!(summary.rows, 1);
            assert_eq!(summary.sums, [coefficient::widen(7)]);
        }
    }

    #[test]
    fn a_bitemporal_section_read_nets_each_version_at_its_first_requested_instant() {
        use rtdb_value::time::{Interval, TemporalBounds};

        let change = |key: u8, born: i64, at: u64, sign, valid: ValidSlice| {
            let mut entry = entry(&[key], key, at, sign, 0);
            entry.version.system_from = born;
            entry.time = i64::try_from(at).unwrap();
            entry.version.encode(&mut entry.key);
            valid.append(&mut entry.key);
            entry.payload = i64::MAX.to_be_bytes().to_vec();
            entry
        };
        let whole = ValidSlice { from: 0, to: 20 };
        let left = ValidSlice { from: 0, to: 10 };
        let right = ValidSlice { from: 10, to: 20 };
        let old = change(b'a', 2, 2, Sign::Plus, whole);
        let new = change(b'b', 4, 4, Sign::Plus, whole);
        let invisible = change(b'c', 4, 4, Sign::Plus, whole);
        let mask = EraseMask::new([invisible.version]);
        let sections = [
            Section::new(vec![old.clone()]),
            Section::new(vec![
                change(b'a', 2, 3, Sign::Minus, whole),
                change(b'a', 2, 3, Sign::Plus, left),
                new,
                invisible,
            ]),
        ];
        let candidates = |to| sections[1].candidates(&(vec![], vec![]), 4, Selection::Bitemporal {
            window: right.into(), now: 5, system: Window { from: 2, to },
        }).count();
        assert_eq!(candidates(3), 0);
        assert_eq!(candidates(4), 4);
        let retraction = Section::new(vec![change(b'a', 2, 3, Sign::Minus, whole)]);
        let later = Section::new(vec![change(b'a', 2, 4, Sign::Minus, whole)]);
        let opening = Selection::Bitemporal { window: right.into(), now: 5, system: Window { from: 3, to: 4 } };
        for (edits, expected) in [(retraction, 0), (later, 1)] {
            let history = [Section::new(vec![old.clone()]), edits];
            let seen = read(&history, 4, &mask);
            assert_eq!(seen.entries_by(&(vec![], vec![]), ScanDirection::Forward, valid_key, opening).count(), expected);
        }
        let scan = |valid: ValidSlice, (from, to), cut, direction| {
            read(&sections, cut, &mask)
                .entries_bitemporal(
                    &(Vec::new(), Vec::new()), direction,
                    TemporalBounds {
                        valid_time: Interval::from_micros(valid.from, valid.to).unwrap(),
                        system_time: Interval::from_micros(from, to).unwrap(),
                    },
                    5,
                )
                .map(|entry| entry.key[0])
                .collect::<Vec<_>>()
        };
        assert_eq!(scan(right, (2, 5), 4, ScanDirection::Reverse), [b'b', b'a']);
        assert_eq!(scan(right, (3, 5), 4, ScanDirection::Forward), [b'b']);
        assert_eq!(scan(left, (3, 5), 4, ScanDirection::Forward), [b'a', b'b']);
        assert!(scan(right, (3, 4), 4, ScanDirection::Forward).is_empty());
        assert!(scan(right, (3, 5), 3, ScanDirection::Forward).is_empty());
    }

    #[test]
    fn signed_interval_skips_closed_blocks_but_keeps_replacement_and_later_delete() {
        let mut writes = Vec::new();
        for group in 0..4 {
            for id in 0..SUMMARY_BLOCK_ENTRIES {
                let key = [group, id as u8];
                writes.push(entry(&key, id as u8, [1, 2, 4, 8][group as usize], Sign::Plus, 0));
            }
        }
        let old = writes[SUMMARY_BLOCK_ENTRIES].clone();
        let new = entry(&old.key, 39, 4, Sign::Plus, 0);
        writes.extend([
            SignedEntry { at: 4, time: 40, sign: Sign::Minus, ..old },
            new.clone(),
            SignedEntry { at: 5, time: 50, sign: Sign::Minus, ..new.clone() },
        ]);
        let sections = [Section::decode(&Section::new(writes).encode()).unwrap()];
        let range = (vec![], vec![]);
        let section = &sections[0];
        let candidates = section.candidates(&range, 5, Selection::Writes { after: 2 });
        assert!(candidates.count() < section.entries().len());
        for mask in [EraseMask::default(), EraseMask::new([new.version])] {
            for (after, cut) in [(1, 2), (2, 4), (4, 5), (5, 8), (8, 8)] {
                let index = read(&sections, cut, &mask);
                let full = section.entries().iter().filter(|e| after < e.at && e.at <= cut && !mask.hides(&e.version));
                assert!(index.signed_writes(&range, after).eq(full));
            }
        }
    }

    #[test]
    fn signed_writes_keep_both_signs_only_in_the_authorized_commit_interval() {
        let visible = entry(b"in/a", 1, 2, Sign::Plus, 0);
        let removed = entry(b"in/a", 1, 3, Sign::Minus, 0);
        let erased = entry(b"in/b", 2, 2, Sign::Plus, 0);
        let withheld = entry(b"in/c", 3, 2, Sign::Plus, 0);
        let outside = entry(b"out/d", 1, 2, Sign::Plus, 0);
        let future = entry(b"in/e", 1, 4, Sign::Plus, 0);
        let mask = EraseMask::new([erased.version]);
        let admitted = BTreeSet::from([visible.version, removed.version, erased.version, outside.version, future.version]);
        let sections = [Section::new(vec![visible.clone(), removed.clone(), erased, withheld, outside, future])];
        let ranges = prefix_range(b"in/".to_vec());
        let read = read(&sections, 3, &mask).with_admitted_versions(Some(&admitted));
        assert_eq!(read.signed_writes(&ranges, 1).collect::<Vec<_>>(), [&visible, &removed]);
        assert_eq!(read.signed_writes(&ranges, 2).collect::<Vec<_>>(), [&removed]);
    }

    #[test]
    fn series_prefixes_preserve_corrections_at_each_cut_and_restart_after_erasure() {
        let series = vec![42; MAX_PREFIX + 10];
        let key = |at: i64| [series.as_slice(), &at.to_be_bytes()].concat();
        let mut old = entry(&key(20), 1, 5, Sign::Plus, 0);
        old.payload = (-0.0_f64).to_bits().to_be_bytes().to_vec();
        let retract = SignedEntry { sign: Sign::Minus, at: 9, time: 90, ..old.clone() };
        let mut corrected = entry(&key(20), 2, 9, Sign::Plus, 0);
        corrected.payload = 0x7ff8_0000_0000_0001_u64.to_be_bytes().to_vec();
        let next = entry(&key(21), 3, 10, Sign::Plus, 0);
        let section = Section::new(vec![old.clone(), retract, corrected.clone(), next.clone()]);
        let bytes = section.encode();
        let mut charged = 0_u64;
        let restored = Section::decode_charging(&bytes, |n| { charged += n; Ok(()) }).unwrap();
        assert_eq!(charged, 3 * MAX_PREFIX as u64);
        let header = ENTRIES_START;
        let directory = Restarts::RECORD + size_of::<u64>();
        let separate: usize = section.entries().iter().map(|entry| {
            Section::new(vec![entry.clone()]).encode().len() - header - directory
        }).sum();
        assert_eq!(bytes.len() + charged as usize, header + separate + directory);
        assert_eq!(restored, section);
        assert_eq!(restored.encode(), bytes);
        let sections = [restored];
        let range = (key(20), key(21));
        let mask = EraseMask::default();
        assert_eq!(read(&sections, 8, &mask).scan(&range), [&old]);
        assert_eq!(read(&sections, 10, &mask).scan(&range), [&corrected]);
        let erased = EraseMask::new([corrected.version]);
        assert!(read(&sections, 10, &erased).scan(&range).is_empty());
        let kept = section.retaining(|entry| entry.version == next.version);
        assert_eq!(Section::decode(&kept.encode()).unwrap().entries(), &[next]);
    }

    #[test]
    fn shared_prefix_stops_at_each_byte_the_shorter_key_or_the_format_limit() {
        let left: Vec<_> = (0..MAX_PREFIX + 17).map(|i| (i * 193) as u8).collect();
        let mut right = left.clone();
        for n in 0..=left.len() {
            assert_eq!(shared_prefix(&left[..n], &right), n.min(MAX_PREFIX));
            assert_eq!(shared_prefix(&right, &left[..n]), n.min(MAX_PREFIX));
            if n == left.len() { break; }
            for bit in 0..8 {
                right[n] ^= 1 << bit;
                for end in [n + 1, right.len()] {
                    assert_eq!(shared_prefix(&left, &right[..end]), n.min(MAX_PREFIX));
                    assert_eq!(shared_prefix(&right[..end], &left), n.min(MAX_PREFIX));
                }
                right[n] ^= 1 << bit;
            }
        }
    }

    #[test]
    fn the_digest_and_block_prefix_borrow_only_the_complete_stored_place() {
        use rtdb_storage_encoding::index_key::ordered_component;

        for place in [b"".as_slice(), b"place", b"before\0after\0\xff"] {
            let prefix = ordered_component(place);
            let mut key = prefix.clone();
            key.extend_from_slice(&[0; 8192]);
            let found = place_prefix(&key).unwrap();
            assert_eq!(found, prefix);
            assert_eq!(found.as_ptr(), key.as_ptr());
            assert_eq!(place_prefix(&key[..prefix.len() - 1]), None);
        }
        assert_eq!(place_prefix(b"oops\0\x02tail\0\x01"), None);
    }

    #[test]
    fn sample_blocks_decode_only_selected_payloads_and_restart_at_places_and_erasure() {
        let sample = |place: u8, slot: u8| {
            let key = [place, 0, 1, slot];
            let mut item = entry(&key, slot, 1, Sign::Plus, 0);
            item.version.iid[0] = place;
            item.payload = vec![place; 64];
            item.payload[63] = slot;
            item
        };
        let mut entries: Vec<_> = (0..35).map(|slot| sample(1, slot)).collect();
        entries.push(sample(2, 0));
        let section = Section::new(entries);
        let bytes = section.encode();
        let range = (sample(1, 31).key, sample(1, 33).key);
        let mut expanded = 0;
        let selected = Section::decode_range(&bytes, Some(&range), |n| {
            if n == 63 { expanded += 1; }
            Ok(())
        }).unwrap();
        assert_eq!(selected, section.within(&range));
        assert_eq!(expanded, 1); // Slot 32 starts a new block.
        let mut all = 0;
        assert_eq!(Section::decode_charging(&bytes, |n| {
            if n == 63 { all += 1; }
            Ok(())
        }).unwrap(), section);
        assert_eq!(all, 33);
        assert!(Section::decode_range(&bytes, Some(&range), |n| {
            if n == 63 { return Err(corrupt("No payload budget")); }
            Ok(())
        }).is_err());
        let surviving = section.retaining(|entry| entry.version != sample(1, 0).version);
        assert_eq!(Section::decode(&surviving.encode()).unwrap(), surviving);
        let rebuilt = (1..35).map(|slot| sample(1, slot)).chain([sample(2, 0)]);
        assert_eq!(surviving.encode(), Section::new(rebuilt.collect()).encode());
    }

    #[test]
    fn place_scratch_survives_rollovers_and_unframed_keys_without_extending_a_block() {
        use rtdb_storage_encoding::index_key::ordered_component;

        let mut frame = BlockFrame::default();
        let first = ordered_component(&[0; 100]);
        assert!(!frame.continuing(&first));
        let storage = frame.place.as_ptr();
        for slot in 1..96 {
            assert_eq!(frame.continuing(&first), slot % 32 != 0);
        }
        let next = ordered_component(b"a\0b");
        assert!(!frame.continuing(&next));
        assert!(frame.continuing(&next));
        assert!(!frame.continuing(b"a\0\x02"));
        assert!(!frame.continuing(&next));
        assert!(frame.continuing(&next));
        assert_eq!(frame.place.as_ptr(), storage);
        assert_eq!(frame.place, next);
    }

    #[test]
    fn payload_shortcuts_preserve_the_two_base_plan_for_every_width() {
        for width in 0..=65 {
            let anchor = vec![3; width];
            let mut changed = anchor.clone();
            if let Some(first) = changed.first_mut() { *first = 4; }
            let mut output = Vec::new();
            let mut expected = Vec::new();
            let mut block = BlockWriter::default();
            block.write(false, &anchor, &mut output);
            write_literal_payload(&anchor, &mut expected);
            let mut previous = &anchor;
            for value in [&changed, &anchor, &anchor, &changed, &changed] {
                block.write(true, value, &mut output);
                match section_step::delta_plan(change_mask(value, &anchor), change_mask(value, previous)) {
                    None => write_literal_payload(value, &mut expected),
                    Some((prior, mask)) => write_delta_payload(if prior { PREVIOUS } else { 0 }, mask, value, &mut expected),
                }
                previous = value;
            }
            assert_eq!(output, expected);
        }
    }

    #[test]
    fn a_delta_requires_a_local_literal_and_a_mask_inside_its_width() {
        let base = [1; 9];
        let mut block = BlockWriter::default();
        let mut encoded = Vec::new();
        block.write(false, &base, &mut encoded);
        let first = encoded.len();
        block.write(true, &base, &mut encoded);
        assert_eq!(&encoded[first..], &[2, 0, 0]);
        let mut reader = BlockReader::default();
        let mut rest = encoded.as_slice();
        reader.read(false, &mut rest, false, &mut |_| Ok(())).unwrap();
        assert!(reader.read(true, &mut &[2, 0, 2][..], false, &mut |_| Ok(())).is_err());
        assert!(reader.read(false, &mut rest, true, &mut |_| Ok(())).is_err());
        assert!(BlockReader::default().read(false, &mut &[PREVIOUS | 2, 0, 0][..], false, &mut |_| Ok(())).is_err());
    }

    #[test]
    fn a_slot_takes_the_shorter_of_its_anchor_and_predecessor_deltas_and_never_exceeds_the_anchor_choice() {
        let anchor = [0_u8; 16];
        let mut drifted = anchor;
        drifted[..6].copy_from_slice(&[1, 2, 3, 4, 5, 6]);
        let mut next = drifted;
        next[15] = 9;
        let mut block = BlockWriter::default();
        let mut encoded = Vec::new();
        block.write(false, &anchor, &mut encoded);
        let second = encoded.len();
        block.write(true, &drifted, &mut encoded);
        assert_eq!(encoded[second], 2, "the slot after the anchor ties and keeps the anchor");
        let third = encoded.len();
        block.write(true, &next, &mut encoded);
        assert_eq!(&encoded[third..], &[PREVIOUS | 2, 0, 0x80, 9]);
        let anchored = change_mask(&next, &anchor).unwrap().1;
        assert!(encoded.len() - third < 1 + anchored);

        let mut reader = BlockReader::default();
        let mut rest = encoded.as_slice();
        let mut charged = Vec::new();
        let mut charge = |n: u64| -> Result<()> { charged.push(n); Ok(()) };
        reader.read(false, &mut rest, false, &mut charge).unwrap();
        assert!(reader.read(true, &mut rest, false, &mut charge).unwrap().is_empty());
        assert_eq!(reader.read(true, &mut rest, true, &mut charge).unwrap(), next);
        assert!(rest.is_empty());
        assert_eq!(charged, [15], "only the selected slot is charged, though its unselected predecessor is rebuilt");
    }

    #[test]
    fn a_seeked_window_equals_the_full_decode_window_for_every_bound() {
        let sample = |place: u8, slot: u8, value: u8| {
            let key = [place, 0, 1, slot];
            let mut item = entry(&key, slot, 1, Sign::Plus, i128::from(slot));
            item.version.iid[0] = place;
            item.payload = vec![place; 16];
            item.payload[15] = value;
            item.payload[(slot % 8) as usize] = slot;
            item
        };
        let mut entries: Vec<_> = (0..70).map(|slot| sample(1, slot, slot / 3)).collect();
        // A correction at slot 40 retracts and replaces one sample inside the second block.
        let mut retracted = sample(1, 40, 13);
        retracted.sign = Sign::Minus;
        retracted.at = 2;
        let mut corrected = sample(1, 40, 99);
        corrected.version.version = 1;
        corrected.at = 2;
        entries.extend([retracted, corrected]);
        entries.extend((0..5).map(|slot| sample(2, slot, 0)));
        // Unframed keys repeat one key across restarts.
        entries.extend((0..70u32).map(|version| {
            let mut item = entry(b"zz", 3, u64::from(version) + 1, Sign::Plus, 0);
            item.version.version = u64::from(version);
            item
        }));
        let section = Section::new(entries);
        let bytes = section.encode();
        assert!(Restarts::read(&bytes, section.entries().len() as u64).unwrap().len() >= 4);
        let full = Section::decode(&bytes).unwrap();
        assert_eq!(full, section);
        let mut bounds: Vec<Vec<u8>> = section.entries().iter().map(|entry| entry.key.clone()).collect();
        bounds.extend([Vec::new(), vec![0], vec![1, 0, 1, 40, 0], vec![2], b"zz".to_vec(), b"zz\0".to_vec(), vec![0xff]]);
        bounds.dedup();
        for lo in &bounds {
            for hi in bounds.iter().filter(|hi| hi.is_empty() || *hi > lo) {
                let range = (lo.to_vec(), hi.to_vec());
                let mut seeked = 0_u64;
                let mut whole = 0_u64;
                let window = Section::decode_range(&bytes, Some(&range), |n| { seeked += n; Ok(()) }).unwrap();
                let selected: Vec<_> = Section::decode_range(&bytes, None, |n| { whole += n; Ok(()) }).unwrap()
                    .in_range(&range).to_vec();
                assert_eq!(window.entries(), selected.as_slice(), "{range:?}");
                assert!(seeked <= whole);
            }
        }
    }

    #[test]
    fn several_ranges_decode_to_exactly_what_they_select() {
        let sample = |slot: u8| {
            let mut item = entry(&[1 + slot / 40, 0, 1, slot], slot, 1, Sign::Plus, i128::from(slot));
            item.payload = vec![slot; 24];
            item
        };
        let section = Section::new((0..120).map(sample).collect());
        let bytes = section.encode();
        let head = HeadSection::default().applied(section.entries());
        let slots = [0_u8, 1, 31, 32, 33, 40, 64, 79, 80, 119];
        for (a, first) in slots.iter().enumerate() {
            for (b, second) in slots.iter().enumerate().skip(a) {
                for third in &slots[b..] {
                    let bounds = [(sample(*first).key, sample(*second).key), (sample(*third).key, Vec::new())];
                    let ranges = KeyRanges::of(&bounds);
                    let selected = section.selecting(&ranges);
                    let expected: Vec<_> = section.entries().iter()
                        .filter(|entry| bounds.iter().any(|range| KeySpan::of(range).holds(&entry.key))).cloned().collect();
                    assert_eq!(selected.entries(), expected);
                    assert_eq!(Section::decode_ranges(&bytes, &ranges, |_| Ok(())).unwrap(), selected);
                    assert_eq!(head.selecting(&ranges), selected);
                }
            }
        }
        assert!(Section::decode_ranges(&bytes, &KeyRanges::default(), |_| Ok(())).unwrap().is_empty());
    }

    #[test]
    fn damage_in_a_range_is_refused_and_damage_between_two_is_not_read() {
        let sample = |slot: u8| entry(&[1, 0, 1, slot], slot, 1, Sign::Plus, 0);
        let bytes = Section::new((0..200).map(sample).collect()).encode();
        let restarts = Restarts::read(&bytes, 200).unwrap();
        // The entry's sum width stands before its one sum, at the end of the entry that precedes a restart.
        let last_of = |slot: usize| restarts.record(slot + 1).unwrap().1 - size_of::<i128>() - size_of::<u32>();
        let ranges = KeyRanges::of(&[(sample(0).key, sample(3).key), (sample(190).key, Vec::new())]);
        let mut between = bytes.clone();
        between[last_of(1)..last_of(1) + 4].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(Section::decode(&between).is_err());
        assert_eq!(Section::decode_ranges(&between, &ranges, |_| Ok(())).unwrap().entries().len(), 13);
        let within = KeyRanges::of(&[(sample(0).key, sample(3).key), (sample(40).key, Vec::new())]);
        assert!(Section::decode_ranges(&between, &within, |_| Ok(())).is_err());
    }

    #[test]
    fn a_seek_validates_the_directory_and_visited_entries_but_full_decode_validates_everything() {
        let sample = |slot: u8| {
            let mut item = entry(&[1, 0, 1, slot], slot, 1, Sign::Plus, 0);
            item.payload = vec![7; 8];
            item
        };
        let section = Section::new((0..80).map(sample).collect());
        let bytes = section.encode();
        let restarts = Restarts::read(&bytes, 80).unwrap();
        assert_eq!((0..restarts.len()).map(|slot| restarts.record(slot).unwrap().0).collect::<Vec<_>>(), [0, 32, 64]);
        let early = (sample(0).key, sample(2).key);
        assert_eq!(Section::decode_range(&bytes, Some(&early), |_| Ok(())).unwrap(), section.within(&early));

        // Damage the last entry's sum width: a window that stops earlier never visits it.
        let mut damaged = bytes.clone();
        let tail = restarts.end - size_of::<i128>() - size_of::<u32>();
        damaged[tail..tail + 4].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(Section::decode(&damaged).is_err());
        assert_eq!(Section::decode_range(&damaged, Some(&early), |_| Ok(())).unwrap(), section.within(&early));
        let late = (sample(70).key, Vec::new());
        assert!(Section::decode_range(&damaged, Some(&late), |_| Ok(())).is_err());

        let record = |slot: usize| restarts.end + slot * Restarts::RECORD;
        let mut swapped = bytes.clone();
        let (one, two) = (record(1), record(2));
        let first: Vec<u8> = swapped[one..two].to_vec();
        swapped.copy_within(two..two + Restarts::RECORD, one);
        swapped[two..two + Restarts::RECORD].copy_from_slice(&first);
        assert!(Section::decode_range(&swapped, Some(&late), |_| Ok(())).is_err());
        // Point the second restart at the entry after its block literal, whose key shares a prefix.
        let restart_entry = Section::new(vec![sample(32)]).encode().len() - ENTRIES_START - Restarts::RECORD - size_of::<u64>();
        let following = restarts.record(1).unwrap().1 + restart_entry;
        let mut displaced = bytes.clone();
        displaced[record(1) + 8..record(1) + 16].copy_from_slice(&(following as u64).to_be_bytes());
        assert!(Section::decode(&displaced).is_err());
        let middle = (sample(40).key, sample(42).key);
        assert!(Section::decode_range(&displaced, Some(&middle), |_| Ok(())).is_err());
        let mut dropped = bytes[..restarts.end].to_vec();
        dropped.extend_from_slice(&bytes[record(0)..record(1)]);
        dropped.extend_from_slice(&bytes[record(2)..record(3)]);
        dropped.extend_from_slice(&2_u64.to_be_bytes());
        assert!(Section::decode(&dropped).is_err(), "a missing restart disagrees with the block boundaries");
        let mut overlong = bytes.clone();
        let count = overlong.len() - size_of::<u64>();
        overlong[count..].copy_from_slice(&u64::MAX.to_be_bytes());
        assert!(Section::decode(&overlong).is_err());
        assert!(Section::decode(&bytes[..bytes.len() - 1]).is_err());
    }

    #[test]
    fn an_erased_anchor_or_predecessor_rewrites_survivors_from_their_own_literal() {
        let sample = |slot: u8| {
            let mut item = entry(&[1, 0, 1, slot], slot, 1, Sign::Plus, 0);
            item.payload = vec![0; 24];
            item.payload[..usize::from(slot.min(20))].fill(slot);
            item.payload[23] = slot;
            item
        };
        let section = Section::new((0..40).map(sample).collect());
        for erased in [0_u8, 5, 31, 32] {
            let survivors = section.retaining(|entry| entry.version != sample(erased).version);
            let bytes = survivors.encode();
            let never_held = Section::new((0..40).filter(|slot| *slot != erased).map(sample).collect());
            assert_eq!(bytes, never_held.encode());
            assert_eq!(Section::decode(&bytes).unwrap(), survivors);
            let range = (sample(erased.saturating_add(1)).key, sample(erased.saturating_add(3)).key);
            assert_eq!(Section::decode_range(&bytes, Some(&range), |_| Ok(())).unwrap(), survivors.within(&range));
        }
    }

    #[test]
    fn shared_key_bytes_must_be_admitted_and_cannot_reference_another_section() {
        let section = Section::new(vec![entry(b"place/1", 1, 1, Sign::Plus, 0), entry(b"place/2", 2, 2, Sign::Plus, 0)]);
        let mut bytes = section.encode();
        let mut requested = 0;
        assert!(Section::decode_charging(&bytes, |n| {
            requested = n;
            Err(corrupt("Refused prefix"))
        }).is_err());
        assert_eq!(requested, 6);
        let first = SECTION_FORMAT.len() + size_of::<u64>();
        let header = bytes[first];
        bytes[first] |= 2;
        assert!(Section::decode(&bytes).is_err());
        bytes[first] = 0xff;
        assert!(Section::decode(&bytes).is_err());
        bytes[first] = header;
        bytes[SECTION_FORMAT.len() - 1] = 2;
        assert!(Section::decode(&bytes).is_err());
    }

    #[test]
    fn frozen_head_bytes_match_the_materialized_section_across_places_and_restarts() {
        let entries: Vec<_> = (0..=u8::MAX).rev().flat_map(|id| {
            let mut item = entry(&[id / 70 + 1, 0, 1, id], id, 1, Sign::Plus, i128::from(id));
            item.payload = vec![id / 5; 48];
            let retraction = SignedEntry { at: 2, sign: Sign::Minus, ..item.clone() };
            [retraction, item]
        }).collect();
        let head = HeadSection::default().applied(&entries);
        for held in [HeadSection::default(), head.masking(|v| v.iid[0] % 3 == 0), head] {
            let encoded = held.encode();
            let section = held.section();
            assert_eq!(encoded, section.encode());
            assert_eq!(Section::decode(&encoded).unwrap(), section);
        }
    }

    #[test]
    fn an_unchanged_head_shares_its_tree_and_a_mask_visits_each_entry_once() {
        let entries: Vec<_> = (0..=u8::MAX).flat_map(|id| [
            entry(&[id], id, 1, Sign::Plus, 1), entry(&[id], id, 2, Sign::Minus, 1),
        ]).collect();
        let head = HeadSection::default().applied(&entries);
        let unchanged = head.masking(|_| false);
        assert!(head.entries.ptr_eq(&unchanged.entries));
        assert_eq!(head, unchanged);
        for id in [0, 127, 255] {
            let mut visits = Vec::new();
            let kept = head.retaining(|entry| {
                visits.push((entry.version, entry.sign));
                entry.version.iid != [id; 16]
            });
            assert!(visits.into_iter().eq(entries.iter().map(|e| (e.version, e.sign))));
            assert!(kept.entries().eq(entries.iter().filter(|e| e.version.iid != [id; 16])));
            assert_ne!(head, kept);
        }
        assert!(head.masking(|_| true).is_empty());
        assert!(head.entries().eq(entries.iter()));
    }

    #[test]
    fn a_section_round_trips_its_stored_form_and_refuses_damaged_bytes() {
        let mut head = HeadSection::default().applied(&[entry(b"b", 2, 9, Sign::Minus, -4), entry(b"a", 1, 5, Sign::Plus, 10)]);
        head.apply(&[entry(b"a", 3, 11, Sign::Plus, 1)]);
        let section = head.section();
        assert_eq!(section.entries().iter().map(|entry| entry.key.clone()).collect::<Vec<_>>(), [b"a".to_vec(), b"a".to_vec(), b"b".to_vec()]);
        let bytes = section.encode();
        assert_eq!(Section::decode(&bytes).unwrap(), section);
        assert!(Section::decode(&bytes[..bytes.len() - 1]).is_err());
        assert!(Section::decode(&[bytes.as_slice(), &[0]].concat()).is_err());
        assert!(Section::decode(b"another").is_err());
        assert_eq!(Section::decode(&Section::default().encode()).unwrap(), Section::default());
    }

    #[test]
    fn compaction_interleaves_sorted_runs_and_checks_the_entire_version_group() {
        let first = entry(b"a", 1, 1, Sign::Plus, 0);
        let retraction = entry(b"a", 1, 3, Sign::Minus, 0);
        let replacement = entry(b"a", 2, 3, Sign::Plus, 0);
        let middle = entry(b"c", 2, 2, Sign::Plus, 0);
        let last = entry(b"z", 1, 1, Sign::Plus, 0);
        let sections = [
            Section::new(vec![first.clone(), last.clone()]),
            Section::default(),
            Section::new(vec![replacement.clone(), middle.clone()]),
            Section::new(vec![retraction.clone()]),
        ];
        assert_eq!(
            Section::merge(sections.clone(), 29).unwrap().entries(),
            [first, retraction, replacement.clone(), middle.clone(), last.clone()],
        );
        assert_eq!(
            Section::merge(sections.clone(), 30).unwrap().entries(),
            [replacement, middle, last],
        );
        let duplicate = Section::new(vec![entry(b"a", 1, 4, Sign::Minus, 0)]);
        assert_eq!(
            Section::merge(sections.into_iter().chain([duplicate]), 40).unwrap_err().code,
            crate::errors::DUPLICATE_INDEX_ENTRY,
        );
    }

    #[test]
    fn compaction_reuses_a_whole_unpaired_run_and_detaches_a_window() {
        let section = Section::new(vec![
            entry(b"a", 1, 1, Sign::Plus, 0), entry(b"a", 2, 2, Sign::Minus, 0), entry(b"b", 2, 2, Sign::Plus, 0),
        ]);
        let zone = section.zone_map(&[7; 32]);
        let merged = Section::merge([Section::default(), section.clone(), Section::default()], i64::MAX).unwrap();
        assert!(Arc::ptr_eq(&merged.data, &section.data));
        assert_eq!(merged.zone_map(&[7; 32]), zone);
        let range = prefix_range(b"a".to_vec());
        let clipped = Section::merge([section.view(&range)], i64::MIN).unwrap();
        assert!(clipped.holds_whole_run());
        assert_eq!(clipped.entries(), section.in_range(&range));
        assert!(!Arc::ptr_eq(&clipped.data, &section.data));
        assert!(Section::merge([Section::default()], 0).unwrap().is_empty());
    }

    #[test]
    fn a_pair_inside_one_run_still_checks_the_horizon_and_both_signs_for_duplicates() {
        let plus = entry(b"a", 1, 1, Sign::Plus, 0);
        let minus = entry(b"a", 1, 2, Sign::Minus, 0);
        let pair = Section::new(vec![plus.clone(), minus.clone()]);
        assert_eq!(Section::merge([pair.clone()], 19).unwrap(), pair);
        assert!(Section::merge([pair], 20).unwrap().is_empty());
        for repeated in [&plus, &minus] {
            for entries in [
                vec![repeated.clone(), repeated.clone()],
                vec![plus.clone(), minus.clone(), repeated.clone()],
            ] {
                assert_eq!(
                    Section::merge([Section::new(entries)], i64::MAX).unwrap_err().code,
                    crate::errors::DUPLICATE_INDEX_ENTRY,
                );
            }
        }
    }

    #[test]
    fn a_merge_cancels_a_pair_only_below_the_floor_and_refuses_a_twice_asserted_version() {
        let older = Section::new(vec![entry(b"a1", 1, 5, Sign::Plus, 0)]);
        let newer = Section::new(vec![entry(b"a1", 1, 9, Sign::Minus, 0)]);
        assert_eq!(Section::merge([older.clone(), newer.clone()], 80).unwrap().entries().len(), 2);
        assert!(Section::merge([older.clone(), newer], 90).unwrap().is_empty());
        assert!(Section::merge([older.clone(), older], 90).is_err());
    }

    #[test]
    fn cloned_section_shares_warm_zone_map_and_summary_blocks_and_a_view_holds_only_its_range() {
        use rtdb_storage_encoding::index_key::ordered_component;

        let make_temporal = |place: &[u8], suffix: u8, id: u8, from: i64, to: i64| {
            let mut key = ordered_component(place);
            key.push(suffix);
            let mut item = entry(&key, id, 2, Sign::Plus, i128::from(id));
            item.version.encode(&mut item.key);
            ValidSlice { from, to }.append(&mut item.key);
            item.payload = i64::MAX.to_be_bytes().to_vec();
            item
        };
        let mut items = Vec::new();
        for i in 0..80u8 {
            let place: &[u8] = if i < 40 { b"us" } else { b"eu" };
            items.push(make_temporal(place, i, i, 100 + i64::from(i), 200 + i64::from(i)));
        }
        let section = Section::decode(&Section::new(items).encode()).unwrap();
        let cloned = section.clone();

        let salt_a = [0x11u8; 32];
        let salt_b = [0x22u8; 32];
        let expected_a = crate::zone_map::SectionZoneMap::from_entries(section.entries(), &salt_a);
        let expected_b = crate::zone_map::SectionZoneMap::from_entries(section.entries(), &salt_b);
        assert_eq!(section.zone_map(&salt_a), expected_a);
        assert_eq!(cloned.zone_map(&salt_a), expected_a);
        assert_eq!(cloned.zone_map(&salt_b), expected_b);
        assert_eq!(expected_a.min_valid_from, 100);
        assert_eq!(expected_a.max_valid_to, 279);
        assert!(expected_a.may_match(
            Some(rtdb_storage_encoding::zone_label::label_mask(&salt_a, &[b"us".to_vec()])),
            Some(ValidSlice { from: 120, to: 130 }),
        ));
        assert!(!expected_a.may_match(
            Some(rtdb_storage_encoding::zone_label::label_mask(&salt_a, &[b"us".to_vec()])),
            Some(ValidSlice { from: 300, to: 400 }),
        ));

        let mask = EraseMask::default();
        let whole = (Vec::new(), Vec::new());
        let us_range = prefix_range(ordered_component(b"us"));
        let empty_range = prefix_range(ordered_component(b"ap"));
        assert_eq!(read(&[section.clone()], 5, &mask).count(&us_range, None), read(&[cloned.clone()], 5, &mask).count(&us_range, None));
        assert_eq!(section.view(&whole).read_bytes(), section.read_bytes());
        assert_eq!(section.view(&empty_range).read_bytes(), 0);
        assert!(section.view(&empty_range).is_empty());

        let copied = section.within(&us_range);
        let view = section.view(&us_range);
        assert_eq!(view, copied);
        assert_ne!(view, section);
        assert!(view.read_bytes() >= copied.read_bytes());
        assert!(view.read_bytes() < section.read_bytes());
        // Every way of reading a view stops at its window, whatever range the reader asks for.
        assert_eq!(view.in_range(&whole), copied.entries());
        assert_eq!(view.view(&whole), copied);
        assert_eq!(view.clone().into_entries(), copied.entries());
        assert_eq!(view.encode(), copied.encode());
        assert_eq!(view.retaining(|_| true), copied);
        let eu_range = prefix_range(ordered_component(b"eu"));
        assert!(view.view(&eu_range).is_empty());
        assert_eq!(read(&[view.clone()], 5, &mask).count(&whole, None), read(&[copied.clone()], 5, &mask).count(&whole, None));
        // The shared map is the run's: it may keep a view it could have pruned, and never prunes one that matches.
        assert_eq!(view.zone_map(&salt_a), expected_a);
        assert_eq!(view.zone_map(&salt_b), expected_b);
    }

    #[test]
    fn page_prefix_and_clock_skip_future_blocks_but_keep_counted_retractions() {
        let middle = 2 * SUMMARY_BLOCK_ENTRIES;
        let entries = (0..5 * SUMMARY_BLOCK_ENTRIES).map(|i| {
            let (id, at, sign, expiry) = match i.checked_sub(middle) {
                Some(0) => (1, 1, Sign::Plus, 120_i64),
                Some(1) => (2, 1, Sign::Plus, 130),
                Some(2) => (3, 1, Sign::Minus, 140),
                _ => (3, 2, Sign::Plus, 110),
            };
            let mut item = entry(&i.to_be_bytes(), id, at, sign, 1);
            item.version.encode(&mut item.key);
            ValidSlice { from: 0, to: 200 }.append(&mut item.key);
            item.payload = expiry.to_be_bytes().to_vec();
            item
        }).collect();
        let section = Section::new(entries);
        let range = (1_usize.to_be_bytes().to_vec(), (middle * 2 + 5).to_be_bytes().to_vec());
        let sections = [section.view(&range)];
        let all = (Vec::new(), Vec::new());
        let at = |i: usize| &section.entries()[i];
        let mask = EraseMask::new([at(middle).version]);
        let admitted = BTreeSet::from([at(middle).version, at(middle + 2).version]);
        let window = ValidSlice { from: 100, to: 101 };
        for (cut, first, clock) in [(0, None, None), (1, Some(middle + 2), Some(140)), (2, Some(1), Some(110))] {
            let reader = read(&sections, cut, &mask).with_admitted_versions(Some(&admitted));
            assert_eq!(reader.first_counted_key(&all), first.map(|i| at(i).key.as_slice()));
            assert_eq!(reader.total_boundary(&all, window, 100, true), clock);
            for direction in [ScanDirection::Forward, ScanDirection::Reverse] {
                let reading = front::Reading { direction, keys: 1, sliced: true };
                let mut reference = front::Front::new(cut, reading);
                reference.take(section.in_range(&range).iter().cloned());
                let expected = reference.into_section();
                let page = sections[0].front(&all, cut, reading);
                assert_eq!((page.held, page.stop), (expected.held, expected.stop));
            }
        }
    }

    #[test]
    fn a_total_boundary_ignores_retracted_and_expired_slices() {
        use rtdb_storage_encoding::index_key::ordered_component;

        let make = |suffix: u8, id: u8, at: u64, sign: Sign, from: i64, to: i64, expiry: i64| {
            let mut key = ordered_component(b"us");
            key.push(suffix);
            let mut item = entry(&key, id, at, sign, 1);
            item.version.encode(&mut item.key);
            ValidSlice { from, to }.append(&mut item.key);
            item.payload = expiry.to_be_bytes().to_vec();
            item
        };

        let section = Section::new(vec![
            // Past slice ending exactly at 100: ignored at at=100.
            make(1, 1, 1, Sign::Plus, 0, 100, i64::MAX),
            // Active slice [100, 200): contributes 200.
            make(2, 2, 1, Sign::Plus, 100, 200, i64::MAX),
            // Retracted future slice [120, 160): netted to zero, must not wake at 120.
            make(3, 3, 1, Sign::Plus, 120, 160, i64::MAX),
            make(3, 3, 2, Sign::Minus, 120, 160, i64::MAX),
            // Future slice expiring before it starts: ignored.
            make(4, 4, 1, Sign::Plus, 180, 240, 150),
            // Live future slice [250, 300): contributes 250 once active [100, 200) has passed.
            make(5, 5, 1, Sign::Plus, 250, 300, i64::MAX),
            // Active slice with earlier expiry 170: narrows boundary to 170 when live_at=100.
            make(6, 6, 1, Sign::Plus, 90, 220, 170),
        ]);
        let mask = EraseMask::default();
        let us_range = prefix_range(ordered_component(b"us"));
        let sections = [section];
        let reader = read(&sections, 5, &mask);
        let window = ValidSlice { from: 100, to: 101 };
        assert_eq!(reader.total_boundary(&us_range, window, 100, true), Some(120));
        assert_eq!(reader.total_boundary(&us_range, window, 100, false), Some(170));
        assert_eq!(reader.total_boundary(&us_range, window, 150, true), Some(170));
    }
}

/// The ordered entry key before its version and valid-time suffix.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    out is Some <==> layout::has_version_slice(entry@.len() as int),
    out matches Some(prefix) ==> layout::entry_prefix(entry@) == Some(prefix@),
))]
pub fn sliced_entry_key(entry: &[u8]) -> Option<&[u8]> {
    let (key, _) = ValidSlice::split(entry)?;
    let end = derive_step::key_end(key.len(), VersionId::ENCODED)?;
    let (prefix, _) = key.split_at_checked(end)?;
    #[cfg(all(verus_keep_ghost, feature = "verus"))]
    proof! { assert(prefix@ =~= entry@.take(entry@.len() - 56)); }
    Some(prefix)
}
