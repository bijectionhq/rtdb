//! The ordered-bytes store contract over one database.
//!
//! One relation holds the whole store: each entry's id is its key bytes and its
//! `v` cell holds the value bytes. Versions are the commit bases recorded in each
//! row's written-basis cell. The store knows no labels, worlds or indexes; its
//! callers encode them as keys.
//!
//! Reads go through a [`StoreReads`] prefetched for the request; writes are
//! staged on a [`crate::TransactionBuffer`].
//!
//! An append's writes may carry stamp placeholders ([`StoreWrite`]): 16 zero
//! bytes the resolver fills with the commit's [`StoreStamp`] at the ordering
//! point ([`stamp_writes`]). The placeholder rules are Bijection's
//! (`fact_store::persistence::stamp`), checked the same way here.

use std::{collections::{BTreeMap, BTreeSet}, ops::{Bound, RangeBounds}};

use ::store::{derive, persistence::derive_work};
use rtdb_format::data::StoredEvent;
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, EntityId, Iid, LineageKeys, Interval, Result, StructFields, TableIids, TableRef, Timestamp, Value, rtdb_v1::Basis};

use crate::{TransactionBuffer, fold_meta::{Cut, FoldMeta}, visibility::{WRITTEN_BASIS_COLUMN, cells, visible_version, written_basis}};

pub mod closure_fence;
mod effect_key;
pub mod epoch_claim;
mod epoch_presence;
pub use epoch_presence::EpochOwner;
mod epoch_index_backfill;
pub use epoch_index_backfill::{BACKFILL_CARRIER, BACKFILL_ORDINAL_BASE, EpochIndexPath, compact_epoch_owner_key};
mod page;
mod range;
pub mod sizes;
pub mod watch;
mod writer;
mod writer_fence;
pub use writer::{StoreWriterClaim, StoreWriterFence, StoreWriterHandoff};
pub(crate) use writer::StoreWriterState;
pub use store_filter::ValueFilter;

pub use effect_key::{STORE_RELATION, STORE_SCHEMA};
pub const VALUE_COLUMN: &str = "v";
pub const MAX_PAGE_ENTRIES: usize = 4096;

pub fn store_table() -> TableRef { TableRef::new(STORE_SCHEMA, STORE_RELATION) }

/// The store's order-preserving key index: one `_id`-keyed nomination each time a key becomes live. A range read
/// visits it in IID order and point-reads each nominated key from [`store_table`].
pub fn store_keys_table() -> TableRef { TableRef::new(STORE_SCHEMA, "keys") }

/// A key's IID in [`store_keys_table`]: its first 16 bytes, zero-padded. Keys sharing those bytes share the IID and
/// are told apart by the full key each nomination carries, so the index is read only as nominations, never as one
/// entity's history.
pub fn store_key_iid(key: &[u8]) -> Iid {
    let mut iid = [0; 16];
    let len = key.len().min(16);
    iid[..len].copy_from_slice(&key[..len]);
    Iid(iid)
}

/// The inclusive IID span of [`store_keys_table`] that holds every key of `[lo, hi)`; an empty `hi` is unbounded.
pub fn store_key_span(lo: &[u8], hi: &[u8]) -> (Iid, Iid) {
    (store_key_iid(lo), if hi.is_empty() { Iid::MAX } else { store_key_iid(hi) })
}

/// A half-open key range `[start, end)`. `None` leaves the end unbounded.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KeyRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl KeyRange {
    pub fn check(&self) -> Result<()> {
        let end_le_start = self.end.as_ref().is_some_and(|end| *end <= self.start);
        if !range::range_nonempty(end_le_start) {
            return Err(Anomaly::incorrect("rtdb.store/empty-range", "A key range must be nonempty"));
        }
        Ok(())
    }

    /// The part of this range a page resuming past `after` in the read's direction still reads, so that a page's
    /// prefetch starts at its cursor rather than at the range's start.
    pub fn page_range(&self, after: Option<&[u8]>, reverse: bool) -> KeyRange {
        match after.filter(|after| self.contains(after)) {
            Some(after) if reverse => KeyRange { start: self.start.clone(), end: Some(after.to_vec()) },
            Some(after) => KeyRange { start: [after, &[0]].concat(), end: self.end.clone() },
            None => self.clone(),
        }
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        let ge_start = key >= self.start.as_slice();
        let lt_end = self.end.as_ref().is_none_or(|end| key < end.as_slice());
        range::key_in_range(ge_start, lt_end)
    }

    /// The keys of this range past `after` in the read's direction: above it
    /// ascending, below it descending.
    fn bounds(&self, after: Option<&[u8]>, reverse: bool) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        let after_in_range = after.is_some_and(|after| self.contains(after));
        let (lower, upper) = range::continuation_bounds(
            self.start.clone(), self.end.clone(), after.map(<[u8]>::to_vec), after_in_range, reverse,
        );
        let lower = match lower {
            range::LowerBound::Included(key) => Bound::Included(key),
            range::LowerBound::Excluded(key) => Bound::Excluded(key),
        };
        let upper = match upper {
            range::UpperBound::Excluded(key) => Bound::Excluded(key),
            range::UpperBound::Unbounded => Bound::Unbounded,
        };
        (lower, upper)
    }
}

mod stamp;

pub use stamp::STAMP_BYTES;

/// A store commit's stamp: the writer's clock sampled at the ordering point,
/// in microseconds, and the commit's position.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StoreStamp {
    pub micros: i64,
    pub version: u64,
}

impl StoreStamp {
    /// Micros big-endian with the sign bit flipped, then the version
    /// big-endian: byte order is stamp order.
    pub fn encode(self) -> [u8; STAMP_BYTES] {
        stamp::encode(self.micros, self.version)
    }
}

/// One write of a store append: `value: None` deletes the key. A placeholder
/// is the offset of 16 zero bytes the resolver overwrites with the stamp.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoreWrite {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub key_stamp: Option<u32>,
    pub value_stamp: Option<u32>,
}

/// One atomic bounded-counter update of a store append over a 64-bit signed
/// big-endian integer stored at `key` (absent key = `0`). At the append's
/// version, the resolver adds `delta` and refuses the whole append if the sum
/// leaves `[min, max]` or overflows `i64`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoreBound {
    pub key: Vec<u8>,
    pub delta: i64,
    pub min: i64,
    pub max: i64,
}

/// Validate `bounds` before anything is ordered: every bound must have a
/// non-empty range (`min <= max`).
pub fn check_bounds(bounds: &[StoreBound]) -> Result<()> {
    for bound in bounds {
        if bound.min > bound.max {
            return Err(Anomaly::incorrect("rtdb.store/invalid-bound", "A store bound's min must not exceed its max"));
        }
    }
    Ok(())
}

/// Decode a stored 8-byte signed big-endian counter (`None` = `0`).
pub fn decode_bound_value(value: Option<&[u8]>) -> Result<i64> {
    match value {
        None => Ok(0),
        Some(bytes) => {
            let bytes: [u8; 8] = bytes.try_into().map_err(|_| {
                Anomaly::fault("rtdb.store/invalid-bound-value", "A store bound entry must hold an 8-byte big-endian i64")
            })?;
            Ok(i64::from_be_bytes(bytes))
        }
    }
}

fn invalid_placeholder(message: &'static str) -> Anomaly {
    Anomaly::incorrect("rtdb.store/invalid-stamp-placeholder", message)
}

/// The length of the partition prefix `key` starts with: a big-endian `u16`
/// length, then that many bytes.
fn partition_prefix_len(key: &[u8]) -> Option<usize> {
    let len = usize::from(u16::from_be_bytes(key.get(..2)?.try_into().ok()?));
    (key.len() >= 2 + len).then_some(2 + len)
}

fn placeholder(bytes: &[u8], offset: u32, floor: usize) -> Result<std::ops::Range<usize>> {
    let start = offset as usize;
    let end = start.checked_add(STAMP_BYTES).ok_or_else(|| invalid_placeholder("A stamp offset overflows"))?;
    if start < floor { return Err(invalid_placeholder("A key stamp placeholder lies inside the partition prefix")); }
    if end > bytes.len() { return Err(invalid_placeholder("A stamp placeholder lies outside its bytes")); }
    if bytes[start..end].iter().any(|byte| *byte != 0) {
        return Err(invalid_placeholder("A stamp placeholder is not 16 zero bytes"));
    }
    Ok(start..end)
}

fn key_region(write: &StoreWrite) -> Option<std::ops::Range<usize>> {
    write.key_stamp.map(|offset| offset as usize..offset as usize + STAMP_BYTES)
}

/// Whether `a` and `b`, one of them stamped, could land on one key: equal
/// lengths and equal bytes outside both placeholder regions.
fn could_collide(a: &StoreWrite, b: &StoreWrite) -> bool {
    let (ra, rb) = (key_region(a), key_region(b));
    let masked = |index: &usize| ra.as_ref().is_some_and(|r| r.contains(index)) || rb.as_ref().is_some_and(|r| r.contains(index));
    a.key.len() == b.key.len() && (0..a.key.len()).filter(|index| !masked(index)).all(|index| a.key[index] == b.key[index])
}

/// Every placeholder rule, decided from the request alone and before
/// anything is judged: in bounds, all zero, a key placeholder at or past the
/// partition prefix, a value placeholder on a value, and no stamped key that
/// could land on another write's key whatever the stamp.
pub fn check_placeholders(writes: &[StoreWrite]) -> Result<()> {
    let mut offsets = Vec::new();
    for write in writes {
        if let Some(offset) = write.key_stamp {
            let prefix = partition_prefix_len(&write.key)
                .ok_or_else(|| invalid_placeholder("A stamped key starts with a whole partition prefix"))?;
            placeholder(&write.key, offset, prefix)?;
            offsets.push(offset as usize);
        }
        if let Some(offset) = write.value_stamp {
            let value = write.value.as_deref().ok_or_else(|| invalid_placeholder("A value stamp placeholder needs a value"))?;
            placeholder(value, offset, 0)?;
        }
    }
    if offsets.is_empty() { return Ok(()); }
    offsets.sort_unstable();
    offsets.dedup();
    let mut buckets = BTreeMap::<Vec<u8>, Vec<&StoreWrite>>::new();
    for write in writes {
        let mut masked = write.key.clone();
        for offset in &offsets {
            if let Some(region) = masked.get_mut(*offset..offset + STAMP_BYTES) { region.fill(0); }
        }
        buckets.entry(masked).or_default().push(write);
    }
    for bucket in buckets.values() {
        for (index, a) in bucket.iter().enumerate() {
            for b in &bucket[index + 1..] {
                if (a.key_stamp.is_some() || b.key_stamp.is_some()) && could_collide(a, b) {
                    return Err(invalid_placeholder("A stamped key could collide with another write of the append"));
                }
            }
        }
    }
    Ok(())
}

/// `writes` with every placeholder filled with `stamp`, as `(key, value)`.
pub fn stamp_writes(writes: &[StoreWrite], stamp: StoreStamp) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
    check_placeholders(writes)?;
    let encoded = stamp.encode();
    Ok(writes.iter().map(|write| {
        let mut key = write.key.clone();
        if let Some(offset) = write.key_stamp { stamp::fill(&mut key, offset as usize, &encoded); }
        let value = write.value.clone().map(|mut value| {
            if let Some(offset) = write.value_stamp {
                stamp::fill(&mut value, offset as usize, &encoded);
            }
            value
        });
        (key, value)
    }).collect())
}

fn invalid_derive(message: &'static str) -> Anomaly {
    Anomaly::incorrect("rtdb.store/invalid-derive", message)
}

fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// Decode and validate every derived write of a store append before ordering:
/// partition/world confinement, placeholder bounds and non-overlap with plain
/// writes.
pub fn check_derives(derives: &[Vec<u8>], writes: &[StoreWrite]) -> Result<Vec<derive::Derive>> {
    let mut decoded = Vec::with_capacity(derives.len());
    for raw in derives {
        let derive = derive::Derive::decode(raw).map_err(|error| invalid_derive(error.message))?;
        derive::check(&derive).map_err(|error| invalid_derive(error.message))?;
        if closure_fence::derives_closure_state(&derive) {
            return Err(invalid_derive("A derive cannot target native closure state"));
        }
        decoded.push(derive);
    }
    derive::check_plain_overlap(&decoded, writes.iter().map(|write| write.key.as_slice()))
        .map_err(|error| invalid_derive(error.message))?;
    Ok(decoded)
}

/// Check that the selected fixed keys occur in the primary and that its
/// alternative writes cannot make another claim or change a prior line.
pub fn check_denial_derives(
    primary: &[derive::Derive],
    claims: &std::collections::BTreeSet<Vec<u8>>,
    derives: &[Vec<u8>],
    writes: &[StoreWrite],
) -> Result<Vec<derive::Derive>> {
    use derive::{DeriveMode, EntryKind};
    let mut matched = std::collections::BTreeSet::new();
    for derive in primary {
        if let DeriveMode::Replace { entries, .. } = &derive.mode {
            for entry in entries.iter().filter(|entry| entry.kind == EntryKind::Claim && claims.contains(&entry.identity)) {
                if entry.key_stamp.is_some() || !entry.key_instants.is_empty()
                    || !derive::same_place(&entry.identity, &derive.manifest_prefix) {
                    return Err(invalid_derive("A denial must select fixed claim keys in the deriving place"));
                }
                matched.insert(entry.identity.clone());
            }
        }
    }
    if &matched != claims {
        return Err(invalid_derive("A denial selects an unknown claim"));
    }
    let decoded = check_derives(derives, writes)?;
    if !decoded.iter().all(|derive| matches!(&derive.mode, DeriveMode::Replace { entries, .. }
        if entries.iter().all(|entry| entry.kind != EntryKind::Claim)))
    {
        return Err(invalid_derive("A denial may only derive claim-free replacements"));
    }
    Ok(decoded)
}

/// Definitive refusal when an append's declared or physical ordered derivation
/// work exhausts its per-append budget.
pub const STORE_DERIVATION_WORK_BOUND: &str = "rtdb.store/derivation-work-bound";
/// Default per-append ordered derivation work capacity, shared with Bijection's
/// reference Store writer.
pub const MAX_ORDERED_DERIVE_WORK: u64 = derive_work::MAX_ORDERED_DERIVE_WORK;

pub fn derivation_work_bound() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Busy,
        STORE_DERIVATION_WORK_BOUND,
        "The ordered Store derivation work exceeds its budget",
    )
    .with_kind(AnomalyKind::ProgramLimitExceeded)
}

/// One ordered append's single declining derivation work reservation, shared
/// across declared work, primary derivation, claim judgement, and denial
/// derivation.
pub struct DeriveWorkBudget {
    inner: derive_work::OrderedDeriveWork,
}

impl DeriveWorkBudget {
    /// Admit the declared derivation work of an append (primary and any denial
    /// derives) against the default per-append capacity.
    pub fn admit<'a>(derives: impl IntoIterator<Item = &'a derive::Derive>) -> Result<Self> {
        Self::admit_with_capacity(derives, MAX_ORDERED_DERIVE_WORK)
    }

    /// Admit the declared derivation work of an append against an explicit
    /// capacity.
    pub fn admit_with_capacity<'a>(
        derives: impl IntoIterator<Item = &'a derive::Derive>,
        capacity: u64,
    ) -> Result<Self> {
        let inner = derive_work::OrderedDeriveWork::admit_derives(derives, capacity)
            .map_err(|_| derivation_work_bound())?;
        Ok(Self { inner })
    }

    /// Charge a visited physical entry (live or tombstone), overlay entry, or
    /// emitted write before retaining or emitting it.
    pub fn record_entry(&mut self, key: &[u8], value_bytes: usize) -> Result<()> {
        self.inner.record_entry(key, value_bytes).map_err(|_| derivation_work_bound())
    }

    pub fn remaining(&self) -> u64 {
        self.inner.remaining()
    }
}

fn retain_emitted(
    out: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
    overlay: Option<&mut BTreeMap<Vec<u8>, usize>>,
    emitted: Vec<derive::EmittedWrite>,
    work: &mut DeriveWorkBudget,
) -> Result<()> {
    let mut overlay = overlay;
    for write in emitted {
        work.record_entry(&write.key, write.value.as_ref().map_or(0, Vec::len))?;
        let index = out.len();
        if let Some(overlay) = overlay.as_deref_mut() {
            overlay.insert(write.key.clone(), index);
        }
        out.push((write.key, write.value));
    }
    Ok(())
}

/// Resolve every derived write against `view` at `stamp`, returning the
/// concrete `(key, value)` mutations to apply before plain writes (T3).
pub fn resolve_derives(
    view: &StoreView<'_>,
    derives: &[derive::Derive],
    stamp: StoreStamp,
    work: &mut DeriveWorkBudget,
) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
    let mut native = Vec::new();
    let writes = resolve_derives_with_maintenance(view, derives, stamp, work, &mut native)?;
    if !native.is_empty() { return Err(epoch_presence::refuse_maintenance()); }
    Ok(writes)
}

pub fn resolve_derives_with_maintenance(
    view: &StoreView<'_>, derives: &[derive::Derive], stamp: StoreStamp, work: &mut DeriveWorkBudget,
    native: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
    resolve_derives_capturing(view, derives, stamp, work, &BTreeMap::new(), None, native, |_, _, _, _| {})
}

pub fn resolve_derives_capturing(
    view: &StoreView<'_>,
    derives: &[derive::Derive],
    stamp: StoreStamp,
    work: &mut DeriveWorkBudget,
    epoch_presence_owners: &BTreeMap<Vec<u8>, EpochOwner>,
    backfill_path: Option<EpochIndexPath>,
    epoch_presence_writes: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
    mut capture: impl FnMut(&derive::Derive, &derive::Manifest, u64, &derive::Applied),
) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
    if derives.is_empty() {
        return Ok(Vec::new());
    }
    let stamp_bytes = stamp.encode();
    let mut out: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
    let has_removal = derives
        .iter()
        .any(|derive| matches!(derive.mode, derive::DeriveMode::Purge { .. } | derive::DeriveMode::Close { .. }));
    let mut overlay = has_removal.then(BTreeMap::<Vec<u8>, usize>::new);
    let mut ordinal = derive::DERIVE_ORDINAL_BASE;
    let mut next_backfill_inventory = BACKFILL_ORDINAL_BASE;
    let mut pending_manifests: BTreeMap<Vec<u8>, Vec<(Vec<u8>, derive::Manifest)>> = BTreeMap::new();
    let mut staged_owners: BTreeMap<Vec<u8>, EpochOwner> = BTreeMap::new();
    let mut purged_prefixes = std::collections::BTreeSet::<Vec<u8>>::new();

    for derive in derives {
        match &derive.mode {
            derive::DeriveMode::Replace { .. } | derive::DeriveMode::Backfill { .. } => {
                let mut previous = derive::Manifest::empty();
                let enrolled_owner = epoch_presence_owners.get(&derive.manifest_prefix).copied();
                let mut previous_key = None;
                let mut staged_prior_owner = None;
                for level in &derive.levels {
                    if level.through.is_none() {
                        if let Some(list) = pending_manifests.get(&level.prefix)
                            && let Some((key, last)) = list.last()
                        {
                            work.record_entry(key, last.encoded_len())?;
                            previous = last.clone();
                            previous_key = Some(key.as_slice());
                            staged_prior_owner = staged_owners.get(key).copied();
                            break;
                        }
                        if purged_prefixes.contains(&level.prefix) {
                            break;
                        }
                    }
                    let range = match &level.through {
                        None => KeyRange { start: level.prefix.clone(), end: prefix_successor(&level.prefix) },
                        Some(through) => KeyRange {
                            start: level.prefix.clone(),
                            end: Some([level.prefix.as_slice(), through.as_slice(), &[0xff; 8], &[0x00]].concat()),
                        },
                    };
                    if let Some((key, raw)) = latest_in_range(view, &range, work)? {
                        previous_key = Some(key);
                        previous = derive::Manifest::decode(raw)
                            .map_err(|error| Anomaly::fault("rtdb.store/corrupt-derive-manifest", error.message))?;
                        break;
                    }
                }
                let epoch_owner = if let Some(owner) = enrolled_owner {
                    epoch_presence::prepare(view, work, derive, previous_key, &mut previous, &owner)?;
                    Some(owner)
                } else {
                    let owner = match (previous_key, staged_prior_owner) {
                        (_, Some(owner)) => Some(owner),
                        (Some(key), None) => epoch_presence::prior_owner(view, work, &derive.manifest_prefix, key)?,
                        (None, None) => None,
                    };
                    if backfill_path.is_none() && !epoch_presence::permits_unenrolled_rewrite(owner.is_some(), derive) {
                        return Err(epoch_presence::refuse_maintenance());
                    }
                    owner
                };
                // A closed line takes no further write (Bijection
                // aggregates-close-2): no version is stored over it.
                if previous.closed {
                    continue;
                }
                // Total: the outcome never depends on the manifest (P8).
                let applied = if let (Some(path), Some(owner)) = (backfill_path, epoch_owner) {
                    epoch_index_backfill::apply(view, work, derive, &previous, &owner, path, stamp, ordinal,
                        &mut next_backfill_inventory, epoch_presence_writes)?
                } else { match &derive.mode {
                    derive::DeriveMode::Replace { interval, entries } => {
                        epoch_claim::prepare(view, work, &derive.manifest_prefix, &mut previous, entries)?;
                        let valid = derive::resolve_interval(*interval, stamp.micros);
                        derive::apply(&derive.manifest_prefix, &previous, valid, entries, stamp_bytes, ordinal)
                    },
                    // A path backfill's history entries, joining the line's
                    // inventory (Bijection erase-derive).
                    derive::DeriveMode::Backfill { writes } => derive::backfill(&derive.manifest_prefix, &previous, writes, ordinal),
                    derive::DeriveMode::Purge { .. } | derive::DeriveMode::Close { .. } => unreachable!("matched above"),
                }};
                ordinal = applied.next_ordinal;
                capture(derive, &previous, ordinal, &applied);
                retain_emitted(&mut out, overlay.as_mut(), applied.writes, work)?;
                let manifest_key = derive::stamped_key(&derive.manifest_prefix, &stamp_bytes, ordinal);
                if let Some(owner) = epoch_owner {
                    let write = epoch_presence::publication(&manifest_key, &owner);
                    work.record_entry(&write.0, owner.len())?;
                    epoch_presence_writes.push(write);
                    staged_owners.insert(manifest_key.clone(), owner);
                }
                ordinal = ordinal.wrapping_add(1);
                work.record_entry(&manifest_key, applied.manifest.encoded_len())?;
                if let Some(overlay) = overlay.as_mut() {
                    overlay.insert(manifest_key.clone(), out.len());
                }
                out.push((manifest_key.clone(), Some(applied.manifest.encode())));
                pending_manifests.entry(derive.manifest_prefix.clone()).or_default().push((manifest_key, applied.manifest));
            },
            // A unit's closure and an erasure remove the row's derived
            // history at every cut and rebase the compaction bases that
            // folded some of it, reading the store here, at the ordering
            // point, through the shared derive.
            derive::DeriveMode::Purge { bases } | derive::DeriveMode::Close { bases } => {
                if backfill_path.is_some() { return Err(epoch_index_backfill::invalid()); }
                let mut stored = Vec::new();
                if !purged_prefixes.contains(&derive.manifest_prefix) {
                    let range = KeyRange { start: derive.manifest_prefix.clone(), end: prefix_successor(&derive.manifest_prefix) };
                    visit_store_entries(view, &range, work, |key, raw| {
                        let manifest = derive::Manifest::decode(raw)
                            .map_err(|error| Anomaly::fault("rtdb.store/corrupt-derive-manifest", error.message))?;
                        stored.push((key.to_vec(), manifest));
                        Ok(())
                    })?;
                }
                if let Some(in_append) = pending_manifests.remove(&derive.manifest_prefix) {
                    for (key, manifest) in in_append {
                        work.record_entry(&key, manifest.encoded_len())?;
                        stored.push((key, manifest));
                    }
                }
                let mut settled = BTreeMap::new();
                let mut saw_owned_manifest = false;
                for (key, manifest) in &mut stored {
                    let owner = match staged_owners.remove(key) {
                        Some(owner) => Some(owner),
                        None => epoch_presence::prior_owner(view, work, &derive.manifest_prefix, key)?,
                    };
                    let Some(owner) = owner else {
                        // An unowned successor may contain effects that did
                        // not participate in the protected retirement.
                        if saw_owned_manifest { return Err(epoch_presence::refuse_maintenance()); }
                        continue;
                    };
                    saw_owned_manifest = true;
                    let purge = matches!(derive.mode, derive::DeriveMode::Purge { .. });
                    let retired = match settled.get(&owner) {
                        Some(&retired) => retired,
                        None => {
                            let retired = purge && epoch_presence::settled(view, work, &owner)?;
                            settled.insert(owner, retired);
                            retired
                        },
                    };
                    if !epoch_presence::permits_owned_cleanup(purge, retired) {
                        return Err(epoch_presence::refuse_maintenance());
                    }
                    epoch_presence::retire_manifest(work, key, manifest, epoch_presence_writes)?;
                }
                purged_prefixes.insert(derive.manifest_prefix.clone());
                let overlay_ref = overlay.as_ref().expect("removal derives build an overlay index");
                let mut lookup = |start: &[u8], end: &[u8]| -> std::result::Result<Vec<(Vec<u8>, Vec<u8>)>, Removal> {
                    if start >= end {
                        return Ok(Vec::new());
                    }
                    let range = KeyRange { start: start.to_vec(), end: Some(end.to_vec()) };
                    let mut held: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
                    visit_store_entries(view, &range, work, |key, value| {
                        held.insert(key.to_vec(), value.to_vec());
                        Ok(())
                    })
                    .map_err(Removal::Store)?;
                    // This append's earlier derived writes, in order.
                    for (key, &index) in overlay_ref.range::<[u8], _>((Bound::Included(start), Bound::Excluded(end))) {
                        let value = &out[index].1;
                        work.record_entry(key, value.as_ref().map_or(0, Vec::len))
                            .map_err(Removal::Store)?;
                        match value {
                            Some(value) => held.insert(key.clone(), value.clone()),
                            None => held.remove(key),
                        };
                    }
                    Ok(held.into_iter().collect())
                };
                if matches!(derive.mode, derive::DeriveMode::Purge { .. }) {
                    let emitted = derive::purge::<Removal>(&derive.manifest_prefix, &stored, bases, &mut lookup).map_err(Removal::anomaly)?;
                    retain_emitted(&mut out, overlay.as_mut(), emitted, work)?;
                    continue;
                }
                // A successful close replaces the old manifests with
                // one closed version at this append's position.
                let Some((emitted, closed)) = derive::close::<Removal>(&derive.manifest_prefix, &stored, bases, &mut lookup).map_err(Removal::anomaly)? else {
                    if !stored.is_empty() {
                        pending_manifests.insert(derive.manifest_prefix.clone(), stored);
                    }
                    continue;
                };
                retain_emitted(&mut out, overlay.as_mut(), emitted, work)?;
                let manifest_key = derive::stamped_key(&derive.manifest_prefix, &stamp_bytes, ordinal);
                ordinal = ordinal.wrapping_add(1);
                work.record_entry(&manifest_key, closed.encoded_len())?;
                if let Some(overlay) = overlay.as_mut() {
                    overlay.insert(manifest_key.clone(), out.len());
                }
                out.push((manifest_key.clone(), Some(closed.encode())));
                pending_manifests.insert(derive.manifest_prefix.clone(), vec![(manifest_key, closed)]);
            },
        }
    }
    Ok(out)
}

/// Replay an ordinary Store maintenance request if it can touch a native
/// epoch owner, even if the retained record omits the protected effect.
pub fn has_epoch_presence_maintenance(view: &StoreView<'_>, derives: &[derive::Derive]) -> Result<bool> {
    if derives.is_empty() { return Ok(false); }
    for derive in derives {
        let removal = matches!(derive.mode, derive::DeriveMode::Purge { .. } | derive::DeriveMode::Close { .. });
        for level in derive.levels.iter().map(|level| (level.prefix.as_slice(), level.through.as_ref()))
            .chain(removal.then_some((derive.manifest_prefix.as_slice(), None)))
        {
            let (prefix, through) = level;
            let end = match through {
                None => prefix_successor(prefix),
                Some(through) => Some([prefix, through.as_slice(), &[0xff; 8], &[0x00]].concat()),
            };
            let range = KeyRange { start: prefix.to_vec(), end };
            for (key, events) in view.entries(&range, None, true)? {
                if view.visible(events).is_none() { continue; }
                if epoch_presence::owns_manifest(view, key)? { return Ok(true); }
                if !removal { break; }
            }
        }
    }
    Ok(false)
}

/// Why a derived removal (`derive::close`, `derive::purge`)
/// failed: the store's own read, or a stored record that does not match its
/// path's lanes.
enum Removal {
    Store(Anomaly),
    Corrupt(derive::DeriveError),
}

impl From<derive::DeriveError> for Removal {
    fn from(error: derive::DeriveError) -> Self {
        Self::Corrupt(error)
    }
}

impl Removal {
    fn anomaly(self) -> Anomaly {
        match self {
            Self::Store(anomaly) => anomaly,
            Self::Corrupt(error) => Anomaly::fault("rtdb.store/corrupt-derived-record", error.message),
        }
    }
}

/// Find the newest live entry in `range` descending, charging every visited
/// tombstone and the matching live entry without page buffering or lookahead.
fn latest_in_range<'a>(
    view: &StoreView<'a>,
    range: &KeyRange,
    work: &mut DeriveWorkBudget,
) -> Result<Option<(&'a [u8], &'a [u8])>> {
    range.check()?;
    for (key, events) in view.entries(range, None, true)? {
        match view.visible(events) {
            Some(event) => {
                let value = value_of(event)?;
                work.record_entry(key, value.len())?;
                return Ok(Some((key, value)));
            },
            None => work.record_entry(key, 0)?,
        }
    }
    Ok(None)
}

/// Visit every key in `range` ascending, charging tombstones and live entries
/// before the caller decodes or retains any live entry.
fn visit_store_entries<'a>(
    view: &StoreView<'a>,
    range: &KeyRange,
    work: &mut DeriveWorkBudget,
    mut on_live: impl FnMut(&'a [u8], &'a [u8]) -> Result<()>,
) -> Result<()> {
    range.check()?;
    for (key, events) in view.entries(range, None, false)? {
        match view.visible(events) {
            Some(event) => {
                let value = value_of(event)?;
                work.record_entry(key, value.len())?;
                on_live(key, value)?;
            },
            None => work.record_entry(key, 0)?,
        }
    }
    Ok(())
}

/// The first derive whose unique claim (`EntryKind::Claim`, Bijection T7-4)
/// counts a second claimant once `derived` (the append's derived writes,
/// in order, from [`resolve_derives`]) applies over `view`: each claim's
/// filled key, read at every level it inherits, judged by
/// `derive::claim_exceeded`. One judgment, at the ordering point; a
/// refusal writes nothing.
pub fn claim_refused(
    view: &StoreView<'_>,
    derives: &[derive::Derive],
    derived: &[(Vec<u8>, Option<Vec<u8>>)],
    stamp: StoreStamp,
    selects: impl Fn(&[u8]) -> bool,
    work: &mut DeriveWorkBudget,
) -> Result<Option<usize>> {
    let stamp_bytes = stamp.encode();
    let mut overlay: Option<BTreeMap<&[u8], Option<&[u8]>>> = None;
    for (index, derive) in derives.iter().enumerate() {
        for (identity, coverage) in derive::claims(derive, &stamp_bytes) {
            if !selects(&identity) {
                continue;
            }
            let overlay = overlay.get_or_insert_with(|| {
                derived.iter().map(|(key, value)| (key.as_slice(), value.as_deref())).collect()
            });
            let mut records = Vec::new();
            for (level, through) in derive::claim_levels(derive, &identity) {
                let range = KeyRange { start: level.clone(), end: prefix_successor(&level) };
                let mut held: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
                visit_store_entries(view, &range, work, |key, value| {
                    held.insert(key.to_vec(), value.to_vec());
                    Ok(())
                })?;
                // This append's own records lie at the target's place only (P10).
                if through.is_none() {
                    for (key, value) in overlay.range::<[u8], _>((Bound::Included(level.as_slice()), Bound::Unbounded)) {
                        if !key.starts_with(&level) {
                            break;
                        }
                        work.record_entry(key, value.map_or(0, <[u8]>::len))?;
                        match value {
                            Some(value) => held.insert(key.to_vec(), value.to_vec()),
                            None => held.remove(*key),
                        };
                    }
                }
                records.extend(held.iter().filter_map(|(key, value)| derive::claim_record(&level, through.as_ref(), key, value)));
            }
            if derive::claim_exceeded(&records, coverage) {
                return Ok(Some(index));
            }
        }
    }
    Ok(None)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreRead {
    pub range: KeyRange,
    /// Resume strictly past this key, in the read's direction.
    pub after: Option<Vec<u8>>,
    pub limit: usize,
    pub projection: Projection,
    /// Return only entries whose whole value passes this filter, evaluated
    /// before the projection; `limit` counts returned entries.
    /// Bijection defines the filter; this crate only runs it.
    pub filter: Option<store_filter::ValueFilter>,
    /// Descend by key; `limit` then counts from the range's end. A reverse
    /// page equals the ascending page of the same range reversed.
    pub reverse: bool,
}

/// What a read returns of each value. Each equals projecting the whole value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Projection {
    #[default]
    Values,
    Keys,
    /// The bytes `[start, start + len)` of each value, clipped to its length.
    Slice { start: u32, len: u32 },
}

impl Projection {
    pub fn apply(self, value: &[u8]) -> Option<Vec<u8>> {
        match self {
            Self::Values => Some(value.to_vec()),
            Self::Keys => None,
            Self::Slice { start, len } => {
                let start = (start as usize).min(value.len());
                let end = start.saturating_add(len as usize).min(value.len());
                Some(value[start..end].to_vec())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreEntry {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub written: Basis,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorePage {
    pub cut: Cut,
    pub entries: Vec<StoreEntry>,
    /// Present when the limit stopped the page: resume past this key (the
    /// last returned, so the smallest on a reverse read).
    pub resume: Option<Vec<u8>>,
}

pub fn invalid_store_value() -> Anomaly {
    Anomaly::fault("rtdb.store/invalid-entry", "A store entry must hold a binary id and a binary value")
}

pub(crate) fn value_of(event: &StoredEvent) -> Result<&[u8]> {
    match cells(event).and_then(|cells| cells.get(VALUE_COLUMN)) {
        Some(Value::Binary(value)) => Ok(value),
        _ => Err(invalid_store_value()),
    }
}

/// The rows a store request reads, prefetched before it is resolved (the reads lane's `ReadSet`).
pub trait StoreReads {
    /// Every event of the entity `iid` in `table`, newest first.
    fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]>;
    /// Every key in `[lo, hi)` of `table` with its events newest first, ascending by key; an empty `hi` is unbounded.
    fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]>;
}

/// The position that wrote a row version: its written-basis cell, else its event position.
fn written_position(event: &StoredEvent) -> Option<u64> {
    written_basis(event).map(Basis::position)
        .or_else(|| event.position.and_then(|position| u64::try_from(position.transaction.0).ok()))
}

/// The ordered store as of one cut, read through a request's prefetched rows.
pub struct StoreView<'a> {
    reads: &'a dyn StoreReads,
    meta: &'a FoldMeta,
    cut: Cut,
    iids: TableIids,
}

impl<'a> StoreView<'a> {
    pub fn new(reads: &'a dyn StoreReads, meta: &'a FoldMeta, cut: Cut, lineage_keys: &LineageKeys) -> Self {
        Self { reads, meta, cut, iids: lineage_keys.table(&store_table()) }
    }

    pub fn cut(&self) -> Cut { self.cut }
    pub fn meta(&self) -> &'a FoldMeta { self.meta }

    /// The entity's events written at or before this view's cut, newest first.
    fn at_cut(&self, events: &'a [StoredEvent]) -> &'a [StoredEvent] {
        let newer = events.iter().take_while(|event| written_position(event).is_some_and(|at| at > self.cut.basis.position())).count();
        &events[newer..]
    }

    /// The live version among an entity's events at this view's cut.
    pub(crate) fn visible(&self, events: &'a [StoredEvent]) -> Option<&'a StoredEvent> {
        visible_version(self.at_cut(events), self.cut.system_time, None, &BTreeSet::new())
    }

    /// The live version of the store row `key` at this view's cut.
    pub fn row(&self, key: &[u8]) -> Result<Option<&'a StoredEvent>> {
        let events = self.reads.point(&store_table(), self.iids.of(&EntityId::Binary(key.to_vec())))?;
        Ok(self.visible(events))
    }

    /// The keys of `range` past `after` in the read's direction, each with its events.
    pub(crate) fn entries(
        &self, range: &KeyRange, after: Option<&[u8]>, reverse: bool,
    ) -> Result<Box<dyn Iterator<Item = (&'a [u8], &'a [StoredEvent])> + 'a>> {
        let read = range.page_range(after, reverse);
        let all = self.reads.range(&store_table(), &read.start, read.end.as_deref().unwrap_or_default())?;
        let bounds = range.bounds(after, reverse);
        let entries = all.iter().filter(move |(key, _)| bounds.contains(key))
            .map(|(key, events)| (key.as_slice(), events.as_slice()));
        Ok(if reverse { Box::new(entries.rev()) } else { Box::new(entries) })
    }

    /// One page of live entries in `read.range` at this view's cut, ascending
    /// or (`read.reverse`) descending by key.
    pub fn store_page(&self, read: &StoreRead) -> Result<StorePage> {
        self.require_closure_ready(&read.range)?;
        self.store_page_unchecked(read)
    }

    /// The closure scanner may inspect only the native presence base keys
    /// for the Root path whose exact signed delta it is retiring.
    pub fn presence_fold_bases(&self, place: ::store::layout::Place, relation: &str, path: &str) -> Result<Vec<StoreEntry>> {
        if place.world != ::store::layout::ROOT_WORLD { return Err(invalid_store_value()); }
        let range = ::store::keys::presence_bases(place, relation, path);
        Ok(self.store_page_unchecked(&StoreRead {
            range: KeyRange { start: range.start, end: range.end }, after: None, limit: 2,
            projection: Projection::Keys, filter: None, reverse: false,
        })?.entries)
    }

    pub(crate) fn store_page_unchecked(&self, read: &StoreRead) -> Result<StorePage> {
        let limit = read.limit.clamp(1, MAX_PAGE_ENTRIES);
        let visible = self.entries(&read.range, read.after.as_deref(), read.reverse)?.filter_map(|(key, events)| {
            let event = self.visible(events)?;
            let whole = match (&read.filter, read.projection) {
                (None, Projection::Keys) => None,
                _ => match value_of(event) {
                    Ok(value) => Some(value),
                    Err(error) => return Some(Err(error)),
                },
            };
            if let (Some(filter), Some(whole)) = (&read.filter, whole)
                && !filter.matches(whole)
            {
                return None;
            }
            let Some(written) = written_basis(event) else { return Some(Err(invalid_store_value())); };
            let value = whole.and_then(|whole| read.projection.apply(whole));
            Some(Ok(StoreEntry { key: key.to_vec(), value, written }))
        });
        let (entries, more) = page::collect_page(visible, limit)?;
        let resume = if more { entries.last().map(|entry| entry.key.clone()) } else { None };
        Ok(StorePage { cut: self.cut, entries, resume })
    }

    /// The live value of `key` in the ordered-bytes store at this view's cut,
    /// or `None` if absent.
    pub fn store_value(&self, key: &[u8]) -> Result<Option<&'a [u8]>> {
        self.row(key)?.map(value_of).transpose()
    }

    /// The first key in `range` written or deleted after `since`, if any.
    /// This is the whole conflict condition of a store append.
    pub fn store_written_since(&self, range: &KeyRange, since: Basis) -> Result<Option<Vec<u8>>> {
        range.check()?;
        self.meta.require_store_history(since)?;
        for (key, events) in self.entries(range, None, false)? {
            if events.iter().any(|event| written_position(event).is_none_or(|at| at > since.position())) {
                return Ok(Some(key.to_vec()));
            }
        }
        Ok(None)
    }

    pub fn check_store_purge_guards(&self, since: Basis, keep_from: u64, reads: &[KeyRange]) -> Result<()> {
        if keep_from > since.position() {
            return Err(Anomaly::incorrect("rtdb.store/purge-floor-ahead", "A purge floor cannot exceed its basis"));
        }
        for range in reads {
            range.check()?;
        }
        self.meta.require_local_custody()?;
        if self.meta.has_custody_groups() || self.meta.has_visibility_history() {
            return Err(Anomaly::unsupported("rtdb.store/unsupported", "The ordered-bytes store serves only an unlabelled database"));
        }
        self.meta.require_store_history(since)?;
        self.meta.require_applied(since)?;
        for (read, range) in reads.iter().enumerate() {
            if self.store_written_since(range, since)?.is_some() {
                return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/purge-guard",
                    "A write followed the purge plan's observation")
                    .with_context("read", (read as u64).into()));
            }
        }
        Ok(())
    }
}

/// Stages store mutations at `at` on `transaction`: a put is valid from the commit's system time onward and records
/// its written basis; `None` deletes the key from then on.
pub fn stage_store_writes(
    transaction: &mut TransactionBuffer, at: Cut, writes: impl IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>,
) -> Result<()> {
    let valid = Interval::new(at.system_time, Timestamp::MAX)?;
    for (key, value) in writes {
        let id = EntityId::Binary(key);
        match value {
            Some(value) => transaction.put(store_table(), StructFields::from([
                ("_id".into(), id.as_value()),
                (VALUE_COLUMN.into(), Value::Binary(value)),
                (WRITTEN_BASIS_COLUMN.into(), Value::Binary(at.basis.to_bytes().to_vec())),
            ]), valid)?,
            None => transaction.delete(store_table(), &id, valid)?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_format::data::StoredOperation;
    use rtdb_types::{EventPosition, TxId};

    use super::*;

    const INCARNATION: [u8; 16] = [7; 16];

    /// The SHA-256 of Bijection's `crates/fact_store/src/persistence/filter.rs`.
    /// Bijection's `fact_store` pins the same digest of its own copy
    /// (`persistence::tests::the_store_filter_matches_rtdbs_vendored_copy`),
    /// so a change on either side alone fails a test. Change the filter in
    /// Bijection, copy it to `vendor/bijection-store-filter/src/lib.rs` and
    /// update both pins in the paired commits.
    const BIJECTION_STORE_FILTER_SHA256: &str = "2c3d799315a33af3f086db6cb9a461a304293f6f567ab354870e960bdc3d191d";

    #[test]
    fn the_vendored_store_filter_is_bijections_pinned_copy() {
        use sha2::{Digest, Sha256};
        let source = include_bytes!("../../../vendor/bijection-store-filter/src/lib.rs");
        let digest = Sha256::digest(source).iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        assert_eq!(digest, BIJECTION_STORE_FILTER_SHA256, "vendor/bijection-store-filter drifted from Bijection's filter.rs");
    }

    fn cut(position: u64) -> Cut {
        Cut { basis: Basis::new(INCARNATION, position), system_time: Timestamp(position as i64 * 10) }
    }

    fn event(at: Cut, value: Option<&[u8]>) -> StoredEvent {
        let operation = match value {
            Some(value) => StoredOperation::Put(StructFields::from([
                (VALUE_COLUMN.into(), Value::Binary(value.to_vec())),
                (WRITTEN_BASIS_COLUMN.into(), Value::Binary(at.basis.to_bytes().to_vec())),
            ])),
            None => StoredOperation::Delete,
        };
        StoredEvent {
            position: Some(EventPosition { transaction: TxId(at.basis.position() as i64), ordinal: 0 }), origin: None,
            entity_key: None, iid: Iid::default(), system_from: at.system_time, commit_position: 0,
            valid_time: Interval::new(at.system_time, Timestamp::MAX).unwrap(), operation, recency: None,
        }
    }

    /// A read set holding every store key, as a prefetch over the whole store would.
    struct Rows(Vec<(Vec<u8>, Vec<StoredEvent>)>);

    impl StoreReads for Rows {
        fn point(&self, _table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
            let iids = LineageKeys::for_tests().table(&store_table());
            Ok(self.0.iter().find(|(key, _)| iids.of(&EntityId::Binary(key.clone())) == iid).map_or(&[], |(_, events)| events.as_slice()))
        }

        fn range(&self, _table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
            let start = self.0.partition_point(|(key, _)| key.as_slice() < lo);
            let end = if hi.is_empty() { self.0.len() } else { self.0.partition_point(|(key, _)| key.as_slice() < hi) };
            Ok(&self.0[start..end.max(start)])
        }
    }

    #[test]
    fn the_key_index_span_of_a_range_holds_every_key_of_it_whatever_its_length() {
        let keys: [&[u8]; 6] = [b"", b"a", b"a\0", b"abcdefghijklmnop", b"abcdefghijklmnopq", b"abcdefghijklmnoq"];
        for window in keys.windows(2) {
            assert!(store_key_iid(window[0]) <= store_key_iid(window[1]), "IID order follows key order");
        }
        let (lo, hi) = (b"abcdefghijklmnop".as_slice(), b"abcdefghijklmnoq".as_slice());
        let (lower, upper) = store_key_span(lo, hi);
        assert!(keys.iter().filter(|key| **key >= lo && **key < hi).all(|key| (lower..=upper).contains(&store_key_iid(key))));
        assert_eq!(store_key_iid(b"abcdefghijklmnop"), store_key_iid(b"abcdefghijklmnopq"), "a longer key shares its prefix's IID");
        assert_eq!(store_key_span(b"a", b"").1, Iid::MAX);
    }

    #[test]
    fn a_page_reads_its_range_from_its_cursor() {
        let range = KeyRange { start: b"a".to_vec(), end: Some(b"m".to_vec()) };
        assert_eq!(range.page_range(None, false), range);
        assert_eq!(range.page_range(Some(b"c"), false), KeyRange { start: b"c\0".to_vec(), end: Some(b"m".to_vec()) });
        assert_eq!(range.page_range(Some(b"c"), true), KeyRange { start: b"a".to_vec(), end: Some(b"c".to_vec()) });
        assert_eq!(range.page_range(Some(b"z"), false), range, "a cursor outside the range reads all of it");
    }

    #[test]
    fn pages_are_ordered_versioned_and_conflicts_are_range_intersection() -> Result<()> {
        let rows = Rows(vec![
            (b"a1".to_vec(), vec![event(cut(1), Some(b"x"))]),
            (b"a2".to_vec(), vec![event(cut(2), Some(b"z"))]),
            (b"a3".to_vec(), vec![event(cut(2), None), event(cut(1), Some(b"gone"))]),
            (b"b1".to_vec(), vec![event(cut(1), Some(b"y"))]),
        ]);
        let meta = FoldMeta::new(INCARNATION).advance(cut(2))?;
        let all = KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) };
        let read = StoreRead { range: all.clone(), after: None, limit: 10, projection: Projection::Values, filter: None, reverse: false };
        let early = StoreView::new(&rows, &meta, cut(1), &LineageKeys::for_tests()).store_page(&read)?;
        assert_eq!(early.entries.iter().map(|entry| entry.key.as_slice()).collect::<Vec<_>>(), [b"a1".as_slice(), b"a3"]);
        let late = StoreView::new(&rows, &meta, cut(2), &LineageKeys::for_tests());
        let page = late.store_page(&StoreRead { limit: 1, ..read })?;
        assert_eq!(page.entries[0].value.as_deref(), Some(b"x".as_slice()));
        assert_eq!(page.entries[0].written, cut(1).basis);
        assert_eq!(page.resume.as_deref(), Some(b"a1".as_slice()));
        let only_z = ValueFilter::Prefix { field: store_filter::Field::Whole, prefix: b"z".to_vec() };
        let filtered = late.store_page(&StoreRead {
            range: all.clone(), after: None, limit: 10, projection: Projection::Keys, filter: Some(only_z), reverse: false,
        })?;
        assert_eq!(filtered.entries.iter().map(|entry| entry.key.as_slice()).collect::<Vec<_>>(), [b"a2".as_slice()]);
        assert!(filtered.entries[0].value.is_none() && filtered.resume.is_none());
        let newest = late.store_page(&StoreRead { range: all.clone(), after: None, limit: 1, projection: Projection::Keys, filter: None, reverse: true })?;
        assert_eq!(newest.entries.iter().map(|entry| entry.key.as_slice()).collect::<Vec<_>>(), [b"a2".as_slice()]);
        let older = late.store_page(&StoreRead {
            range: all.clone(), after: newest.resume, limit: 10, projection: Projection::Keys, filter: None, reverse: true,
        })?;
        assert_eq!(older.entries.iter().map(|entry| entry.key.as_slice()).collect::<Vec<_>>(), [b"a1".as_slice()]);

        assert_eq!(late.store_value(b"a3")?, None);
        assert_eq!(late.store_written_since(&all, cut(1).basis)?.as_deref(), Some(b"a2".as_slice()));
        assert_eq!(late.store_written_since(&all, cut(2).basis)?, None);
        let other = KeyRange { start: b"b".to_vec(), end: None };
        assert_eq!(late.store_written_since(&other, cut(1).basis)?, None);
        Ok(())
    }

    fn stamped(at: u32) -> StoreWrite {
        // Partition `p`, then three bytes with a placeholder spliced in at `at`.
        let mut key = vec![0, 1, b'p'];
        key.extend_from_slice(b"row");
        key.splice(3 + at as usize..3 + at as usize, [0; STAMP_BYTES]);
        StoreWrite { key, value: Some(b"v".to_vec()), key_stamp: Some(3 + at), value_stamp: None }
    }

    #[test]
    fn placeholders_receive_the_stamp_and_misplaced_ones_are_refused() -> Result<()> {
        let stamp = StoreStamp { micros: 5, version: 9 };
        let [(key, value)] = <[_; 1]>::try_from(stamp_writes(&[stamped(0)], stamp)?).expect("one write");
        assert_eq!(&key[3..3 + STAMP_BYTES], &stamp.encode());
        assert_eq!(value.as_deref(), Some(b"v".as_slice()));
        assert!(StoreStamp { micros: -1, version: 9 }.encode() < stamp.encode());
        let mut nonzero = stamped(0);
        nonzero.key[4] = 1;
        for refused in [
            vec![StoreWrite { key_stamp: Some(1), ..stamped(0) }],
            vec![StoreWrite { key_stamp: Some(u32::MAX), ..stamped(0) }],
            vec![nonzero],
            vec![StoreWrite { value: None, value_stamp: Some(0), ..stamped(0) }],
            vec![stamped(0), stamped(0)],
            vec![stamped(0), stamped(1)],
        ] {
            assert!(check_placeholders(&refused).is_err(), "{refused:?}");
        }
        assert!(check_placeholders(&[stamped(0), StoreWrite { key: b"row".to_vec(), value: None, key_stamp: None, value_stamp: None }]).is_ok());
        Ok(())
    }

    #[test]
    fn ranges_are_half_open_and_nonempty() {
        let range = KeyRange { start: b"a".to_vec(), end: Some(b"c".to_vec()) };
        assert!(range.contains(b"a"));
        assert!(range.contains(b"b\xff"));
        assert!(!range.contains(b"c"));
        assert!(KeyRange { start: b"c".to_vec(), end: Some(b"c".to_vec()) }.check().is_err());
        assert!(KeyRange { start: b"c".to_vec(), end: None }.contains(b"\xff\xff"));
    }

}
