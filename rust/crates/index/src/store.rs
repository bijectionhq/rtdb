//! The ordered-bytes store contract over the main branch.
//!
//! One relation holds the whole store: each entry's id is its key bytes and its
//! `v` cell holds the value bytes. Versions are the branch's commit bases. The
//! store knows no labels, worlds or indexes; its callers encode them as keys.
//!
//! An append's writes may carry stamp placeholders ([`StoreWrite`]): 16 zero
//! bytes the resolver fills with the commit's [`StoreStamp`] at the ordering
//! point ([`stamp_writes`]). The placeholder rules are Bijection's
//! (`fact_store::persistence::stamp`), checked the same way here.

use std::{collections::BTreeMap, ops::Bound};

use ::store::{derive, persistence::derive_work};
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, EntityId, Result, TableRef, Timestamp, Value, rtdb_v1::{At, Basis, Layer, MAIN_BRANCH}};

use super::{BranchCut, BranchEffect, BranchEvent, BranchIndex, BranchView, WrittenVersion};

pub mod closure_fence;
mod effect_key;
pub mod epoch_claim;
mod epoch_presence;
pub use epoch_presence::EpochOwner;
mod epoch_index_backfill;
pub use epoch_index_backfill::{BACKFILL_CARRIER, BACKFILL_ORDINAL_BASE, EpochIndexPath, compact_epoch_owner_key};
mod page;
mod range;
mod replayed_row;
pub mod sizes;
pub mod watch;
mod writer;
mod writer_fence;
pub use writer::{StoreWriterClaim, StoreWriterFence, StoreWriterHandoff};
pub(super) use writer::StoreWriterState;
pub use store_filter::ValueFilter;

pub use effect_key::{STORE_RELATION, STORE_SCHEMA};
pub const VALUE_COLUMN: &str = "v";
pub const MAX_PAGE_ENTRIES: usize = 4096;

pub fn store_table() -> TableRef { TableRef::new(STORE_SCHEMA, STORE_RELATION) }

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

    pub fn contains(&self, key: &[u8]) -> bool {
        let ge_start = key >= self.start.as_slice();
        let lt_end = self.end.as_ref().is_none_or(|end| key < end.as_slice());
        range::key_in_range(ge_start, lt_end)
    }

    /// The ids of this range past `after` in the read's direction: above it
    /// ascending, below it descending.
    fn ids(&self, after: Option<&[u8]>, reverse: bool) -> (Bound<EntityId>, Bound<EntityId>) {
        let after_in_range = after.is_some_and(|after| self.contains(after));
        let (lower, upper) = range::continuation_bounds(
            EntityId::Binary(self.start.clone()),
            self.end.as_ref().map(|end| EntityId::Binary(end.clone())),
            after.map(|after| EntityId::Binary(after.to_vec())),
            after_in_range,
            reverse,
        );
        let lower = match lower {
            range::LowerBound::Included(id) => Bound::Included(id),
            range::LowerBound::Excluded(id) => Bound::Excluded(id),
        };
        let upper = match upper {
            range::UpperBound::Excluded(id) => Bound::Excluded(id),
            // Binary sorts last among id kinds, so every key lies below this bound.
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
    view: &BranchView<'_>,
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
    view: &BranchView<'_>, derives: &[derive::Derive], stamp: StoreStamp, work: &mut DeriveWorkBudget,
    native: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>,
) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
    resolve_derives_capturing(view, derives, stamp, work, &BTreeMap::new(), None, native, |_, _, _, _| {})
}

pub fn resolve_derives_capturing(
    view: &BranchView<'_>,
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
pub fn has_epoch_presence_maintenance(view: &BranchView<'_>, derives: &[derive::Derive]) -> Result<bool> {
    if derives.is_empty() { return Ok(false); }
    let table = store_table();
    let Some(rows) = view.data.tables.get(&table) else { return Ok(false); };
    let now = view.cut.system_time;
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
            for (id, _) in rows.events.range(range.ids(None, true)).rev() {
                let EntityId::Binary(key) = id else { return Err(invalid_store_value()); };
                if view.row(&table, id, now).is_none() { continue; }
                if epoch_presence::owns_manifest(view, key) { return Ok(true); }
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
    view: &BranchView<'a>,
    range: &KeyRange,
    work: &mut DeriveWorkBudget,
) -> Result<Option<(&'a [u8], &'a [u8])>> {
    range.check()?;
    let table = store_table();
    let Some(rows) = view.data.tables.get(&table) else {
        return Ok(None);
    };
    let at = view.cut.system_time;
    for (id, _) in rows.events.range(range.ids(None, true)).rev() {
        let EntityId::Binary(key) = id else { return Err(invalid_store_value()); };
        match view.row(&table, id, at) {
            Some(event) => {
                let value = value_of(event)?;
                work.record_entry(key, value.len())?;
                return Ok(Some((key, value)));
            },
            None => {
                work.record_entry(key, 0)?;
            },
        }
    }
    Ok(None)
}

/// Visit every key in `range` ascending, charging tombstones and live entries
/// before the caller decodes or retains any live entry.
fn visit_store_entries<'a>(
    view: &BranchView<'a>,
    range: &KeyRange,
    work: &mut DeriveWorkBudget,
    mut on_live: impl FnMut(&'a [u8], &'a [u8]) -> Result<()>,
) -> Result<()> {
    range.check()?;
    let table = store_table();
    let Some(rows) = view.data.tables.get(&table) else {
        return Ok(());
    };
    let at = view.cut.system_time;
    for (id, _) in rows.events.range(range.ids(None, false)) {
        let EntityId::Binary(key) = id else { return Err(invalid_store_value()); };
        match view.row(&table, id, at) {
            Some(event) => {
                let value = value_of(event)?;
                work.record_entry(key, value.len())?;
                on_live(key, value)?;
            },
            None => {
                work.record_entry(key, 0)?;
            },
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
    view: &BranchView<'_>,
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
    pub cut: BranchCut,
    pub entries: Vec<StoreEntry>,
    /// Present when the limit stopped the page: resume past this key (the
    /// last returned, so the smallest on a reverse read).
    pub resume: Option<Vec<u8>>,
}

pub fn invalid_store_value() -> Anomaly {
    Anomaly::fault("rtdb.store/invalid-entry", "A store entry must hold a binary id and a binary value")
}

fn value_of(event: &BranchEvent) -> Result<&[u8]> {
    match event.image.as_ref().and_then(|image| image.cells.get(VALUE_COLUMN)) {
        Some(Value::Binary(value)) => Ok(value),
        _ => Err(invalid_store_value()),
    }
}

fn requires_committed_readback(event: &BranchEvent, at: Timestamp) -> bool {
    let image = event.image.as_ref().map(|image| (
        image.expires_at.is_some(), image.custody_group.is_some(), image.custody_payload.is_some(),
    ));
    replayed_row::requires_check(event.written == WrittenVersion::Branch, event.valid.contains(at), image)
}

pub(super) fn committed_write(effect: &BranchEffect, at: Timestamp) -> Option<BranchEvent> {
    let BranchEffect::Write { branch, table, event } = effect else { return None; };
    watch::store_key(watch::StoreEffectScope::Write(branch), table, &event.id)?;
    requires_committed_readback(event, at).then(|| event.clone())
}

pub(super) fn require_committed_write(index: &BranchIndex, expected: &BranchEvent) -> Result<()> {
    fn row(event: &BranchEvent, at: Timestamp) -> Result<replayed_row::Row<'_>> {
        let EntityId::Binary(key) = &event.id else { return Err(invalid_store_value()); };
        if !requires_committed_readback(event, at) { return Err(invalid_store_value()); }
        let value = event.image.as_ref().map(|_| value_of(event)).transpose()?;
        Ok(replayed_row::Row {
            key, value, incarnation: event.cut.basis.incarnation(), written: event.cut.basis.position(),
            system_time: event.cut.system_time.0,
        })
    }

    let cut = expected.cut;
    let view = index.view(MAIN_BRANCH, At::Exactly(cut.basis), Layer::Merged, cut.system_time)?;
    let observed = view.selected_event(&store_table(), &expected.id, cut.system_time)
        .map(|event| row(event, cut.system_time))
        .transpose()?;
    if !replayed_row::same_row(row(expected, cut.system_time)?, observed) {
        return Err(Anomaly::fault("rtdb.store/replayed-entry", "The committed store row differs from its ordered effect"));
    }
    Ok(())
}

impl BranchView<'_> {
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

    fn store_page_unchecked(&self, read: &StoreRead) -> Result<StorePage> {
        let table = store_table();
        let limit = read.limit.clamp(1, MAX_PAGE_ENTRIES);
        let at = self.cut.system_time;
        let Some(rows) = self.data.tables.get(&table) else {
            return Ok(StorePage { cut: self.cut, entries: Vec::new(), resume: None });
        };
        let ids = rows.events.range(read.range.ids(read.after.as_deref(), read.reverse));
        let ids: Box<dyn Iterator<Item = _> + '_> = if read.reverse { Box::new(ids.rev()) } else { Box::new(ids) };
        let visible = ids.filter_map(|(id, _)| {
            let EntityId::Binary(key) = id else { return Some(Err(invalid_store_value())); };
            let event = self.row(&table, id, at)?;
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
            let Some(written) = event.written_basis() else { return Some(Err(invalid_store_value())); };
            let value = whole.and_then(|whole| read.projection.apply(whole));
            Some(Ok(StoreEntry { key: key.clone(), value, written }))
        });
        let (entries, more) = page::collect_page(visible, limit)?;
        let resume = if more { entries.last().map(|entry| entry.key.clone()) } else { None };
        Ok(StorePage { cut: self.cut, entries, resume })
    }

    /// The live value of `key` in the ordered-bytes store at this view's cut,
    /// or `None` if absent.
    pub fn store_value(&self, key: &[u8]) -> Result<Option<&[u8]>> {
        let table = store_table();
        let id = EntityId::Binary(key.to_vec());
        match self.row(&table, &id, self.cut.system_time) {
            Some(event) => Ok(Some(value_of(event)?)),
            None => Ok(None),
        }
    }

    /// The first key in `range` written or erased after `since`, if any.
    /// This is the whole conflict condition of a store append.
    pub fn store_written_since(&self, range: &KeyRange, since: Basis) -> Result<Option<Vec<u8>>> {
        range.check()?;
        self.index.require_store_history(since)?;
        let table = store_table();
        let Some(rows) = self.data.tables.get(&table) else { return Ok(None); };
        for (id, events) in rows.events.range(range.ids(None, false)) {
            let EntityId::Binary(key) = id else { return Err(invalid_store_value()); };
            if events.iter().any(|(_, event)| event.cut.basis > since) {
                return Ok(Some(key.clone()));
            }
        }
        let (lower, upper) = range.ids(None, false);
        for (id, erased) in rows.erased.range((lower, upper)) {
            if *erased > since {
                let EntityId::Binary(key) = id else { return Err(invalid_store_value()); };
                return Ok(Some(key.clone()));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_types::{Interval, StructFields, Timestamp, rtdb_v1::{At, Layer, MAIN_BRANCH}};

    use super::*;
    use crate::branches::{BranchEffect, BranchIndex, RowImage, WrittenVersion};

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
        let source = include_bytes!("../../../../vendor/bijection-store-filter/src/lib.rs");
        let digest = Sha256::digest(source).iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        assert_eq!(digest, BIJECTION_STORE_FILTER_SHA256, "vendor/bijection-store-filter drifted from Bijection's filter.rs");
    }

    fn cut(position: u64) -> BranchCut {
        BranchCut { basis: Basis::new(INCARNATION, position), system_time: Timestamp(position as i64 * 10) }
    }

    fn put(index: &mut BranchIndex, at: BranchCut, key: &[u8], value: &[u8]) -> Result<()> {
        let cells = StructFields::from_iter([(VALUE_COLUMN.to_owned(), Value::Binary(value.to_vec()))]);
        index.apply(BranchEffect::Write {
            branch: MAIN_BRANCH.into(), table: store_table(),
            event: BranchEvent {
                id: EntityId::Binary(key.to_vec()), valid: Interval::new(at.system_time, Timestamp::MAX)?,
                cut: at, written: WrittenVersion::Branch,
                image: Some(Arc::new(RowImage { cells, expires_at: None, custody_group: None, custody_payload: None })),
            },
        })
    }

    #[test]
    fn raw_store_pages_require_the_selected_report_at_the_exact_floor() -> Result<()> {
        use super::closure_fence::{SURVIVOR_REPORT, closure_ready_from_key, survivor_selection_key};
        use sha2::{Digest, Sha256};

        let partition = [5; 16];
        let close = StoreStamp { micros: 10, version: 1 };
        let ordinal = 1u64 << 63;
        let floor = closure_ready_from_key(partition);
        let selected = survivor_selection_key(INCARNATION, close, ordinal, partition);
        let report = [SURVIVOR_REPORT, &INCARNATION, &close.encode(), &ordinal.to_be_bytes(), &partition].concat();
        let payload = b"ordered report";
        let digest: [u8; 32] = Sha256::digest(payload).into();
        let value = |digest: &[u8]| [2u64.to_be_bytes().as_slice(), digest].concat();
        let lo = [&[0, 16], partition.as_slice(), &[17]].concat();
        let hi = [&lo[..], &[0]].concat();
        let range = [KeyRange { start: lo, end: Some(hi) }];

        let mut index = BranchIndex::new(INCARNATION);
        for position in 1..=3 { index.advance(cut(position))?; }
        put(&mut index, cut(3), &floor, &selected)?;
        put(&mut index, cut(3), &report, payload)?;
        assert!(index.require_store_closure_ready_at(&range, cut(3).basis).is_err());

        let mut later = index.clone();
        later.advance(cut(4))?;
        put(&mut later, cut(4), &selected, &value(&digest))?;
        assert!(later.require_store_closure_ready_at(&range, cut(4).basis).is_err());
        let mut wrong = index.clone();
        put(&mut wrong, cut(3), &selected, &value(&[4; 32]))?;
        assert!(wrong.require_store_closure_ready_at(&range, cut(3).basis).is_err());
        let mut other = index.clone();
        let other_partition = [6; 16];
        let other_selected = survivor_selection_key(INCARNATION, close, ordinal, other_partition);
        let other_report = [SURVIVOR_REPORT, &INCARNATION, &close.encode(), &ordinal.to_be_bytes(), &other_partition].concat();
        put(&mut other, cut(3), &floor, &other_selected)?;
        put(&mut other, cut(3), &other_selected, &value(&digest))?;
        put(&mut other, cut(3), &other_report, payload)?;
        assert!(other.require_store_closure_ready_at(&range, cut(3).basis).is_err());

        put(&mut index, cut(3), &selected, &value(&digest))?;
        index.require_store_closure_ready_at(&range, cut(3).basis)?;
        assert!(index.require_store_closure_ready_at(&range, cut(2).basis).is_err());
        assert!(index.require_store_closure_ready_at(&range, cut(4).basis).is_err());
        assert!(index.require_store_closure_ready_at(&range, Basis::new([8; 16], 3)).is_err());
        Ok(())
    }

    #[test]
    fn replay_checks_the_ordered_tombstone_and_masks_the_previous_put() -> Result<()> {
        let mut index = BranchIndex::new(INCARNATION);
        index.advance(cut(1))?;
        put(&mut index, cut(1), b"deleted", b"")?;
        index.advance(cut(2))?;
        let tombstone = BranchEvent {
            id: EntityId::Binary(b"deleted".to_vec()),
            valid: Interval::new(cut(2).system_time, Timestamp::MAX)?,
            cut: cut(2), image: None, written: WrittenVersion::Branch,
        };
        assert!(require_committed_write(&index, &tombstone).is_err());
        let mut index = index.apply_committed(BranchEffect::Write {
            branch: MAIN_BRANCH.into(), table: store_table(), event: tombstone.clone(),
        })?;
        assert_eq!(index.view(MAIN_BRANCH, At::Exactly(cut(1).basis), Layer::Merged, cut(2).system_time)?
            .store_value(b"deleted")?, Some(b"".as_slice()));
        assert_eq!(index.view(MAIN_BRANCH, At::Exactly(cut(2).basis), Layer::Merged, cut(2).system_time)?
            .store_value(b"deleted")?, None);
        index.advance(cut(3))?;
        assert!(require_committed_write(&index, &BranchEvent { cut: cut(3), ..tombstone }).is_err());
        Ok(())
    }

    #[test]
    fn pages_are_ordered_versioned_and_conflicts_are_range_intersection() -> Result<()> {
        let mut index = BranchIndex::new(INCARNATION);
        index.advance(cut(1))?;
        put(&mut index, cut(1), b"a1", b"x")?;
        put(&mut index, cut(1), b"b1", b"y")?;
        index.advance(cut(2))?;
        put(&mut index, cut(2), b"a2", b"z")?;

        let all = KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) };
        let read = StoreRead { range: all.clone(), after: None, limit: 10, projection: Projection::Values, filter: None, reverse: false };
        let early = index.view(MAIN_BRANCH, At::Exactly(cut(1).basis), Layer::Merged, cut(2).system_time)?.store_page(&read)?;
        assert_eq!(early.entries.iter().map(|entry| entry.key.as_slice()).collect::<Vec<_>>(), [b"a1".as_slice()]);
        let late = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, cut(2).system_time)?;
        let page = late.store_page(&StoreRead { limit: 1, ..read })?;
        assert_eq!(page.entries[0].value.as_deref(), Some(b"x".as_slice()));
        assert_eq!(page.resume.as_deref(), Some(b"a1".as_slice()));
        let sliced = late.store_page(&StoreRead {
            range: all.clone(), after: None, limit: 10, projection: Projection::Slice { start: 0, len: 0 }, filter: None, reverse: false,
        })?;
        assert!(sliced.entries.iter().all(|entry| entry.value.as_deref() == Some(b"".as_slice())));
        // A pushed-down filter returns what filtering the unfiltered page returns.
        let only_z = ValueFilter::Prefix { field: store_filter::Field::Whole, prefix: b"z".to_vec() };
        let filtered = late.store_page(&StoreRead {
            range: all.clone(), after: None, limit: 10, projection: Projection::Keys, filter: Some(only_z), reverse: false,
        })?;
        assert_eq!(filtered.entries.iter().map(|entry| entry.key.as_slice()).collect::<Vec<_>>(), [b"a2".as_slice()]);
        assert!(filtered.entries[0].value.is_none() && filtered.resume.is_none());
        // A reverse page descends, counts its limit from the end and resumes below its key.
        let newest = late.store_page(&StoreRead { range: all.clone(), after: None, limit: 1, projection: Projection::Keys, filter: None, reverse: true })?;
        assert_eq!(newest.entries.iter().map(|entry| entry.key.as_slice()).collect::<Vec<_>>(), [b"a2".as_slice()]);
        assert_eq!(newest.resume.as_deref(), Some(b"a2".as_slice()));
        let older = late.store_page(&StoreRead {
            range: all.clone(), after: newest.resume, limit: 10, projection: Projection::Keys, filter: None, reverse: true,
        })?;
        assert_eq!(older.entries.iter().map(|entry| entry.key.as_slice()).collect::<Vec<_>>(), [b"a1".as_slice()]);
        assert!(older.resume.is_none());

        assert_eq!(late.store_written_since(&all, cut(1).basis)?.as_deref(), Some(b"a2".as_slice()));
        assert_eq!(late.store_written_since(&all, cut(2).basis)?, None);
        // A write outside every read range never fails the reader.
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

    fn delete(index: &mut BranchIndex, at: BranchCut, key: &[u8]) -> Result<()> {
        index.apply(BranchEffect::Write {
            branch: MAIN_BRANCH.into(),
            table: store_table(),
            event: BranchEvent {
                id: EntityId::Binary(key.to_vec()),
                valid: Interval::new(at.system_time, Timestamp::MAX)?,
                cut: at,
                written: WrittenVersion::Branch,
                image: None,
            },
        })
    }

    fn place_key(family: u8, inner: &[u8]) -> Vec<u8> {
        let world: Vec<u8> = [0u8; 16].iter().flat_map(|_| [0u8, 0xff]).chain([0u8, 1]).collect();
        [vec![0u8, 1, b'p', family], world, inner.to_vec()].concat()
    }

    #[test]
    fn resolve_derives_charges_manifest_tombstones_emitted_writes_and_skips_lookahead() -> Result<()> {
        use ::store::derive::{Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind, Manifest};
        use ::store::persistence::derive_work::{declared_derives, entry_work};

        let mut index = BranchIndex::new(INCARNATION);
        let manifest_prefix = place_key(16, b"row1\x04");
        let idx_a = place_key(17, b"idx/a");
        let older_key = derive::stamped_key(&manifest_prefix, &StoreStamp { micros: 10, version: 1 }.encode(), 0);
        let latest_key = derive::stamped_key(&manifest_prefix, &StoreStamp { micros: 20, version: 2 }.encode(), 0);
        let tomb_key = derive::stamped_key(&manifest_prefix, &StoreStamp { micros: 30, version: 3 }.encode(), 0);
        let empty_manifest = Manifest::empty().encode();

        index.advance(cut(1))?;
        put(&mut index, cut(1), &older_key, &empty_manifest)?;
        index.advance(cut(2))?;
        put(&mut index, cut(2), &latest_key, &empty_manifest)?;
        index.advance(cut(3))?;
        put(&mut index, cut(3), &tomb_key, &empty_manifest)?;
        index.advance(cut(4))?;
        delete(&mut index, cut(4), &tomb_key)?;

        let derive_op = Derive {
            manifest_prefix: manifest_prefix.clone(),
            levels: vec![DeriveLevel { prefix: manifest_prefix.clone(), through: None }],
            mode: DeriveMode::Replace {
                interval: DeriveInterval::fixed(0, 100),
                entries: vec![DeriveEntry {
                    kind: EntryKind::Marker,
                    identity: idx_a,
                    key_stamp: None,
                    key_instants: Vec::new(),
                    value_instants: Vec::new(),
                    enter_value: vec![1, 2, 3],
                    leave_value: Vec::new(),
                }],
            },
        };
        let view = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, cut(4).system_time)?;
        let stamp = StoreStamp { micros: 50, version: 5 };

        let mut probe = DeriveWorkBudget::admit([&derive_op])?;
        let before = probe.remaining();
        let emitted = resolve_derives(&view, std::slice::from_ref(&derive_op), stamp, &mut probe)?;
        let physical_spent = before - probe.remaining();
        let emitted_cost: u64 = emitted
            .iter()
            .map(|(k, v)| entry_work(k.len(), v.as_ref().map_or(0, Vec::len)))
            .sum();
        // Exact charge: 1 tombstone visited + 1 live manifest read (no lookahead to older_key) + emitted writes.
        let expected_physical = entry_work(tomb_key.len(), 0)
            + entry_work(latest_key.len(), empty_manifest.len())
            + emitted_cost;
        assert_eq!(physical_spent, expected_physical);

        let exact = declared_derives([&derive_op]) + expected_physical;
        let mut exact_work = DeriveWorkBudget::admit_with_capacity([&derive_op], exact)?;
        assert_eq!(resolve_derives(&view, std::slice::from_ref(&derive_op), stamp, &mut exact_work)?.len(), emitted.len());
        assert_eq!(exact_work.remaining(), 0);

        let mut short_work = DeriveWorkBudget::admit_with_capacity([&derive_op], exact - 1)?;
        let err = resolve_derives(&view, &[derive_op], stamp, &mut short_work).unwrap_err();
        assert_eq!(err.code, STORE_DERIVATION_WORK_BOUND);
        Ok(())
    }

    #[test]
    fn purge_charges_stored_manifests_tombstones_and_overlay_before_retaining() -> Result<()> {
        use ::store::derive::{Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind};
        use ::store::persistence::derive_work::{declared_derives, entry_work};

        let mut index = BranchIndex::new(INCARNATION);
        let manifest_prefix = place_key(16, b"row2\x04");
        let idx_a = place_key(17, b"idx/a");
        let stamp1 = StoreStamp { micros: 10, version: 1 };
        let replace = Derive {
            manifest_prefix: manifest_prefix.clone(),
            levels: vec![DeriveLevel { prefix: manifest_prefix.clone(), through: None }],
            mode: DeriveMode::Replace {
                interval: DeriveInterval::fixed(0, 100),
                entries: vec![DeriveEntry {
                    kind: EntryKind::Marker,
                    identity: idx_a,
                    key_stamp: None,
                    key_instants: Vec::new(),
                    value_instants: Vec::new(),
                    enter_value: vec![9; 16],
                    leave_value: Vec::new(),
                }],
            },
        };
        index.advance(cut(1))?;
        let view1 = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, cut(1).system_time)?;
        let mut budget = DeriveWorkBudget::admit([&replace])?;
        let first_writes = resolve_derives(&view1, std::slice::from_ref(&replace), stamp1, &mut budget)?;
        for (k, v) in first_writes {
            if let Some(v) = v {
                put(&mut index, cut(1), &k, &v)?;
            }
        }
        // Add a tombstone under manifest_prefix that Purge must visit and charge.
        let tomb = derive::stamped_key(&manifest_prefix, &StoreStamp { micros: 5, version: 0 }.encode(), 0);
        index.advance(cut(2))?;
        put(&mut index, cut(2), &tomb, b"old")?;
        index.advance(cut(3))?;
        delete(&mut index, cut(3), &tomb)?;

        let purge = Derive {
            manifest_prefix,
            levels: Vec::new(),
            mode: DeriveMode::Purge { bases: Vec::new() },
        };
        let view3 = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, cut(3).system_time)?;
        let stamp4 = StoreStamp { micros: 40, version: 4 };
        let mut probe = DeriveWorkBudget::admit([&purge])?;
        let before = probe.remaining();
        let emitted = resolve_derives(&view3, std::slice::from_ref(&purge), stamp4, &mut probe)?;
        let spent = before - probe.remaining();
        assert!(spent > entry_work(tomb.len(), 0));
        assert!(!emitted.is_empty());

        let exact = declared_derives([&purge]) + spent;
        let mut exact_work = DeriveWorkBudget::admit_with_capacity([&purge], exact)?;
        assert_eq!(resolve_derives(&view3, std::slice::from_ref(&purge), stamp4, &mut exact_work)?.len(), emitted.len());
        assert_eq!(exact_work.remaining(), 0);

        let mut short_work = DeriveWorkBudget::admit_with_capacity([&purge], exact - 1)?;
        let err = resolve_derives(&view3, &[purge], stamp4, &mut short_work).unwrap_err();
        assert_eq!(err.code, STORE_DERIVATION_WORK_BOUND);
        Ok(())
    }

    #[test]
    fn claim_refused_charges_held_entries_tombstones_and_overlay() -> Result<()> {
        use ::store::derive::{Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind};
        use ::store::persistence::derive_work::{declared_derives, entry_work};

        let mut index = BranchIndex::new(INCARNATION);
        let manifest_prefix = place_key(16, b"row3\x04");
        let claim_identity = place_key(32, b"claim/k/");
        let live_key = [claim_identity.as_slice(), b"live"].concat();
        let tomb_key = [claim_identity.as_slice(), b"tomb"].concat();
        let overlay_key = [claim_identity.as_slice(), b"ov"].concat();

        index.advance(cut(1))?;
        put(&mut index, cut(1), &live_key, &[0; 16])?;
        put(&mut index, cut(1), &tomb_key, &[0; 8])?;
        index.advance(cut(2))?;
        delete(&mut index, cut(2), &tomb_key)?;

        let derive_op = Derive {
            manifest_prefix: manifest_prefix.clone(),
            levels: vec![DeriveLevel { prefix: manifest_prefix, through: None }],
            mode: DeriveMode::Replace {
                interval: DeriveInterval::fixed(0, 100),
                entries: vec![DeriveEntry {
                    kind: EntryKind::Claim,
                    identity: claim_identity,
                    key_stamp: None,
                    key_instants: Vec::new(),
                    value_instants: Vec::new(),
                    enter_value: 1i64.to_be_bytes().to_vec(),
                    leave_value: (-1i64).to_be_bytes().to_vec(),
                }],
            },
        };
        let derived = vec![(overlay_key.clone(), Some(vec![0; 8]))];
        let view = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, cut(2).system_time)?;
        let stamp = StoreStamp { micros: 30, version: 3 };

        let exact = declared_derives([&derive_op])
            + entry_work(live_key.len(), 16)
            + entry_work(tomb_key.len(), 0)
            + entry_work(overlay_key.len(), 8);
        let mut exact_work = DeriveWorkBudget::admit_with_capacity([&derive_op], exact)?;
        assert_eq!(claim_refused(&view, std::slice::from_ref(&derive_op), &derived, stamp, |_| true, &mut exact_work)?, None);
        assert_eq!(exact_work.remaining(), 0);

        let mut short_work = DeriveWorkBudget::admit_with_capacity([&derive_op], exact - 1)?;
        let err = claim_refused(&view, &[derive_op], &derived, stamp, |_| true, &mut short_work).unwrap_err();
        assert_eq!(err.code, STORE_DERIVATION_WORK_BOUND);
        Ok(())
    }
}
