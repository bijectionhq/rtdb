//! Hierarchical cold manifests for offloading aged historical runs from the hot `CatalogTrie`.
//!
//! Over multi-year retention windows, keeping every aged `r<date>` run inside the active
//! `CatalogTrie` would bloat checkpoints, writer failover, and hot OLTP reads.
//! Cold runs graduate out of the hot `CatalogTrie` into immutable copy-on-write [`ColdManifest`]
//! objects on object storage (up to [`MAX_COLD_MANIFEST_RUNS`] runs per manifest), while each
//! table retains only a compact [`ColdArchiveRoot`] of [`ColdManifestSummary`] records in
//! `DbHead` / `TrieCatalog`.
//!
//! Wire form, `rtdb.cold-manifest.v2`:
//! - 4-byte magic `RCM1`
//! - 1-byte format version tag (`2`)
//! - LEB128 varint entry count (`1..=256`)
//! - Strictly ascending entries ordered by `(trie_key, data_key)`.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{IID_PREFIX_BYTES, IidPrefixRange, table_keys::TrieKey};
use rtdb_layout::FIXED;
use rtdb_store::ObjectRead;
use rtdb_unit_store::{
    cache::BufferPool,
    page_view::{PageView, PatchPage},
    unit_name::UnitName,
    unit_store::UnitStore,
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    id::Iid,
    object::{ObjectName, ObjectSpace, PhysicalObjectName},
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::{Admission, CatalogTrie, ForkCap, TrieCatalog};

/// Maximum number of [`ColdRunEntry`] records stored in one immutable [`ColdManifest`].
pub const MAX_COLD_MANIFEST_RUNS: usize = 256;

/// Canonical wire version tag for `rtdb.cold-manifest.v2`.
pub const COLD_MANIFEST_VERSION: u8 = 3;

const COLD_MANIFEST_MAGIC: &[u8; 4] = b"RCM1";

fn corrupt(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::COLD_MANIFEST, format!("A cold manifest is malformed: {message}"))
}

/// Original file and version line required for lineage-scoped erasure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdSource {
    pub descriptor: Vec<u8>,
    pub source_catalog: rtdb_value::coord::SpaceId,
    pub producer: rtdb_value::coord::SpaceId,
    pub admitted: Version,
    /// The metadata object the descriptor resolved to, through the successors of the database that derived them, when
    /// the index sections a successor manifest recorded on it were derived (S6 in `spec/index.allium`). `None` until a
    /// successor manifest records one.
    pub sections_view: Option<ObjectKey>,
}

impl ColdSource {
    pub fn file(&self) -> Result<crate::proto::publication::File> {
        crate::proto::publication::File::decode_descriptor_body(&self.descriptor)
    }

    /// The descriptor a database reads this run through, given `followed`, the published descriptor resolved through the
    /// successors the database follows. Following a successor clears the descriptor's recorded backfills, whose sections
    /// the successor's patch carries rewritten. A section a successor manifest recorded after the run's newest successor
    /// is no patch's: while `followed` still resolves to the view it was derived through, it is read from the descriptor,
    /// for each key the patch does not carry. A later successor folds it into its own patch, since its erase reads the run
    /// through this same view, so a section is never read from a view it was not derived through.
    pub fn read_through(&self, followed: Arc<crate::proto::publication::File>) -> Result<Arc<crate::proto::publication::File>> {
        let Some(view) = &self.sections_view else { return Ok(followed) };
        let original = self.file()?;
        if followed.metadata == original.metadata { return Ok(followed); }
        let trie = CatalogTrie::published(&followed)?;
        if &trie.metadata_key() != view { return Ok(followed); }
        let carried: BTreeSet<([u8; 32], u64)> = trie.index_sections().sections.iter().map(|(key, _)| *key).collect();
        let mut file = followed.as_ref().clone();
        file.index_backfills.extend(original.index_backfills.into_iter()
            .filter(|backfill| backfill.key().is_ok_and(|key| !carried.contains(&key))));
        Ok(Arc::new(file))
    }

    fn objects(&self) -> Result<Vec<ObjectKey>> {
        self.file()?.object_names().map(|name| Ok(ObjectKey::new(rtdb_value::object::published_object_key(name)?)?)).collect()
    }
}

/// Per-run metadata stored inside an immutable [`ColdManifest`] object.
///
/// Supports both `.parquet` and `.arrow` (as well as content-addressed `~objects/...`) data keys,
/// optional compartment-aligned erasure unit attribution, and optional in-place [`PageView`]
/// overlays produced by Row-Group / page redaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdRunEntry {
    pub source: Option<ColdSource>,
    pub trie_key: TrieKey,
    pub data_key: ObjectKey,
    pub meta_key: ObjectKey,
    pub min_system_from: Timestamp,
    pub max_system_from: Timestamp,
    pub min_recency: Timestamp,
    pub max_recency: Timestamp,
    pub byte_len: u64,
    pub meta_byte_len: Option<u64>,
    pub data_sha256: Option<[u8; 32]>,
    pub meta_sha256: Option<[u8; 32]>,
    pub first: Option<Version>,
    pub compartment_unit: Option<UnitDigest>,
    pub page_view: Option<PageView>,
    pub erase_settled_through: Version,
    pub iids: Option<IidPrefixRange>,
}

impl ColdRunEntry {
    /// Charge before counting a run. Singleton framing overestimates the combined manifest
    /// even when the count grows to two bytes. A refused run leaves room for later candidates.
    pub fn fits_offload(&self, remaining: &mut usize) -> Result<bool> {
        let bytes = ColdManifest::new(vec![self.clone()])?.encode()?.len();
        let Some(left) = remaining.checked_sub(bytes) else { return Ok(false); };
        *remaining = left;
        Ok(true)
    }

    /// Checks structural invariants of this cold run entry.
    pub fn validate(&self) -> Result<()> {
        if let Some(source) = &self.source {
            let file = source.file()?;
            let trie = CatalogTrie::published(&file)?;
            source.objects()?;
            if self.first.is_none() || trie.key != self.trie_key || trie.metadata_key() != self.meta_key
                || trie.data.view.as_ref().map_or(&trie.data.key, PageView::base) != &self.data_key
                || file.cold_compartment()? != self.compartment_unit
            {
                return Err(corrupt("cold run differs from its erasure source"));
            }
        }
        if self.min_system_from > self.max_system_from {
            return Err(corrupt("min_system_from exceeds max_system_from"));
        }
        if self.min_recency > self.max_recency {
            return Err(corrupt("min_recency exceeds max_recency"));
        }
        if let Some(view) = &self.page_view && view.base() != &self.data_key {
            return Err(corrupt("page_view base key does not match data_key"));
        }
        Ok(())
    }

    /// Whether `data_key` addresses a Parquet cold data object.
    pub fn is_parquet(&self) -> bool {
        self.data_key.as_str().ends_with(".parquet")
    }

    /// Whether `data_key` addresses an Arrow IPC data object.
    pub fn is_arrow(&self) -> bool {
        self.data_key.as_str().ends_with(".arrow")
    }

    /// Whether this run can hold a version visible at `FOR SYSTEM_TIME AS OF as_of`.
    pub fn matches_system_time(&self, as_of: Timestamp) -> bool {
        self.matches_time_range_with_cap(as_of, as_of, None)
    }

    /// Whether this run overlaps the inclusive system-time window `[from, to]`.
    pub fn matches_time_range(&self, from: Timestamp, to: Timestamp) -> bool {
        self.matches_time_range_with_cap(from, to, None)
    }

    /// Whether this run overlaps `[from, to]`, accounting for an inherited [`ForkCap`].
    ///
    /// A fork cap may hide a parent write that superseded a row after `cap.system_time`, so
    /// recency pruning lowers its floor to `from.min(cap.system_time)` whenever a cap applies.
    pub fn matches_time_range_with_cap(&self, from: Timestamp, to: Timestamp, cap: Option<ForkCap>) -> bool {
        if from > to {
            return false;
        }
        let recency_floor = cap.map_or(from, |cap| from.min(cap.system_time));
        self.min_system_from <= to && self.max_recency >= recency_floor
    }

    /// Whether this run's partition and recorded IID prefix bounds can hold `iid`.
    pub fn matches_iid(&self, iid: Iid) -> bool {
        rtdb_format::metadata::iid_path::path_contains(self.trie_key.part(), iid)
            && self.iids.is_none_or(|range| range.may_hold(iid))
    }

    /// Every physical object key referenced by this run: data, metadata, and any overlaid patch objects.
    pub fn referenced_objects(&self) -> Result<Vec<ObjectKey>> {
        let mut keys = Vec::with_capacity(2 + self.page_view.as_ref().map_or(0, |view| view.pages().len()));
        if let Some(source) = &self.source {
            for object in source.objects()? {
                if object != self.data_key && object != self.meta_key { keys.push(object); }
            }
        }
        keys.push(self.data_key.clone());
        keys.push(self.meta_key.clone());
        if let Some(view) = &self.page_view {
            let mut seen = BTreeSet::new();
            for patch in view.pages().values() {
                if seen.insert(patch.patch.clone()) {
                    keys.push(patch.patch.clone());
                }
            }
        }
        Ok(keys)
    }

    /// The index section keys this run's descriptor advertises, and the newest log position its rows were written at,
    /// where the descriptor records it: what [`crate::CatalogTrie::index_sections`] reads of the same descriptor, so a
    /// cold run's sections are selected by the one rule a hot file's are. A run without a source advertises none.
    fn section_keys(&self) -> Result<(BTreeSet<([u8; 32], u64)>, Option<u64>)> {
        let Some(source) = &self.source else { return Ok((BTreeSet::new(), None)); };
        let trie = CatalogTrie::published(&source.file()?)?;
        let sections = trie.index_sections();
        Ok((sections.sections.iter().map(|(key, _)| *key).collect(), sections.last_written))
    }

    /// This run with `backfill` of one index section key recorded on its descriptor, replacing any earlier outcome of
    /// the same key, as the hot catalog records a backfill on a live file's descriptor.
    fn with_index_backfill(mut self, backfill: &crate::proto::publication::IndexBackfill, view: &ObjectKey) -> Result<Self> {
        let source = self.source.as_mut().ok_or_else(|| corrupt("a run without its source descriptor holds no section"))?;
        let mut file = source.file()?;
        let key = backfill.key()?;
        file.index_backfills.retain(|held| held.key().ok() != Some(key));
        file.index_backfills.push(backfill.clone());
        source.descriptor = file.descriptor_body();
        source.sections_view = Some(view.clone());
        self.validate()?;
        Ok(self)
    }

    /// Replaces this run's in-place Row-Group/page redaction overlay, verifying its base matches `data_key`.
    pub fn with_page_view(mut self, view: PageView) -> Result<Self> {
        if view.base() != &self.data_key {
            return Err(corrupt("page_view base key does not match data_key"));
        }
        self.page_view = Some(view);
        Ok(self)
    }

    /// Advances this run's settled physical-erasure watermark monotonically.
    pub fn with_erase_settled_through(mut self, version: Version) -> Self {
        self.erase_settled_through = self.erase_settled_through.max(version);
        self
    }

    /// Projects a hot [`CatalogTrie`] into a [`ColdRunEntry`] ready for offloading.
    pub fn from_catalog_trie(
        trie: &CatalogTrie,
        min_system_from: Timestamp,
        max_system_from: Timestamp,
        min_recency: Timestamp,
        max_recency: Timestamp,
        compartment_unit: Option<UnitDigest>,
        erase_settled_through: Version,
    ) -> Result<Self> {
        let byte_len = u64::try_from(trie.data_file_size)
            .map_err(|_| corrupt("cold run data_file_size must be non-negative"))?;
        let data_key = match &trie.data.view {
            Some(view) => view.base().clone(),
            None => trie.data.key.clone(),
        };
        let entry = Self {
            source: None,
            trie_key: trie.key.clone(),
            data_key,
            meta_key: trie.metadata_file.key.clone(),
            min_system_from,
            max_system_from,
            min_recency,
            max_recency,
            byte_len,
            meta_byte_len: trie.metadata_file_size,
            data_sha256: trie.data.expected.map(|expected| expected.sha256),
            meta_sha256: trie.metadata_file.expected.map(|expected| expected.sha256),
            first: trie.first,
            compartment_unit,
            page_view: trie.data.view.clone(),
            erase_settled_through,
            iids: trie.iids,
        };
        entry.validate()?;
        Ok(entry)
    }

    /// Materializes this cold run into a [`CatalogTrie`] for the existing scan and merge pipeline,
    /// applying an optional inherited [`ForkCap`].
    pub fn to_catalog_trie(&self, fork_cap: Option<ForkCap>) -> Result<CatalogTrie> {
        CatalogTrie::from_cold_entry(self, fork_cap)
    }

    pub(crate) fn synthetic_object_name(key: &ObjectKey, seq_hint: u64) -> ObjectName {
        if let Ok(physical) = key.as_str().parse::<PhysicalObjectName>() {
            return physical.history_name();
        }
        let mut hasher = Sha256::new();
        hasher.update(b"rtdb.cold-object-name.v1\0");
        hasher.update(key.as_str().as_bytes());
        let digest: [u8; 32] = hasher.finalize().into();
        ObjectName {
            space: ObjectSpace::from_bytes(digest),
            seq: seq_hint,
        }
    }

    fn sort_key(&self) -> (&TrieKey, &ObjectKey) {
        (&self.trie_key, &self.data_key)
    }
}

/// Immutable copy-on-write manifest object on S3 holding up to [`MAX_COLD_MANIFEST_RUNS`] cold runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdManifest {
    pub entries: Vec<ColdRunEntry>,
}

impl ColdManifest {
    /// Constructs a canonical [`ColdManifest`], enforcing `1..=MAX_COLD_MANIFEST_RUNS`,
    /// per-entry invariants, canonical sort order, and unique `(trie_key, data_key)` pairs.
    pub fn new(mut entries: Vec<ColdRunEntry>) -> Result<Self> {
        if entries.is_empty() {
            return Err(corrupt("a cold manifest must contain at least one run"));
        }
        if entries.len() > MAX_COLD_MANIFEST_RUNS {
            return Err(corrupt(format!(
                "a cold manifest holds at most {MAX_COLD_MANIFEST_RUNS} runs, got {}",
                entries.len(),
            )));
        }
        for entry in &entries {
            entry.validate()?;
        }
        entries.sort_by(|left, right| left.sort_key().cmp(&right.sort_key()));
        for pair in entries.windows(2) {
            if pair[0].sort_key() == pair[1].sort_key() {
                return Err(corrupt(format!(
                    "duplicate cold run entry for {} ({})",
                    pair[0].trie_key, pair[0].data_key,
                )));
            }
        }
        Ok(Self { entries })
    }

    /// Encodes this manifest in canonical `rtdb.cold-manifest.v2` wire form.
    pub fn encode(&self) -> Result<Vec<u8>> {
        if self.entries.is_empty() || self.entries.len() > MAX_COLD_MANIFEST_RUNS {
            return Err(corrupt("cold manifest entry count is outside 1..=256"));
        }
        for entry in &self.entries {
            entry.validate()?;
        }
        for pair in self.entries.windows(2) {
            if pair[0].sort_key() >= pair[1].sort_key() {
                return Err(corrupt("cold manifest entries are not strictly ascending"));
            }
        }
        let mut out = Vec::with_capacity(64 + self.entries.len() * 192);
        out.extend_from_slice(COLD_MANIFEST_MAGIC);
        out.push(COLD_MANIFEST_VERSION);
        write_varint(&mut out, self.entries.len() as u64);
        for entry in &self.entries {
            encode_entry(&mut out, entry)?;
        }
        Ok(out)
    }

    /// Decodes a canonical `rtdb.cold-manifest.v2` payload, returning a typed [`Anomaly`]
    /// (`crate::errors::COLD_MANIFEST`) on any magic, version, ordering, invariant, or framing error.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes
            .strip_prefix(COLD_MANIFEST_MAGIC.as_slice())
            .ok_or_else(|| corrupt("missing RCM1 magic"))?;
        let (&version, tail) = rest.split_first().ok_or_else(|| corrupt("missing version tag"))?;
        rest = tail;
        if version != COLD_MANIFEST_VERSION {
            return Err(corrupt(format!("unsupported version tag {version}")));
        }
        let count = read_varint(&mut rest)?;
        if count == 0 || count > MAX_COLD_MANIFEST_RUNS as u64 {
            return Err(corrupt(format!("entry count {count} is outside 1..={MAX_COLD_MANIFEST_RUNS}")));
        }
        let count = usize::try_from(count).map_err(|_| corrupt("entry count overflow"))?;
        let mut entries: Vec<ColdRunEntry> = Vec::with_capacity(count);
        for _ in 0..count {
            let entry = decode_entry(&mut rest)?;
            entry.validate()?;
            if let Some(prev) = entries.last() && prev.sort_key() >= entry.sort_key() {
                return Err(corrupt("entries are not strictly ascending by (trie_key, data_key)"));
            }
            entries.push(entry);
        }
        if !rest.is_empty() {
            return Err(corrupt("trailing bytes follow cold manifest"));
        }
        let decoded = Self { entries };
        if decoded.encode()? != bytes { return Err(corrupt("noncanonical cold manifest")); }
        Ok(decoded)
    }

    /// SHA-256 digest of the canonical encoded manifest bytes.
    pub fn digest(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(self.encode()?).into())
    }

    /// Computes the compact [`ColdManifestSummary`] for `ColdArchiveRoot` from this manifest's entries.
    pub fn summary(&self, manifest_key: ObjectKey) -> Result<ColdManifestSummary> {
        let first = self.entries.first().ok_or_else(|| corrupt("empty cold manifest"))?;
        let mut min_system_from = first.min_system_from;
        let mut max_system_from = first.max_system_from;
        let mut min_recency = first.min_recency;
        let mut max_recency = first.max_recency;
        let mut byte_len = 0u64;
        let mut erase_settled_through = first.erase_settled_through;
        let mut compartment = first.compartment_unit;
        let mut max_through = first.trie_key.through();

        for entry in &self.entries {
            entry.validate()?;
            min_system_from = min_system_from.min(entry.min_system_from);
            max_system_from = max_system_from.max(entry.max_system_from);
            min_recency = min_recency.min(entry.min_recency);
            max_recency = max_recency.max(entry.max_recency);
            byte_len = byte_len.saturating_add(entry.byte_len);
            erase_settled_through = erase_settled_through.min(entry.erase_settled_through);
            if entry.compartment_unit != compartment {
                compartment = None;
            }
            max_through = max_through.max(entry.trie_key.through());
        }

        let runs = self.entries.iter().map(ColdRunEntry::section_keys).collect::<Result<Vec<_>>>()?;
        let sections = runs.iter().flat_map(|(keys, _)| keys.iter().copied()).collect::<BTreeSet<_>>().into_iter()
            .filter(|key| runs.iter().all(|(keys, last)| keys.contains(key) || last.is_some_and(|last| last < key.1)))
            .collect();

        let run_count = u32::try_from(self.entries.len())
            .map_err(|_| corrupt("cold manifest run count overflow"))?;
        Ok(ColdManifestSummary {
            manifest_sha256: self.digest()?,
            manifest_key,
            min_system_from,
            max_system_from,
            min_recency,
            max_recency,
            run_count,
            byte_len,
            erase_settled_through,
            compartment,
            max_through,
            sections,
        })
    }

    /// All physical object keys referenced by every run in this manifest (data, metadata, and overlay patches).
    pub fn referenced_objects(&self) -> Result<BTreeSet<ObjectKey>> {
        let mut keys = BTreeSet::new();
        for entry in &self.entries {
            keys.extend(entry.referenced_objects()?);
        }
        Ok(keys)
    }

    /// Runs matching `[from, to]` (accounting for `cap`) and optional point `iid`.
    pub fn matching_runs(
        &self,
        from: Timestamp,
        to: Timestamp,
        cap: Option<ForkCap>,
        iid: Option<Iid>,
    ) -> Vec<&ColdRunEntry> {
        self.entries
            .iter()
            .filter(|entry| {
                entry.matches_time_range_with_cap(from, to, cap)
                    && iid.is_none_or(|iid| entry.matches_iid(iid))
            })
            .collect()
    }

    /// Runs whose physical erasure watermark still lags behind `target_erase_cut`.
    pub fn unsettled_runs(&self, target_erase_cut: Version) -> Vec<&ColdRunEntry> {
        self.entries
            .iter()
            .filter(|entry| entry.erase_settled_through < target_erase_cut)
            .collect()
    }

    /// The successor manifest recording `backfills`, each the outcome of one index section key for the run its trie key
    /// names, on that run's descriptor, derived through the metadata object `view` names: every run, bound and source
    /// stays as it is, so the successor reads exactly the rows this manifest does and advertises one more section (S3 in
    /// `spec/index.allium`).
    pub fn with_index_backfills<'a>(
        &self, backfills: impl IntoIterator<Item = (&'a TrieKey, &'a crate::proto::publication::IndexBackfill, &'a ObjectKey)>,
    ) -> Result<Self> {
        let mut next = self.entries.clone();
        for (trie_key, backfill, view) in backfills {
            let position = next.iter().position(|entry| &entry.trie_key == trie_key)
                .ok_or_else(|| corrupt(format!("cold manifest does not hold run {trie_key}")))?;
            next[position] = next[position].clone().with_index_backfill(backfill, view)?;
        }
        Self::new(next)
    }

    /// Returns a copy-on-write successor manifest replacing the run matching `target_trie_key`.
    pub fn with_replaced_entry(&self, target_trie_key: &TrieKey, replacement: ColdRunEntry) -> Result<Self> {
        replacement.validate()?;
        let mut next = self.entries.clone();
        let position = next
            .iter()
            .position(|entry| &entry.trie_key == target_trie_key)
            .ok_or_else(|| corrupt(format!("cold manifest does not hold run {target_trie_key}")))?;
        next[position] = replacement;
        Self::new(next)
    }

    /// Returns a copy-on-write successor manifest with every run belonging to `compartment_unit` removed,
    /// or `Ok(None)` if every run in the manifest belonged to that compartment.
    pub fn without_compartment(&self, compartment_unit: UnitDigest) -> Result<Option<Self>> {
        let kept: Vec<ColdRunEntry> = self
            .entries
            .iter()
            .filter(|entry| entry.compartment_unit != Some(compartment_unit))
            .cloned()
            .collect();
        if kept.is_empty() {
            Ok(None)
        } else {
            Self::new(kept).map(Some)
        }
    }

    /// Returns a copy-on-write successor manifest whose entries have all settled at least through `version`.
    pub fn with_erase_settled_through(&self, version: Version) -> Self {
        Self {
            entries: self
                .entries
                .iter()
                .cloned()
                .map(|entry| entry.with_erase_settled_through(version))
                .collect(),
        }
    }
}

/// Compact per-manifest summary stored in [`ColdArchiveRoot`] inside `DbHead` / `TrieCatalog`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColdManifestSummary {
    pub manifest_sha256: [u8; 32],
    pub manifest_key: ObjectKey,
    pub min_system_from: Timestamp,
    pub max_system_from: Timestamp,
    pub min_recency: Timestamp,
    pub max_recency: Timestamp,
    pub run_count: u32,
    pub byte_len: u64,
    pub erase_settled_through: Version,
    /// Set iff every run in this manifest is aligned to one erasure compartment unit.
    pub compartment: Option<UnitDigest>,
    /// Highest `TrieKey::through()` among runs in this manifest, binding inherited [`ForkCap`]s.
    #[serde(default)]
    pub max_through: Version,
    /// The index section keys `(projection identity, generation)` that every run of this manifest either advertises on
    /// its descriptor or predates, ascending: a read or coverage count of such a key reads this manifest's runs' own
    /// sections, and one of any other key it reaches counts the manifest's runs as missing.
    #[serde(default)]
    pub sections: Vec<([u8; 32], u64)>,
}

impl ColdManifestSummary {
    /// Checks structural invariants of this summary.
    pub fn validate(&self) -> Result<()> {
        if self.min_system_from > self.max_system_from {
            return Err(corrupt("summary min_system_from exceeds max_system_from"));
        }
        if self.min_recency > self.max_recency {
            return Err(corrupt("summary min_recency exceeds max_recency"));
        }
        if self.run_count == 0 || self.run_count as usize > MAX_COLD_MANIFEST_RUNS {
            return Err(corrupt(format!(
                "summary run_count {} is outside 1..={MAX_COLD_MANIFEST_RUNS}",
                self.run_count,
            )));
        }
        if self.sections.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(corrupt("summary section keys are not strictly ascending"));
        }
        Ok(())
    }

    /// Whether a present-time OLTP read at head with `warm_floor` can skip this manifest completely
    /// without touching object storage or `BufferPool`.
    pub fn skippable_at_head(&self, warm_floor: Timestamp, fork_cap: Option<ForkCap>) -> bool {
        let effective_floor = fork_cap.map_or(warm_floor, |cap| warm_floor.min(cap.system_time));
        self.max_recency < effective_floor
    }

    /// Whether this manifest may contain versions visible at `FOR SYSTEM_TIME AS OF as_of`.
    pub fn matches_system_time(&self, as_of: Timestamp, fork_cap: Option<ForkCap>) -> bool {
        self.matches_time_range(as_of, as_of, fork_cap)
    }

    /// Whether this manifest overlaps the inclusive system-time window `[from, to]`.
    pub fn matches_time_range(&self, from: Timestamp, to: Timestamp, fork_cap: Option<ForkCap>) -> bool {
        if from > to {
            return false;
        }
        let recency_floor = fork_cap.map_or(from, |cap| from.min(cap.system_time));
        self.min_system_from <= to && self.max_recency >= recency_floor
    }

    /// Whether physical erasure settlement still owes work on this manifest for `target_erase_cut`.
    pub fn needs_erasure_settlement(&self, target_erase_cut: Version) -> bool {
        self.erase_settled_through < target_erase_cut
    }

    /// Whether a run of this manifest may hold rows of a table generation starting at `generation`: its newest run's
    /// `through` reaches it. A manifest that does not holds no row an index section of that generation covers.
    pub fn reaches(&self, generation: u64) -> bool {
        self.max_through.0 >= generation
    }

    /// Whether every run of this manifest a read of `key` reads carries `key`'s section: the manifest holds no row of the
    /// key's generation, or its summary records the key.
    pub fn covers(&self, key: &rtdb_index::section::SectionKey) -> bool {
        !self.reaches(key.generation) || self.sections.binary_search(&(key.identity, key.generation)).is_ok()
    }

    /// Whether every run in this manifest belongs to `compartment_unit`.
    pub fn matches_compartment(&self, compartment_unit: UnitDigest) -> bool {
        self.compartment == Some(compartment_unit)
    }

    fn sort_key(&self) -> (Timestamp, Timestamp, &ObjectKey) {
        (self.min_recency, self.max_recency, &self.manifest_key)
    }
}

/// Compact per-table root of cold manifest summaries held in `DbHead` and `TrieCatalog`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColdArchiveRoot {
    pub manifests: Vec<ColdManifestSummary>,
}

/// Result of an O(1) compartment crypto-shredding retirement over a table's [`ColdArchiveRoot`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompartmentRetirement {
    pub retired_manifests: Vec<ColdManifestSummary>,
    pub remaining_manifests: usize,
}

/// Result of atomically offloading historical hot runs from [`TrieCatalog`] into a [`ColdManifest`].
#[derive(Clone, Debug)]
pub struct ColdOffloadOutcome {
    pub catalog: TrieCatalog,
    pub manifest: ColdManifest,
    pub summary: ColdManifestSummary,
}

impl ColdArchiveRoot {
    pub fn is_empty(&self) -> bool {
        self.manifests.is_empty()
    }

    pub fn len(&self) -> usize {
        self.manifests.len()
    }

    pub fn total_runs(&self) -> u64 {
        self.manifests.iter().map(|summary| u64::from(summary.run_count)).sum()
    }

    pub fn total_bytes(&self) -> u64 {
        self.manifests.iter().fold(0u64, |total, summary| total.saturating_add(summary.byte_len))
    }

    pub fn max_recency(&self) -> Option<Timestamp> {
        self.manifests.iter().map(|summary| summary.max_recency).max()
    }

    pub fn min_erase_settled_through(&self) -> Option<Version> {
        self.manifests.iter().map(|summary| summary.erase_settled_through).min()
    }

    pub fn manifest_keys(&self) -> impl Iterator<Item = &ObjectKey> + '_ {
        self.manifests.iter().map(|summary| &summary.manifest_key)
    }

    /// Validates all summaries and checks that manifest keys are unique.
    pub fn validate(&self) -> Result<()> {
        let mut keys = BTreeSet::new();
        for summary in &self.manifests {
            summary.validate()?;
            if !keys.insert(&summary.manifest_key) {
                return Err(corrupt(format!(
                    "duplicate cold manifest key {}",
                    summary.manifest_key,
                )));
            }
        }
        Ok(())
    }

    /// Inserts `summary` into this root in canonical recency order, refusing duplicate manifest keys.
    pub fn push_summary(&mut self, summary: ColdManifestSummary) -> Result<()> {
        summary.validate()?;
        if self.manifests.iter().any(|existing| existing.manifest_key == summary.manifest_key) {
            return Err(corrupt(format!(
                "cold archive already holds manifest {}",
                summary.manifest_key,
            )));
        }
        self.manifests.push(summary);
        self.sort();
        Ok(())
    }

    /// Atomically replaces `old_manifest_key` with `replacement` (used for erasure rewrite,
    /// `PageView` patching, or advancing `erase_settled_through`).
    pub fn replace_summary(
        &mut self,
        old_manifest_key: &ObjectKey,
        replacement: ColdManifestSummary,
    ) -> Result<()> {
        replacement.validate()?;
        let index = self
            .manifests
            .iter()
            .position(|existing| &existing.manifest_key == old_manifest_key)
            .ok_or_else(|| corrupt(format!("cold archive does not hold manifest {old_manifest_key}")))?;
        if self
            .manifests
            .iter()
            .enumerate()
            .any(|(idx, existing)| idx != index && existing.manifest_key == replacement.manifest_key)
        {
            return Err(corrupt(format!(
                "replacement cold manifest key {} collides with an existing entry",
                replacement.manifest_key,
            )));
        }
        self.manifests[index] = replacement;
        self.sort();
        Ok(())
    }

    /// Removes and returns the summary named by `manifest_key`, if present.
    pub fn remove_summary(&mut self, manifest_key: &ObjectKey) -> Option<ColdManifestSummary> {
        let index = self.manifests.iter().position(|existing| &existing.manifest_key == manifest_key)?;
        Some(self.manifests.remove(index))
    }

    /// O(1) crypto-shredding retirement of every compartment-aligned manifest whose `compartment`
    /// equals `compartment_unit` and whose runs were admitted at or below `erase_cut`.
    pub fn retire_compartment(
        &mut self,
        compartment_unit: UnitDigest,
        erase_cut: Version,
    ) -> CompartmentRetirement {
        let mut retired = Vec::new();
        let mut kept = Vec::with_capacity(self.manifests.len());
        for summary in self.manifests.drain(..) {
            if summary.matches_compartment(compartment_unit) && summary.max_through <= erase_cut {
                retired.push(summary);
            } else {
                kept.push(summary);
            }
        }
        self.manifests = kept;
        CompartmentRetirement {
            retired_manifests: retired,
            remaining_manifests: self.manifests.len(),
        }
    }

    /// Selects summaries that cannot be skipped on a present-time OLTP read at head (`warm_floor`).
    ///
    /// When `fork_cap` is `None` and every cold manifest has `max_recency < warm_floor`, returns empty.
    pub fn select_for_head(
        &self,
        warm_floor: Timestamp,
        fork_cap: Option<ForkCap>,
    ) -> Vec<&ColdManifestSummary> {
        self.manifests
            .iter()
            .filter(|summary| !summary.skippable_at_head(warm_floor, fork_cap))
            .collect()
    }

    /// Selects summaries overlapping `FOR SYSTEM_TIME AS OF as_of`.
    pub fn select_for_system_time(
        &self,
        as_of: Timestamp,
        fork_cap: Option<ForkCap>,
    ) -> Vec<&ColdManifestSummary> {
        self.select_for_time_range(as_of, as_of, fork_cap)
    }

    /// Selects summaries overlapping the inclusive system-time window `[from, to]`.
    pub fn select_for_time_range(
        &self,
        from: Timestamp,
        to: Timestamp,
        fork_cap: Option<ForkCap>,
    ) -> Vec<&ColdManifestSummary> {
        self.manifests
            .iter()
            .filter(|summary| summary.matches_time_range(from, to, fork_cap))
            .collect()
    }

    /// Selects only manifests with `erase_settled_through < target_erase_cut`.
    pub fn unsettled_manifests(&self, target_erase_cut: Version) -> Vec<&ColdManifestSummary> {
        self.manifests
            .iter()
            .filter(|summary| summary.needs_erasure_settlement(target_erase_cut))
            .collect()
    }

    fn sort(&mut self) {
        self.manifests.sort_by(|left, right| left.sort_key().cmp(&right.sort_key()));
    }
}

/// Publishes `manifest` as a sealed immutable CoW object under `key` and returns its summary.
pub async fn put_cold_manifest(
    store: &UnitStore,
    key: ObjectKey,
    manifest: &ColdManifest,
) -> Result<ColdManifestSummary> {
    let encoded = manifest.encode()?;
    let unit = UnitName::new(key.clone()).map_err(|error| corrupt(error.to_string()))?;
    let _stored = store.put_unit(&unit, &FIXED, Bytes::from(encoded)).await?;
    manifest.summary(key)
}

/// Reads and decodes an immutable [`ColdManifest`] directly from `UnitStore` under `memory`.
pub async fn read_cold_manifest(
    store: &UnitStore,
    manifest_key: &ObjectKey,
    memory: &Arc<MemoryBudget>,
) -> Result<ColdManifest> {
    let mut admission = Admission::read(memory)?;
    let bytes = store.read_object(manifest_key, ObjectRead::Whole).await?;
    admission.charge(bytes.len() as u64)?;
    ColdManifest::decode(&bytes)
}

/// Loads and decodes an immutable [`ColdManifest`] through `BufferPool`, charging `memory` on pool fallback.
pub async fn load_cold_manifest(
    pool: &BufferPool,
    manifest_key: &ObjectKey,
    memory: &Arc<MemoryBudget>,
) -> Result<ColdManifest> {
    let lease = pool.get_or(manifest_key, memory).await?;
    ColdManifest::decode(lease.as_slice())
}

// Canonical binary codec --------------------------------------------------------------------------------------------

fn encode_entry(out: &mut Vec<u8>, entry: &ColdRunEntry) -> Result<()> {
    write_str(out, &entry.trie_key.to_string());
    write_str(out, entry.data_key.as_str());
    write_str(out, entry.meta_key.as_str());
    out.extend_from_slice(&entry.min_system_from.0.to_le_bytes());
    out.extend_from_slice(&entry.max_system_from.0.to_le_bytes());
    out.extend_from_slice(&entry.min_recency.0.to_le_bytes());
    out.extend_from_slice(&entry.max_recency.0.to_le_bytes());
    out.extend_from_slice(&entry.byte_len.to_le_bytes());
    write_opt_u64(out, entry.meta_byte_len);
    write_opt_bytes32(out, entry.data_sha256);
    write_opt_bytes32(out, entry.meta_sha256);
    write_opt_u64(out, entry.first.map(|version| version.0));
    write_opt_bytes32(out, entry.compartment_unit.map(|unit| unit.0));
    encode_opt_page_view(out, entry.page_view.as_ref());
    out.extend_from_slice(&entry.erase_settled_through.0.to_le_bytes());
    match entry.iids {
        None => out.push(0),
        Some(range) => {
            out.push(1);
            let (first, last) = range.prefixes();
            out.extend_from_slice(&first);
            out.extend_from_slice(&last);
        }
    }
    match &entry.source {
        None => out.push(0),
        Some(source) => {
            out.push(1);
            out.extend_from_slice(&source.source_catalog.0);
            out.extend_from_slice(&source.producer.0);
            out.extend_from_slice(&source.admitted.0.to_le_bytes());
            write_varint(out, source.descriptor.len() as u64);
            out.extend_from_slice(&source.descriptor);
            match &source.sections_view {
                None => out.push(0),
                Some(view) => {
                    out.push(1);
                    write_str(out, view.as_str());
                }
            }
        }
    }
    Ok(())
}

fn decode_entry(rest: &mut &[u8]) -> Result<ColdRunEntry> {
    let trie_raw = read_str(rest)?;
    let trie_key: TrieKey = trie_raw.parse().map_err(|error| corrupt(format!("invalid trie_key {trie_raw:?}: {error}")))?;
    let data_key = ObjectKey::new(read_str(rest)?).map_err(|error| corrupt(format!("invalid data_key: {error}")))?;
    let meta_key = ObjectKey::new(read_str(rest)?).map_err(|error| corrupt(format!("invalid meta_key: {error}")))?;
    let min_system_from = Timestamp(read_i64(rest)?);
    let max_system_from = Timestamp(read_i64(rest)?);
    let min_recency = Timestamp(read_i64(rest)?);
    let max_recency = Timestamp(read_i64(rest)?);
    let byte_len = read_u64(rest)?;
    let meta_byte_len = read_opt_u64(rest)?;
    let data_sha256 = read_opt_bytes32(rest)?;
    let meta_sha256 = read_opt_bytes32(rest)?;
    let first = read_opt_u64(rest)?.map(Version);
    let compartment_unit = read_opt_bytes32(rest)?.map(UnitDigest);
    let page_view = decode_opt_page_view(rest, &data_key)?;
    let erase_settled_through = Version(read_u64(rest)?);
    let iids = match read_u8(rest)? {
        0 => None,
        1 => {
            let first = read_fixed::<IID_PREFIX_BYTES>(rest)?;
            let last = read_fixed::<IID_PREFIX_BYTES>(rest)?;
            Some(
                IidPrefixRange::from_prefixes(first, last)
                    .ok_or_else(|| corrupt("iid prefix range first exceeds last"))?,
            )
        }
        tag => return Err(corrupt(format!("invalid iid range option tag {tag}"))),
    };
    let source = match read_u8(rest)? {
        0 => None,
        1 => {
            let source_catalog = rtdb_value::coord::SpaceId(read_fixed(rest)?);
            let producer = rtdb_value::coord::SpaceId(read_fixed(rest)?);
            let admitted = Version(read_u64(rest)?);
            let len = usize::try_from(read_varint(rest)?).map_err(corrupt)?;
            let (body, tail) = rest.split_at_checked(len).ok_or_else(|| corrupt("truncated source"))?;
            *rest = tail;
            let sections_view = match read_u8(rest)? {
                0 => None,
                1 => Some(ObjectKey::new(read_str(rest)?).map_err(|error| corrupt(format!("invalid sections view: {error}")))?),
                tag => return Err(corrupt(format!("invalid sections view option tag {tag}"))),
            };
            Some(ColdSource { descriptor: body.to_vec(), source_catalog, producer, admitted, sections_view })
        }
        _ => return Err(corrupt("invalid source tag")),
    };
    Ok(ColdRunEntry {
        source,
        trie_key,
        data_key,
        meta_key,
        min_system_from,
        max_system_from,
        min_recency,
        max_recency,
        byte_len,
        meta_byte_len,
        data_sha256,
        meta_sha256,
        first,
        compartment_unit,
        page_view,
        erase_settled_through,
        iids,
    })
}

fn encode_opt_page_view(out: &mut Vec<u8>, view: Option<&PageView>) {
    match view {
        None => out.push(0),
        Some(view) => {
            out.push(1);
            write_varint(out, view.pages().len() as u64);
            for (&page, patch) in view.pages() {
                out.extend_from_slice(&page.to_le_bytes());
                write_str(out, patch.patch.as_str());
                out.extend_from_slice(&patch.page.to_le_bytes());
            }
        }
    }
}

fn decode_opt_page_view(rest: &mut &[u8], base: &ObjectKey) -> Result<Option<PageView>> {
    match read_u8(rest)? {
        0 => Ok(None),
        1 => {
            let count = read_varint(rest)?;
            if count == 0 || count > rest.len() as u64 {
                return Err(corrupt("invalid page_view entry count"));
            }
            let count = usize::try_from(count).map_err(|_| corrupt("page_view count overflow"))?;
            let mut pages = BTreeMap::new();
            let mut prev_page = None::<u32>;
            for _ in 0..count {
                let page = u32::from_le_bytes(read_fixed::<4>(rest)?);
                if prev_page.is_some_and(|prev| prev >= page) {
                    return Err(corrupt("page_view pages are not strictly ascending"));
                }
                prev_page = Some(page);
                let patch_key = ObjectKey::new(read_str(rest)?)
                    .map_err(|error| corrupt(format!("invalid patch key: {error}")))?;
                let patch_page = u32::from_le_bytes(read_fixed::<4>(rest)?);
                pages.insert(page, PatchPage { patch: patch_key, page: patch_page });
            }
            PageView::new(base.clone(), pages)
                .map(Some)
                .map_err(|error| corrupt(format!("invalid page_view: {error}")))
        }
        tag => Err(corrupt(format!("invalid page_view option tag {tag}"))),
    }
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value & 0x7f) as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn read_varint(rest: &mut &[u8]) -> Result<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, tail) = rest.split_first().ok_or_else(|| corrupt("truncated varint"))?;
        *rest = tail;
        let bits = u64::from(byte & 0x7f);
        if shift == 63 && bits > 1 {
            return Err(corrupt("varint exceeds 64 bits"));
        }
        value |= bits << shift;
        if byte & 0x80 == 0 {
            if bits == 0 && shift > 0 {
                return Err(corrupt("non-minimal varint"));
            }
            return Ok(value);
        }
    }
    Err(corrupt("varint exceeds 64 bits"))
}

fn write_str(out: &mut Vec<u8>, value: &str) {
    write_varint(out, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

fn read_str<'a>(rest: &mut &'a [u8]) -> Result<&'a str> {
    let len = read_varint(rest)?;
    let len = usize::try_from(len).map_err(|_| corrupt("string length overflow"))?;
    if len > rest.len() {
        return Err(corrupt("truncated string"));
    }
    let (bytes, tail) = rest.split_at(len);
    *rest = tail;
    std::str::from_utf8(bytes).map_err(|_| corrupt("string is not valid UTF-8"))
}

fn read_u8(rest: &mut &[u8]) -> Result<u8> {
    let (&byte, tail) = rest.split_first().ok_or_else(|| corrupt("truncated byte"))?;
    *rest = tail;
    Ok(byte)
}

fn read_fixed<const N: usize>(rest: &mut &[u8]) -> Result<[u8; N]> {
    let (chunk, tail) = rest.split_first_chunk::<N>().ok_or_else(|| corrupt("truncated fixed field"))?;
    *rest = tail;
    Ok(*chunk)
}

fn read_u64(rest: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(read_fixed::<8>(rest)?))
}

fn read_i64(rest: &mut &[u8]) -> Result<i64> {
    Ok(i64::from_le_bytes(read_fixed::<8>(rest)?))
}

fn write_opt_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
}

fn read_opt_u64(rest: &mut &[u8]) -> Result<Option<u64>> {
    match read_u8(rest)? {
        0 => Ok(None),
        1 => read_u64(rest).map(Some),
        tag => Err(corrupt(format!("invalid optional u64 tag {tag}"))),
    }
}

fn write_opt_bytes32(out: &mut Vec<u8>, value: Option<[u8; 32]>) {
    match value {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v);
        }
    }
}

fn read_opt_bytes32(rest: &mut &[u8]) -> Result<Option<[u8; 32]>> {
    match read_u8(rest)? {
        0 => Ok(None),
        1 => read_fixed::<32>(rest).map(Some),
        tag => Err(corrupt(format!("invalid optional 32-byte tag {tag}"))),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{calendar::CivilDate, id::TableRef};

    use super::*;
    use crate::proto::publication;

    fn hist_key(day: u32, through: u64) -> TrieKey {
        let date = CivilDate::from_epoch_day(19_000 + i64::from(day)).unwrap();
        TrieKey::new(2, Some(date), Vec::new(), Version(through)).unwrap()
    }

    fn entry(
        day: u32,
        through: u64,
        parquet: bool,
        compartment: Option<UnitDigest>,
        settled: u64,
    ) -> ColdRunEntry {
        let trie_key = hist_key(day, through);
        let ext = if parquet { "parquet" } else { "arrow" };
        let data_key = ObjectKey::new(format!("tables/1/data/{trie_key}.{ext}")).unwrap();
        let meta_key = ObjectKey::new(format!("tables/1/meta/{trie_key}.arrow")).unwrap();
        let base = i64::from(day) * 1_000;
        ColdRunEntry {
            source: None,
            trie_key,
            data_key,
            meta_key,
            min_system_from: Timestamp(base),
            max_system_from: Timestamp(base + 500),
            min_recency: Timestamp(base + 100),
            max_recency: Timestamp(base + 900),
            byte_len: 65_536,
            meta_byte_len: Some(4_096),
            data_sha256: Some([day as u8; 32]),
            meta_sha256: Some([day.wrapping_add(1) as u8; 32]),
            first: Some(Version(through.saturating_sub(1))),
            compartment_unit: compartment,
            page_view: None,
            erase_settled_through: Version(settled),
            iids: IidPrefixRange::from_prefixes([0, 0, 0, 0], [0xff, 0xff, 0xff, 0xff]),
        }
    }

    fn hot_descriptor(trie_key: &TrieKey, seq: u64) -> publication::File {
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let data = PhysicalObjectName { sequence: seq, ..producer }.history_name();
        let meta = PhysicalObjectName { sequence: seq + 100_000, ..producer }.history_name();
        publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data.into()),
                sha256: Some(vec![1; 32]),
                length: Some(4096),
                version: None,
                sealed: None,
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta.into()),
                sha256: Some(vec![2; 32]),
                length: Some(512),
                version: None,
                sealed: None,
            }),
            trie_key: Some(trie_key.to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn oversized_overlay_leaves_the_single_record_budget_for_the_next_run() {
        let small = entry(1, 10, true, None, 5);
        let pages = (0..20_000u32).map(|page| {
            let hash = Sha256::digest(page.to_le_bytes());
            let patch = ObjectKey::new(format!("patch/{hash:x}")).unwrap();
            (page, PatchPage { patch, page: 0 })
        }).collect();
        let large = small.clone().with_page_view(PageView::new(small.data_key.clone(), pages).unwrap()).unwrap();
        let mut budget = 512 * 1024;
        assert!(!large.fits_offload(&mut budget).unwrap());
        assert_eq!(budget, 512 * 1024);
        assert!(small.fits_offload(&mut budget).unwrap());
        assert!(budget < 512 * 1024);
    }

    #[test]
    fn a_followed_cold_run_reads_the_sections_recorded_through_its_view_and_no_other() {
        let mut original = hot_descriptor(&hist_key(1, 10), 1);
        original.index_backfills.push(publication::IndexBackfill {
            identity: Some(vec![4; 32]), generation: Some(7),
            outcome: Some(publication::index_backfill::Outcome::Runs(publication::IndexRuns { objects: Vec::new() })),
            planned: None,
        });
        let followed = Arc::new(hot_descriptor(&hist_key(1, 10), 2));
        let view = CatalogTrie::published(&followed).unwrap().metadata_key();
        let source = |sections_view: Option<ObjectKey>| ColdSource {
            descriptor: original.descriptor_body(), source_catalog: rtdb_value::coord::SpaceId([1; 32]),
            producer: rtdb_value::coord::SpaceId([1; 32]), admitted: Version(3), sections_view,
        };

        let read = source(Some(view.clone())).read_through(Arc::clone(&followed)).unwrap();
        assert_eq!(read.metadata, followed.metadata);
        assert_eq!(read.index_backfills, original.index_backfills, "a section derived through the view is read through it");

        let earlier = CatalogTrie::published(&original).unwrap().metadata_key();
        assert!(source(Some(earlier)).read_through(Arc::clone(&followed)).unwrap().index_backfills.is_empty(),
            "a later successor's patch, not the descriptor, carries a section derived through an earlier view");
        assert!(source(None).read_through(Arc::clone(&followed)).unwrap().index_backfills.is_empty());
        let unfollowed = Arc::new(original.clone());
        assert_eq!(source(Some(view)).read_through(Arc::clone(&unfollowed)).unwrap(), unfollowed);
    }

    #[test]
    fn cold_source_survives_restart_and_refuses_a_substituted_data_key() {
        let file = hot_descriptor(&hist_key(1, 10), 1);
        let trie = CatalogTrie::published(&file).unwrap().with_first(Version(2));
        let mut run = ColdRunEntry::from_catalog_trie(
            &trie, Timestamp(0), Timestamp(1), Timestamp(0), Timestamp(1), None, Version(0),
        ).unwrap();
        run.source = Some(ColdSource {
            descriptor: file.descriptor_body(), source_catalog: rtdb_value::coord::SpaceId([1; 32]),
            producer: rtdb_value::coord::SpaceId([2; 32]), admitted: Version(11),
            sections_view: Some(ObjectKey::new("~objects/view.arrow").unwrap()),
        });
        let manifest = ColdManifest::new(vec![run.clone()]).unwrap();
        assert_eq!(ColdManifest::decode(&manifest.encode().unwrap()).unwrap(), manifest);
        let mut budget = manifest.encode().unwrap().len() - 1;
        assert!(!run.fits_offload(&mut budget).unwrap());
        run.data_key = run.meta_key.clone();
        assert!(ColdManifest::new(vec![run]).is_err());
    }

    #[test]
    fn cold_manifest_round_trips_parquet_arrow_and_page_view_and_refuses_corrupt_wire() {
        let tenant = UnitDigest::of(b"tenant-alpha");
        let mut e1 = entry(1, 10, true, Some(tenant), 5);
        let patch = ObjectKey::new("data/db1/patches/0001.pages").unwrap();
        let view = PageView::new(
            e1.data_key.clone(),
            BTreeMap::from([(2, PatchPage { patch: patch.clone(), page: 0 })]),
        )
        .unwrap();
        e1 = e1.with_page_view(view.clone()).unwrap();
        let e2 = entry(2, 20, false, Some(tenant), 12);

        assert!(e1.is_parquet());
        assert!(!e1.is_arrow());
        assert!(e2.is_arrow());
        assert!(e1.referenced_objects().unwrap().contains(&patch));

        let manifest = ColdManifest::new(vec![e2.clone(), e1.clone()]).unwrap();
        let encoded = manifest.encode().unwrap();
        let decoded = ColdManifest::decode(&encoded).unwrap();
        assert_eq!(decoded, manifest);
        assert_eq!(decoded.entries[0], e1, "canonical order sorts ascending");
        assert_eq!(decoded.entries[1], e2);

        let manifest_key = ObjectKey::new("tables/1/cold/manifest-0001.rcm").unwrap();
        let summary = manifest.summary(manifest_key.clone()).unwrap();
        assert_eq!(summary.manifest_key, manifest_key);
        assert_eq!(summary.run_count, 2);
        assert_eq!(summary.byte_len, 131_072);
        assert_eq!(summary.erase_settled_through, Version(5), "summary tracks min settled version");
        assert_eq!(summary.compartment, Some(tenant));
        assert_eq!(summary.max_through, Version(20));

        // Corrupt magic, version, truncation, trailing bytes all refuse with typed COLD_MANIFEST anomaly.
        assert_eq!(ColdManifest::decode(b"XXXX").unwrap_err().code, crate::errors::COLD_MANIFEST);
        let mut bad_ver = encoded.clone();
        bad_ver[4] = 99;
        assert_eq!(ColdManifest::decode(&bad_ver).unwrap_err().code, crate::errors::COLD_MANIFEST);
        assert_eq!(
            ColdManifest::decode(&encoded[..encoded.len() - 1]).unwrap_err().code,
            crate::errors::COLD_MANIFEST,
        );
        let mut trailing = encoded.clone();
        trailing.push(0);
        assert_eq!(ColdManifest::decode(&trailing).unwrap_err().code, crate::errors::COLD_MANIFEST);
        assert_eq!(ColdManifest::new(Vec::new()).unwrap_err().code, crate::errors::COLD_MANIFEST);
    }

    #[test]
    fn offloading_over_1000_historical_runs_keeps_hot_trie_catalog_bounded() {
        let table = TableRef::new("public", "events");
        let total_runs = 1_024u32;
        let hot_tries: Vec<CatalogTrie> = (0..total_runs)
            .map(|i| {
                let tk = hist_key(i, u64::from(i) + 1);
                CatalogTrie::published(&hot_descriptor(&tk, u64::from(i) + 1)).unwrap()
            })
            .collect();
        let mut catalog = TrieCatalog::default()
            .with_live_tries(table.clone(), hot_tries)
            .unwrap();
        assert_eq!(catalog.iter_tries(&table).count(), total_runs as usize);

        // Offload 1,024 runs in 4 manifests of 256 runs each, keeping only 16 warm runs hot.
        let offload_count = 1_008u32;
        for chunk in 0..4u32 {
            let start = chunk * 252;
            let end = (start + 252).min(offload_count);
            let runs: Vec<ColdRunEntry> = (start..end)
                .map(|i| {
                    let tk = hist_key(i, u64::from(i) + 1);
                    let trie = catalog.trie(&table, &tk).unwrap();
                    let base = i64::from(i) * 1_000;
                    ColdRunEntry::from_catalog_trie(
                        trie,
                        Timestamp(base),
                        Timestamp(base + 500),
                        Timestamp(base + 100),
                        Timestamp(base + 900),
                        None,
                        Version(0),
                    )
                    .unwrap()
                })
                .collect();
            let key = ObjectKey::new(format!("tables/1/cold/manifest-{chunk:04}.rcm")).unwrap();
            let outcome = catalog.offload_to_cold_manifest(&table, runs, key).unwrap();
            assert_eq!(outcome.summary.run_count, 252);
            catalog = outcome.catalog;
        }

        assert_eq!(catalog.iter_tries(&table).count(), (total_runs - offload_count) as usize);
        let cold = catalog.cold_archive(&table).unwrap();
        assert_eq!(cold.len(), 4);
        assert_eq!(cold.total_runs(), u64::from(offload_count));

        // Present-time OLTP read with warm_floor past all cold runs prunes 100% of manifests.
        let warm_floor = Timestamp(i64::from(offload_count) * 1_000);
        assert!(cold.select_for_head(warm_floor, None).is_empty());

        // Historical point query selects only the single overlapping manifest.
        let target = Timestamp(300 * 1_000 + 250);
        let selected = cold.select_for_system_time(target, None);
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].manifest_key.as_str(), "tables/1/cold/manifest-0001.rcm");
    }

    #[test]
    fn compartment_crypto_shred_and_atomic_manifest_replacement_operate_in_o1_summaries() {
        let table = TableRef::new("public", "tenant_ledger");
        let tenant_a = UnitDigest::of(b"tenant-a");
        let tenant_b = UnitDigest::of(b"tenant-b");

        let m_a_key = ObjectKey::new("tables/1/cold/tenant-a-0001.rcm").unwrap();
        let m_b_key = ObjectKey::new("tables/1/cold/tenant-b-0001.rcm").unwrap();
        let m_a = ColdManifest::new(vec![entry(1, 10, true, Some(tenant_a), 5)]).unwrap();
        let m_b = ColdManifest::new(vec![entry(2, 20, true, Some(tenant_b), 5)]).unwrap();

        let mut root = ColdArchiveRoot::default();
        root.push_summary(m_a.summary(m_a_key.clone()).unwrap()).unwrap();
        root.push_summary(m_b.summary(m_b_key.clone()).unwrap()).unwrap();
        let catalog = TrieCatalog::default().with_cold_archive(table.clone(), root).unwrap();

        // Advance erase_settled_through on tenant B via atomic replace_cold_manifest.
        let m_b_settled_key = ObjectKey::new("tables/1/cold/tenant-b-0002.rcm").unwrap();
        let m_b_settled = m_b.with_erase_settled_through(Version(50));
        let catalog = catalog
            .replace_cold_manifest(&table, &m_b_key, m_b_settled.summary(m_b_settled_key.clone()).unwrap())
            .unwrap();
        let cold = catalog.cold_archive(&table).unwrap();
        assert_eq!(cold.unsettled_manifests(Version(50)).len(), 1);
        assert_eq!(cold.unsettled_manifests(Version(50))[0].manifest_key, m_a_key);

        // O(1) crypto-shredding retirement of tenant A once keyhome retires its unit key.
        let (catalog, retirement) = catalog.retire_compartment_runs(&table, tenant_a, Version(15));
        assert_eq!(retirement.retired_manifests.len(), 1);
        assert_eq!(retirement.retired_manifests[0].manifest_key, m_a_key);
        assert_eq!(retirement.remaining_manifests, 1);
        let cold = catalog.cold_archive(&table).unwrap();
        assert_eq!(cold.len(), 1);
        assert_eq!(cold.manifests[0].manifest_key, m_b_settled_key);
        assert!(cold.unsettled_manifests(Version(50)).is_empty());
    }

    #[tokio::test]
    async fn put_and_read_cold_manifest_round_trips_through_sealed_unit_store() {
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 20);
        let manifest = ColdManifest::new(vec![entry(3, 30, true, None, 10)]).unwrap();
        let key = ObjectKey::new("catalog/tables/1/cold/sealed-0001.rcm").unwrap();
        let summary = put_cold_manifest(&store, key.clone(), &manifest).await.unwrap();
        assert_eq!(summary.manifest_key, key);
        assert_eq!(summary.run_count, 1);
        let loaded = read_cold_manifest(&store, &key, &memory).await.unwrap();
        assert_eq!(loaded, manifest);
    }
}
