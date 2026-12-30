//! Hierarchical cold manifests for offloading aged historical runs from the hot `CatalogTrie`.
//!
//! Over multi-year retention windows, keeping every aged `r<date>` run inside the active
//! `CatalogTrie` would bloat checkpoints, writer failover, and hot OLTP reads.
//! Cold runs graduate out of the hot `CatalogTrie` into immutable copy-on-write [`ColdManifest`]
//! objects on object storage (up to [`MAX_COLD_MANIFEST_RUNS`] runs per manifest), while each
//! table retains only a compact [`ColdArchiveRoot`] of [`ColdManifestSummary`] records in
//! `DbHead` / `TrieCatalog`.
//!
//! Wire form, `rtdb.cold-manifest.v3`:
//! - 4-byte magic `RCM1`
//! - 1-byte format version tag (`4`)
//! - LEB128 varint entry count (`1..=256`)
//! - Strictly ascending entries ordered by `(trie_key, data_key)`.

use std::{
    collections::BTreeSet,
    sync::Arc,
};

use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{IID_PREFIX_BYTES, IidPrefixRange};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_storage_encoding::page_layout::FIXED;
use rtdb_store::ObjectRead;
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_unit_contract::{page_view::PageView, unit_name::UnitName};
use rtdb_storage_encoding::{
    budget::ByteBudget,
    coord::Version,
    id::Iid,
    object::{ObjectName, ObjectSpace, PhysicalObjectName},
    key_id::KeyId,
};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_scalar::varint};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::{Admission, CatalogTrie, ForkCap, PublishedObject, RunsThrough, published_object::invalid, trie_catalog_step};
use rtdb_store::ExpectedObject;
#[cfg(test)]
use crate::TrieCatalog;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cold_manifest_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recorded_sections;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod span;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standing;

pub use standing::holds_none_below;

/// Maximum number of [`ColdRunEntry`] records stored in one immutable [`ColdManifest`].
pub const MAX_COLD_MANIFEST_RUNS: usize = 256;

/// Canonical wire version tag for `rtdb.cold-manifest.v3`: a run carries no page overlay of its own, its view is its
/// source descriptor's.
pub const COLD_MANIFEST_VERSION: u8 = 4;

const COLD_MANIFEST_MAGIC: &[u8; 4] = b"RCM1";

fn corrupt(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::COLD_MANIFEST, format!("A cold manifest is malformed: {message}"))
}

pub use crate::cold_run::{ColdRunEntry, ColdSource};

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
    fn merge_backfills(
        original: crate::proto::publication::File,
        followed: &crate::proto::publication::File,
        trie: &CatalogTrie,
    ) -> Arc<crate::proto::publication::File> {
        let carried: BTreeSet<([u8; 32], u64)> = trie.index_sections().sections.iter().map(|(key, _)| *key).collect();
        let mut file = followed.clone();
        file.index_backfills.extend(original.index_backfills.into_iter()
            .filter(|backfill| backfill.key().is_ok_and(|key| !carried.contains(&key))));
        Arc::new(file)
    }

    pub fn read_through(&self, followed: Arc<crate::proto::publication::File>) -> Result<Arc<crate::proto::publication::File>> {
        let Some(view) = &self.sections_view else { return Ok(followed) };
        let original = self.file()?;
        let same_metadata = followed.metadata == original.metadata;
        let trie = if same_metadata { None } else { Some(CatalogTrie::published(&followed)?) };
        let view_matches = trie.as_ref().is_some_and(|t| &t.metadata_key() == view);
        match (cold_manifest_step::read_through_action(true, same_metadata, view_matches), trie) {
            (cold_manifest_step::ReadThroughAction::MergeBackfills, Some(trie)) => Ok(Self::merge_backfills(original, &followed, &trie)),
            _ => Ok(followed),
        }
    }

    fn objects(&self) -> Result<Vec<ObjectKey>> {
        self.file()?.physical_keys().collect()
    }
}

impl CatalogTrie {
    /// Materializes a [`crate::ColdRunEntry`] from a loaded [`crate::ColdManifest`] into a scan-ready [`CatalogTrie`],
    /// reading its data through its source descriptor's page view, where the descriptor overlays one, and applying
    /// `fork_cap`.
    pub fn from_cold_entry(
        entry: &ColdRunEntry,
        fork_cap: Option<ForkCap>,
    ) -> Result<Self> {
        entry.validate()?;
        let data_file_size = trie_catalog_step::data_size_i64(entry.byte_len)
            .ok_or_else(|| invalid("A cold run's data length exceeds the trie size range"))?;
        let (view, data_format) = Self::cold_entry_source(entry)?;
        let data = Self::cold_entry_data_object(entry, view)?;
        let metadata_file = Self::cold_entry_meta_object(entry);
        Ok(Self::cold(entry, fork_cap, data_file_size, data_format, data, metadata_file))
    }

    fn cold_entry_source(
        entry: &ColdRunEntry,
    ) -> Result<(Option<rtdb_unit_contract::page_view::PageView>, Option<rtdb_format_keys::DataFormat>)> {
        match &entry.source {
            Some(source) => {
                let trie = Self::published(&source.file()?)?;
                Ok((trie.data.view, trie.data_format))
            }
            None => Ok((None, None)),
        }
    }

    fn cold_entry_data_object(
        entry: &ColdRunEntry,
        view: Option<rtdb_unit_contract::page_view::PageView>,
    ) -> Result<PublishedObject> {
        let name = ColdRunEntry::synthetic_object_name(
            &entry.data_key,
            entry.trie_key.through().0,
        );
        let (key, view, expected) = match view {
            Some(view) => {
                let view_key = view.key()
                    .map_err(|error| invalid(format!("A cold run's page view is malformed: {error}")))?;
                (view_key, Some(view), None)
            }
            None => (
                entry.data_key.clone(),
                None,
                entry.data_sha256.map(|sha256| ExpectedObject { sha256, length: Some(entry.byte_len) }),
            ),
        };
        Ok(PublishedObject { name, key, view, expected })
    }

    fn cold_entry_meta_object(entry: &ColdRunEntry) -> PublishedObject {
        let name = ColdRunEntry::synthetic_object_name(
            &entry.meta_key,
            entry.trie_key.through().0,
        );
        PublishedObject {
            name,
            key: entry.meta_key.clone(),
            view: None,
            expected: entry.meta_sha256.map(|sha256| ExpectedObject {
                sha256,
                length: entry.meta_byte_len,
            }),
        }
    }
}

impl ColdRunEntry {
    /// Charge before counting a run. Singleton framing overestimates the combined manifest
    /// even when the count grows to two bytes. A refused run leaves room for later candidates.
    pub fn fits_offload(&self, manifest: &mut ByteBudget) -> Result<bool> {
        let bytes = ColdManifest::new(vec![self.clone()])?.encode()?.len();
        Ok(manifest.spend(bytes as u64))
    }

    /// Checks structural invariants of this cold run entry.
    pub fn validate(&self) -> Result<()> {
        if let Some(source) = &self.source {
            let file = source.file()?;
            let trie = CatalogTrie::published(&file)?;
            source.objects()?;
            let data_key_eq = trie.data.view.as_ref().map_or(&trie.data.key, PageView::base) == &self.data_key;
            if !cold_manifest_step::source_matches_entry(
                self.first.is_some(),
                trie.key == self.trie_key,
                trie.metadata_key() == self.meta_key,
                data_key_eq,
                file.cold_compartment()? == self.compartment_unit,
            ) {
                return Err(corrupt("cold run differs from its erasure source"));
            }
        }
        if !cold_manifest_step::time_bounds_valid(
            self.min_system_from.0,
            self.max_system_from.0,
            self.min_recency.0,
            self.max_recency.0,
        ) {
            return Err(corrupt("cold run timestamps are out of order"));
        }
        Ok(())
    }

    /// Whether `data_key` addresses a Parquet cold data object.
    #[cfg(test)]
    pub fn is_parquet(&self) -> bool {
        self.data_key.as_str().ends_with(".parquet")
    }

    /// Whether `data_key` addresses an Arrow IPC data object.
    #[cfg(test)]
    pub fn is_arrow(&self) -> bool {
        self.data_key.as_str().ends_with(".arrow")
    }

    /// Whether this run overlaps `[from, to]`, accounting for an inherited [`ForkCap`].
    ///
    /// A fork cap may hide a parent write that superseded a row after `cap.system_time`, so
    /// recency pruning lowers its floor to `from.min(cap.system_time)` whenever a cap applies.
    pub fn matches_time_range_with_cap(&self, from: Timestamp, to: Timestamp, cap: Option<ForkCap>) -> bool {
        standing::may_stand(self.min_system_from.0, self.max_recency.0, from.0, to.0, cap.map(|cap| cap.system_time.0))
    }

    /// Whether this run's partition and recorded IID prefix bounds can hold `iid`.
    pub fn matches_iid(&self, iid: Iid) -> bool {
        rtdb_format::metadata::iid_path::path_contains(self.trie_key.part(), iid)
            && self.iids.is_none_or(|range| range.may_hold(iid))
    }

    /// Every physical object key referenced by this run: its data and metadata, and every other object its source
    /// descriptor names, its overlaid patch objects included.
    pub fn referenced_objects(&self) -> Result<Vec<ObjectKey>> {
        let mut keys = Vec::with_capacity(2);
        if let Some(source) = &self.source {
            for object in source.objects()? {
                if cold_manifest_step::extra_referenced_object(object == self.data_key, object == self.meta_key) {
                    keys.push(object);
                }
            }
        }
        keys.push(self.data_key.clone());
        keys.push(self.meta_key.clone());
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
        backfill.key()?;
        file.record_backfill(backfill);
        source.descriptor = file.descriptor_body();
        source.sections_view = Some(view.clone());
        self.validate()?;
        Ok(self)
    }

    /// Advances this run's settled physical-erasure watermark monotonically.
    pub fn with_erase_settled_through(mut self, version: Version) -> Self {
        self.erase_settled_through = Version(cold_manifest_step::advance_settled_version(
            self.erase_settled_through.0,
            version.0,
        ));
        self
    }

    /// Projects a hot [`CatalogTrie`] into a [`ColdRunEntry`] ready for offloading.
    pub fn from_catalog_trie(
        trie: &CatalogTrie,
        min_system_from: Timestamp,
        max_system_from: Timestamp,
        min_recency: Timestamp,
        max_recency: Timestamp,
        compartment_unit: Option<KeyId>,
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

    fn span(&self) -> span::Span {
        span::Span {
            least_from: self.min_system_from.0, most_from: self.max_system_from.0,
            least_recency: self.min_recency.0, recency: self.max_recency.0,
            settled: self.erase_settled_through.0, through: self.trie_key.through().0,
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
    /// The version that the oldest of the runs was admitted at, where each run names its source.
    pub fn oldest_admission(&self) -> Option<Version> {
        self.entries.iter().map(|run| run.source.as_ref().map(|source| source.admitted)).min()?
    }

    /// Constructs a canonical [`ColdManifest`], enforcing `1..=MAX_COLD_MANIFEST_RUNS`,
    /// per-entry invariants, canonical sort order, and unique `(trie_key, data_key)` pairs.
    pub fn new(mut entries: Vec<ColdRunEntry>) -> Result<Self> {
        if !cold_manifest_step::entry_count_valid(entries.len() as u64, MAX_COLD_MANIFEST_RUNS as u64) {
            return Err(corrupt(format!(
                "a cold manifest holds 1..={MAX_COLD_MANIFEST_RUNS} runs, got {}",
                entries.len(),
            )));
        }
        for entry in &entries {
            entry.validate()?;
        }
        entries.sort_by(|left, right| left.sort_key().cmp(&right.sort_key()));
        for (left, right) in entries.iter().zip(entries.iter().skip(1)) {
            if left.sort_key() == right.sort_key() {
                return Err(corrupt(format!(
                    "duplicate cold run entry for {} ({})",
                    left.trie_key, left.data_key,
                )));
            }
        }
        Ok(Self { entries })
    }

    /// Encodes this manifest in canonical `rtdb.cold-manifest.v3` wire form.
    pub fn encode(&self) -> Result<Vec<u8>> {
        if !cold_manifest_step::entry_count_valid(self.entries.len() as u64, MAX_COLD_MANIFEST_RUNS as u64) {
            return Err(corrupt("cold manifest entry count is outside 1..=256"));
        }
        for entry in &self.entries {
            entry.validate()?;
        }
        if !self.entries.is_sorted_by(|left, right| left.sort_key() < right.sort_key()) {
            return Err(corrupt("cold manifest entries are not strictly ascending"));
        }
        let mut out = Vec::with_capacity(64 + self.entries.len() * 192);
        out.extend_from_slice(COLD_MANIFEST_MAGIC);
        out.push(COLD_MANIFEST_VERSION);
        varint::append(&mut out, self.entries.len() as u64);
        for entry in &self.entries {
            encode_entry(&mut out, entry)?;
        }
        Ok(out)
    }

    /// Decodes a canonical `rtdb.cold-manifest.v3` payload, returning a typed [`Anomaly`]
    /// (`crate::errors::COLD_MANIFEST`) on any magic, version, ordering, invariant, or framing error.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes
            .strip_prefix(COLD_MANIFEST_MAGIC.as_slice())
            .ok_or_else(|| corrupt("missing RCM1 magic"))?;
        let (&version, tail) = rest.split_first().ok_or_else(|| corrupt("missing version tag"))?;
        rest = tail;
        if !cold_manifest_step::manifest_version_valid(version, COLD_MANIFEST_VERSION) {
            return Err(corrupt(format!("unsupported version tag {version}")));
        }
        let count = varint::read(&mut rest, corrupt)?;
        if !cold_manifest_step::entry_count_valid(count, MAX_COLD_MANIFEST_RUNS as u64) {
            return Err(corrupt(format!("entry count {count} is outside 1..={MAX_COLD_MANIFEST_RUNS}")));
        }
        let count = usize::try_from(count).map_err(|_| corrupt("entry count overflow"))?;
        let mut entries: Vec<ColdRunEntry> = Vec::with_capacity(count);
        for _ in 0..count {
            entries.push(decode_entry(&mut rest)?);
        }
        // The encoder refuses an invalid entry and entries out of strict (trie_key, data_key) order, and the bytes must be
        // exactly its output, so a trailing byte or any second form of the manifest is refused here too.
        let decoded = Self { entries };
        if !rtdb_value::canonical::is_encoding(bytes, &decoded.encode()?) {
            return Err(corrupt("bytes are not the encoding of the cold manifest they decode to"));
        }
        Ok(decoded)
    }

    /// SHA-256 digest of the canonical encoded manifest bytes.
    pub fn digest(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(self.encode()?).into())
    }

    /// Computes the compact [`ColdManifestSummary`] for `ColdArchiveRoot` from this manifest's entries.
    pub fn summary(&self, manifest_key: ObjectKey) -> Result<ColdManifestSummary> {
        let spans: Vec<_> = self.entries.iter().map(ColdRunEntry::span).collect();
        let (Some(first), Some(all)) = (self.entries.first(), span::Span::of_all(&spans)) else {
            return Err(corrupt("empty cold manifest"));
        };
        let mut byte_len = 0u64;
        let mut compartment = first.compartment_unit;

        for entry in &self.entries {
            entry.validate()?;
            byte_len = cold_manifest_step::saturating_byte_total(byte_len, entry.byte_len);
            if entry.compartment_unit != compartment {
                compartment = None;
            }
        }

        let runs = self.entries.iter().map(ColdRunEntry::section_keys).collect::<Result<Vec<_>>>()?;
        let sections = runs.iter().flat_map(|(keys, _)| keys.iter().copied()).collect::<BTreeSet<_>>().into_iter()
            .filter(|key| recorded_sections::every_run_answers(&runs, key.1, |(keys, last)| (keys.contains(key), *last)))
            .collect();

        let run_count = u32::try_from(self.entries.len())
            .map_err(|_| corrupt("cold manifest run count overflow"))?;
        Ok(ColdManifestSummary {
            manifest_sha256: self.digest()?,
            manifest_key,
            min_system_from: Timestamp(all.least_from),
            max_system_from: Timestamp(all.most_from),
            min_recency: Timestamp(all.least_recency),
            max_recency: Timestamp(all.recency),
            run_count,
            byte_len,
            erase_settled_through: Version(all.settled),
            compartment,
            max_through: RunsThrough(Version(all.through)),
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

    /// The successor manifest recording `backfills`, each the outcome of one index section key for the run its trie key
    /// names, on that run's descriptor, derived through the metadata object `view` names: every run, bound and source
    /// stays as it is, so the successor reads exactly the rows this manifest does and advertises one more section (S3 in
    /// `spec/index.allium`).
    pub fn with_index_backfills<'a>(
        &self, backfills: impl IntoIterator<Item = (&'a TrieKey, &'a crate::proto::publication::IndexBackfill, &'a ObjectKey)>,
    ) -> Result<Self> {
        let mut next = self.entries.clone();
        for (trie_key, backfill, view) in backfills {
            let entry = next.iter_mut().find(|entry| &entry.trie_key == trie_key)
                .ok_or_else(|| corrupt(format!("cold manifest does not hold run {trie_key}")))?;
            *entry = entry.clone().with_index_backfill(backfill, view)?;
        }
        Self::new(next)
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
    pub compartment: Option<KeyId>,
    /// Highest `TrieKey::through()` among runs in this manifest, binding inherited [`ForkCap`]s.
    pub max_through: RunsThrough,
    /// The index section keys `(projection identity, generation)` that every run of this manifest either advertises on
    /// its descriptor or predates, ascending: a read or coverage count of such a key reads this manifest's runs' own
    /// sections, and one of any other key it reaches counts the manifest's runs as missing.
    pub sections: Vec<([u8; 32], u64)>,
}

impl ColdManifestSummary {
    /// The manifest this summary names, refused where its stored bytes describe another.
    pub async fn open(&self, store: &UnitStore, memory: &Arc<MemoryBudget>) -> Result<ColdManifest> {
        let manifest = read_cold_manifest(store, &self.manifest_key, memory).await?;
        if manifest.summary(self.manifest_key.clone())? != *self {
            return Err(corrupt("a stored cold manifest differs from the summary its head records"));
        }
        Ok(manifest)
    }

    /// The object this summary names, as a publication names it.
    pub fn object(&self) -> Result<rtdb_storage_encoding::object::ObjectName> {
        self.manifest_key.as_str().parse::<rtdb_storage_encoding::object::PhysicalObjectName>()
            .map(rtdb_storage_encoding::object::PhysicalObjectName::history_name)
            .map_err(|_| corrupt("a manifest is not a publication object"))
    }

    /// Checks structural invariants of this summary.
    pub fn validate(&self) -> Result<()> {
        if !cold_manifest_step::time_bounds_valid(
            self.min_system_from.0,
            self.max_system_from.0,
            self.min_recency.0,
            self.max_recency.0,
        ) {
            return Err(corrupt("summary timestamps are out of order"));
        }
        if !cold_manifest_step::entry_count_valid(u64::from(self.run_count), MAX_COLD_MANIFEST_RUNS as u64) {
            return Err(corrupt(format!(
                "summary run_count {} is outside 1..={MAX_COLD_MANIFEST_RUNS}",
                self.run_count,
            )));
        }
        if !self.sections.is_sorted_by(|left, right| left < right) {
            return Err(corrupt("summary section keys are not strictly ascending"));
        }
        Ok(())
    }

    /// Whether this manifest overlaps the inclusive system-time window `[from, to]`.
    pub fn matches_time_range(&self, from: Timestamp, to: Timestamp, fork_cap: Option<ForkCap>) -> bool {
        standing::may_stand(self.min_system_from.0, self.max_recency.0, from.0, to.0, fork_cap.map(|cap| cap.system_time.0))
    }

    /// Whether no version of these runs ended before `floor`.
    pub fn holds_none_below(&self, floor: Timestamp) -> bool { holds_none_below(self.min_system_from.0, floor.0) }

    /// Whether this manifest's erase settlement lags `last_erase`, its table's latest erase: until a successor settles
    /// it, no section or backfill over its runs plans (`spec/erasure.allium` `SettleColdErasure`).
    pub fn needs_erasure_settlement(&self, last_erase: Version) -> bool {
        cold_manifest_step::needs_erasure_settlement(self.erase_settled_through.0, last_erase.0)
    }

    /// Whether a run of this manifest may hold rows of a table generation starting at `generation`: its newest run's
    /// `through` reaches it. A manifest that does not holds no row an index section of that generation covers.
    pub fn reaches(&self, generation: u64) -> bool {
        recorded_sections::reaches(self.max_through.0.0, generation)
    }

    /// Whether every run of this manifest a read of `key` reads carries `key`'s section: the manifest holds no row of the
    /// key's generation, or its summary records the key.
    pub fn covers(&self, key: &rtdb_index::section::SectionKey) -> bool {
        let recorded = self.sections.binary_search(&(key.identity, key.generation)).is_ok();
        recorded_sections::manifest_answers(self.max_through.0.0, key.generation, recorded)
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

impl ColdArchiveRoot {
    pub fn is_empty(&self) -> bool {
        self.manifests.is_empty()
    }

    pub fn len(&self) -> usize {
        self.manifests.len()
    }

    #[cfg(test)]
    pub fn total_runs(&self) -> u64 {
        self.manifests.iter().map(|summary| u64::from(summary.run_count)).sum()
    }

    pub fn total_bytes(&self) -> u64 {
        self.manifests.iter().fold(0u64, |total, summary| {
            cold_manifest_step::saturating_byte_total(total, summary.byte_len)
        })
    }

    pub fn max_recency(&self) -> Option<Timestamp> {
        self.manifests.iter().map(|summary| summary.max_recency).max()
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

    /// Atomically replaces `old_manifest_key` with `replacement`, its successor: one recording index sections or
    /// advancing `erase_settled_through`.
    pub fn replace_summary(
        &mut self,
        old_manifest_key: &ObjectKey,
        replacement: ColdManifestSummary,
    ) -> Result<()> {
        replacement.validate()?;
        let (mut replaced_idx, mut collides) = (None, false);
        for (idx, existing) in self.manifests.iter().enumerate() {
            if replaced_idx.is_none() && &existing.manifest_key == old_manifest_key {
                replaced_idx = Some(idx);
            } else {
                collides |= existing.manifest_key == replacement.manifest_key;
            }
        }
        match cold_manifest_step::replace_summary_verdict(replaced_idx.is_some(), collides) {
            cold_manifest_step::ReplaceSummaryVerdict::MissingOld => {
                return Err(corrupt(format!("cold archive does not hold manifest {old_manifest_key}")));
            }
            cold_manifest_step::ReplaceSummaryVerdict::DuplicateNew => {
                return Err(corrupt(format!(
                    "replacement cold manifest key {} collides with an existing entry",
                    replacement.manifest_key,
                )));
            }
            cold_manifest_step::ReplaceSummaryVerdict::Apply => {
                if let Some(slot) = replaced_idx.and_then(|idx| self.manifests.get_mut(idx)) {
                    *slot = replacement;
                }
            }
        }
        self.sort();
        Ok(())
    }

    /// The manifests whose erase settlement lags `last_erase`, the table's latest erase.
    pub fn unsettled_manifests(&self, last_erase: Version) -> Vec<&ColdManifestSummary> {
        self.manifests
            .iter()
            .filter(|summary| summary.needs_erasure_settlement(last_erase))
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
            varint::append(out, source.descriptor.len() as u64);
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

fn decode_entry_iids(rest: &mut &[u8]) -> Result<Option<IidPrefixRange>> {
    let tag = read_u8(rest)?;
    match cold_manifest_step::option_tag_kind(tag) {
        cold_manifest_step::OptionTagKind::None => Ok(None),
        cold_manifest_step::OptionTagKind::Some => {
            let first = read_fixed::<IID_PREFIX_BYTES>(rest)?;
            let last = read_fixed::<IID_PREFIX_BYTES>(rest)?;
            let range = IidPrefixRange::from_prefixes(first, last)
                .ok_or_else(|| corrupt("iid prefix range first exceeds last"))?;
            Ok(Some(range))
        }
        cold_manifest_step::OptionTagKind::Invalid => {
            Err(corrupt(format!("invalid iid range option tag {tag}")))
        }
    }
}

fn decode_entry_source(rest: &mut &[u8]) -> Result<Option<ColdSource>> {
    let tag = read_u8(rest)?;
    match cold_manifest_step::option_tag_kind(tag) {
        cold_manifest_step::OptionTagKind::None => Ok(None),
        cold_manifest_step::OptionTagKind::Some => {
            let source_catalog = rtdb_storage_encoding::coord::SpaceId(read_fixed(rest)?);
            let producer = rtdb_storage_encoding::coord::SpaceId(read_fixed(rest)?);
            let admitted = Version(read_u64(rest)?);
            let len = usize::try_from(varint::read(rest, corrupt)?).map_err(corrupt)?;
            let (body, tail) = rest.split_at_checked(len).ok_or_else(|| corrupt("truncated source"))?;
            *rest = tail;
            let sections_view = decode_sections_view(rest)?;
            Ok(Some(ColdSource { descriptor: body.to_vec(), source_catalog, producer, admitted, sections_view }))
        }
        cold_manifest_step::OptionTagKind::Invalid => Err(corrupt("invalid source tag")),
    }
}

fn decode_sections_view(rest: &mut &[u8]) -> Result<Option<ObjectKey>> {
    let tag = read_u8(rest)?;
    match cold_manifest_step::option_tag_kind(tag) {
        cold_manifest_step::OptionTagKind::None => Ok(None),
        cold_manifest_step::OptionTagKind::Some => {
            ObjectKey::new(read_str(rest)?).map(Some).map_err(|error| corrupt(format!("invalid sections view: {error}")))
        }
        cold_manifest_step::OptionTagKind::Invalid => {
            Err(corrupt(format!("invalid sections view option tag {tag}")))
        }
    }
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
    let compartment_unit = read_opt_bytes32(rest)?.map(KeyId);
    let erase_settled_through = Version(read_u64(rest)?);
    let iids = decode_entry_iids(rest)?;
    let source = decode_entry_source(rest)?;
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
        erase_settled_through,
        iids,
    })
}

fn write_str(out: &mut Vec<u8>, value: &str) {
    varint::append(out, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

fn read_str<'a>(rest: &mut &'a [u8]) -> Result<&'a str> {
    let len = varint::read(rest, corrupt)?;
    let len = usize::try_from(len).map_err(|_| corrupt("string length overflow"))?;
    if !cold_manifest_step::str_len_fits(len, rest.len()) {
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
    let tag = read_u8(rest)?;
    match cold_manifest_step::option_tag_kind(tag) {
        cold_manifest_step::OptionTagKind::None => Ok(None),
        cold_manifest_step::OptionTagKind::Some => read_u64(rest).map(Some),
        cold_manifest_step::OptionTagKind::Invalid => Err(corrupt(format!("invalid optional u64 tag {tag}"))),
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
    let tag = read_u8(rest)?;
    match cold_manifest_step::option_tag_kind(tag) {
        cold_manifest_step::OptionTagKind::None => Ok(None),
        cold_manifest_step::OptionTagKind::Some => read_fixed::<32>(rest).map(Some),
        cold_manifest_step::OptionTagKind::Invalid => Err(corrupt(format!("invalid optional 32-byte tag {tag}"))),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::{calendar::CivilDate, id::TableRef};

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
        compartment: Option<KeyId>,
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
    fn a_run_over_the_record_budget_leaves_it_for_the_next_run() {
        let small = entry(1, 10, true, None, 5);
        let needed = ColdManifest::new(vec![small.clone()]).unwrap().encode().unwrap().len() as u64;
        let mut budget = ByteBudget::new(needed - 1);
        assert!(!small.fits_offload(&mut budget).unwrap());
        assert_eq!(budget.left(), needed - 1);
        let mut budget = ByteBudget::new(needed);
        assert!(small.fits_offload(&mut budget).unwrap());
        assert_eq!(budget.left(), 0);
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
            descriptor: original.descriptor_body(), source_catalog: rtdb_storage_encoding::coord::SpaceId([1; 32]),
            producer: rtdb_storage_encoding::coord::SpaceId([1; 32]), admitted: Version(3), sections_view,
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
            descriptor: file.descriptor_body(), source_catalog: rtdb_storage_encoding::coord::SpaceId([1; 32]),
            producer: rtdb_storage_encoding::coord::SpaceId([2; 32]), admitted: Version(11),
            sections_view: Some(ObjectKey::new("~objects/view.arrow").unwrap()),
        });
        let manifest = ColdManifest::new(vec![run.clone()]).unwrap();
        assert_eq!(ColdManifest::decode(&manifest.encode().unwrap()).unwrap(), manifest);
        let mut budget = ByteBudget::new(manifest.encode().unwrap().len() as u64 - 1);
        assert!(!run.fits_offload(&mut budget).unwrap());
        run.data_key = run.meta_key.clone();
        assert!(ColdManifest::new(vec![run]).is_err());
    }

    #[test]
    fn cold_manifest_round_trips_parquet_and_arrow_and_refuses_corrupt_wire() {
        let tenant = KeyId::of(b"tenant-alpha");
        let e1 = entry(1, 10, true, Some(tenant), 5);
        let e2 = entry(2, 20, false, Some(tenant), 12);

        assert!(e1.is_parquet());
        assert!(!e1.is_arrow());
        assert!(e2.is_arrow());
        assert_eq!(e1.referenced_objects().unwrap(), vec![e1.data_key.clone(), e1.meta_key.clone()]);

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
        assert_eq!(summary.max_through, RunsThrough(Version(20)));
        assert!(summary.holds_none_below(Timestamp(1_000)), "the first run starts at the floor");
        assert!(!summary.holds_none_below(Timestamp(1_001)), "the later run starts above it, and the first does not");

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

        // A read past all cold runs prunes every manifest.
        let head = Timestamp(i64::from(offload_count) * 1_000);
        assert!(cold.manifests.iter().all(|summary| !summary.matches_time_range(head, head, None)));

        // Historical point query selects only the single overlapping manifest.
        let target = Timestamp(300 * 1_000 + 250);
        let selected: Vec<_> = cold.manifests.iter().filter(|summary| summary.matches_time_range(target, target, None)).collect();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].manifest_key.as_str(), "tables/1/cold/manifest-0001.rcm");
    }

    #[test]
    fn a_replaced_manifest_settles_its_own_summary_and_no_other() {
        let table = TableRef::new("public", "tenant_ledger");
        let tenant_a = KeyId::of(b"tenant-a");
        let tenant_b = KeyId::of(b"tenant-b");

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
