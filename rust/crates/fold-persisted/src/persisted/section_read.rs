//! Physical section reads, coverage and repair over the same files and rows as a persisted read set.

#[path = "index_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_w50_step;
pub mod derive;
mod paged;
use crate::section_status;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_step;

use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_unit_contract::error::Error as StorageError;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_index::{projection::VersionId, section::{EraseMask, IndexRead, ScanDirection, Section, SectionKey, Sign, SignedEntry, front::{RangeFront, Reading}}};
use rtdb_storage_encoding::index_key::{KeyRange, KeyRanges};
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::decoded_page::ResidentSection;
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;

use rtdb_catalog::{Admission, CatalogTrie, PublishedObject};
use crate::live::LiveSectionRead;
use rtdb_catalog::ForkCap;
use rtdb_format::event::StoredEvent;
use crate::erasure::{hidden, stored_event_slot, unit_mask_columns};
use crate::snapshot::Snapshot;
use futures::{StreamExt, TryStreamExt};
use tokio_util::sync::CancellationToken;

use rtdb_index::section::HeadSection;

/// The sections a read of one index at one cut reads, owned, with the erase mask over them: a statistics phase and a
/// scoring phase read the same ones.
#[derive(Clone, Debug)]
pub struct IndexSections {
    sections: Arc<[Section]>,
    mask: Arc<EraseMask>,
    cut: u64,
    _memory: Vec<Arc<Admission>>,
    /// The credit of each cached run these sections view, which outlives the run's eviction or purge.
    _resident: Vec<Arc<MemoryReservation>>,
}

impl IndexSections {
    /// The read of these sections at their cut.
    pub fn read(&self) -> IndexRead<'_> { IndexRead::new(&self.sections, self.cut, &self.mask) }

    pub fn cut(&self) -> u64 { self.cut }

    /// The first signed key in a range at this cut, including retracted keys needed for historical reads.
    pub(crate) fn first_signed(&self, range: &KeyRange) -> Option<&SignedEntry> {
        self.sections.iter().filter_map(|section| {
            section.in_range(range).iter().find(|entry| {
                section_step::signed_entry_visible_at_cut(entry.at, self.cut, self.mask.hides(&entry.version))
            })
        }).min_by(|left, right| left.key.cmp(&right.key))
    }

    /// These sections without the entries `keep` refuses: the authority filter of a read across owners, which keeps only
    /// the entries of the places the owner held at the cut (SHARD-v2, R30: filtered before any merge).
    pub fn retaining(&self, mut keep: impl FnMut(&SignedEntry) -> bool) -> Self {
        let sections: Vec<Section> = self.sections.iter().map(|section| section.retaining(&mut keep)).collect();
        // The kept entries are copies, so no cached run stays in use.
        Self { sections: sections.into(), mask: Arc::clone(&self.mask), cut: self.cut, _memory: self._memory.clone(), _resident: Vec::new() }
    }
}

impl rtdb_read::read::ReadSections for IndexSections {
    fn read(&self) -> IndexRead<'_> { IndexSections::read(self) }
}

/// The refusal of a section request for a projection its derivation does not maintain.
pub fn section_missing(table: &TableRef) -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::SECTION_MISSING, format!("A file of {table} visible at the cut has no index section"))
}

/// How an index's entries are derived from rows: what derives a file's section again where its stored one is missing
/// or damaged (round-27 E1 repair), and a staged generation's sections for the files written before it (E4 backfill).
/// The owner of the projections (the typed store) implements it, so this crate reads rows and never interprets them.
pub trait SectionDerivation: Send + Sync {
    /// The entries of `key` the events of one file (`file`, as every read takes them) wrote, given each of their rows'
    /// retained history (`histories`, newest first, the file's own events included): each event retracts what it ends of
    /// the versions before it and a put asserts its own, at the event's position and system time, exactly as the
    /// writer derived them at apply. A key that names no index of the table refuses `rtdb.index/section-missing`.
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section>;
}

/// The projections of a domain whose databases declare no index: it maintains no key.
pub struct NoIndexes;

impl SectionDerivation for NoIndexes {
    fn derive(&self, key: &SectionKey, _file: &[StoredEvent], _histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        Err(section_missing(&key.table))
    }
}

/// The files a section read of one key opens: every live file of the key's table, then every cold run of each archive
/// manifest that reaches the key's generation (the one enumeration, S1 in `spec/index.allium`). A hot file and a cold
/// run are both a [`CatalogTrie`] of their published descriptor, read through the successors the database follows under
/// their own cap, and [`file_section`] selects the sections of either.
pub struct SectionFiles<'a> {
    hot: Vec<&'a CatalogTrie>,
    cold: Vec<CatalogTrie>,
}

impl SectionFiles<'_> {
    pub fn iter(&self) -> impl Iterator<Item = &CatalogTrie> + '_ {
        self.hot.iter().map(|trie| &**trie).chain(self.cold.iter())
    }
}

/// The [`SectionFiles`] of `key` in `snapshot`, or `uncovered()` where a manifest of the table's cold archive reaches the
/// key's generation without recording its section: its runs carry none of the key's entries, and a read never omits their
/// rows (S4). Cold manifests are loaded through `storage` only for the runs the read opens.
pub async fn section_files<'a>(
    snapshot: &'a Snapshot, storage: &BufferPool, key: &SectionKey, memory: &Arc<MemoryBudget>, uncovered: impl FnOnce() -> Anomaly,
) -> Result<SectionFiles<'a>> {
    if section_step::cold_coverage_uncovered(cold_unsectioned(snapshot, key)) { return Err(uncovered()); }
    let cold = crate::persisted::cold_section_tries(snapshot, storage, memory, key).await?;
    Ok(SectionFiles { hot: snapshot.trie_entries(&key.table)?, cold })
}

/// Each live file of `key`'s table in `snapshot` that holds rows of the key's generation and carries no section of it.
pub fn unsectioned<'a>(snapshot: &'a Snapshot, key: &SectionKey) -> Vec<&'a CatalogTrie> {
    snapshot.trie_catalog().current_tries(&key.table).into_iter().filter(|trie| matches!(file_section(trie, key), FileSection::Missing)).collect()
}

/// What the signed sections of one owner say of one index at a cut: how many of the files and live segments the cut
/// reads that hold rows of the index's generation carry its section (`held`), and how many do not (`missing`). The
/// evidence is the sections alone: a row count, or an empty row result, says nothing of coverage. `owners` is one
/// for an owner's answer, so that an activation can tell no answer from a covered index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SectionCoverage {
    pub held: u64,
    pub missing: u64,
    pub owners: u32,
    /// A recorded failure of a missing section, a final one before one that can pass.
    pub stalled: Option<SectionBuildFailure>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SectionBuildFailure {
    pub trie: rtdb_format_keys::table_keys::TrieKey,
    pub code: Arc<str>,
    /// The row that no build takes. Without it the failure can pass, and the section waits.
    pub row: Option<Iid>,
}

impl SectionCoverage {
    /// Whether every owner answered and none misses a section: an answer of no owner covers nothing.
    pub fn complete(&self) -> bool { self.counts().complete() }

    pub fn counts(&self) -> rtdb_index::lifecycle::SectionCoverage {
        rtdb_index::lifecycle::SectionCoverage { held: self.held, missing: self.missing, owners: self.owners }
    }
}

/// What `snapshot`'s signed sections say of `key`'s index at log position `cut`: every live file of the table that holds
/// rows of the key's generation, and every live segment (unflushed rows included) from the key's generation on that
/// holds rows of the table and begins at or below `cut`, must carry its section. One owner's answer.
pub fn section_coverage(snapshot: &Snapshot, key: &SectionKey, cut: u64) -> SectionCoverage {
    let (mut held, mut missing) = (0u64, 0u64);
    let mut stalled = None;
    for trie in snapshot.trie_catalog().current_tries(&key.table) {
        match file_section(trie, key) {
            FileSection::Predates => {}
            FileSection::Advertised(_) => held += 1,
            FileSection::Missing => {
                missing += 1;
                update_stalled(&mut stalled, trie, key);
            }
        }
    }
    missing += cold_unsectioned(snapshot, key);
    held += cold_sectioned(snapshot, key);
    let (live_held, live_missing) = snapshot.live().section_coverage(key, cut);
    // A speculative overlay with rows of the generation that did not derive the projection owes the section too.
    let overlay = u64::from(!snapshot.covers_overlay_sections(key));
    SectionCoverage { held: held + live_held, missing: missing + live_missing + overlay, owners: 1, stalled }
}

fn update_stalled(stalled: &mut Option<SectionBuildFailure>, trie: &CatalogTrie, key: &SectionKey) {
    let Some(failure) = trie.index_sections().failure(key) else { return };
    let has_stalled = stalled.is_some();
    let stalled_has_row = stalled.as_ref().is_some_and(|held| held.row.is_some());
    if section_step::failure_replaces_stalled(has_stalled, stalled_has_row, failure.row.is_some()) {
        *stalled = Some(SectionBuildFailure { trie: trie.key.clone(), code: Arc::clone(&failure.code), row: failure.row });
    }
}

/// A catalog file's section status for one projection and generation.
pub enum FileSection<Runs> {
    Predates,
    /// The nonempty sequence of run references advertised for this exact key.
    Advertised(Runs),
    Missing,
}

/// Selects the advertised runs for `key` in the given catalog file.
pub fn file_section<'a>(
    trie: &'a CatalogTrie, key: &SectionKey,
) -> FileSection<impl Iterator<Item = &'a PublishedObject> + use<'a>> {
    let sections = trie.index_sections();
    let mut runs = sections.runs(key).peekable();
    // A compacted file can lack explicit row positions. Only a known earlier bound excludes its rows.
    match section_status::section_status(runs.peek().is_some(), sections.last_written, key.generation) {
        section_status::SectionStatus::Advertised => FileSection::Advertised(runs),
        section_status::SectionStatus::Predates => FileSection::Predates,
        section_status::SectionStatus::Missing => FileSection::Missing,
    }
}

/// How many of `key`'s table's offloaded cold runs may hold rows of the key's generation without carrying its section:
/// every run of each manifest that reaches the generation and does not record the key ([`rtdb_catalog::ColdManifestSummary::covers`]).
/// Every reader of the key counts them as missing coverage and refuses rather than omit their rows, until section
/// maintenance publishes the manifest's successor (`Publication.cold_successor`). A manifest whose newest run ends below
/// the generation holds no row of it.
pub fn cold_unsectioned(snapshot: &Snapshot, key: &SectionKey) -> u64 {
    cold_runs(snapshot, key, false)
}

/// How many of `key`'s table's offloaded cold runs reaching the key's generation carry its section, from the archive's
/// summaries alone: coverage never loads a manifest.
pub fn cold_sectioned(snapshot: &Snapshot, key: &SectionKey) -> u64 {
    cold_runs(snapshot, key, true)
}

fn cold_runs(snapshot: &Snapshot, key: &SectionKey, covered: bool) -> u64 {
    snapshot.cold_archive(&key.table).map_or(0, |archive| archive.manifests.iter()
        .filter(|summary| section_step::cold_manifest_counts(summary.reaches(key.generation), summary.covers(key), covered))
        .map(|summary| u64::from(summary.run_count))
        .fold(0, |acc, count| section_step::saturating_add_u64(acc, count)))
}

fn section_cache_fingerprint(
    key: &SectionKey,
    expected_sha256: &[u8; 32],
    cap: Option<ForkCap>,
) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    // Domain tag 0x03 distinguishes persisted index sections from data pages (0x01/0x02),
    // metadata (0x04), and IID membership blocks (0x05).
    hasher.update([0x03]);
    hasher.update(expected_sha256);
    hasher.update(key.identity);
    hasher.update(key.generation.to_le_bytes());
    hasher.update((key.table.schema.len() as u64).to_le_bytes());
    hasher.update(key.table.schema.as_bytes());
    hasher.update((key.table.table.len() as u64).to_le_bytes());
    hasher.update(key.table.table.as_bytes());
    match cap {
        Some(cap) => {
            hasher.update([1]);
            hasher.update(cap.at.to_le_bytes());
            hasher.update(cap.position.to_le_bytes());
            hasher.update(cap.system_time.0.to_le_bytes());
            match cap.valid_time {
                Some(ts) => {
                    hasher.update([1]);
                    hasher.update(ts.0.to_le_bytes());
                }
                None => hasher.update([0]),
            }
        }
        None => hasher.update([0]),
    }
    hasher.finalize().into()
}

/// One run as a read holds it: the entries of the read's ranges, and no others.
/// The caller charges the section's own bytes; `resident` is the credit of the cached run it views, where it views one.
struct OpenedRun {
    section: Section,
    resident: Option<Arc<MemoryReservation>>,
}

impl OpenedRun {
    /// One range is a view of the cached run. Several are a copy of what they select, which needs the run no longer.
    fn viewing(cached: &Section, ranges: Option<&KeyRanges>, resident: Arc<MemoryReservation>) -> Self {
        let Some(ranges) = ranges else { return Self { section: cached.clone(), resident: Some(resident) } };
        match ranges.only() {
            Some(range) => Self { section: cached.view(range), resident: Some(resident) },
            None => Self { section: cached.selecting(ranges), resident: None },
        }
    }

    /// A run the cache does not hold keeps only the selected entries.
    fn owning(section: Section, ranges: Option<&KeyRanges>) -> Self {
        Self { section: ranges.map_or_else(|| section.clone(), |ranges| section.selecting(ranges)), resident: None }
    }
}

/// The refusal of a read of `object`. Nothing decoded from a unit outlives its key.
fn failed_read(storage: &BufferPool, object: &PublishedObject, error: Anomaly) -> Anomaly {
    if error.has_detail(public::KEY_LOST) { storage.budget().invalidate_decoded_unit(&object.key); }
    error
}

/// Where the decoded cache holds a run.
fn cache_slot(identity: &[u8; 32]) -> u64 {
    let [a, b, c, d, e, f, g, h, ..] = *identity;
    u64::from_le_bytes([a, b, c, d, e, f, g, h])
}

/// The decoded run that the cache holds of `object`, with its credit.
fn cached_run(
    storage: &BufferPool, object: &PublishedObject, digest: [u8; 32], identity: [u8; 32],
) -> Option<(Arc<ResidentSection>, Arc<MemoryReservation>)> {
    let found = storage.get_decoded_held::<ResidentSection>(&object.key, 0, cache_slot(&identity), |cached| {
        cached.lease.admits(storage, &object.key) && cached.fingerprint == identity && cached.object_digest == digest
    })?;
    storage.record_decoded_hit();
    Some(found)
}

/// The front of each of `ranges` in one stored run, or `None` where the run is missing or damaged. A run that the cache holds is
/// walked there. A large one is read piece by piece, unless a fork clips the valid time in its keys.
#[expect(clippy::too_many_arguments, reason = "one run, what a fork leaves of it, and what the page asks")]
async fn run_fronts(
    storage: &BufferPool, object: &PublishedObject, key: &SectionKey, cap: Option<ForkCap>,
    memory: &Arc<MemoryBudget>, ranges: &[KeyRange], cut: u64, reading: Reading,
) -> Result<Option<Vec<RangeFront<Section>>>> {
    let Some(expected) = object.expected.as_ref() else { return Ok(None); };
    let fronts = |section: &Section| ranges.iter().map(|range| section.front(range, cut, reading)).collect();
    let identity = section_cache_fingerprint(key, &expected.sha256, cap);
    if let Some((cached, _credit)) = cached_run(storage, object, expected.sha256, identity) { return Ok(Some(fronts(&cached.section))); }
    if section_step::paged_fronts_allowed(expected.length.is_some(), cap.is_some_and(|cap| cap.valid_time.is_some())) {
        if let Some(length) = expected.length {
            if let Some(found) = try_paged_run_fronts(storage, object, expected.sha256, length, cap, memory, ranges, cut, reading).await? {
                return Ok(found);
            }
        }
    }
    let selected = KeyRanges::of(ranges);
    let run = read_section_cached(storage, object, key, cap, memory, Some(&selected)).await?;
    Ok(run.map(|run| fronts(&run.section)))
}

#[expect(clippy::too_many_arguments, reason = "paged run fronts require storage, object, cap, budget, ranges, and reading")]
async fn try_paged_run_fronts(
    storage: &BufferPool, object: &PublishedObject, digest: [u8; 32], length: u64, cap: Option<ForkCap>,
    memory: &Arc<MemoryBudget>, ranges: &[KeyRange], cut: u64, reading: Reading,
) -> Result<Option<Option<Vec<RangeFront<Section>>>>> {
    let run = paged::StoredRun { storage, key: &object.key, digest, length, memory };
    let shows = |entry: &SignedEntry| cap.is_none_or(|cap| cap.includes(Timestamp(entry.time), Some(entry.at)));
    match run.fronts(ranges, cut, reading, shows).await {
        Ok(Some(fronts)) => Ok(Some(Some(fronts))),
        Ok(None) => Ok(None),
        Err(paged::Stop::Repair) => Ok(Some(None)),
        Err(paged::Stop::Failed(error)) => Err(failed_read(storage, object, error)),
    }
}

/// Opens a run's entries in `ranges` through `storage`'s `DecodedBatchCache`. A large run is read by the pages that hold them
/// ([`paged`]). A run that is read whole has its sealed digest checked on a cold miss, and its cached [`Section`] is bound to the
/// unit's keyring ([`rtdb_unit_store::cache::DecodedLease`]). Where it exceeds the cache or the caller's budget, only its ranges are decoded.
async fn read_section_cached(
    storage: &BufferPool,
    object: &PublishedObject,
    key: &SectionKey,
    cap: Option<ForkCap>,
    memory: &Arc<MemoryBudget>,
    ranges: Option<&KeyRanges>,
) -> Result<Option<OpenedRun>> {
    let Some(expected) = object.expected.as_ref() else { return Ok(None); };
    let identity = section_cache_fingerprint(key, &expected.sha256, cap);
    if let Some((cached, resident)) = cached_run(storage, object, expected.sha256, identity) {
        return Ok(Some(OpenedRun::viewing(&cached.section, ranges, resident)));
    }
    let Some(size) = resolve_cached_object_size(storage, object, expected.length).await? else { return Ok(None); };
    if let Some(outcome) = try_paged_section_read(storage, object, expected.sha256, size, cap, memory, ranges).await? {
        return Ok(outcome);
    }
    read_and_decode_cached_section(storage, object, expected, identity, key, cap, size, memory, ranges).await
}

#[expect(clippy::too_many_arguments, reason = "sealed read and decode requires storage, object, digest, identity, key, cap, size, budget, and ranges")]
async fn read_and_decode_cached_section(
    storage: &BufferPool,
    object: &PublishedObject,
    expected: &rtdb_blob::object::ExpectedObject,
    identity: [u8; 32],
    key: &SectionKey,
    cap: Option<ForkCap>,
    size: u64,
    memory: &Arc<MemoryBudget>,
    ranges: Option<&KeyRanges>,
) -> Result<Option<OpenedRun>> {
    let mut admission = Admission::read(memory)?;
    admission.charge(size)?;
    let bytes = match storage.object_store().read_object(&object.key, ObjectRead::Sealed(expected)).await {
        Ok(bytes) => bytes,
        Err(error) if repairable(&error) => return Ok(None),
        Err(error) => return Err(failed_read(storage, object, error.into())),
    };
    if let Some(outcome) = try_cache_full_section(storage, object, expected.sha256, identity, key, cap, size, &bytes, memory, ranges).await? {
        return Ok(outcome);
    }
    decode_uncached_section(storage, key, cap, &bytes, ranges, &mut admission)
}

async fn resolve_cached_object_size(
    storage: &BufferPool,
    object: &PublishedObject,
    expected_len: Option<u64>,
) -> Result<Option<u64>> {
    match expected_len {
        Some(size) => Ok(Some(size)),
        None => match storage.object_store().head(&object.key).await {
            Ok(head) => Ok(Some(head.size)),
            Err(error) if repairable(&error) => Ok(None),
            Err(error) => Err(failed_read(storage, object, error.into())),
        },
    }
}

async fn try_paged_section_read(
    storage: &BufferPool,
    object: &PublishedObject,
    digest: [u8; 32],
    size: u64,
    cap: Option<ForkCap>,
    memory: &Arc<MemoryBudget>,
    ranges: Option<&KeyRanges>,
) -> Result<Option<Option<OpenedRun>>> {
    let Some(ranges) = ranges.filter(|_| cap.is_none()) else { return Ok(None); };
    let run = paged::StoredRun { storage, key: &object.key, digest, length: size, memory };
    match run.read(ranges).await {
        Ok(Some(section)) => Ok(Some(Some(OpenedRun { section, resident: None }))),
        Ok(None) => Ok(None),
        Err(paged::Stop::Repair) => Ok(Some(None)),
        Err(paged::Stop::Failed(error)) => Err(failed_read(storage, object, error)),
    }
}

#[expect(clippy::too_many_arguments, reason = "full-section cache admission needs object digest, identity, key, cap, and bytes")]
async fn try_cache_full_section(
    storage: &BufferPool,
    object: &PublishedObject,
    digest: [u8; 32],
    identity: [u8; 32],
    key: &SectionKey,
    cap: Option<ForkCap>,
    size: u64,
    bytes: &bytes::Bytes,
    memory: &Arc<MemoryBudget>,
    ranges: Option<&KeyRanges>,
) -> Result<Option<Option<OpenedRun>>> {
    let cache_limit = storage.budget().decoded_cache().max_bytes();
    if !section_step::try_full_cache_allowed(cache_limit, bytes.len()) {
        return Ok(None);
    }
    let mut full_admission = Admission::read(memory)?;
    let full_decoded = match full_admission.charge(size) {
        Ok(()) => Section::decode_charging(&bytes, |extra| full_admission.charge(extra)),
        Err(err) => Err(err),
    };
    let Some(raw_section) = classify_full_decode_result(full_decoded)? else {
        return Ok(None);
    };
    let Some(raw_section) = raw_section else {
        return Ok(Some(None));
    };
    let section = cap_run(raw_section, key, cap)?;
    storage.budget().record_section_decode();
    let resident = publish_cached_section(storage, object, digest, identity, &section, bytes.len(), cache_limit, memory).await;
    Ok(Some(Some(match resident {
        Some(resident) => OpenedRun::viewing(&section, ranges, resident),
        None => OpenedRun::owning(section, ranges),
    })))
}

fn classify_full_decode_result(decoded: Result<Section>) -> Result<Option<Option<Section>>> {
    match decoded {
        Ok(section) => Ok(Some(Some(section))),
        Err(error) if error.code.name == rtdb_index::errors::CORRUPT_SECTION.name => Ok(Some(None)),
        Err(error) if error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)) => Ok(None),
        Err(error) => Err(error),
    }
}

#[expect(clippy::too_many_arguments, reason = "publishing into decoded cache requires lease probe, digest, identity, and limit")]
async fn publish_cached_section(
    storage: &BufferPool,
    object: &PublishedObject,
    digest: [u8; 32],
    identity: [u8; 32],
    section: &Section,
    bytes_len: usize,
    cache_limit: usize,
    memory: &Arc<MemoryBudget>,
) -> Option<Arc<MemoryReservation>> {
    let base_bytes = usize::try_from(section.read_bytes()).unwrap_or(usize::MAX);
    let size_bytes = section_step::resident_section_bytes(base_bytes, std::mem::size_of::<ResidentSection>());
    if !section_step::cache_insert_eligible(size_bytes, cache_limit, bytes_len != 0) {
        return None;
    }
    let probe = storage.scan_known_range(&object.key, bytes_len as u64, 0..1, memory).await.ok()?;
    let lease = probe.decoded_lease().cloned()?;
    drop(probe);
    let mut resident = None;
    lease.publish(storage, &object.key, || {
        let cached = Arc::new(ResidentSection {
            section: section.clone(),
            lease: lease.clone(),
            fingerprint: identity,
            object_digest: digest,
        });
        resident = storage.insert_decoded_held(object.key.clone(), 0, cache_slot(&identity), cached, size_bytes);
    });
    resident
}

fn decode_uncached_section(
    storage: &BufferPool,
    key: &SectionKey,
    cap: Option<ForkCap>,
    bytes: &[u8],
    ranges: Option<&KeyRanges>,
    admission: &mut Admission,
) -> Result<Option<OpenedRun>> {
    let decoded = if section_step::use_ranged_decode(ranges.is_some(), cap.is_some()) {
        match ranges {
            Some(ranges) => Section::decode_ranges(bytes, ranges, |extra| admission.charge(extra)),
            None => Section::decode_charging(bytes, |extra| admission.charge(extra)),
        }
    } else {
        Section::decode_charging(bytes, |extra| admission.charge(extra))
    };
    match decoded {
        Ok(section) => {
            storage.budget().record_section_decode();
            let section = cap_run(section, key, cap)?;
            Ok(Some(OpenedRun::owning(section, ranges)))
        }
        Err(error) if error.code.name == rtdb_index::errors::CORRUPT_SECTION.name => Ok(None),
        Err(error) => Err(error),
    }
}

async fn read_section_size(
    store: &UnitStore,
    object: &PublishedObject,
    expected_len: Option<u64>,
) -> Result<Option<u64>> {
    let size = match expected_len {
        Some(size) => size,
        None => match store.head(&object.key).await {
            Ok(head) => head.size,
            Err(error) if repairable(&error) => return Ok(None),
            Err(error) => return Err(error.into()),
        },
    };
    Ok(Some(size))
}

/// Opens a run after the unit store verifies its catalog digest over the sealed object.
pub async fn read_section(
    store: &UnitStore, object: &PublishedObject, key: &SectionKey, cap: Option<ForkCap>, memory: &Arc<MemoryBudget>,
) -> Result<Option<Section>> {
    let Some(expected) = object.expected.as_ref() else { return Ok(None); };
    let Some(size) = read_section_size(store, object, expected.length).await? else { return Ok(None); };
    let mut admission = Admission::read(memory)?;
    admission.charge(size)?;
    read_section_sealed(store, object, expected, key, cap, &mut admission).await
}

async fn read_section_sealed(
    store: &UnitStore,
    object: &PublishedObject,
    expected: &rtdb_blob::object::ExpectedObject,
    key: &SectionKey,
    cap: Option<ForkCap>,
    admission: &mut Admission,
) -> Result<Option<Section>> {
    match store.read_object(&object.key, ObjectRead::Sealed(expected)).await {
        Ok(bytes) => match Section::decode_charging(&bytes, |extra| admission.charge(extra)) {
            Ok(section) => cap_run(section, key, cap).map(Some),
            Err(error) if error.code.name == rtdb_index::errors::CORRUPT_SECTION.name => Ok(None),
            Err(error) => Err(error),
        },
        Err(error) if repairable(&error) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn cap_run(section: Section, key: &SectionKey, cap: Option<ForkCap>) -> Result<Section> {
    use rtdb_index::occupancy;

    let Some(cut) = cap.filter(|_| occupancy::is_occupancy(key)) else {
        return Ok(capped(section, cap));
    };
    let mut kept = Vec::new();
    for entry in section.into_entries() {
        if !cut.includes(Timestamp(entry.time), Some(entry.at)) { continue; }
        if section_step::occupancy_entry_exceeds_valid_limit(
            occupancy::valid_from(&entry)?,
            cut.valid_time.map(|limit| limit.0),
        ) {
            continue;
        }
        kept.push(entry);
    }
    Ok(Section::new(kept))
}

#[allow(clippy::expect_used, reason = "`temporal_bounds` reads the same slice from the key. An entry left unclipped would show a slice past the cap.")]
fn capped(section: Section, cap: Option<ForkCap>) -> Section {
    use rtdb_index::section::ValidSlice;

    let Some(cap) = cap else { return section; };
    let window = cap.valid_cap_interval();
    let mut entries = section.into_entries();
    entries.retain_mut(|entry| {
        if !cap.includes(Timestamp(entry.time), Some(entry.at)) {
            return false;
        }
        let Some(window) = window else { return true; };
        let Some((mut slice, _)) = entry.temporal_bounds() else { return true; };
        if slice.from >= window.upper().0 {
            return false;
        }
        if slice.to > window.upper().0 {
            let (prefix, _) = ValidSlice::split(&entry.key).expect("temporal bounds include a valid slice");
            entry.key.truncate(prefix.len());
            slice.to = window.upper().0;
            slice.append(&mut entry.key);
        }
        true
    });
    // Clipped slices may now share a key. Restore version and sign order before merging them.
    Section::new(entries)
}

/// What derives a file's section again where its stored one is missing or damaged: the projections' owner and the memory
/// the rows it reads are charged to.
#[derive(Clone, Copy)]
pub struct Repair<'a> {
    pub memory: &'a Arc<MemoryBudget>,
    pub derivation: &'a dyn SectionDerivation,
}

/// A retained occupancy read opens only signed sections and applies the captured lineage mask.
/// Old files receive coverage through maintenance; a missing run refuses the whole answer.
pub async fn occupancy_sections_at(
    snapshot: &Snapshot, storage: &BufferPool, table: &TableRef, range: &KeyRange, cut: u64, budget: &Arc<MemoryBudget>,
) -> Result<IndexSections> {
    let mut admission = Admission::read(budget)?;
    let mut sections = Vec::new();
    visit_occupancy_runs(snapshot, storage, table, range, cut, budget, |entries| {
        let kept = entries.map(|entry| entry.map(SignedEntry::clone)).collect::<Result<Vec<_>>>()?;
        let section = Section::new(kept);
        admission.charge(section.read_bytes())?;
        sections.push(section);
        Ok(())
    }).await?;
    Ok(IndexSections {
        sections: sections.into(), mask: Arc::new(EraseMask::default()), cut, _memory: vec![Arc::new(admission)], _resident: Vec::new(),
    })
}

fn occupancy_entry_admitted(
    snapshot: &Snapshot,
    erased: &LineageErasures,
    table: &TableRef,
    cut: u64,
    entry: &SignedEntry,
) -> Result<bool> {
    use rtdb_index::occupancy;
    Ok(entry.at <= cut && snapshot.admits_index_version(entry.at, Timestamp(entry.time))
                && !hidden(erased, table, &entry.version) && !occupancy::closed(entry, |unit| erased.closes_in_memory(unit))?)
}

fn visit_occupancy_entries<'a>(
    entries: impl Iterator<Item = &'a SignedEntry>,
    admitted: impl Fn(&SignedEntry) -> Result<bool>,
    visit: &mut impl FnMut(&mut dyn Iterator<Item = Result<&'a SignedEntry>>) -> Result<()>,
) -> Result<()> {
    visit(&mut entries.filter_map(|entry| admitted(entry).map(|keep| keep.then_some(entry)).transpose()))
}

fn visit_live_and_overlay_occupancy(
    snapshot: &Snapshot,
    key: &SectionKey,
    range: &KeyRange,
    cut: u64,
    uncovered: &impl Fn() -> Anomaly,
    admitted: &impl Fn(&SignedEntry) -> Result<bool>,
    visit: &mut impl for<'a> FnMut(&mut dyn Iterator<Item = Result<&'a SignedEntry>>) -> Result<()>,
) -> Result<()> {
    for source in snapshot.live().sections_at(key, cut) {
        match source {
            LiveSectionRead::Held(head) => visit_occupancy_entries(head.entries_in(range), admitted, visit)?,
            LiveSectionRead::Missing(_) => return Err(uncovered()),
        }
    }
    for overlay in snapshot.index_overlays(key) {
        let section = Section::new(overlay.ok_or_else(uncovered)?.to_vec());
        visit_occupancy_entries(section.in_range(range).iter(), admitted, visit)?;
    }
    Ok(())
}

/// Visits admitted postings in sorted runs, opening at most one persisted run at a time.
/// A visitor can stop consuming a run at its frontier. The next run still has to answer coverage.
pub async fn visit_occupancy_runs(
    snapshot: &Snapshot, storage: &BufferPool, table: &TableRef, range: &KeyRange, cut: u64, budget: &Arc<MemoryBudget>,
    mut visit: impl for<'a> FnMut(&mut dyn Iterator<Item = Result<&'a SignedEntry>>) -> Result<()>,
) -> Result<()> {
    use rtdb_index::occupancy;

    let key = occupancy::key(table.clone());
    let erased = snapshot.lineage_erasures();
    let uncovered = || Anomaly::from_code(rtdb_domain::errors::STAGED_INDEX_UNCOVERED,
        format!("Retained occupancy of {table} is awaiting complete index coverage"));
    let files = section_files(snapshot, storage, &key, budget, &uncovered).await?;
    let admitted = |entry: &SignedEntry| occupancy_entry_admitted(snapshot, erased, table, cut, entry);
    visit_live_and_overlay_occupancy(snapshot, &key, range, cut, &uncovered, &admitted, &mut visit)?;
    for trie in files.iter() {
        match file_section(trie, &key) {
            FileSection::Predates => {}
            FileSection::Missing => return Err(uncovered()),
            FileSection::Advertised(runs) => for object in runs {
                let section = read_section(storage.object_store(), object, &key, trie.fork_cap, budget).await?
                    .ok_or_else(uncovered)?;
                let mut memory = Admission::read(budget)?;
                memory.charge(section.read_bytes())?;
                visit_occupancy_entries(section.in_range(range).iter(), admitted, &mut visit)?;
            },
        }
    }
    Ok(())
}

/// The sections of `key` a read at log position `cut` reads within `ranges`, holding no entry between two of them: each live
/// segment's head section of `snapshot`, and the section of each live file of the table `snapshot` holds resident ([`file_sections`]).
/// An overlay, a missing or incomplete live section, or a missing or damaged file section is derived through `repair`.
/// A file whose rows all predate the index's generation holds none of its
/// entries and is passed over. Every entry the lineage's erase ledgers hide is masked.
pub async fn repaired_sections_at(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, key: &SectionKey, ranges: impl Into<KeyRanges>, cut: u64, repair: Repair<'_>,
) -> Result<IndexSections> {
    let ranges: &KeyRanges = &ranges.into();
    let erased = snapshot.lineage_erasures();
    if crate::erasure::masked_router_sections(erased).contains(&key.identity) {
        return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS, "The requested vector router has an erased model"));
    }
    let files = section_files(snapshot, storage, key, repair.memory, || section_missing(&key.table)).await?;
    let mut memory = Admission::read(repair.memory)?;
    let mut sections = Vec::new();
    let mut resident = Vec::new();
    let overlays = snapshot.overlay_segments(&key.table).map(LiveSectionRead::Missing);
    for source in snapshot.live().sections_at(key, cut).chain(overlays) {
        let section = live_section(snapshot, storage, key, ranges, repair, source).await?;
        memory.charge(section.read_bytes())?;
        sections.push(section);
    }
    for trie in files.iter() {
        for run in file_sections(snapshot, storage, trie, key, repair, ranges, &mut memory).await? {
            sections.push(run.section);
            resident.extend(run.resident);
        }
    }
    let mask = section_mask(snapshot, storage, &key.table, &files, &sections, cut, repair.memory, &mut memory).await?;
    Ok(IndexSections { sections: sections.into(), mask: Arc::new(mask), cut, _memory: vec![Arc::new(memory)], _resident: resident })
}

/// The fronts of `ranges` that a page in key order reads at log position `cut`, one for each range, from the sources of
/// [`repaired_sections_at`]. A front holds what every source gives up to the nearest place where one of them stopped. So a page
/// over a large index, or over rows that were written again and again, holds a few keys of it.
pub async fn ordered_fronts_at(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, key: &SectionKey, ranges: &[KeyRange], cut: u64, reading: Reading, repair: Repair<'_>,
) -> Result<Vec<RangeFront<IndexSections>>> {
    let files = section_files(snapshot, storage, key, repair.memory, || section_missing(&key.table)).await?;
    let mut held = HeldFronts { memory: Admission::read(repair.memory)?, ranges: ranges.iter().map(|_| (Vec::new(), None)).collect(), reading };
    let overlays = snapshot.overlay_segments(&key.table).map(LiveSectionRead::Missing);
    for source in snapshot.live().sections_at(key, cut).chain(overlays) {
        match source {
            LiveSectionRead::Held(head) => held.add(ranges.iter().map(|range| head.front(range, cut, reading)))?,
            missing => {
                let section = live_section(snapshot, storage, key, &KeyRanges::of(ranges), repair, missing).await?;
                held.add(ranges.iter().map(|range| section.front(range, cut, reading)))?;
            }
        }
    }
    for trie in files.iter() { file_fronts(snapshot, storage, trie, key, repair, (ranges, cut), &mut held).await?; }

    let HeldFronts { mut memory, ranges: fronts, .. } = held;
    let every: Vec<Section> = fronts.iter().flat_map(|(sections, _)| sections).cloned().collect();
    let mask = Arc::new(section_mask(snapshot, storage, &key.table, &files, &every, cut, repair.memory, &mut memory).await?);
    let memory = Arc::new(memory);
    Ok(fronts.into_iter().map(|(sections, stop)| {
        let held = IndexSections {
            sections: sections.into(), mask: Arc::clone(&mask), cut, _memory: vec![Arc::clone(&memory)], _resident: Vec::new(),
        };
        RangeFront { held, stop }
    }).collect())
}

/// What a page holds so far of each of its ranges: the sections, and the nearest place where one of them stopped.
struct HeldFronts {
    memory: Admission,
    ranges: Vec<(Vec<Section>, Option<Vec<u8>>)>,
    reading: Reading,
}

impl HeldFronts {
    /// Adds what one source holds of each range.
    fn add(&mut self, fronts: impl IntoIterator<Item = RangeFront<Section>>) -> Result<()> {
        for ((sections, nearest), front) in self.ranges.iter_mut().zip(fronts) {
            self.memory.charge(front.held.read_bytes())?;
            sections.push(front.held);
            let Some(stop) = front.stop else { continue };
            let nearer = section_step::stop_is_nearer(
                nearest.is_some(),
                matches!(self.reading.direction, ScanDirection::Forward),
                nearest.as_ref().is_some_and(|held| stop < *held),
                nearest.as_ref().is_some_and(|held| stop > *held),
            );
            if nearer { *nearest = Some(stop); }
        }
        Ok(())
    }
}

/// Adds the fronts of a complete set of runs, or of all of them derived again if one is missing or damaged.
async fn file_fronts(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, trie: &CatalogTrie, key: &SectionKey, repair: Repair<'_>,
    (ranges, cut): (&[KeyRange], u64), held: &mut HeldFronts,
) -> Result<()> {
    let reading = held.reading;
    match file_section(trie, key) {
        FileSection::Predates => return Ok(()),
        FileSection::Advertised(objects) => {
            if try_advertised_file_fronts(storage, trie, key, repair, objects, (ranges, cut), held).await? {
                return Ok(());
            }
        }
        FileSection::Missing => {}
    }
    let cancellation = CancellationToken::new();
    let derived = derive_section_runs(snapshot, storage, repair, trie, key, &cancellation);
    futures::pin_mut!(derived);
    while let Some(section) = derived.try_next().await? {
        held.add(ranges.iter().map(|range| section.front(range, cut, reading)))?;
    }
    Ok(())
}

#[expect(clippy::too_many_arguments, reason = "advertised file front scan needs objects, key, cap, ranges, cut, and held fronts")]
async fn try_advertised_file_fronts<'a>(
    storage: &Arc<BufferPool>,
    trie: &CatalogTrie,
    key: &SectionKey,
    repair: Repair<'_>,
    objects: impl Iterator<Item = &'a PublishedObject>,
    (ranges, cut): (&[KeyRange], u64),
    held: &mut HeldFronts,
) -> Result<bool> {
    let reading = held.reading;
    let mut stored = Admission::read(repair.memory)?;
    let mut runs = Vec::new();
    for object in objects {
        let Some(fronts) = run_fronts(storage, object, key, trie.fork_cap, repair.memory, ranges, cut, reading).await? else {
            return Ok(false);
        };
        for front in &fronts { stored.charge(front.held.read_bytes())?; }
        runs.push(fronts);
    }
    drop(stored);
    for fronts in runs { held.add(fronts)?; }
    Ok(true)
}

/// Shows `visit` each section that [`repaired_sections_at`] reads for the whole of `key`, one live segment or file at a time.
/// So a survey of a large table holds no more than one of them. No erase mask is applied: an erased version still counts.
pub async fn visit_sections(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, key: &SectionKey, cut: u64, repair: Repair<'_>,
    mut visit: impl FnMut(&Section) -> Result<()> + Send,
) -> Result<()> {
    let whole = &KeyRanges::from(&(Vec::new(), Vec::new()));
    let files = section_files(snapshot, storage, key, repair.memory, || section_missing(&key.table)).await?;
    let overlays = snapshot.overlay_segments(&key.table).map(LiveSectionRead::Missing);
    for source in snapshot.live().sections_at(key, cut).chain(overlays) {
        let mut memory = Admission::read(repair.memory)?;
        let section = live_section(snapshot, storage, key, whole, repair, source).await?;
        memory.charge(section.read_bytes())?;
        visit(&section)?;
    }
    for trie in files.iter() {
        let mut memory = Admission::read(repair.memory)?;
        for run in file_sections(snapshot, storage, trie, key, repair, whole, &mut memory).await? { visit(&run.section)?; }
    }
    Ok(())
}

/// `head` with a complete section of `key` in every live segment that a read at `cut` asks and that lacks one. Each is derived
/// from the rows of its segment, as a read's repair derives it.
pub async fn build_live_sections(
    head: &crate::HeadState, storage: &Arc<BufferPool>, key: &SectionKey, cut: u64, repair: Repair<'_>,
) -> Result<crate::HeadState> {
    let snapshot = head.snapshot();
    let mut built = Vec::new();
    for source in snapshot.live().sections_at(key, cut) {
        built.push(match source {
            LiveSectionRead::Held(_) => None,
            missing => {
                let whole = KeyRanges::from(&(Vec::new(), Vec::new()));
                let section = live_section(snapshot, storage, key, &whole, repair, missing).await?;
                Some(HeadSection::default().applied(section.entries()))
            }
        });
    }
    Ok(head.clone().with_snapshot(snapshot.with_live_sections(key, cut, built)?))
}

async fn live_section(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, key: &SectionKey, ranges: &KeyRanges, repair: Repair<'_>, source: LiveSectionRead<'_>,
) -> Result<Section> {
    match source {
        LiveSectionRead::Held(head) => Ok(head.selecting(ranges)),
        LiveSectionRead::Missing(table) => {
            let rows = crate::persisted::live_section_rows(snapshot, storage, repair.memory, table).await?;
            Ok(repair.derivation.derive(key, &rows.events, &rows.histories)?.selecting(ranges))
        }
    }
}

/// A retraction can name a put from a different segment. Check the original version's
/// attachments within the same snapshot before either sign contributes to an answer.
#[expect(clippy::too_many_arguments, reason = "the read's snapshot, storage and files, and the sections it masks within its budgets")]
async fn section_mask(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, table: &TableRef, files: &SectionFiles<'_>, sections: &[Section], cut: u64,
    budget: &Arc<MemoryBudget>, memory: &mut Admission,
) -> Result<EraseMask> {
    let erased = snapshot.lineage_erasures();
    let mut mask = initial_table_erase_mask(erased, table, sections);
    let columns = unit_mask_columns(erased, table);
    if columns.is_empty() { return Ok(mask); }
    let mut scratch = Admission::read(budget)?;
    let versions = collect_unit_mask_versions(sections, cut, &mask, &mut scratch)?;
    if versions.is_empty() { return Ok(mask); }
    let iids = collect_unit_mask_iids(&versions, &mut scratch)?;
    let selected = crate::persisted::EventSelection::Selected(&iids);
    let columns: Vec<_> = columns.iter().map(|column| (*column).to_owned()).collect();
    let mut observe = |event: StoredEvent| observe_unit_mask_event(erased, table, &versions, memory, &mut mask, event);
    scan_live_unit_mask(snapshot, table, selected, &columns, &mut observe)?;
    scan_file_unit_mask(snapshot, storage, table, files, erased, budget, selected, &columns, &mut observe).await?;
    Ok(mask)
}

fn initial_table_erase_mask(erased: &LineageErasures, table: &TableRef, sections: &[Section]) -> EraseMask {
    let Some(table_erased) = erased.table(table).filter(|entries| !entries.is_empty()) else {
        return EraseMask::default();
    };
    EraseMask::new(
        sections.iter().flat_map(Section::entries).map(|entry| entry.version).filter(|version| {
            table_erased.slot(Iid(version.iid), Timestamp(version.system_from), version.version, version.ordinal).is_some()
        }),
    )
}

fn collect_unit_mask_versions(
    sections: &[Section],
    cut: u64,
    mask: &EraseMask,
    scratch: &mut Admission,
) -> Result<BTreeSet<VersionId>> {
    let mut versions = BTreeSet::new();
    for entry in sections.iter().flat_map(Section::entries) {
        if entry.at <= cut && !mask.hides(&entry.version) && versions.insert(entry.version) {
            scratch.charge(96)?;
        }
    }
    Ok(versions)
}

fn collect_unit_mask_iids(versions: &BTreeSet<VersionId>, scratch: &mut Admission) -> Result<Vec<Iid>> {
    let mut iids = Vec::new();
    for version in versions {
        let iid = Iid(version.iid);
        if iids.last() != Some(&iid) {
            scratch.charge(2 * std::mem::size_of::<Iid>() as u64)?;
            iids.push(iid);
        }
    }
    Ok(iids)
}

fn observe_unit_mask_event(
    erased: &LineageErasures,
    table: &TableRef,
    versions: &BTreeSet<VersionId>,
    memory: &mut Admission,
    mask: &mut EraseMask,
    event: StoredEvent,
) -> Result<()> {
    let version = derive::version_of(&event);
    if versions.contains(&version) && !mask.hides(&version) && stored_event_slot(erased, table, &event).is_some() {
        memory.charge(2 * std::mem::size_of::<VersionId>() as u64)?;
        mask.extend([version]);
    }
    Ok(())
}

fn scan_live_unit_mask(
    snapshot: &Snapshot,
    table: &TableRef,
    selected: crate::persisted::EventSelection<'_>,
    columns: &[String],
    observe: &mut (impl FnMut(StoredEvent) -> Result<()> + Send),
) -> Result<()> {
    for segment in snapshot.iter_segments(table) {
        for row in segment.ordered_events()? {
            if selected.meets(row.header.iid, row.header.iid) {
                let source = row.source;
                observe(source.batch.view().read_event_with_put_columns(source.row, Some(columns))?)?;
            }
        }
    }
    Ok(())
}

#[expect(clippy::too_many_arguments, reason = "file unit-mask scan requires snapshot, storage, table, files, erasures, budget, selection, and columns")]
async fn scan_file_unit_mask(
    snapshot: &Snapshot,
    storage: &Arc<BufferPool>,
    table: &TableRef,
    files: &SectionFiles<'_>,
    erased: &LineageErasures,
    budget: &Arc<MemoryBudget>,
    selected: crate::persisted::EventSelection<'_>,
    columns: &[String],
    observe: &mut (impl FnMut(StoredEvent) -> Result<()> + Send),
) -> Result<()> {
    let Some(entry) = snapshot.table_entry(table) else { return Ok(()); };
    let cancellation = CancellationToken::new();
    for trie in files.iter() {
        if !trie.may_contain_units(table, erased.closed_units().map(rtdb_storage_encoding::key_id::KeyId))? { continue; }
        crate::persisted::trie_events_in(storage, budget, &cancellation, &entry.slug, trie, selected, Some(columns), |event| {
            if trie.hides(&event.header()) { Ok(()) } else { observe(event) }
        }).await?;
    }
    Ok(())
}

/// Reads a complete set of runs, or derives all of them again if one is missing or damaged.
async fn file_sections(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, trie: &CatalogTrie, key: &SectionKey, repair: Repair<'_>,
    ranges: &KeyRanges, memory: &mut Admission,
) -> Result<Vec<OpenedRun>> {
    let mut runs = Vec::new();
    match file_section(trie, key) {
        FileSection::Predates => return Ok(runs),
        FileSection::Advertised(objects) => {
            let mut stored = Admission::read(repair.memory)?;
            if open_advertised(storage, objects, trie, key, repair, ranges, (&mut runs, &mut stored)).await? {
                drop(stored);
                for run in &runs { memory.charge(run.section.read_bytes())?; }
                return Ok(runs);
            }
            runs.clear();
        }
        FileSection::Missing => {}
    }
    let cancellation = CancellationToken::new();
    let derived = derive_section_runs(snapshot, storage, repair, trie, key, &cancellation);
    futures::pin_mut!(derived);
    while let Some(section) = derived.try_next().await? {
        let selected = section.selecting(ranges);
        memory.charge(selected.read_bytes())?;
        runs.push(OpenedRun { section: selected, resident: None });
    }
    Ok(runs)
}

/// Keep the tentative charge separate until the entire advertised sequence has opened.
async fn open_advertised<'a>(
    storage: &BufferPool, objects: impl Iterator<Item = &'a PublishedObject>, trie: &CatalogTrie,
    key: &SectionKey, repair: Repair<'_>, ranges: &KeyRanges,
    (runs, stored): (&mut Vec<OpenedRun>, &mut Admission),
) -> Result<bool> {
    for object in objects {
        let run = read_section_cached(
            storage, object, key, trie.fork_cap, repair.memory, Some(ranges),
        ).await?;
        if let Some(run) = &run { stored.charge(run.section.read_bytes())?; }
        if !index_w50_step::stage_run(runs, run) { return Ok(false); }
    }
    Ok(true)
}

fn repairable(error: &StorageError) -> bool {
    matches!(error, StorageError::MissingObject(_) | StorageError::CorruptUnit { .. } | StorageError::InvalidRange { .. })
}

/// Derives each run from one disjoint group of rows and their retained histories.
pub fn derive_section_runs<'a>(
    snapshot: &'a Snapshot, storage: &'a Arc<BufferPool>, repair: Repair<'a>, trie: &'a CatalogTrie, key: &'a SectionKey,
    cancellation: &CancellationToken,
) -> impl futures::Stream<Item = Result<Section>> + use<'a> {
    crate::persisted::file_row_groups(snapshot, storage, repair.memory, &key.table, trie, cancellation)
        .map(move |rows| {
            let rows = rows?;
            repair.derivation.derive(key, &rows.events, &rows.histories)
        })
}

#[cfg(test)]
mod tests;
