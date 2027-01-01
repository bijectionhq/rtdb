#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod patch_w50_step;

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use rtdb_catalog::proto::publication;
use rtdb_file_rewrite::{HeldUnits, findings::{self, EvidenceRewrite}, page_values::{PatchBasis, PatchedBlock, PatchedMetadata, patch_basis, patch_block_slots, patch_metadata}};
use rtdb_storage_encoding::object::PhysicalObjectName;
use rtdb_storage_encoding::page_layout::{FIXED, Paging};
use rtdb_format::ipc::pages::ARROW_FILE;
use rtdb_catalog::{CatalogTrie, RecordedUnits};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_core::erasure::{ErasedSubjects, Slot};
use rtdb_index::section::{Section, SignedEntry};
use rtdb_blob::ExpectedObject;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_unit_contract::page_view::PatchPage;
use rtdb_keys::keyrings::Successor;
use rtdb_keys::unit::UnitHeader;
use {
    rtdb_storage_encoding::{id::{Iid, StatsSeed}, key_id::KeyId},
    rtdb_value::{error::Result, timestamp::Timestamp},
    rtdb_storage_encoding::{id::TableRef, value::Value},
    rtdb_keys::names::UnitSeal,
};
use uuid::Uuid;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{ErasureIncident, corrupt, retractions::Beside, sealed_object, swap::successors_over, unsealed};
use crate::ErasureStorage;
use rtdb_erase_ledger::erase_ledger;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod patch_step;
pub(super) use rtdb_fold_persisted::catalog::successors::{PatchKind, Replacement, patch_extension, read_metadata_patch};

/// A replacement carries forward unchanged sections. Only the difference is cleanup debt.
pub(super) struct SectionKeys(BTreeSet<ObjectKey>);

impl SectionKeys {
    pub(super) fn of(file: &publication::File) -> Result<Self> {
        file.sections.iter().map(|section| {
            sealed_object(section.object.as_ref())?.map(|(key, _, _)| key)
                .ok_or_else(|| corrupt("An index section has no sealed object"))
        }).collect::<Result<_>>().map(Self)
    }

    pub(super) fn removed_by<'a>(&'a self, next: &'a Self) -> impl Iterator<Item = ObjectKey> + 'a {
        self.0.difference(&next.0).cloned()
    }
}

/// A patch of `issuer`'s erase at ledger position `position`, which names the erase that condemned what it replaces.
fn fresh(entropy: &dyn bijection_effects::Entropy) -> Result<Uuid> {
    rtdb_effects::entropy::uuid_from(entropy).map(Uuid::from_bytes).map_err(|_| rtdb_value::errors::entropy_failed())
}

fn patch_key(entropy: &dyn bijection_effects::Entropy, domain: &str, issuer: Uuid, position: u64, kind: PatchKind) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("data/{domain}/patches/{}/{position:016x}-{}.{}", issuer.simple(), fresh(entropy)?.simple(), patch_extension(kind)))?)
}

/// Physical objects retained by one published metadata replacement: whole-object
/// file dependencies (`data`, `metadata`, `sections`, auxiliaries) plus specific
/// `(patch_object, patch_page)` entries kept live in its page overlay.
#[derive(Clone, Debug, Default)]
pub(super) struct PublishedDependencies {
    pub(super) whole: BTreeSet<ObjectKey>,
    pub(super) overlay_pages: BTreeSet<(ObjectKey, u32)>,
}

impl PublishedDependencies {
    pub(super) fn all_objects(&self) -> impl Iterator<Item = &ObjectKey> {
        self.whole.iter().chain(self.overlay_pages.iter().map(|(object, _)| object))
    }
}

/// The key and digest travel together until readback releases the key for registration.
pub(super) struct WrittenMetadata {
    key: ObjectKey,
    digest: [u8; 32],
}

impl WrittenMetadata {
    pub(super) fn from_bytes(key: ObjectKey, bytes: &[u8]) -> Self {
        Self { key, digest: rtdb_store::sha256(bytes) }
    }

    pub(super) fn key(&self) -> &ObjectKey { &self.key }

    /// Check the entire descriptor, including sections, seals and roles, before projecting names.
    pub(super) async fn published_dependencies(self, store: &UnitStore) -> Result<(ObjectKey, PublishedDependencies)> {
        let bytes = store.read_object(&self.key, ObjectRead::Whole).await?;
        let (key, bytes) = patch_step::readback(self.key, self.digest, rtdb_store::sha256(&bytes), bytes)
            .map_err(|key| corrupt(format!("Published metadata differs from the written patch {key}")))?;
        let replacement = Replacement::decode(&key, &bytes)?;
        let whole: BTreeSet<ObjectKey> = replacement.file.physical_keys().collect::<Result<_>>()?;
        let overlay_pages: BTreeSet<(ObjectKey, u32)> = replacement
            .overlay
            .iter()
            .flat_map(|pages| pages.values().map(|page| (page.patch.clone(), page.page)))
            .collect();
        Ok((key, PublishedDependencies { whole, overlay_pages }))
    }
}

/// Writes, through `sealing`, a metadata patch at `key` replacing a file's metadata with `file`'s.
#[cfg(any(test, feature = "test-support"))]
pub async fn put_metadata_patch(
    sealing: &UnitStore, key: ObjectKey, file: publication::File,
) -> Result<()> {
    let record = Replacement { file, overlay: None }.encode()?;
    Ok(erase_ledger::put_unit(sealing, key, Bytes::from(record)).await?)
}

/// The metadata object and derived files of `file`, as their keys and seals. An object stored unsealed refuses and
/// raises [`ErasureIncident::Unsealed`].
pub fn derived_objects(file: &publication::File, incidents: &dyn rtdb_observe::IncidentSink) -> Result<Vec<(ObjectKey, UnitSeal)>> {
    let objects = file.metadata.iter().chain(file.auxiliary_objects());
    objects.map(|object| match sealed_object(Some(object))? {
        Some((key, seal, _)) => Ok((key, seal)),
        None => Err(unsealed(object, incidents)),
    }).collect()
}

/// Membership for both the lost-page check and the rewrite, over the same original page numbers.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum ReachedPages<'a> {
    Selected(&'a BTreeSet<u32>),
    Whole(std::ops::Range<u32>),
    Untouched,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReachedPages<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires match self {
            Self::Selected(pages) => vstd::std_specs::btree::btree_set_inv(pages),
            Self::Whole(_) | Self::Untouched => true,
        },
        ensures out <==> (match self {
            Self::Selected(pages) => pages@.contains(*page),
            Self::Whole(pages) => pages.start <= *page && *page < pages.end,
            Self::Untouched => false,
        }),
    ))]
    pub(super) fn contains(&self, page: &u32) -> bool {
        match self {
            Self::Selected(pages) => {
                let found = pages.contains(page);
                #[cfg(verus_keep_ghost)]
                proof! {
                    reveal(vstd::laws_cmp::obeys_cmp);
                    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
                    reveal(vstd::laws_cmp::obeys_cmp_ord);
                    reveal(vstd::laws_cmp::obeys_cmp_concrete_eq);
                    vstd::std_specs::btree::lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq(pages, page, found);
                }
                found
            }
            Self::Whole(pages) => pages.start <= *page && *page < pages.end,
            Self::Untouched => false,
        }
    }
}

/// One file as a member of the erase job's subtree reads it, reached by the erase.
pub(super) struct FileView<'a> {
    pub(super) descriptor: &'a publication::File,
    pub(super) trie: &'a CatalogTrie,
    /// The key its data is read under: the data object's own, or its page view's.
    pub(super) view: &'a ObjectKey,
    /// The metadata object it reads.
    pub(super) metadata: &'a ObjectKey,
    /// The data object as stored, its seal and its header.
    pub(super) original: &'a ObjectKey,
    pub(super) seal: UnitSeal,
    pub(super) header: &'a UnitHeader,
    /// The pages of `original` it reads from patch pages.
    pub(super) overlay: &'a BTreeMap<u32, PatchPage>,
    /// The pages of `original` the erase reached.
    pub(super) reached: ReachedPages<'a>,
    pub(super) table: &'a TableRef,
    pub(super) seed: StatsSeed,
    /// The scopes the reading member follows a successor of, nearest first.
    pub(super) follows: &'a [[u8; 16]],
}

/// What an erase names in one table, as the worker that rewrites a file of the table keeps it.
struct NamedIn {
    table: TableRef,
    subjects: ErasedSubjects,
    _held: Arc<MemoryReservation>,
}

impl NamedIn {
    fn of(subjects: &ErasedSubjects, table: &TableRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let (erased, versions) = (subjects.of(table), subjects.versions_of(table));
        // A place in a map with its share of the nodes, and one node at least for the versions of a row.
        let named = patch_step::place_bytes(erased.map_or(0, BTreeMap::len));
        let exact = versions.into_iter().flat_map(BTreeMap::values)
            .fold(0usize, |bytes, marks| patch_step::with_row(bytes, marks.len()));
        let held = memory.reserve(patch_step::named_bytes(named, exact))?;
        let subjects = ErasedSubjects {
            t_e: subjects.t_e,
            version: subjects.version,
            tables: erased.map(|iids| (table.clone(), iids.clone())).into_iter().collect(),
            versions: versions.map(|rows| (table.clone(), rows.clone())).into_iter().collect(),
        };
        Ok(Self { table: table.clone(), subjects, _held: held })
    }

    fn slot(&self, iid: Iid, at: Timestamp, version: u64, ordinal: u64) -> Option<Slot> {
        self.subjects.slot(&self.table, iid, at, version, ordinal)
    }
}

/// One page leaf a patch replaces: page `page` of `object`, read from page `patch_page` of `patch` in its place, built
/// while `over` were the leaf's successors.
pub(super) struct PatchedLeaf {
    pub(super) object: ObjectKey,
    pub(super) seal: UnitSeal,
    pub(super) page: u32,
    pub(super) over: BTreeSet<Successor>,
    pub(super) patch: ObjectKey,
    pub(super) patch_page: u32,
}

/// One file's patch, written and not yet named by any successor.
pub(super) struct WrittenPatch {
    pub(super) pages: Vec<PatchedLeaf>,
    /// The metadata object the metadata patch `record` replaces, and the successors its first page held when read.
    pub(super) metadata: (ObjectKey, UnitSeal, BTreeSet<Successor>),
    pub(super) record: WrittenMetadata,
    /// The file's derived files, built over the rows its patches erase, and each index section it rewrote.
    pub(super) derived: Vec<(ObjectKey, UnitSeal)>,
    /// How many of the file's index sections it rewrote without the erased versions' entries.
    pub(super) sections: usize,
}

type Leaves = BTreeMap<(ObjectKey, u32), (super::plan::SourceCut, Vec<Value>, [u8; 32], PatchPage)>;

pub(super) struct Patcher<'a> {
    storage: &'a ErasureStorage,
}

impl<'a> Patcher<'a> {
    pub(super) fn over(storage: &'a ErasureStorage) -> Self {
        Self { storage }
    }

    /// Writes the patch of `site` under `sealing`: each reached page leaf `leaves` does not already hold, re-encoded
    /// with every version of a subject ordered at or below its erase replaced by an erase slot, into one page patch, and the file's
    /// metadata rebuilt over every patched page, under a fresh name, with the metadata patch naming it. An index section
    /// loses the entries of the subjects and of the versions that `retracted` names. `leaves` takes
    /// each page leaf this writes. The unit filter of the file is held to each page read here. An operator is told of a unit that
    /// it leaves out, because an erase of that unit passes the file over. `closed` are the units that this erase closes.
    pub(super) async fn patch_file(
        &self, site: &FileView<'_>, subjects: &ErasedSubjects, closed: &[[u8; 32]], source: super::plan::SourceCut, retracted: &Beside<'_>,
        routers: &BTreeSet<[u8; 32]>,
        sealing: &UnitStore, (issuer, position): (Uuid, u64),
        leaves: &mut Leaves,
    ) -> Result<WrittenPatch> {
        let memory = &self.storage.options().memory;
        let (length, parquet, metadata_bytes, basis, _metadata_input) = self.patch_input(site).await?;
        let units = HeldUnits::of(RecordedUnits::filter_of(site.table, site.trie, memory)?);
        let mut next_overlay = site.overlay.clone();
        let (rebuilt, units, data, pages) = if parquet {
            let (rebuilt, units, data) = self.patch_parquet(site, subjects, closed, sealing, issuer, length, metadata_bytes, basis, units).await?;
            (rebuilt, units, Some(data), Vec::new())
        } else {
            let mut units = units;
            let (rebuilt, pages) = self.patch_arrow(site, subjects, closed, source, sealing, issuer, position,
                length, metadata_bytes, basis, &mut units, leaves, &mut next_overlay).await?;
            (rebuilt, units, None, pages)
        };
        if let Some(missed) = units.missed(issuer, site.table, site.original, EvidenceRewrite::Erase) {
            self.storage.incidents().record(missed.incident());
        }
        let (sections, replaced_sections) = self.patch_sections(site, subjects, source, retracted, routers, sealing).await?;
        self.write_replacement(site, sealing, issuer, position, parquet, data, pages, rebuilt, next_overlay, sections, replaced_sections).await
    }

    async fn patch_input(&self, site: &FileView<'_>) -> Result<(u64, bool, Bytes, PatchBasis, Arc<MemoryReservation>)> {
        let store = self.storage.store().as_ref();
        let memory = &self.storage.options().memory;
        let length = site.descriptor.data.as_ref().and_then(|data| data.length).ok_or_else(|| corrupt("a patched file records no data length"))?;
        let prefix = store.read_object(site.view, ObjectRead::Range(0..patch_step::format_bytes(length))).await?;
        let format = rtdb_format::detect_format(&prefix).ok_or_else(|| corrupt("a patched file names no data format"))?;
        let parquet = format == rtdb_format_keys::DataFormat::Parquet;
        let metadata_length = match site.trie.metadata_file_size {
            Some(length) => length,
            None => store.head(site.metadata).await?.size,
        };
        let allocation = store.whole_object_allocation(site.metadata, usize::try_from(metadata_length).map_err(corrupt)?)?;
        let _metadata_input = memory.reserve(allocation.retained_bytes)?;
        let metadata_bytes = {
            let _scratch = memory.reserve(allocation.scratch_bytes)?;
            store.read_object(site.metadata, published_read(site.trie.metadata_object().as_ref())).await?
        };
        if !patch_w50_step::exact_length(metadata_bytes.len() as u64, metadata_length) { return Err(corrupt("Metadata length differs from the patch view")); }
        let basis = patch_basis(metadata_bytes.clone(), site.trie.run_index.as_ref(), memory)
            .map_err(|error| error.with_context("key", site.metadata.to_string().into()))?;
        Ok((length, parquet, metadata_bytes, basis, _metadata_input))
    }

    async fn patch_parquet(
        &self, site: &FileView<'_>, subjects: &ErasedSubjects, closed: &[[u8; 32]], sealing: &UnitStore, issuer: Uuid,
        length: u64, metadata_bytes: Bytes, basis: PatchBasis, mut units: HeldUnits,
    ) -> Result<(PatchedMetadata, HeldUnits, publication::PhysicalObject)> {
        let store = self.storage.store().as_ref();
        let memory = &self.storage.options().memory;
        use rtdb_format::PARQUET_FILE;
        use rtdb_file_rewrite::page_values::{RebuiltLeaves, slot_event_page};
        use rtdb_fold_persisted::row_groups::RowGroupRewrite;
        Self::require_atomic_parquet(site)?;
        // The old file and the new one stand on scratch disk, so the erase needs the memory of one row group. The new file
        // goes to the store once it is whole, reads back and has nothing of an erased version. Nobody reads it until the
        // swap names it.
        let rewrite = RowGroupRewrite::of(store, site.view, site.trie.data_object().as_ref(), length, memory).await?;
        let named = Arc::new(NamedIn::of(subjects, site.table, memory)?);
        let (left, budget, seed) = (Arc::clone(&named), Arc::clone(memory), site.seed);
        let (closing, original) = (closed.to_vec(), site.original.to_string());
        let (incidents, room) = (self.storage.shared_incidents(), Arc::clone(memory));
        let state = (units, RebuiltLeaves::new(memory)?);
        let runtime = self.storage.options().monotonic.as_ref();
        let ((held, changed), file) = rewrite.rewrite_beside(runtime, state, move |(units, changed), index, batch| {
            units.hold_to_page(&named.table, batch, |unit| closing.contains(&unit.0), &budget);
            let blooms = basis.blooming.contains(&index);
            let outside = basis.passed_over(index, batch)?;
            Self::report_bounds(incidents.as_ref(), issuer, &named.table, &original, index, outside);
            let slot = |iid, at, version, ordinal| named.slot(iid, at, version, ordinal);
            let redacted = slot_event_page(batch, slot, blooms, seed, &budget)?;
            Self::update_statistics(changed, index, outside, redacted.map(|page| (page.leaf, page.batch)),
                || rtdb_format::columns_for_event_page(batch, blooms, seed))
        }, move |batch| {
            let slot = |iid, at, version, ordinal| left.slot(iid, at, version, ordinal);
            Ok(slot_event_page(batch, slot, false, seed, &room)?.is_none())
        }).await?;
        units = held;
        let name = PhysicalObjectName { database_id: fresh(sealing.keys().entropy().as_ref())?, sequence: 0 };
        let stored = sealing.put_unit_scratch(&UnitName::new(ObjectKey::new(name.to_string())?)?, &PARQUET_FILE, &file).await?;
        let data = publication::PhysicalObject {
            sealed: rtdb_catalog::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
            name: Some(name.history_name().into()), sha256: Some(stored.sha256.to_vec()), length: Some(stored.length), version: None,
        };
        let rebuilt = rtdb_file_rewrite::page_values::rewrite_parquet_metadata(metadata_bytes, &changed, memory)?;
        Ok((rebuilt, units, data))
    }

    fn update_statistics<B>(
        changed: &mut rtdb_file_rewrite::page_values::RebuiltLeaves, index: usize, outside: usize,
        redacted: Option<(Vec<Value>, B)>, original: impl FnOnce() -> Result<Vec<Value>>,
    ) -> Result<Option<B>> {
        if patch_step::refresh_original(outside, redacted.is_some()) {
            changed.insert(index, original()?)?;
        }
        if let Some((leaf, batch)) = redacted {
            changed.insert(index, leaf)?;
            return Ok(Some(batch));
        }
        Ok(None)
    }

    fn report_bounds(
        incidents: &dyn rtdb_observe::IncidentSink, issuer: Uuid, table: &TableRef, original: &str, index: usize, outside: usize,
    ) {
        if patch_step::passes_bounds(outside) {
            // The database is the one whose erase rewrites the file, which a descendant can hold too.
            let found = findings::OutsideBounds {
                database: issuer, table: table.clone(), file: original.to_owned(), page: index, rows: outside,
            };
            incidents.record(found.incident());
        }
    }

    fn require_atomic_parquet(site: &FileView<'_>) -> Result<()> {
        let metadata_seal = sealed_object(site.descriptor.metadata.as_ref())?.map(|(_, seal, _)| seal)
            .ok_or_else(|| corrupt("Missing Parquet metadata seal"))?;
        if !patch_step::replaces_at_once(site.overlay.len(), metadata_seal.ring() == site.seal.ring()) {
            return Err(corrupt("Parquet replacement requires one atomic data and metadata keyring"));
        }
        Ok(())
    }

    async fn patch_arrow(
        &self, site: &FileView<'_>, subjects: &ErasedSubjects, closed: &[[u8; 32]], source: super::plan::SourceCut,
        sealing: &UnitStore, issuer: Uuid, position: u64, length: u64, metadata_bytes: Bytes, basis: PatchBasis,
        units: &mut HeldUnits, leaves: &mut Leaves, next_overlay: &mut BTreeMap<u32, PatchPage>,
    ) -> Result<(PatchedMetadata, Vec<PatchedLeaf>)> {
        let memory = &self.storage.options().memory;
        let (directory, decoder) = basis.pages(length)?;
        let mut page_at = Self::page_starts(site.header.page_count(), |page| site.header.page_range(page));
        let mut blocks = BTreeMap::new();
        let mut patched = Vec::new();
        for block in 0..decoder.page_count() {
            let range = decoder.page_range(block)?;
            let page = page_at(range.start).ok_or_else(|| corrupt(format!("Block {block} of {} starts no page", site.original)))?;
            let Some(leaf) = Self::unpatched_leaf(site, page, source, leaves, &mut blocks, block, next_overlay)? else { continue };
            let Some(block) = self.patch_block(site, subjects, closed, issuer, units, &directory, &decoder,
                block, range, &basis.blooming).await? else { continue };
            let (seal, over) = self.leaf_successors(site, &leaf).await?;
            blocks.insert(block.block, (block.leaf.clone(), block.digest));
            patched.push((page, leaf, seal, over, block));
        }
        let pages = self.write_pages(sealing, issuer, position, source, patched, leaves, next_overlay).await?;
        let rebuilt = patch_metadata(metadata_bytes, site.trie.run_index.as_ref(), &blocks, memory)?;
        Ok((rebuilt, pages))
    }

    async fn leaf_successors(&self, site: &FileView<'_>, leaf: &(ObjectKey, u32)) -> Result<(UnitSeal, BTreeSet<Successor>)> {
        let seal = self.leaf_seal(site, &leaf.0).await?;
        let over = successors_over(self.storage.units(), &leaf.0, seal, leaf.1, site.follows).await?;
        Ok((seal, over))
    }

    fn unpatched_leaf(
        site: &FileView<'_>, page: u32, source: super::plan::SourceCut, leaves: &Leaves,
        blocks: &mut BTreeMap<usize, (Vec<Value>, [u8; 32])>, block: usize, next_overlay: &mut BTreeMap<u32, PatchPage>,
    ) -> Result<Option<(ObjectKey, u32)>> {
        if !site.reached.contains(&page) { return Ok(None); }
        let overlay = site.overlay.get(&page).map(|patch| (&patch.patch, patch.page));
        let (object, index) = patch_w50_step::resolve_leaf(site.original, page, overlay);
        let leaf = (object.clone(), index);
        if let Some((previous, values, digest, target)) = leaves.get(&leaf) {
            if *previous != source { return Err(corrupt("A shared page has conflicting source cuts")); }
            blocks.insert(block, (values.clone(), *digest));
            next_overlay.insert(page, target.clone());
            return Ok(None);
        }
        Ok(Some(leaf))
    }

    /// The directory checks nonempty, ordered blocks and the unit header tiles the plaintext in page order.
    /// An empty page can share the next page's start, so take the last match at each block boundary.
    fn page_starts(count: u32, range: impl Fn(u32) -> Option<std::ops::Range<u64>>) -> impl FnMut(u64) -> Option<u32> {
        let mut starts = (0..count).filter_map(move |page| range(page).map(|span| (span.start, page))).peekable();
        move |offset| {
            let mut found = None;
            while let Some((start, page)) = starts.next_if(|(start, _)| *start <= offset) {
                if start == offset { found = Some(page); }
            }
            found
        }
    }

    async fn leaf_seal(&self, site: &FileView<'_>, object: &ObjectKey) -> Result<UnitSeal> {
        if object == site.original { return Ok(site.seal); }
        Ok(self.storage.units().seal_of(object).await?)
    }

    async fn patch_block(
        &self, site: &FileView<'_>, subjects: &ErasedSubjects, closed: &[[u8; 32]], issuer: Uuid, units: &mut HeldUnits,
        directory: &rtdb_format::page_directory::PageDirectory, decoder: &rtdb_format::ipc::PageDecoder,
        block: usize, range: std::ops::Range<u64>, blooming: &BTreeSet<usize>,
    ) -> Result<Option<PatchedBlock>> {
        let store = self.storage.store().as_ref();
        let memory = &self.storage.options().memory;
        let closes = |unit: &KeyId| closed.contains(&unit.0);
        let bytes = store.read_object(site.view, ObjectRead::Range(range)).await?.to_vec();
        // The patch gives the block a new digest, so only the published bytes may enter it.
        directory.verify(block, &bytes)?;
        // A whole subject's versions become erase slots, and each version an erase by unit named a tombstone.
        let slot = |iid: rtdb_storage_encoding::id::Iid, system_from: Timestamp, version: u64, ordinal: u64| {
            subjects.slot(site.table, iid, system_from, version, ordinal)
        };
        patch_block_slots(
            decoder, block, bytes, slot, |stored| units.hold_to_page(site.table, stored, closes, memory), blooming.contains(&block),
            site.seed, memory,
        ).inspect_err(|error| {
            if error.code != rtdb_ipc::errors::PATCHED_PAGE_OUTGROWN { return; }
            let outgrown = findings::OutgrownPatch {
                database: issuer, table: site.table.clone(), file: site.original.to_string(), block,
            };
            self.storage.incidents().record(outgrown.incident());
        })
    }

    async fn write_pages(
        &self, sealing: &UnitStore, issuer: Uuid, position: u64, source: super::plan::SourceCut,
        patched: Vec<(u32, (ObjectKey, u32), UnitSeal, BTreeSet<Successor>, PatchedBlock)>,
        leaves: &mut Leaves, next_overlay: &mut BTreeMap<u32, PatchPage>,
    ) -> Result<Vec<PatchedLeaf>> {
        let mut pages = Vec::with_capacity(patched.len());
        if let Some(schema) = patched.first().map(|(_, _, _, _, block)| Arc::clone(&block.schema)) {
            let (leaves_of, prepared): (Vec<_>, Vec<_>) = patched.into_iter()
                .map(|(data_page, leaf, seal, over, block)| {
                    let meta = (data_page, leaf, seal, over, block.leaf, block.digest);
                    let prep = (block.bytes, block.metadata_length, block.body_length);
                    (meta, prep)
                }).unzip();
            let (bytes, patch_pages) = rtdb_format::ipc::write_prepared_file(schema.as_ref(), &prepared)?;
            let patch = patch_key(sealing.keys().entropy().as_ref(), self.storage.domain_name(), issuer, position, PatchKind::Pages)?;
            sealing.put_unit(&UnitName::new(patch.clone())?, &ARROW_FILE, Bytes::from(bytes)).await?;
            for ((data_page, leaf, seal, over, values, digest), patch_page) in leaves_of.into_iter().zip(patch_pages) {
                let target = PatchPage { patch: patch.clone(), page: patch_page };
                next_overlay.insert(data_page, target.clone());
                leaves.insert(leaf.clone(), (source, values, digest, target));
                pages.push(PatchedLeaf { object: leaf.0, seal, page: leaf.1, over, patch: patch.clone(), patch_page });
            }
        }
        Ok(pages)
    }

    async fn patch_sections(
        &self, site: &FileView<'_>, subjects: &ErasedSubjects, source: super::plan::SourceCut, retracted: &Beside<'_>,
        routers: &BTreeSet<[u8; 32]>, sealing: &UnitStore,
    ) -> Result<(Vec<publication::IndexSection>, Vec<(ObjectKey, UnitSeal)>)> {
        // Every index section beside the file is rewritten without the entries and retractions naming an erased version
        // (wave 46 I8: a retraction's key discloses the version's content), in this patch, so the replacement carries
        // the file's whole section set and the punctures take the sections it replaces with the data.
        let mut sections = Vec::with_capacity(site.descriptor.sections.len());
        let mut replaced_sections = Vec::new();
        let retracted = retracted.on(source)?;
        for held in &site.descriptor.sections {
            let object = held.object.as_ref().ok_or_else(|| corrupt("a patched file has no index section object"))?;
            let (key, seal, _) = sealed_object(Some(object))?.ok_or_else(|| corrupt("a patched file's index section is unsealed"))?;
            if super::plan::retired_router_section(held, routers) {
                replaced_sections.push((key, seal));
                continue;
            }
            let Some(kept) = self.changed_section(site, object, &key, subjects, &retracted).await? else {
                sections.push(held.clone());
                continue;
            };
            sections.push(Self::write_section(sealing, held, kept).await?);
            replaced_sections.push((key, seal));
        }
        Ok((sections, replaced_sections))
    }

    async fn changed_section(
        &self, site: &FileView<'_>, object: &publication::PhysicalObject, key: &ObjectKey, subjects: &ErasedSubjects,
        retracted: &super::retractions::LineVersions<'_>,
    ) -> Result<Option<Section>> {
        let section = self.read_section(site, object, key).await?;
        Ok(Self::retained_section(section, |entry| {
            let erased = subjects.slot(site.table, rtdb_storage_encoding::id::Iid(entry.version.iid), Timestamp(entry.version.system_from),
                entry.version.version, entry.version.ordinal).is_some();
            patch_step::retain_entry(erased, retracted.names(entry))
        }))
    }

    /// The freshly decoded run owns its entries. Keep their buffers and rebuild summaries only after a removal.
    fn retained_section(section: Section, keep: impl FnMut(&SignedEntry) -> bool) -> Option<Section> {
        let mut entries = section.into_entries();
        let held = entries.len();
        entries.retain(keep);
        (!patch_step::loses_none(entries.len(), held)).then(|| Section::new(entries))
    }

    async fn write_section(
        sealing: &UnitStore, held: &publication::IndexSection, kept: Section,
    ) -> Result<publication::IndexSection> {
        let name = PhysicalObjectName { database_id: fresh(sealing.keys().entropy().as_ref())?, sequence: 0 };
        let stored = sealing.put_unit(&UnitName::new(ObjectKey::new(name.to_string())?)?, &FIXED, Bytes::from(kept.encode())).await?;
        Ok(publication::IndexSection {
            object: Some(publication::PhysicalObject {
                sealed: rtdb_catalog::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
                name: Some(name.history_name().into()),
                sha256: Some(stored.sha256.to_vec()),
                length: Some(stored.length),
                version: None,
            }),
            ..held.clone()
        })
    }

    async fn read_section(
        &self, site: &FileView<'_>, object: &publication::PhysicalObject, key: &ObjectKey,
    ) -> Result<Section> {
        let store = self.storage.store().as_ref();
        let sha256 = object.sha256.as_deref().and_then(|digest| digest.try_into().ok())
            .ok_or_else(|| corrupt(format!("An index section of {} has no valid digest", site.table)))?;
        let expected = rtdb_store::ExpectedObject { sha256, length: object.length };
        let bytes = store.read_object(key, ObjectRead::Sealed(&expected)).await?;
        Ok(Section::decode(&bytes)?)
    }

    async fn write_metadata(
        sealing: &UnitStore, parquet: bool, rebuilt: PatchedMetadata, data: Option<publication::PhysicalObject>,
        sections: Vec<publication::IndexSection>,
    ) -> Result<publication::File> {
        let pager: &'static dyn Paging = if patch_step::has_fixed_pages(parquet, rebuilt.run_index.is_some()) { &FIXED } else { &ARROW_FILE };
        let name = PhysicalObjectName { database_id: fresh(sealing.keys().entropy().as_ref())?, sequence: 0 };
        let stored = sealing.put_unit(&UnitName::new(ObjectKey::new(name.to_string())?)?, pager, rebuilt.bytes).await?;
        let replacement = publication::File {
            data,
            metadata: Some(publication::PhysicalObject {
                sealed: rtdb_catalog::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
                name: Some(name.history_name().into()),
                sha256: Some(stored.sha256.to_vec()),
                length: Some(stored.length),
                version: None,
            }),
            run_index: rebuilt.run_index.map(Into::into),
            sections,
            ..publication::File::default()
        };
        Ok(replacement)
    }

    async fn write_replacement(
        &self, site: &FileView<'_>, sealing: &UnitStore, issuer: Uuid, position: u64, parquet: bool,
        data: Option<publication::PhysicalObject>, pages: Vec<PatchedLeaf>, rebuilt: PatchedMetadata,
        next_overlay: BTreeMap<u32, PatchPage>, sections: Vec<publication::IndexSection>, replaced_sections: Vec<(ObjectKey, UnitSeal)>,
    ) -> Result<WrittenPatch> {
        let replacement = Self::write_metadata(sealing, parquet, rebuilt, data, sections).await?;
        let overlay = patch_step::names_patches(parquet, next_overlay.len()).then_some(next_overlay);
        let record = Replacement { file: replacement, overlay }.encode()?;
        let record_key = patch_key(sealing.keys().entropy().as_ref(), self.storage.domain_name(), issuer, position, PatchKind::Metadata)?;
        let written = WrittenMetadata::from_bytes(record_key, &record);
        erase_ledger::put_unit(sealing, written.key().clone(), Bytes::from(record)).await?;
        let rewritten = replaced_sections.len();
        let derived = derived_objects(site.descriptor, self.storage.incidents())?.into_iter().filter(|(object, _)| object != site.metadata)
            .chain(replaced_sections).chain(parquet.then(|| (site.original.clone(), site.seal))).collect();
        let metadata_seal = sealed_object(site.descriptor.metadata.as_ref())?.map(|(_, seal, _)| seal)
            .ok_or_else(|| corrupt("a patched file has no sealed metadata object"))?;
        let over = successors_over(self.storage.units(), site.metadata, metadata_seal, 0, site.follows).await?;
        Ok(WrittenPatch { pages, metadata: (site.metadata.clone(), metadata_seal, over), record: written, derived, sections: rewritten })
    }
}

/// Reads a whole object as its descriptor records it. A page view has no digest of its own.
fn published_read(expected: Option<&ExpectedObject>) -> ObjectRead<'_> {
    expected.map_or(ObjectRead::Whole, ObjectRead::Sealed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_blocks_take_the_last_exact_page_start_with_one_lookahead() {
        let pages = [0..8, 8..8, 8..8, 8..16, 16..29, 29..30, 30..35, 35..35];
        let calls = std::cell::Cell::new(0);
        let mut page_at = Patcher::page_starts(pages.len() as u32, |page| {
            calls.set(calls.get() + 1);
            pages.get(page as usize).cloned()
        });
        assert_eq!(page_at(8), Some(3));
        assert_eq!(calls.get(), 5);
        assert_eq!(page_at(9), None);
        assert_eq!(page_at(16), Some(4));
        assert_eq!(page_at(30), Some(6));
        assert_eq!(page_at(35), Some(7));
        assert_eq!(page_at(u64::MAX), None);
        assert_eq!(calls.get(), pages.len());
        assert_eq!(Patcher::page_starts(0, |_| None)(0), None);
    }

    #[test]
    fn filtering_a_decoded_section_moves_survivor_buffers_and_rewrites_only_on_loss() {
        use rtdb_index::{projection::VersionId, section::{Sign, Summary}};

        let entry = |id: u8, sign, at| SignedEntry {
            key: vec![id; 32],
            version: VersionId { iid: [id; 16], system_from: i64::from(id), version: u64::from(id), ordinal: 0 },
            at, time: 7, sign, payload: vec![id; 512],
            summary: Summary { rows: 1, length: 0, sums: vec![i128::from(id)] },
        };
        let bytes = Section::new(vec![
            entry(1, Sign::Plus, 1), entry(1, Sign::Minus, 4), entry(2, Sign::Plus, 2), entry(3, Sign::Minus, 5),
        ]).encode();
        let decoded = || Section::decode(&bytes).unwrap();
        assert!(Patcher::retained_section(decoded(), |_| true).is_none());
        assert!(Patcher::retained_section(decoded(), |_| false).unwrap().is_empty());
        assert!(Patcher::retained_section(Section::default(), |_| false).is_none());
        let section = decoded();
        let keep = |entry: &SignedEntry| patch_step::retain_entry(entry.version.version == 1, entry.at == 5);
        let expected = section.retaining(keep).encode();
        let buffers = |entry: &SignedEntry| (entry.key.as_ptr(), entry.payload.as_ptr(), entry.summary.sums.as_ptr());
        let original = buffers(&section.entries()[2]);
        let kept = Patcher::retained_section(section, keep).unwrap();
        assert_eq!(kept.encode(), expected);
        assert_eq!(kept.entries(), &[entry(2, Sign::Plus, 2)]);
        assert_eq!(buffers(&kept.entries()[0]), original);
    }

    #[test]
    fn whole_page_membership_respects_both_range_bounds() {
        let reached = ReachedPages::Whole(3..5);
        assert!(!reached.contains(&2));
        assert!(reached.contains(&3));
        assert!(reached.contains(&4));
        assert!(!reached.contains(&5));
    }

    #[test]
    fn readback_releases_the_key_and_payload_only_on_a_full_digest_match() {
        let expected = [17; 32];
        assert_eq!(patch_step::readback(7, expected, expected, vec![1, 2]), Ok((7, vec![1, 2])));
        for at in 0..32 {
            let mut observed = expected;
            observed[at] ^= 1;
            assert_eq!(patch_step::readback(7, expected, observed, vec![1, 2]), Err(7));
        }
    }

    fn object(sequence: u64) -> publication::PhysicalObject {
        publication::PhysicalObject {
            name: Some(PhysicalObjectName { database_id: Uuid::from_u128(0x00000000_0000_4000_8000_000000000001), sequence }.history_name().into()),
            sealed: rtdb_catalog::sealed_under(Some((UnitSeal {
                lineage: rtdb_keys::names::LineageId([1; 16]), keyring: [2; 16], object: 1,
            }, 1))),
            ..Default::default()
        }
    }

    #[test]
    fn cross_ring_cleanup_tracks_only_sections_dropped_at_each_successor() {
        let section = |sequence| publication::IndexSection { object: Some(object(sequence)), ..Default::default() };
        let keys = |sections| SectionKeys::of(&publication::File { sections, ..Default::default() });
        let base = keys(vec![section(1), section(2)]).unwrap();
        let first = keys(vec![section(2), section(3)]).unwrap();
        let second = keys(vec![section(3)]).unwrap();
        assert_eq!(base.removed_by(&first).collect::<BTreeSet<_>>(), keys(vec![section(1)]).unwrap().0);
        assert_eq!(first.removed_by(&second).collect::<BTreeSet<_>>(), keys(vec![section(2)]).unwrap().0);
        assert!(keys(vec![publication::IndexSection::default()]).is_err());
    }

    #[test]
    fn a_metadata_only_rewrite_identifies_the_condemning_erase() {
        let issuer = Uuid::from_u128(17);
        let patch = patch_key(rtdb_effects::system::entropy().as_ref(), "test", issuer, 19, PatchKind::Metadata).unwrap();
        assert_eq!(super::super::condemned_by(patch.as_str()), Some((issuer, 19)));
        assert_eq!(super::super::condemned_by("data/test/objects/ordinary"), None);
        let id = issuer.simple();
        for other in [format!("data/test/patches/{issuer}/0000000000000013-p.meta"), format!("data/test/patches/{id}/+000000000000013-p.meta"),
            format!("data/test/patches/{id}/13-p.meta")] {
            assert_eq!(super::super::condemned_by(&other), None, "{other}");
        }
    }

    #[test]
    fn a_metadata_patch_encodes_only_the_replacing_file_and_refuses_missing_metadata() {
        let file = publication::File { metadata: Some(object(1)), ..publication::File::default() };
        let key = ObjectKey::new("data/test/patches/p/0000000000000001-x.meta").unwrap();
        let overlay = BTreeMap::from([(1, PatchPage {
            patch: ObjectKey::new("data/test/patches/p/0000000000000001-y.pages").unwrap(),
            page: 2,
        })]);
        let encoded = Replacement { file: file.clone(), overlay: Some(overlay.clone()) }.encode().unwrap();
        let decoded = Replacement::decode(&key, &encoded).unwrap();
        assert_eq!(decoded.file.metadata, file.metadata);
        assert_eq!(decoded.overlay, Some(overlay));

        let missing = Replacement { file: publication::File::default(), overlay: None }.encode().unwrap();
        assert!(Replacement::decode(&key, &missing).is_err(), "a metadata patch must name a replacing metadata object");
    }
}
