use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use rtdb_format::{
    keys::PhysicalObjectName,
    log::proto::publication,
    page_layout::ObjectForm,
    page_patch::{blooming_blocks, patch_block, patch_metadata},
};
use rtdb_index::{CatalogTrie, footprint::ErasedSubjects};
use rtdb_storage::{
    ObjectKey, ObjectStore, UnitName, reclaim::names::legacy_database_id,
    sealing::{keyrings::{SUCCESSOR_MOVED, Successor}, unit::UnitHeader, view::PatchPage},
};
use rtdb_types::{Anomaly, AnomalyCategory, Result, StatsSeed, TableRef, Timestamp, Value, kernel::{ObjectName, UnitSeal}};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ErasureIncident, corrupt, sealed_object, unsealed};
use crate::domain::{DomainStorage, erase_ledger};

/// A metadata patch as stored: the descriptor body of a file holding only the metadata object and run index that
/// replace the metadata a successor names it on, and that of a file holding only the derived files of the view the
/// patch was built over, which a reader that follows it reads no more.
#[derive(Serialize, Deserialize)]
struct MetadataPatch {
    file: Vec<u8>,
    dropped: Vec<u8>,
}

/// A metadata patch as read.
pub(super) struct Replacement {
    /// The file holding only the replacing metadata object and run index.
    pub(super) file: publication::File,
    /// The derived files of the view the patch was built over: the patch punctured those with an object, and a reader
    /// that follows it drops all of them, keeping any derived file published since.
    pub(super) dropped: Vec<publication::DerivedFile>,
}

impl Replacement {
    fn decode(key: &ObjectKey, bytes: &[u8]) -> Result<Self> {
        let MetadataPatch { file, dropped } = ciborium::from_reader(bytes).map_err(corrupt)?;
        let file = publication::File::decode_descriptor_body(&file)?;
        if file.metadata.is_none() { return Err(corrupt(format!("{key} names no metadata object"))) }
        let dropped = publication::File::decode_descriptor_body(&dropped)?.artefacts;
        Ok(Self { file, dropped })
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let dropped = publication::File { artefacts: self.dropped.clone(), ..publication::File::default() };
        let mut record = Vec::new();
        ciborium::into_writer(&MetadataPatch { file: self.file.descriptor_body(), dropped: dropped.descriptor_body() }, &mut record).map_err(corrupt)?;
        Ok(record)
    }

    /// The objects of the derived files it drops.
    pub(super) fn dropped_objects(&self) -> Result<Vec<ObjectKey>> {
        derived_objects(&publication::File { artefacts: self.dropped.clone(), ..publication::File::default() })
            .map(|objects| objects.into_iter().map(|(key, _)| key).collect())
    }
}

/// What a patch holds: re-encoded data pages, read in place of the pages that name them, or a [`MetadataPatch`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PatchKind {
    Pages,
    Metadata,
}

impl PatchKind {
    const fn extension(self) -> &'static str {
        match self {
            Self::Pages => "pages",
            Self::Metadata => "meta",
        }
    }

    pub(super) fn of(patch: &str) -> Result<Self> {
        match patch.rsplit_once('.') {
            Some((_, "pages")) => Ok(Self::Pages),
            Some((_, "meta")) => Ok(Self::Metadata),
            _ => Err(corrupt(format!("{patch} is no patch an erase writes"))),
        }
    }
}

/// A patch of `issuer`'s erase at ledger position `position`, which names the erase that condemned what it replaces.
fn patch_key(domain: &str, issuer: Uuid, position: u64, kind: PatchKind) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("data/{domain}/patches/{}/{position:016x}-{}.{}", issuer.simple(), Uuid::new_v4().simple(), kind.extension()))?)
}

pub(super) async fn read_metadata_patch(store: &dyn ObjectStore, successor: &Successor) -> Result<Replacement> {
    let key = ObjectKey::new(successor.patch.clone())?;
    if PatchKind::of(key.as_str())? != PatchKind::Metadata {
        return Err(corrupt(format!("{key} is no metadata patch")));
    }
    let bytes = store.get(&key).await?;
    Replacement::decode(&key, bytes.as_ref())
}

/// Writes, through `sealing`, a metadata patch at `key` replacing a file's metadata with `file`'s and dropping `dropped`.
#[cfg(test)]
pub(crate) async fn put_metadata_patch(
    sealing: &dyn ObjectStore, key: ObjectKey, file: publication::File, dropped: Vec<publication::DerivedFile>,
) -> Result<()> {
    let record = Replacement { file, dropped }.encode()?;
    Ok(erase_ledger::put_unit(sealing, key, Bytes::from(record)).await?)
}

/// The metadata object and derived files of `file`, as their keys and seals. An object stored unsealed refuses and
/// raises [`ErasureIncident::Unsealed`].
pub(crate) fn derived_objects(file: &publication::File) -> Result<Vec<(ObjectKey, UnitSeal)>> {
    let objects = file.metadata.iter().chain(file.artefacts.iter().filter_map(|artefact| artefact.object.as_ref()));
    objects.map(|object| match sealed_object(Some(object))? {
        Some((key, seal, _)) => Ok((key, seal)),
        None => Err(unsealed(object)),
    }).collect()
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
    pub(super) reached: &'a BTreeSet<u32>,
    pub(super) table: &'a TableRef,
    pub(super) seed: StatsSeed,
    /// The scopes the reading member follows a successor of, nearest first.
    pub(super) follows: &'a [[u8; 16]],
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
    pub(super) record: ObjectKey,
    /// The file's derived files, built over the rows its patches erase.
    pub(super) derived: Vec<(ObjectKey, UnitSeal)>,
}

pub(super) struct Patcher<'a> {
    storage: &'a DomainStorage,
}

impl<'a> Patcher<'a> {
    pub(super) fn over(storage: &'a DomainStorage) -> Self {
        Self { storage }
    }

    /// Writes the patch of `site` under `sealing`: each reached page leaf `leaves` does not already hold, re-encoded
    /// with every version of a subject at or below `t_e` replaced by an erase slot, into one page patch, and the file's
    /// metadata rebuilt over every patched page, under a fresh name, with the metadata patch naming it. `leaves` takes
    /// each page leaf this writes.
    pub(super) async fn patch_file(
        &self, site: &FileView<'_>, subjects: &ErasedSubjects, sealing: &dyn ObjectStore, (issuer, position): (Uuid, u64),
        leaves: &mut BTreeMap<(ObjectKey, u32), (Vec<Value>, [u8; 32])>,
    ) -> Result<WrittenPatch> {
        let store = self.storage.store.as_ref();
        let memory = &self.storage.options.memory;
        let iids = subjects.of(site.table).cloned().unwrap_or_default();
        let t_e = subjects.t_e;
        let length = site.descriptor.data.as_ref().and_then(|data| data.length).ok_or_else(|| corrupt("a patched file records no data length"))?;
        let decoder = footer_decoder(store, site.view, length).await?;
        let metadata_bytes: Arc<[u8]> = Arc::from(store.get(site.metadata).await?.as_ref());
        let blooming = blooming_blocks(Arc::clone(&metadata_bytes), site.trie.run_index.as_ref(), memory)?;
        let starts: BTreeMap<u64, u32> = (0..site.header.page_count())
            .filter_map(|page| site.header.page_range(page).map(|range| (range.start, page))).collect();
        let mut blocks = BTreeMap::new();
        let mut patched = Vec::new();
        for block in 0..decoder.page_count() {
            let range = decoder.page_range(block)?;
            let page = *starts.get(&range.start).ok_or_else(|| corrupt(format!("Block {block} of {} starts no page", site.original)))?;
            if !site.reached.contains(&page) { continue; }
            let leaf = match site.overlay.get(&page) {
                Some(patch) => (patch.patch.clone(), patch.page),
                None => (site.original.clone(), page),
            };
            if let Some(done) = leaves.get(&leaf) {
                blocks.insert(block, done.clone());
                continue;
            }
            let bytes = store.get_range(site.view, range).await?.to_vec();
            let hides = |iid: rtdb_types::Iid, system_from: Timestamp| system_from <= t_e && iids.contains(&iid);
            let Some(block) = patch_block(&decoder, block, bytes, hides, blooming.contains(&block), site.seed)? else { continue };
            let seal = if leaf.0 == *site.original { site.seal } else { self.storage.units.seal_of(&leaf.0).await? };
            let over = self.successors_over(&leaf.0, seal, leaf.1, site.follows).await?;
            blocks.insert(block.block, (block.leaf.clone(), block.digest));
            leaves.insert(leaf.clone(), (block.leaf.clone(), block.digest));
            patched.push((leaf, seal, over, block));
        }
        let mut pages = Vec::with_capacity(patched.len());
        if let Some(schema) = patched.first().map(|(_, _, _, block)| Arc::clone(&block.schema)) {
            let (leaves_of, prepared): (Vec<_>, Vec<_>) = patched.into_iter()
                .map(|(leaf, seal, over, block)| ((leaf, seal, over), (block.bytes, block.metadata_length, block.body_length))).unzip();
            let (bytes, patch_pages) = rtdb_format::ipc::write_prepared_file(schema.as_ref(), &prepared)?;
            let patch = patch_key(self.storage.domain.as_str(), issuer, position, PatchKind::Pages)?;
            sealing.put_unit(&UnitName::new(patch.clone())?, ObjectForm::ArrowIpc, Bytes::from(bytes)).await?;
            for (((object, page), seal, over), patch_page) in leaves_of.into_iter().zip(patch_pages) {
                pages.push(PatchedLeaf { object, seal, page, over, patch: patch.clone(), patch_page });
            }
        }
        let rebuilt = patch_metadata(metadata_bytes, site.trie.run_index.as_ref(), &blocks, memory)?;
        let name = PhysicalObjectName { database_id: Uuid::new_v4(), sequence: 0 };
        let stored = sealing.put_unit(&UnitName::new(ObjectKey::new(name.to_string())?)?, ObjectForm::Opaque, Bytes::from(rebuilt.bytes)).await?;
        let replacement = publication::File {
            metadata: Some(publication::PhysicalObject {
                sealed: stored.sealed_under(),
                name: Some(ObjectName { database_id: legacy_database_id(name.database_id), seq: name.sequence }.into()),
                sha256: Some(stored.sha256.to_vec()),
                length: Some(stored.length),
                version: None,
            }),
            run_index: rebuilt.run_index.map(Into::into),
            ..publication::File::default()
        };
        let record = Replacement { file: replacement, dropped: site.descriptor.artefacts.clone() }.encode()?;
        let record_key = patch_key(self.storage.domain.as_str(), issuer, position, PatchKind::Metadata)?;
        erase_ledger::put_unit(sealing, record_key.clone(), Bytes::from(record)).await?;
        let derived = derived_objects(site.descriptor)?.into_iter().filter(|(object, _)| object != site.metadata).collect();
        let metadata_seal = sealed_object(site.descriptor.metadata.as_ref())?.map(|(_, seal, _)| seal)
            .ok_or_else(|| corrupt("a patched file has no sealed metadata object"))?;
        let over = self.successors_over(site.metadata, metadata_seal, 0, site.follows).await?;
        Ok(WrittenPatch { pages, metadata: (site.metadata.clone(), metadata_seal, over), record: record_key, derived })
    }

    /// The successors page `page` of `object` holds now, read past every lease: what the swap that records a successor
    /// on it requires it still to hold. Refuses [`SUCCESSOR_MOVED`] where one is scoped to `follows`, since the view
    /// that chose this leaf would have followed it.
    async fn successors_over(&self, object: &ObjectKey, seal: UnitSeal, page: u32, follows: &[[u8; 16]]) -> Result<BTreeSet<Successor>> {
        let over: BTreeSet<Successor> = self.storage.units.keys().fresh_successors(object, seal, page).await?.into_iter().collect();
        if over.iter().any(|successor| follows.contains(&successor.scope)) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, SUCCESSOR_MOVED,
                format!("Page {page} of {object} gained a successor its reader follows since the erase read it")));
        }
        Ok(over)
    }
}

/// The page decoder of the Arrow file `key` names, `length` bytes long, read from its footer.
async fn footer_decoder(store: &dyn ObjectStore, key: &ObjectKey, length: u64) -> Result<rtdb_format::ipc::PageDecoder> {
    const TRAILER: u64 = 10;
    let end = length.checked_sub(TRAILER).ok_or_else(|| corrupt(format!("{key} is too short to be an Arrow file")))?;
    let trailer = store.get_range(key, end..length).await?;
    let footer_length = i32::from_le_bytes(trailer.get(..4).and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| corrupt("a short Arrow trailer"))?);
    let start = end.checked_sub(u64::try_from(footer_length).map_err(corrupt)?).ok_or_else(|| corrupt(format!("{key}'s footer outruns it")))?;
    let footer = store.get_range(key, start..end).await?;
    rtdb_format::ipc::PageDecoder::from_footer(&footer, start, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_metadata_patch_that_records_no_dropped_derived_files_is_refused() {
        #[derive(Serialize)]
        struct Format81 {
            file: Vec<u8>,
        }
        let file = publication::File { metadata: Some(publication::PhysicalObject::default()), ..publication::File::default() };
        let key = ObjectKey::new("data/test/patches/p/0000000000000001-x.meta").unwrap();
        let mut earlier = Vec::new();
        ciborium::into_writer(&Format81 { file: file.descriptor_body() }, &mut earlier).unwrap();
        assert!(Replacement::decode(&key, &earlier).is_err(), "a reader cannot tell which derived files such a patch dropped");

        let dropped = vec![publication::DerivedFile::default()];
        let current = Replacement { file, dropped: dropped.clone() }.encode().unwrap();
        assert_eq!(Replacement::decode(&key, &current).unwrap().dropped, dropped);
    }
}
