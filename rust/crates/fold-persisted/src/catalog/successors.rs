//! Read-only erase-patch successor resolution for catalog files and data pages.
//!
//! Every reader — serving heads, read followers, erase jobs, audits and workers — follows the same
//! metadata and page successor chains recorded in unit keyrings.

use std::{collections::BTreeMap, sync::Arc};

use async_lock::OnceCell;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_catalog::{FollowedFile, PatchedBy, Successors, proto::publication};
use rtdb_keys::{keyrings::{KeyringRead, Successor}, names::UnitSeal};
use rtdb_storage_encoding::{
    coord::Version,
    object::{ObjectName, published_object_key},
    ordered_hex::{parse_simple_uuid, parse_u64_hex16},
};
use rtdb_store::ObjectRead;
use rtdb_unit_contract::page_view::{PageView, PatchPage};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    catalog::roots::{FollowedSuccessors, SuccessorSource},
    history::DbHead,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod patch_w47_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

pub use patch_w47_step::PatchKind;

/// The most successors a read follows from one page. An erase adds one link, and folds a chain of half that length first,
/// so only a corrupt chain is longer.
pub const SUCCESSOR_CHAIN: usize = 64;

const METADATA_PATCH: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/erase-metadata-patch/v1\0");

fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::ERASURE_PATCH, error.to_string())
}

/// The file extension written for a stored patch of `kind`.
pub const fn patch_extension(kind: PatchKind) -> &'static str {
    patch_w47_step::extension(kind)
}

impl PatchKind {
    pub fn of(patch: &str) -> Result<Self> {
        patch.rsplit_once('.').and_then(|(_, suffix)| patch_w47_step::parse_extension(suffix))
            .ok_or_else(|| corrupt(format!("{patch} is no patch an erase writes")))
    }
}

/// The issuer and ledger position of the erase whose patch is `patch`.
pub fn condemned_by(patch: &str) -> Option<(Uuid, u64)> {
    let (_, rest) = patch.split_once("/patches/")?;
    let (issuer, name) = rest.split_once('/')?;
    let (position, _) = name.split_once('-')?;
    Some((parse_simple_uuid(issuer)?, parse_u64_hex16(position)?))
}

/// The erase whose patch a reader follows, as its masks name it. A patch that names none refuses the read, which could not
/// tell whether it holds the erase.
fn patching_erase(patch: &str) -> Result<([u8; 16], Version)> {
    let (issuer, position) = condemned_by(patch).ok_or_else(|| corrupt(format!("The patch {patch} names no erase")))?;
    Ok((*issuer.as_bytes(), Version(position)))
}

/// `object` as its key and seal, where it is sealed.
pub fn sealed_object(object: Option<&publication::PhysicalObject>) -> Result<Option<(ObjectKey, UnitSeal, u32)>> {
    let Some(object) = object else { return Ok(None) };
    let Some(sealed) = object.sealed.as_ref() else { return Ok(None) };
    let Some((name, seal)) = step::sealed_name(object.name.as_ref(), sealed.seal())
        .map_err(|()| corrupt("an object without a name"))? else { return Ok(None) };
    let name: ObjectName = name.clone().try_into()?;
    Ok(Some((ObjectKey::new(published_object_key(name)?)?, seal, sealed.page_count())))
}

/// A metadata patch as stored: the descriptor body of a file holding only the metadata object and run index that
/// replace the metadata a successor names it on, together with the exact Arrow page overlay whose page digests that
/// replacement's `PageDirectory` commits to.
#[derive(Serialize, Deserialize)]
struct MetadataPatch {
    file: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    overlay: Option<BTreeMap<u32, (String, u32)>>,
}

/// A metadata patch as read.
pub struct Replacement {
    /// The file holding only the replacing metadata object and run index.
    pub file: publication::File,
    /// When present, the exact base-page overlay whose patched pages match `file.metadata`'s `PageDirectory`.
    pub overlay: Option<BTreeMap<u32, PatchPage>>,
}

impl Replacement {
    pub fn decode(key: &ObjectKey, bytes: &[u8]) -> Result<Self> {
        let bytes = rtdb_storage_encoding::format_tag::body(METADATA_PATCH, bytes)
            .ok_or_else(|| corrupt(format!("The metadata patch {key} has another format version")))?;
        let MetadataPatch { file, overlay } = rtdb_storage_encoding::cbor_record::decode(bytes).map_err(corrupt)?;
        let file = publication::File::decode_descriptor_body(&file)?;
        if file.metadata.is_none() { return Err(corrupt(format!("{key} names no metadata object"))) }
        let overlay = overlay.map(|pages| {
            pages.into_iter().map(|(base_page, (patch, page))| {
                Ok((base_page, PatchPage { patch: ObjectKey::new(patch)?, page }))
            }).collect::<Result<BTreeMap<_, _>>>()
        }).transpose()?;
        Ok(Self { file, overlay })
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut record = METADATA_PATCH.to_vec();
        let overlay = self.overlay.as_ref().map(|pages| {
            pages.iter().map(|(&base_page, page)| (base_page, (page.patch.to_string(), page.page))).collect()
        });
        ciborium::into_writer(&MetadataPatch { file: self.file.descriptor_body(), overlay }, &mut record).map_err(corrupt)?;
        Ok(record)
    }

    pub fn overlay_keys(&self) -> impl Iterator<Item = &ObjectKey> {
        self.overlay.iter().flat_map(|pages| pages.values().map(|page| &page.patch))
    }
}

pub async fn read_metadata_patch(store: &UnitStore, successor: &Successor) -> Result<Replacement> {
    let key = ObjectKey::new(successor.patch.clone())?;
    if !patch_w47_step::metadata_patch(PatchKind::of(key.as_str())?) {
        return Err(corrupt(format!("{key} is no metadata patch")));
    }
    let bytes = store.read_object(&key, ObjectRead::Whole).await?;
    Replacement::decode(&key, bytes.as_ref())
}

/// Where a successor chain is read: a reader's lease or the key home behind it, either of which may be the secondary's
/// copy, or the key home's primary alone.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ChainRead {
    Serving(KeyringRead),
    Primary,
}

/// The successors one database follows: those scoped to it, to any of its ancestors, or to a lost database id's
/// successor it descends from through a declared loss, nearest first. It serves reads; the erase job, its audit and
/// a worker's rewrite read through [`PrimarySuccessors`].
pub struct LineageSuccessors {
    store: Arc<UnitStore>,
    units: UnitStore,
    database: Uuid,
    ancestors: Vec<Uuid>,
    /// The reading database, then its lineage chain through losses, read from the declared losses on first follow.
    lineage: OnceCell<Vec<[u8; 16]>>,
    read: ChainRead,
}

/// [`LineageSuccessors`] with every keyring on the chain read from the key home's primary: what decides which leaf a
/// patch replaces, what the audit finds replaced, and what a rewrite copies. While the primary is unreachable it
/// refuses instead of following the secondary's chain, which may stop short of a successor already recorded.
#[derive(Debug)]
pub struct PrimarySuccessors(LineageSuccessors);

impl PrimarySuccessors {
    /// The successors `database` follows through `chain`, its lineage chain through losses as already resolved.
    pub fn resolved(store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Self {
        Self(LineageSuccessors {
            store,
            units,
            database,
            ancestors: chain.to_vec(),
            lineage: OnceCell::from(follows(database, chain)),
            read: ChainRead::Primary,
        })
    }

    pub fn store(&self) -> &Arc<UnitStore> { &self.0.store }

    pub fn units(&self) -> &UnitStore { &self.0.units }

    /// The successor the database follows on page `page` of `object`.
    pub async fn successor(&self, object: &ObjectKey, seal: UnitSeal, page: u32) -> Result<Option<Successor>> {
        self.0.successor(object, seal, page, ChainRead::Primary).await
    }

    /// Each page of `object` the database reads from a patch, with the patch page it reads in its place.
    pub async fn overlay(&self, object: &ObjectKey, seal: UnitSeal, pages: u32) -> Result<BTreeMap<u32, PatchPage>> {
        self.0.overlay(object, seal, pages, ChainRead::Primary).await
    }
}

impl LineageSuccessors {
    /// The successors `database` follows, whose ancestors `meta`, its fold metadata, records: a pre-loss sibling fork
    /// of a lost database follows the successors its declared successor's erases scope to it.
    pub fn of(store: Arc<UnitStore>, units: UnitStore, database: Uuid, meta: &DbHead) -> Self {
        let ancestors = meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let read = if rtdb_buggify::buggify!("erasure.pass.force_fresh_lineage_read", 150_000) {
            KeyringRead::Fresh
        } else {
            KeyringRead::Leased
        };
        Self { store, units, database, ancestors, lineage: OnceCell::new(), read: ChainRead::Serving(read) }
    }

    async fn lineage(&self) -> Result<&[[u8; 16]]> {
        self.lineage.get_or_try_init(|| async {
            let seeds = std::iter::once(self.database).chain(self.ancestors.iter().copied());
            let lost = rtdb_unit_store::lineage::loss_links(self.store.as_ref(), seeds).await?;
            let chain = rtdb_unit_store::lineage::through_losses(self.database, self.ancestors.clone(), &lost);
            Ok::<_, Anomaly>(std::iter::once(self.database).chain(chain).map(|db| *db.as_bytes()).collect())
        }).await.map(Vec::as_slice)
    }

    /// `found`, a read of `object`'s keyring. Collection punctures what it deletes, so a reader still on a
    /// collected root meets the puncture first; the object's absence is what lets that read restart. The provider tells
    /// it, since a copy on this node outlives the object.
    async fn leased<T>(&self, object: &ObjectKey, found: rtdb_unit_contract::error::Result<T>) -> Result<T> {
        match found {
            Err(punctured @ rtdb_unit_contract::error::Error::KeyPunctured { .. }) => {
                let missing = match self.store.head_fresh(object).await {
                    Err(error @ rtdb_unit_contract::error::Error::MissingObject(_)) => Some(error),
                    _ => None,
                };
                Err(step::puncture_error(punctured, missing).into())
            }
            found => Ok(found?),
        }
    }

    /// The successor the reading database follows on page `page` of `object`.
    async fn successor(&self, object: &ObjectKey, seal: UnitSeal, page: u32, read: ChainRead) -> Result<Option<Successor>> {
        let lineage = self.lineage().await?;
        let found = match read {
            ChainRead::Serving(read) => self.units.keys().successor(object, seal, page, lineage, read).await,
            ChainRead::Primary => self.units.keys().primary_keyring(object, seal).await
                .map(|keyring| keyring.successor_for(page, lineage).cloned()),
        };
        self.leased(object, found).await
    }

    /// The first successor the reading database follows on each page of `object` that has one.
    async fn page_successors(&self, object: &ObjectKey, seal: UnitSeal, pages: u32, read: ChainRead) -> Result<BTreeMap<u32, Successor>> {
        let lineage = self.lineage().await?;
        let found = match read {
            ChainRead::Serving(read) => self.units.keys().page_successors(object, seal, pages, lineage, read).await,
            ChainRead::Primary => self.units.keys().primary_keyring(object, seal).await
                .map(|keyring| keyring.page_successors(pages, lineage)),
        };
        self.leased(object, found).await
    }

    /// Each page of `object` the reading database reads from a patch, with the patch page it reads in its place:
    /// the page its successor names, followed through every successor recorded on that patch page in turn.
    async fn overlay(&self, object: &ObjectKey, seal: UnitSeal, pages: u32, read: ChainRead) -> Result<BTreeMap<u32, PatchPage>> {
        let mut seals: BTreeMap<ObjectKey, UnitSeal> = BTreeMap::new();
        let mut overlay = BTreeMap::new();
        for (page, successor) in self.page_successors(object, seal, pages, read).await? {
            let mut at = patch_page(&successor)?;
            for link in 0.. {
                if step::successor_hop_exhausted(link, SUCCESSOR_CHAIN) {
                    return Err(corrupt(format!("Page {page} of {object} links more than {SUCCESSOR_CHAIN} successors")));
                }
                let seal = match seals.get(&at.patch).copied() {
                    Some(seal) => seal,
                    None => {
                        let seal = self.units.seal_of(&at.patch).await?;
                        seals.insert(at.patch.clone(), seal);
                        seal
                    }
                };
                match self.successor(&at.patch, seal, at.page, read).await? {
                    Some(next) => at = patch_page(&next)?,
                    None => break,
                }
            }
            overlay.insert(page, at);
        }
        Ok(overlay)
    }

    fn chain_too_long(file: &publication::File) -> Anomaly {
        corrupt(format!("{} links more than {SUCCESSOR_CHAIN} successors", file.trie_key.as_deref().unwrap_or("a file")))
    }

    fn replace_metadata(replaced: &mut publication::File, patch: publication::File) {
        (replaced.cold_unit, replaced.pair_sha256, replaced.dir_commitment) = step::data_binding(
            patch.data.is_some(), replaced.cold_unit.take(), replaced.pair_sha256.take(), replaced.dir_commitment.take(),
        );
        replaced.data = step::replacement_data(replaced.data.take(), patch.data);
        replaced.metadata = patch.metadata;
        replaced.run_index = patch.run_index;
        // The patch carries the file's whole index section set, each section an erased version's entries reached
        // rewritten without them.
        replaced.sections = patch.sections;
        replaced.unit_set = None;
        replaced.unit_count = None;
        replaced.index_backfills.clear();
    }

    fn retain_artefacts(replaced: &mut publication::File, key: &ObjectKey) {
        let view = rtdb_format_keys::derived::OwnerView::Patched { metadata_key: key.to_string() };
        replaced.artefacts.retain(|artefact| {
            step::keep_artefact(artefact.metadata.as_ref().map(|record| record.typed_owner_view() == view))
        });
    }

    /// `file` through every successor it has here, with the erases whose patches the walk met, or `None` where it has none.
    async fn follow_with(&self, file: &Arc<publication::File>, read: ChainRead) -> Result<Option<FollowedFile>> {
        let mut followed: Option<publication::File> = None;
        let mut patched_by = PatchedBy::new();
        let mut patch_overlay: Option<BTreeMap<u32, PatchPage>> = None;
        let mut metadata = sealed_object(file.metadata.as_ref())?;
        let mut links = 0;
        while let Some((key, seal, _)) = metadata.as_ref() {
            let Some(successor) = self.successor(key, *seal, 0, read).await? else { break };
            links += 1;
            if step::successor_chain_exceeded(links, SUCCESSOR_CHAIN) {
                return Err(Self::chain_too_long(file));
            }
            patched_by.insert(patching_erase(&successor.patch)?);
            let patch = read_metadata_patch(self.store.as_ref(), &successor).await?;
            patch_overlay = step::overlay_after(patch_overlay, patch.overlay, patch.file.data.is_some());
            let replaced = followed.get_or_insert_with(|| file.as_ref().clone());
            Self::replace_metadata(replaced, patch.file);
            metadata = sealed_object(replaced.metadata.as_ref())?;
            if metadata.is_none() { return Err(corrupt(format!("{} names an unsealed metadata object", successor.patch))) }
        }
        if let Some(replaced) = &mut followed {
            let (key, _, _) = metadata.ok_or_else(|| corrupt("A followed metadata view has no final object"))?;
            Self::retain_artefacts(replaced, &key);
        }
        self.follow_data(file, read, &mut followed, patch_overlay, &mut patched_by).await?;
        Ok(followed.map(|file| FollowedFile { file: Arc::new(file), patched_by }))
    }

    async fn follow_data(
        &self, file: &Arc<publication::File>, read: ChainRead, followed: &mut Option<publication::File>,
        patch_overlay: Option<BTreeMap<u32, PatchPage>>, patched_by: &mut PatchedBy,
    ) -> Result<()> {
        let current = followed.as_ref().unwrap_or(file.as_ref());
        if let Some((key, seal, pages)) = sealed_object(current.data.as_ref())? {
            let overlay = match patch_overlay {
                Some(overlay) => overlay,
                None => self.overlay(&key, seal, pages, read).await?,
            };
            if step::attach_overlay(overlay.len()) {
                for page in overlay.values() { patched_by.insert(patching_erase(page.patch.as_str())?); }
                let view = PageView::new(key, overlay)?;
                let replaced = followed.get_or_insert_with(|| file.as_ref().clone());
                let sealed = replaced.data.as_mut().and_then(|data| data.sealed.as_mut()).ok_or_else(|| corrupt("a patched data object is unsealed"))?;
                sealed.overlay = Some(rtdb_catalog::page_overlay(&view));
            }
        }
        Ok(())
    }
}

/// The scopes `database` follows a successor of, nearest first: itself, then `chain`, its lineage chain through losses.
pub fn follows(database: Uuid, chain: &[Uuid]) -> Vec<[u8; 16]> {
    std::iter::once(database).chain(chain.iter().copied()).map(|db| *db.as_bytes()).collect()
}

/// The patch page `successor` names, refusing one that names no page patch.
fn patch_page(successor: &Successor) -> Result<PatchPage> {
    let patch = ObjectKey::new(successor.patch.clone())?;
    if !patch_w47_step::page_patch(PatchKind::of(patch.as_str())?) {
        return Err(corrupt(format!("A data page's successor names {patch}, no page patch")));
    }
    Ok(PatchPage { patch, page: successor.page })
}

/// The successors one database's heads follow, whichever fold metadata they are at.
pub struct LineageScope {
    store: Arc<UnitStore>,
    units: UnitStore,
    database: Uuid,
}

impl LineageScope {
    pub fn new(store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Self {
        Self { store, units, database }
    }
}

impl FollowedSuccessors for LineageScope {
    fn of(&self, meta: &DbHead) -> Arc<dyn Successors> {
        Arc::new(LineageSuccessors::of(Arc::clone(&self.store), self.units.clone(), self.database, meta))
    }
}

impl std::fmt::Debug for LineageSuccessors {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("LineageSuccessors").field("database", &self.database).field("ancestors", &self.ancestors).finish()
    }
}

#[async_trait::async_trait]
impl Successors for LineageSuccessors {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<FollowedFile> {
        let followed = self.follow_with(file, self.read).await?;
        // A file's metadata object and data object may sit on different keyrings or expire across
        // lease boundaries; once leased reads observe any metadata or page successor, re-resolve
        // both chains fresh so a stale leased keyring never pairs a patched PageDirectory with
        // unpatched data pages (or vice versa).
        let resolved = if step::should_reread_fresh(followed.is_some(), self.read == ChainRead::Serving(KeyringRead::Leased)) {
            self.follow_with(file, ChainRead::Serving(KeyringRead::Fresh)).await?
        } else {
            followed
        };
        Ok(resolved.unwrap_or_else(|| FollowedFile::unpatched(file)))
    }
}

#[async_trait::async_trait]
impl Successors for PrimarySuccessors {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<FollowedFile> {
        self.0.follow(file).await
    }
}

/// Read-only [`SuccessorSource`] backed directly by [`LineageScope`] and [`PrimarySuccessors`], without any erasure executor.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReadOnlySuccessors;

impl SuccessorSource for ReadOnlySuccessors {
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        Arc::new(LineageScope::new(store, units, database))
    }

    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        Arc::new(PrimarySuccessors::resolved(store, units, database, chain))
    }
}
