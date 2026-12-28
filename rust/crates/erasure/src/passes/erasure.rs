//! The erase job (IDEAL §6.2 steps 2–5): for each erase in a database's ledger, the issuer's pool nodes patch every
//! page a version at or below the erase's `t_e` reached, in the issuer and in every descendant, and puncture what no
//! database outside the issuer's subtree still reads. No database wakes: the job reads roots, catalogs and keyrings,
//! and writes only objects and keyrings under the domain.
//!
//! A reached page is re-encoded with each erased version replaced by an erase slot, at its original's length, into a
//! page patch; a successor scoped to the issuer names that patch page on the page it replaces, which is punctured. The
//! file's metadata, rebuilt over the patched pages without its column sketches, is published under a fresh name and
//! named by a successor on the first page of the metadata it replaces, which with the file's derived files is punctured
//! whole. The issuer and its descendants read the file through [`LineageSuccessors`], every other database reads it as
//! stored, and every page no erase reached reads as stored for all of them.

mod answers;
pub(crate) use crate::asked_step;
pub(crate) mod audit;
mod content;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadline;
mod ended_issuer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure_w51_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod extent;
mod fold;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame_bound;
pub(crate) mod expiry_names;
pub(crate) mod frames;
pub(crate) mod holders;
pub(crate) mod images;
pub(crate) use crate::joins;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod line_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_due;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod named_rows;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pass_state;
pub(crate) mod patch;
pub(crate) mod plan;
mod posting_wait;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retained;
mod retractions;
pub(crate) use crate::searched_step;
mod swap;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod taken_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unseen;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(in crate::passes) mod upload_claim;
pub(in crate::passes) mod walks;

use rtdb_reclaim_ledger::deadline::RetirementClock;
use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_catalog::proto::publication;
use rtdb_storage_encoding::object::published_object_key;
use rtdb_storage_encoding::ordered_hex::{parse_simple_uuid, parse_u64_hex16};
use rtdb_catalog::CatalogTrie;
use rtdb_catalog::{FollowedFile, PatchedBy, Successors};
use rtdb_blob::{Walked, key::ObjectKey};
use rtdb_unit_store::{recovery_point::{Reached, Recorded}, scoped_path::ScopedObjectPath, unit_store::UnitStore};
use rtdb_unit_store::page_view::{PageView, PatchPage};
use rtdb_keys::keyrings::{KeyringRead, PublicationKeys, Successor};
use rtdb_reclaim_ledger::collection::{Claim, CollectionRecords};
use rtdb_unit_store::retirement::RetirementState;
use {rtdb_storage_encoding::coord::Version, rtdb_value::{error::{Anomaly, Kind, Result}, timestamp::Timestamp}, rtdb_storage_encoding::object::ObjectName, rtdb_keys::names::UnitSeal};
use rtdb_reclaim_ledger::deadline::Verdict;
use uuid::Uuid;

use self::audit::{AuditRecord, EraseAudit, ErasureAudit, record_coverage};
use self::erasure_w29_step::Unreceipted;
use self::patch::{PatchKind, read_metadata_patch};
use self::plan::{ErasePlan, Erased, family};
use self::swap::EraseSwap;
use super::collector::Collector;
use crate::storage::ErasureStorage;
use rtdb_erase_ledger::erase_ledger;

/// The most successors a read follows from one page. An erase adds one link, and folds a chain of half that length first
/// ([`fold`]), so only a corrupt chain is longer.
const SUCCESSOR_CHAIN: usize = 64;

fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::ERASURE_PATCH, error.to_string())
}

/// The issuer and ledger position of the erase whose patch is `patch`.
pub(crate) fn condemned_by(patch: &str) -> Option<(Uuid, u64)> {
    let (_, rest) = patch.split_once("/patches/")?;
    let (issuer, name) = rest.split_once('/')?;
    let (position, _) = name.split_once('-')?;
    Some((parse_simple_uuid(issuer)?, parse_u64_hex16(position)?))
}

/// The earliest `erase_by` of the erases that condemned `file`, a sealed object: those whose successors any of its
/// pages names in its keyring, as the key home's primary holds it. `None` for an object no erase patched.
pub(crate) async fn condemned_until(store: &UnitStore, units: &UnitStore, domain: &str, file: &ObjectKey) -> Result<Option<Timestamp>> {
    let header = units.header_of(file).await?;
    let mut until = None;
    for (_, successor) in units.keys().primary_keyring(file, header.seal).await?.object_successors(header.page_count()) {
        let Some((issuer, position)) = condemned_by(&successor.patch) else { continue };
        let erase_by = erase_ledger::entry(store, domain, issuer, position).await?.erase_by;
        until = Some(until.map_or(erase_by, |until: Timestamp| until.min(erase_by)));
    }
    Ok(until)
}

/// The erase whose patch a reader follows, as its masks name it. A patch that names none refuses the read, which could not
/// tell whether it holds the erase.
fn patching_erase(patch: &str) -> Result<([u8; 16], Version)> {
    let (issuer, position) = condemned_by(patch).ok_or_else(|| corrupt(format!("The patch {patch} names no erase")))?;
    Ok((*issuer.as_bytes(), Version(position)))
}

/// Every prefix `issuer`'s patches live under in `domain`.
pub(crate) fn patch_prefix(domain: &str, issuer: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::new(format!("data/{domain}/patches"), issuer)?)
}

/// `object` as its key and seal, where it is sealed.
fn sealed_object(object: Option<&publication::PhysicalObject>) -> Result<Option<(ObjectKey, UnitSeal, u32)>> {
    let Some(object) = object else { return Ok(None) };
    let Some(sealed) = object.sealed.as_ref() else { return Ok(None) };
    let Some(seal) = sealed.seal() else { return Ok(None) };
    let name: ObjectName = object.name.clone().ok_or_else(|| corrupt("an object without a name"))?.try_into()?;
    Ok(Some((ObjectKey::new(published_object_key(name)?)?, seal, sealed.page_count())))
}

/// The data object of `file` an erase or its audit reaches, as its key, seal and page count; `None` for a file with no
/// data object. A data object stored unsealed refuses and raises [`ErasureIncident::Unsealed`].
pub fn data_object(file: &publication::File, incidents: &dyn rtdb_observe::IncidentSink) -> Result<Option<(ObjectKey, UnitSeal, u32)>> {
    let Some(data) = &file.data else { return Ok(None) };
    match sealed_object(Some(data))? {
        Some(sealed) => Ok(Some(sealed)),
        None => Err(unsealed(data, incidents)),
    }
}

/// The refusal of an erase or audit that reaches `object` stored unsealed: no puncture can make it unreadable, so the
/// erase cannot complete. Raised as [`ErasureIncident::Unsealed`].
fn unsealed(object: &publication::PhysicalObject, incidents: &dyn rtdb_observe::IncidentSink) -> Anomaly {
    let object = object.name.clone().and_then(|name| ObjectName::try_from(name).ok())
        .and_then(|name| published_object_key(name).ok()).unwrap_or_else(|| "an unnamed object".to_owned());
    let incident = ErasureIncident::Unsealed { object };
    incident.raise(incidents);
    ErasureIncident::failure(&[incident])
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
pub(crate) struct LineageSuccessors {
    store: Arc<UnitStore>,
    units: UnitStore,
    database: Uuid,
    ancestors: Vec<Uuid>,
    /// The reading database, then its lineage chain through losses, read from the declared losses on first follow.
    lineage: tokio::sync::OnceCell<Vec<[u8; 16]>>,
    read: ChainRead,
}

/// [`LineageSuccessors`] with every keyring on the chain read from the key home's primary: what decides which leaf a
/// patch replaces, what the audit finds replaced, and what a rewrite copies. While the primary is unreachable it
/// refuses instead of following the secondary's chain, which may stop short of a successor already recorded.
#[derive(Debug)]
pub(crate) struct PrimarySuccessors(LineageSuccessors);

impl PrimarySuccessors {
    /// The successors `database` follows through `chain`, its lineage chain through losses as already resolved.
    pub(crate) fn resolved(store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Self {
        Self(LineageSuccessors {
            store, units, database, ancestors: chain.to_vec(), lineage: tokio::sync::OnceCell::new_with(Some(follows(database, chain))),
            read: ChainRead::Primary,
        })
    }

    /// The successor the database follows on page `page` of `object`.
    async fn successor(&self, object: &ObjectKey, seal: UnitSeal, page: u32) -> Result<Option<Successor>> {
        self.0.successor(object, seal, page, ChainRead::Primary).await
    }

    /// Each page of `object` the database reads from a patch, with the patch page it reads in its place.
    async fn overlay(&self, object: &ObjectKey, seal: UnitSeal, pages: u32) -> Result<BTreeMap<u32, PatchPage>> {
        self.0.overlay(object, seal, pages, ChainRead::Primary).await
    }
}

impl LineageSuccessors {
    /// The successors `database` follows, whose ancestors `meta`, its fold metadata, records: a pre-loss sibling fork
    /// of a lost database follows the successors its declared successor's erases scope to it.
    pub(crate) fn of(store: Arc<UnitStore>, units: UnitStore, database: Uuid, meta: &rtdb_fold_persisted::history::DbHead) -> Self {
        let ancestors = meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let read = if rtdb_buggify::buggify!("erasure.pass.force_fresh_lineage_read", 150_000) {
            KeyringRead::Fresh
        } else {
            KeyringRead::Leased
        };
        Self { store, units, database, ancestors, lineage: tokio::sync::OnceCell::new(), read: ChainRead::Serving(read) }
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
    async fn leased<T>(&self, object: &ObjectKey, found: rtdb_blob::error::Result<T>) -> Result<T> {
        match found {
            Err(punctured @ rtdb_blob::error::Error::KeyPunctured { .. }) => match self.store.head_fresh(object).await {
                Err(missing @ rtdb_blob::error::Error::MissingObject(_)) => Err(missing.into()),
                _ => Err(punctured.into()),
            },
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
                if erasure_step::successor_hop_exhausted(link, SUCCESSOR_CHAIN) {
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
        if let Some(data) = patch.data {
            replaced.data = Some(data);
            replaced.cold_unit = None;
            replaced.pair_sha256 = None;
            replaced.dir_commitment = None;
        }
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
            artefact.metadata.as_ref().is_some_and(|record| record.typed_owner_view() == view)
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
            if erasure_step::successor_chain_exceeded(links, SUCCESSOR_CHAIN) {
                return Err(Self::chain_too_long(file));
            }
            patched_by.insert(patching_erase(&successor.patch)?);
            let patch = read_metadata_patch(self.store.as_ref(), &successor).await?;
            patch_overlay = erasure_step::overlay_after(patch_overlay, patch.overlay, patch.file.data.is_some());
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
            if erasure_step::attach_overlay(overlay.len()) {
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
fn follows(database: Uuid, chain: &[Uuid]) -> Vec<[u8; 16]> {
    std::iter::once(database).chain(chain.iter().copied()).map(|db| *db.as_bytes()).collect()
}

/// The patch page `successor` names, refusing one that names no page patch.
fn patch_page(successor: &Successor) -> Result<PatchPage> {
    let patch = ObjectKey::new(successor.patch.clone())?;
    if PatchKind::of(patch.as_str())? != PatchKind::Pages {
        return Err(corrupt(format!("A data page's successor names {patch}, no page patch")));
    }
    Ok(PatchPage { patch, page: successor.page })
}

/// The successors one database's heads follow, whichever fold metadata they are at.
pub(crate) struct LineageScope {
    store: Arc<UnitStore>,
    units: UnitStore,
    database: Uuid,
}

impl LineageScope {
    pub(crate) fn new(store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Self {
        Self { store, units, database }
    }
}

impl rtdb_fold_persisted::catalog::roots::FollowedSuccessors for LineageScope {
    fn of(&self, meta: &rtdb_fold_persisted::history::DbHead) -> Arc<dyn Successors> {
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
        let resolved = if erasure_step::should_reread_fresh(followed.is_some(), self.read == ChainRead::Serving(KeyringRead::Leased)) {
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

/// The databases an erase of `issuer` can patch files of.
pub(crate) async fn erase_scope(storage: &ErasureStorage, issuer: Uuid) -> Result<Vec<Uuid>> {
    ErasePlan::over(storage).scope(issuer).await
}

/// Every object a successor of `file` keeps reachable, including successive replacements, as the key home's primary
/// records them. An object that a whole walk omits is one collection may delete.
pub(crate) async fn successor_objects(
    store: &UnitStore, units: &UnitStore, file: &publication::File,
) -> Result<Walked<Vec<Reached>, Anomaly>> {
    let objects: Vec<ObjectKey> = [file.data.as_ref(), file.metadata.as_ref()].into_iter()
        .map(sealed_object).filter_map(Result::transpose).map(|object| object.map(|(key, _, _)| key)).collect::<Result<_>>()?;
    let count = objects.len();
    Ok(follow_successors(store, units, objects, SuccessorWalk::Reach).await?.map(|mut walk| {
        walk.objects.split_off(count).into_iter().map(|key| {
            let recorded = walk.recorded.get(&key).copied().unwrap_or(Recorded::SealAlone);
            Reached { key, recorded }
        }).collect()
    }))
}

/// `keys` and every patch and replacement they lead to, as the key home's primary records them, for a settlement that
/// ends once none of them is stored. `claims` are the uploads of the database that ends, and `seals` what its records say that
/// the objects are sealed under, for one that the store lost.
pub(crate) async fn retirement_successors(
    store: &UnitStore, units: &UnitStore, keys: Vec<ObjectKey>, claims: &Claims, seals: &BTreeMap<ObjectKey, UnitSeal>,
) -> Result<Walked<Replaced, Anomaly>> {
    follow_successors(store, units, keys, SuccessorWalk::Disposal { claims, seals }).await
}

type Claims = BTreeMap<ObjectKey, Vec<Claim>>;

/// The objects one walk named.
#[derive(Default)]
pub(crate) struct Replaced {
    /// The objects the walk began at, then what they lead to.
    pub(crate) objects: Vec<ObjectKey>,
    /// Each link: an object, then the patch or replacement that it names.
    pub(crate) links: Vec<(ObjectKey, ObjectKey)>,
    /// The objects that the walk could not look behind: each is gone or damaged. A walk is gapped exactly when there is one.
    pub(crate) unfollowed: Vec<ObjectKey>,
    /// What a replacing descriptor records of its objects. The keyring that names a patch records nothing of its bytes.
    pub(crate) recorded: BTreeMap<ObjectKey, Recorded>,
}

#[derive(Clone, Copy)]
pub(crate) enum SuccessorWalk<'a> {
    /// What keeps an object. Every object that is gone leaves a gap. A damaged one refuses the walk, because its replacements
    /// are live and nothing else names them.
    Reach,
    /// What still has to go. An object that collection removed leaves none, because collection closes an original only
    /// once no replacement of it waits. A damaged object leaves a gap, so it holds only the objects that lead to it.
    Disposal { claims: &'a Claims, seals: &'a BTreeMap<ObjectKey, UnitSeal> },
}

impl SuccessorWalk<'_> {
    /// Whether nothing is owed behind `key`, which is gone. Only the permanent record of its removal says so, or the
    /// claim of an upload that may never have arrived: no root named that object, so no erase replaced it.
    async fn accounts_for(self, store: &UnitStore, key: &ObjectKey) -> Result<bool> {
        let Self::Disposal { claims, .. } = self else { return Ok(false) };
        let claimed = claims.contains_key(key);
        let began = if claimed { false } else { removal_began(store, key).await? };
        Ok(erasure_step::disposal_walk_accounts_for(true, claimed, began))
    }

    /// What a record says that `key` is sealed under. The keyring names what replaced `key`, also where its bytes are lost.
    fn recorded_seal(self, key: &ObjectKey) -> Option<UnitSeal> {
        match self {
            Self::Disposal { seals, .. } => seals.get(key).copied(),
            Self::Reach => None,
        }
    }

    /// Whether the walk goes on past an object that is stored and does not decode.
    fn passes_damage(self) -> bool { matches!(self, Self::Disposal { .. }) }

    /// Whether nothing is owed behind `key`, whose bytes or key are gone. An upload claim says nothing here: the
    /// keyring of another object names `key`, so it did arrive.
    async fn removed(self, store: &UnitStore, key: &ObjectKey) -> Result<bool> {
        let is_disposal = matches!(self, Self::Disposal { .. });
        let began = if is_disposal { removal_began(store, key).await? } else { false };
        Ok(erasure_step::disposal_walk_removed(is_disposal, began))
    }
}

/// Whether collection closed `key` for its removal. The answer never changes back.
pub(crate) async fn removal_began(store: &UnitStore, key: &ObjectKey) -> Result<bool> {
    let state = store.retirement_state(key).await?;
    Ok(erasure_step::removal_state_began(
        matches!(state, RetirementState::Owed),
        matches!(state, RetirementState::Settled),
    ))
}

/// Walks every link from `keys` as the key home's primary records it, and says whether it followed all of them. What a
/// whole walk omits is taken for unreachable, so no answer of the secondary enters it: an erase whose follow failed is
/// in the primary alone, and the patch it names is live. While the primary is unreachable the walk refuses
/// `rtdb.storage/key-home-busy` and its caller deletes nothing; the timer that fired the pass keeps it owed, backs off,
/// escalates, and finishes it once the primary answers.
async fn follow_successors(
    store: &UnitStore, units: &UnitStore, keys: Vec<ObjectKey>, scope: SuccessorWalk<'_>,
) -> Result<Walked<Replaced, Anomaly>> {
    let mut walk = SuccessorInventory {
        seen: keys.iter().cloned().collect(),
        reached: Replaced { objects: keys.clone(), ..Replaced::default() },
        pending: keys,
        gap: None,
    };
    while let Some(key) = walk.pending.pop() {
        if !rtdb_unit_store::unit_name::is_unit(&key) { continue; }
        let Some((seal, pages)) = walk.header(store, units, scope, &key).await? else { continue };
        let Some(ring) = walk.primary(store, units, scope, &key, seal).await? else { continue };
        for (_, successor) in ring.object_successors(pages) {
            walk.follow_patch(store, scope, &key, successor).await?;
        }
    }
    Ok(Walked::new(walk.reached, walk.gap))
}

/// The first gap and every edge survive deduplication of the objects still to visit.
struct SuccessorInventory {
    seen: BTreeSet<ObjectKey>,
    reached: Replaced,
    pending: Vec<ObjectKey>,
    gap: Option<Anomaly>,
}

impl SuccessorInventory {
    fn missed(&mut self, key: &ObjectKey, error: Anomaly) {
        self.gap.get_or_insert(error);
        self.reached.unfollowed.push(key.clone());
    }

    async fn header(
        &mut self, store: &UnitStore, units: &UnitStore, scope: SuccessorWalk<'_>, key: &ObjectKey,
    ) -> Result<Option<(UnitSeal, u32)>> {
        match units.header_of(key).await {
            Ok(header) => Ok(Some((header.seal, header.page_count()))),
            Err(missing @ rtdb_blob::error::Error::MissingObject(_)) => {
                if scope.accounts_for(store, key).await? { return Ok(None); }
                let Some(seal) = scope.recorded_seal(key) else {
                    self.missed(key, missing.into());
                    return Ok(None);
                };
                // Without a header ask for every possible page.
                Ok(Some((seal, 1 << rtdb_keys::keyrings::PAGE_BITS)))
            }
            Err(damaged @ (rtdb_blob::error::Error::CorruptUnit { .. } | rtdb_blob::error::Error::InvalidRange { .. })) if scope.passes_damage() => {
                self.missed(key, damaged.into());
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn primary(
        &mut self, store: &UnitStore, units: &UnitStore, scope: SuccessorWalk<'_>, key: &ObjectKey, seal: UnitSeal,
    ) -> Result<Option<rtdb_keys::keyrings::PrimaryKeyring>> {
        match units.keys().primary_keyring(key, seal).await {
            Err(missing @ rtdb_blob::error::Error::UnitKeyMissing { .. }) => {
                if !scope.removed(store, key).await? { self.missed(key, missing.into()); }
                Ok(None)
            }
            result => Ok(Some(result?)),
        }
    }

    fn link(&mut self, from: &ObjectKey, to: &ObjectKey) -> bool {
        self.reached.links.push((from.clone(), to.clone()));
        if !self.seen.insert(to.clone()) { return false; }
        self.reached.objects.push(to.clone());
        true
    }

    async fn follow_patch(
        &mut self, store: &UnitStore, scope: SuccessorWalk<'_>, key: &ObjectKey, successor: Successor,
    ) -> Result<()> {
        let patch = ObjectKey::new(successor.patch.clone())?;
        if !self.link(key, &patch) { return Ok(()); }
        match PatchKind::of(patch.as_str())? {
            PatchKind::Pages => self.pending.push(patch),
            PatchKind::Metadata => {
                if let Some(replacement) = self.metadata(store, scope, &patch, &successor).await? {
                    self.enqueue_replacements(&patch, replacement)?;
                }
            }
        }
        Ok(())
    }

    async fn metadata(
        &mut self, store: &UnitStore, scope: SuccessorWalk<'_>, patch: &ObjectKey, successor: &Successor,
    ) -> Result<Option<patch::Replacement>> {
        match read_metadata_patch(store, successor).await {
            Err(error) if erasure_step::patch_lost(
                error.is(&rtdb_blob::error::MISSING_OBJECT.kind), error.has_detail(public::KEY_LOST),
                error.is(&rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::KeyMissing)),
            ) => {
                if !scope.removed(store, patch).await? { self.missed(patch, error); }
                Ok(None)
            }
            Err(damaged) if erasure_step::skip_damaged_patch(scope.passes_damage(), damaged.has_detail(public::CORRUPT_OBJECT)) => {
                self.missed(patch, damaged);
                Ok(None)
            }
            result => result.map(Some),
        }
    }

    fn enqueue_replacements(&mut self, patch: &ObjectKey, replacement: patch::Replacement) -> Result<()> {
        for object in replacement.file.recorded_objects() {
            let Reached { key, recorded } = object?;
            self.reached.recorded.insert(key.clone(), recorded);
            if self.link(patch, &key) { self.pending.push(key); }
        }
        for key in replacement.overlay_keys() {
            if self.link(patch, key) { self.pending.push(key.clone()); }
        }
        Ok(())
    }
}

/// What an erase job did for one erase.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseOutcome {
    /// The databases whose roots it walked: the issuer and every descendant with a root.
    pub reached: BTreeSet<Uuid>,
    /// The files it patched.
    pub patched: usize,
    /// The objects it punctured.
    pub punctured: usize,
    /// The sketch pages of an erased table it punctured.
    pub sketch_pages: usize,
    /// The index sections it rewrote without the erased versions' entries.
    pub index_sections: usize,
    /// When the punctures landed, where that was after `erase_by − rate-adjusted key lease`.
    pub late: Option<Timestamp>,
    /// What the audit after the pass found, where the pass reached a database.
    pub audit: Option<EraseAudit>,
    /// The issuer has no root at or past the erase yet that an audit read by unit. The erase is neither passed nor failed: the
    /// work of the pass counts, and a pass over the next root has to follow.
    pub unsearched: bool,
    /// The members that have not resolved the erase, which its unit postings wait for. The rows are rewritten, and the pass is not
    /// finished: it recorded no coverage, and one after the last resolution takes the postings.
    pub awaited: BTreeSet<Uuid>,
    /// The files it refused to patch, by data object: the reached pages of each punctured with no successor, whose rows
    /// a patch cannot read.
    pub lost: BTreeMap<ObjectKey, BTreeSet<u32>>,
}

/// Scheduling outcome only. Neither a timer nor a closed swap is a retirement certificate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArchiveVisit {
    /// The ledger entry has retired, the receipt was given up, or disposal has settled past its lease.
    Done,
    /// Missing evidence or a live hold. Keep this generation's successor.
    Pending,
    /// The current archived cohort passed every review. Ordered removal remains separate.
    Reviewed,
}

/// A live fork must replace inherited files condemned by this erase before `due`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RewriteCondemned {
    pub issuer: Uuid,
    pub position: u64,
    pub reader: Uuid,
    pub due: Timestamp,
}

#[async_trait::async_trait]
pub trait EraseFollowUpDues: Send + Sync {
    async fn arm_rewrite(&self, work: RewriteCondemned) -> Result<()>;
    async fn arm_frames(&self, work: DestroyFrames) -> Result<()>;
}

/// `member`'s log frames at or before this erase, and its catalog images and unrooted uploads from before it, must be
/// destroyed by the erase's deadline, first reviewed at `due`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DestroyFrames {
    pub issuer: Uuid,
    pub position: u64,
    pub member: Uuid,
    pub due: Timestamp,
}

impl EraseOutcome {
    fn swept(&self, pass: [u8; 16], has_claim: bool) -> Option<crate::progress::EraseProgress> {
        erasure_step::record_sweep(
            self.patched, self.punctured, self.sketch_pages, self.index_sections, has_claim, !self.lost.is_empty(),
        ).then_some(crate::progress::EraseProgress::Swept {
            pass,
            patched: self.patched as u64,
            punctured: self.punctured as u64,
            sketch_pages: self.sketch_pages as u64,
            index_sections: self.index_sections as u64,
            lost: !self.lost.is_empty(),
        })
    }
}

#[test]
fn a_claimed_sweep_with_no_work_records_completion_only_if_no_pages_were_lost() {
    use crate::progress::EraseProgress;
    let pass = [8; 16];
    let mut outcome = EraseOutcome::default();
    assert_eq!(outcome.swept(pass, false), None);
    assert_eq!(outcome.swept(pass, true), Some(EraseProgress::Swept {
        pass, patched: 0, punctured: 0, sketch_pages: 0, index_sections: 0, lost: false,
    }));
    outcome.lost.insert(ObjectKey::new("lost").unwrap(), BTreeSet::from([1]));
    assert_eq!(outcome.swept(pass, true), None);
    outcome.patched = 2;
    assert_eq!(outcome.swept(pass, true), Some(EraseProgress::Swept {
        pass, patched: 2, punctured: 0, sketch_pages: 0, index_sections: 0, lost: true,
    }));
}

/// An erase whose deadline the domain missed (IDEAL §6.2 step 5, §7 Disposal). Each is counted
/// (`crate::incidents`) and raised as the error of the pass that found it, so the cell's timer
/// that ran the pass logs it and fires again; the work it reports is already done.
impl ErasureStorage {
    /// The active erases of `issuer`, for a decision that takes an erase the ledger does not name as finished. A disposal
    /// deletes the entries under a mark that stays, so an entry may be missing once its sweep may have begun. Any other
    /// missing entry is raised as [`ErasureIncident::LedgerShort`] each time it is met, and the caller has to hold.
    ///
    /// The ledger is listed first: a sweep that deleted an entry before the listing began before these reads, and what they
    /// show of it lasts.
    pub(crate) async fn active_erases(&self, issuer: Uuid) -> Result<rtdb_erase_ledger::erase_ledger::ActiveErases> {
        let read = rtdb_erase_ledger::erase_ledger::active_erases(
            self.store().as_ref(), self.domain_name(), self.masking_marks(), issuer,
        ).await;
        let mut active = self.told_of_ledger(issuer, read)?;
        if active.short.is_some() && crate::storage::ledger_sweep_begun(self.store().as_ref(), issuer).await? {
            active.short = None;
        }
        if let Some(refused) = &active.short {
            ErasureIncident::LedgerShort {
                issuer, code: refused.code.name.to_owned(), refusal: refused.message.clone().unwrap_or_default(),
            }.raise(self.incidents());
        }
        Ok(active)
    }

    /// Answers a `read` of the ledger of `issuer`, and raises [`ErasureIncident::LedgerShort`] where it met damage or an object
    /// that this build does not understand. No retry of this build ends either, and the work that asked waits for it.
    pub(crate) fn told_of_ledger<T>(&self, issuer: Uuid, read: Result<T>) -> Result<T> {
        read.inspect_err(|error| {
            if crate::storage::storage_step::ledger_short(
                error.code == rtdb_erase_ledger::errors::ERASE_LEDGER,
                rtdb_erase_ledger::failed_read::FailedRead::of(error) == rtdb_erase_ledger::failed_read::FailedRead::Lost,
            ) {
                self.raise_ledger_short(issuer, error, crate::storage::storage_step::refusal(error.message.clone(), String::new()));
            }
        })
    }

    /// Raises [`ErasureIncident::LedgerShort`] for `error`, with what an operator has to know as `refusal`.
    pub(crate) fn raise_ledger_short(&self, issuer: Uuid, error: &Anomaly, refusal: String) {
        ErasureIncident::LedgerShort { issuer, code: error.code.name.to_owned(), refusal }.raise(self.incidents());
    }

    /// Raises [`ErasureIncident::LedgerSilent`] while the loss that a writer of `issuer` stored over a ledger that read as
    /// empty is not settled, and answers whether it did. An erase that is entered later does not settle it: the descendants
    /// still miss the older one. The writer that finds the entry again does, and so does a person who removes the record.
    pub(crate) async fn raise_silent_ledger(&self, issuer: Uuid) -> Result<bool> {
        let lost = rtdb_unit_store::lineage::lost_mark::LostMark::of(self.store().as_ref(), issuer).await?;
        let Some(position) = crate::storage::storage_step::silence(lost.map(|lost| lost.unsettled_silence())) else {
            return Ok(false);
        };
        // Neither a sweep nor descendants that cannot be read hide the loss. The largest family has the most readers at risk.
        let swept = crate::storage::storage_step::sweep_confirmed(crate::storage::ledger_sweep_begun(self.store().as_ref(), issuer).await);
        let Some(position) = crate::storage::storage_step::silent_incident(position, swept) else {
            return Ok(false);
        };
        let descendants = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store().as_ref())
            .living_descendants(issuer).await.map_err(|error| error.to_string());
        ErasureIncident::LedgerSilent { issuer, position, descendants }.raise(self.incidents());
        Ok(true)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErasureIncident {
    /// The erase job's punctures for the erase at `position` of `issuer` landed at `landed`, after `erase_by − rate-adjusted key lease`.
    PunctureLate { issuer: Uuid, position: u64, erase_by: Timestamp, landed: Timestamp },
    /// A disposed database's object, condemned by an erase due at `erase_by`, is still reached by the live database
    /// `reader` past that deadline.
    ReachedPastDeadline { object: ObjectKey, erase_by: Timestamp, reader: Uuid },
    /// The erase at `position` of `issuer` cannot patch `object`, a data object holding an erased version, before
    /// `erase_by`: its reached `pages` are punctured with no successor, so their rows cannot be read to re-encode.
    LostPage { issuer: Uuid, position: u64, object: ObjectKey, pages: BTreeSet<u32>, erase_by: Timestamp },
    /// `file` of `table` holds `rows` rows whose units cannot be read, `first` among them. Nobody can tell whether one of them
    /// carries a unit that the erase at `position` of `issuer` closed. That erase stays open until an erase by id takes them,
    /// and everything else that it covers is rewritten. No other erase waits for it.
    UnitsUnread {
        issuer: Uuid, position: u64, erase_by: Timestamp, table: rtdb_storage_encoding::id::TableRef, file: ObjectKey, rows: usize,
        first: Vec<rtdb_fold_persisted::persisted::UnreadRow>,
    },
    /// An erase job or its audit reached `object`, a file's object stored unsealed. No puncture makes it unreadable,
    /// so the job refuses rather than skip it.
    Unsealed { object: String },
    /// `issuer`, disposed, has no root to scope the erases at `positions` by, while a fork child or an open fork edge
    /// still reads its files. The job refuses rather than report them done.
    IssuerUnresolved { issuer: Uuid, positions: Vec<u64> },
    /// A pass of the erase at `position` of `issuer`, within [`DEADLINE_MARGIN`] of `erase_by`, lost its swap to another
    /// pass's successor ([`rtdb_value::error::public::SUCCESSOR_MOVED`]) after `rebuilds` rebuilds, and failed without landing. `erase_by` is
    /// `None` where the erase's ledger entry could not be read, which pages as if it were within the margin.
    PassContended { issuer: Uuid, position: u64, erase_by: Option<Timestamp>, rebuilds: usize },
    /// A pass that still owed the erase at `position` of `issuer` failed with `code` within [`DEADLINE_MARGIN`] of
    /// `erase_by`, for any reason but a lost swap or another incident; `erase_by` is `None` as for
    /// [`Self::PassContended`]. A review of the erase's evidence that failed is such a pass. `position` is `None` where
    /// the issuer's erases themselves could not be listed.
    PassFailedNearDeadline { issuer: Uuid, position: Option<u64>, erase_by: Option<Timestamp>, code: String },
    /// The disposal of the dropped `database` is still unfinished within [`DEADLINE_MARGIN`] of `unreadable_by`, its
    /// drop's legal deadline, or with that deadline unread (`None`).
    DropUnreadableLate { database: Uuid, unreadable_by: Option<Timestamp> },
    /// A dropped database is destroyed although part of its log was never certified. The stored `incident` names the range,
    /// and each living relative that may miss an erase carries a copy.
    DisposedUnread { incident: rtdb_unit_store::lineage::unread::DisposedUnread },
    /// A dropped database committed an erase that can never be published. Each living relative carries the stored `incident`,
    /// and the erase has to be repeated there.
    OwedErase { incident: rtdb_unit_store::lineage::owed_erase::OwedErase },
    /// A dropped database is kept because part of its log is not certified, or because a fence instance it issued can no
    /// longer be settled, or a lost one because nobody decided about legal holds. `wait` says why, and what ends the wait or that nothing in RTDB can.
    DisposalWaits { database: Uuid, wait: super::collection::disposal_evidence::UnreadWait },
    /// A suspended `database` keeps its records through `end`, because it could not read them or because one of them commits
    /// more than erasure, within [`DEADLINE_MARGIN`] of `erase_by`, the earliest deadline of the erases it holds open.
    SuspendedSegmentUnread { database: Uuid, end: u64, erase_by: Timestamp },
    /// `object`, which a collection of `database` has to delete, does not decode, or is gone although no removal of it began.
    /// Its replacements are therefore unknown. The object and what leads to it stay, and every other object goes.
    ObjectUnsettled { database: Uuid, object: ObjectKey },
    /// The store has lost `object`, and a root, a fork or a recovery point of the family of `database` needs it. Its keyring
    /// stays, so that a copy that is put back opens. Every other object under the keyring still goes. `recovery_point` says that
    /// no root and no fork needs it. A point ends only when its database completes a newer one.
    LostObjectNeeded { database: Uuid, object: ObjectKey, recovery_point: bool },
    /// A record of the birth of `database` is gone although the others say that it has to stand. `owner` is the database whose walk
    /// or catalog missed it. Nothing goes for want of it alone.
    BirthRecordLost { database: Uuid, owner: Option<Uuid>, record: rtdb_unit_store::lineage::LostRecord },
    /// `uploads` files that writers of `database` stored, `object` among them, still wait for a published root a day after
    /// their lease ended. They can be the only copy of commits, so they stay until such a root stands or the database ends.
    UploadUnrooted { database: Uuid, object: ObjectKey, uploads: usize },
    /// Within [`DEADLINE_MARGIN`] of `erase_by`, frames of `database` at or before the erase at `position` of `issuer` are
    /// not destroyed. `held` names what holds them, and `code` the refusal of the attempt to destroy them, if it had one.
    /// `damaged` names each root object of `database` that does not open: such a root bounds no frame and proves nothing, so
    /// the erase can wait for a later root.
    FramesHeldLate {
        issuer: Uuid, position: u64, database: Uuid, erase_by: Timestamp, held: frames::FramesHeld,
        damaged: BTreeSet<ObjectKey>, code: Option<String>,
    },
    /// Within [`DEADLINE_MARGIN`] of `erase_by`, `database` still stores a catalog image, a census page or an upload that
    /// the erase at `position` of `issuer` covers. `held`, `damaged` and `code` are as for [`Self::FramesHeldLate`]. Where `held` is a
    /// root, `holders` names what keeps it, and so what the member or an operator has to do.
    ImagesHeldLate {
        issuer: Uuid, position: u64, database: Uuid, erase_by: Timestamp, held: images::ImagesHeld,
        holders: BTreeSet<holders::RootHolder>, damaged: BTreeSet<ObjectKey>, code: Option<String>,
    },
    /// No complete recovery point of `database` stands in the recovery history. None was ever complete, or a pass withdrew the last
    /// one, because an erase near its deadline took objects that it needed and the custodian of the legal holds had let them go. `objects` names the damaged objects that
    /// keep the newest point incomplete. It is empty where a pass over a relative withdrew the point: the next pass of
    /// `database` completes a newer one, or names what that one misses.
    RecoveryPointLost { database: Uuid, objects: String },
    /// Within [`DEADLINE_MARGIN`] of `erase_by`, the unit postings that the erase at `position` of `issuer` covers are still
    /// stored, because `waits_for` databases have not resolved it, `members` among them. They hold digests of units, and no value.
    PostingsHeldLate { issuer: Uuid, position: u64, erase_by: Timestamp, waits_for: usize, members: Vec<Uuid> },
    /// `regions`, which the family of `database` was imported from, still hold their own copies, and no operator has
    /// stated that they are destroyed. `erase` is the erase that waits for them, with its deadline, within
    /// [`DEADLINE_MARGIN`] of it. It is absent where `database` itself is dropped: its disposal reaches this storage domain
    /// only, so the drop's deadline is not kept in `regions`.
    LostRegionHeld { database: Uuid, erase: Option<(u64, Timestamp)>, regions: Vec<rtdb_recovery_proof::replaced::ReplacedRegion> },
    /// The erase ledger of `issuer`, which no disposal sweeps, lacks an entry that its masking mark counts, or its mark was
    /// lost. Each file that an erase job of `issuer` claimed is kept until the ledger is whole. An entry that cannot be read
    /// when `issuer` ends is raised here as well, and the record of its owed erases then gives its position.
    LedgerShort { issuer: Uuid, code: String, refusal: String },
    /// The runs of closed units of `issuer` end before a retired erase, whose units nobody else knows: a marker is lost.
    ClosedUnitsShort { issuer: Uuid, refusal: String },
    /// The head of `issuer` names the erase at `position`, and a writer found no entry and no mark in its ledger. Its
    /// living `descendants` can show the erased rows, also where they could not be listed. No reader refuses.
    LedgerSilent { issuer: Uuid, position: u64, descendants: std::result::Result<Vec<Uuid>, String> },
    /// The audit of a pass found a row of the erase at `position` of `issuer` still reachable. The erase stays owed, and its
    /// job walks and audits every member again.
    AuditFailed { issuer: Uuid, position: u64, audit: EraseAudit },
    /// An audit found a row of the erase at `position` of `issuer` still reachable after the receipt that says it is purged
    /// was published. The answer stays, so nothing but this tells of the row.
    ReachedAfterPurge { issuer: Uuid, position: u64 },
}

/// The family window one pass claims before its first rewrite (SHARD-v2 R53,
/// [`crate::progress::EraseProgress::RewriteClaimed`]): the databases whose live files may hold one of the erase's units, those
/// whose live files hold none, and those that hold no live root any more.
#[derive(Debug, Default)]
struct ClaimWindow {
    holding: BTreeSet<[u8; 16]>,
    clear: BTreeSet<[u8; 16]>,
    retired: BTreeSet<[u8; 16]>,
    staged: BTreeSet<[u8; 16]>,
}

/// How long before an erase's deadline work still owed to it raises an incident: a dropped database's unfinished
/// disposal, [`ErasureIncident::DropUnreadableLate`], or a pass that fails,
/// [`ErasureIncident::PassContended`] and [`ErasureIncident::PassFailedNearDeadline`].
pub const DEADLINE_MARGIN: std::time::Duration = std::time::Duration::from_micros(member_due::MARGIN);

impl ErasureIncident {
    fn log_pass_incident(&self) -> Option<(rtdb_reclaim::IncidentKind, Option<Uuid>)> {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::PunctureLate { issuer, position, erase_by, landed } => {
                tracing::error!(metric = IncidentKind::PunctureLate.metric(), %issuer, position, erase_by = erase_by.0,
                    landed = landed.0, "An erase's punctures landed after erase_by - rate-adjusted key lease");
                Some((IncidentKind::PunctureLate, Some(*issuer)))
            }
            Self::ReachedPastDeadline { object, erase_by, reader } => {
                tracing::error!(metric = IncidentKind::ReachedPastDeadline.metric(), %object, erase_by = erase_by.0, %reader,
                    "A live database still reaches a file an erase condemned, past the erase's deadline");
                Some((IncidentKind::ReachedPastDeadline, Some(*reader)))
            }
            Self::LostPage { issuer, position, object, pages, erase_by } => {
                tracing::error!(metric = IncidentKind::LostPage.metric(), %issuer, position, %object, ?pages, erase_by = erase_by.0,
                    "An erase job cannot patch a file holding an erased version: pages of it are punctured with no successor");
                Some((IncidentKind::LostPage, Some(*issuer)))
            }
            _ => self.log_pass_incident_extra(),
        }
    }

    fn log_pass_incident_extra(&self) -> Option<(rtdb_reclaim::IncidentKind, Option<Uuid>)> {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::UnitsUnread { issuer, position, erase_by, table, file, rows, first } => {
                tracing::error!(metric = IncidentKind::UnitsUnread.metric(), %issuer, position, erase_by = erase_by.0, %table, %file, rows, ?first,
                    "The units of these stored rows cannot be read, so nobody can tell whether the erase covers them, and it stays open. Every other row that it covers is rewritten. Erase each of these rows by its id, and the next pass finishes");
                Some((IncidentKind::UnitsUnread, Some(*issuer)))
            }
            Self::Unsealed { object } => {
                tracing::error!(metric = IncidentKind::Unsealed.metric(), %object,
                    "An erase job or its audit reached an object stored unsealed, which no puncture can make unreadable");
                Some((IncidentKind::Unsealed, None))
            }
            Self::IssuerUnresolved { issuer, positions } => {
                tracing::error!(metric = IncidentKind::IssuerUnresolved.metric(), %issuer, ?positions,
                    "An erase job cannot scope a disposed issuer's erases while a descendant still reads its files");
                Some((IncidentKind::IssuerUnresolved, Some(*issuer)))
            }
            _ => None,
        }
    }

    fn log_deadline_incident(&self) -> Option<(rtdb_reclaim::IncidentKind, Option<Uuid>)> {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::PassContended { issuer, position, erase_by, rebuilds } => {
                tracing::error!(metric = IncidentKind::PassContended.metric(), %issuer, position, erase_by = ?erase_by.map(|at| at.0), rebuilds,
                    "An erase pass within the margin of its deadline lost every swap to another pass and landed nothing");
                Some((IncidentKind::PassContended, Some(*issuer)))
            }
            Self::PassFailedNearDeadline { issuer, position, erase_by, code } => {
                tracing::error!(metric = IncidentKind::PassFailedNearDeadline.metric(), %issuer, position = ?position, erase_by = ?erase_by.map(|at| at.0), %code,
                    "An erase pass within the margin of its deadline failed before completing the erase");
                Some((IncidentKind::PassFailedNearDeadline, Some(*issuer)))
            }
            Self::DropUnreadableLate { database, unreadable_by } => {
                tracing::error!(metric = IncidentKind::DropUnreadableLate.metric(), %database, unreadable_by = ?unreadable_by.map(|at| at.0),
                    "A dropped database's disposal is unfinished within the margin of the drop's legal deadline");
                Some((IncidentKind::DropUnreadableLate, Some(*database)))
            }
            _ => self.log_deadline_incident_extra(),
        }
    }

    fn log_deadline_incident_extra(&self) -> Option<(rtdb_reclaim::IncidentKind, Option<Uuid>)> {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::DisposedUnread { incident } => {
                tracing::error!(metric = IncidentKind::DisposedUnread.metric(), database = %incident.database, end = incident.end,
                    uncertified = ?incident.uncertified, not_asked = ?incident.not_asked, lost = ?incident.unreadable, relatives = ?incident.relatives,
                    "A dropped database is destroyed although part of its log was never certified. Only the ranges in `lost` are proven lost");
                Some((IncidentKind::DisposedUnread, Some(incident.database)))
            }
            Self::OwedErase { incident } => {
                tracing::error!(metric = IncidentKind::OwedErase.metric(), database = %incident.database, end = incident.end,
                    erased_through = ?incident.erased_through, last_masking = incident.last_masking, lost = ?incident.unreadable,
                    named = ?incident.named.iter().map(|erase| (erase.position, &erase.erase_ids)).collect::<Vec<_>>(),
                    refusal = %incident.refusal, relatives = ?incident.relatives,
                    "A dropped database committed an erase that can never reach its relatives. An operator has to repeat it there");
                Some((IncidentKind::OwedErase, Some(incident.database)))
            }
            Self::DisposalWaits { database, wait } => {
                tracing::error!(metric = IncidentKind::DisposalWaits.metric(), %database, %wait,
                    "An ended database is kept, and its disposal waits");
                Some((IncidentKind::DisposalWaits, Some(*database)))
            }
            _ => None,
        }
    }

    fn log_storage_incident(&self) -> Option<(rtdb_reclaim::IncidentKind, Option<Uuid>)> {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::SuspendedSegmentUnread { database, end, erase_by } => {
                tracing::error!(metric = IncidentKind::SuspendedSegmentUnread.metric(), %database, end, erase_by = erase_by.0,
                    "A suspended database keeps a log segment that it could not read or that holds more than erasure, so the segment's key lives within the margin of an open erase's deadline");
                Some((IncidentKind::SuspendedSegmentUnread, Some(*database)))
            }
            Self::ObjectUnsettled { database, object } => {
                tracing::error!(metric = IncidentKind::ObjectUnsettled.metric(), %database, %object,
                    "Collection cannot delete an object because its stored bytes do not decode, or because it is gone without a removal. Its key may still open a copy, so an erase that covers it and the disposal of its database stay open. Restore its bytes under the same name from a version that the provider keeps, or from the recovery region");
                Some((IncidentKind::ObjectUnsettled, Some(*database)))
            }
            _ => self.log_storage_incident_extra(),
        }
    }

    fn log_storage_incident_extra(&self) -> Option<(rtdb_reclaim::IncidentKind, Option<Uuid>)> {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::LostObjectNeeded { database, object, recovery_point: true } => {
                tracing::error!(metric = IncidentKind::LostObjectNeeded.metric(), %database, %object,
                    "The store has lost an object that only a recovery point still needs. Its key is kept until the database completes a newer point. If no newer point arrives, repair the shipping to the recovery region");
                Some((IncidentKind::LostObjectNeeded, Some(*database)))
            }
            Self::LostObjectNeeded { database, object, recovery_point: false } => {
                tracing::error!(metric = IncidentKind::LostObjectNeeded.metric(), %database, %object,
                    "The store has lost an object that a root or a fork still needs, so reads of it fail. Its key is kept. Restore its bytes from a version that the provider keeps, or from the recovery history");
                Some((IncidentKind::LostObjectNeeded, Some(*database)))
            }
            Self::BirthRecordLost { database, owner, record } => {
                tracing::error!(metric = IncidentKind::BirthRecordLost.metric(), %database, ?owner, ?record,
                    "The store has lost a record of this database's birth. The files that it shares are still kept. Restore the record from a version that the provider keeps, before another record of the same birth is lost: after two, a collection can delete a file that this database reads");
                Some((IncidentKind::BirthRecordLost, Some(*database)))
            }
            _ => None,
        }
    }

    fn log_held_incident(&self) -> Option<(rtdb_reclaim::IncidentKind, Option<Uuid>)> {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::UploadUnrooted { database, object, uploads } => {
                tracing::error!(metric = IncidentKind::UploadUnrooted.metric(), %database, %object, uploads,
                    "Files that a writer uploaded wait for a published root that covers them, a day after their lease ended. They can be the only copy of commits. Open the database, so that it publishes a root. If its log is lost, declare the loss");
                Some((IncidentKind::UploadUnrooted, Some(*database)))
            }
            Self::FramesHeldLate { issuer, position, database, erase_by, held, damaged, code } => {
                tracing::error!(metric = IncidentKind::FramesHeldLate.metric(), %issuer, position, %database, erase_by = erase_by.0,
                    ?held, ?damaged, ?code, "Log frames an erase covers are not destroyed within the margin of its deadline");
                Some((IncidentKind::FramesHeldLate, Some(*database)))
            }
            Self::ImagesHeldLate { issuer, position, database, erase_by, held, holders, damaged, code } => {
                tracing::error!(metric = IncidentKind::ImagesHeldLate.metric(), %issuer, position, %database, erase_by = erase_by.0,
                    ?held, ?holders, ?damaged, ?code, "Stored state an erase covers is not destroyed within the margin of its deadline. Where a collection pass refuses with rtdb.erasure/recovery-point-incomplete, repair the damaged objects that it names, first from the files that a merge read to write them. Nothing that a legal hold can cover goes before that");
                Some((IncidentKind::ImagesHeldLate, Some(*database)))
            }
            _ => self.log_held_incident_extra(),
        }
    }

    fn log_held_incident_extra(&self) -> Option<(rtdb_reclaim::IncidentKind, Option<Uuid>)> {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::RecoveryPointLost { database, objects } => {
                tracing::error!(metric = IncidentKind::RecoveryPointLost.metric(), %database, %objects,
                    "This database has no whole recovery point from now on. If its region is lost, its recovery history cannot give it back. Where objects are named here, put their bytes back, from a version that the provider keeps. The next collection pass of the database then makes a new recovery point");
                Some((IncidentKind::RecoveryPointLost, Some(*database)))
            }
            Self::PostingsHeldLate { issuer, position, erase_by, waits_for, members } => {
                tracing::error!(metric = IncidentKind::PostingsHeldLate.metric(), %issuer, position, erase_by = erase_by.0, waits_for,
                    ?members, "Databases below the issuer have not resolved an erase whose deadline is near, so its unit postings are still stored. Open each of `members`, so that it resolves the erase and publishes a root, or drop it");
                Some((IncidentKind::PostingsHeldLate, Some(*issuer)))
            }
            _ => None,
        }
    }

    fn log_ledger_incident(&self) -> (rtdb_reclaim::IncidentKind, Option<Uuid>) {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::LostRegionHeld { database, erase, regions } => {
                tracing::warn!(metric = IncidentKind::LostRegionHeld.metric(), %database, position = ?erase.map(|(at, _)| at),
                    erase_by = ?erase.map(|(_, by)| by.0), ?regions,
                    "A region that this family was imported from still holds copies, and also commits that nobody else has. Settle first whether somebody has to keep those: until then destroy nothing, and the wait is in order. Then destroy everything each lost Cell stored and record it with `rtdb failover-region destroyed`");
                (IncidentKind::LostRegionHeld, Some(*database))
            }
            Self::LedgerShort { issuer, code, refusal } => {
                tracing::error!(metric = IncidentKind::LedgerShort.metric(), %issuer, %code, %refusal,
                    "An erase ledger lacks an entry or its masking mark, or holds an entry that cannot be read, so an erase can be owed that nothing names in full. The files that its erase jobs claimed are kept while the database lives");
                (IncidentKind::LedgerShort, Some(*issuer))
            }
            Self::ClosedUnitsShort { issuer, refusal } => {
                tracing::error!(metric = IncidentKind::ClosedUnitsShort.metric(), %issuer, %refusal,
                    "The marker of a run of closed units is lost, so nobody can tell which units old erases of this database closed. Put the marker back from its recovery copy");
                (IncidentKind::ClosedUnitsShort, Some(*issuer))
            }
            _ => self.log_ledger_incident_extra(),
        }
    }

    fn log_ledger_incident_extra(&self) -> (rtdb_reclaim::IncidentKind, Option<Uuid>) {
        use rtdb_reclaim::IncidentKind;
        match self {
            Self::LedgerSilent { issuer, position, descendants } => {
                let (living, named, unlisted) = match descendants {
                    Ok(living) => (Some(living.len()), &living[..living.len().min(32)], None),
                    Err(error) => (None, &[][..], Some(error.as_str())),
                };
                tracing::error!(metric = IncidentKind::LedgerSilent.metric(), %issuer, position, living, descendants = ?named, unlisted,
                    "An erase ledger reads as one that never erased, although the head names an erase. Each living descendant can show the erased rows, also where `unlisted` says why they could not be listed. End the reads of each descendant first; a suspension does not. The section \"A ledger that reads as empty\" of dev/architecture/erasure.md says how to go on");
                (IncidentKind::LedgerSilent, Some(*issuer))
            }
            Self::AuditFailed { issuer, position, audit } => {
                tracing::error!(metric = IncidentKind::AuditFailed.metric(), %issuer, position, ?audit,
                    "An erased iid is still reachable after its erase job's pass; the job runs again");
                (IncidentKind::AuditFailed, Some(*issuer))
            }
            Self::ReachedAfterPurge { issuer, position } => {
                tracing::error!(metric = IncidentKind::ReachedAfterPurge.metric(), %issuer, position,
                    "An audit still reaches a row of an erase whose purge receipt is published");
                (IncidentKind::ReachedAfterPurge, Some(*issuer))
            }
            _ => (IncidentKind::AuditFailed, None),
        }
    }

    /// Counts the incident and logs it, once, where it is found.
    pub(crate) fn raise(&self, incidents: &dyn rtdb_observe::IncidentSink) {
        use crate::incidents as erasure_incidents;
        let found = self.log_pass_incident()
            .or_else(|| self.log_deadline_incident())
            .or_else(|| self.log_storage_incident())
            .or_else(|| self.log_held_incident());
        let (kind, database) = match found {
            Some(pair) => pair,
            None => self.log_ledger_incident(),
        };
        erasure_incidents::record(incidents, kind, database, format!("{self:?}"));
    }

    /// The error a pass that found `incidents` fails with.
    pub(crate) fn failure(incidents: &[Self]) -> Anomaly {
        Anomaly::from_code(rtdb_reclaim::physical::ERASURE_INCIDENT, format!("Erasure deadlines were missed: {incidents:?}"))
    }
}

#[cfg(test)]
#[test]
fn a_late_puncture_records_one_incident_under_the_published_metric_name() {
    let sink = rtdb_observe::recording::IncidentRecorder::default();
    let issuer = Uuid::from_u128(1);
    ErasureIncident::PunctureLate {
        issuer, position: 7, erase_by: Timestamp(10), landed: Timestamp(12),
    }.raise(&sink);
    let events = sink.take();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "rtdb_erasure_puncture_late_total");
    assert_eq!(events[0].code, rtdb_reclaim::physical::ERASURE_INCIDENT.name);
    assert_eq!(events[0].database, Some(issuer.to_string()));
}

/// The key `file`'s data object is read under, where it has one.
fn data_key(file: &publication::File) -> Result<Option<ObjectKey>> {
    if file.data.is_none() { return Ok(None) }
    Ok(Some(CatalogTrie::published(file)?.data_key()))
}

/// The state of one erase in a pass: its deadline, and the code of what it waits for.
type PassState = pass_state::PassState<Timestamp, &'static str>;

/// Outcomes and outstanding obligations accumulated in ledger order.
#[derive(Default)]
struct PassReport {
    outcomes: BTreeMap<u64, EraseOutcome>,
    failed: Vec<u64>,
    unfinished: Vec<u64>,
    behind: Vec<u64>,
    retired_pending: Vec<u64>,
    staged_pending: Vec<u64>,
    joined_pending: Vec<u64>,
    unresolved: BTreeMap<u64, usize>,
    incidents: Vec<ErasureIncident>,
}

/// The common source cuts and swap floor live across all positions of this issuer.
struct EraseRun<'a> {
    issuer: Uuid,
    reach: Reach,
    plan: ErasePlan<'a>,
    swap: EraseSwap<'a>,
    writer_epoch: u64,
    source_cuts: plan::SourceCuts,
}

/// Evidence and walks for one position, bound to the pass that publishes the claim.
struct Rewrite<'a> {
    erased: Erased<'a>,
    entry: &'a erase_ledger::Entry,
    prior: crate::progress::EraseEvidence,
    walks: BTreeMap<Uuid, BTreeSet<crate::progress::Walk>>,
    pass: [u8; 16],
    family_mask_digest: [u8; 32],
    audited_mask: bool,
    window_retired: BTreeSet<Uuid>,
}

/// What a pass over the erases of one issuer reads and writes, read once before the first erase.
struct Reach {
    scope: Vec<Uuid>,
    /// The databases of the scope that have an image.
    members: Vec<plan::Member>,
    /// The issuer and its predecessors through losses.
    family: BTreeSet<Uuid>,
    /// The keyring of the issuer's marks, and the store that seals under it.
    marks: Arc<PublicationKeys>,
    marking: Arc<UnitStore>,
    /// The issuer ended and has no root left, so the members are its relatives alone.
    issuer_ended: bool,
}

#[cfg(test)]
#[test]
fn an_interruption_keeps_each_blocked_current_and_unread_position_once() {
    let mut pass = BTreeMap::from([(3, PassState::Loaded(Timestamp(30))), (5, PassState::Loaded(Timestamp(50))),
        (9, PassState::Loaded(Timestamp(90))), (12, PassState::Unread)]);
    pass.get_mut(&3).unwrap().finish();
    let held = pass.get_mut(&5).unwrap();
    *held = PassState::Blocked(Timestamp(50), "held");
    held.finish();
    assert_eq!(pass.into_iter().filter_map(|(at, state)| state.outstanding(at)).collect::<Vec<_>>(),
        vec![(5, Some(Timestamp(50)), Some("held")), (9, Some(Timestamp(90)), None), (12, None, None)]);
}

/// Whether a fresh keeper upper bound puts `erase_by` within [`DEADLINE_MARGIN`].
/// An unavailable round pages because the deadline may be near.
pub(super) async fn within_margin(time: &std::sync::Arc<dyn rtdb_log::RtdbLog>, erase_by: Timestamp) -> bool {
    deadline::pages(Some(paging_from(erase_by).0), time.observe().await.ok().map(|now| now.upper().0))
}

/// When work still owed to an erase due at `erase_by` starts to raise incidents.
fn paging_from(erase_by: Timestamp) -> Timestamp {
    Timestamp(member_due::before(erase_by.0, member_due::MARGIN))
}

/// When the rewrite of the files that a reader still names is due, for an erase due at `erase_by`.
pub fn rewrite_due(erase_by: Timestamp) -> Timestamp { paging_from(erase_by) }

/// When the frames and images of `member` are first reviewed for the erase of `entry`: when the member's share starts.
pub fn frame_review_due(entry: &erase_ledger::Entry, member: Uuid) -> Timestamp { Timestamp(MemberDue::of(entry, member).due.start) }

/// When the reviews of one member's share of an erase act.
#[derive(Clone, Copy, Debug)]
pub(super) struct MemberDue {
    erase_by: Timestamp,
    due: member_due::Due,
}

impl MemberDue {
    pub(super) fn of(entry: &erase_ledger::Entry, member: Uuid) -> Self {
        Self { erase_by: entry.erase_by, due: member_due::due(entry.erase_by.0, wake_instant(entry.t_e, member).0) }
    }
}

/// The first instant of `member` at which the pass of an erase from `t_e` had its lead ([`member_due::wake`]). The instants of a member
/// follow from its id, so the members of one family are spread over the period.
fn wake_instant(t_e: Timestamp, member: Uuid) -> Timestamp {
    use sha2::{Digest as _, Sha256};
    let digest: [u8; 32] = Sha256::new().chain_update(b"rtdb.erase.wake-instant.v1").chain_update(member.as_bytes()).finalize().into();
    let [a, b, c, d, e, f, g, h, ..] = digest;
    Timestamp(member_due::wake(t_e.0, u64::from_be_bytes([a, b, c, d, e, f, g, h])))
}

#[cfg(test)]
mod member_due_tests {
    use super::*;

    const HOUR: i64 = 3_600_000_000;

    #[test]
    fn a_members_share_of_every_erase_starts_within_thirteen_hours_at_an_instant_its_erases_share() {
        let family: Vec<_> = (1..=64_u128).map(Uuid::from_u128).collect();
        let mut starts = BTreeSet::new();
        for &member in &family {
            let first = wake_instant(Timestamp(100 * HOUR), member);
            assert!(first.0 >= 101 * HOUR && first.0 < 113 * HOUR);
            // Every erase whose pass had its hour before that instant waits for the same one.
            assert_eq!(wake_instant(Timestamp(first.0 - HOUR), member), first);
            assert_eq!(wake_instant(Timestamp(first.0 - HOUR + 1), member).0, first.0 + 12 * HOUR);
            starts.insert(first);
        }
        assert_eq!(starts.len(), family.len(), "the members of a family do not wake together");
    }
}

/// Raises [`ErasureIncident::SuspendedSegmentUnread`] where the suspended `database` keeps its segment ending at `end`
/// within [`DEADLINE_MARGIN`] of `erase_by`, the earliest deadline of the erases it holds open: its drop,
/// which destroys its key, is what makes their erased plaintext unreadable. Answers whether it raised it.
pub(super) async fn raise_if_suspended_segment_late(
    incidents: &dyn rtdb_observe::IncidentSink, time: &std::sync::Arc<dyn rtdb_log::RtdbLog>, database: Uuid, end: u64, erase_by: Timestamp,
) -> bool {
    if !within_margin(time, erase_by).await { return false; }
    ErasureIncident::SuspendedSegmentUnread { database, end, erase_by }.raise(incidents);
    true
}



impl Collector {
    /// Rechecks the reader's registered root when its rewrite invitation fires. A reader without a root still owes it until
    /// its end is recorded.
    pub async fn rewrite_condemned_owed(&self, issuer: Uuid, position: u64, reader: Uuid) -> Result<bool> {
        ErasePlan::over(&self.storage).rewrite_owed(issuer, position, reader).await
    }

    /// Runs `issuer`'s erase job for every erase in its ledger: what an Erasure timer of `issuer` fires, on a node of
    /// its pool. Each pass walks only the databases whose newest root it has not covered for that erase, so a pass
    /// after a descendant's later flush covers that flush. Returns, per erase position, what the job did.
    ///
    /// Its uploads are claimed under the erase job ([`rtdb_unit_store::publication::UploadTag::erase_job`]), whatever the issuer's writer epoch: collection deletes
    /// none of them until the pass's keyring compare-and-swap has named it, so no successor it records can name a
    /// replacement collection has taken. A pass that fails before its swaps leaves its uploads to the issuer's disposal.
    ///
    /// A swap refused because a leaf gained a successor since the pass read it ([`rtdb_value::error::public::SUCCESSOR_MOVED`]) is rebuilt over the
    /// leaves as they stand, up to [`MOVED_REBUILDS`](swap::MOVED_REBUILDS) times, and past that fails the pass.
    ///
    /// A pass that fails within [`DEADLINE_MARGIN`] of the deadline of an erase it still owes raises, for that erase,
    /// [`ErasureIncident::PassContended`] where it lost its swaps and [`ErasureIncident::PassFailedNearDeadline`]
    /// otherwise, and fails with the same error. It still owes every erase whose audit failed or did not finish, the
    /// interrupted rewrites and later positions without a successful archive review. An unread deadline pages. Each erase
    /// is reported under the reason it waits for itself, and under the error of the pass where it has none. An erase that
    /// raised an incident of its own is not reported twice, and never keeps the others from being reported.
    ///
    /// An erase by unit that no root at or past it was read for is not finished either ([`EraseOutcome::unsearched`]). The pass
    /// ends well, since only the next root can end the search, and near the deadline it pages. Its due has to stay.
    ///
    /// An erase by unit takes no unit posting before each living member below the issuer has resolved it. Until then the pass
    /// fails with [`ERASE_MEMBER_UNRESOLVED`](crate::errors::ERASE_MEMBER_UNRESOLVED) after it rewrote everything else, and near
    /// the deadline [`ErasureIncident::PostingsHeldLate`] names the members.
    ///
    /// A pass that is asked to stop ([`rtdb_effects::act::stops`]) returns after the position it is at. The positions after it
    /// have no outcome then, and its due stays.
    pub async fn run_erasures(&self, issuer: Uuid) -> Result<BTreeMap<u64, EraseOutcome>> {
        // With no list no deadline can be read, so any of the erases may be near its own.
        let (positions, prepared) = self.storage.purge_positions(issuer).await.inspect_err(|error| {
            ErasureIncident::PassFailedNearDeadline { issuer, position: None, erase_by: None, code: error.code.name.to_owned() }
                .raise(self.storage.incidents());
        })?;
        let mut pass: BTreeMap<_, _> = positions.into_iter().map(|at| (at, PassState::Unread)).collect();
        let result = if pass.is_empty() {
            Ok(BTreeMap::new())
        } else {
            self.erase_positions(issuer, &mut pass).await
        };
        match result {
            Ok(_) if prepared => Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                "The masking mark has not published the prepared erase suffix")),
            Ok(outcomes) => {
                self.page_unsearched(issuer, &outcomes).await;
                Ok(outcomes)
            }
            Err(error) => {
                self.resume_after_failure(issuer, &mut pass).await;
                self.page_failed_pass(issuer, pass, &error).await;
                Err(error)
            }
        }
    }

    async fn page_unsearched(&self, issuer: Uuid, outcomes: &BTreeMap<u64, EraseOutcome>) {
        for (&position, _) in outcomes.iter().filter(|(_, outcome)| outcome.unsearched) {
            self.page_outstanding(issuer, position, crate::errors::ERASE_AUDIT_UNFINISHED.name).await;
        }
    }

    async fn resume_after_failure(&self, issuer: Uuid, pass: &mut BTreeMap<u64, PassState>) {
        // Later patches rely on the earlier swap and audit ordering (images::clean).
        // Already registered closures and archived reviews need no new patch.
        for (&position, state) in pass {
            if *state == PassState::Unread
                && let Err(error) = self.resume_unread(issuer, position, state).await
            {
                tracing::warn!(%issuer, position, code = %error.code, "Deferred erase recovery remains outstanding");
            }
        }
    }

    async fn page_failed_pass(&self, issuer: Uuid, pass: BTreeMap<u64, PassState>, error: &Anomaly) {
        let owed = pass.into_iter().filter_map(|(at, state)| state.outstanding(at));
        for (position, erase_by, reason) in owed {
            // Its own incident is already raised.
            if reason == Some(rtdb_reclaim::physical::ERASURE_INCIDENT.name) { continue; }
            self.page_failed_position(issuer, position, erase_by, reason, error).await;
        }
    }

    async fn page_failed_position(
        &self, issuer: Uuid, position: u64, erase_by: Option<Timestamp>, reason: Option<&str>, error: &Anomaly,
    ) {
        let near = match erase_by {
            Some(by) => Some(within_margin(&self.time, by).await),
            None => None,
        };
        if !erasure_w29_step::pages(near) { return; }
        let incident = if erasure_step::pass_contended(reason.is_some(), error.has_detail(public::SUCCESSOR_MOVED)) {
            ErasureIncident::PassContended { issuer, position, erase_by, rebuilds: swap::MOVED_REBUILDS }
        } else {
            ErasureIncident::PassFailedNearDeadline { issuer, position: Some(position), erase_by, code: reason.unwrap_or(error.code.name).to_owned() }
        };
        incident.raise(self.storage.incidents());
    }

    /// Raises one incident for each file with rows that keep the erase open because their units cannot be read.
    fn tell_unread(&self, issuer: Uuid, position: u64, erase_by: Timestamp, content: &audit::ContentAudit<'_>) -> Vec<ErasureIncident> {
        content.unread().into_iter().map(|((table, file), rows)| {
            let incident = ErasureIncident::UnitsUnread {
                issuer, position, erase_by, table: table.clone(), file: file.clone(), rows: rows.len(), first: rows.into_iter().take(8).collect(),
            };
            incident.raise(self.storage.incidents());
            incident
        }).collect()
    }

    /// Raises [`ErasureIncident::PassFailedNearDeadline`] for the erase at `position`, still owed after a review that
    /// answered `code`, within [`DEADLINE_MARGIN`] of its deadline or where that deadline cannot be read. A retired erase
    /// owes nothing.
    pub async fn page_outstanding(&self, issuer: Uuid, position: u64, code: &str) -> bool {
        let erase_by = match erase_ledger::written_entry(self.storage.store().as_ref(), self.storage.domain_name(), issuer, position).await {
            Ok(Some(entry)) => Some(entry.erase_by),
            Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => return false,
            Ok(None) | Err(_) => None,
        };
        let near = match erase_by {
            Some(erase_by) => Some(within_margin(&self.time, erase_by).await),
            None => None,
        };
        let paged = erasure_w29_step::pages(near);
        if paged {
            ErasureIncident::PassFailedNearDeadline { issuer, position: Some(position), erase_by, code: code.to_owned() }
                .raise(self.storage.incidents());
        }
        paged
    }

    /// Passes `result` on, and [`Self::page_outstanding`] where it is a refusal.
    pub async fn paging<T>(&self, issuer: Uuid, position: u64, result: Result<T>) -> Result<T> {
        if let Err(error) = &result { self.page_outstanding(issuer, position, error.code.name).await; }
        result
    }

    /// Preserve the first failure. A successful regional walk alone never finishes an
    /// unread rewrite. Only a checked archive can replace that work.
    async fn resume_unread(&self, issuer: Uuid, position: u64, state: &mut PassState) -> Result<()> {
        let store = self.storage.store().as_ref();
        let entry = erase_ledger::entry(store, self.storage.domain_name(), issuer, position).await?;
        *state = PassState::Loaded(entry.erase_by);
        if entry.recovery_bucket.as_deref() != store.recovery_bucket() {
            return Err(Anomaly::from_code(crate::errors::ERASE_RECOVERY_BEHIND, "The erase recovery medium is unavailable"));
        }
        if let Some(archive) = self.storage.purge_archive()
            && let Some(receipt) = archive.read(issuer, position).await?
        {
            if self.settle_archived(&receipt, 0).await? {
                state.finish();
            }
        } else {
            self.settle_recovery(issuer, position).await?;
        }
        Ok(())
    }

    /// Advance the inventory in ledger order. Every fallible exit leaves the current slot outstanding.
    async fn erase_positions(
        &self, issuer: Uuid, inventory: &mut BTreeMap<u64, PassState>,
    ) -> Result<BTreeMap<u64, EraseOutcome>> {
        let plan = ErasePlan::over(&self.storage);
        let scope = plan.scope(issuer).await?;
        let members = plan.members(issuer, &scope).await?;
        let resolved = match members.iter().find(|member| member.database == issuer) {
            Some(own) => self.storage.open_head(&own.catalog)?.map(|meta| (own, meta)),
            None => None,
        };
        let Some((own, own_meta)) = resolved else {
            // Its error must not hide what the next line says of the issuer.
            if let Err(error) = self.end_searches(issuer, inventory.keys().copied()).await {
                tracing::warn!(%issuer, code = %error.code, "Whether anything is left to search for the erases of an ended issuer is not known yet");
            }
            // Nor must an error of the pass over its relatives.
            let relatives = self.erase_among_relatives(issuer, inventory.keys().copied(), scope, members).await;
            if let Err(error) = &relatives {
                tracing::warn!(%issuer, code = %error.code, "The relatives of an ended issuer were not all taken over by its erases");
            }
            plan.unresolved_issuer(issuer, inventory.keys().copied().collect(), &self.time).await?;
            relatives?;
            self.discharge_issuer(issuer, inventory.keys().copied()).await?;
            return Ok(BTreeMap::new());
        };
        // The ledger's marks are units of the issuer's fork family like its entries, published once per erase.
        let marks = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units().keys()), own_meta.lineage_id()));
        let marking = self.storage.units().sealing(Arc::clone(&marks),
            rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(self.storage.store()), issuer, 0));
        // The issuer's predecessors through losses are among its own chain, so its chain's losses are all `family` reads.
        let lost = own.losses(self.storage.store().as_ref()).await?;
        let family = family(issuer, &lost);
        self.erase_over(issuer, inventory, Reach { scope, members, family, marks, marking, issuer_ended: false }).await
    }

    /// Takes each erase of `inventory`, in ledger order, over the databases of `reach`.
    async fn erase_over(&self, issuer: Uuid, inventory: &mut BTreeMap<u64, PassState>, reach: Reach) -> Result<BTreeMap<u64, EraseOutcome>> {
        let plan = ErasePlan::over(&self.storage);
        let swap = EraseSwap::over(&self.storage, &self.time);
        // The successors record it as provenance; it fences nothing, since collection spares the uploads until named.
        let writer_epoch = CollectionRecords::new(self.storage.store().as_ref()).registered_epoch(issuer).await?;
        let source_cuts = plan::SourceCuts::read(self.storage.store().as_ref(), issuer, &reach.members).await?;
        let mut run = EraseRun { issuer, reach, plan, swap, writer_epoch, source_cuts };
        let mut report = PassReport::default();
        // A standing wait must not starve later erases. Only newly settled work lets the pass stop.
        let mut settled_one = false;
        for (&position, state) in inventory.iter_mut() {
            if !self.erase_position(&mut run, &mut report, position, state).await? { continue; }
            settled_one = erasure_w51_step::made_progress(
                settled_one, *state == PassState::Complete, report.outcomes.get(&position).is_some_and(|done| !done.reached.is_empty()),
            );
            if settled_one && rtdb_effects::act::stops() { break; }
        }
        Self::pass_result(issuer, report)
    }

    /// Returns whether the pass should check for a stop after this position.
    async fn erase_position(
        &self, run: &mut EraseRun<'_>, report: &mut PassReport, position: u64, state: &mut PassState,
    ) -> Result<bool> {
        let issuer = run.issuer;
        let domain = self.storage.domain_name();
        let (entry, subjects) = erase_ledger::subjects(self.storage.store().as_ref(), domain, issuer, position).await?;
        *state = PassState::Loaded(entry.erase_by);
        if entry.recovery_bucket.as_deref() != self.storage.store().recovery_bucket() {
            return Err(Anomaly::from_code(crate::errors::ERASE_RECOVERY_BEHIND, "The erase recovery medium is unavailable"));
        }
        let progress = crate::progress::EraseProgressRecords::new(self.storage.store().as_ref(), domain);
        let mut prior = progress.evidence(issuer, position).await?;
        if self.resume_archived(issuer, position, state, &entry, &prior, report).await? { return Ok(false); }
        let Reach { marking, marks, family, .. } = &run.reach;
        let auditor = ErasureAudit::over(&self.storage);
        let closed_units = entry.units.as_slice();
        let family_mask_digest = erase_ledger::family_mask_digest(issuer, closed_units, &subjects);
        // While an audit is owed nothing counts as covered, so this pass walks and audits every member again.
        let audited_mask = prior.audited_under(&family_mask_digest);
        let covered = plan::PassCoverage::of(&prior, audited_mask);
        let clean = std::mem::take(&mut prior.audited);
        let record = AuditRecord { store: Arc::clone(marking), keys: marks.as_ref(), domain, issuer, position };
        let mut content = auditor.content_audit(&subjects, closed_units, clean, Some(record));
        let wait = posting_wait::PostingWait::of(self, issuer, family, position, &entry);
        let awaited = wait.members().await?;
        let erased = Erased {
            issuer, position, subjects: &subjects, closed_units, rows_owed: entry.rows_owed, leaves_postings: !awaited.is_empty(),
        };
        let mut rewrite = self.begin_rewrite(&run.reach, erased, &entry, prior, audited_mask, family_mask_digest).await?;
        let has_claim = self.publish_window(&run.reach, &mut rewrite, report, state).await?;
        let mut outcome = self.land_work(&mut run.swap, &run.plan, run.writer_epoch, &run.reach, &rewrite, &wait, &covered, has_claim, &mut content, report).await?;
        if !self.recover_work(&run.reach, &rewrite, report, state).await? {
            report.outcomes.insert(position, outcome);
            return Ok(false);
        }
        let audited = self.audit_work(&run.reach, &rewrite, &mut content, &mut outcome, state, report).await?;
        self.record_search(&run.reach, &rewrite, &content, audited.is_some(), &mut outcome, state).await?;
        self.cover_work(run, &mut rewrite, &mut outcome, awaited, audited, state, report).await?;
        run.reach.marks.publish().await?;
        state.finish();
        report.outcomes.insert(position, outcome);
        Ok(true)
    }

    async fn resume_archived(
        &self, issuer: Uuid, position: u64, state: &mut PassState, entry: &erase_ledger::Entry,
        prior: &crate::progress::EraseEvidence, report: &mut PassReport,
    ) -> Result<bool> {
        let PassReport { behind, outcomes, .. } = report;
        // An audit that failed after publication still owes its rewrite, although the answer stays.
        if let Some(archive) = self.storage.purge_archive()
            && let Some(receipt) = archive.read(issuer, position).await?
            && !prior.audits.still_reached()
        {
            if !self.settle_archived(&receipt, 0).await? {
                *state = PassState::Blocked(entry.erase_by, crate::errors::ERASE_RECOVERY_BEHIND.name);
                behind.push(position);
            }
            state.finish();
            outcomes.insert(position, EraseOutcome::default());
            return Ok(true);
        }
        if prior.audit_owed() && let Some(archive) = self.storage.purge_archive() {
            // A pass that stopped may have left a proposal that its writes or its audit made untrue.
            archive.withdraw(issuer, position, entry).await?;
        }
        Ok(false)
    }

    async fn begin_rewrite<'a>(
        &self, reach: &Reach, erased: Erased<'a>, entry: &'a erase_ledger::Entry, mut prior: crate::progress::EraseEvidence,
        audited_mask: bool, family_mask_digest: [u8; 32],
    ) -> Result<Rewrite<'a>> {
        let (issuer, scope, issuer_ended) = (erased.issuer, &reach.scope, reach.issuer_ended);
        let facts = crate::progress::EraseProgressRecords::new(reach.marking.as_ref(), self.storage.domain_name());
        // A fork that joined between two passes is judged before this one walks it, so its own forks need no walk.
        // An issuer that ended is walked no more, and its birth says nothing of what it stored since.
        let walkable: Vec<_> = scope.iter().copied().filter(|database| !issuer_ended || *database != issuer).collect();
        let joins = walks::Joins::unwalked(self.storage.store().as_ref(), &walkable, &prior).await?;
        let mut walks = std::mem::take(&mut prior.walks);
        self.record_joins(&facts, &erased, &joins, &mut walks).await?;
        let pass = rtdb_effects::entropy::uuid_from(reach.marking.keys().entropy().as_ref()).map_err(|_| rtdb_value::errors::entropy_failed())?;
        Ok(Rewrite { erased, entry, prior, walks, pass, family_mask_digest, audited_mask, window_retired: BTreeSet::new() })
    }

    fn earlier_claims(reach: &Reach, rewrite: &Rewrite<'_>) -> BTreeSet<[u8; 16]> {
        let (issuer, prior, entry) = (rewrite.erased.issuer, &rewrite.prior, rewrite.entry);
        let (scope, family, issuer_ended) = (&reach.scope, &reach.family, reach.issuer_ended);
        // A prior family claim keeps its members in scope through exact disposal, even if their roots have disappeared.
        let mut earlier = prior.claimed_members();
        earlier.extend(entry.scope.iter().copied().filter(|db| db != issuer.as_bytes()));
        // So does one that owes a root: if it is gone, its disposal pays the debt.
        earlier.extend(prior.owed_roots.keys().filter(|db| **db != issuer).map(|db| db.into_bytes()));
        // Loss predecessors without images owe their separate log review, not a fictional rewrite.
        earlier.extend(scope.iter().filter(|db| !family.contains(*db)).map(|db| db.into_bytes()));
        // Its own files are told by its coverage and its disposal. A claim would let the audit wait for that disposal, which
        // waits for each of these relatives.
        if issuer_ended { earlier.remove(issuer.as_bytes()); }
        earlier
    }

    async fn publish_window(
        &self, reach: &Reach, rewrite: &mut Rewrite<'_>, report: &mut PassReport, state: &mut PassState,
    ) -> Result<bool> {
        let Reach { members, marking, marks, .. } = reach;
        let earlier = Self::earlier_claims(reach, rewrite);
        let (issuer, position, closed_units) = (rewrite.erased.issuer, rewrite.erased.position, rewrite.erased.closed_units);
        let (entry, pass) = (rewrite.entry, rewrite.pass);
        let (window_retired, staged_pending) = (&mut rewrite.window_retired, &mut report.staged_pending);
        let domain = self.storage.domain_name();
        let has_claim = !earlier.is_empty() || members.iter().any(|member| member.database != issuer);
        if has_claim {
            let window = self.claim_window(issuer, members, &earlier, closed_units).await?;
            window_retired.extend(window.retired.iter().map(|database| Uuid::from_bytes(*database)));
            if !window.staged.is_empty() {
                *state = PassState::Blocked(entry.erase_by, crate::errors::ERASE_STAGING_HELD.name);
                staged_pending.push(position);
            }
            let records = crate::progress::EraseProgressRecords::new(marking.as_ref(), domain);
            let claim = crate::progress::EraseProgress::RewriteClaimed {
                pass, owners: window.holding, clear: window.clear, retired: window.retired, staged: window.staged,
            };
            records.write(issuer, position, &claim).await?;
            marks.publish().await?;
        }
        Ok(has_claim)
    }

    #[allow(clippy::too_many_arguments)]
    async fn land_work(
        &self, swap: &mut EraseSwap<'_>, plan: &ErasePlan<'_>, writer_epoch: u64, reach: &Reach, rewrite: &Rewrite<'_>,
        wait: &posting_wait::PostingWait<'_>, covered: &plan::PassCoverage, has_claim: bool, content: &mut audit::ContentAudit<'_>,
        report: &mut PassReport,
    ) -> Result<EraseOutcome> {
        let Reach { family, members, marks, marking, .. } = reach;
        let (erased, entry, pass) = (&rewrite.erased, rewrite.entry, rewrite.pass);
        let (issuer, position, domain) = (erased.issuer, erased.position, self.storage.domain_name());
        let intent = swap::PunctureIntent { pass, marking: marking.as_ref(), marks: marks.as_ref(), domain, issuer, position };
        let mut outcome = match swap.rebuild(erased, wait, family, writer_epoch, members, covered, entry.erase_by, content, &intent).await {
            Ok(outcome) => outcome,
            Err(error) => {
                let _ = content.checkpoint().await;
                return Err(error);
            }
        };
        self.arm_reviews(plan, members, rewrite, &outcome).await?;
        if outcome.punctured > 0 {
            erase_ledger::record_punctured(marking.as_ref(), domain, issuer, position).await?;
        }
        // Count work that landed independently of the fallible recovery settlement and audit.
        if let Some(swept) = outcome.swept(pass, has_claim) {
            crate::progress::EraseProgressRecords::new(marking.as_ref(), domain)
                .write(issuer, position, &swept).await?;
            marks.publish().await?;
        }
        content.checkpoint().await?;
        swap.judge_punctures(marking.as_ref(), domain, issuer, position, entry.erase_by, &mut outcome).await?;
        self.report_punctures(issuer, position, entry, &outcome, &mut report.incidents);
        Ok(outcome)
    }

    fn review_members(outcome: &EraseOutcome, prior: &crate::progress::EraseEvidence) -> BTreeSet<Uuid> {
        let mut reviews = outcome.reached.clone();
        // A failed pass may have registered another target after the previous review ended.
        if erasure_step::follow_up_reviews_need_prior(prior.recovery_settled(), outcome.patched, outcome.punctured) {
            reviews.extend(prior.covered.keys().copied());
        }
        reviews
    }

    async fn arm_reviews(
        &self, plan: &ErasePlan<'_>, members: &[plan::Member], rewrite: &Rewrite<'_>, outcome: &EraseOutcome,
    ) -> Result<()> {
        let (issuer, position, entry, prior) = (rewrite.erased.issuer, rewrite.erased.position, rewrite.entry, &rewrite.prior);
        if let Some(follow_ups) = &self.follow_ups {
            let due = rewrite_due(entry.erase_by);
            // Armed before coverage is recorded, so no covered member lacks the review of its frames and images.
            let reviews = Self::review_members(outcome, prior);
            if !reviews.is_empty() {
                let lost = frames::lost_databases(self.storage.store().as_ref(), issuer, reviews.iter().copied()).await?;
                for &member in reviews.union(&lost) {
                    let review = frame_review_due(entry, member);
                    follow_ups.arm_frames(DestroyFrames { issuer, position, member, due: review }).await?;
                }
            }
            for member in members.iter().filter(|member| outcome.reached.contains(&member.database)) {
                if plan.reads_condemned(member, issuer, position).await? {
                    follow_ups.arm_rewrite(RewriteCondemned { issuer, position, reader: member.database, due }).await?;
                }
            }
        }
        Ok(())
    }

    fn report_punctures(
        &self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, outcome: &EraseOutcome, incidents: &mut Vec<ErasureIncident>,
    ) {
        for (object, pages) in &outcome.lost {
            let incident = ErasureIncident::LostPage { issuer, position, object: object.clone(), pages: pages.clone(), erase_by: entry.erase_by };
            incident.raise(self.storage.incidents());
            incidents.push(incident);
        }
        if let Some(landed) = outcome.late {
            let incident = ErasureIncident::PunctureLate { issuer, position, erase_by: entry.erase_by, landed };
            incident.raise(self.storage.incidents());
            incidents.push(incident);
        }
    }

    async fn recover_work(
        &self, reach: &Reach, rewrite: &Rewrite<'_>, report: &mut PassReport, state: &mut PassState,
    ) -> Result<bool> {
        let (issuer, position, entry, prior) = (rewrite.erased.issuer, rewrite.erased.position, rewrite.entry, &rewrite.prior);
        let (marks, marking, domain, behind) = (&reach.marks, &reach.marking, self.storage.domain_name(), &mut report.behind);
        if !self.settle_recovery(issuer, position).await? {
            tracing::error!(metric = "rtdb_erasure_recovery_behind", %issuer, position,
                "A send remains outstanding or recovery has not confirmed the puncture");
            *state = PassState::Blocked(entry.erase_by, crate::errors::ERASE_RECOVERY_BEHIND.name);
            behind.push(position);
            // Preserve deadline observations, but leave audit, purge and coverage owed.
            marks.publish().await?;
            return Ok(false);
        }
        // A pass that stopped may have punctured without a marker. Only now can none of its sends land any more, and a log
        // record that came before one of them would not cover it.
        if prior.has_unfinished_pass() {
            erase_ledger::record_punctured(marking.as_ref(), domain, issuer, position).await?;
            marks.publish().await?;
        }
        Ok(true)
    }

    async fn audit_work(
        &self, reach: &Reach, rewrite: &Rewrite<'_>, content: &mut audit::ContentAudit<'_>, outcome: &mut EraseOutcome,
        state: &mut PassState, report: &mut PassReport,
    ) -> Result<Option<audit::AuditedRoots>> {
        let (issuer, position, entry) = (rewrite.erased.issuer, rewrite.erased.position, rewrite.entry);
        let PassReport { incidents, unfinished, .. } = report;
        let mut audited = None;
        if !outcome.reached.is_empty() {
            content.after_swap(&self.storage);
            let (audit, roots) = self.read_audit(&rewrite.erased, &reach.family, content).await?;
            if audit.failed() {
                self.failed_audit(reach, rewrite, &audit, state, &mut report.failed, incidents).await?;
            } else if audit.unfinished {
                *state = PassState::Blocked(entry.erase_by, crate::errors::ERASE_AUDIT_UNFINISHED.name);
                unfinished.push(position);
            }
            let unread = self.tell_unread(issuer, position, entry.erase_by, content);
            if !unread.is_empty() {
                *state = PassState::Blocked(entry.erase_by, rtdb_reclaim::physical::ERASURE_INCIDENT.name);
                incidents.extend(unread);
            }
            outcome.audit = Some(audit);
            audited = roots;
        }
        Ok(audited)
    }

    async fn read_audit(
        &self, erased: &Erased<'_>, family: &BTreeSet<Uuid>, content: &mut audit::ContentAudit<'_>,
    ) -> Result<(EraseAudit, Option<audit::AuditedRoots>)> {
        let auditor = ErasureAudit::over(&self.storage);
        match auditor.audit_erased_content(erased, family, content).await {
            Ok(audit) => { content.checkpoint().await?; Ok(audit) }
            Err(error) => {
                let _ = content.checkpoint().await;
                Err(error)
            }
        }
    }

    async fn failed_audit(
        &self, reach: &Reach, rewrite: &Rewrite<'_>, audit: &EraseAudit, state: &mut PassState,
        failed: &mut Vec<u64>, incidents: &mut Vec<ErasureIncident>,
    ) -> Result<()> {
        let (issuer, position, entry) = (rewrite.erased.issuer, rewrite.erased.position, rewrite.entry);
        let (marks, marking, domain) = (&reach.marks, &reach.marking, self.storage.domain_name());
        let (pass, family_mask_digest) = (rewrite.pass, rewrite.family_mask_digest);
        // Durable before a later erase plans a patch over what this one left reachable.
        crate::progress::EraseProgressRecords::new(marking.as_ref(), domain)
            .write(issuer, position, &crate::progress::EraseProgress::AuditFailed { pass, family_mask_digest }).await?;
        marks.publish().await?;
        ErasureIncident::AuditFailed { issuer, position, audit: audit.clone() }.raise(self.storage.incidents());
        *state = PassState::Blocked(entry.erase_by, crate::errors::ERASE_AUDIT_FAILED.name);
        failed.push(position);
        if let Some(archive) = self.storage.purge_archive()
            && archive.withdraw(issuer, position, entry).await?.is_some()
        {
            let incident = ErasureIncident::ReachedAfterPurge { issuer, position };
            incident.raise(self.storage.incidents());
            incidents.push(incident);
        }
        Ok(())
    }

    async fn record_search(
        &self, reach: &Reach, rewrite: &Rewrite<'_>, content: &audit::ContentAudit<'_>, audited: bool,
        outcome: &mut EraseOutcome, state: &mut PassState,
    ) -> Result<()> {
        let (issuer, position, entry, prior) = (rewrite.erased.issuer, rewrite.erased.position, rewrite.entry, &rewrite.prior);
        let closed_units = rewrite.erased.closed_units;
        let facts = crate::progress::EraseProgressRecords::new(reach.marking.as_ref(), self.storage.domain_name());
        let searched = searched_step::search_credit(audited, content.searched());
        if let Some(through) = searched { facts.write(issuer, position, &crate::progress::EraseProgress::Searched { through }).await?; }
        outcome.unsearched = searched_step::search_owed(closed_units.len(), entry.rows_owed, position, prior.searched.max(searched),
            prior.nothing_left_to_search);
        if erasure_w31_step::waits_for_search(outcome.unsearched, matches!(state, PassState::Loaded(_))) {
            *state = PassState::Blocked(entry.erase_by, crate::errors::ERASE_AUDIT_UNFINISHED.name);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn cover_work(
        &self, run: &EraseRun<'_>, rewrite: &mut Rewrite<'_>, outcome: &mut EraseOutcome, awaited: BTreeSet<Uuid>,
        audited: Option<audit::AuditedRoots>, state: &mut PassState, report: &mut PassReport,
    ) -> Result<()> {
        let entry = rewrite.entry;
        if !outcome.lost.is_empty() {
            *state = PassState::Blocked(entry.erase_by, rtdb_reclaim::physical::ERASURE_INCIDENT.name);
        } else if !awaited.is_empty() {
            self.wait_on_postings(rewrite, state, report, awaited, outcome).await;
        } else if outcome.audit.as_ref().is_none_or(EraseAudit::passed) {
            self.cover_audited(run, rewrite, outcome, audited, state, report).await?;
        }
        Ok(())
    }

    async fn wait_on_postings(
        &self, rewrite: &Rewrite<'_>, state: &mut PassState, report: &mut PassReport, awaited: BTreeSet<Uuid>, outcome: &mut EraseOutcome,
    ) {
        let (issuer, position, entry) = (rewrite.erased.issuer, rewrite.erased.position, rewrite.entry);
        let unresolved = &mut report.unresolved;
        // Nothing counts as covered while the postings stand, so the pass after the last resolution walks every member.
        let (waits_for, members) = (awaited.len(), posting_wait::named(&awaited));
        tracing::warn!(%issuer, position, erase_by = entry.erase_by.0, waits_for, ?members,
            "An erase leaves the unit postings until these databases have resolved it");
        let reason = if within_margin(&self.time, entry.erase_by).await {
            ErasureIncident::PostingsHeldLate { issuer, position, erase_by: entry.erase_by, waits_for, members }
                .raise(self.storage.incidents());
            rtdb_reclaim::physical::ERASURE_INCIDENT
        } else {
            crate::errors::ERASE_MEMBER_UNRESOLVED
        };
        if matches!(state, PassState::Loaded(_)) { *state = PassState::Blocked(entry.erase_by, reason.name); }
        unresolved.insert(position, waits_for);
        outcome.awaited = awaited;
    }

    async fn cover_audited(
        &self, run: &EraseRun<'_>, rewrite: &mut Rewrite<'_>, outcome: &EraseOutcome, audited: Option<audit::AuditedRoots>,
        state: &mut PassState, report: &mut PassReport,
    ) -> Result<()> {
        let Reach { marks, marking, scope, members, .. } = &run.reach;
        let (issuer, position, entry) = (rewrite.erased.issuer, rewrite.erased.position, rewrite.entry);
        let (prior, erased, walks, pass) = (&rewrite.prior, &rewrite.erased, &mut rewrite.walks, rewrite.pass);
        let (window_retired, source_cuts, domain) = (&rewrite.window_retired, &run.source_cuts, self.storage.domain_name());
        let facts = crate::progress::EraseProgressRecords::new(marking.as_ref(), domain);
        let PassReport { joined_pending, retired_pending, .. } = report;
        // Proved for every later root of each database, so it is kept even where this pass settles nothing. What an audit
        // proved is recorded only with its time. Without a witness the pass fails, and the next one audits again.
        if let Some(audited) = &audited {
            let at_micros = self.time.observe().await?.upper().0;
            self.record_judged(&facts, erased, audited, &outcome.reached, prior, at_micros).await?;
            self.record_walks(&facts, erased, pass, members, audited, &outcome.reached, prior, walks).await?;
        }
        // The last read of the scope judges births by these records.
        marks.publish().await?;
        if let Some(retired) = self.settled_family_disposals(window_retired).await? {
            if let Some(closed) = self.close_scope(&facts, scope, members, source_cuts, erased, walks).await? {
                // The purge receipt dates each settled surface from this record.
                let at_micros = self.time.observe().await?.upper().0;
                let passed = outcome.audit.as_ref().is_some_and(EraseAudit::passed);
                let attested = erasure_step::attests_mask(rewrite.audited_mask, passed);
                let answers = Self::settled_answers(prior, pass, passed);
                crate::progress::EraseProgressRecords::new(marking.as_ref(), domain)
                    .write(issuer, position, &closed.settled(at_micros, attested.then_some(rewrite.family_mask_digest), answers)).await?;
                record_coverage(marking.as_ref(), domain, erased, members, &outcome.reached, &retired).await?;
            } else {
                *state = PassState::Blocked(entry.erase_by, crate::errors::ERASE_AUDIT_UNFINISHED.name);
                joined_pending.push(position);
            }
        } else {
            *state = PassState::Blocked(entry.erase_by, rtdb_log::errors::LOG_UNAVAILABLE.name);
            retired_pending.push(position);
        }
        Ok(())
    }

    fn settled_answers(prior: &crate::progress::EraseEvidence, pass: [u8; 16], passed: bool) -> BTreeSet<[u8; 16]> {
        if passed { prior.answered_by(pass) } else { BTreeSet::new() }
    }

    fn pass_result(issuer: Uuid, report: PassReport) -> Result<BTreeMap<u64, EraseOutcome>> {
        let PassReport { failed, unfinished, behind, incidents, .. } = &report;
        if !incidents.is_empty() {
            return Err(ErasureIncident::failure(incidents));
        }
        // The timer that ran this pass stays armed, and coverage was not recorded, so the next pass walks them again.
        if !failed.is_empty() {
            return Err(Anomaly::from_code(crate::errors::ERASE_AUDIT_FAILED,
                format!("The audit after {issuer}'s erase job found erased iids still reachable for the erases at {failed:?}")));
        }
        if !unfinished.is_empty() {
            return Err(Anomaly::from_code(crate::errors::ERASE_AUDIT_UNFINISHED,
                format!("The audit after {issuer}'s erase job read its page budget before finishing the erases at {unfinished:?}")));
        }
        if !behind.is_empty() {
            return Err(Anomaly::from_code(crate::errors::ERASE_RECOVERY_BEHIND,
                format!("Outstanding sends, recovery copies or archived image reviews still hold {issuer}'s erases at {behind:?}")));
        }
        Self::pending_result(issuer, report)
    }

    fn pending_result(issuer: Uuid, report: PassReport) -> Result<BTreeMap<u64, EraseOutcome>> {
        let PassReport { staged_pending, retired_pending, unresolved, joined_pending, outcomes, .. } = report;
        // SHARD-v2 R53, R37: a staged part carrying an erased unit, or a protected payload whose key is not yet retired in both
        // regions, holds the receipt; the timer that ran this pass stays armed and runs it again, and pages near the deadline.
        if !staged_pending.is_empty() {
            return Err(Anomaly::from_code(crate::errors::ERASE_STAGING_HELD,
                format!("Staging of {issuer}'s family still holds an erased unit or an unretired payload key for the erases at {staged_pending:?}")));
        }
        if !retired_pending.is_empty() {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                format!("Disposal of a previously claimed family member for {issuer}'s erases at {retired_pending:?} has not settled")));
        }
        if !unresolved.is_empty() {
            return Err(Anomaly::from_code(crate::errors::ERASE_MEMBER_UNRESOLVED,
                format!("The unit postings of {issuer}'s erases wait for databases that have not resolved them, so many for each position: {unresolved:?}")));
        }
        if !joined_pending.is_empty() {
            return Err(Anomaly::from_code(crate::errors::ERASE_AUDIT_UNFINISHED,
                format!("A database joined {issuer}'s family during the pass for the erases at {joined_pending:?} on a root no pass has walked")));
        }
        Ok(outcomes)
    }

    /// Classifies the registered roots of each member and carries forward earlier members until disposal settles.
    async fn claim_window(
        &self, issuer: Uuid, members: &[plan::Member], earlier: &BTreeSet<[u8; 16]>, units: &[[u8; 32]],
    ) -> Result<ClaimWindow> {
        let plan = ErasePlan::over(&self.storage);
        let mut window = ClaimWindow::default();
        for member in members {
            let database = *member.database.as_bytes();
            if self.retained_may_hold_units(&plan, member, units).await? {
                window.holding.insert(database);
            } else {
                window.clear.insert(database);
            }
        }
        window.staged = self.staged_holding(issuer, members, units).await?;
        window.retired = earlier.iter().copied()
            .filter(|database| erasure_step::departed(window.holding.contains(database), window.clear.contains(database)))
            .collect();
        // An interrupted birth may acquire an image on retry. Do not permanently classify it as retired.
        let records = CollectionRecords::new(self.storage.store().as_ref());
        for database in &window.retired {
            let member = Uuid::from_bytes(*database);
            let admitted = records.disposal_admitted(member).await?;
            let settled = !admitted && records.disposal_settled(member).await?.is_some();
            if !erasure_step::can_retire(admitted, settled) {
                return Err(Anomaly::from_code(crate::errors::ERASE_PROGRESS,
                    format!("Custody member {member} has neither an image nor disposal admission")));
            }
        }
        Ok(window)
    }

    /// Checks each member's staging root and its protected payload keys, plus any unretired hot-epoch
    /// staged payload keys left behind by a declared-loss predecessor.
    async fn staged_holding(&self, issuer: Uuid, members: &[plan::Member], units: &[[u8; 32]]) -> Result<BTreeSet<[u8; 16]>> {
        let mut staged = BTreeSet::new();
        if units.is_empty() { return Ok(staged); }
        let store = self.storage.store().as_ref();
        let reader = rtdb_fold_persisted::history::StagingPageReader::new(store);
        let closed: BTreeSet<_> = units.iter().copied().map(rtdb_storage_encoding::key_id::KeyId).collect();
        let records = CollectionRecords::new(store);
        let mut member_ids = BTreeSet::new();
        for member in members {
            member_ids.insert(member.database);
            let root = member.catalog.staging_image()?;
            if root.carries_units(&reader, &self.storage.options().memory, &closed).await? {
                staged.insert(*member.database.as_bytes());
            }
            let held = root.protected_payloads(&reader).await?;
            let mut walk = rtdb_blob::ListingWalk::begin();
            while let Some(page) = records.staged_payload_page(member.database, &mut walk).await? {
                if page.iter().any(|payload| erasure_step::staging_hit(held.contains(&payload.address), payload.units.intersects(&closed))) {
                    staged.insert(*member.database.as_bytes());
                    break;
                }
            }
        }
        self.lost_staging(issuer, &member_ids, closed, staged).await
    }

    /// Adds to `staged` each lost predecessor whose staged payloads carry one of the erased units.
    async fn lost_staging(
        &self, issuer: Uuid, member_ids: &BTreeSet<Uuid>, closed: BTreeSet<rtdb_storage_encoding::key_id::KeyId>,
        mut staged: BTreeSet<[u8; 16]>,
    ) -> Result<BTreeSet<[u8; 16]>> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        for lost in frames::lost_databases(store, issuer, member_ids.iter().copied()).await? {
            if member_ids.contains(&lost) { continue; }
            let mut walk = rtdb_blob::ListingWalk::begin();
            while let Some(page) = records.staged_payload_page(lost, &mut walk).await? {
                if page.iter().any(|payload| erasure_step::staging_hit(false, payload.units.intersects(&closed))) {
                    staged.insert(*lost.as_bytes());
                    break;
                }
            }
        }
        Ok(staged)
    }

    /// A negative claim covers the same retained roots the rewrite and audit read.
    async fn retained_may_hold_units(&self, plan: &ErasePlan<'_>, member: &plan::Member, units: &[[u8; 32]]) -> Result<bool> {
        for catalog in plan.retained_catalogs(member).await? {
            if self.may_hold_units(&catalog, units).await? { return Ok(true); }
        }
        Ok(false)
    }

    /// Whether a live file of `catalog`'s root may hold one of `units`, by the removal pass's verdict
    /// ([`rtdb_file_rewrite::unit_search::may_hold_units`]); every root that holds a file may, for an erase that closes no unit.
    async fn may_hold_units(&self, catalog: &rtdb_fold_persisted::catalog::BoundedCatalog, units: &[[u8; 32]]) -> Result<bool> {
        for table in catalog.tables() {
            let tries = catalog.tries(table).await?;
            for file in tries.files().iter().map(|entry| &entry.descriptor) {
                if units.is_empty() || rtdb_file_rewrite::unit_search::may_hold_units(file, units, self.storage.store(), &self.storage.options().memory).await?
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    async fn issuer_lineage_resolved(&self, issuer: Uuid) -> Result<bool> {
        match rtdb_unit_store::birth_records::lineage_of(self.storage.store().as_ref(), issuer).await {
            Err(error) if error.code == rtdb_unit_store::errors::LINEAGE_UNRESOLVED => Ok(false),
            founder => { founder?; Ok(true) }
        }
    }

    /// Records the settled disposal of `issuer` for each erase of `positions` that waits for a root of it, to be judged or to be
    /// searched by unit: no pass opens that root any more, and a receipt that relatives read would wait for it for good. A
    /// family without a birth record has lost the key that its records are sealed under, so nothing asks for them.
    async fn discharge_issuer(&self, issuer: Uuid, positions: impl Iterator<Item = u64>) -> Result<()> {
        if !self.issuer_lineage_resolved(issuer).await? { return Ok(()); }
        let store = self.storage.store().as_ref();
        let records = crate::progress::EraseProgressRecords::new(store, self.storage.domain_name());
        let mut owing = Vec::new();
        for position in positions {
            let evidence = records.evidence(issuer, position).await?;
            // An issuer that no pass covered gets no receipt either way, so its search is not asked for.
            let unsearched = evidence.covered.contains_key(&issuer)
                && evidence.owes_search(issuer, position, &erase_ledger::entry(store, self.storage.domain_name(), issuer, position).await?);
            if erasure_step::owes_discharge(evidence.database_owes_a_root(issuer), unsearched) { owing.push(position); }
        }
        if owing.is_empty() { return Ok(()); }
        let settled = self.settled_family_disposals(&BTreeSet::from([issuer])).await?;
        let Some(&end) = settled.as_ref().and_then(|settled| settled.get(&issuer)) else {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                format!("The disposal of {issuer} has not settled, and its erases at {owing:?} wait for a root of it")));
        };
        let disposed = crate::progress::EraseProgress::Disposed { db: *issuer.as_bytes(), end };
        let facts: Vec<_> = owing.into_iter().map(|position| (position, disposed.clone())).collect();
        self.storage.record_progress(issuer, &facts).await
    }

    /// Disposal evidence covers a departed member only after its regional key leases have elapsed.
    async fn settled_family_disposals(&self, retired: &BTreeSet<Uuid>) -> Result<Option<BTreeMap<Uuid, u64>>> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let mut receipts = Vec::new();
        for &database in retired {
            let Some(receipt) = records.disposal_settled(database).await? else { return Ok(None) };
            receipts.push((database, receipt));
        }
        if receipts.is_empty() { return Ok(Some(BTreeMap::new())) }
        let now = self.time.observe().await?;
        if !receipts.iter().all(|(_, receipt)| receipt.lease_deadline.judge(now) == Verdict::Past) { return Ok(None); }
        self.cleared_disposals(receipts, now).await
    }

    /// Clears what each ended member can still store and credits its disposal, or `None` while one is not clear.
    async fn cleared_disposals(
        &self, receipts: Vec<(Uuid, rtdb_reclaim_ledger::collection::DisposalSettled)>, now: rtdb_reclaim_ledger::deadline::Observation,
    ) -> Result<Option<BTreeMap<Uuid, u64>>> {
        let mut covered = BTreeMap::new();
        for (database, receipt) in &receipts {
            // A writer that the End cut off can still store a file, a staged payload or an index page that no head names. It loses
            // its keys and then its last request ends, so the listings that discharge the erase come after both.
            let cleared = self.clear_late_writes(*database, receipt, now).await?.map(|()| true);
            let Some((member, end)) = erasure_step::disposal_credit(*database, receipt.end, cleared) else { return Ok(None) };
            covered.insert(member, end);
        }
        Ok(Some(covered))
    }

    async fn check_disposed_archive(&self, issuer: Uuid) -> Result<Option<ArchiveVisit>> {
        let Some(disposed) = CollectionRecords::new(self.storage.store().as_ref()).disposal_settled(issuer).await? else {
            return Ok(None);
        };
        let past = disposed.lease_deadline.judge(self.time.observe().await?) == Verdict::Past;
        Ok(Some(match erasure_step::disposed_archive_action(past) {
            erasure_step::DisposedArchiveAction::Done => ArchiveVisit::Done,
            erasure_step::DisposedArchiveAction::Pending => ArchiveVisit::Pending,
        }))
    }

    /// Run one exact invitation without requiring a live head or scanning the retirement prefix.
    /// A missing ledger or mask alone never discharges work.
    pub async fn resume_archive(&self, issuer: Uuid, position: u64, turn: u64) -> Result<ArchiveVisit> {
        let store = self.storage.store().as_ref();
        if let Some(visit) = self.check_disposed_archive(issuer).await? {
            return Ok(visit);
        }
        let marks = self.storage.masking_marks().ok_or_else(|| {
            Anomaly::from_code(crate::errors::ERASE_PROGRESS, "An archive invitation requires the issuer's masking marks")
        })?;
        let entry = match marks.committed_entry(store, issuer, position).await {
            Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => return Ok(ArchiveVisit::Done),
            Err(error) => return self.paging(issuer, position, Err(error)).await,
            Ok(None) => return Ok(ArchiveVisit::Pending),
            Ok(Some(entry)) => entry,
        };
        // Until the receipt is published the erase is not purged, so a visit that cannot publish it is a failed pass.
        if entry.recovery_bucket.as_deref() != store.recovery_bucket() {
            self.page_outstanding(issuer, position, crate::errors::ERASE_RECOVERY_BEHIND.name).await;
            return Ok(ArchiveVisit::Pending);
        }
        self.publish_archive(marks, issuer, position, entry, turn).await
    }

    /// Publishes the receipt that `entry` awaits and settles what it leaves owed.
    async fn publish_archive(
        &self, marks: &erase_ledger::MaskingMarks, issuer: Uuid, position: u64, entry: erase_ledger::Entry, turn: u64,
    ) -> Result<ArchiveVisit> {
        let store = self.storage.store().as_ref();
        // The proposal may be older than a write or a failed audit of a pass. Then it is withdrawn, and a status proposes
        // again once an audit has passed. A failure recorded after this read withdraws the proposal itself.
        let published = async {
            let archive = marks.purge_archive(store);
            let progress = crate::progress::EraseProgressRecords::new(store, self.storage.domain_name());
            if progress.evidence(issuer, position).await?.waits_for_audit() {
                archive.withdraw(issuer, position, &entry).await
            } else {
                archive.publish(issuer, position, &entry).await
            }
        }.await;
        let Some(receipt) = self.paging(issuer, position, published).await? else {
            match erasure_w29_step::unreceipted(marks.purge_archive(store).given_up(issuer, position).await?) {
                Unreceipted::Done => return Ok(ArchiveVisit::Done),
                Unreceipted::AuditOwed => self.page_outstanding(issuer, position, crate::errors::ERASE_AUDIT_FAILED.name).await,
            };
            return Ok(ArchiveVisit::Pending);
        };
        Ok(if self.settle_archived(&receipt, turn).await? { ArchiveVisit::Reviewed } else { ArchiveVisit::Pending })
    }

    /// The turn chooses work only. Every caller, including ordered retirement,
    /// needs the same whole-cut barrier against the checked archive.
    pub(in crate::passes) async fn settle_archived(
        &self, receipt: &rtdb_erase_ledger::purge_archive::ArchivedPurge, turn: u64,
    ) -> Result<bool> {
        let issuer = Uuid::from_bytes(receipt.erased.basis.database_id());
        let position = receipt.erased.basis.position();
        let store = self.storage.store().as_ref();
        let records = crate::progress::EraseProgressRecords::new(store, self.storage.domain_name());
        let evidence = records.evidence(issuer, position).await?;
        let Some(mask) = receipt.evidence.family_mask_digest else { return Ok(false) };
        if erasure_w31_step::lacks_evidence(!evidence.covered.contains_key(&issuer), !evidence.audits.passed_under(&mask)) {
            return Ok(false);
        }
        let entry = erase_ledger::entry(store, self.storage.domain_name(), issuer, position).await?;
        if evidence.owes_search(issuer, position, &entry) { return Ok(false); }
        let offer = self.offer_archive_work(issuer, position, &evidence, turn);
        let (offered, followed) = bijection_effects::join2(offer, self.confirm_recovery(issuer, position, &evidence, turn)).await;
        let (lost, members) = offered?;
        if !followed? { return Ok(false); }
        let lower = self.time.observe().await?.lower().0;
        if !evidence.reader_leases_expired(lower) { return Ok(false); }
        let current = records.evidence(issuer, position).await?;
        let current_lost = frames::lost_databases(store, issuer, current.covered.keys().copied()).await?;
        Ok(Self::archive_stands(&evidence, &current, &mask, lower, lost == current_lost, &members))
    }

    /// Offer work even when confirmation stalls on another member.
    async fn offer_archive_work(
        &self, issuer: Uuid, position: u64, evidence: &crate::progress::EraseEvidence, turn: u64,
    ) -> Result<(BTreeSet<Uuid>, BTreeSet<Uuid>)> {
        let store = self.storage.store().as_ref();
        let digest = evidence.keyrings_digest();
        let lost = frames::lost_databases(store, issuer, evidence.covered.keys().copied()).await?;
        let members: BTreeSet<_> = evidence.covered.keys().chain(&lost).copied().collect();
        let mut missing: Vec<_> = members.iter().copied().filter(|&member| {
            let missing_images = !evidence.images_retired_for(member, digest);
            let missing_frames = !evidence.frames_destroyed(member);
            erasure_step::member_needs_archive_review(!missing_images, self.follow_ups.is_some(), !missing_frames)
        }).collect();
        crate::progress::prioritize_review(&mut missing, turn);
        if let Some(dues) = &self.follow_ups {
            let arms = missing.into_iter().take(2).map(|member| {
                dues.arm_frames(DestroyFrames { issuer, position, member, due: Timestamp(0) })
            });
            for result in bijection_effects::join_all(arms).await {
                result?;
            }
        } else if let Some(&member) = missing.first() {
            self.review_member_images(member, None, issuer, position).await?;
        }
        Ok((lost, members))
    }

    fn archive_stands(
        evidence: &crate::progress::EraseEvidence, current: &crate::progress::EraseEvidence, mask: &[u8; 32],
        lower: i64, same_losses: bool, members: &BTreeSet<Uuid>,
    ) -> bool {
        let digest = evidence.keyrings_digest();
        erasure_step::archive_barrier(
            erasure_step::recovery_confirmed(current.keyrings_digest() == digest, current.recovery_settled()),
            current.recovery_in_step.get(&digest) == evidence.recovery_in_step.get(&digest),
            current.reader_leases_expired(lower),
            erasure_step::stable_coverage(current.covered == evidence.covered, same_losses, current.covered_from == evidence.covered_from),
            erasure_step::archive_audit_stands(current.audits.passed_under(mask), current.audits.failures() == evidence.audits.failures()),
            members.iter().all(|member| erasure_step::member_cleared(current.frames_destroyed(*member), current.images_retired_for(*member, digest))),
        )
    }

    /// Settles every keyring the erase at `position` recorded, in any pass, in the key home's two regions, and records
    /// the set once each settled. Answers whether it did. Runs after this pass's swap and before audit. A
    /// settle that answers afterwards confirms them in the recovery region too; a keyring collection retired counts only
    /// once both regions hold its tombstone. The serving region's punctures alone purge nothing: the erase stays pending
    /// until this holds (round 28 G4).
    ///
    /// A recorded keyring the serving region does not hold refuses `rtdb/unit-key-missing`: a keyring is never deleted,
    /// only retired, so its absence is key-home drift, and the key home follows only what the serving region holds,
    /// leaving nothing to confirm the recovery region's copy is gone. The erase stays owed and the pass fails.
    async fn settle_recovery(&self, issuer: Uuid, position: u64) -> Result<bool> {
        let domain = self.storage.domain_name();
        let evidence = crate::progress::EraseProgressRecords::new(self.storage.store().as_ref(), domain).evidence(issuer, position).await?;
        self.confirm_recovery(issuer, position, &evidence, 0).await
    }

    /// A maintenance edit can advance the primary without changing the
    /// registered floor or digest. Reuse the reader wait only after follow.
    async fn confirm_recovery(
        &self, issuer: Uuid, position: u64, evidence: &crate::progress::EraseEvidence, turn: u64,
    ) -> Result<bool> {
        if !evidence.settle_keyrings(self.storage.units(), turn).await? {
            return Ok(false);
        }
        let domain = self.storage.domain_name();
        if !evidence.recovery_settled() {
            self.record(issuer, position, &crate::progress::EraseProgress::RecoveryInStep {
                keyrings: evidence.keyrings_digest(),
                lease_until: rtdb_reclaim_ledger::deadline::Deadline::after_key_lease(self.time.observe().await?)?.as_micros(),
            }).await?;
        }
        // A new attempt on an existing ring also invalidates a reused confirmation.
        let current = crate::progress::EraseProgressRecords::new(self.storage.store().as_ref(), domain)
            .evidence(issuer, position).await?;
        Ok(erasure_step::recovery_confirmed(current.keyrings_digest() == evidence.keyrings_digest(), current.recovery_settled()))
    }
}
