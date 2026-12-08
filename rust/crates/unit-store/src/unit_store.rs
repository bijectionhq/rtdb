//! A store whose units, the objects under `~objects/`, `catalog/`, `data/<domain>/erase-ledger/` and
//! `data/<domain>/patches/`, are sealed under
//! publication keyrings.
//! Reads open them under the keyring their header names; writes seal them under the publication the writer's handle
//! names.
//! An object of a plaintext [`KeyFamily`] passes through unchanged, and a key in no family is refused.
//! With [`ReadTiers`], units are read through the node's disk cache and its zone's peers as stored, sealed; every other
//! object is read from the provider alone.
//!
//! A unit is never offered as a local file (see `local_file`), so a scan reads its ranges through the store and opens
//! only the frames it covers. With a [`PlaintextCache`], a whole unit's opened bytes are kept for the lease of the
//! keyring that opened them (DEC-E6).

use rtdb_store::ObjectStore as _;
use std::{ops::Range, path::Path, sync::Arc, time::Duration};
use crate::{ReservedReads, publication::{TagOrigin, UploadTag, WriterEpoch}};

use async_trait::async_trait;
use bytes::Bytes;
use keyhome::Keyring;
use rtdb_columnar::page_layout::{self, ObjectForm};
use rtdb_budget::kernel::{KeyringId, LineageId, UnitSeal};

pub use super::plaintext_cache::PlaintextTier;
use super::plaintext_cache::{CacheInsertion, EntryTag, ExpectedDigest, PlaintextCache};
use crate::{keyrings::ObjectErasure, keyrings::PublicationKeys, keyrings::UnitKeyrings, unit, unit::FIXED_BYTES, unit::UnitHeader};
use rtdb_store::{
    ExpectedObject, ObjectRead, Condition, StoredObject, UploadStaging, digest_mismatch, sha256,
    fork_upload::staging::WritingForkStaging,
};
use rtdb_blob::{ReadContext, ReadContextSource, error::Error, key::ObjectKey, error::Result};
use crate::unit_name::{FamilySpace, KeyFamily, UnitName};
use crate::page_view::{PageView, UnitSource};
use crate::{ObjectStore, SealedPages, StoredUnit};
use rtdb_read_tiers::ReadTiers;

/// A unit sealed under a publication keyring leased for it, ready to store. Only a [`Sealer`] builds one, and
/// [`UnitStore`] writes a unit's family to its inner store from nothing else.
struct SealedUnit {
    name: UnitName,
    body: SealedBody,
    stored: StoredUnit,
}

enum SealedBody {
    Bytes(Bytes),
    File(tempfile::NamedTempFile),
}

/// One publication's sealer: each unit it seals takes its ordinal and a fresh lease of the publication's keyring from
/// [`PublicationKeys::assign`], checked again before each chunk is encrypted and leased again if it has ended, so
/// nothing is sealed under a keyring retired or a lineage destroyed past `L_KEY`.
struct Sealer<'a> {
    keys: &'a PublicationKeys,
}

impl Sealer<'_> {
    async fn seal(&self, name: UnitName, form: ObjectForm, plaintext: &Bytes) -> Result<SealedUnit> {
        let key = name.key();
        let layout = page_layout::of(form, plaintext).map_err(|error| malformed(key, error))?;
        let mut assigned = self.keys.assign(key).await?;
        for _ in 0..SEAL_ATTEMPTS {
            assigned = self.keys.renewed(key, assigned).await?;
            let seal = assigned.seal;
            let Ok(sealed) = unit::seal(&assigned, seal, key, &layout, plaintext)? else { continue };
            let stored = StoredUnit {
                sha256: sha256(&sealed), length: plaintext.len() as u64,
                sealed: Some(SealedPages { seal, pages: layout.page_count() as u32 }),
            };
            return Ok(SealedUnit { name, body: SealedBody::Bytes(sealed), stored });
        }
        Err(lease_ended(key))
    }

    /// The blocking job can start, or block on the tempfile and the file's reads, after the lease it was handed has
    /// ended; the seal stops at the first chunk whose lease has ended and hands the assignment back to be leased again.
    async fn seal_file(&self, name: UnitName, form: ObjectForm, source: &Path) -> Result<SealedUnit> {
        let mut assigned = self.keys.assign(name.key()).await?;
        for _ in 0..SEAL_ATTEMPTS {
            assigned = self.keys.renewed(name.key(), assigned).await?;
            let seal = assigned.seal;
            let (object, path) = (name.key().clone(), source.to_path_buf());
            let attempt = tokio::task::spawn_blocking(move || -> Result<_> {
                use std::io::{Seek, SeekFrom};
                let io = |error| Error::io(&path, error);
                let mut plaintext = std::fs::File::open(&path).map_err(io)?;
                let length = plaintext.metadata().map_err(io)?.len();
                let layout = page_layout::of_reader(form, &mut plaintext, length).map_err(|error| malformed(&object, error))?;
                plaintext.seek(SeekFrom::Start(0)).map_err(io)?;
                if !assigned.has_live_lease() { return Ok(Err(assigned)) }
                let mut sealed = tempfile::NamedTempFile::new().map_err(io)?;
                let Ok((sha256, _)) = unit::seal_stream(&assigned, seal, &object, &layout, &mut plaintext, sealed.as_file_mut())?
                else { return Ok(Err(assigned)) };
                sealed.as_file().sync_all().map_err(io)?;
                Ok(Ok((sealed, sha256, length, layout.page_count() as u32)))
            }).await.map_err(|error| Error::Task(error.to_string()))??;
            match attempt {
                Ok((sealed, sha256, length, pages)) => {
                    let stored = StoredUnit { sha256, length, sealed: Some(SealedPages { seal, pages }) };
                    return Ok(SealedUnit { name, body: SealedBody::File(sealed), stored });
                }
                Err(ended) => assigned = ended,
            }
        }
        Err(lease_ended(name.key()))
    }

    async fn seal_scratch(&self, name: UnitName, form: ObjectForm, source: &rtdb_scratch::ScratchFile) -> Result<SealedUnit> {
        let mut assigned = self.keys.assign(name.key()).await?;
        for _ in 0..SEAL_ATTEMPTS {
            assigned = self.keys.renewed(name.key(), assigned).await?;
            let seal = assigned.seal;
            let (object, scratch) = (name.key().clone(), source.clone());
            let attempt = tokio::task::spawn_blocking(move || -> Result<_> {
                use std::io::{Seek, SeekFrom};
                let io = |error| Error::io(scratch.path(), error);
                let length = scratch.len();
                let mut reader = scratch.open().map_err(io)?;
                let layout = page_layout::of_reader(form, &mut reader, length).map_err(|error| malformed(&object, error))?;
                reader.seek(SeekFrom::Start(0)).map_err(io)?;
                if !assigned.has_live_lease() { return Ok(Err(assigned)) }
                let mut sealed = tempfile::NamedTempFile::new().map_err(io)?;
                let Ok((sha256, _)) = unit::seal_stream(&assigned, seal, &object, &layout, &mut reader, sealed.as_file_mut())?
                else { return Ok(Err(assigned)) };
                sealed.as_file().sync_all().map_err(io)?;
                Ok(Ok((sealed, sha256, length, layout.page_count() as u32)))
            }).await.map_err(|error| Error::Task(error.to_string()))??;
            match attempt {
                Ok((sealed, sha256, length, pages)) => {
                    let stored = StoredUnit { sha256, length, sealed: Some(SealedPages { seal, pages }) };
                    return Ok(SealedUnit { name, body: SealedBody::File(sealed), stored });
                }
                Err(ended) => assigned = ended,
            }
        }
        Err(lease_ended(name.key()))
    }
}

/// How many times a unit is sealed before a keyring lease that keeps ending first refuses it.
const SEAL_ATTEMPTS: usize = 2;

/// The refusal of a seal whose publication keyring's lease ended before encryption, after it was leased again.
fn lease_ended(key: &ObjectKey) -> Error {
    Error::Remote { key: key.to_string(), message: "The publication keyring's lease ended before the object was sealed".into() }
}



fn malformed(key: &ObjectKey, error: rtdb_value::error::Anomaly) -> Error {
    Error::MalformedUnit { key: key.to_string(), reason: error.message.unwrap_or(error.code) }
}

/// Whether `key` names a unit, refusing a key in no family.
fn sealed_family(key: &ObjectKey) -> Result<bool> { Ok(KeyFamily::of(key)?.sealed()) }

/// Refuses a raw write to `key` unless it is in a plaintext family: a sealed family is written only as a unit, through
/// `put_unit`, so its bytes reach the inner store only sealed.
fn raw_family(key: &ObjectKey) -> Result<()> {
    if sealed_family(key)? { return Err(Error::InvalidKey(key.to_string())); }
    Ok(())
}

/// A unit opened under a keyring lease, with an insertion for the cache that admitted it.
struct Leased {
    plaintext: Bytes,
    lineage: LineageId,
    until: Duration,
    insertion: Option<(CacheInsertion, [u8; 32])>,
}

/// What a cached or peer-served copy opened to.
enum Opened { Verified(Leased), Mismatched }

/// The publication a writer seals under, and the origin tag it records each upload with.
#[derive(Clone)]
struct Sealing {
    keys: Arc<PublicationKeys>,
    tag: Option<UploadTag>,
}

#[derive(Clone)]
pub struct UnitStore {
    inner: UnitInner,
    keys: Arc<UnitKeyrings>,
    sealing: Option<Sealing>,
    fork_staging: Option<WritingForkStaging>,
    tiers: Option<Arc<ReadTiers>>,
    plaintext: Option<Arc<PlaintextCache>>,
    lineage: Option<LineageId>,
    read_ctx: ReadContextSource,
}

impl UnitStore {
    /// Opens a unit store over `inner` and `keys` with the chosen [`PlaintextTier`].
    ///
    /// Opening a unit store binds its plaintext tier at open time so no caller can attach or bypass
    /// a tier later (Pass L §3.3, invariant 16).
    pub fn open(
        inner: Arc<dyn ObjectStore>,
        keys: Arc<UnitKeyrings>,
        plaintext: PlaintextTier,
    ) -> Result<Self> {
        let plaintext = match plaintext {
            PlaintextTier::Off => None,
            PlaintextTier::On { config, budget, page_lock } => {
                PlaintextCache::enable(&config, budget, page_lock)?
            }
        };
        Ok(Self {
            inner: UnitInner::Legacy(inner),
            keys,
            sealing: None,
            fork_staging: None,
            tiers: None,
            plaintext,
            lineage: None,
            read_ctx: ReadContextSource::fixed(ReadContext::foreground()),
        })
    }

    /// Consumes a provider leaf's [`rtdb_blob::OpenedProvider`], moving its private
    /// [`rtdb_blob::UnitSpace`] permanently inside `UnitStore` and returning the remaining
    /// disjoint spaces ([`rtdb_blob::ProviderSpaces`]) alongside the opened store
    /// (Pass L §3.1, §3.3, invariant 5).
    ///
    /// Sealed families write ONLY through [`UnitStore::put_unit`]/[`UnitStore::put_unit_file`]
    /// into the private `UnitSpace`; non-unit families route strictly to `ImmutableSpace` or
    /// `RegisterSpace`, and generic `put_file` is refused.
    pub fn open_provider(
        opened: rtdb_blob::OpenedProvider,
        keys: Arc<UnitKeyrings>,
        plaintext: PlaintextTier,
    ) -> Result<(Self, rtdb_blob::ProviderSpaces)> {
        let plaintext = match plaintext {
            PlaintextTier::Off => None,
            PlaintextTier::On { config, budget, page_lock } => {
                PlaintextCache::enable(&config, budget, page_lock)?
            }
        };
        opened.open_units(|units, immutable, registers| {
            let backend = Arc::new(ProviderBackend { units, immutable, registers });
            Ok(Self {
                inner: UnitInner::Provider(backend),
                keys,
                sealing: None,
                fork_staging: None,
                tiers: None,
                plaintext,
                lineage: None,
                read_ctx: ReadContextSource::fixed(ReadContext::foreground()),
            })
        })
    }

    fn with_read_context_source(&self, source: &ReadContextSource) -> Self {
        let read_ctx = self.read_ctx.overlay(source);
        let inner = self.inner.with_read_context_source(source);
        Self { inner, read_ctx, ..self.clone() }
    }

    /// Attaches a node-local [`rtdb_read_tiers::DiskCache`] as sealed-byte read tiers over this
    /// store's underlying provider without exposing `UnitSpace`.
    pub fn with_disk_cache(self, cache: Arc<rtdb_read_tiers::DiskCache>, namespace: ObjectKey) -> Self {
        let blob: Arc<dyn rtdb_blob::BlobStore> = Arc::new(UnitInnerBlob(self.inner.clone()));
        let tiers = Arc::new(ReadTiers::new(cache, namespace, blob, rtdb_blob::IoRegion::new()));
        Self { tiers: Some(tiers), ..self }
    }

    /// The same store, refusing `rtdb/foreign-keyring` on every read of a unit sealed under a keyring outside the fork
    /// family `lineage`.
    pub fn confined_to(self, lineage: LineageId) -> LineageStore {
        LineageStore { units: Self { lineage: Some(lineage), ..self }, lineage }
    }

    /// Punctures every page of `object` in the keyring `seal` names, and drops this node's plaintext of it before
    /// returning; every other node stops serving it once its lease of the keyring ends.
    pub async fn puncture_object(&self, object: &ObjectKey, seal: UnitSeal) -> Result<()> {
        let punctured = self.keys.puncture_object(object, seal).await;
        self.forget_objects([object]);
        punctured
    }

    /// Applies `edits` to the keyring `ring` names, as [`UnitKeyrings::erase`] does, and drops this node's plaintext of
    /// every object they name before returning.
    pub async fn erase(&self, ring: KeyringId, edits: &[ObjectErasure]) -> Result<()> {
        let erased = self.keys.erase(ring, edits).await;
        self.forget_objects(edits.iter().map(|edit| &edit.object));
        erased
    }

    fn forget_objects<'a>(&self, objects: impl IntoIterator<Item = &'a ObjectKey>) {
        if let Some(cache) = &self.plaintext { cache.evict_objects(objects); }
    }

    /// `key`'s plaintext from the cache, while the lease of the keyring that opened it runs.
    fn cached(&self, key: &ObjectKey, expected: Option<ExpectedDigest<'_>>) -> Option<Bytes> {
        let cache = self.plaintext.as_ref().filter(|_| KeyFamily::of(key).is_ok_and(KeyFamily::cacheable))?;
        cache.get(key, self.keys.now(), expected, self.lineage)
    }

    /// Keeps `key`'s verified plaintext for the lease of the keyring that opened it, and returns it.
    fn remember(&self, key: &ObjectKey, leased: Leased) -> Bytes {
        if let (Some(cache), Some((insertion, sealed_digest))) =
            (&self.plaintext, &leased.insertion)
        {
            cache.insert(
                insertion,
                key,
                &leased.plaintext,
                *sealed_digest,
                EntryTag { lineage: leased.lineage },
                leased.until,
            );
        }
        leased.plaintext
    }

    /// The same store, reading its units through `tiers`, which read `inner`.
    pub fn with_read_tiers(self, tiers: Arc<ReadTiers>) -> Self {
        Self { tiers: Some(tiers), ..self }
    }

    /// The tiers `key` is read through, when it may be read from a copy.
    fn tiers(&self, key: &ObjectKey) -> Option<&Arc<ReadTiers>> {
        self.tiers.as_ref().filter(|_| KeyFamily::of(key).is_ok_and(KeyFamily::cacheable))
    }

    /// `read` of a unit through its tiers, then from the provider alone, with the copy forgotten, when what the tiers
    /// served does not open. A punctured page is refused whichever copy is read.
    async fn tiered<'a, T, F, R>(&'a self, key: &'a ObjectKey, read: F) -> Result<T>
    where F: Fn(ByteSource<'a>) -> R, R: std::future::Future<Output = Result<T>> {
        let Some(tiers) = self.tiers(key) else {
            return read(ByteSource::Direct(&self.inner, &self.read_ctx)).await;
        };
        match read(ByteSource::Tiered(tiers, &self.read_ctx)).await {
            Err(Error::CorruptUnit { .. }) => {
                tiers.forget(key);
                read(ByteSource::Direct(&self.inner, &self.read_ctx)).await
            }
            result => result,
        }
    }

    async fn opened(&self, key: &ObjectKey, sealed: &[u8], expected: &[u8; 32]) -> Result<Opened> {
        match self.open_leased(key, sealed).await {
            Ok(leased) if sha256(&leased.plaintext) == *expected => Ok(Opened::Verified(leased)),
            Ok(_) | Err(Error::CorruptUnit { .. }) => Ok(Opened::Mismatched),
            Err(error) => Err(error),
        }
    }

    pub fn keys(&self) -> &Arc<UnitKeyrings> {
        &self.keys
    }

    /// Bytes of opened plaintext currently held in this store's plaintext tier (zero when the tier is off).
    pub fn plaintext_resident_bytes(&self) -> usize {
        self.plaintext.as_ref().map_or(0, |cache| cache.resident_bytes())
    }

    /// The backing provider's byte length of a concrete stored object.
    pub async fn physical_size(&self, key: &ObjectKey) -> Result<u64> {
        let ctx = self.read_ctx.current();
        Ok(self.inner.head_fresh(key, &ctx).await?.size)
    }

    /// The same store, forwarding `staging` on every upload to its backing provider.
    pub fn with_fork_staging(&self, staging: WritingForkStaging) -> Self {
        Self { fork_staging: Some(staging), ..self.clone() }
    }

    /// The same store, sealing units with the publication `keys` and tagging objects, catalog pages and adapter
    /// evidence with `tag` before upload.
    pub fn sealing(&self, keys: Arc<PublicationKeys>, tag: UploadTag) -> Arc<dyn ObjectStore> {
        Arc::new(Self { sealing: Some(Sealing { keys, tag: Some(tag) }), ..self.clone() })
    }

    #[cfg(test)]
    pub(crate) fn untagged_sealing(&self, keys: Arc<PublicationKeys>) -> Arc<dyn ObjectStore> {
        Arc::new(Self { sealing: Some(Sealing { keys, tag: None }), ..self.clone() })
    }

    /// An untagged writer under a new publication keyring of the fork family `lineage`.
    #[cfg(test)]
    pub(crate) fn untagged_publication(&self, lineage: rtdb_budget::kernel::LineageId) -> Arc<dyn ObjectStore> {
        self.untagged_sealing(Arc::new(PublicationKeys::new(Arc::clone(&self.keys), lineage)))
    }

    /// The publication `key` is sealed under, after tagging `key` when collection lists its family. Only a handle
    /// from [`UnitStore::sealing`] carries a tag, so every other store refuses those families.
    async fn sealer(&self, name: &UnitName) -> Result<Sealer<'_>> {
        let key = name.key();
        if PageView::parse(key)?.is_some() { return Err(Error::InvalidKey(key.to_string())) }
        let unsealed = || Error::Task(format!("Unit {key} is written only under a publication keyring"));
        let keys = match (KeyFamily::of(key)?, &self.sealing) {
            (KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::AdapterEvidence, Some(sealing)) => {
                if let Some(tag) = &sealing.tag {
                    tag.tag(key, sealing.keys.ring()).await?;
                }
                Ok(sealing.keys.as_ref())
            }
            (KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::AdapterEvidence, None) => Err(Error::UntaggedUpload { key: key.to_string() }),
            (KeyFamily::EraseLedger | KeyFamily::ErasurePatch | KeyFamily::EraseProgress, Some(sealing)) => Ok(sealing.keys.as_ref()),
            (KeyFamily::EraseLedger | KeyFamily::ErasurePatch | KeyFamily::EraseProgress, None) => Err(unsealed()),
            (KeyFamily::WrappedTokenKey | KeyFamily::RootOfPositions
                | KeyFamily::ManifestOfIds | KeyFamily::CollectionOfNames, _) => Err(Error::UnsealedKeyFamily { key: key.to_string() }),
        }?;
        Ok(Sealer { keys })
    }

    /// Stores `unit` create-only: the only write of a sealed family to the inner store. `None` when its key already
    /// holds an object, which the caller compares as a retry.
    async fn store(&self, unit: SealedUnit) -> Result<Option<StoredUnit>> {
        let key = unit.name.key();
        let keyring = unit.stored.sealed.map(|s| s.seal.ring());
        let origin = self
            .sealing
            .as_ref()
            .and_then(|s| s.tag.as_ref())
            .map_or(TagOrigin::Writer { epoch: WriterEpoch::GENESIS }, UploadTag::origin);
        let staging = self.fork_staging.as_ref().map_or(UploadStaging::Plain, UploadStaging::Fork);
        let written = match &unit.body {
            SealedBody::Bytes(sealed) => self.inner.put_sealed(key, sealed.clone(), origin, keyring, staging).await,
            SealedBody::File(sealed) => self.inner.put_sealed_file(key, sealed.path(), origin, keyring, staging).await,
        };
        match written {
            Ok(()) => Ok(Some(unit.stored)),
            Err(Error::ConflictingObject(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn keyring(&self, key: &ObjectKey, seal: UnitSeal) -> Result<Arc<Keyring>> {
        Ok(self.lease(key, seal).await?.0)
    }

    /// The keyring `seal` names, once it is a member of the lineage this store is confined to.
    async fn lease(&self, key: &ObjectKey, seal: UnitSeal) -> Result<(Arc<Keyring>, Duration)> {
        if self.lineage.is_some_and(|lineage| lineage != seal.lineage) {
            return Err(Error::ForeignKeyring { key: key.to_string() });
        }
        self.keys.lease(key, seal).await
    }

    async fn open_sealed(&self, key: &ObjectKey, sealed: &[u8]) -> Result<Bytes> {
        Ok(self.open_leased(key, sealed).await?.plaintext)
    }

    async fn open_leased(&self, key: &ObjectKey, sealed: &[u8]) -> Result<Leased> {
        let header = UnitHeader::parse(key, sealed)?;
        let insertion = self
            .plaintext
            .as_ref()
            .filter(|_| KeyFamily::of(key).is_ok_and(KeyFamily::cacheable))
            .map(|cache| cache.insertion());
        let (keyring, until) = self.lease(key, header.seal).await?;
        Ok(Leased {
            plaintext: unit::open(&keyring, key, sealed)?,
            lineage: header.seal.lineage,
            until,
            insertion: insertion.map(|permit| (permit, sha256(sealed))),
        })
    }

    /// A stored unit's header and chunk table: its fixed header, then the table it sizes.
    async fn header(source: ByteSource<'_>, key: &ObjectKey) -> Result<UnitHeader> {
        let fixed = source.read_range(key, 0..FIXED_BYTES as u64).await?;
        let table = unit::header_bytes(key, &fixed)?;
        if table == FIXED_BYTES { return UnitHeader::parse(key, &fixed); }
        let mut bytes = fixed.to_vec();
        bytes.extend_from_slice(&source.read_range(key, FIXED_BYTES as u64..table as u64).await?);
        UnitHeader::parse(key, &bytes)
    }

    /// The stored unit `source`'s header, read at the provider: its seal, its pages and the plaintext each covers.
    /// A page view's is its base unit's, whose pages and plaintext each covers it keeps.
    pub async fn header_of_source(&self, source: UnitSource<'_>) -> Result<UnitHeader> {
        let base = source.base();
        if !sealed_family(base)? { return Err(Error::Task(format!("{base} is not a unit"))); }
        Self::header(ByteSource::Direct(&self.inner, &self.read_ctx), base).await
    }

    /// The stored unit `key`'s header, read at the provider: its seal, its pages and the plaintext each covers.
    /// A page view's is its base unit's, whose pages and plaintext each covers it keeps.
    pub async fn header_of(&self, key: &ObjectKey) -> Result<UnitHeader> {
        if !sealed_family(key)? { return Err(Error::Task(format!("{key} is not a unit"))); }
        match PageView::parse(key)? {
            Some(view) => self.header_of_source(UnitSource::View(&view)).await,
            None => self.header_of_source(UnitSource::Unit(key)).await,
        }
    }

    /// What the stored unit `key` is sealed under, read from its header at the provider.
    pub async fn seal_of(&self, key: &ObjectKey) -> Result<UnitSeal> {
        Ok(self.header_of(key).await?.seal)
    }

    pub async fn publish_stored_names(&self, names: impl IntoIterator<Item = ObjectKey>) -> Result<()> {
        let mut rings = std::collections::BTreeMap::<KeyringId, std::collections::BTreeMap<u16, String>>::new();
        for key in names {
            let ctx = self.read_ctx.current();
            let sealed = self.inner.read_object(&key, ObjectRead::Fresh, &ctx).await?;
            let seal = UnitHeader::parse(&key, &sealed)?.seal;
            self.open_sealed(&key, &sealed).await?;
            match rings.entry(seal.ring()).or_default().entry(seal.object) {
                std::collections::btree_map::Entry::Vacant(slot) => { slot.insert(key.to_string()); }
                std::collections::btree_map::Entry::Occupied(slot) if slot.get() == key.as_str() => {}
                std::collections::btree_map::Entry::Occupied(_) => return Err(Error::ConflictingObject(key.to_string())),
            }
        }
        for (ring, names) in rings {
            self.keys.publish_names(ring, &names).await?;
        }
        Ok(())
    }

    /// `range` of `view`: each page its overlay names read from the patch page in its place, every other page from
    /// its base. A view is authenticated page by page by the seals it opens under, since its bytes match no one stored
    /// digest.
    pub async fn read_view_range(&self, view: &PageView, range: Range<u64>) -> Result<Bytes> {
        let base = view.base();
        let header = self.tiered(base, move |store| async move { Self::header(store, base).await }).await?;
        if range.start > range.end || range.end > header.length {
            return Err(Error::InvalidRange { key: base.to_string(), start: range.start, end: range.end, length: header.length });
        }
        let capacity = usize::try_from(range.end - range.start).map_err(|_| Error::Task("A view range exceeds addressable memory".into()))?;
        let mut bytes = bytes::BytesMut::with_capacity(capacity);
        let mut at = range.start;
        while at < range.end {
            let page = page_at(&header, base, at)?;
            let pages = page_range(&header, base, page)?;
            match view.pages().get(&page) {
                None => {
                    let mut end = range.end.min(pages.end);
                    let mut next = page + 1;
                    while end < range.end && !view.pages().contains_key(&next) {
                        end = range.end.min(page_range(&header, base, next)?.end);
                        next += 1;
                    }
                    bytes.extend_from_slice(&self.read_object(base, ObjectRead::Range(at..end)).await?);
                    at = end;
                }
                Some(patch) => {
                    let end = range.end.min(pages.end);
                    let patch_key = &patch.patch;
                    let patched = self.tiered(patch_key, move |store| async move { Self::header(store, patch_key).await }).await?;
                    let replaced = page_range(&patched, patch_key, patch.page)?;
                    if replaced.end - replaced.start != pages.end - pages.start {
                        return Err(Error::CorruptUnit { key: patch_key.to_string(), reason: format!("patch page {} differs in length from page {page} of {base}", patch.page) });
                    }
                    let from = replaced.start + (at - pages.start);
                    bytes.extend_from_slice(&self.read_object(patch_key, ObjectRead::Range(from..from + (end - at))).await?);
                    at = end;
                }
            }
        }
        Ok(bytes.freeze())
    }

    pub async fn view_length(&self, view: &PageView) -> Result<u64> {
        let base = view.base();
        Ok(self.tiered(base, move |store| async move { Self::header(store, base).await }).await?.length)
    }

    pub async fn read_view(&self, view: &PageView) -> Result<Bytes> {
        let length = self.view_length(view).await?;
        self.read_view_range(view, 0..length).await
    }

    /// Reads either a plain unit or a typed [`PageView`], whole or over `range`.
    pub async fn read_source(&self, source: UnitSource<'_>, range: Option<Range<u64>>) -> Result<Bytes> {
        match (source, range) {
            (UnitSource::Unit(key), None) => self.read_whole(key).await,
            (UnitSource::Unit(key), Some(range)) => self.read_range(key, range).await,
            (UnitSource::View(view), None) => self.read_view(view).await,
            (UnitSource::View(view), Some(range)) => self.read_view_range(view, range).await,
        }
    }

    /// Reads a unit from this node's cache, then the zone peer its rank prefers, then the provider, keeping a peer's
    /// copy only once it opens to `expected`; a copy that does not is forgotten and the next tier read.
    async fn open_expecting(&self, key: &ObjectKey, expected: &[u8; 32]) -> Result<Leased> {
        let tiers = self.tiers(key);
        if let Some(tiers) = tiers {
            if let Some(sealed) = tiers.local(key) {
                match self.opened(key, &sealed, expected).await? {
                    Opened::Verified(plaintext) => return Ok(plaintext),
                    Opened::Mismatched => tiers.forget(key),
                }
            }
            if let Some(sealed) = tiers.peer(key).await {
                match self.opened(key, &sealed, expected).await {
                    Ok(Opened::Verified(plaintext)) => {
                        tiers.keep(key, &sealed);
                        return Ok(plaintext);
                    }
                    _ => tracing::warn!(%key, "A zone peer's copy does not open to its expected digest; reading the provider"),
                }
            }
        }
        let ctx = self.read_ctx.current();
        let sealed = self.inner.read_object(key, ObjectRead::Whole, &ctx).await?;
        match self.opened(key, &sealed, expected).await? {
            Opened::Verified(plaintext) => {
                if let Some(tiers) = tiers {
                    tiers.keep(key, &sealed);
                }
                Ok(plaintext)
            }
            Opened::Mismatched => Err(digest_mismatch(key)),
        }
    }

    /// The tiered read [`ObjectRead::Sealed`] describes.
    async fn open_expecting_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<Leased> {
        let matches = |sealed: &Bytes| sha256(sealed) == expected.sha256;
        let tiers = self.tiers(key);
        if let Some(tiers) = tiers {
            if let Some(sealed) = tiers.local(key) {
                if matches(&sealed) { return self.open_leased(key, &sealed).await; }
                tiers.forget(key);
            }
            if expected.length.is_some() {
                self.prefetch_sealed(key, expected).await?;
                if let Some(sealed) = tiers.local(key) {
                    if matches(&sealed) { return self.open_leased(key, &sealed).await; }
                    tiers.forget(key);
                }
            } else if let Some(sealed) = tiers.peer(key).await {
                if matches(&sealed) {
                    tiers.keep(key, &sealed);
                    return self.open_leased(key, &sealed).await;
                }
                tracing::warn!(%key, "A zone peer's copy does not match its catalog digest; reading the provider");
            }
        }
        let ctx = self.read_ctx.current();
        let sealed = self.inner.read_object(key, ObjectRead::Whole, &ctx).await?;
        if !matches(&sealed) { return Err(digest_mismatch(key)); }
        if let Some(tiers) = tiers {
            tiers.keep(key, &sealed);
        }
        self.open_leased(key, &sealed).await
    }

    /// Accepts an existing unit as a completed retry when it opens to the same plaintext, whatever its salt or keyring.
    async fn existing(&self, key: &ObjectKey, plaintext: &[u8]) -> Result<StoredUnit> {
        let ctx = self.read_ctx.current();
        let sealed = self.inner.read_object(key, ObjectRead::Fresh, &ctx).await?;
        let header = UnitHeader::parse(key, &sealed)?;
        if &self.open_sealed(key, &sealed).await?[..] != plaintext {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        Ok(StoredUnit { sha256: sha256(&sealed), length: header.length, sealed: Some(SealedPages { seal: header.seal, pages: header.page_count() }) })
    }
}

/// A [`UnitStore`] confined to one fork family, which only [`UnitStore::confined_to`] makes.
/// Every fork of a family seals under the founder's lineage, so a fork child reads the units it inherits from its
/// ancestors, and a loss successor, itself a fork, reads its lost predecessor's; a unit of any other family is refused
/// `rtdb/foreign-keyring`, whether it is read from the provider, a disk or peer tier, or the plaintext cache.
#[derive(Clone)]
pub struct LineageStore {
    units: UnitStore,
    lineage: LineageId,
}

impl LineageStore {
    /// The fork family this store reads.
    pub fn lineage(&self) -> LineageId { self.lineage }

    /// The confined store, as an object store.
    pub fn store(&self) -> Arc<dyn ObjectStore> { Arc::new(self.units.clone()) }

    pub fn keys(&self) -> &Arc<UnitKeyrings> { self.units.keys() }

    /// The confined store, as a unit store.
    pub fn units(&self) -> &UnitStore { &self.units }

    /// The confined store, forwarding `staging` on every upload to its backing provider.
    pub fn with_fork_staging(&self, staging: WritingForkStaging) -> Self {
        Self { units: self.units.with_fork_staging(staging), lineage: self.lineage }
    }

    /// The confined store, sealing the units it writes under a new publication keyring of this fork family and tagging
    /// each published object and catalog page with `tag` before uploading it.
    pub fn publication(&self, tag: UploadTag) -> (Arc<PublicationKeys>, Arc<dyn ObjectStore>) {
        let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), self.lineage));
        (Arc::clone(&keys), self.units.sealing(keys, tag))
    }
}

impl UnitStore {
    async fn read_whole(&self, key: &ObjectKey) -> Result<Bytes> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.read_object(key, ObjectRead::Whole, &ctx).await;
        }
        if let Some(view) = PageView::parse(key)? { return self.read_view(&view).await }
        if let Some(plaintext) = self.cached(key, None) {
            return Ok(plaintext);
        }
        let leased = self.tiered(key, move |source| async move { self.open_leased(key, &source.read_whole(key).await?).await }).await?;
        Ok(self.remember(key, leased))
    }

    /// Reads a unit from this node's cache, then the zone peer its rank prefers, then the provider, keeping a peer's
    /// copy only once it opens to `expected`; a copy that does not is forgotten and the next tier read.
    async fn read_expecting(&self, key: &ObjectKey, expected: &[u8; 32]) -> Result<Bytes> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.read_object(key, ObjectRead::Expecting(expected), &ctx).await;
        }
        if let Some(view) = PageView::parse(key)? { return self.read_view(&view).await }
        if let Some(plaintext) = self.cached(key, Some(ExpectedDigest::Plaintext(expected))) {
            return Ok(plaintext);
        }
        let leased = self.open_expecting(key, expected).await?;
        Ok(self.remember(key, leased))
    }

    /// Reads a unit's stored bytes from this node's cache, then the zone peer its rank prefers, then the provider,
    /// taking the first copy that hashes to `expected` and dropping one that does not, and opens them.
    /// With its length known, the peer's copy is fetched in ranges by [`ObjectStore::prefetch_sealed`], whatever its
    /// size; without it, in one request of at most [`rtdb_read_tiers::peer_cache::MAX_PEER_RANGE_BYTES`].
    async fn read_sealed(
        &self,
        key: &ObjectKey,
        expected: &ExpectedObject,
    ) -> Result<Bytes> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.read_object(key, ObjectRead::Sealed(expected), &ctx).await;
        }
        if let Some(view) = PageView::parse(key)? { return self.read_view(&view).await }
        if let Some(plaintext) = self.cached(key, Some(ExpectedDigest::Sealed(&expected.sha256))) {
            return Ok(plaintext);
        }
        let leased = self.open_expecting_sealed(key, expected).await?;
        Ok(self.remember(key, leased))
    }

    async fn read_fresh(&self, key: &ObjectKey) -> Result<Bytes> {
        if let Some(view) = PageView::parse(key)? { return self.read_view(&view).await }
        let sealed = sealed_family(key)?;
        let ctx = self.read_ctx.current();
        let bytes = self.inner.read_object(key, ObjectRead::Fresh, &ctx).await?;
        if !sealed { return Ok(bytes); }
        self.open_sealed(key, &bytes).await
    }

    async fn read_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.read_object(key, ObjectRead::Range(range), &ctx).await;
        }
        if let Some(view) = PageView::parse(key)? { return self.read_view_range(&view, range).await }
        let range = &range;
        self.tiered(key, move |source| async move {
            let header = Self::header(source, key).await?;
            let frames = header.covering(key, range)?;
            if frames.is_empty() { return Ok(Bytes::new()); }
            let keyring = self.keyring(key, header.seal).await?;
            let sealed = source.read_range(key, header.physical(&frames)).await?;
            unit::open_range(&keyring, key, &header, range.clone(), &sealed)
        }).await
    }
}

#[async_trait]
impl rtdb_store::ObjectStore for UnitStore {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.head(key, &ctx).await;
        }
        if let Some(view) = PageView::parse(key)? {
            return Ok(StoredObject { key: key.clone(), size: self.view_length(&view).await? });
        }
        let length = self.tiered(key, move |store| async move { Ok(Self::header(store, key).await?.length) }).await?;
        Ok(StoredObject { key: key.clone(), size: length })
    }

    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.head_fresh(key, &ctx).await;
        }
        self.head(key).await
    }




    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        match read {
            ObjectRead::Whole => self.read_whole(key).await,
            ObjectRead::Expecting(expected) => self.read_expecting(key, expected).await,
            ObjectRead::Sealed(expected) => self.read_sealed(key, expected).await,
            ObjectRead::Fresh => self.read_fresh(key).await,
            ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
            ObjectRead::Range(range) => self.read_range(key, range).await,
        }
    }



    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
        raw_family(key)?;
        let ctx = self.read_ctx.current();
        self.inner.get_tagged(key, &ctx).await
    }
    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, precondition: Condition, staging: UploadStaging<'_>) -> Result<rtdb_store::PutOutcome> {
        raw_family(key)?;
        let staging = match staging {
            UploadStaging::Fork(staging) => UploadStaging::Fork(staging),
            UploadStaging::Plain => self.fork_staging.as_ref().map_or(UploadStaging::Plain, UploadStaging::Fork),
        };
        self.inner.put_if(key, bytes, precondition, staging).await
    }

    async fn settle_fork_upload(&self, upload: &rtdb_store::fork_upload::ForkUpload) -> Result<rtdb_store::fork_upload::UploadOutcome> {
        self.inner.settle_fork_upload(upload).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_store::Tag) -> Result<bool> {
        raw_family(key)?;
        self.inner.delete_tagged(key, tag).await
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path, staging: UploadStaging<'_>) -> Result<()> {
        raw_family(key)?;
        let staging = match staging {
            UploadStaging::Fork(staging) => UploadStaging::Fork(staging),
            UploadStaging::Plain => self.fork_staging.as_ref().map_or(UploadStaging::Plain, UploadStaging::Fork),
        };
        self.inner.put_file(key, source, staging).await
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        let ctx = self.read_ctx.current();
        self.inner.list(directory, &ctx).await
    }

    async fn list_page(&self, directory: &ObjectKey, after: Option<&ObjectKey>, limit: usize) -> Result<Vec<StoredObject>> {
        let ctx = self.read_ctx.current();
        self.inner.list_page(directory, after, limit, &ctx).await
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        KeyFamily::of(key)?;
        if PageView::parse(key)?.is_some() { return Err(Error::InvalidKey(key.to_string())) }
        let tiers = self.tiers(key);
        if let Some(tiers) = tiers { tiers.forget(key); }
        self.inner.delete(key).await?;
        if let Some(tiers) = tiers { tiers.forget(key); }
        Ok(())
    }

    fn bind_read_context(&self, source: &ReadContextSource) -> Option<Arc<dyn rtdb_store::ObjectStore>> {
        Some(Arc::new(self.with_read_context_source(source)))
    }
}

#[async_trait]
impl ObjectStore for UnitStore {
    async fn put_unit(&self, name: &UnitName, form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> {
        let unit = self.sealer(name).await?.seal(name.clone(), form, &bytes).await?;
        match self.store(unit).await? {
            Some(stored) => Ok(stored),
            None => self.existing(name.key(), &bytes).await,
        }
    }

    async fn put_unit_file(&self, name: &UnitName, form: ObjectForm, source: &Path) -> Result<StoredUnit> {
        let unit = self.sealer(name).await?.seal_file(name.clone(), form, source).await?;
        match self.store(unit).await? {
            Some(stored) => Ok(stored),
            None => {
                let plaintext = tokio::fs::read(source).await.map_err(|error| Error::io(source, error))?;
                self.existing(name.key(), &plaintext).await
            }
        }
    }

    async fn put_unit_scratch(&self, name: &UnitName, form: ObjectForm, source: &rtdb_scratch::ScratchFile) -> Result<StoredUnit> {
        let unit = self.sealer(name).await?.seal_scratch(name.clone(), form, source).await?;
        match self.store(unit).await? {
            Some(stored) => Ok(stored),
            None => {
                let scratch = source.clone();
                let plaintext = tokio::task::spawn_blocking(move || scratch.read_all())
                    .await
                    .map_err(|error| Error::Task(error.to_string()))?
                    .map_err(|error| Error::io(source.path(), error))?;
                self.existing(name.key(), &plaintext).await
            }
        }
    }

    fn bind_unit_read_context(&self, source: &ReadContextSource) -> Option<Arc<dyn ObjectStore>> {
        Some(Arc::new(self.with_read_context_source(source)))
    }
}

#[async_trait::async_trait]
impl ReservedReads for UnitStore {
    /// Fills this node's cache with a unit from the zone peer its rank prefers, in ranges, where the cache holds
    /// none of it and `expected` records its length; the copy is kept only once its stored bytes match.
    async fn prefetch_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<()> {
        if PageView::parse(key)?.is_some() { return Ok(()) }
        let (Some(tiers), Some(_)) = (self.tiers(key), expected.length) else { return Ok(()) };
        if tiers.holds(key) { return Ok(()) }
        // A unit's stored length follows from its fixed header; the fill checks the whole copy against `expected`.
        let Some(fixed) = tiers.peer_prefix(key, FIXED_BYTES as u64).await else { return Ok(()) };
        let Ok(stored) = unit::stored_length(key, &fixed) else { return Ok(()) };
        tiers.fill_from_peer(key, stored, &expected.sha256).await;
        Ok(())
    }

    /// Drops this node's sealed copy of a unit from its read tiers.
    async fn forget(&self, key: &ObjectKey) -> Result<()> {
        if let Some(tiers) = self.tiers(key) { tiers.forget(key); }
        Ok(())
    }
}

/// The page of `header` that holds byte `offset` of its plaintext.
fn page_at(header: &UnitHeader, key: &ObjectKey, offset: u64) -> Result<u32> {
    let (mut low, mut high) = (0, header.page_count());
    while low < high {
        let middle = low + (high - low) / 2;
        if page_range(header, key, middle)?.end <= offset { low = middle + 1 } else { high = middle }
    }
    if low == header.page_count() { return Err(Error::Task(format!("{key} holds no byte {offset}"))) }
    Ok(low)
}

fn page_range(header: &UnitHeader, key: &ObjectKey, page: u32) -> Result<Range<u64>> {
    header.page_range(page).ok_or_else(|| Error::CorruptUnit { key: key.to_string(), reason: format!("no page {page}") })
}

#[derive(Clone, Copy)]
enum ByteSource<'a> {
    Direct(&'a UnitInner, &'a ReadContextSource),
    Tiered(&'a ReadTiers, &'a ReadContextSource),
}

impl ByteSource<'_> {
    async fn read_whole(self, key: &ObjectKey) -> Result<Bytes> {
        match self {
            Self::Direct(store, ctx) => store.read_object(key, ObjectRead::Whole, &ctx.current()).await,
            Self::Tiered(tiers, ctx) => tiers.read_whole(key, &ctx.current()).await,
        }
    }

    async fn read_range(self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        match self {
            Self::Direct(store, ctx) => store.read_object(key, ObjectRead::Range(range), &ctx.current()).await,
            Self::Tiered(tiers, ctx) => tiers.read_range(key, range, &ctx.current()).await,
        }
    }
}

/// Private backend holding the provider's disjoint spaces once `UnitStore::open_provider` consumes
/// `OpenedProvider`. Only `UnitStore::store(SealedUnit)` writes to `units`.
struct ProviderBackend {
    units: rtdb_blob::UnitSpace,
    immutable: rtdb_blob::ImmutableSpace,
    registers: rtdb_blob::RegisterSpace,
}

#[derive(Clone)]
enum UnitInner {
    Legacy(Arc<dyn ObjectStore>),
    Provider(Arc<ProviderBackend>),
}

impl UnitInner {
    fn with_read_context_source(&self, source: &ReadContextSource) -> Self {
        match self {
            Self::Legacy(store) => Self::Legacy(crate::with_read_context_source(store, source)),
            Self::Provider(provider) => Self::Provider(Arc::clone(provider)),
        }
    }

    async fn put_sealed(&self, key: &ObjectKey, bytes: Bytes, origin: TagOrigin, keyring: Option<KeyringId>, staging: UploadStaging<'_>) -> Result<()> {
        match self {
            Self::Legacy(store) => store.put_staged(key, bytes, staging).await,
            Self::Provider(provider) => match staging {
                UploadStaging::Plain => {
                    let _ = provider.units.publish(key, bytes).await?;
                    Ok(())
                }
                UploadStaging::Fork(fork) => {
                    let _ = crate::publication::publish_fork_staged_bytes(
                        &provider.units,
                        &provider.immutable,
                        fork.child().0,
                        origin,
                        keyring,
                        key,
                        bytes,
                        fork,
                    )
                    .await?;
                    Ok(())
                }
            },
        }
    }

    async fn put_sealed_file(&self, key: &ObjectKey, source: &Path, origin: TagOrigin, keyring: Option<KeyringId>, staging: UploadStaging<'_>) -> Result<()> {
        match self {
            Self::Legacy(store) => store.put_file(key, source, staging).await,
            Self::Provider(provider) => match staging {
                UploadStaging::Plain => {
                    let _ = provider.units.publish_file(key, source).await?;
                    Ok(())
                }
                UploadStaging::Fork(fork) => {
                    let _ = crate::publication::publish_fork_staged_file(
                        &provider.units,
                        &provider.immutable,
                        fork.child().0,
                        origin,
                        keyring,
                        key,
                        source,
                        fork,
                    )
                    .await?;
                    Ok(())
                }
            },
        }
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<StoredObject> {
        match self {
            Self::Legacy(store) => crate::with_read_context(store, ctx).head(key).await,
            Self::Provider(provider) => match KeyFamily::of(key)?.space() {
                FamilySpace::Unit => {
                    let meta = provider.units.head(key, ctx).await?;
                    Ok(StoredObject { key: meta.key, size: meta.size })
                }
                FamilySpace::Immutable => {
                    let meta = provider.immutable.head(key, ctx).await?;
                    Ok(StoredObject { key: meta.key, size: meta.size })
                }
                FamilySpace::Register => match provider.registers.get_tagged(key, ctx).await? {
                    Some((bytes, _)) => Ok(StoredObject { key: key.clone(), size: bytes.len() as u64 }),
                    None => Err(Error::MissingObject(key.to_string())),
                },
            },
        }
    }

    async fn head_fresh(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<StoredObject> {
        match self {
            Self::Legacy(store) => crate::with_read_context(store, ctx).head_fresh(key).await,
            Self::Provider(_) => self.head(key, ctx).await,
        }
    }

    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>, ctx: &ReadContext) -> Result<Bytes> {
        match self {
            Self::Legacy(store) => crate::with_read_context(store, ctx).read_object(key, read).await,
            Self::Provider(provider) => {
                let range = match &read {
                    ObjectRead::Range(r) => Some(r.clone()),
                    _ => None,
                };
                let bytes = match KeyFamily::of(key)?.space() {
                    FamilySpace::Unit => provider.units.read(key, range, ctx).await?,
                    FamilySpace::Immutable => provider.immutable.read(key, range, ctx).await?,
                    FamilySpace::Register => {
                        let (all, _) = provider
                            .registers
                            .get_tagged(key, ctx)
                            .await?
                            .ok_or_else(|| Error::MissingObject(key.to_string()))?;
                        match range {
                            Some(r) => {
                                let start = usize::try_from(r.start).map_err(|_| Error::InvalidRange {
                                    key: key.to_string(),
                                    start: r.start,
                                    end: r.end,
                                    length: all.len() as u64,
                                })?;
                                let end = usize::try_from(r.end).map_err(|_| Error::InvalidRange {
                                    key: key.to_string(),
                                    start: r.start,
                                    end: r.end,
                                    length: all.len() as u64,
                                })?;
                                if start > end || end > all.len() {
                                    return Err(Error::InvalidRange {
                                        key: key.to_string(),
                                        start: r.start,
                                        end: r.end,
                                        length: all.len() as u64,
                                    });
                                }
                                all.slice(start..end)
                            }
                            None => all,
                        }
                    }
                };
                match read {
                    ObjectRead::Expecting(expected) if sha256(&bytes) != *expected => {
                        Err(digest_mismatch(key))
                    }
                    ObjectRead::Sealed(expected) if sha256(&bytes) != expected.sha256 => {
                        Err(digest_mismatch(key))
                    }
                    ObjectRead::FreshExact(length) if bytes.len() != length => {
                        Err(Error::CorruptUnit {
                            key: key.to_string(),
                            reason: format!("expected {length} bytes, got {}", bytes.len()),
                        })
                    }
                    _ => Ok(bytes),
                }
            }
        }
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, rtdb_store::Tag)>> {
        match self {
            Self::Legacy(store) => crate::with_read_context(store, ctx).get_tagged(key).await,
            Self::Provider(provider) => match KeyFamily::of(key)?.space() {
                FamilySpace::Unit => Err(Error::InvalidKey(key.to_string())),
                FamilySpace::Register => Ok(provider.registers.get_tagged(key, ctx).await?.map(|(b, t)| (
                    b.clone(),
                    rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                        .unwrap_or_else(|| rtdb_store::Tag::content(&b)),
                ))),
                FamilySpace::Immutable => Ok(provider.immutable.get_tagged(key, ctx).await?.map(|(b, t)| (
                    b.clone(),
                    rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                        .unwrap_or_else(|| rtdb_store::Tag::content(&b)),
                ))),
            },
        }
    }

    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, precondition: Condition, staging: UploadStaging<'_>) -> Result<rtdb_store::PutOutcome> {
        match self {
            Self::Legacy(store) => store.put_if(key, bytes, precondition, staging).await,
            Self::Provider(provider) => match KeyFamily::of(key)?.space() {
                FamilySpace::Unit => Err(Error::InvalidKey(key.to_string())),
                FamilySpace::Immutable => match precondition {
                    Condition::Absent => match provider.immutable.create(key, bytes.clone()).await? {
                        rtdb_blob::CreateOutcome::Created(t) => Ok(rtdb_store::PutOutcome::Applied(
                            rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                                .unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                        )),
                        rtdb_blob::CreateOutcome::Occupied => Ok(rtdb_store::PutOutcome::Conflict),
                    },
                    Condition::AbsentOrIdentical => {
                        match provider.immutable.publish(key, bytes.clone()).await {
                            Ok(_) => Ok(rtdb_store::PutOutcome::Applied(rtdb_store::Tag::content(&bytes))),
                            Err(Error::ConflictingObject(_)) => Ok(rtdb_store::PutOutcome::Conflict),
                            Err(error) => Err(error),
                        }
                    }
                    Condition::Matches(_) => Err(Error::Unsupported(
                        "ImmutableSpace does not permit in-place replace; use RegisterSpace".into(),
                    )),
                },
                FamilySpace::Register => match precondition {
                    Condition::Absent => match provider.registers.create(key, bytes.clone()).await? {
                        rtdb_blob::CreateOutcome::Created(t) => Ok(rtdb_store::PutOutcome::Applied(
                            rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                                .unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                        )),
                        rtdb_blob::CreateOutcome::Occupied => Ok(rtdb_store::PutOutcome::Conflict),
                    },
                    Condition::AbsentOrIdentical => match provider.registers.create(key, bytes.clone()).await? {
                        rtdb_blob::CreateOutcome::Created(t) => Ok(rtdb_store::PutOutcome::Applied(
                            rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                                .unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                        )),
                        rtdb_blob::CreateOutcome::Occupied => {
                            let ctx = ReadContext::foreground();
                            match provider.registers.get_tagged(key, &ctx).await? {
                                Some((existing, t)) if existing == bytes => Ok(rtdb_store::PutOutcome::Applied(
                                    rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                                        .unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                                )),
                                _ => Ok(rtdb_store::PutOutcome::Conflict),
                            }
                        }
                    },
                    Condition::Matches(tag) => {
                        let blob_tag = rtdb_blob::Tag::provider(
                            tag.entity_tag().map(str::to_owned),
                            tag.generation().map(str::to_owned),
                        )
                        .unwrap_or_else(|| rtdb_blob::Tag::new(""));
                        match provider.registers.replace(key, &blob_tag, bytes.clone()).await? {
                            rtdb_blob::ReplaceOutcome::Replaced(t) => Ok(rtdb_store::PutOutcome::Applied(
                                rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                                    .unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                            )),
                            rtdb_blob::ReplaceOutcome::Conflict => Ok(rtdb_store::PutOutcome::Conflict),
                        }
                    }
                },
            },
        }
    }

    async fn settle_fork_upload(
        &self,
        upload: &rtdb_store::fork_upload::ForkUpload,
    ) -> Result<rtdb_store::fork_upload::UploadOutcome> {
        match self {
            Self::Legacy(store) => store.settle_fork_upload(upload).await,
            Self::Provider(provider) => {
                let rtdb_store::fork_upload::ForkUploadFence::Intent(intent_key) = &upload.fence else {
                    return Err(Error::Closed(format!(
                        "The provider cannot settle a non-intent fork upload at {}",
                        upload.key
                    )));
                };
                let ctx = ReadContext::foreground();
                let intent = crate::publication::read_intent(&provider.immutable, intent_key, &ctx).await?;
                if intent.key != upload.key || intent.size != upload.length || intent.digest != upload.digest {
                    return Err(Error::CorruptUnit {
                        key: upload.key.to_string(),
                        reason: format!("fork upload intent {intent_key} does not match staged upload"),
                    });
                }
                match crate::publication::settle_intent(&intent, &provider.units, &ctx).await? {
                    crate::publication::Settlement::Written => Ok(rtdb_store::fork_upload::UploadOutcome::Written),
                    crate::publication::Settlement::Abandoned => Ok(rtdb_store::fork_upload::UploadOutcome::Abandoned),
                }
            }
        }
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_store::Tag) -> Result<bool> {
        match self {
            Self::Legacy(store) => store.delete_tagged(key, tag).await,
            Self::Provider(provider) => match KeyFamily::of(key)?.space() {
                FamilySpace::Register => {
                    let blob_tag = rtdb_blob::Tag::provider(
                        tag.entity_tag().map(str::to_owned),
                        tag.generation().map(str::to_owned),
                    )
                    .unwrap_or_else(|| rtdb_blob::Tag::new(""));
                    provider.registers.delete_tagged(key, &blob_tag).await
                }
                FamilySpace::Unit | FamilySpace::Immutable => Err(Error::InvalidKey(key.to_string())),
            },
        }
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path, staging: UploadStaging<'_>) -> Result<()> {
        match self {
            Self::Legacy(store) => store.put_file(key, source, staging).await,
            // Provider-backed UnitStore never permits generic raw `put_file`; sealed units write
            // exclusively via `put_unit_file` -> `Sealer::seal_file` -> `UnitStore::store`.
            Self::Provider(_) => Err(Error::InvalidKey(key.to_string())),
        }
    }

    async fn list(&self, directory: Option<&ObjectKey>, ctx: &ReadContext) -> Result<Vec<StoredObject>> {
        match self {
            Self::Legacy(store) => crate::with_read_context(store, ctx).list(directory).await,
            Self::Provider(provider) => {
                let mut out = Vec::new();
                for meta in provider.units.list_all(directory, ctx).await? {
                    out.push(StoredObject { key: meta.key, size: meta.size });
                }
                for meta in provider.immutable.list_all(directory, ctx).await? {
                    out.push(StoredObject { key: meta.key, size: meta.size });
                }
                for meta in provider.registers.list_all(directory, ctx).await? {
                    out.push(StoredObject { key: meta.key, size: meta.size });
                }
                Ok(out)
            }
        }
    }

    async fn list_page(
        &self,
        directory: &ObjectKey,
        after: Option<&ObjectKey>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<Vec<StoredObject>> {
        match self {
            Self::Legacy(store) => crate::with_read_context(store, ctx).list_page(directory, after, limit).await,
            Self::Provider(_) => {
                let mut all = self.list(Some(directory), ctx).await?;
                all.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
                if let Some(after) = after {
                    all.retain(|entry| entry.key.as_str() > after.as_str());
                }
                all.truncate(limit);
                Ok(all)
            }
        }
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        match self {
            Self::Legacy(store) => store.delete(key).await,
            Self::Provider(provider) => match KeyFamily::of(key)?.space() {
                FamilySpace::Register => {
                    let ctx = ReadContext::foreground();
                    if let Some((_, tag)) = provider.registers.get_tagged(key, &ctx).await? {
                        let _ = provider.registers.delete_tagged(key, &tag).await?;
                    }
                    Ok(())
                }
                // Units and immutable records are retired only through pass D's `RetirementHandle`.
                FamilySpace::Unit | FamilySpace::Immutable => Err(Error::Unsupported(
                    "Units and immutable objects are retired only through RetirementHandle".into(),
                )),
            },
        }
    }
}

/// Read-only `BlobStore` adapter over `UnitInner` for attaching `ReadTiers` without leaking `UnitSpace`.
struct UnitInnerBlob(UnitInner);

#[async_trait]
impl rtdb_blob::BlobStore for UnitInnerBlob {
    fn namespace(&self) -> &rtdb_blob::NamespaceId {
        static NS: std::sync::OnceLock<rtdb_blob::NamespaceId> = std::sync::OnceLock::new();
        NS.get_or_init(|| rtdb_blob::NamespaceId::from_probe("unit-store-read-tiers"))
    }

    async fn create(&self, _key: &ObjectKey, _bytes: Bytes) -> Result<rtdb_blob::CreateOutcome> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn replace(&self, _key: &ObjectKey, _tag: &rtdb_blob::Tag, _bytes: Bytes) -> Result<rtdb_blob::ReplaceOutcome> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn delete_tagged(&self, _key: &ObjectKey, _tag: &rtdb_blob::Tag) -> Result<bool> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        match range {
            Some(r) => self.0.read_object(key, ObjectRead::Range(r), ctx).await,
            None => self.0.read_object(key, ObjectRead::Whole, ctx).await,
        }
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<rtdb_blob::BlobMeta> {
        let obj = self.0.head(key, ctx).await?;
        Ok(rtdb_blob::BlobMeta {
            key: obj.key,
            size: obj.size,
            tag: rtdb_blob::Tag::new(""),
            sha256: None,
            version: None,
        })
    }

    async fn get_tagged(&self, _key: &ObjectKey, _ctx: &ReadContext) -> Result<Option<(Bytes, rtdb_blob::Tag)>> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn list_page(
        &self,
        _prefix: Option<&ObjectKey>,
        _continuation: Option<&rtdb_blob::ListContinuation>,
        _limit: usize,
        _ctx: &ReadContext,
    ) -> Result<rtdb_blob::ListPage> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn stage(&self, _key: &ObjectKey, _payload: rtdb_blob::StagePayload) -> Result<rtdb_blob::UploadToken> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn complete(&self, _token: &rtdb_blob::UploadToken) -> Result<rtdb_blob::CreateOutcome> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn abort(&self, _token: &rtdb_blob::UploadToken) -> Result<()> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn completed(&self, _token: &rtdb_blob::UploadToken) -> Result<Option<rtdb_blob::BlobMeta>> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }
}

/// Adapts an [`ObjectStore`] as a [`rtdb_blob::BlobStore`] for [`ReadTiers`].
struct ObjectStoreBlob(Arc<dyn ObjectStore>);

#[async_trait]
impl rtdb_blob::BlobStore for ObjectStoreBlob {
    fn namespace(&self) -> &rtdb_blob::NamespaceId {
        static NS: std::sync::OnceLock<rtdb_blob::NamespaceId> = std::sync::OnceLock::new();
        NS.get_or_init(|| rtdb_blob::NamespaceId::from_probe("unit-store-adapter"))
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<rtdb_blob::CreateOutcome> {
        match self.0.put_if(key, bytes.clone(), Condition::Absent, UploadStaging::Plain).await? {
            rtdb_store::PutOutcome::Applied(tag) => Ok(rtdb_blob::CreateOutcome::Created(
                rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
                    .unwrap_or_else(|| rtdb_blob::Tag::content(&bytes)),
            )),
            rtdb_store::PutOutcome::Conflict => Ok(rtdb_blob::CreateOutcome::Occupied),
        }
    }

    async fn replace(&self, key: &ObjectKey, expected: &rtdb_blob::Tag, bytes: Bytes) -> Result<rtdb_blob::ReplaceOutcome> {
        let tag = rtdb_store::Tag::provider(expected.entity_tag().map(str::to_owned), expected.generation().map(str::to_owned))
            .unwrap_or_else(|| rtdb_store::Tag::content(&bytes));
        match self.0.put_if(key, bytes.clone(), Condition::Matches(tag), UploadStaging::Plain).await? {
            rtdb_store::PutOutcome::Applied(next) => Ok(rtdb_blob::ReplaceOutcome::Replaced(
                rtdb_blob::Tag::provider(next.entity_tag().map(str::to_owned), next.generation().map(str::to_owned))
                    .unwrap_or_else(|| rtdb_blob::Tag::content(&bytes)),
            )),
            rtdb_store::PutOutcome::Conflict => Ok(rtdb_blob::ReplaceOutcome::Conflict),
        }
    }

    async fn delete_tagged(&self, key: &ObjectKey, expected: &rtdb_blob::Tag) -> Result<bool> {
        let tag = rtdb_store::Tag::provider(expected.entity_tag().map(str::to_owned), expected.generation().map(str::to_owned))
            .unwrap_or_else(|| rtdb_store::Tag::content(b""));
        self.0.delete_tagged(key, &tag).await
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        let store = crate::with_read_context(&self.0, ctx);
        match range {
            Some(r) => store.read_object(key, ObjectRead::Range(r)).await,
            None => store.read_object(key, ObjectRead::Whole).await,
        }
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<rtdb_blob::BlobMeta> {
        let obj = crate::with_read_context(&self.0, ctx).head(key).await?;
        Ok(rtdb_blob::BlobMeta {
            key: obj.key,
            size: obj.size,
            tag: rtdb_blob::Tag::new(""),
            sha256: None,
            version: None,
        })
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, rtdb_blob::Tag)>> {
        Ok(crate::with_read_context(&self.0, ctx).get_tagged(key).await?.map(|(bytes, tag)| {
            let blob_tag = rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
                .unwrap_or_else(|| rtdb_blob::Tag::content(&bytes));
            (bytes, blob_tag)
        }))
    }

    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&rtdb_blob::ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<rtdb_blob::ListPage> {
        let store = crate::with_read_context(&self.0, ctx);
        let entries = match prefix {
            Some(prefix) => {
                let after = continuation.map(|c| ObjectKey::new(c.as_str().to_owned())).transpose()?;
                store.list_page(prefix, after.as_ref(), limit).await?
            }
            None => store.list(None).await?,
        };
        let next = (entries.len() == limit)
            .then(|| entries.last().map(|o| rtdb_blob::ListContinuation::new(o.key.to_string())))
            .flatten();
        Ok(rtdb_blob::ListPage {
            entries: entries
                .into_iter()
                .map(|o| rtdb_blob::BlobMeta {
                    key: o.key,
                    size: o.size,
                    tag: rtdb_blob::Tag::new(""),
                    sha256: None,
                    version: None,
                })
                .collect(),
            next,
        })
    }

    async fn stage(&self, _key: &ObjectKey, _payload: rtdb_blob::StagePayload) -> Result<rtdb_blob::UploadToken> {
        Err(Error::Unsupported("staged upload requires native BlobStore".into()))
    }

    async fn complete(&self, _token: &rtdb_blob::UploadToken) -> Result<rtdb_blob::CreateOutcome> {
        Err(Error::Unsupported("staged upload requires native BlobStore".into()))
    }

    async fn abort(&self, _token: &rtdb_blob::UploadToken) -> Result<()> {
        Err(Error::Unsupported("staged upload requires native BlobStore".into()))
    }

    async fn completed(&self, _token: &rtdb_blob::UploadToken) -> Result<Option<rtdb_blob::BlobMeta>> {
        Err(Error::Unsupported("staged upload requires native BlobStore".into()))
    }
}

/// Builds a [`ReadTiers`] backed by `cache` and `provider` under `namespace`.
pub fn read_tiers_for(
    cache: Arc<rtdb_read_tiers::DiskCache>,
    namespace: ObjectKey,
    provider: Arc<dyn ObjectStore>,
) -> Arc<ReadTiers> {
    Arc::new(ReadTiers::new(cache, namespace, Arc::new(ObjectStoreBlob(provider)), rtdb_blob::IoRegion::new()))
}

/// Wraps a [`ReadTiers`] as an [`ObjectStore`] for callers that still read through the legacy trait.
pub fn cached_store(tiers: Arc<ReadTiers>) -> Arc<dyn ObjectStore> {
    Arc::new(TieredObjectStore(tiers, ReadContextSource::fixed(ReadContext::foreground())))
}

struct TieredObjectStore(Arc<ReadTiers>, ReadContextSource);

#[async_trait]
impl rtdb_store::ObjectStore for TieredObjectStore {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let ctx = self.1.current();
        let meta = self.0.head(key, &ctx).await?;
        Ok(StoredObject { key: meta.key, size: meta.size })
    }

    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        let ctx = self.1.current();
        match read {
            ObjectRead::Range(range) => self.0.read_range(key, range, &ctx).await,
            ObjectRead::Fresh => self.0.provider().read(key, None, &ctx).await,
            ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
            ObjectRead::Expecting(expected) => rtdb_store::read_expecting(self, key, expected).await,
            ObjectRead::Whole | ObjectRead::Sealed(_) => self.0.read_whole(key, &ctx).await,
        }
    }

    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, rtdb_store::Tag)>> {
        let ctx = self.1.current();
        Ok(self.0.provider().get_tagged(key, &ctx).await?.map(|(b, t)| (
            b.clone(),
            rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                .unwrap_or_else(|| rtdb_store::Tag::content(&b)),
        )))
    }

    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, precondition: Condition, _: UploadStaging<'_>) -> Result<rtdb_store::PutOutcome> {
        match precondition {
            Condition::Absent | Condition::AbsentOrIdentical => {
                match self.0.provider().create(key, bytes.clone()).await? {
                    rtdb_blob::CreateOutcome::Created(t) => Ok(rtdb_store::PutOutcome::Applied(
                        rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                            .unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                    )),
                    rtdb_blob::CreateOutcome::Occupied => Ok(rtdb_store::PutOutcome::Conflict),
                }
            }
            Condition::Matches(tag) => {
                let blob_tag = rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
                    .unwrap_or_else(|| rtdb_blob::Tag::new(""));
                match self.0.provider().replace(key, &blob_tag, bytes.clone()).await? {
                    rtdb_blob::ReplaceOutcome::Replaced(t) => Ok(rtdb_store::PutOutcome::Applied(
                        rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                            .unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                    )),
                    rtdb_blob::ReplaceOutcome::Conflict => Ok(rtdb_store::PutOutcome::Conflict),
                }
            }
        }
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path, _: UploadStaging<'_>) -> Result<()> {
        let bytes = tokio::fs::read(source).await.map_err(|error| Error::io(source, error))?;
        match self.0.provider().create(key, bytes.into()).await? {
            rtdb_blob::CreateOutcome::Created(_) => Ok(()),
            rtdb_blob::CreateOutcome::Occupied => Err(Error::ConflictingObject(key.to_string())),
        }
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        let ctx = self.1.current();
        let metas = rtdb_blob::list_all(self.0.provider().as_ref(), directory, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT, &ctx).await?;
        Ok(metas.into_iter().map(|m| StoredObject { key: m.key, size: m.size }).collect())
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.0.forget(key);
        Ok(())
    }

    fn bind_read_context(&self, source: &ReadContextSource) -> Option<Arc<dyn rtdb_store::ObjectStore>> {
        Some(Arc::new(TieredObjectStore(Arc::clone(&self.0), self.1.overlay(source))))
    }
}

#[async_trait]
impl ObjectStore for TieredObjectStore {
    async fn put_unit(&self, name: &UnitName, _form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> {
        let stored = StoredUnit { sha256: sha256(&bytes), length: bytes.len() as u64, sealed: None };
        self.put(name.key(), bytes).await?;
        Ok(stored)
    }

    async fn put_unit_file(&self, name: &UnitName, _form: ObjectForm, source: &Path) -> Result<StoredUnit> {
        let path = source.to_path_buf();
        let (sha256, length) = tokio::task::spawn_blocking(move || rtdb_store::file_sha256(&path))
            .await
            .map_err(|error| Error::Task(error.to_string()))??;
        self.put_file(name.key(), source, UploadStaging::Plain).await?;
        Ok(StoredUnit { sha256, length, sealed: None })
    }

    fn bind_unit_read_context(&self, source: &ReadContextSource) -> Option<Arc<dyn ObjectStore>> {
        Some(Arc::new(TieredObjectStore(Arc::clone(&self.0), self.1.overlay(source))))
    }
}

#[async_trait]
impl ReservedReads for TieredObjectStore {
    fn keeps_scan_ranges(&self, _key: &ObjectKey) -> bool { true }
    fn supports_scan_ranges(&self, _key: &ObjectKey) -> bool { true }
    fn permits_shared_read_cache(&self) -> bool { true }

    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: crate::ReadReservation) -> Result<crate::RetainedBytes> {
        reservation.check_range(&range)?;
        let ctx = reservation.read_context(&self.1.current());
        let bytes = self.0.read_range(key, range, &ctx).await?;
        reservation.finish(bytes)
    }

    async fn get_reserved_object(&self, key: &ObjectKey, reservation: crate::ReadReservation) -> Result<crate::RetainedBytes> {
        let ctx = reservation.read_context(&self.1.current());
        let bytes = self.0.read_whole(key, &ctx).await?;
        reservation.finish(bytes)
    }

    fn get_reserved_scan_ranges(
        self: Arc<Self>,
        read: crate::object_store::ScanRead,
    ) -> futures::stream::BoxStream<'static, Result<crate::RetainedBytes>> {
        use futures::StreamExt;
        futures::stream::iter(read.ranges)
            .then(move |crate::object_store::ScanRange { range, reservation, digest }| {
                let key = read.key.clone();
                let version = read.version.clone();
                let store = Arc::clone(&self);
                async move {
                    let bytes = store
                        .get_reserved_exact_scan_range(&key, read.length, version.as_ref(), range, reservation, read.priority)
                        .await?;
                    if let Some(expected) = digest {
                        if sha256(bytes.as_slice()) != expected {
                            store.0.forget(&key);
                            return Err(Error::CorruptUnit {
                                key: key.to_string(),
                                reason: "scan range differs from its published digest".into(),
                            });
                        }
                    }
                    Ok(bytes)
                }
            })
            .boxed()
    }
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use rtdb_budget::memory::MemoryBudget;

    use rtdb_budget::kernel::LineageId;

    use super::*;
    use rtdb_blob::{BlobStore as _, memory::MemoryBlobStore};
    use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};

    const LINEAGE: LineageId = LineageId([6; 16]);

    #[test]
    fn a_unit_name_is_made_only_of_a_sealed_familys_key() {
        for unit in ["~objects/a/0", "catalog/a", "data/d/erase-ledger/a", "data/d/patches/a"] {
            let key = ObjectKey::new(unit).unwrap();
            assert_eq!(UnitName::of(&key).unwrap().map(|name| name.key().clone()), Some(key));
        }
        for plaintext in ["collection/roots/a", "collection/claims/a", "collection/tombstone/a", "lineage/a", "~rtdb-v1/a"] {
            assert_eq!(UnitName::of(&ObjectKey::new(plaintext).unwrap()).unwrap(), None, "{plaintext}");
        }
        assert!(matches!(UnitName::of(&ObjectKey::new("elsewhere/a").unwrap()), Err(Error::UnsealedKeyFamily { .. })));
        assert!(matches!(UnitName::new(ObjectKey::new("collection/a").unwrap()), Err(Error::InvalidKey(_))));
    }

    fn name(key: &ObjectKey) -> UnitName { UnitName::new(key.clone()).unwrap() }

    /// The provider leaf under a store opened at the storage root, addressed by the domain-relative key of an object
    /// in the space its family lives in.
    struct Raw(Arc<MemoryBlobStore>);

    impl Raw {
        fn at(key: &ObjectKey) -> ObjectKey {
            let space = match KeyFamily::of(key).map(KeyFamily::space) {
                Ok(FamilySpace::Immutable) => rtdb_blob::spaces::IMMUTABLE_SPACE_PREFIX,
                Ok(FamilySpace::Register) => rtdb_blob::spaces::REGISTER_SPACE_PREFIX,
                Ok(FamilySpace::Unit) | Err(_) => rtdb_blob::spaces::UNIT_SPACE_PREFIX,
            };
            ObjectKey::new(space).unwrap().join(key).unwrap()
        }

        async fn read_object(&self, key: &ObjectKey, _: ObjectRead<'_>) -> Result<Bytes> {
            self.0.read(&Self::at(key), None, &ReadContext::foreground()).await
        }

        async fn delete(&self, key: &ObjectKey) -> Result<()> {
            let at = Self::at(key);
            if let Some((_, tag)) = self.0.get_tagged(&at, &ReadContext::foreground()).await? {
                self.0.delete_tagged(&at, &tag).await?;
            }
            Ok(())
        }

        async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
            match self.0.create(&Self::at(key), bytes).await? {
                rtdb_blob::CreateOutcome::Created(_) => Ok(()),
                rtdb_blob::CreateOutcome::Occupied => Err(Error::ConflictingObject(key.to_string())),
            }
        }

        /// Every object the leaf holds, named by its domain-relative key.
        async fn list(&self, _: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
            let entries = rtdb_blob::list_all(&*self.0, None, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT, &ReadContext::foreground()).await?;
            Ok(entries.into_iter().map(|meta| {
                let (_, key) = meta.key.as_str().split_once('/').expect("every object lives in a space");
                StoredObject { key: ObjectKey::new(key).unwrap(), size: meta.size }
            }).collect())
        }
    }

    async fn store() -> (Raw, UnitStore, Arc<ManualLeaseClock>) {
        let clock = Arc::new(ManualLeaseClock::default());
        let keys = memory_keyrings(clock.clone()).await.unwrap();
        let (raw, store) = open_at_root(keys, PlaintextTier::Off);
        (raw, store, clock)
    }

    /// A store opened over a fresh provider leaf at the storage root.
    fn open_at_root(keys: Arc<UnitKeyrings>, tier: PlaintextTier) -> (Raw, UnitStore) {
        let blob = MemoryBlobStore::new("ns-unit-store");
        let (opened, _) = blob.open_with_retirement(&rtdb_blob::StorageRoot::root()).unwrap();
        let (store, _) = UnitStore::open_provider(opened, keys, tier).unwrap();
        (Raw(blob), store)
    }

    /// Punctures every page of `unit`'s object in the keyring that sealed it, from this node.
    async fn puncture(store: &UnitStore, raw: &Raw, unit: &ObjectKey) {
        let seal = UnitHeader::parse(unit, &raw.read_object(unit, ObjectRead::Whole).await.unwrap()).unwrap().seal;
        store.puncture_object(unit, seal).await.unwrap();
    }

    /// Punctures every page of `unit`'s object from another node, whose keyrings share this one's key home and clock.
    async fn puncture_elsewhere(store: &UnitStore, raw: &Raw, unit: &ObjectKey, clock: &Arc<ManualLeaseClock>) {
        let seal = UnitHeader::parse(unit, &raw.read_object(unit, ObjectRead::Whole).await.unwrap()).unwrap().seal;
        let elsewhere = UnitKeyrings::with_clock(Arc::clone(store.keys().lineages()), clock.clone());
        elsewhere.puncture_object(unit, seal).await.unwrap();
    }

    /// A store opened over a provider leaf, with the leaf's raw bytes and its remaining disjoint spaces.
    async fn provider_store() -> (Arc<rtdb_blob::memory::MemoryBlobStore>, UnitStore, rtdb_blob::ProviderSpaces, rtdb_blob::RetirementHandle) {
        let blob = rtdb_blob::memory::MemoryBlobStore::new("ns-unit-store");
        let (opened, retirement) = blob.open_with_retirement(&rtdb_blob::StorageRoot::root()).unwrap();
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).await.unwrap();
        let (store, spaces) = UnitStore::open_provider(opened, keys, PlaintextTier::Off).unwrap();
        (blob, store, spaces, retirement)
    }

    #[tokio::test]
    async fn a_provider_opened_store_keeps_units_immutable_objects_and_registers_in_their_own_spaces() {
        let (blob, store, spaces, _) = provider_store().await;
        let ctx = ReadContext::foreground();

        let unit = ObjectKey::new("~objects/a/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from_static(b"unit")).await.unwrap();
        assert!(blob.head(&ObjectKey::new("units/~objects/a/0").unwrap(), &ctx).await.is_ok(), "a unit lives in the unit space");
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"unit");

        let root = ObjectKey::new("db/ab/roots/00000000000000000001").unwrap();
        store.put(&root, Bytes::from_static(b"root")).await.unwrap();
        assert_eq!(&spaces.immutable.read(&root, None, &ctx).await.unwrap()[..], b"root", "a root object is a plain immutable object");
        store.put(&root, Bytes::from_static(b"root")).await.expect("an identical retry is a completed write");

        let register = ObjectKey::new("collection/roots/ab").unwrap();
        let rtdb_store::PutOutcome::Applied(first) = store.put_if(&register, Bytes::from_static(b"one"), Condition::Absent, UploadStaging::Plain).await.unwrap() else {
            panic!("an absent register is created in the register space");
        };
        let rtdb_store::PutOutcome::Applied(_) = store.put_if(&register, Bytes::from_static(b"two"), Condition::Matches(first.clone()), UploadStaging::Plain).await.unwrap() else {
            panic!("a swap under the observed tag lands");
        };
        assert_eq!(store.put_if(&register, Bytes::from_static(b"three"), Condition::Matches(first), UploadStaging::Plain).await.unwrap(), rtdb_store::PutOutcome::Conflict);
        assert_eq!(&spaces.registers.get_tagged(&register, &ctx).await.unwrap().unwrap().0[..], b"two");
        store.delete(&register).await.unwrap();
        assert!(spaces.registers.get_tagged(&register, &ctx).await.unwrap().is_none());

        let elsewhere = ObjectKey::new("placed-reclaim/domain/fork-staging/x").unwrap();
        assert!(matches!(store.put_if(&elsewhere, Bytes::from_static(b"x"), Condition::Absent, UploadStaging::Plain).await, Err(Error::UnsealedKeyFamily { .. })),
            "a register outside the unit store's families belongs in the domain's register store");
    }

    #[tokio::test]
    async fn a_unit_sealed_under_a_keyring_outside_the_lineage_is_refused_on_read() {
        let (_, store, _) = store().await;
        let (own, foreign) = (ObjectKey::new("~objects/a/0").unwrap(), ObjectKey::new("~objects/b/0").unwrap());
        store.untagged_publication(LINEAGE).put_unit(&name(&own), ObjectForm::Opaque, Bytes::from_static(b"own")).await.unwrap();
        store.untagged_publication(LineageId([7; 16])).put_unit(&name(&foreign), ObjectForm::Opaque, Bytes::from_static(b"foreign")).await.unwrap();

        let confined = store.clone().confined_to(LINEAGE).store();
        assert_eq!(&confined.read_object(&own, ObjectRead::Whole).await.unwrap()[..], b"own");
        assert!(matches!(confined.read_object(&foreign, ObjectRead::Whole).await, Err(Error::ForeignKeyring { .. })));
        assert!(matches!(confined.read_object(&foreign, ObjectRead::Range(0..1)).await, Err(Error::ForeignKeyring { .. })));
        assert_eq!(&store.read_object(&foreign, ObjectRead::Whole).await.unwrap()[..], b"foreign", "an unconfined store opens every lineage's units");
    }

    #[tokio::test]
    async fn a_unit_another_lineage_left_in_the_plaintext_cache_is_refused_to_a_confined_reader() {
        let (_, store, _) = cached_store().await;
        let foreign = ObjectKey::new("~objects/b/0").unwrap();
        store.untagged_publication(LineageId([7; 16])).put_unit(&name(&foreign), ObjectForm::Opaque, Bytes::from_static(b"foreign")).await.unwrap();
        assert_eq!(&store.read_object(&foreign, ObjectRead::Whole).await.unwrap()[..], b"foreign", "the unconfined read caches the unit's plaintext");

        let confined = store.confined_to(LINEAGE).store();
        assert!(matches!(confined.read_object(&foreign, ObjectRead::Whole).await, Err(Error::ForeignKeyring { .. })));
    }

    #[tokio::test]
    async fn an_erasure_patch_is_sealed_under_its_publication_in_its_domain() {
        let (raw, store, _) = store().await;
        let notice = ObjectKey::new("data/erasures/patches/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/0000000000000001").unwrap();
        let body = Bytes::from_static(b"erasure patch");
        let publication = Arc::new(PublicationKeys::new(Arc::clone(store.keys()), LINEAGE));
        store.untagged_sealing(Arc::clone(&publication)).put_unit(&name(&notice), ObjectForm::Opaque, body.clone()).await.unwrap();

        let sealed = raw.read_object(&notice, ObjectRead::Whole).await.unwrap();
        assert_eq!(UnitHeader::parse(&notice, &sealed).unwrap().seal, UnitSeal { lineage: LINEAGE, keyring: publication.keyring(), object: 0 });
        assert_eq!(store.read_object(&notice, ObjectRead::Whole).await.unwrap(), body);
    }

    #[tokio::test]
    async fn units_are_sealed_at_rest_under_their_publication_and_open_by_range_while_control_objects_pass_through() {
        let (raw, store, _) = store().await;
        let publication = Arc::new(PublicationKeys::new(Arc::clone(store.keys()), LINEAGE));
        let writer = store.untagged_sealing(Arc::clone(&publication));
        let (unit, other) = (ObjectKey::new("~objects/a/0").unwrap(), ObjectKey::new("~objects/a/1").unwrap());
        let body: Vec<u8> = (0..100_000u32).map(|byte| byte as u8).collect();
        let stored = writer.put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from(body.clone())).await.unwrap();
        let seal = UnitSeal { lineage: LINEAGE, keyring: publication.keyring(), object: 0 };

        let at_rest = raw.read_object(&unit, ObjectRead::Whole).await.unwrap();
        assert_eq!((stored.sha256, stored.length, stored.sealed), (sha256(&at_rest), body.len() as u64, Some(SealedPages { seal, pages: 2 })),
            "the digest covers the sealed bytes, the length the plaintext");
        assert!(at_rest.windows(16).all(|window| window != &body[..16]), "no plaintext is at rest");
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], &body[..]);
        assert_eq!(&store.read_object(&unit, ObjectRead::Range(70_000..70_100)).await.unwrap()[..], &body[70_000..70_100]);
        assert_eq!(store.head(&unit).await.unwrap().size, body.len() as u64);
        assert_eq!(writer.put_unit(&name(&other), ObjectForm::Opaque, Bytes::from_static(b"x")).await.unwrap().sealed.map(|sealed| sealed.seal), Some(UnitSeal { object: 1, ..seal }),
            "the publication's next object takes the next ordinal");

        assert!(store.put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from_static(b"x")).await.is_err(), "a store without a publication writes no unit");
        writer.put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from(body)).await.expect("a retry of the same plaintext is a completed write");
        assert!(matches!(writer.put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from_static(b"other")).await, Err(Error::ConflictingObject(_))));

        let control = ObjectKey::new("collection/roots/x").unwrap();
        store.put(&control, Bytes::from_static(b"plain")).await.unwrap();
        assert_eq!(&raw.read_object(&control, ObjectRead::Whole).await.unwrap()[..], b"plain");
    }

    #[tokio::test]
    async fn a_unit_declared_arrow_that_does_not_parse_is_refused_and_never_stored() {
        let (raw, store, _) = store().await;
        let writer = store.untagged_sealing(Arc::new(PublicationKeys::new(Arc::clone(store.keys()), LINEAGE)));
        let unit = ObjectKey::new("~objects/a/0").unwrap();
        let garbage = Bytes::from(vec![7; 4096]);
        assert!(matches!(writer.put_unit(&name(&unit), ObjectForm::ArrowIpc, garbage.clone()).await, Err(Error::MalformedUnit { .. })));
        let staged = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(staged.path(), &garbage).unwrap();
        assert!(matches!(writer.put_unit_file(&name(&unit), ObjectForm::ArrowIpc, staged.path()).await, Err(Error::MalformedUnit { .. })));
        assert!(matches!(raw.read_object(&unit, ObjectRead::Whole).await, Err(Error::MissingObject(_))), "nothing reaches the provider");
        assert_eq!(writer.put_unit(&name(&unit), ObjectForm::Opaque, garbage).await.unwrap().sealed.map(|sealed| sealed.pages), Some(1));
    }

    #[tokio::test]
    async fn a_raw_write_to_a_sealed_family_refuses_even_under_a_publication() {
        let (raw, store, _) = store().await;
        let writer = store.untagged_publication(LINEAGE);
        let staged = tempfile::NamedTempFile::new().unwrap();
        for key in ["~objects/a/0", "catalog/ab/0000000000000001", "data/d/erase-ledger/a", "data/d/patches/a"] {
            let key = ObjectKey::new(key).unwrap();
            for store in [&*writer, &store as &dyn ObjectStore] {
                assert!(matches!(store.put(&key, Bytes::from_static(b"x")).await, Err(Error::InvalidKey(_))), "{key} is put only as a unit");
                assert!(matches!(store.put_file(&key, staged.path(), UploadStaging::Plain).await, Err(Error::InvalidKey(_))), "{key} is put only as a unit");
            }
            assert!(raw.read_object(&key, ObjectRead::Whole).await.is_err(), "and nothing reached the provider");
        }
        assert!(matches!(store.put_unit(&name(&ObjectKey::new("~objects/a/0").unwrap()), ObjectForm::Opaque, Bytes::from_static(b"x")).await,
            Err(Error::UntaggedUpload { .. })), "a store with no publication still writes no unit");
    }

    #[tokio::test]
    async fn a_key_in_no_family_is_refused_and_never_reaches_the_provider() {
        let (raw, store, _) = store().await;
        let writer = store.untagged_publication(LINEAGE);
        for key in ["tables/public$docs/term-directory/pages/00.arrow", "ordered-index/v2/x", "data/d/other", "~objects", "catalog"] {
            let key = ObjectKey::new(key).unwrap();
            let refused = writer.put(&key, Bytes::from_static(b"plaintext")).await.unwrap_err();
            assert!(matches!(&refused, Error::UnsealedKeyFamily { .. }), "{key} is refused");
            let anomaly = rtdb_value::error::Anomaly::from(refused);
            assert_eq!((anomaly.code.as_str(), anomaly.category()), ("rtdb/unsealed-key-family", rtdb_value::error::AnomalyCategory::Fault));
            assert!(matches!(store.read_object(&key, ObjectRead::Whole).await, Err(Error::UnsealedKeyFamily { .. })));
            assert!(matches!(store.delete(&key).await, Err(Error::UnsealedKeyFamily { .. })));
        }
        assert!(raw.list(None).await.unwrap().iter().all(|object| KeyFamily::of(&object.key).is_ok()));
    }

    #[test]
    fn every_key_the_domain_writes_has_a_family() {
        let families = [
            ("~objects/0123/0", KeyFamily::Object),
            ("catalog/ab/0000000000000001", KeyFamily::CatalogPage),
            ("data/d/erase-ledger/ab/0000000000000001", KeyFamily::EraseLedger),
            ("data/d/erase-ledger/pages/ab/0000000000000001/00000001.00000001", KeyFamily::EraseLedger),
            ("data/d/erase-progress/ab/0000000000000001/0123", KeyFamily::EraseProgress),
            ("data/d/patches/ab/0123", KeyFamily::ErasurePatch),
            ("data/d/adapter-seals/ab/cuts/0000000000000001", KeyFamily::AdapterEvidence),
            ("data/d/adapter-seals/ab/manifest", KeyFamily::ManifestOfIds),
            ("~rtdb-v1/ab/keys/0000000000000001", KeyFamily::WrappedTokenKey),
            ("db/ab/roots/00000000000000000001", KeyFamily::RootOfPositions),
            ("lineage/ab/0000000000000001", KeyFamily::ManifestOfIds),
            ("collection/roots/ab", KeyFamily::CollectionOfNames),
            ("collection/claims/ab/epoch.00000000000000000001/-/x", KeyFamily::CollectionOfNames),
            ("collection/tombstone/ab/cd", KeyFamily::CollectionOfNames),
            ("collection/retired/ab/00000000000000000001-0102030405060708", KeyFamily::CollectionOfNames),
            ("collection/final-retirement/ab", KeyFamily::CollectionOfNames),
        ];
        for (key, family) in families {
            assert_eq!(KeyFamily::of(&ObjectKey::new(key).unwrap()).unwrap(), family, "{key}");
        }
        assert!(KeyFamily::of(&ObjectKey::new("db/ab/other").unwrap()).is_err());
        for gone in ["lost/ab", "unit-keys/ab/0000000000000001", "data/d/ledger/key", "data/d/ledger/domain/0000000000000001", "roots/ab", "unrooted/ab", "disposed/ab", "tags/ab"] {
            assert!(KeyFamily::of(&ObjectKey::new(gone).unwrap()).is_err(), "{gone}: legacy families are gone");
        }
    }

    #[tokio::test]
    async fn a_punctured_objects_units_refuse_as_erased_once_the_keyring_lease_ends() {
        let (raw, store, clock) = store().await;
        let unit = ObjectKey::new("~objects/b/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from_static(b"forgettable")).await.unwrap();

        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"forgettable");
        puncture_elsewhere(&store, &raw, &unit, &clock).await;
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"forgettable", "a leased keyring serves until its lease ends");
        clock.advance(keyhome::L_KEY);
        let erased = store.read_object(&unit, ObjectRead::Whole).await.unwrap_err();
        assert!(matches!(&erased, Error::KeyPunctured { .. }));
        assert_eq!(rtdb_value::error::Anomaly::from(erased).code, "rtdb/unit-unreadable");
        assert_eq!(rtdb_value::error::Anomaly::from(store.read_object(&unit, ObjectRead::Range(0..4)).await.unwrap_err()).code, "rtdb/unit-unreadable");
    }

    #[tokio::test]
    async fn a_page_view_reads_its_patched_page_from_the_patch_and_every_other_page_from_its_base_once_that_page_is_punctured() {
        use std::collections::BTreeMap;
        use crate::keyrings::LeafPuncture;
        use crate::page_view::PatchPage;
        let page = rtdb_budget::page_layout::FIXED_PAGE_BYTES as usize;
        let (raw, store, _) = store().await;
        let (base, patch) = (ObjectKey::new("~objects/b/1").unwrap(), ObjectKey::new("data/d/patches/i/0000000000000001-p.pages").unwrap());
        let original: Vec<u8> = (0..3 * page).map(|byte| (byte / page) as u8 + 1).collect();
        store.untagged_publication(LINEAGE).put_unit(&name(&base), ObjectForm::Opaque, Bytes::from(original.clone())).await.unwrap();
        let replacement: Vec<u8> = (0..2 * page).map(|byte| if byte < page { 0 } else { 0xee }).collect();
        store.untagged_publication(LINEAGE).put_unit(&name(&patch), ObjectForm::Opaque, Bytes::from(replacement)).await.unwrap();

        let page_view = PageView::new(base.clone(), BTreeMap::from([(1, PatchPage { patch, page: 1 })])).unwrap();
        let view = page_view.key().unwrap();
        let seal = UnitHeader::parse(&base, &raw.read_object(&base, ObjectRead::Whole).await.unwrap()).unwrap().seal;
        store.erase(seal.ring(), &[ObjectErasure::puncture(base.clone(), seal, LeafPuncture::page(1))])
            .await.unwrap();

        let mut expected = original.clone();
        expected[page..2 * page].fill(0xee);
        assert_eq!(&store.read_view(&page_view).await.unwrap()[..], &expected[..]);
        assert_eq!(&store.read_source(UnitSource::View(&page_view), None).await.unwrap()[..], &expected[..]);
        assert_eq!(store.view_length(&page_view).await.unwrap(), original.len() as u64);
        assert_eq!(&store.read_view_range(&page_view, (page as u64 - 4)..(page as u64 + 4)).await.unwrap()[..], &[1, 1, 1, 1, 0xee, 0xee, 0xee, 0xee]);
        assert_eq!(&store.read_source(UnitSource::View(&page_view), Some((page as u64 - 4)..(page as u64 + 4))).await.unwrap()[..], &[1, 1, 1, 1, 0xee, 0xee, 0xee, 0xee]);
        assert_eq!(store.header_of_source(UnitSource::View(&page_view)).await.unwrap().seal, seal);
        assert_eq!(&store.read_object(&view, ObjectRead::Whole).await.unwrap()[..], &expected[..]);
        assert_eq!(store.head(&view).await.unwrap().size, original.len() as u64);
        assert_eq!(&store.read_object(&view, ObjectRead::Range((page as u64 - 4)..(page as u64 + 4))).await.unwrap()[..], &[1, 1, 1, 1, 0xee, 0xee, 0xee, 0xee]);
        assert_eq!(&store.read_object(&base, ObjectRead::Range(0..4)).await.unwrap()[..], &[1; 4], "the base's other pages open for everyone");
        assert!(matches!(store.read_object(&base, ObjectRead::Range(page as u64..page as u64 + 4)).await, Err(Error::KeyPunctured { .. })),
            "the patched page of the base opens for no one");
        assert!(UnitName::new(view).is_err(),
            "a view is read and never stored");
    }

    /// A store whose keyrings lease on a clock the test moves, keeping plaintext in a cache.
    async fn cached_store() -> (Raw, UnitStore, Arc<ManualLeaseClock>) {
        use crate::plaintext_cache::{PageLock, PlaintextCacheConfig};
        struct Granted;
        impl PageLock for Granted {
            fn lock(&self, _: &[u8]) -> std::io::Result<()> { Ok(()) }
            fn unlock(&self, _: &[u8]) {}
        }
        let clock = Arc::new(ManualLeaseClock::default());
        let keys = memory_keyrings(clock.clone()).await.unwrap();
        let config = PlaintextCacheConfig { memory_bytes: 1 << 20, spill: None, swap_encrypted: false };
        let tier = PlaintextTier::On { config, budget: MemoryBudget::new(1 << 20), page_lock: Arc::new(Granted) };
        let (raw, store) = open_at_root(keys, tier);
        (raw, store, clock)
    }

    #[tokio::test]
    async fn a_hot_unit_is_opened_once_within_its_keyring_lease() {
        let (raw, store, clock) = cached_store().await;
        let unit = ObjectKey::new("~objects/c/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from_static(b"hot page")).await.unwrap();
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"hot page");
        let sealed = raw.read_object(&unit, ObjectRead::Whole).await.unwrap();
        raw.delete(&unit).await.unwrap();
        for _ in 0..3 {
            assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"hot page", "served without reading or opening the unit again");
        }
        clock.advance(keyhome::L_KEY);
        assert!(store.read_object(&unit, ObjectRead::Whole).await.is_err(), "past the lease the cached plaintext is not served");
        raw.put(&unit, sealed).await.unwrap();
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"hot page");
    }

    #[tokio::test]
    async fn a_cached_unit_checks_plaintext_and_sealed_digests() {
        let (raw, store, _) = cached_store().await;
        let unit = ObjectKey::new("~objects/c/1").unwrap();
        let plaintext = Bytes::from_static(b"verified hot page");
        let stored = store.untagged_publication(LINEAGE).put_unit(&name(&unit), ObjectForm::Opaque, plaintext.clone()).await.unwrap();
        assert_eq!(store.read_object(&unit, ObjectRead::Whole).await.unwrap(), plaintext);
        let expected = ExpectedObject { sha256: stored.sha256, length: Some(stored.length) };
        let wrong = ExpectedObject { sha256: [0; 32], ..expected };

        assert!(matches!(store.read_object(&unit, ObjectRead::Expecting(&[0; 32])).await, Err(Error::CorruptUnit { .. })));
        assert!(matches!(store.read_object(&unit, ObjectRead::Sealed(&wrong)).await, Err(Error::CorruptUnit { .. })));
        raw.delete(&unit).await.unwrap();
        assert_eq!(store.read_object(&unit, ObjectRead::Expecting(&sha256(&plaintext))).await.unwrap(), plaintext);
        assert_eq!(store.read_object(&unit, ObjectRead::Sealed(&expected)).await.unwrap(), plaintext);
    }

    #[tokio::test]
    async fn a_punctured_objects_cached_plaintext_refuses_as_erased_once_the_lease_ends() {
        let (raw, store, clock) = cached_store().await;
        let unit = ObjectKey::new("~objects/d/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from_static(b"forgettable")).await.unwrap();
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"forgettable");

        puncture_elsewhere(&store, &raw, &unit, &clock).await;
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"forgettable", "another node's puncture reaches the cache with the lease");
        clock.advance(keyhome::L_KEY);
        for _ in 0..2 {
            assert_eq!(rtdb_value::error::Anomaly::from(store.read_object(&unit, ObjectRead::Whole).await.unwrap_err()).code, "rtdb/unit-unreadable");
        }
    }

    #[tokio::test]
    async fn a_buffer_pool_over_sealed_units_serves_nothing_of_a_punctured_object_past_the_lease() {
        let (raw, store, clock) = cached_store().await;
        let unit = ObjectKey::new("~objects/e/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from_static(b"forgettable")).await.unwrap();
        let pool = crate::cache::BufferPool::new(Arc::new(store.clone()), 1 << 20, rtdb_effects::system::monotonic());
        assert_eq!(pool.get(&unit).await.unwrap().as_slice(), b"forgettable");
        assert!(!pool.holds(&unit) && pool.admit(1).is_none(), "the pool keeps neither the bytes nor a decoded view");

        puncture_elsewhere(&store, &raw, &unit, &clock).await;
        clock.advance(keyhome::L_KEY);
        let refused = pool.get(&unit).await.err().unwrap();
        assert_eq!(rtdb_value::error::Anomaly::from(refused).code, "rtdb/unit-unreadable");
    }

    #[tokio::test]
    async fn a_puncture_stops_the_node_that_ran_it_serving_the_object_at_once() {
        let (raw, store, _clock) = cached_store().await;
        let unit = ObjectKey::new("~objects/f/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), ObjectForm::Opaque, Bytes::from_static(b"forgettable")).await.unwrap();
        let pool = crate::cache::BufferPool::new(Arc::new(store.clone()), 1 << 20, rtdb_effects::system::monotonic());
        assert_eq!(pool.get(&unit).await.unwrap().as_slice(), b"forgettable");

        puncture(&store, &raw, &unit).await;
        assert_eq!(rtdb_value::error::Anomaly::from(store.read_object(&unit, ObjectRead::Whole).await.unwrap_err()).code, "rtdb/unit-unreadable");
        assert_eq!(rtdb_value::error::Anomaly::from(pool.get(&unit).await.err().unwrap()).code, "rtdb/unit-unreadable");
    }

    #[tokio::test]
    async fn open_provider_confines_unit_space_seals_units_and_routes_non_units_to_disjoint_spaces() {
        use rtdb_blob::StorageRoot;

        let raw = MemoryBlobStore::new("ns-provider-confined");
        let (opened, _retirement) = raw.open_with_retirement(&StorageRoot::parse("data/test").unwrap()).unwrap();
        let clock = Arc::new(ManualLeaseClock::default());
        let keys = memory_keyrings(clock).await.unwrap();
        let (store, spaces) = UnitStore::open_provider(opened, keys, PlaintextTier::Off).unwrap();

        // Sealed unit writes go strictly through Sealer into `units/` as ciphertext.
        let unit = ObjectKey::new("~objects/a/0").unwrap();
        let plaintext = Bytes::from_static(b"provider-confined-unit-plaintext");
        let writer = store.untagged_publication(LINEAGE);
        writer.put_unit(&name(&unit), ObjectForm::Opaque, plaintext.clone()).await.unwrap();
        assert_eq!(store.read_object(&unit, ObjectRead::Whole).await.unwrap(), plaintext);
        let ctx = ReadContext::foreground();
        let full_unit = ObjectKey::new("data/test/units/~objects/a/0").unwrap();
        let stored_bytes = raw.read(&full_unit, None, &ctx).await.unwrap();
        assert_ne!(stored_bytes, plaintext, "units/ holds only sealed ciphertext");

        // Raw put and generic put_file to any sealed family or non-unit file are refused.
        let staged = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(staged.path(), b"raw-bytes").unwrap();
        let unsealed = ObjectKey::new("~objects/a/unsealed").unwrap();
        assert!(matches!(writer.put(&unsealed, Bytes::from_static(b"raw")).await, Err(Error::InvalidKey(_))));
        assert!(matches!(writer.put_file(&unsealed, staged.path(), UploadStaging::Plain).await, Err(Error::InvalidKey(_))));
        assert!(matches!(store.put_file(&ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/r").unwrap(), staged.path(), UploadStaging::Plain).await, Err(Error::InvalidKey(_))));
        assert!(matches!(raw.read(&ObjectKey::new("data/test/units/~objects/a/unsealed").unwrap(), None, &ctx).await, Err(Error::MissingObject(_))));

        // Non-unit families route to their own disjoint spaces, never `units/`.
        let root_obj = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/0001").unwrap();
        store.put(&root_obj, Bytes::from_static(b"gone")).await.unwrap();
        assert_eq!(spaces.immutable.read(&root_obj, None, &ctx).await.unwrap(), Bytes::from_static(b"gone"));
        assert!(matches!(raw.read(&ObjectKey::new("data/test/units/db/00000000-0000-0000-0000-000000000001/roots/0001").unwrap(), None, &ctx).await, Err(Error::MissingObject(_))));

        let reg_key = ObjectKey::new("collection/roots/db-1").unwrap();
        store.put(&reg_key, Bytes::from_static(b"reg-v1")).await.unwrap();
        assert_eq!(spaces.registers.get_tagged(&reg_key, &ctx).await.unwrap().unwrap().0, Bytes::from_static(b"reg-v1"));
        assert!(matches!(raw.read(&ObjectKey::new("data/test/units/collection/roots/db-1").unwrap(), None, &ctx).await, Err(Error::MissingObject(_))));
    }
}
