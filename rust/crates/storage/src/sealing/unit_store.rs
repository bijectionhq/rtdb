//! A store whose units, the objects under `~objects/`, `catalog/` and `data/<domain>/erasures/`, are sealed under an
//! incarnation's key generation.
//! Reads open them by their header's generation; writes seal them under the generation the writer's handle names.
//! An object of a plaintext [`KeyFamily`] passes through unchanged, and a key in no family is refused.
//! With [`ReadTiers`], units are read through the node's disk cache and its zone's peers as stored, sealed; every other
//! object is read from the provider alone.
//!
//! A unit is never offered as a local file (see `local_file`), so a scan reads its ranges through the store and opens
//! only the frames it covers. With a [`PlaintextCache`], a whole unit's opened bytes are kept for the lease of the key
//! that opened them (DEC-E6).

use std::{ops::Range, path::Path, sync::Arc, time::Instant};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_crypt::DataKey;
use rtdb_types::kernel::KeyName;

use super::{
    plaintext_cache::{CacheInsertion, EntryTag, ExpectedDigest, PlaintextCache},
    unit::{self, HEADER_BYTES, UnitHeader},
    unit_keys::UnitKeys,
};
use crate::{
    Error, ExpectedObject, ObjectKey, ObjectStore, Result, StoredObject, StoredUnit,
    object_store::{digest_mismatch, sha256},
    read_tiers::ReadTiers,
    reclaim::ledger::StoreLedgerRevision,
};

/// The families of key a storage domain holds.
/// Each family is either sealed, or plaintext with the reason it holds no data in its variant's name.
/// A key in no family is refused rather than passed through, so a new kind of object cannot reach the provider unsealed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyFamily {
    /// `~objects/`: data files, derived artefacts and directory pages, create-only.
    Object,
    /// `catalog/`: catalog pages and roots, create-only.
    CatalogPage,
    /// `data/<domain>/erasures/`: erasure notices, create-only.
    ErasureNotice,
    /// `unit-keys/`: unit keys wrapped by the key service.
    WrappedUnitKey,
    /// `~rtdb-v1/<db>/`: token keys wrapped by the key service.
    WrappedTokenKey,
    /// `data/<domain>/ledger`: key ledgers, whose revisions are sealed under the ledger key, and that key, wrapped.
    SelfSealedLedger,
    /// `roots/`: the root registry, object names and positions.
    RegistryOfNames,
    /// `db/<db>/roots/`: root objects, positions and the reference of a catalog top page.
    RootOfPositions,
    /// `lineage/` and `unrooted/`: manifests of database ids and positions.
    ManifestOfIds,
    /// `lost/`: a lost database's successor id.
    SuccessorId,
    /// `disposed/`: empty tombstones.
    EmptyTombstone,
    /// `collection/`: collection candidates and condemned object names.
    CollectionOfNames,
    /// `tags/`: tenure tags, empty objects named by a database id, an epoch and an object name.
    TenureTag,
}

impl KeyFamily {
    pub fn of(key: &ObjectKey) -> Result<Self> {
        let path = key.as_str();
        let (head, rest) = path.split_once('/').unwrap_or((path, ""));
        let family = match (head, rest) {
            (_, "") => None,
            ("~objects", _) => Some(Self::Object),
            ("catalog", _) => Some(Self::CatalogPage),
            ("unit-keys", _) => Some(Self::WrappedUnitKey),
            ("~rtdb-v1", _) => Some(Self::WrappedTokenKey),
            ("roots", _) => Some(Self::RegistryOfNames),
            ("db", rest) => rest.split_once('/').filter(|(_, path)| path.starts_with("roots/")).map(|_| Self::RootOfPositions),
            ("lineage" | "unrooted", _) => Some(Self::ManifestOfIds),
            ("lost", _) => Some(Self::SuccessorId),
            ("disposed", _) => Some(Self::EmptyTombstone),
            ("collection", _) => Some(Self::CollectionOfNames),
            ("tags", _) => Some(Self::TenureTag),
            ("data", rest) => match rest.split_once('/') {
                Some((_, path)) if path.starts_with("erasures/") => Some(Self::ErasureNotice),
                Some((_, path)) if path == "ledger" || path.starts_with("ledger/") => Some(Self::SelfSealedLedger),
                _ => None,
            },
            _ => None,
        };
        family.ok_or_else(|| Error::UnsealedKeyFamily { key: key.to_string() })
    }

    /// Whether the family's objects are units, sealed under a key generation.
    pub fn sealed(self) -> bool {
        match self {
            Self::Object | Self::CatalogPage | Self::ErasureNotice => true,
            Self::WrappedUnitKey | Self::WrappedTokenKey | Self::SelfSealedLedger | Self::RegistryOfNames
            | Self::RootOfPositions | Self::ManifestOfIds | Self::SuccessorId | Self::EmptyTombstone
            | Self::CollectionOfNames | Self::TenureTag => false,
        }
    }

    /// Whether a copy of one of the family's objects may be read from a disk cache or a zone peer: only an object
    /// that never changes once written may, and every such family is sealed.
    pub fn cacheable(self) -> bool { self.sealed() }
}

/// Whether `key` names a unit: a published object, a catalog page or an erasure notice.
/// A key in no family is not one.
pub fn is_unit(key: &ObjectKey) -> bool { KeyFamily::of(key).is_ok_and(KeyFamily::sealed) }

/// Whether `key` names a unit, refusing a key in no family.
fn sealed_family(key: &ObjectKey) -> Result<bool> { Ok(KeyFamily::of(key)?.sealed()) }

/// A unit opened under a key lease, with an insertion for the cache that admitted it.
struct Leased {
    plaintext: Bytes,
    generation: KeyName,
    until: Instant,
    insertion: Option<(CacheInsertion, [u8; 32])>,
}

/// What a cached or peer-served copy opened to.
enum Opened { Verified(Leased), Mismatched }

/// What a unit writer records before it uploads a published object or a catalog page: the tenure the bytes are written
/// for, so collection keeps them until a root reaches them or that tenure is known to have ended (SPEC r4 §6.3).
#[async_trait]
pub trait UploadTag: Send + Sync {
    async fn tag(&self, key: &ObjectKey) -> Result<()>;
}

/// The generation a writer seals under, and the tag it records each upload with.
#[derive(Clone)]
struct Sealing {
    generation: KeyName,
    tag: Arc<dyn UploadTag>,
}

#[derive(Clone)]
pub struct UnitStore {
    inner: Arc<dyn ObjectStore>,
    keys: Arc<UnitKeys>,
    sealing: Option<Sealing>,
    tiers: Option<Arc<ReadTiers>>,
    plaintext: Option<Arc<PlaintextCache>>,
}

impl UnitStore {
    /// A store that opens units and refuses to write one.
    pub fn new(inner: Arc<dyn ObjectStore>, keys: Arc<UnitKeys>) -> Self {
        Self { inner, keys, sealing: None, tiers: None, plaintext: None }
    }

    /// The same store, keeping the whole units it opens in `cache`.
    pub fn with_plaintext_cache(self, cache: Arc<PlaintextCache>) -> Self {
        Self { plaintext: Some(cache), ..self }
    }

    /// Forgets `generation`'s unit key and every plaintext this node opened under it; a destroy of the generation
    /// calls this before it reports done.
    pub fn forget_generation(&self, generation: KeyName) {
        self.keys.forget(generation);
        if let Some(cache) = &self.plaintext { cache.evict_generation(generation); }
    }

    /// Forgets every plaintext this node keeps of the custody group `group` that `origin` created; a destroy of the
    /// group's key calls this before it reports done.
    pub fn forget_custody(&self, origin: [u8; 16], group: [u8; 16]) {
        if let Some(cache) = &self.plaintext { cache.evict_custody(origin, group); }
    }

    /// `key`'s plaintext from the cache, which refuses an erased generation as this store's reads do.
    async fn cached(
        &self,
        key: &ObjectKey,
        expected: Option<ExpectedDigest<'_>>,
    ) -> Result<Option<Bytes>> {
        let Some(cache) = self.plaintext.as_ref().filter(|_| KeyFamily::of(key).is_ok_and(KeyFamily::cacheable)) else { return Ok(None) };
        cache.get(key, &self.keys, expected).await.map_err(|error| match error {
            Error::UnitErased { generation, .. } => Error::UnitErased { key: key.to_string(), generation },
            error => error,
        })
    }

    /// Keeps `key`'s verified plaintext for the lease of the key that opened it, and returns it.
    fn remember(&self, key: &ObjectKey, leased: Leased) -> Bytes {
        if let (Some(cache), Some((insertion, sealed_digest))) =
            (&self.plaintext, &leased.insertion)
        {
            cache.insert(
                insertion,
                key,
                &leased.plaintext,
                *sealed_digest,
                EntryTag {
                    generation: leased.generation,
                    custody: None,
                },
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
    /// served does not open. An erased generation is refused whichever copy is read.
    async fn tiered<'a, T, F, R>(&'a self, key: &'a ObjectKey, read: F) -> Result<T>
    where F: Fn(&'a Arc<dyn ObjectStore>) -> R, R: std::future::Future<Output = Result<T>> {
        let Some(tiers) = self.tiers(key) else { return read(&self.inner).await };
        match read(tiers.store()).await {
            Err(Error::CorruptUnit { .. }) => {
                tiers.forget(key);
                read(&self.inner).await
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

    pub fn keys(&self) -> &Arc<UnitKeys> {
        &self.keys
    }

    /// The same store, sealing the units it writes under `generation` and tagging each published object and catalog
    /// page with `tag` before uploading it.
    pub fn sealing(&self, generation: KeyName, tag: Arc<dyn UploadTag>) -> Arc<dyn ObjectStore> {
        Arc::new(Self { sealing: Some(Sealing { generation, tag }), ..self.clone() })
    }

    #[cfg(test)]
    pub(crate) fn untagged_sealing(&self, generation: KeyName) -> Arc<dyn ObjectStore> {
        struct Untagged;
        #[async_trait]
        impl UploadTag for Untagged {
            async fn tag(&self, _key: &ObjectKey) -> Result<()> { Ok(()) }
        }
        self.sealing(generation, Arc::new(Untagged))
    }

    /// The sealing generation, after tagging `key` when collection lists its family. Only a handle from
    /// [`UnitStore::sealing`] carries a tag, so every other store refuses those families.
    async fn sealed_upload(&self, key: &ObjectKey) -> Result<KeyName> {
        let unsealed = || Error::Task(format!("Unit {key} is written only under a sealing generation"));
        match (KeyFamily::of(key)?, &self.sealing) {
            (KeyFamily::Object | KeyFamily::CatalogPage, Some(sealing)) => {
                sealing.tag.tag(key).await?;
                Ok(sealing.generation)
            }
            (KeyFamily::Object | KeyFamily::CatalogPage, None) => Err(Error::UntaggedUpload { key: key.to_string() }),
            (KeyFamily::ErasureNotice, Some(sealing)) => Ok(sealing.generation),
            (KeyFamily::ErasureNotice, None) => Err(unsealed()),
            (KeyFamily::WrappedUnitKey | KeyFamily::WrappedTokenKey | KeyFamily::SelfSealedLedger | KeyFamily::RegistryOfNames
                | KeyFamily::RootOfPositions | KeyFamily::ManifestOfIds | KeyFamily::SuccessorId | KeyFamily::EmptyTombstone
                | KeyFamily::CollectionOfNames | KeyFamily::TenureTag, _) => Err(Error::UnsealedKeyFamily { key: key.to_string() }),
        }
    }

    async fn unit_key(&self, key: &ObjectKey, generation: KeyName) -> Result<Arc<DataKey>> {
        self.keys.key(generation).await.map_err(|error| match error {
            Error::UnitErased { generation, .. } => Error::UnitErased { key: key.to_string(), generation },
            error => error,
        })
    }

    async fn open(&self, key: &ObjectKey, sealed: &[u8]) -> Result<Bytes> {
        Ok(self.open_leased(key, sealed).await?.plaintext)
    }

    async fn open_leased(&self, key: &ObjectKey, sealed: &[u8]) -> Result<Leased> {
        let header = UnitHeader::parse(key, sealed)?;
        let insertion = self
            .plaintext
            .as_ref()
            .filter(|_| KeyFamily::of(key).is_ok_and(KeyFamily::cacheable))
            .map(|cache| cache.insertion());
        let (unit_key, until) = self.keys.lease(header.key).await.map_err(|error| match error {
            Error::UnitErased { generation, .. } => Error::UnitErased { key: key.to_string(), generation },
            error => error,
        })?;
        Ok(Leased {
            plaintext: unit::open(&unit_key, key, sealed)?,
            generation: header.key,
            until,
            insertion: insertion.map(|permit| (permit, sha256(sealed))),
        })
    }

    async fn header(store: &Arc<dyn ObjectStore>, key: &ObjectKey) -> Result<UnitHeader> {
        UnitHeader::parse(key, &store.get_range(key, 0..HEADER_BYTES as u64).await?)
    }

    /// Reads a unit from this node's cache, then the zone peer its rank prefers, then the provider, keeping a peer's
    /// copy only once it opens to `expected`; a copy that does not is forgotten and the next tier read.
    async fn open_expecting(&self, key: &ObjectKey, expected: &[u8; 32]) -> Result<Leased> {
        if let Some(tiers) = self.tiers(key) {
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
            match self.opened(key, &tiers.store().get(key).await?, expected).await? {
                Opened::Verified(plaintext) => return Ok(plaintext),
                Opened::Mismatched => tiers.forget(key),
            }
        }
        match self.opened(key, &self.inner.get(key).await?, expected).await? {
            Opened::Verified(plaintext) => Ok(plaintext),
            Opened::Mismatched => Err(digest_mismatch(key)),
        }
    }

    /// The tiered read [`ObjectStore::get_expecting_sealed`] describes.
    async fn open_expecting_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<Leased> {
        let matches = |sealed: &Bytes| sha256(sealed) == expected.sha256;
        if let Some(tiers) = self.tiers(key) {
            if let Some(sealed) = tiers.local(key) {
                if matches(&sealed) { return self.open_leased(key, &sealed).await; }
                tiers.forget(key);
            }
            if expected.length.is_some() {
                self.prefetch_sealed(key, expected).await?;
            } else if let Some(sealed) = tiers.peer(key).await {
                if matches(&sealed) {
                    tiers.keep(key, &sealed);
                    return self.open_leased(key, &sealed).await;
                }
                tracing::warn!(%key, "A zone peer's copy does not match its catalog digest; reading the provider");
            }
            let sealed = tiers.store().get(key).await?;
            if matches(&sealed) { return self.open_leased(key, &sealed).await; }
            tiers.forget(key);
        }
        let sealed = self.inner.get(key).await?;
        if !matches(&sealed) { return Err(digest_mismatch(key)); }
        self.open_leased(key, &sealed).await
    }

    /// Accepts an existing unit as a completed retry when it opens to the same plaintext, whatever its salt or generation.
    async fn existing(&self, key: &ObjectKey, plaintext: &[u8]) -> Result<StoredUnit> {
        let sealed = self.inner.get_fresh(key).await?;
        let header = UnitHeader::parse(key, &sealed)?;
        if &self.open(key, &sealed).await?[..] != plaintext {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        Ok(StoredUnit { sha256: sha256(&sealed), length: header.length, sealed: Some(header.key) })
    }
}

#[async_trait]
impl ObjectStore for UnitStore {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        if !sealed_family(key)? { return self.inner.head(key).await; }
        let length = self.tiered(key, move |store| async move { Ok(Self::header(store, key).await?.length) }).await?;
        Ok(StoredObject { key: key.clone(), size: length })
    }

    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        if !sealed_family(key)? { return self.inner.head_fresh(key).await; }
        self.head(key).await
    }

    async fn get(&self, key: &ObjectKey) -> Result<Bytes> {
        if !sealed_family(key)? { return self.inner.get(key).await; }
        if let Some(plaintext) = self.cached(key, None).await? {
            return Ok(plaintext);
        }
        let leased = self.tiered(key, move |store| async move { self.open_leased(key, &store.get(key).await?).await }).await?;
        Ok(self.remember(key, leased))
    }

    /// Reads a unit from this node's cache, then the zone peer its rank prefers, then the provider, keeping a peer's
    /// copy only once it opens to `expected`; a copy that does not is forgotten and the next tier read.
    async fn get_expecting(&self, key: &ObjectKey, expected: &[u8; 32]) -> Result<Bytes> {
        if !sealed_family(key)? { return self.inner.get_expecting(key, expected).await; }
        if let Some(plaintext) = self
            .cached(key, Some(ExpectedDigest::Plaintext(expected)))
            .await?
        {
            return Ok(plaintext);
        }
        let leased = self.open_expecting(key, expected).await?;
        Ok(self.remember(key, leased))
    }

    /// Reads a unit's stored bytes from this node's cache, then the zone peer its rank prefers, then the provider,
    /// taking the first copy that hashes to `expected` and dropping one that does not, and opens them.
    /// With its length known, the peer's copy is fetched in ranges by [`ObjectStore::prefetch_sealed`], whatever its
    /// size; without it, in one request of at most [`crate::peer_cache::MAX_PEER_RANGE_BYTES`].
    async fn get_expecting_sealed(
        &self,
        key: &ObjectKey,
        expected: &ExpectedObject,
    ) -> Result<Bytes> {
        if !sealed_family(key)? { return self.inner.get_expecting_sealed(key, expected).await; }
        if let Some(plaintext) = self
            .cached(key, Some(ExpectedDigest::Sealed(&expected.sha256)))
            .await?
        {
            return Ok(plaintext);
        }
        let leased = self.open_expecting_sealed(key, expected).await?;
        Ok(self.remember(key, leased))
    }

    /// Fills this node's cache with a unit from the zone peer its rank prefers, in ranges, where the cache holds
    /// none of it and `expected` records its length; the copy is kept only once its stored bytes match.
    async fn prefetch_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<()> {
        let (Some(tiers), Some(length)) = (self.tiers(key), expected.length) else { return Ok(()) };
        if !tiers.holds(key) { tiers.fill_from_peer(key, unit::sealed_length(length), &expected.sha256).await; }
        Ok(())
    }

    async fn get_fresh(&self, key: &ObjectKey) -> Result<Bytes> {
        let sealed = sealed_family(key)?;
        let bytes = self.inner.get_fresh(key).await?;
        if !sealed { return Ok(bytes); }
        self.open(key, &bytes).await
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        if !sealed_family(key)? { return self.inner.get_range(key, range).await; }
        let range = &range;
        self.tiered(key, move |store| async move {
            let header = Self::header(store, key).await?;
            let frames = header.covering(key, range)?;
            if frames.is_empty() { return Ok(Bytes::new()); }
            let unit_key = self.unit_key(key, header.key).await?;
            let sealed = store.get_range(key, header.physical(&frames)).await?;
            unit::open_range(&unit_key, key, &header, range.clone(), &sealed)
        }).await
    }

    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        if !sealed_family(key)? { return self.inner.put(key, bytes).await; }
        self.put_unit(key, bytes).await.map(drop)
    }

    async fn create_ledger_revision(
        &self,
        revision: &StoreLedgerRevision,
        bytes: Bytes,
    ) -> Result<()> {
        if sealed_family(revision.key())? {
            return Err(Error::InvalidKey(revision.key().to_string()));
        }
        self.inner.create_ledger_revision(revision, bytes).await
    }

    async fn latest_ledger_revision(&self, base: &ObjectKey) -> Result<Option<u64>> {
        self.inner.latest_ledger_revision(base).await
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        if !sealed_family(key)? { return self.inner.put_file(key, source).await; }
        self.put_unit_file(key, source).await.map(drop)
    }

    async fn put_unit(&self, key: &ObjectKey, bytes: Bytes) -> Result<StoredUnit> {
        if !sealed_family(key)? { return self.inner.put_unit(key, bytes).await; }
        let generation = self.sealed_upload(key).await?;
        let unit_key = self.unit_key(key, generation).await?;
        let sealed = unit::seal(&unit_key, generation, key, &bytes)?;
        let stored = StoredUnit { sha256: sha256(&sealed), length: bytes.len() as u64, sealed: Some(generation) };
        match self.inner.put(key, sealed).await {
            Ok(()) => Ok(stored),
            Err(Error::ConflictingObject(_)) => self.existing(key, &bytes).await,
            Err(error) => Err(error),
        }
    }

    async fn put_unit_file(&self, key: &ObjectKey, source: &Path) -> Result<StoredUnit> {
        if !sealed_family(key)? { return self.inner.put_unit_file(key, source).await; }
        let generation = self.sealed_upload(key).await?;
        let unit_key = self.unit_key(key, generation).await?;
        let (object, path) = (key.clone(), source.to_path_buf());
        let (sealed, sha256, length) = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut plaintext = std::fs::File::open(&path).map_err(|error| Error::io(&path, error))?;
            let length = plaintext.metadata().map_err(|error| Error::io(&path, error))?.len();
            let mut sealed = tempfile::NamedTempFile::new().map_err(|error| Error::io(&path, error))?;
            let (sha256, _) = unit::seal_stream(&unit_key, generation, &object, length, &mut plaintext, sealed.as_file_mut())?;
            sealed.as_file().sync_all().map_err(|error| Error::io(&path, error))?;
            Ok((sealed, sha256, length))
        }).await.map_err(|error| Error::Task(error.to_string()))??;
        match self.inner.put_file(key, sealed.path()).await {
            Ok(()) => Ok(StoredUnit { sha256, length, sealed: Some(generation) }),
            Err(Error::ConflictingObject(_)) => {
                let plaintext = tokio::fs::read(source).await.map_err(|error| Error::io(source, error))?;
                self.existing(key, &plaintext).await
            }
            Err(error) => Err(error),
        }
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        self.inner.list(directory).await
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        KeyFamily::of(key)?;
        let tiers = self.tiers(key);
        if let Some(tiers) = tiers { tiers.forget(key); }
        self.inner.delete(key).await?;
        if let Some(tiers) = tiers { tiers.forget(key); }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_crypt::{KeyService as _, LocalKeyService};
    use rtdb_types::{MemoryBudget, kernel::Incarnation};

    use super::*;
    use crate::{
        MemoryStore,
        reclaim::ledger::{CasOutcome, Ledger},
    };

    async fn store(generation: KeyName) -> (Arc<MemoryStore>, UnitStore) {
        let raw = Arc::new(MemoryStore::default());
        let service = Arc::new(LocalKeyService::default());
        service.create(generation).await.unwrap();
        let keys = Arc::new(UnitKeys::new(raw.clone(), service, MemoryBudget::new(usize::MAX)));
        keys.create(generation).await.unwrap();
        let units = UnitStore::new(raw.clone(), keys);
        (raw, units)
    }

    #[tokio::test]
    async fn ledger_registers_keep_create_only_control_objects_through_unit_storage() {
        let generation = KeyName {
            domain: Incarnation([6; 32]),
            generation: 1,
        };
        let (raw, store) = store(generation).await;
        let base = ObjectKey::new("data/erasures/ledger/domain").unwrap();
        let ledger = Ledger::in_store(Arc::new(store.clone()), base.clone());
        let writer = ledger.read().await.unwrap();
        let stale = ledger.read().await.unwrap();
        let bytes = Bytes::from_static(b"ledger revision");
        assert_eq!(
            writer.cas(bytes.clone()).await.unwrap(),
            CasOutcome::Committed { revision: 1 }
        );
        assert_eq!(
            stale.cas(bytes.clone()).await.unwrap(),
            CasOutcome::Conflict
        );
        assert_eq!(store.latest_ledger_revision(&base).await.unwrap(), Some(1));
        let snapshot = Ledger::in_store(raw.clone(), base).read().await.unwrap();
        assert_eq!(snapshot.revision(), 1);
        assert_eq!(snapshot.bytes(), Some(&bytes));

        let unit_base = ObjectKey::new("~objects/ledger").unwrap();
        let invalid = Ledger::in_store(Arc::new(store), unit_base.clone());
        let error = invalid.read().await.unwrap().cas(bytes).await.unwrap_err();
        assert_eq!(error.code, "rtdb.storage/invalid-key");
        assert!(raw.list(Some(&unit_base)).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_erasure_notice_uses_its_generation_in_the_erasures_domain() {
        let generation = KeyName {
            domain: Incarnation([6; 32]),
            generation: 1,
        };
        let (raw, store) = store(generation).await;
        let notice = ObjectKey::new(
            "data/erasures/erasures/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/0000000000000001",
        )
        .unwrap();
        let body = Bytes::from_static(b"erasure notice");
        store
            .untagged_sealing(generation)
            .put(&notice, body.clone())
            .await
            .unwrap();

        let sealed = raw.get(&notice).await.unwrap();
        assert_eq!(UnitHeader::parse(&notice, &sealed).unwrap().key, generation);
        assert_eq!(store.get(&notice).await.unwrap(), body);
    }

    #[tokio::test]
    async fn units_are_sealed_at_rest_and_open_by_range_while_control_objects_pass_through() {
        let generation = KeyName { domain: Incarnation([6; 32]), generation: 1 };
        let (raw, store) = store(generation).await;
        let writer = store.untagged_sealing(generation);
        let unit = ObjectKey::new("~objects/a/0").unwrap();
        let body: Vec<u8> = (0..100_000u32).map(|byte| byte as u8).collect();
        let stored = writer.put_unit(&unit, Bytes::from(body.clone())).await.unwrap();

        let at_rest = raw.get(&unit).await.unwrap();
        assert_eq!((stored.sha256, stored.length, stored.sealed), (sha256(&at_rest), body.len() as u64, Some(generation)),
            "the digest covers the sealed bytes, the length the plaintext");
        assert!(at_rest.windows(16).all(|window| window != &body[..16]), "no plaintext is at rest");
        assert_eq!(&store.get(&unit).await.unwrap()[..], &body[..]);
        assert_eq!(&store.get_range(&unit, 70_000..70_100).await.unwrap()[..], &body[70_000..70_100]);
        assert_eq!(store.head(&unit).await.unwrap().size, body.len() as u64);

        assert!(store.put_unit(&unit, Bytes::from_static(b"x")).await.is_err(), "a store without a sealing generation writes no unit");
        writer
            .put_unit(&unit, Bytes::from(body))
            .await
            .expect("a retry of the same plaintext is a completed write");
        assert!(matches!(
            writer.put_unit(&unit, Bytes::from_static(b"other")).await,
            Err(Error::ConflictingObject(_))
        ));

        let control = ObjectKey::new("roots/x").unwrap();
        store
            .put(&control, Bytes::from_static(b"plain"))
            .await
            .unwrap();
        assert_eq!(&raw.get(&control).await.unwrap()[..], b"plain");
    }

    #[tokio::test]
    async fn a_raw_put_to_a_published_object_or_catalog_page_refuses() {
        let generation = KeyName { domain: Incarnation([6; 32]), generation: 1 };
        let (raw, store) = store(generation).await;
        for key in ["~objects/a/0", "catalog/ab/0000000000000001"] {
            let key = ObjectKey::new(key).unwrap();
            assert!(matches!(store.put(&key, Bytes::from_static(b"x")).await, Err(Error::UntaggedUpload { .. })), "{key} has no tag");
            assert!(raw.get(&key).await.is_err(), "and nothing reached the provider");
        }
    }

    #[tokio::test]
    async fn a_key_in_no_family_is_refused_and_never_reaches_the_provider() {
        let generation = KeyName { domain: Incarnation([6; 32]), generation: 1 };
        let (raw, store) = store(generation).await;
        let writer = store.untagged_sealing(generation);
        for key in ["tables/public$docs/term-directory/pages/00.arrow", "ordered-index/v2/x", "data/d/other", "~objects", "catalog"] {
            let key = ObjectKey::new(key).unwrap();
            let refused = writer.put(&key, Bytes::from_static(b"plaintext")).await.unwrap_err();
            assert!(matches!(&refused, Error::UnsealedKeyFamily { .. }), "{key} is refused");
            let anomaly = rtdb_types::Anomaly::from(refused);
            assert_eq!((anomaly.code.as_str(), anomaly.category), ("rtdb/unsealed-key-family", rtdb_types::AnomalyCategory::Fault));
            assert!(matches!(store.get(&key).await, Err(Error::UnsealedKeyFamily { .. })));
            assert!(matches!(store.delete(&key).await, Err(Error::UnsealedKeyFamily { .. })));
        }
        assert!(raw.list(None).await.unwrap().iter().all(|object| KeyFamily::of(&object.key).is_ok()));
    }

    #[test]
    fn every_key_the_domain_writes_has_a_family() {
        let families = [
            ("~objects/0123/0", KeyFamily::Object),
            ("catalog/ab/0000000000000001", KeyFamily::CatalogPage),
            ("data/d/erasures/ab/0000000000000001.0000000000000001", KeyFamily::ErasureNotice),
            ("data/d/erasures/pages/ab/1.1/00000001.00000001", KeyFamily::ErasureNotice),
            ("unit-keys/ab/0000000000000001", KeyFamily::WrappedUnitKey),
            ("~rtdb-v1/ab/keys/0000000000000001", KeyFamily::WrappedTokenKey),
            ("data/d/ledger/key", KeyFamily::SelfSealedLedger),
            ("data/d/ledger/domain/0000000000000001", KeyFamily::SelfSealedLedger),
            ("roots/ab/0000000000000001", KeyFamily::RegistryOfNames),
            ("db/ab/roots/00000000000000000001", KeyFamily::RootOfPositions),
            ("lineage/ab/0000000000000001", KeyFamily::ManifestOfIds),
            ("unrooted/ab/0000000000000001", KeyFamily::ManifestOfIds),
            ("lost/ab", KeyFamily::SuccessorId),
            ("disposed/ab", KeyFamily::EmptyTombstone),
            ("collection/candidates/0000000000000001", KeyFamily::CollectionOfNames),
            ("collection/condemned/0000000000000001", KeyFamily::CollectionOfNames),
        ];
        for (key, family) in families {
            assert_eq!(KeyFamily::of(&ObjectKey::new(key).unwrap()).unwrap(), family, "{key}");
        }
        assert!(KeyFamily::of(&ObjectKey::new("db/ab/other").unwrap()).is_err());
    }

    #[tokio::test]
    async fn a_destroyed_generations_units_refuse_as_erased_once_the_cached_key_lease_ends() {
        use std::time::{Duration, Instant};
        let generation = KeyName { domain: Incarnation([7; 32]), generation: 1 };
        let raw = Arc::new(MemoryStore::default());
        let service = Arc::new(LocalKeyService::default());
        service.create(generation).await.unwrap();
        let start = Instant::now();
        let offset = Arc::new(parking_lot::Mutex::new(Duration::ZERO));
        let clock = Arc::clone(&offset);
        let keys = UnitKeys::new(raw.clone(), service.clone(), MemoryBudget::new(usize::MAX))
            .with_clock(Arc::new(move || start + *clock.lock()));
        keys.create(generation).await.unwrap();
        let store = UnitStore::new(raw, Arc::new(keys));
        let unit = ObjectKey::new("~objects/b/0").unwrap();
        store.untagged_sealing(generation).put_unit(&unit, Bytes::from_static(b"forgettable")).await.unwrap();

        service.destroy(&crate::reclaim::test_grants::condemn(generation)).await.unwrap();
        assert_eq!(&store.get(&unit).await.unwrap()[..], b"forgettable", "a cached key serves until its lease ends");
        *offset.lock() = super::super::unit_keys::UNIT_KEY_LEASE;
        let erased = store.get(&unit).await.unwrap_err();
        assert!(matches!(&erased, Error::UnitErased { generation: 1, .. }));
        assert_eq!(rtdb_types::Anomaly::from(erased).code, "rtdb/unit-erased");
        assert_eq!(rtdb_types::Anomaly::from(store.get_range(&unit, 0..4).await.unwrap_err()).code, "rtdb/unit-erased");
    }

    /// A store over a fresh key service whose unit keys lease on a clock the test moves, keeping plaintext in a cache.
    async fn cached_store(generation: KeyName) -> (Arc<MemoryStore>, Arc<LocalKeyService>, UnitStore, Arc<parking_lot::Mutex<std::time::Duration>>) {
        use super::super::plaintext_cache::{PageLock, PlaintextCache, PlaintextCacheConfig};
        struct Granted;
        impl PageLock for Granted {
            fn lock(&self, _: &[u8]) -> std::io::Result<()> { Ok(()) }
            fn unlock(&self, _: &[u8]) {}
        }
        let raw = Arc::new(MemoryStore::default());
        let service = Arc::new(LocalKeyService::default());
        service.create(generation).await.unwrap();
        let start = std::time::Instant::now();
        let offset = Arc::new(parking_lot::Mutex::new(std::time::Duration::ZERO));
        let clock = Arc::clone(&offset);
        let keys = UnitKeys::new(raw.clone(), service.clone(), MemoryBudget::new(usize::MAX))
            .with_clock(Arc::new(move || start + *clock.lock()));
        keys.create(generation).await.unwrap();
        let config = PlaintextCacheConfig { memory_bytes: 1 << 20, spill: None, swap_encrypted: false };
        let cache = PlaintextCache::enable(&config, MemoryBudget::new(1 << 20), Arc::new(Granted)).unwrap().expect("the lock is granted");
        (raw.clone(), service, UnitStore::new(raw, Arc::new(keys)).with_plaintext_cache(cache), offset)
    }

    #[tokio::test]
    async fn a_hot_unit_is_opened_once() {
        let generation = KeyName { domain: Incarnation([8; 32]), generation: 1 };
        let (raw, _, store, _) = cached_store(generation).await;
        let unit = ObjectKey::new("~objects/c/0").unwrap();
        store.untagged_sealing(generation).put_unit(&unit, Bytes::from_static(b"hot page")).await.unwrap();
        assert_eq!(&store.get(&unit).await.unwrap()[..], b"hot page");
        raw.delete(&unit).await.unwrap();
        for _ in 0..3 {
            assert_eq!(&store.get(&unit).await.unwrap()[..], b"hot page", "served without reading or opening the unit again");
        }
    }

    #[tokio::test]
    async fn a_cached_unit_checks_plaintext_and_sealed_digests() {
        let generation = KeyName {
            domain: Incarnation([8; 32]),
            generation: 1,
        };
        let (raw, _, store, _) = cached_store(generation).await;
        let unit = ObjectKey::new("~objects/c/1").unwrap();
        let plaintext = Bytes::from_static(b"verified hot page");
        let stored = store
            .untagged_sealing(generation)
            .put_unit(&unit, plaintext.clone())
            .await
            .unwrap();
        assert_eq!(store.get(&unit).await.unwrap(), plaintext);
        let expected = ExpectedObject {
            sha256: stored.sha256,
            length: Some(stored.length),
        };
        let wrong = ExpectedObject {
            sha256: [0; 32],
            ..expected
        };

        assert!(matches!(
            store.get_expecting(&unit, &[0; 32]).await,
            Err(Error::CorruptUnit { .. })
        ));
        assert!(matches!(
            store.get_expecting_sealed(&unit, &wrong).await,
            Err(Error::CorruptUnit { .. })
        ));
        raw.delete(&unit).await.unwrap();
        assert_eq!(
            store
                .get_expecting(&unit, &sha256(&plaintext))
                .await
                .unwrap(),
            plaintext
        );
        assert_eq!(
            store.get_expecting_sealed(&unit, &expected).await.unwrap(),
            plaintext
        );
    }

    #[tokio::test]
    async fn a_destroyed_generations_cached_plaintext_refuses_as_erased_once_the_key_lease_ends_and_never_serves_again() {
        let generation = KeyName { domain: Incarnation([9; 32]), generation: 1 };
        let (_, service, store, offset) = cached_store(generation).await;
        let unit = ObjectKey::new("~objects/d/0").unwrap();
        store.untagged_sealing(generation).put_unit(&unit, Bytes::from_static(b"forgettable")).await.unwrap();
        assert_eq!(&store.get(&unit).await.unwrap()[..], b"forgettable");

        service.destroy(&crate::reclaim::test_grants::condemn(generation)).await.unwrap();
        *offset.lock() = super::super::unit_keys::UNIT_KEY_LEASE;
        for _ in 0..2 {
            assert_eq!(rtdb_types::Anomaly::from(store.get(&unit).await.unwrap_err()).code, "rtdb/unit-erased");
        }
    }

    #[tokio::test]
    async fn the_destroying_node_drops_plaintext_and_rejects_a_delayed_cache_fill() {
        let generation = KeyName { domain: Incarnation([10; 32]), generation: 1 };
        let (raw, service, store, _) = cached_store(generation).await;
        let unit = ObjectKey::new("~objects/e/0").unwrap();
        store.untagged_sealing(generation).put_unit(&unit, Bytes::from_static(b"forgettable")).await.unwrap();
        assert_eq!(&store.get(&unit).await.unwrap()[..], b"forgettable");
        let sealed = raw.get(&unit).await.unwrap();
        let delayed = store.open_leased(&unit, &sealed).await.unwrap();

        service.destroy(&crate::reclaim::test_grants::condemn(generation)).await.unwrap();
        store.forget_generation(generation);
        store.remember(&unit, delayed);
        assert_eq!(store.plaintext.as_ref().unwrap().resident_bytes(), 0);
        assert_eq!(rtdb_types::Anomaly::from(store.get(&unit).await.unwrap_err()).code, "rtdb/unit-erased");
    }
}
