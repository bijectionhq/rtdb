use std::{collections::BTreeMap, sync::{Arc, OnceLock}};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_crypt::{Generation, Kms, tokens::{ImportedPageKeys, PageKey, PageKeyId, WrappedPageKey}};
use rtdb_storage::{Error, ObjectKey, ObjectStore, ObjectVersionHold};
use rtdb_types::{Anomaly, PhysicalObjectVersion, Result, Timestamp};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const MAX_INDEX_BYTES: usize = 1 << 20;

pub struct VerifiedPageKeys {
    pub versions: Vec<PhysicalObjectVersion>,
    pub unreadable_by: Option<i64>,
}

pub struct StoredPageKeys {
    store: Arc<dyn ObjectStore>,
    incarnation: Uuid,
    history: Uuid,
    installed: OnceLock<Vec<PageKeyId>>,
}

impl StoredPageKeys {
    pub fn custody_generation(incarnation: Uuid) -> Generation {
        Generation { database: incarnation, number: 0 }
    }

    pub fn new(store: Arc<dyn ObjectStore>, incarnation: Uuid, history: Uuid) -> Self {
        Self { store, incarnation, history, installed: OnceLock::new() }
    }

    fn index_path(&self) -> Result<ObjectKey> {
        ObjectKey::new(format!("{}index", prefix(self.incarnation, self.history))).map_err(Into::into)
    }

    fn key_path(&self, id: PageKeyId) -> Result<ObjectKey> {
        if id.history != self.history || id.original.database.is_nil() || id.original.database == self.incarnation {
            return Err(invalid());
        }
        ObjectKey::new(format!("{}{}/{:016x}", prefix(self.incarnation, self.history),
            id.original.database.simple(), id.original.number)).map_err(Into::into)
    }

    pub fn owns_path(incarnation: Uuid, history: Uuid, key: &ObjectKey) -> bool {
        let scope = prefix(incarnation, history);
        let Some(suffix) = key.as_str().strip_prefix(&scope) else { return false; };
        if suffix == "index" { return true; }
        let Some((origin, number)) = suffix.split_once('/') else { return false; };
        Uuid::parse_str(origin).is_ok_and(|parsed| !parsed.is_nil() && parsed != incarnation && parsed.simple().to_string() == origin)
            && u64::from_str_radix(number, 16).is_ok_and(|parsed| format!("{parsed:016x}") == number)
    }

    async fn read_index(&self) -> Result<Option<Vec<PageKeyId>>> {
        let Some(bytes) = self.read(&self.index_path()?, MAX_INDEX_BYTES).await? else { return Ok(None); };
        self.decode_index(&bytes).map(Some)
    }

    fn decode_index(&self, bytes: &[u8]) -> Result<Vec<PageKeyId>> {
        let ids: Vec<PageKeyId> = decode(&bytes)?;
        if ids.windows(2).any(|pair| pair[0] >= pair[1]) || ids.iter().any(|id| self.key_path(*id).is_err()) {
            return Err(invalid());
        }
        Ok(ids)
    }

    async fn read(&self, path: &ObjectKey, limit: usize) -> Result<Option<Bytes>> {
        let size = match self.store.head_fresh(path).await {
            Ok(head) => usize::try_from(head.size).ok().filter(|size| *size > 0 && *size <= limit).ok_or_else(invalid)?,
            Err(Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        self.store.get_fresh_exact(path, size).await.map(Some).map_err(Into::into)
    }

    async fn load(&self, id: PageKeyId) -> Result<Option<WrappedPageKey>> {
        let Some(bytes) = self.read(&self.key_path(id)?, WrappedPageKey::MAX_ENCODED_BYTES).await? else { return Ok(None); };
        let key: WrappedPageKey = decode(&bytes)?;
        if key.id() != id || key.custody().database != self.incarnation { return Err(invalid()); }
        Ok(Some(key))
    }

    pub async fn install(&self, imported: Vec<WrappedPageKey>, kms: &dyn Kms) -> Result<Vec<ObjectKey>> {
        let mut keys = BTreeMap::new();
        for key in imported {
            let id = key.id();
            if key.custody() != Self::custody_generation(self.incarnation) || keys.insert(id, key).is_some() { return Err(invalid()); }
        }
        let ids: Vec<_> = keys.keys().copied().collect();
        let index = encode(&ids, MAX_INDEX_BYTES)?;
        let mut paths = Vec::with_capacity(ids.len() + 1);
        for (id, proposed) in keys {
            let path = self.key_path(id)?;
            let put = self.store.put(&path, encode(&proposed, WrappedPageKey::MAX_ENCODED_BYTES)?).await;
            let recovered = self.load(id).await?;
            let Some(recovered) = recovered else { put?; return Err(invalid()); };
            if !recovered.accepts_retry(&proposed) { return Err(invalid()); }
            recovered.verify_wrapping(kms).await?;
            self.store.protect_replay_object(&path).await?;
            paths.push(path);
        }
        let path = self.index_path()?;
        self.store.put(&path, index).await?;
        self.store.protect_replay_object(&path).await?;
        paths.push(path);
        Ok(paths)
    }

    pub async fn inherited(&self) -> Result<Vec<WrappedPageKey>> {
        let Some(ids) = self.read_index().await? else { return Ok(Vec::new()); };
        let mut keys = Vec::with_capacity(ids.len());
        for id in ids { keys.push(self.load(id).await?.ok_or_else(invalid)?); }
        Ok(keys)
    }

    pub async fn readable(&self, kms: &dyn Kms, now: Timestamp) -> Result<Vec<PageKey>> {
        let mut keys = Vec::new();
        for wrapped in self.inherited().await? {
            match wrapped.open(kms, wrapped.id(), now).await {
                Ok(key) => keys.push(key),
                Err(error) if matches!(error.code.as_str(), "rtdb/cursor-expired" | "rtdb/erased-under-view") => (),
                Err(error) => return Err(error),
            }
        }
        Ok(keys)
    }

    pub async fn verify_installation(
        &self, kms: &dyn Kms, through: u64, holds: Option<&dyn ObjectVersionHold>, captured: Option<&[WrappedPageKey]>,
    ) -> Result<Option<VerifiedPageKeys>> {
        let custody = Self::custody_generation(self.incarnation);
        let captured = captured.map(|keys| {
            let by_id = keys.iter().map(|key| (key.id(), key)).collect::<BTreeMap<_, _>>();
            if by_id.len() != keys.len() { return Err(invalid()); }
            Ok(by_id)
        }).transpose()?;
        let index = self.index_path()?;
        match self.store.head_fresh(&index).await {
            Ok(_) => (),
            Err(Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let (bytes, version) = crate::objects::read_versioned_bytes(self.store.as_ref(), &index, MAX_INDEX_BYTES, holds).await?;
        let keys = self.decode_index(&bytes)?;
        if captured.as_ref().is_some_and(|captured| !captured.keys().eq(keys.iter())) { return Err(invalid()); }
        let mut versions = vec![version];
        let mut unreadable_by = Some(0);
        for id in keys {
            let path = self.key_path(id)?;
            let (bytes, version) = crate::objects::read_versioned_bytes(self.store.as_ref(), &path, WrappedPageKey::MAX_ENCODED_BYTES, holds).await?;
            let key: WrappedPageKey = decode(&bytes)?;
            if key.id() != id || key.custody() != custody || key.retained_through() > through
                || captured.as_ref().is_some_and(|captured| captured.get(&id).is_none_or(|expected| &key != *expected))
            {
                return Err(invalid());
            }
            key.verify_wrapping(kms).await?;
            unreadable_by = unreadable_by.zip(key.unreadable_by()).map(|(latest, end)| latest.max(end));
            versions.push(version);
        }
        Ok(Some(VerifiedPageKeys { versions, unreadable_by }))
    }

    pub fn custody_commitment(&self, versions: &[PhysicalObjectVersion]) -> Result<[u8; 32]> {
        let mut digest = Sha256::new();
        digest.update(b"rtdb.recovery/page-custody/v1\0");
        digest.update(self.incarnation.as_bytes());
        digest.update(self.history.as_bytes());
        for version in versions {
            let encoded = serde_json::to_vec(version).map_err(|_| invalid())?;
            digest.update((encoded.len() as u64).to_be_bytes());
            digest.update(encoded);
        }
        Ok(digest.finalize().into())
    }
}

#[async_trait]
impl ImportedPageKeys for StoredPageKeys {
    async fn get(&self, id: PageKeyId) -> Result<Option<WrappedPageKey>> {
        if id.history != self.history || id.original.database == self.incarnation { return Ok(None); }
        if self.installed.get().is_none() {
            let Some(ids) = self.read_index().await? else { return Ok(None); };
            let _ = self.installed.set(ids);
        }
        let ids = self.installed.get().expect("an index was read");
        if ids.binary_search(&id).is_ok() { return self.load(id).await; }
        Ok(None)
    }
}

fn encode(value: &impl serde::Serialize, maximum: usize) -> Result<Bytes> {
    let bytes = serde_json::to_vec(value).map_err(|_| invalid())?;
    if bytes.len() > maximum { return Err(invalid()); }
    Ok(bytes.into())
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|_| invalid())
}

fn prefix(incarnation: Uuid, history: Uuid) -> String {
    format!("db/{incarnation}/pages/{}/", history.simple())
}

fn invalid() -> Anomaly { Anomaly::fault("rtdb/page-key-custody", "The portable page key custody record is invalid") }

#[cfg(test)]
mod tests {
    use rtdb_crypt::{Generation, LocalKms, tokens::TokenKey};
    use rtdb_storage::MemoryStore;

    use super::*;

    #[tokio::test]
    async fn staged_page_key_is_reused_and_only_opens_after_index_publication() {
        let origin = LocalKms::new(|| 10);
        let destination = LocalKms::new(|| 10);
        let history = Uuid::from_u128(1);
        let source_key = Generation { database: Uuid::from_u128(2), number: 7 };
        let new_custody = StoredPageKeys::custody_generation(Uuid::from_u128(3));
        destination.create(new_custody).await.unwrap();
        let key = TokenKey::create(&origin, source_key).await.unwrap().page_key(&origin, history).await.unwrap();
        let store = Arc::new(MemoryStore::default());
        let installed = StoredPageKeys::new(store.clone(), new_custody.database, history);
        let first = key.wrap(&destination, new_custody, 9).await.unwrap();
        let id = first.id();
        store.put(&installed.key_path(id).unwrap(), encode(&first, WrappedPageKey::MAX_ENCODED_BYTES).unwrap()).await.unwrap();
        assert!(installed.get(id).await.unwrap().is_none());
        let retry = key.wrap(&destination, new_custody, 9).await.unwrap();
        assert_ne!(first, retry);
        assert_eq!(installed.install(vec![retry], &destination).await.unwrap().len(), 2);
        assert_eq!(installed.get(id).await.unwrap(), Some(first.clone()));
        assert_eq!(installed.inherited().await.unwrap(), [first]);
    }
}
