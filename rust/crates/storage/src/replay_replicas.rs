use std::{collections::BTreeMap, future::Future, ops::Range, path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, future::join_all, stream::FuturesUnordered};
use ring::digest::{SHA256, digest};
use rtdb_format::journal::ObjectId;
use uuid::Uuid;

use crate::{CELL_STORAGE_NAMESPACE_MARKER, Error, ObjectKey, ObjectStore, Result, StoredObject};

const QUORUM: usize = 2;

/// Immutable replay objects in three independently commissioned provider namespaces.
/// A successful publication has the same bytes in at least two failure domains.
/// Physical object versions remain local to each provider.
pub struct ReplayReplicas {
    stores: [Arc<dyn ObjectStore>; 3],
}

impl ReplayReplicas {
    pub fn new(replicas: [(Uuid, Arc<dyn ObjectStore>); 3]) -> Result<Self> {
        let [(a, first), (b, second), (c, third)] = replicas;
        if a.is_nil() || b.is_nil() || c.is_nil() || a == b || a == c || b == c
            || Arc::ptr_eq(&first, &second) || Arc::ptr_eq(&first, &third) || Arc::ptr_eq(&second, &third)
        {
            return Err(Error::Task("Replay replicas require three independent custody domains".into()));
        }
        Ok(Self { stores: [first, second, third] })
    }

    async fn read<T, F: Future<Output = Result<T>>>(&self, key: &ObjectKey, read: impl Fn(Arc<dyn ObjectStore>) -> F) -> Result<T> {
        let mut pending = self.stores.iter().cloned().map(read).collect::<FuturesUnordered<_>>();
        let mut missing = 0;
        let mut error = None;
        while let Some(result) = pending.next().await {
            match result {
                Ok(value) => return Ok(value),
                Err(Error::MissingObject(_)) => missing += 1,
                Err(failure) => error = Some(failure),
            }
        }
        if missing >= QUORUM { return Err(Error::MissingObject(key.to_string())); }
        Err(error.unwrap_or_else(|| quorum_unavailable(key)))
    }

    async fn publish<F: Future<Output = Result<()>>>(&self, key: &ObjectKey, publish: impl Fn(Arc<dyn ObjectStore>) -> F) -> Result<()> {
        let mut copies = 0;
        for result in join_all(self.stores.iter().cloned().map(publish)).await {
            match result {
                Ok(()) => copies += 1,
                // A differing immutable value means this address cannot be retried on a different quorum.
                Err(error @ Error::ConflictingObject(_)) => return Err(error),
                Err(_) => (),
            }
        }
        if copies >= QUORUM { Ok(()) } else { Err(quorum_unavailable(key)) }
    }
}

#[async_trait]
impl ObjectStore for ReplayReplicas {
    fn protects_replay(&self) -> bool { true }

    async fn protect_replay_object(&self, key: &ObjectKey) -> Result<()> {
        let bytes = self.get(key).await?;
        self.put(key, bytes).await
    }

    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        if !named(key) { object_id(key)?; }
        self.read(key, |store| async move { store.head_fresh(key).await }).await
    }

    async fn get(&self, key: &ObjectKey) -> Result<Bytes> {
        if named(key) { return self.read(key, |store| async move { store.get_fresh(key).await }).await; }
        let id = object_id(key)?;
        self.read(key, |store| async move { verified(key, id, store.get_fresh(key).await?) }).await
    }

    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        if named(key) { return self.read(key, |store| async move { store.get_fresh_exact(key, length).await }).await; }
        let id = object_id(key)?;
        self.read(key, |store| async move { verified(key, id, store.get_fresh_exact(key, length).await?) }).await
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        object_id(key)?;
        self.read(key, |store| {
            let range = range.clone();
            async move { store.get_range(key, range).await }
        }).await
    }

    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        if named(key) {
            // The first namespace chooses the bytes for fixed names. Every replica must agree before
            // a new name can be used, so an unavailable chooser cannot appoint a different value.
            self.stores[0].put(key, bytes.clone()).await?;
            for result in join_all(self.stores[1..].iter().map(|store| store.put(key, bytes.clone()))).await { result?; }
            return Ok(());
        }
        let bytes = verified(key, object_id(key)?, bytes)?;
        self.publish(key, |store| {
            let bytes = bytes.clone();
            async move { store.put(key, bytes).await }
        }).await
    }

    async fn put_file(&self, _key: &ObjectKey, _source: &Path) -> Result<()> {
        Err(Error::Task("Replay replicas publish sealed, byte-addressed objects".into()))
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        let mut listed = 0;
        let mut objects = BTreeMap::new();
        for result in join_all(self.stores.iter().map(|store| store.list(directory))).await {
            if let Ok(entries) = result {
                listed += 1;
                for entry in entries {
                    if object_id(&entry.key).is_err() && !named(&entry.key) { continue; }
                    let key = entry.key.clone();
                    if let Some(size) = objects.insert(key.clone(), entry.size) && size != entry.size {
                        return Err(Error::ConflictingObject(key.to_string()));
                    }
                }
            }
        }
        if listed < QUORUM {
            return Err(Error::Task("A replay listing requires two custody domains".into()));
        }
        Ok(objects.into_iter().map(|(key, size)| StoredObject { key, size }).collect())
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        object_id(key)?;
        // Deletion completes only once every provider can confirm removal.
        for result in join_all(self.stores.iter().map(|store| store.delete(key))).await {
            result?;
        }
        Ok(())
    }
}

fn object_id(key: &ObjectKey) -> Result<ObjectId> {
    key.as_str().parse().map_err(|_| Error::InvalidKey(key.to_string()))
}

fn named(key: &ObjectKey) -> bool {
    if key.as_str() == CELL_STORAGE_NAMESPACE_MARKER { return true; }
    let Some((incarnation, number)) = key.as_str().strip_prefix("~rtdb-v1/").and_then(|path| path.split_once("/keys/")) else {
        return false;
    };
    incarnation.len() == 32 && Uuid::try_parse(incarnation).is_ok()
        && number.len() == 16 && u64::from_str_radix(number, 16).is_ok()
}

fn verified(key: &ObjectKey, id: ObjectId, bytes: Bytes) -> Result<Bytes> {
    if digest(&SHA256, &bytes).as_ref() != id.digest {
        return Err(Error::ConflictingObject(key.to_string()));
    }
    Ok(bytes)
}

fn quorum_unavailable(key: &ObjectKey) -> Error {
    Error::Remote { key: key.to_string(), message: "The replay object has no available custody quorum".into() }
}

#[cfg(test)]
mod tests {
    use std::{fs, path::PathBuf};

    use rtdb_format::journal::ObjectKind;

    use crate::{IoRegion, LocalStore};

    use super::*;

    fn open(roots: &[PathBuf; 3]) -> (ReplayReplicas, [Arc<IoRegion>; 3]) {
        let io = std::array::from_fn(|_| IoRegion::new());
        let stores = std::array::from_fn(|index| {
            let store: Arc<dyn ObjectStore> = Arc::new(LocalStore::open_in(&roots[index], io[index].clone()).unwrap());
            (Uuid::from_u128(index as u128 + 1), store)
        });
        (ReplayReplicas::new(stores).unwrap(), io)
    }

    fn key(bytes: &[u8], seq: u64) -> ObjectKey {
        let id = ObjectId { database: Uuid::from_u128(1), kind: ObjectKind::File, epoch: 1, seq,
            digest: digest(&SHA256, bytes).as_ref().try_into().unwrap() };
        ObjectKey::new(id.to_string()).unwrap()
    }

    #[tokio::test]
    async fn an_exact_quorum_publication_survives_loss_of_either_copy() {
        for lost in [0, 1] {
            let disk = tempfile::tempdir().unwrap();
            let roots = std::array::from_fn(|index| disk.path().join(format!("pool-{index}")));
            let (store, io) = open(&roots);
            let bytes = Bytes::from_static(b"sealed replay file");
            let object = key(&bytes, 1);
            io[2].close_and_wait().await;
            store.put(&object, bytes.clone()).await.unwrap();
            assert!(!roots[2].join(object.as_str()).exists());
            for scope in io { scope.close_and_wait().await; }
            drop(store);

            let (cold, io) = open(&roots);
            io[lost].close_and_wait().await;
            fs::rename(&roots[lost], disk.path().join("isolated")).unwrap();
            assert_eq!(cold.get_fresh_exact(&object, bytes.len()).await.unwrap(), bytes);
            assert_eq!(cold.list(None).await.unwrap()[0].key, object);
            assert!(cold.delete(&object).await.is_err(), "deletion needs every retained copy");
            for scope in io { scope.close_and_wait().await; }
        }
    }

    #[tokio::test]
    async fn publication_checks_the_address_and_requires_two_copies() {
        let disk = tempfile::tempdir().unwrap();
        let roots = std::array::from_fn(|index| disk.path().join(format!("pool-{index}")));
        let (store, io) = open(&roots);
        let bytes = Bytes::from_static(b"sealed replay file");
        let object = key(&bytes, 1);
        assert!(matches!(store.put(&object, Bytes::from_static(b"different file")).await,
            Err(Error::ConflictingObject(_))));
        assert!(matches!(store.get(&object).await, Err(Error::MissingObject(_))));

        io[1].close_and_wait().await;
        io[2].close_and_wait().await;
        assert!(store.put(&object, bytes).await.is_err());
        io[0].close_and_wait().await;
    }
}
