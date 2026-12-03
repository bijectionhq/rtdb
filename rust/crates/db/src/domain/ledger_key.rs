//! The data key the domain's key ledgers are sealed under.
//!
//! It is its own generation in the domain's key service, wrapped there and stored create-only beside the ledgers, so
//! every holder, worker, collector and drill of the domain opens the same ledgers whichever node holds the tenure.

use std::sync::Arc;

use rtdb_crypt::{DataKey, KeyService, ServiceGeneration};
use rtdb_storage::{Error as StorageError, sealing::cipher::Cipher};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, AnomalyCategory, Result, kernel::Incarnation};
use ring::rand::{SecureRandom, SystemRandom};
use sha2::{Digest, Sha256};

use super::DomainId;

/// The key service generation of `domain`'s ledger key: a key domain of its own, apart from any database's.
pub fn ledger_generation(domain: &DomainId) -> ServiceGeneration {
    let name = Sha256::digest(format!("rtdb/key-ledger/v1/{}", domain.as_str()));
    ServiceGeneration { domain: Incarnation(name.into()), generation: 1 }
}

/// Who may bring the ledger key into being: only a writer residence, so a drill or a worker needs only Decrypt.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Opener {
    Writer,
    Reader,
}

/// Opens `domain`'s ledger key. A writer creates it on the first open, and concurrent first opens agree on the one
/// stored; a reader refuses `rtdb/ledger-key-missing` until one has.
pub(crate) async fn ledger_cipher(store: &dyn ObjectStore, keys: &dyn KeyService, domain: &DomainId, opener: Opener) -> Result<Arc<Cipher>> {
    let generation = ledger_generation(domain);
    let path = ObjectKey::new(format!("data/{}/ledger/key", domain.as_str()))?;
    let context = context(domain);
    if let Some(cipher) = read(store, keys, generation, &path, &context).await? {
        return Ok(cipher);
    }
    if opener == Opener::Reader {
        return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/ledger-key-missing",
            "The domain's ledger key does not exist until a writer residence opens"));
    }
    keys.create(generation).await?;
    let mut key = DataKey::new([0; 32]);
    SystemRandom::new().fill(key.as_mut_slice())
        .map_err(|_| Anomaly::fault("rtdb.storage/ledger-key", "No randomness for the domain's ledger key"))?;
    let wrapped = keys.wrap(generation, &key, &context).await?;
    match store.put(&path, wrapped.into()).await {
        Ok(()) => cipher(&key),
        Err(StorageError::ConflictingObject(_)) => read(store, keys, generation, &path, &context).await?
            .ok_or_else(|| Anomaly::fault("rtdb.storage/ledger-key", "The domain's ledger key vanished after a conflicting create")),
        Err(error) => Err(error.into()),
    }
}

async fn read(
    store: &dyn ObjectStore, keys: &dyn KeyService, generation: ServiceGeneration, path: &ObjectKey, context: &[u8],
) -> Result<Option<Arc<Cipher>>> {
    let wrapped = match store.get_fresh(path).await {
        Ok(wrapped) => wrapped,
        Err(StorageError::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let key = keys.unwrap(generation, &wrapped, context).await?;
    cipher(&key).map(Some)
}

fn cipher(key: &DataKey) -> Result<Arc<Cipher>> {
    Ok(Arc::new(Cipher::new(key.as_slice())?))
}

fn context(domain: &DomainId) -> Vec<u8> {
    format!("rtdb/key-ledger/v1/{}/key", domain.as_str()).into_bytes()
}

#[cfg(test)]
mod tests {
    use rtdb_crypt::LocalKeyService;
    use rtdb_storage::MemoryStore;

    use super::*;

    #[tokio::test]
    async fn every_opener_of_a_domain_seals_its_ledgers_under_the_one_stored_key() -> Result<()> {
        let store = MemoryStore::default();
        let keys = LocalKeyService::default();
        let domain = DomainId::new("cell-a")?;
        assert_eq!(ledger_cipher(&store, &keys, &domain, Opener::Reader).await.err().map(|error| error.code),
            Some("rtdb/ledger-key-missing".into()), "only a writer creates the key");
        let first = ledger_cipher(&store, &keys, &domain, Opener::Writer).await?;
        let later = ledger_cipher(&store, &keys, &domain, Opener::Reader).await?;
        let sealed = first.seal("binding", b"ledger")?;
        assert_eq!(&later.open("binding", &sealed)?[..], b"ledger");
        Ok(())
    }
}
