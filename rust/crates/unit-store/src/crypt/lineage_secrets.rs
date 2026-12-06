//! Each database's lineage secret, from the key home's key of its fork family.
//!
//! Each database's birth record contains the founder of its fork family.

use rtdb_store::ObjectRead;
use std::{future::Future, pin::Pin, sync::{Arc, Mutex}};

use crate::versioned::{framed, unframed};
use keyhome::LineageSecrets as KeyHomeSecrets;
use rtdb_store::error::Error as StorageError;
use crate::sealing::Passthrough;
use rtdb_store::key::ObjectKey;
use crate::ObjectStore;
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_keys::lineage::{LineageSecret, LineageSecrets}, rtdb_budget::lru::Lru};
use uuid::Uuid;


fn record(database: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::birth_record(database)?)
}

fn record_key(database: Uuid) -> Result<ObjectKey> {
    Ok(record(database)?.key().clone())
}

pub async fn has_birth(store: &dyn ObjectStore, database: Uuid) -> Result<bool> {
    match store.head_fresh(&record_key(database)?).await {
        Ok(_) => Ok(true),
        Err(StorageError::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

const FAMILY_FORMAT: u8 = 2;

pub async fn write_birth(store: &dyn ObjectStore, database: Uuid, parent: Uuid) -> Result<()> {
    let founder = if database == parent { database } else { lineage_of(store, parent).await? };
    match record(database)?.write(store, framed(FAMILY_FORMAT, founder.as_bytes())).await {
        Ok(_) => Ok(()),
        Err(StorageError::ConflictingObject(_)) => Err(Anomaly::fault("rtdb/birth-record",
            format!("{database} was already born into another fork family"))),
        Err(error) => Err(error.into()),
    }
}

/// Removes a disposed database's birth record.
pub async fn forget_birth(store: &dyn ObjectStore, database: Uuid) -> Result<()> {
    crate::versioned::delete_missing_ok(store, &record_key(database)?).await
}

/// Whether `database`'s birth record identifies it as its family's founder.
pub async fn is_founder(store: &dyn ObjectStore, database: Uuid) -> Result<bool> {
    Ok(birth_founder(store, database).await? == Some(database))
}

async fn birth_founder(store: &dyn ObjectStore, database: Uuid) -> Result<Option<Uuid>> {
    match store.read_object(&record_key(database)?, ObjectRead::Fresh).await {
        Ok(bytes) => {
            if bytes.len() == 16 {
                return Err(Anomaly::unsupported("rtdb/birth-record-format", "A legacy birth record needs the lineage cutover"));
            }
            let founder = unframed(&bytes, FAMILY_FORMAT, "rtdb/birth-record-format", "A family birth record")?;
            Uuid::from_slice(founder).map(Some)
                .map_err(|_| Anomaly::fault("rtdb/birth-record", format!("The birth record of {database} is malformed")))
        }
        Err(StorageError::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub async fn lineage_of(store: &dyn ObjectStore, database: Uuid) -> Result<Uuid> {
    birth_founder(store, database).await?.ok_or_else(|| Anomaly::incorrect("rtdb/lineage-unresolved",
        format!("{database} has no birth record, so its fork family and lineage secret are unknown")))
}

/// Passive: each database's lineage secret, derived by the key home from its fork family's lineage key.
#[derive(Clone)]
pub struct KeyHomeLineageSecrets(Arc<Families>);

const FOUNDER_CACHE_ENTRIES: usize = 4_096;

struct Families {
    store: Arc<dyn ObjectStore>,
    keys: Arc<KeyHomeSecrets>,
    /// The founder of each database's fork family, kept once its lineage key is known to exist.
    founders: Mutex<Lru<Uuid, Uuid>>,
}

impl KeyHomeLineageSecrets {
    /// `store` is the storage domain's, which holds every database's birth record; `keys` holds the domain's lineage
    /// keys, as `UnitKeyrings::lineages` gives them.
    pub fn new(store: Arc<dyn ObjectStore>, keys: Arc<KeyHomeSecrets>) -> Self {
        Self(Arc::new(Families { store, keys, founders: Mutex::new(Lru::new(FOUNDER_CACHE_ENTRIES)) }))
    }
}

impl KeyHomeLineageSecrets {
    /// Destroys the lineage key of the fork family `founder` founded, once its last member is disposed and every birth
    /// record of the family is gone: every keyring and keyed iid of the family becomes underivable.
    pub async fn destroy(&self, founder: Uuid) -> Result<()> {
        self.0.founders.lock().expect("no founder lookup panics").retain(|_, known| *known != founder);
        self.0.keys.delete(keyhome::LineageId(founder.into_bytes())).await.map_err(|error| key_home_error(founder, error))
    }

    /// Checks for a key-home destruction of the entire lineage of `database`.
    pub async fn database_destroyed(&self, database: Uuid) -> Result<bool> {
        let Some(founder) = birth_founder(self.0.store.as_ref(), database).await? else { return Ok(false); };
        match self.0.keys.lineage_secret(keyhome::LineageId(founder.into_bytes())).await {
            Err(keyhome::Error::Destroyed) => Ok(true),
            Err(keyhome::Error::Invalid(_)) | Ok(_) => Ok(false),
            Err(error) => Err(key_home_error(founder, error)),
        }
    }

    pub async fn revoke_custody(&self, lineage: Uuid, origin: Uuid, group: [u8; 16]) -> Result<()> {
        self.0.keys.revoke_custody(keyhome::LineageId(lineage.into_bytes()), origin.into_bytes(), group).await.map_err(custody_error)
    }

    /// Records `database` as the founder of its own fork family, for a database born with no birth root: the native
    /// node's, which never forks into another database's family. A repeat is a completed retry, and a database already
    /// born into another family refuses.
    pub async fn found(&self, database: Uuid) -> Result<()> {
        write_birth(self.0.store.as_ref(), database, database).await
    }
}

impl KeyHomeLineageSecrets {
    /// `database`'s custody group keys, held in the key home under its fork family's lineage, so every fork of the
    /// family reads the groups it inherits through the one key.
    pub fn custody_keys(&self, database: Uuid) -> Arc<dyn crate::crypt::CustodyKeys> {
        Arc::new(FamilyCustody { families: Arc::clone(&self.0), database })
    }
}

/// Passive: one database's view of its fork family's custody group keys.
struct FamilyCustody {
    families: Arc<Families>,
    database: Uuid,
}

type Boxed<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

fn custody_error(error: keyhome::Error) -> Anomaly {
    match error {
        keyhome::Error::Unavailable(_) | keyhome::Error::Busy(_) | keyhome::Error::Conflict =>
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb/key-home", format!("The key home gives no custody key: {error}")),
        error => Anomaly::fault("rtdb/key-home", format!("The key home gives no custody key: {error}")),
    }
}

impl crate::crypt::CustodyKeys for FamilyCustody {
    fn create(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, ()> {
        Box::pin(async move {
            let lineage = keyhome::LineageId(self.families.founder(self.database).await?.into_bytes());
            match self.families.keys.create_custody(lineage, origin.into_bytes(), group).await {
                Ok(()) => Ok(()),
                Err(keyhome::Error::Punctured) => Err(rtdb_keys::plaintext_delivery::erased_under_view()),
                Err(error) => Err(custody_error(error)),
            }
        })
    }

    fn key(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, Option<zeroize::Zeroizing<[u8; 32]>>> {
        Box::pin(async move {
            let lineage = keyhome::LineageId(self.families.founder(self.database).await?.into_bytes());
            match self.families.keys.custody_key(lineage, origin.into_bytes(), group).await {
                Ok(key) => Ok(key.map(|key| zeroize::Zeroizing::new(*key.as_bytes()))),
                Err(keyhome::Error::Punctured) => Ok(None),
                Err(error) => Err(custody_error(error)),
            }
        })
    }

    fn revoke(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, ()> {
        Box::pin(async move {
            let lineage = keyhome::LineageId(self.families.founder(self.database).await?.into_bytes());
            self.families.keys.revoke_custody(lineage, origin.into_bytes(), group).await.map_err(custody_error)
        })
    }
}

impl LineageSecrets for KeyHomeLineageSecrets {
    fn of(&self, database: [u8; 16]) -> Arc<dyn LineageSecret> {
        Arc::new(DatabaseSecret { families: Arc::clone(&self.0), database: Uuid::from_bytes(database) })
    }
}

impl Families {
    async fn founder(&self, database: Uuid) -> Result<Uuid> {
        let known = self.founders.lock().expect("no founder lookup panics").get_mut(&database).copied();
        if let Some(founder) = known {
            return Ok(founder);
        }
        let founder = lineage_of(self.store.as_ref(), database).await?;
        // A family's key is created when its first publication is sealed, which can come after its first open.
        self.keys.create(keyhome::LineageId(founder.into_bytes())).await.map_err(|error| key_home_error(founder, error))?;
        self.founders.lock().expect("no founder lookup panics").insert(database, founder, 1);
        Ok(founder)
    }

    async fn secret(&self, database: Uuid) -> Result<[u8; 32]> {
        let founder = self.founder(database).await?;
        let secret = self.keys.lineage_secret(keyhome::LineageId(founder.into_bytes())).await
            .map_err(|error| key_home_error(founder, error))?;
        Ok(*secret.as_bytes())
    }
}

fn key_home_error(founder: Uuid, error: keyhome::Error) -> Anomaly {
    match error {
        keyhome::Error::Punctured => Anomaly::incorrect("rtdb/lineage-deleted", format!("The fork family of {founder} was deleted")),
        keyhome::Error::Destroyed => Anomaly::new(AnomalyCategory::NotFound, "rtdb/lineage-destroyed",
            format!("The fork family of {founder} was destroyed with its last member")),
        keyhome::Error::Unavailable(_) | keyhome::Error::Busy(_) | keyhome::Error::Conflict => Anomaly::new(AnomalyCategory::Unavailable,
            "rtdb/key-home", format!("The key home gives no lineage secret for the fork family of {founder}: {error}")),
        error => Anomaly::fault("rtdb/key-home", format!("The key home gives no lineage secret for the fork family of {founder}: {error}")),
    }
}

struct DatabaseSecret {
    families: Arc<Families>,
    database: Uuid,
}

impl LineageSecret for DatabaseSecret {
    fn lineage_secret(&self) -> Pin<Box<dyn Future<Output = Result<[u8; 32]>> + Send + '_>> {
        Box::pin(self.families.secret(self.database))
    }
}

#[cfg(test)]
mod tests {
    use keyhome::{Key32, KeyBucket, KeyHome, MemoryKeyBucket, MemoryKms};
    use crate::memory_store::MemoryStore;
    use {rtdb_value::id::{EntityId, TableRef}, rtdb_keys::lineage::LineageKeys};

    use super::*;

    const ROOT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const GRANDCHILD: Uuid = Uuid::from_u128(3);
    const OTHER: Uuid = Uuid::from_u128(4);

    async fn secrets(store: Arc<dyn ObjectStore>) -> KeyHomeLineageSecrets {
        let (a, b): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let home = Arc::new(KeyHome::open("d", a, b).await.unwrap());
        KeyHomeLineageSecrets::new(store, Arc::new(KeyHomeSecrets::new(home, Arc::new(MemoryKms::new(Key32::new([5; 32]))))))
    }

    async fn secret(secrets: &KeyHomeLineageSecrets, database: Uuid) -> Result<[u8; 32]> {
        secrets.of(database.into_bytes()).lineage_secret().await
    }

    async fn iid(secrets: &KeyHomeLineageSecrets, database: Uuid) -> rtdb_value::id::Iid {
        LineageKeys::of(&*secrets.of(database.into_bytes())).await.unwrap().table(&TableRef::new("public", "docs")).of(&EntityId::Integer(1))
    }

    #[tokio::test]
    async fn every_descendant_of_a_founder_derives_its_secret_and_its_iids() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        write_birth(store.as_ref(), ROOT, ROOT).await.unwrap();
        write_birth(store.as_ref(), CHILD, ROOT).await.unwrap();
        write_birth(store.as_ref(), GRANDCHILD, CHILD).await.unwrap();
        let secrets = secrets(store).await;
        let founder = secret(&secrets, ROOT).await.unwrap();
        assert_eq!(secret(&secrets, CHILD).await.unwrap(), founder);
        assert_eq!(secret(&secrets, GRANDCHILD).await.unwrap(), founder);
        assert_eq!(iid(&secrets, GRANDCHILD).await, iid(&secrets, ROOT).await);
    }

    #[tokio::test]
    async fn a_descendant_resolves_its_founder_after_an_intermediate_birth_is_gone() {
        let store = MemoryStore::default();
        write_birth(&store, ROOT, ROOT).await.unwrap();
        write_birth(&store, CHILD, ROOT).await.unwrap();
        write_birth(&store, GRANDCHILD, CHILD).await.unwrap();
        forget_birth(&store, CHILD).await.unwrap();
        assert_eq!(lineage_of(&store, GRANDCHILD).await.unwrap(), ROOT);
    }

    #[tokio::test]
    async fn an_unframed_birth_record_is_refused() {
        let store = MemoryStore::default();
        record(CHILD).unwrap().write(&store, bytes::Bytes::copy_from_slice(ROOT.as_bytes())).await.unwrap();
        assert_eq!(lineage_of(&store, CHILD).await.unwrap_err().code, "rtdb/birth-record-format");
    }

    #[tokio::test]
    async fn an_evicted_founder_is_recovered_from_birth_records() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        write_birth(store.as_ref(), ROOT, ROOT).await.unwrap();
        write_birth(store.as_ref(), CHILD, ROOT).await.unwrap();
        let secrets = secrets(store).await;
        *secrets.0.founders.lock().unwrap() = Lru::new(1);
        let from_child = secret(&secrets, CHILD).await.unwrap();
        assert_eq!(secret(&secrets, ROOT).await.unwrap(), from_child);
        assert!(secrets.0.founders.lock().unwrap().get_mut(&CHILD).is_none());
        assert_eq!(secret(&secrets, CHILD).await.unwrap(), from_child);
    }

    #[tokio::test]
    async fn two_founders_derive_different_secrets() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        write_birth(store.as_ref(), ROOT, ROOT).await.unwrap();
        write_birth(store.as_ref(), OTHER, OTHER).await.unwrap();
        let secrets = secrets(store).await;
        assert_ne!(secret(&secrets, OTHER).await.unwrap(), secret(&secrets, ROOT).await.unwrap());
        assert_ne!(iid(&secrets, OTHER).await, iid(&secrets, ROOT).await);
    }

    #[tokio::test]
    async fn a_database_without_a_birth_record_refuses() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        assert_eq!(write_birth(store.as_ref(), CHILD, ROOT).await.unwrap_err().code, "rtdb/lineage-unresolved");
        let secrets = secrets(store).await;
        for database in [OTHER, CHILD] {
            assert_eq!(secret(&secrets, database).await.unwrap_err().code, "rtdb/lineage-unresolved");
        }
    }

    #[tokio::test]
    async fn a_founded_database_derives_its_own_secret_and_refuses_another_family() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let secrets = secrets(Arc::clone(&store)).await;
        assert_eq!(secret(&secrets, OTHER).await.unwrap_err().code, "rtdb/lineage-unresolved");
        secrets.found(OTHER).await.unwrap();
        secrets.found(OTHER).await.unwrap();
        write_birth(store.as_ref(), ROOT, ROOT).await.unwrap();
        assert_ne!(secret(&secrets, OTHER).await.unwrap(), secret(&secrets, ROOT).await.unwrap());
        write_birth(store.as_ref(), CHILD, ROOT).await.unwrap();
        assert_eq!(secrets.found(CHILD).await.unwrap_err().code, "rtdb/birth-record");
    }

    #[tokio::test]
    async fn a_database_is_born_into_one_family() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        write_birth(store.as_ref(), CHILD, ROOT).await.unwrap();
        write_birth(store.as_ref(), CHILD, ROOT).await.unwrap();
        assert_eq!(write_birth(store.as_ref(), CHILD, CHILD).await.unwrap_err().code, "rtdb/birth-record");
    }
}
