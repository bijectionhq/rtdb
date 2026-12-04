//! Each database's lineage secret, from the key home's key of its fork family.
//!
//! A database's birth record, `family/<db>`, names its parent, or the database itself for one created empty, and is
//! written before its birth root and its head. A fork family is named by the database at the root of the chain, so a
//! fork child and every descendant derive the founder's secret. A child still resolves once its ancestors are disposed,
//! and once its own `ForkRoot` is retired: a disposed database's record goes only with its lineage manifest, once it
//! has no fork child left whose walk passes through it. Databases born before birth records existed have none, and no
//! record is backfilled for them.

use rtdb_storage::ObjectRead;
use std::{collections::HashMap, future::Future, pin::Pin, sync::{Arc, Mutex}};

use bytes::Bytes;
use keyhome::LineageSecrets as KeyHomeSecrets;
use rtdb_storage::{Error as StorageError, sealing::Passthrough};
use rtdb_storage::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, AnomalyCategory, LineageSecret, LineageSecrets, Result};
use uuid::Uuid;

use rtdb_index::placed_roots::ColdRoot;

fn record(database: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::birth_record(database)?)
}

fn record_key(database: Uuid) -> Result<ObjectKey> {
    Ok(record(database)?.key().clone())
}

pub(super) async fn has_birth(store: &dyn ObjectStore, database: Uuid) -> Result<bool> {
    match store.head_fresh(&record_key(database)?).await {
        Ok(_) => Ok(true),
        Err(StorageError::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Records `database`'s place in its fork family from the root it is born on, before that root or its head is
/// written: a fork child's parent, or `database` itself for one created empty. A repeat is a completed retry.
pub(crate) async fn record_birth(store: &dyn ObjectStore, database: Uuid, root: &ColdRoot) -> Result<()> {
    let parent = match root {
        ColdRoot::Empty { lost: None, .. } => database,
        ColdRoot::Empty { lost: Some(lost), .. } => *lost,
        ColdRoot::Fork(fork) => fork.parent,
        ColdRoot::Root(_) => {
            return Err(Anomaly::incorrect("rtdb/birth-record", "A database is born only on an empty root or a fork root"));
        }
    };
    write_birth(store, database, parent).await
}

pub(crate) async fn write_birth(store: &dyn ObjectStore, database: Uuid, parent: Uuid) -> Result<()> {
    match record(database)?.write(store, Bytes::copy_from_slice(parent.as_bytes())).await {
        Ok(_) => Ok(()),
        Err(StorageError::ConflictingObject(_)) => Err(Anomaly::fault("rtdb/birth-record",
            format!("{database} was already born into another fork family"))),
        Err(error) => Err(error.into()),
    }
}

/// Removes the disposed `database`'s birth record, once no descendant walks through it. A missing record is a completed
/// retry.
pub async fn forget_birth(store: &dyn ObjectStore, database: Uuid) -> Result<()> {
    rtdb_storage::versioned::delete_missing_ok(store, &record_key(database)?).await
}

/// Whether `database`'s birth record identifies it as its family's founder.
pub async fn is_founder(store: &dyn ObjectStore, database: Uuid) -> Result<bool> {
    Ok(birth_parent(store, database).await? == Some(database))
}

async fn birth_parent(store: &dyn ObjectStore, database: Uuid) -> Result<Option<Uuid>> {
    match store.read_object(&record_key(database)?, ObjectRead::Fresh).await {
        Ok(bytes) => Uuid::from_slice(&bytes).map(Some)
            .map_err(|_| Anomaly::fault("rtdb/birth-record", format!("The birth record of {database} is malformed"))),
        Err(StorageError::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The database that founded `database`'s fork family, found by following birth records to the one that names itself.
/// Refuses `rtdb/lineage-unresolved` where a record is missing.
pub async fn lineage_of(store: &dyn ObjectStore, database: Uuid) -> Result<Uuid> {
    let unresolved = || Anomaly::incorrect("rtdb/lineage-unresolved",
        format!("{database} has no birth record, so its fork family and lineage secret are unknown"));
    let mut at = database;
    // Each record steps one fork shallower, so a longer chain is a corrupt one.
    for _ in 0..=rtdb_index_meta::MAX_FORK_DEPTH {
        let parent = birth_parent(store, at).await?.ok_or_else(unresolved)?;
        if parent == at {
            return Ok(at);
        }
        at = parent;
    }
    Err(Anomaly::fault("rtdb/birth-record", format!("The birth records above {database} do not reach a founder")))
}

/// Passive: each database's lineage secret, derived by the key home from its fork family's lineage key.
#[derive(Clone)]
pub struct KeyHomeLineageSecrets(Arc<Families>);

struct Families {
    store: Arc<dyn ObjectStore>,
    keys: Arc<KeyHomeSecrets>,
    /// The founder of each database's fork family, kept once its lineage key is known to exist.
    founders: Mutex<HashMap<Uuid, Uuid>>,
}

impl KeyHomeLineageSecrets {
    /// `store` is the storage domain's, which holds every database's birth record; `keys` holds the domain's lineage
    /// keys, as `UnitKeyrings::lineages` gives them.
    pub fn new(store: Arc<dyn ObjectStore>, keys: Arc<KeyHomeSecrets>) -> Self {
        Self(Arc::new(Families { store, keys, founders: Mutex::default() }))
    }
}

impl KeyHomeLineageSecrets {
    /// Destroys the lineage key of the fork family `founder` founded, once its last member is disposed and every birth
    /// record of the family is gone: every keyring and keyed iid of the family becomes underivable.
    pub async fn destroy(&self, founder: Uuid) -> Result<()> {
        self.0.founders.lock().expect("no founder lookup panics").retain(|_, known| *known != founder);
        self.0.keys.delete(keyhome::LineageId(founder.into_bytes())).await.map_err(|error| key_home_error(founder, error))
    }

    /// Destroys the key `owed` names, for every member of its family, once `masked` shows its origin's masking mark
    /// names the revocation that owes it; refuses before that, since a reader meeting the missing key would find nothing
    /// explaining it. Repeatable.
    pub async fn destroy_custody(&self, owed: &super::custody_due::Owed, masked: &super::erase_ledger::MaskedThrough) -> Result<()> {
        let destroy = owed.destroy;
        if !masked.covers(destroy.origin, owed.revocation) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/custody-destroy-unmasked", format!(
                "The revocation at {} by {} is not yet named by its masking mark; its key's destroy waits", owed.revocation, destroy.origin)));
        }
        self.0.keys.revoke_custody(keyhome::LineageId(destroy.lineage.into_bytes()), destroy.origin.into_bytes(), destroy.group).await
            .map_err(custody_error)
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
    pub fn custody_keys(&self, database: Uuid) -> Arc<dyn rtdb_crypt::CustodyKeys> {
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

impl rtdb_crypt::CustodyKeys for FamilyCustody {
    fn create(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, ()> {
        Box::pin(async move {
            let lineage = keyhome::LineageId(self.families.founder(self.database).await?.into_bytes());
            match self.families.keys.create_custody(lineage, origin.into_bytes(), group).await {
                Ok(()) => Ok(()),
                Err(keyhome::Error::Punctured) => Err(rtdb_crypt::erased_under_view()),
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
        let known = self.founders.lock().expect("no founder lookup panics").get(&database).copied();
        if let Some(founder) = known {
            return Ok(founder);
        }
        let founder = lineage_of(self.store.as_ref(), database).await?;
        // A family's key is created when its first publication is sealed, which can come after its first open.
        self.keys.create(keyhome::LineageId(founder.into_bytes())).await.map_err(|error| key_home_error(founder, error))?;
        self.founders.lock().expect("no founder lookup panics").insert(database, founder);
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
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_types::{EntityId, LineageKeys, TableRef};

    use super::*;
    use rtdb_index::placed_roots::{ForkCut, ForkRoot};

    const ROOT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const GRANDCHILD: Uuid = Uuid::from_u128(3);
    const OTHER: Uuid = Uuid::from_u128(4);

    async fn secrets(store: Arc<dyn ObjectStore>) -> KeyHomeLineageSecrets {
        let (a, b): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let home = Arc::new(KeyHome::open("d", a, b).await.unwrap());
        KeyHomeLineageSecrets::new(store, Arc::new(KeyHomeSecrets::new(home, Arc::new(MemoryKms::new(Key32::new([5; 32]))))))
    }

    fn fork_of(parent: Uuid, depth: u32) -> ColdRoot {
        ColdRoot::Fork(ForkRoot {
            parent, at: 1, root: [7; 32], cut: ForkCut::Head, depth,
            window: rtdb_index_meta::DEFAULT_HISTORY_WINDOW,
        })
    }

    async fn secret(secrets: &KeyHomeLineageSecrets, database: Uuid) -> Result<[u8; 32]> {
        secrets.of(database.into_bytes()).lineage_secret().await
    }

    async fn iid(secrets: &KeyHomeLineageSecrets, database: Uuid) -> rtdb_types::Iid {
        LineageKeys::of(&*secrets.of(database.into_bytes())).await.unwrap().table(&TableRef::new("public", "docs")).of(&EntityId::Integer(1))
    }

    #[tokio::test]
    async fn every_descendant_of_a_founder_derives_its_secret_and_its_iids() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        record_birth(store.as_ref(), ROOT, &ColdRoot::Empty { window: rtdb_index_meta::DEFAULT_HISTORY_WINDOW, lost: None }).await.unwrap();
        record_birth(store.as_ref(), CHILD, &fork_of(ROOT, 1)).await.unwrap();
        record_birth(store.as_ref(), GRANDCHILD, &fork_of(CHILD, 2)).await.unwrap();
        let secrets = secrets(store).await;
        let founder = secret(&secrets, ROOT).await.unwrap();
        assert_eq!(secret(&secrets, CHILD).await.unwrap(), founder);
        assert_eq!(secret(&secrets, GRANDCHILD).await.unwrap(), founder);
        assert_eq!(iid(&secrets, GRANDCHILD).await, iid(&secrets, ROOT).await);
    }

    #[tokio::test]
    async fn two_founders_derive_different_secrets() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        record_birth(store.as_ref(), ROOT, &ColdRoot::Empty { window: rtdb_index_meta::DEFAULT_HISTORY_WINDOW, lost: None }).await.unwrap();
        record_birth(store.as_ref(), OTHER, &ColdRoot::Empty { window: rtdb_index_meta::DEFAULT_HISTORY_WINDOW, lost: None }).await.unwrap();
        let secrets = secrets(store).await;
        assert_ne!(secret(&secrets, OTHER).await.unwrap(), secret(&secrets, ROOT).await.unwrap());
        assert_ne!(iid(&secrets, OTHER).await, iid(&secrets, ROOT).await);
    }

    #[tokio::test]
    async fn a_database_without_a_birth_record_refuses() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        record_birth(store.as_ref(), CHILD, &fork_of(ROOT, 1)).await.unwrap();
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
        record_birth(store.as_ref(), ROOT, &ColdRoot::Empty { window: rtdb_index_meta::DEFAULT_HISTORY_WINDOW, lost: None }).await.unwrap();
        assert_ne!(secret(&secrets, OTHER).await.unwrap(), secret(&secrets, ROOT).await.unwrap());
        record_birth(store.as_ref(), CHILD, &fork_of(ROOT, 1)).await.unwrap();
        assert_eq!(secrets.found(CHILD).await.unwrap_err().code, "rtdb/birth-record");
    }

    #[tokio::test]
    async fn a_database_is_born_into_one_family() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        record_birth(store.as_ref(), CHILD, &fork_of(ROOT, 1)).await.unwrap();
        record_birth(store.as_ref(), CHILD, &fork_of(ROOT, 1)).await.unwrap();
        assert_eq!(record_birth(store.as_ref(), CHILD, &ColdRoot::Empty { window: rtdb_index_meta::DEFAULT_HISTORY_WINDOW, lost: None }).await.unwrap_err().code, "rtdb/birth-record");
    }
}
