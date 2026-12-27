//! The lineage secret of each database, from the key home's key of its fork family.
//!
//! The birth record of a database names the founder of its family. The crate that owns those records gives them through
//! [`FamilyRecords`], so every use of a family's key stands here, beside the key home that holds it.

use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use rtdb_budget::lru::Lru;
use rtdb_reclaim::CondemnedFamily;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::{
    DataKey, errors,
    keyrings::{LineageKey, LineageSecrets as KeyHomeSecrets},
    lineage::{LineageSecret, LineageSecrets},
    names::LineageId,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_secrets_step;
use family_secrets_step as step;

/// The fork family of one database, by its birth record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Family {
    pub founder: Uuid,
    /// The family was founded in another Cell, and this storage domain took it over from a lost region.
    pub imported: bool,
}

/// The birth records of a storage domain.
#[async_trait]
pub trait FamilyRecords: Send + Sync {
    /// The family of `database`. A database without a birth record is refused.
    async fn family(&self, database: Uuid) -> Result<Family>;
}

/// Passive: each database's lineage secret, derived by the key home from its fork family's lineage key.
#[derive(Clone)]
pub struct KeyHomeLineageSecrets(Arc<Families>);

const FOUNDER_CACHE_ENTRIES: usize = 4_096;

struct Families {
    records: Arc<dyn FamilyRecords>,
    keys: Arc<KeyHomeSecrets>,
    /// The founder of each database's fork family, kept once its lineage key is known to exist.
    founders: Mutex<Lru<Uuid, Uuid>>,
}

impl KeyHomeLineageSecrets {
    /// `records` holds every database's birth record, and `keys` the storage domain's lineage keys.
    pub fn new(records: Arc<dyn FamilyRecords>, keys: Arc<KeyHomeSecrets>) -> Self {
        Self::with_cache(records, keys, FOUNDER_CACHE_ENTRIES)
    }

    fn with_cache(records: Arc<dyn FamilyRecords>, keys: Arc<KeyHomeSecrets>, entries: usize) -> Self {
        Self(Arc::new(Families { records, keys, founders: Mutex::new(Lru::new(entries)) }))
    }

    /// Destroys the lineage key of a condemned fork family: every keyring and keyed iid of the family becomes underivable,
    /// and no import adopts the key again.
    pub async fn destroy(&self, condemned: CondemnedFamily) -> Result<()> {
        let founder = condemned.founder().uuid();
        self.0.founders.lock().unwrap_or_else(PoisonError::into_inner)
            .retain(|_, known| step::retain_cached_founder(known.as_u128(), founder.as_u128()));
        self.0.keys.delete(lineage(founder)).await.map_err(|error| key_home_error(founder, error))
    }

    /// Holds a recovered fork family's lineage key in this domain's key home, wrapped under its own KMS, so that a
    /// regional replacement can inherit the family and this Cell's disposal destroys the key with its last member. The
    /// caller recorded that replacement in the family first, so a member leads to every adopted key.
    pub async fn adopt(&self, key: &LineageKey) -> Result<()> {
        self.0.keys.adopt_recovered(key).await.map_err(|error| key_home_error(key.founder(), error))
    }

    /// Whether this domain's key home holds a live lineage key for `founder`'s family.
    pub async fn holds(&self, founder: Uuid) -> Result<bool> {
        self.0.keys.held(lineage(founder)).await.map_err(|error| key_home_error(founder, error))
    }

    /// Whether the key home destroyed the lineage key of `founder`'s family.
    pub async fn destroyed(&self, founder: Uuid) -> Result<bool> {
        self.0.keys.retired(lineage(founder)).await.map_err(|error| key_home_error(founder, error))
    }
}

impl LineageSecrets for KeyHomeLineageSecrets {
    fn of(&self, database: [u8; 16]) -> Arc<dyn LineageSecret> {
        Arc::new(DatabaseSecret { families: Arc::clone(&self.0), database: Uuid::from_bytes(database) })
    }
}

impl Families {
    async fn founder(&self, database: Uuid) -> Result<Uuid> {
        let known = self.founders.lock().unwrap_or_else(PoisonError::into_inner).get_mut(&database).copied();
        if let Some(founder) = known {
            return Ok(founder);
        }
        let Family { founder, imported } = self.records.family(database).await?;
        // A family's key is created when its first publication is sealed, which can come after its first open. The key of an
        // imported family is only ever adopted. A member recorded before that finds none, and never makes another one.
        if step::create_local_key(imported) {
            self.keys.create(lineage(founder)).await.map_err(|error| key_home_error(founder, error))?;
        }
        self.founders.lock().unwrap_or_else(PoisonError::into_inner).insert(database, founder, 1);
        Ok(founder)
    }

    async fn secret(&self, database: Uuid) -> Result<DataKey> {
        let founder = self.founder(database).await?;
        let secret = self.keys.lineage_secret(lineage(founder)).await.map_err(|error| key_home_error(founder, error))?;
        let mut key = DataKey::new([0; 32]);
        key.copy_from_slice(secret.as_bytes());
        Ok(key)
    }
}

fn lineage(founder: Uuid) -> LineageId { LineageId(founder.into_bytes()) }

fn key_home_error(founder: Uuid, error: keyhome::Error) -> Anomaly {
    match error {
        keyhome::Error::Denied { operation, object } => Anomaly::from_code(
            rtdb_blob::error::PERMISSION_DENIED, format!("The key home denied {operation:?} of {object}"),
        ),
        keyhome::Error::Punctured => Anomaly::from_code(errors::LINEAGE_DESTROYED,
            format!("The fork family of {founder} was destroyed with its last member")),
        keyhome::Error::Unavailable(_) | keyhome::Error::Unsettled(_) | keyhome::Error::Busy(_) | keyhome::Error::Conflict => Anomaly::from_code(errors::KEY_HOME, format!("The key home gives no lineage secret for the fork family of {founder}: {error}")),
        error => Anomaly::from_code(errors::KEY_HOME_FAULT, format!("The key home gives no lineage secret for the fork family of {founder}: {error}")),
    }
}

struct DatabaseSecret {
    families: Arc<Families>,
    database: Uuid,
}

impl LineageSecret for DatabaseSecret {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn Future<Output = Result<DataKey>> + Send + '_>> {
        Box::pin(self.families.secret(self.database))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use keyhome::{Key32, MemoryKms};

    use super::*;
    use crate::keyrings::PublicationKeyHome;

    const ROOT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);

    /// Every database is of the family of `ROOT`.
    struct OneFamily(AtomicUsize);

    #[async_trait]
    impl FamilyRecords for OneFamily {
        async fn family(&self, _: Uuid) -> Result<Family> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Family { founder: ROOT, imported: false })
        }
    }

    #[tokio::test]
    async fn an_evicted_founder_is_read_from_the_birth_records_again() {
        let home = Arc::new(PublicationKeyHome::open(
            "d", Arc::new(crate::register_media::RegisterMedia::memory("a")), Arc::new(crate::register_media::RegisterMedia::memory("b")), keyhome::KeyRuntime::host(),
        ).await.unwrap());
        let kms = Arc::new(MemoryKms::new(Key32::new([5; 32]), rtdb_effects::system::entropy()));
        let records = Arc::new(OneFamily(AtomicUsize::new(0)));
        let secrets = KeyHomeLineageSecrets::with_cache(records.clone(), Arc::new(KeyHomeSecrets::new(home, kms)), 1);
        let secret = async |database: Uuid| secrets.of(database.into_bytes()).lineage_secret().await.unwrap();
        let from_child = secret(CHILD).await;
        assert_eq!(secret(CHILD).await, from_child);
        assert_eq!(records.0.load(Ordering::SeqCst), 1);
        assert_eq!(secret(ROOT).await, from_child);
        assert_eq!(secret(CHILD).await, from_child);
        assert_eq!(records.0.load(Ordering::SeqCst), 3);
    }
}
