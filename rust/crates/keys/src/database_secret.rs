//! The one random secret of a database, and the two keys derived from it for its row deadlines.
//!
//! The secret is wrapped by generation 1 of the database's own series ([`crate::database_keys::DatabaseKeys`]). Only the
//! disposal of the database destroys that generation: no rotation, retirement or declared loss does. So the secret opens for
//! as long as the database lives and never afterwards, and no copy of what it sealed has to be found then. While the
//! database lives, the erase of one row destroys nothing here, so a sealed copy of its key has to be deleted.
//! Lean `RTDB.Erase.SealedCopies`.

#[path = "database_secret_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_secret_step;
use database_secret_step as step;

use std::{convert::Infallible, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_crypto::symmetric::{HmacSha256, hkdf_sha256};
use rtdb_effects::plan::{drive, lent};
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record, Sealed};
use rtdb_value::{coord::{DatabaseId, SpaceId}, error::{Anomaly, BusyKind, Kind, Result}};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    DataKey, KeyService, database_keys::DatabaseKeys, keyrings::leases::{Held, KeyReads, LeaseUse, Leases}, lease_run, random_key,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod secret_run;

/// The generation that wraps the secret. It opens the series and its destruction ends it.
const GENERATION: u64 = 1;
const WRAP_PURPOSE: &str = "rtdb/database-secret/v1";
const PLACE_PURPOSE: &str = "rtdb/database-page/v1";
const PAGE_INFO: &[u8] = b"rtdb/database-secret/pages/v1";
const NAME_INFO: &[u8] = b"rtdb/database-secret/names/v1";

/// The stored record of one database's wrapped secret.
#[async_trait]
pub trait SecretRecord: Send + Sync {
    /// The record's name. It is unique to the database and it enters the wrapping.
    fn name(&self) -> String;

    async fn read(&self) -> Result<Option<Bytes>>;

    /// Creates the record unless one stands. What stands afterwards is read back, whoever wrote it.
    async fn create(&self, wrapped: Bytes) -> Result<()>;
}

struct PageKey;

impl KeySource for PageKey {
    const DOMAIN: &'static str = "rtdb/keys/database-page/v1";
}

/// The keys of one database. Neither is ever stored, and neither equals that of another database.
pub struct DatabaseSubkeys {
    pages: KeyMaterial<PageKey>,
    names: HmacSha256,
}

impl DatabaseSubkeys {
    fn derive(secret: &DataKey, database: Uuid) -> Result<Self> {
        let subkey = |info: &[u8]| -> Result<Zeroizing<[u8; 32]>> {
            hkdf_sha256::<32>(&[], secret.as_slice(), &step::derivation_parts(info, database.as_bytes().as_slice()))
                .map_err(|_| Anomaly::from_code(crate::errors::KEY_DERIVATION, "Could not derive a key from the database secret"))
        };
        Ok(Self {
            pages: KeyMaterial::from_secret(subkey(PAGE_INFO)?),
            names: HmacSha256::new(subkey(NAME_INFO)?.as_slice()),
        })
    }

    /// Seals `plaintext` for the one object `place`. Equal bytes at one place seal to equal bytes, so a repeated write is the
    /// same write.
    pub fn seal(&self, place: &str, plaintext: &[u8]) -> Result<Bytes> {
        Ok(Record::seal(&self.pages, &binding(place), NonceMode::Derived, plaintext)?.into_bytes())
    }

    /// Opens what was sealed for `place`. The bytes of another place or of another database are refused.
    pub fn open(&self, place: &str, sealed: Bytes) -> Result<Zeroizing<Vec<u8>>> {
        Record::open(&self.pages, &binding(place), &Sealed::from_bytes(sealed))
    }

    /// The name that `id` has outside the database's sealed pages. It says nothing about `id` to a reader without the key.
    pub fn keyed_name(&self, id: &[u8]) -> [u8; 16] {
        step::public_name(&self.names.sign(id))
    }
}

fn binding(place: &str) -> Binding { Binding::new(PLACE_PURPOSE).with_str(place) }

/// Opens the secrets of a process's databases and holds their keys for at most [`keyhome::KEY_LEASE`] from the start of the read, and no
/// longer than the generation that opened them.
pub struct DatabaseSecrets(Source);

enum Source {
    Service { keys: Arc<dyn KeyService>, leases: Leases<String, Arc<DatabaseSubkeys>> },
    /// Memory media: the secret of a database is derived from its id, and no record is stored.
    Memory,
}

impl DatabaseSecrets {
    pub fn new(keys: Arc<dyn KeyService>, effects: &rtdb_effects::Effects) -> Self {
        let leases = Leases::new(crate::keyrings::key_runtime(effects).lease_clock(), effects.monotonic().clone());
        Self(Source::Service { keys, leases })
    }

    /// The secrets of memory media, which `rtdb-deploy` never builds.
    pub fn memory() -> Self { Self(Source::Memory) }

    /// The keys of `database`, or `None` where no record stands. A record that cannot be read or opened is an error and
    /// never `None`, so that no caller takes it for a database without deadlines.
    pub async fn open(&self, database: Uuid, record: &dyn SecretRecord) -> Result<Option<Arc<DatabaseSubkeys>>> {
        let (keys, leases) = match &self.0 {
            Source::Service { keys, leases } => (keys, leases),
            Source::Memory => return crate::memory::database_subkeys(database).map(|keys| Some(Arc::new(keys))),
        };
        let name = record.name();
        if let Some(held) = step::cached_key(leases.live_cached(&name)) { return Ok(Some(held)); }
        let slot = leases.slot(name.clone());
        let _guard = slot.lock().await;
        let answer = slot.serve(&SecretReads { keys, database, record, name: &name }, LeaseUse::Now).await;
        step::served(answer.map_err(lease_failure))
    }

    /// [`Self::open`], and the creation of the secret where none stands. Of two first writers one record stands and both
    /// take it. A database whose series is destroyed gets none.
    pub async fn ensure(&self, database: Uuid, record: &dyn SecretRecord) -> Result<Arc<DatabaseSubkeys>> {
        let port = SecretPort { secrets: self, database, record, opened: None };
        let Ok((end, port)) = drive(lent(secret_run::begin(), port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(secret_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        step::finish(end, port.opened).map_err(|refusal| match refusal {
            Some(secret_run::Refusal::Failed(error)) => error,
            Some(secret_run::Refusal::Gone) =>
                Anomaly::from_code(crate::errors::KEY_OBJECT, "The database secret is absent after its creation"),
            Some(secret_run::Refusal::Stray) | None => unordered(),
        })
    }
}

fn lease_failure(refusal: lease_run::Refusal<Anomaly>) -> Option<Anomaly> {
    match refusal {
        lease_run::Refusal::Absent => None,
        lease_run::Refusal::Failed(error) => Some(error),
        lease_run::Refusal::Destroyed => Some(crate::KeyFailure::Destroyed.into()),
        lease_run::Refusal::Late => Some(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(),
            "The database secret did not open within its serving lease")),
        lease_run::Refusal::Stray => Some(unordered()),
    }
}

fn unordered() -> Anomaly {
    Anomaly::from_code(crate::errors::KEY_OBJECT, "A step on a database secret got the answer of another step")
}

/// The stored secret of one database.
struct SecretReads<'a> {
    keys: &'a Arc<dyn KeyService>,
    database: Uuid,
    record: &'a dyn SecretRecord,
    name: &'a str,
}

impl KeyReads for SecretReads<'_> {
    type Wrapped = Bytes;
    type Key = Arc<DatabaseSubkeys>;
    type Error = Anomaly;

    async fn read(&self) -> Result<Held<Bytes>> {
        Ok(match step::read_record(self.record.read().await) {
            Some(wrapped) => Held::Live(wrapped?),
            None => Held::Absent,
        })
    }

    async fn open(&self, wrapped: Bytes) -> Result<(Arc<DatabaseSubkeys>, Duration)> {
        let generation = series(self.keys, self.database).name(GENERATION);
        let (secret, until) = self.keys.unwrap_to_lease(generation, &wrapped, &wrapping(self.database, self.name)).await?;
        Ok((Arc::new(DatabaseSubkeys::derive(&secret, self.database)?), until))
    }
}

/// The calls of [`secret_run`] for one database, and the keys that they opened.
struct SecretPort<'a> {
    secrets: &'a DatabaseSecrets,
    database: Uuid,
    record: &'a dyn SecretRecord,
    opened: Option<Arc<DatabaseSubkeys>>,
}

impl SecretPort<'_> {
    async fn answer(&mut self, ask: secret_run::Ask) -> Result<secret_run::Told<Anomaly>> {
        use secret_run::{Ask, Told};

        let (database, record) = (self.database, self.record);
        let keys = || match &self.secrets.0 {
            Source::Service { keys, .. } => Ok(keys),
            // The keys of memory media open at the first step.
            Source::Memory => Err(unordered()),
        };
        match ask {
            Ask::Open | Ask::ReadBack => {
                self.opened = self.secrets.open(database, record).await?;
                return Ok(Told::Opened(self.opened.is_some()));
            }
            Ask::Key => series(keys()?, database).create(GENERATION).await?,
            Ask::Store => {
                let keys = keys()?;
                let secret = random_key(keys.entropy())?;
                let generation = series(keys, database).name(GENERATION);
                let wrapped = keys.wrap(generation, &secret, &wrapping(database, &record.name())).await?;
                record.create(wrapped.into()).await?;
            }
        }
        Ok(Told::Done)
    }
}

fn series(keys: &Arc<dyn KeyService>, database: Uuid) -> DatabaseKeys {
    DatabaseKeys::new(Arc::clone(keys), database, SpaceId::catalog(DatabaseId::from(database)))
}

fn wrapping(database: Uuid, name: &str) -> Vec<u8> {
    let (id, record) = step::wrapping_parts(database.as_bytes().as_slice(), name.as_bytes());
    Binding::new(WRAP_PURPOSE).with_part(id).with_part(record).as_bytes().to_vec()
}

/// The keys of `database` under a fixed secret, for memory media.
pub(crate) fn fixed_subkeys(secret: &[u8; 32], database: Uuid) -> Result<DatabaseSubkeys> {
    DatabaseSubkeys::derive(&DataKey::new(*secret), database)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KeyRetirement, memory::LocalKeyService};
    use parking_lot::Mutex;

    #[derive(Default)]
    struct Stored(Mutex<Option<Bytes>>);

    #[async_trait]
    impl SecretRecord for Stored {
        fn name(&self) -> String { "cell/database/secret".into() }
        async fn read(&self) -> Result<Option<Bytes>> { Ok(self.0.lock().clone()) }
        async fn create(&self, wrapped: Bytes) -> Result<()> {
            self.0.lock().get_or_insert(wrapped);
            Ok(())
        }
    }

    const DATABASE: Uuid = Uuid::from_u128(1);

    fn service() -> (Arc<dyn KeyService>, KeyRetirement) {
        let (service, retirement) = LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
        (service, retirement)
    }

    fn secrets(keys: &Arc<dyn KeyService>) -> DatabaseSecrets {
        DatabaseSecrets::new(Arc::clone(keys), &rtdb_effects::system::effects())
    }

    #[tokio::test]
    async fn two_first_writers_take_the_one_secret_that_stands() {
        let (keys, _retirement) = service();
        let record = Stored::default();
        assert!(secrets(&keys).open(DATABASE, &record).await.unwrap().is_none(), "a read creates nothing");
        let first = secrets(&keys).ensure(DATABASE, &record).await.unwrap();
        let stood = record.0.lock().clone();
        let second = secrets(&keys).ensure(DATABASE, &record).await.unwrap();
        assert_eq!(*record.0.lock(), stood);
        let sealed = first.seal("page", b"row key").unwrap();
        assert_eq!(second.open("page", sealed).unwrap().as_slice(), b"row key");
        assert_eq!(first.keyed_name(b"event"), second.keyed_name(b"event"));
    }

    #[tokio::test]
    async fn a_page_opens_at_its_own_place_in_its_own_database_only() {
        let (keys, _retirement) = service();
        let first = secrets(&keys).ensure(DATABASE, &Stored::default()).await.unwrap();
        let other = secrets(&keys).ensure(Uuid::from_u128(2), &Stored::default()).await.unwrap();
        let sealed = first.seal("page/1", b"row key").unwrap();
        assert!(!sealed.windows(7).any(|part| part == b"row key"));
        assert!(first.open("page/2", sealed.clone()).is_err());
        assert!(other.open("page/1", sealed).is_err());
        assert_ne!(first.keyed_name(b"event"), other.keyed_name(b"event"));
    }

    /// The end of the series ends the secret, and an unreadable secret is an error and not an absent one.
    #[tokio::test]
    async fn a_destroyed_series_opens_no_secret_and_takes_no_new_one() {
        let (keys, retirement) = service();
        let record = Stored::default();
        secrets(&keys).ensure(DATABASE, &record).await.unwrap();
        retirement.destroy_generation(series(&keys, DATABASE).name(GENERATION)).await.unwrap();
        assert!(secrets(&keys).open(DATABASE, &record).await.is_err());
        assert!(secrets(&keys).ensure(DATABASE, &record).await.is_err());
        assert!(secrets(&keys).ensure(DATABASE, &Stored::default()).await.is_err(), "no secret beside the lost one");
    }
}
