//! Each database's lineage secret, from the key home's key of its fork family.
//!
//! Each database's birth record contains the founder of its fork family.

use rtdb_reclaim::CondemnedFamily;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use std::sync::{Arc, Mutex, PoisonError};

use rtdb_unit_store::passthrough::{framed, unframed};
pub use rtdb_keys::family_head::recovery::replaced::{
    CertifiedControl, CheckedDestruction, ControlStatements, DestroyedRegion, RegionHoldDecision, ReplacedRegion, ReplacedRegions, SignedDestroyedRegion,
};
use rtdb_keys::{DataKey, keyrings::LineageSecrets as KeyHomeSecrets, names::LineageId};
use rtdb_blob::error::Error as StorageError;
use rtdb_unit_store::passthrough::{Passthrough, Register};
use rtdb_blob::key::ObjectKey;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_keys::lineage::{LineageSecret, LineageSecrets}, rtdb_budget::lru::Lru};
use uuid::Uuid;

#[path = "lineage_secrets_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_secrets_step;
use lineage_secrets_step as step;

mod stored;

fn record(database: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::birth_record(database)?)
}

fn record_key(database: Uuid) -> Result<ObjectKey> {
    Ok(record(database)?.key().clone())
}

pub async fn has_birth(store: &UnitStore, database: Uuid) -> Result<bool> {
    match store.head_fresh(&record_key(database)?).await {
        Ok(_) => Ok(true),
        Err(StorageError::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

const FAMILY_FORMAT: u8 = 3;

#[derive(Clone, Copy)]
enum FamilyBirth {
    Root(Uuid),
    Member(Uuid),
}

impl FamilyBirth {
    fn founder(self) -> Uuid {
        match self { Self::Root(founder) | Self::Member(founder) => founder }
    }

    fn encode(self) -> Vec<u8> {
        rtdb_value::codec::image(&match self {
            Self::Member(founder) => stored::FamilyBirth::Member(founder.into_bytes()),
            Self::Root(founder) => stored::FamilyBirth::Root(founder.into_bytes()),
        })
    }

    fn decode(body: &[u8]) -> Option<Self> {
        Some(match rtdb_value::codec::read_image(body).ok()? {
            stored::FamilyBirth::Member(founder) => Self::Member(Uuid::from_bytes(founder)),
            stored::FamilyBirth::Root(founder) => Self::Root(Uuid::from_bytes(founder)),
        })
    }
}

pub async fn write_birth(store: &UnitStore, database: Uuid, parent: Uuid) -> Result<()> {
    let birth = if step::starts_family(database.as_u128(), parent.as_u128()) {
        FamilyBirth::Root(database)
    } else {
        FamilyBirth::Member(lineage_of(store, parent).await?)
    };
    write_family(store, database, birth).await
}

const REPLACED_FORMAT: u8 = 3;

fn replaced_record(founder: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/replaced-regions", founder.simple()))?)
}

async fn read_replaced(store: &UnitStore, founder: Uuid) -> Result<Option<ReplacedRegions>> {
    match store.read_object(replaced_record(founder)?.key(), ObjectRead::Fresh).await {
        Ok(bytes) => {
            let body = unframed(&bytes, REPLACED_FORMAT, crate::errors::BIRTH_RECORD_FORMAT, "A replaced region record")?;
            ReplacedRegions::decode(body).filter(|lost| !lost.is_empty()).map(Some).ok_or_else(|| Anomaly::from_code(
                crate::errors::BIRTH_RECORD, format!("The replaced region record of the fork family of {founder} is malformed")))
        }
        Err(StorageError::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Every lost region the fork family of `database` was imported from, oldest first, and none for a family founded in this
/// storage domain. The record is written before the first birth of the family here and never removed, so every member
/// finds it. A replacement without it is refused, and never reads as a family that was always here.
pub async fn replaced_regions(store: &UnitStore, database: Uuid) -> Result<ReplacedRegions> {
    let founder = lineage_of(store, database).await?;
    match read_replaced(store, founder).await? {
        Some(replaced) => Ok(replaced),
        None if step::needs_region_record(origin(store, database).await? == Some(Origin::Abroad), false) => Err(unnamed_region(database)),
        None => Ok(ReplacedRegions::default()),
    }
}

fn unnamed_region(database: Uuid) -> Anomaly {
    Anomaly::from_code(crate::errors::BIRTH_RECORD,
        format!("{database} inherits a fork family founded in another Cell, and no record names the region it was imported from"))
}

/// An operator's signed statement that a lost Cell's storage is destroyed, with the keeper-witnessed time this storage
/// domain recorded it. Nothing of that Cell can come back, so it ends the wait of every erase, of every family that was
/// imported from it, for good.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegionDestruction {
    pub recorded_at: Timestamp,
    pub statement: SignedDestroyedRegion,
}

/// A record whose signature this node checked. Only [`region_destruction`] forms one, so no reader ends a wait on a
/// record that it only read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckedRegionDestruction {
    recorded_at: Timestamp,
    statement: CheckedDestruction,
}

impl CheckedRegionDestruction {
    pub fn recorded_at(&self) -> Timestamp { self.recorded_at }
    pub fn statement(&self) -> &CheckedDestruction { &self.statement }
    pub fn into_record(self) -> RegionDestruction {
        RegionDestruction { recorded_at: self.recorded_at, statement: self.statement.signed().clone() }
    }
}

async fn checked_statement(store: &UnitStore, statement: SignedDestroyedRegion) -> Result<CheckedDestruction> {
    let roots = store.statement_roots().ok_or_else(|| Anomaly::from_code(crate::errors::BIRTH_RECORD,
        "This node has no registered trust root to check a statement of a destroyed region".to_owned()))?;
    statement.checked(roots).await
}

const DESTROYED_FORMAT: u8 = 3;

fn destruction_record(loss: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("lost-regions/{}", loss.simple()))?)
}

/// The record that the lost Cell of `lost` is destroyed, for that exact declared loss, once this node checked its
/// signature under the registered trust root.
pub async fn region_destruction(store: &UnitStore, lost: &ReplacedRegion) -> Result<Option<CheckedRegionDestruction>> {
    let malformed = || Anomaly::from_code(crate::errors::BIRTH_RECORD, format!("The destruction record of loss {} is malformed", lost.loss()));
    let bytes = match store.read_object(destruction_record(lost.loss())?.key(), ObjectRead::Fresh).await {
        Ok(bytes) => bytes,
        Err(StorageError::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let body = unframed(&bytes, DESTROYED_FORMAT, crate::errors::BIRTH_RECORD_FORMAT, "A destroyed region record")?;
    let recorded: RegionDestruction = serde_json::from_slice(body).map_err(|_| malformed())?;
    let named = &recorded.statement.destroyed;
    if named.loss != lost.loss() || named.source_cell != lost.cell() { return Err(malformed()); }
    let RegionDestruction { recorded_at, statement } = recorded;
    Ok(Some(CheckedRegionDestruction { recorded_at, statement: checked_statement(store, statement).await? }))
}

/// Records `statement` for good, for a loss that the family of `database` was imported from, once this node checked its
/// signature. The first statement about a loss stands, and a repeat returns it. A statement carries the decision about retention
/// holds, so without a decision there is none, and nothing but this statement waits for it.
pub async fn record_region_destruction(
    store: &UnitStore, database: Uuid, statement: SignedDestroyedRegion, recorded_at: Timestamp,
) -> Result<RegionDestruction> {
    statement.destroyed.check()?;
    let named = &statement.destroyed;
    let replaced = replaced_regions(store, database).await?;
    let Some(lost) = replaced.iter().find(|lost| lost.loss() == named.loss && lost.cell() == named.source_cell) else {
        return Err(Anomaly::from_code(crate::errors::LOST_REGION_UNKNOWN,
            format!("The fork family of {database} was not imported from {} by the loss {}", named.source_cell, named.loss)));
    };
    // A carried statement was judged where it was taken, and the cut of this family can lie above that of the family there.
    if named.carried_from.is_none() { named.holds.read_after(lost)?; }
    let statement = checked_statement(store, statement).await?.signed().clone();
    let recorded = RegionDestruction { recorded_at, statement };
    let body = serde_json::to_vec(&recorded).map_err(|error| Anomaly::from_code(crate::errors::BIRTH_RECORD,
        format!("The destruction record of loss {} does not serialize: {error}", lost.loss())))?;
    match destruction_record(lost.loss())?.write(store, framed(DESTROYED_FORMAT, &body)).await {
        Ok(()) => Ok(recorded),
        Err(StorageError::ConflictingObject(_)) => region_destruction(store, lost).await?.map(CheckedRegionDestruction::into_record).ok_or_else(|| Anomaly::from_code(
            crate::errors::BIRTH_RECORD, format!("The destruction record of loss {} was not readable after it was written", lost.loss()))),
        Err(error) => Err(error.into()),
    }
}

/// Records `database` as a member of the fork family `founder` founded in another Cell: a regional replacement that
/// inherits its lost source's lineage, whose founder was never born in this storage domain. `replaced` names every region
/// the family was taken from, the source's last, and is recorded first. A retry finds the same records, and a second
/// database of the family keeps the times of the first; a family is not imported here from two losses of its own.
/// The founder's permanent register lists `database` before its birth record is written, so that each import of the family
/// finds the others there.
pub async fn inherit_birth(store: &UnitStore, database: Uuid, founder: Uuid, replaced: &ReplacedRegions) -> Result<()> {
    if step::needs_region_record(true, !replaced.is_empty()) { return Err(unnamed_region(database)); }
    require_foreign(store, database, founder).await?;
    match replaced_record(founder)?.write(store, framed(REPLACED_FORMAT, &replaced.encode())).await {
        Ok(_) => {}
        Err(StorageError::ConflictingObject(_)) => {
            if read_replaced(store, founder).await?.is_none_or(|held| !held.same_losses(replaced)) {
                return Err(Anomaly::from_code(crate::errors::BIRTH_RECORD,
                    format!("The fork family of {founder} was already imported from other lost regions")));
            }
        }
        Err(error) => return Err(error.into()),
    }
    super::lineage::enter_import(store, founder, database).await?;
    write_family(store, database, FamilyBirth::Root(founder)).await
}

/// Records `database` in an imported family that this storage domain already holds: an import whose birth is retried, or
/// the successor of a replacement that never flushed.
pub async fn rejoin_birth(store: &UnitStore, database: Uuid, founder: Uuid) -> Result<()> {
    require_foreign(store, database, founder).await?;
    if step::needs_region_record(true, read_replaced(store, founder).await?.is_some()) { return Err(unnamed_region(database)); }
    write_family(store, database, FamilyBirth::Root(founder)).await
}

async fn require_foreign(store: &UnitStore, database: Uuid, founder: Uuid) -> Result<()> {
    if !step::foreign_candidate(database.as_u128(), founder.as_u128()) || has_birth(store, founder).await? {
        return Err(Anomaly::from_code(crate::errors::BIRTH_RECORD,
            format!("{database} can inherit only a fork family founded outside this storage domain")));
    }
    // Before any write, so that a refused import leaves no region on a family that may still be founded here.
    if step::birth_conflicts(read_birth(store, database).await?.map(|birth| birth.founder().as_u128()), founder.as_u128()) {
        return Err(Anomaly::from_code(crate::errors::BIRTH_RECORD, format!("{database} was already born into another fork family")));
    }
    Ok(())
}

/// The founder of the fork family `database` roots in this storage domain.
/// Only a local founder or a replacement with an inherited birth roots the family.
pub async fn family_root(store: &UnitStore, database: Uuid) -> Result<Option<Uuid>> {
    Ok(read_birth(store, database).await?.and_then(|birth| {
        step::root_founder(matches!(birth, FamilyBirth::Root(_)), birth.founder().as_u128()).map(Uuid::from_u128)
    }))
}

/// How a database came into this storage domain, by its birth record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    Founder,
    /// It inherits a fork family founded in another Cell: a regional replacement, or a successor that reads the imported
    /// catalog of one and lists it among its ancestors.
    Abroad,
    /// Another database of this storage domain bore it.
    Member,
}

/// `None` for a database that was never born here, or whose disposal removed the record.
pub(crate) async fn origin(store: &UnitStore, database: Uuid) -> Result<Option<Origin>> {
    Ok(read_birth(store, database).await?.map(|birth| match birth {
        FamilyBirth::Root(founder) if !step::imported_root(database.as_u128(), founder.as_u128()) => Origin::Founder,
        FamilyBirth::Root(_) => Origin::Abroad,
        FamilyBirth::Member(_) => Origin::Member,
    }))
}

fn recovery_record(founder: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/recovery", founder.simple()))?)
}

fn recovery_binding(store: &UnitStore) -> Result<bytes::Bytes> {
    let bucket = store.recovery_bucket();
    let format = step::recovery_format(bucket.map(str::len))
        .ok_or_else(|| Anomaly::from_code(crate::errors::BIRTH_RECORD, "Recovery requires a named bucket"))?;
    Ok(framed(format, bucket.unwrap_or_default().as_bytes()))
}

/// Read the first family commission independently of the current attachment.
/// A missing record cannot be reconstructed by the opener.
pub async fn require_recovery_bucket(store: &UnitStore, database: Uuid) -> Result<()> {
    require_family_medium(store, lineage_of(store, database).await?).await
}

async fn require_family_medium(store: &UnitStore, founder: Uuid) -> Result<()> {
    let commissioned = match store.read_object(recovery_record(founder)?.key(), ObjectRead::Fresh).await {
        Ok(bytes) => bytes,
        Err(StorageError::MissingObject(_)) => return Err(Anomaly::from_code(crate::errors::BIRTH_RECORD,
            "The fork family has no recovery commission")),
        Err(error) => return Err(error.into()),
    };
    if !step::commission_matches(&commissioned, &recovery_binding(store)?) {
        return Err(Anomaly::from_code(crate::errors::BIRTH_RECORD, "The mounted recovery bucket differs from the family's commission"));
    }
    Ok(())
}

async fn write_family(store: &UnitStore, database: Uuid, birth: FamilyBirth) -> Result<()> {
    // The first immutable put wins even if its acknowledgement is lost.
    if matches!(birth, FamilyBirth::Root(_)) && !has_birth(store, database).await? {
        recovery_record(birth.founder())?.write(store, recovery_binding(store)?).await?;
    } else {
        require_family_medium(store, birth.founder()).await?;
    }
    match record(database)?.write(store, framed(FAMILY_FORMAT, &birth.encode())).await {
        Ok(_) => Ok(()),
        Err(StorageError::ConflictingObject(_)) => Err(Anomaly::from_code(crate::errors::BIRTH_RECORD,
            format!("{database} was already born into another fork family"))),
        Err(error) => Err(error.into()),
    }
}

/// Removes a disposed database's birth record.
pub async fn forget_birth(store: &UnitStore, database: Uuid) -> Result<()> {
    if let Some(birth) = read_birth(store, database).await? && step::release_lease(database.as_u128(), birth.founder().as_u128()) {
        let founder = birth.founder();
        super::lineage::fork_fence::delete_lease(store, founder, database).await?;
    }
    rtdb_unit_store::passthrough::delete_missing_ok(store, &record_key(database)?).await
}

async fn read_birth(store: &UnitStore, database: Uuid) -> Result<Option<FamilyBirth>> {
    match store.read_object(&record_key(database)?, ObjectRead::Fresh).await {
        Ok(bytes) => {
            let body = unframed(&bytes, FAMILY_FORMAT, crate::errors::BIRTH_RECORD_FORMAT, "A family birth record")?;
            FamilyBirth::decode(body).map(Some)
                .ok_or_else(|| Anomaly::from_code(crate::errors::BIRTH_RECORD, format!("The birth record of {database} is malformed")))
        }
        Err(StorageError::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub async fn lineage_of(store: &UnitStore, database: Uuid) -> Result<Uuid> {
    read_birth(store, database).await?.map(FamilyBirth::founder).ok_or_else(|| Anomaly::from_code(crate::errors::LINEAGE_UNRESOLVED,
        format!("{database} has no birth record, so its fork family and lineage secret are unknown")))
}

/// Passive: each database's lineage secret, derived by the key home from its fork family's lineage key.
#[derive(Clone)]
pub struct KeyHomeLineageSecrets(Arc<Families>);

const FOUNDER_CACHE_ENTRIES: usize = 4_096;

struct Families {
    store: Arc<UnitStore>,
    keys: Arc<KeyHomeSecrets>,
    /// The founder of each database's fork family, kept once its lineage key is known to exist.
    founders: Mutex<Lru<Uuid, Uuid>>,
}

impl KeyHomeLineageSecrets {
    /// `store` is the storage domain's, which holds every database's birth record; `keys` holds the domain's lineage
    /// keys, as `UnitKeyrings::lineages` gives them.
    pub fn new(store: Arc<UnitStore>, keys: Arc<KeyHomeSecrets>) -> Self {
        Self(Arc::new(Families { store, keys, founders: Mutex::new(Lru::new(FOUNDER_CACHE_ENTRIES)) }))
    }
}

impl KeyHomeLineageSecrets {
    /// Destroys the lineage key of the fork family `founder` founded: every keyring and keyed iid of the family becomes
    /// underivable, and no import adopts the key again. Only [`Self::destroy_last_member`] calls it.
    async fn destroy(&self, founder: Uuid) -> Result<()> {
        self.0.founders.lock().unwrap_or_else(PoisonError::into_inner).retain(|_, known| step::retain_cached_founder(known.as_u128(), founder.as_u128()));
        self.0.keys.delete(LineageId(founder.into_bytes())).await.map_err(|error| key_home_error(founder, error))
    }

    /// Destroys the family secret and retires the idle hold fence after the family's last member here is removed. An
    /// inherited root releases its own member lease first, since no founder record here will.
    pub async fn destroy_last_member(&self, condemned: CondemnedFamily) -> Result<()> {
        let [database, founder] = [condemned.last(), condemned.founder()].map(|id| id.uuid());
        if step::release_lease(database.as_u128(), founder.as_u128()) {
            super::lineage::fork_fence::delete_lease(self.0.store.as_ref(), founder, database).await?;
        }
        super::lineage::fork_fence::retire_slot(self.0.store.as_ref(), founder, self.destroy(founder)).await
    }

    /// Holds a recovered fork family's lineage key in this domain's key home, wrapped under its own KMS, so that a
    /// regional replacement can inherit the family and this Cell's disposal destroys the key with its last member. The
    /// caller recorded that replacement in the family first ([`inherit_birth`]), so a member leads to every adopted key.
    pub async fn adopt(&self, key: &rtdb_keys::keyrings::LineageKey) -> Result<()> {
        let founder = key.founder();
        self.0.keys.adopt_recovered(key).await.map_err(|error| key_home_error(founder, error))
    }

    /// Whether this domain's key home holds a live lineage key for `founder`'s family.
    pub async fn holds(&self, founder: Uuid) -> Result<bool> {
        self.0.keys.held(LineageId(founder.into_bytes())).await.map_err(|error| key_home_error(founder, error))
    }

    /// Checks for a key-home destruction of the entire lineage of `database`.
    pub async fn database_destroyed(&self, database: Uuid) -> Result<bool> {
        let Some(birth) = read_birth(self.0.store.as_ref(), database).await? else { return Ok(false); };
        let founder = birth.founder();
        self.0.keys.retired(LineageId(founder.into_bytes())).await
            .map_err(|error| key_home_error(founder, error))
    }

    /// Records `database` as the founder of its own fork family, for a database born with no birth root: the native
    /// node's, which never forks into another database's family. A repeat is a completed retry, and a database already
    /// born into another family refuses.
    pub async fn found(&self, database: Uuid) -> Result<()> {
        write_birth(self.0.store.as_ref(), database, database).await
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
        let founder = lineage_of(self.store.as_ref(), database).await?;
        // A family's key is created when its first publication is sealed, which can come after its first open. The key of an
        // imported family is only ever adopted. A member recorded before that finds none, and never makes another one.
        if step::create_local_key(read_replaced(self.store.as_ref(), founder).await?.is_some()) {
            self.keys.create(LineageId(founder.into_bytes())).await.map_err(|error| key_home_error(founder, error))?;
        }
        self.founders.lock().unwrap_or_else(PoisonError::into_inner).insert(database, founder, 1);
        Ok(founder)
    }

    async fn secret(&self, database: Uuid) -> Result<DataKey> {
        let founder = self.founder(database).await?;
        let secret = self.keys.lineage_secret(LineageId(founder.into_bytes())).await
            .map_err(|error| key_home_error(founder, error))?;
        let mut key = DataKey::new([0; 32]);
        key.copy_from_slice(secret.as_bytes());
        Ok(key)
    }
}

fn key_home_error(founder: Uuid, error: keyhome::Error) -> Anomaly {
    match error {
        keyhome::Error::Denied { operation, object } => Anomaly::from_code(
            rtdb_blob::error::PERMISSION_DENIED, format!("The key home denied {operation} of {object}"),
        ),
        keyhome::Error::Punctured => Anomaly::from_code(crate::errors::LINEAGE_DESTROYED,
            format!("The fork family of {founder} was destroyed with its last member")),
        keyhome::Error::Unavailable(_) | keyhome::Error::Unsettled(_) | keyhome::Error::Busy(_) | keyhome::Error::Conflict => Anomaly::from_code(rtdb_keys::errors::KEY_HOME, format!("The key home gives no lineage secret for the fork family of {founder}: {error}")),
        error => Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, format!("The key home gives no lineage secret for the fork family of {founder}: {error}")),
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
    use keyhome::{Key32, MemoryKeyBucket, MemoryKms};
    use rtdb_keys::keyrings::PublicationKeyHome;
    use {rtdb_value::id::{EntityId, TableRef}, rtdb_keys::lineage::LineageKeys};

    use super::*;

    const ROOT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const GRANDCHILD: Uuid = Uuid::from_u128(3);
    const OTHER: Uuid = Uuid::from_u128(4);

    async fn secrets(store: Arc<UnitStore>) -> KeyHomeLineageSecrets {
        let home = Arc::new(PublicationKeyHome::open(
            "d", Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")),
            keyhome::KeyRuntime::host(),
        ).await.unwrap());
        KeyHomeLineageSecrets::new(store, Arc::new(KeyHomeSecrets::new(home, Arc::new(MemoryKms::new(Key32::new([5; 32]), rtdb_effects::system::entropy())))))
    }

    async fn secret(secrets: &KeyHomeLineageSecrets, database: Uuid) -> Result<DataKey> {
        secrets.of(database.into_bytes()).lineage_secret().await
    }

    async fn iid(secrets: &KeyHomeLineageSecrets, database: Uuid) -> rtdb_value::id::Iid {
        LineageKeys::of(&*secrets.of(database.into_bytes())).await.unwrap().table(&TableRef::new("public", "docs")).of(&EntityId::Integer(1))
    }

    #[tokio::test]
    async fn a_missing_or_substituted_commission_cannot_be_inferred_from_the_mount() {
        let store = rtdb_unit_store::memory::units();
        write_birth(&store, ROOT, ROOT).await.unwrap();
        write_birth(&store, CHILD, ROOT).await.unwrap();
        require_recovery_bucket(&store, CHILD).await.unwrap();
        let record = recovery_record(ROOT).unwrap();
        rtdb_unit_store::passthrough::delete_missing_ok(&store, record.key()).await.unwrap();
        assert!(require_recovery_bucket(&store, CHILD).await.is_err());
        assert!(write_birth(&store, GRANDCHILD, CHILD).await.is_err());
        assert!(write_birth(&store, ROOT, ROOT).await.is_err());
        record.write(&store, framed(1, b"east")).await.unwrap();
        assert!(require_recovery_bucket(&store, CHILD).await.is_err());
        assert!(write_birth(&store, GRANDCHILD, CHILD).await.is_err());
        assert!(!has_birth(&store, GRANDCHILD).await.unwrap());
    }

    #[tokio::test]
    async fn every_descendant_of_a_founder_derives_its_secret_and_its_iids() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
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
        let store = rtdb_unit_store::memory::units();
        write_birth(&store, ROOT, ROOT).await.unwrap();
        write_birth(&store, CHILD, ROOT).await.unwrap();
        write_birth(&store, GRANDCHILD, CHILD).await.unwrap();
        forget_birth(&store, CHILD).await.unwrap();
        assert_eq!(lineage_of(&store, GRANDCHILD).await.unwrap(), ROOT);
    }

    #[tokio::test]
    async fn a_lease_stored_after_the_birth_record_went_does_not_keep_the_family_secret() {
        use crate::lineage::{fork_fence::{FenceLease, FenceLeaseState}, spend};
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        write_birth(&store, ROOT, ROOT).await.unwrap();
        write_birth(&store, CHILD, ROOT).await.unwrap();
        let secrets = secrets(Arc::clone(&store)).await;
        secret(&secrets, ROOT).await.unwrap();
        let state = FenceLeaseState::Opening { sent_through: rtdb_value::coord::Lsn(0) };
        let lease = FenceLease { epoch: 1, seq: 1, state };
        lease.write(&store, ROOT, CHILD, None).await.unwrap().unwrap();

        assert!(spend(&store, CHILD).await.unwrap());
        forget_birth(&store, CHILD).await.unwrap();
        assert!(FenceLease::read(&store, ROOT, CHILD).await.unwrap().is_none());
        lease.write(&store, ROOT, CHILD, None).await.unwrap().unwrap();

        let root = rtdb_value::coord::DatabaseId::from_uuid(ROOT);
        let condemned = CondemnedFamily::decide(root, rtdb_reclaim::FamilyEvidence::FoundedHere).unwrap();
        secrets.destroy_last_member(condemned).await.unwrap();
        assert!(secrets.database_destroyed(ROOT).await.unwrap());
        assert!(FenceLease::read(&store, ROOT, CHILD).await.unwrap().is_none());
    }

    #[test]
    fn a_birth_record_has_one_form_and_every_other_is_refused() {
        let founder = ROOT.as_bytes();
        assert_eq!(FamilyBirth::Member(ROOT).encode(), [&[0_u8][..], founder].concat());
        assert_eq!(FamilyBirth::Root(ROOT).encode(), [&[1_u8][..], founder].concat());
        assert!(matches!(FamilyBirth::decode(&FamilyBirth::Member(ROOT).encode()), Some(FamilyBirth::Member(read)) if read == ROOT));
        assert!(matches!(FamilyBirth::decode(&FamilyBirth::Root(ROOT).encode()), Some(FamilyBirth::Root(read)) if read == ROOT));
        for body in [vec![], [&[2_u8][..], founder].concat(), [&[1_u8][..], &founder[1..]].concat(), [&[1_u8][..], founder, &[0]].concat()] {
            assert!(FamilyBirth::decode(&body).is_none(), "{body:?}");
        }
    }

    #[tokio::test]
    async fn a_birth_record_without_its_root_role_is_refused() {
        let store = rtdb_unit_store::memory::units();
        record(CHILD).unwrap().write(&store, bytes::Bytes::copy_from_slice(ROOT.as_bytes())).await.unwrap();
        assert_eq!(lineage_of(&store, CHILD).await.unwrap_err().code, crate::errors::BIRTH_RECORD_FORMAT);
        record(OTHER).unwrap().write(&store, framed(2, ROOT.as_bytes())).await.unwrap();
        assert_eq!(lineage_of(&store, OTHER).await.unwrap_err().code, crate::errors::BIRTH_RECORD_FORMAT);
    }

    #[tokio::test]
    async fn an_evicted_founder_is_recovered_from_birth_records() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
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
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        write_birth(store.as_ref(), ROOT, ROOT).await.unwrap();
        write_birth(store.as_ref(), OTHER, OTHER).await.unwrap();
        let secrets = secrets(store).await;
        assert_ne!(secret(&secrets, OTHER).await.unwrap(), secret(&secrets, ROOT).await.unwrap());
        assert_ne!(iid(&secrets, OTHER).await, iid(&secrets, ROOT).await);
    }

    #[tokio::test]
    async fn a_database_without_a_birth_record_refuses() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        assert_eq!(write_birth(store.as_ref(), CHILD, ROOT).await.unwrap_err().code.name, "rtdb/lineage-unresolved");
        let secrets = secrets(store).await;
        for database in [OTHER, CHILD] {
            assert_eq!(secret(&secrets, database).await.unwrap_err().code.name, "rtdb/lineage-unresolved");
        }
    }

    /// An import records its birth before it adopts the key. What opens the member in between must not make a key of its own,
    /// which the adoption would then refuse for good.
    #[tokio::test]
    async fn an_imported_family_never_makes_a_key_of_its_own() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let secrets = secrets(Arc::clone(&store)).await;
        inherit_birth(store.as_ref(), CHILD, ROOT, &lost_from("east", 1, 17)).await.unwrap();
        assert!(secret(&secrets, CHILD).await.is_err());
        assert!(!secrets.holds(ROOT).await.unwrap());
        secrets.adopt(&rtdb_keys::keyrings::LineageKey::new(ROOT, Key32::new([6; 32]))).await.unwrap();
        secret(&secrets, CHILD).await.unwrap();
    }

    fn lost_from(region: &str, loss: u128, since: i64) -> ReplacedRegions {
        let lost = ReplacedRegion::new(&format!("{region}-cell"), Uuid::from_u128(loss), region, Timestamp(since), Timestamp(since)).unwrap();
        ReplacedRegions::default().followed_by(lost).unwrap()
    }

    #[tokio::test]
    async fn a_founded_database_derives_its_own_secret_and_refuses_another_family() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let secrets = secrets(Arc::clone(&store)).await;
        assert_eq!(secret(&secrets, OTHER).await.unwrap_err().code.name, "rtdb/lineage-unresolved");
        secrets.found(OTHER).await.unwrap();
        secrets.found(OTHER).await.unwrap();
        write_birth(store.as_ref(), ROOT, ROOT).await.unwrap();
        assert_ne!(secret(&secrets, OTHER).await.unwrap(), secret(&secrets, ROOT).await.unwrap());
        write_birth(store.as_ref(), CHILD, ROOT).await.unwrap();
        assert_eq!(secrets.found(CHILD).await.unwrap_err().code.name, "rtdb/birth-record");
    }

    #[tokio::test]
    async fn a_replacement_inherits_a_family_founded_elsewhere_and_roots_it_here() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let east = lost_from("east", 1, 17);
        assert!(inherit_birth(store.as_ref(), CHILD, ROOT, &ReplacedRegions::default()).await.is_err());
        assert_eq!(rejoin_birth(store.as_ref(), CHILD, ROOT).await.unwrap_err().code.name, "rtdb/birth-record",
            "no birth of an imported family precedes the record of its region");
        assert!(!has_birth(store.as_ref(), CHILD).await.unwrap());
        inherit_birth(store.as_ref(), CHILD, ROOT, &east).await.unwrap();
        inherit_birth(store.as_ref(), CHILD, ROOT, &east).await.unwrap();
        rejoin_birth(store.as_ref(), CHILD, ROOT).await.unwrap();
        write_birth(store.as_ref(), GRANDCHILD, CHILD).await.unwrap();
        assert_eq!(lineage_of(store.as_ref(), GRANDCHILD).await.unwrap(), ROOT);
        assert_eq!(family_root(store.as_ref(), CHILD).await.unwrap(), Some(ROOT));
        assert_eq!(family_root(store.as_ref(), GRANDCHILD).await.unwrap(), None);
        assert_eq!(inherit_birth(store.as_ref(), CHILD, OTHER, &east).await.unwrap_err().code.name, "rtdb/birth-record");
        assert_eq!(inherit_birth(store.as_ref(), ROOT, ROOT, &east).await.unwrap_err().code.name, "rtdb/birth-record");

        write_birth(store.as_ref(), OTHER, OTHER).await.unwrap();
        assert!(replaced_regions(store.as_ref(), OTHER).await.unwrap().is_empty(), "a refused import marks no family");
        assert_eq!(family_root(store.as_ref(), OTHER).await.unwrap(), Some(OTHER));
        assert_eq!(inherit_birth(store.as_ref(), Uuid::from_u128(5), OTHER, &east).await.unwrap_err().code.name, "rtdb/birth-record",
            "a family born here is joined by a fork, never inherited");
    }

    #[tokio::test]
    async fn every_member_of_an_imported_family_names_the_region_it_was_taken_from() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let store = store.as_ref();
        let sibling = Uuid::from_u128(5);
                inherit_birth(store, CHILD, ROOT, &lost_from("east", 1, 17)).await.unwrap();
        write_birth(store, GRANDCHILD, CHILD).await.unwrap();
        inherit_birth(store, sibling, ROOT, &lost_from("east", 1, 19)).await.unwrap();
        for member in [CHILD, GRANDCHILD, sibling] {
            assert_eq!(replaced_regions(store, member).await.unwrap(), lost_from("east", 1, 17));
        }
        assert_eq!(crate::lineage::descendants(store, ROOT).await.unwrap(), [CHILD, sibling], "each import is listed under the founder");
        assert_eq!(inherit_birth(store, Uuid::from_u128(6), ROOT, &lost_from("west", 2, 17)).await.unwrap_err().code.name, "rtdb/birth-record");

        write_birth(store, OTHER, OTHER).await.unwrap();
        assert!(replaced_regions(store, OTHER).await.unwrap().is_empty());
        rtdb_unit_store::passthrough::delete_missing_ok(store, replaced_record(ROOT).unwrap().key()).await.unwrap();
        assert_eq!(replaced_regions(store, CHILD).await.unwrap_err().code.name, "rtdb/birth-record",
            "a replacement whose region is not recorded never reads as a local family");
    }

    /// A statement covers the one loss it names, for a family that was imported from it, and the first one stands.
    #[tokio::test]
    async fn a_destruction_is_recorded_for_a_loss_of_the_family_and_covers_no_other() {
        struct SignsAsOne;

        #[async_trait::async_trait]
        impl ControlStatements for SignsAsOne {
            fn cell(&self) -> &str { "here" }
            async fn verify(&self, statement: &SignedDestroyedRegion) -> Result<()> {
                if statement.signature == [1] { Ok(()) } else { Err(unnamed_region(CHILD)) }
            }
        }

        let bare = rtdb_unit_store::memory::units();
        let store = bare.clone().with_statement_roots(Arc::new(SignsAsOne));
        let east = lost_from("east", 1, 17);
        let both = east.followed_by(ReplacedRegion::new("west-cell", Uuid::from_u128(2), "west", Timestamp(30), Timestamp(30)).unwrap()).unwrap();
        inherit_birth(&store, CHILD, ROOT, &both).await.unwrap();
        write_birth(&store, OTHER, OTHER).await.unwrap();
        let statement = |cell: &str, loss: u128, text: &str| SignedDestroyedRegion {
            destroyed: DestroyedRegion {
                source_cell: cell.into(), loss: Uuid::from_u128(loss), replacement_cell: "here".into(), statement: text.into(),
                holds: RegionHoldDecision::NoneStands { readings: [3; 32], read_at: Timestamp(18) }, carried_from: None,
            },
            signature: vec![1],
            control: CertifiedControl { trust_revision: std::num::NonZeroU64::MIN, certificate_chain: Vec::new(), spki: Vec::new() },
        };
        for (database, cell, loss) in [(CHILD, "east-cell", 2), (CHILD, "west-cell", 1), (CHILD, "north-cell", 3), (OTHER, "east-cell", 1)] {
            assert_eq!(record_region_destruction(&store, database, statement(cell, loss, "gone"), Timestamp(40)).await.unwrap_err().code,
                crate::errors::LOST_REGION_UNKNOWN);
        }
        let forged = SignedDestroyedRegion { signature: vec![2], ..statement("east-cell", 1, "gone") };
        assert!(record_region_destruction(&store, CHILD, forged, Timestamp(40)).await.is_err());
        assert!(record_region_destruction(&bare, CHILD, statement("east-cell", 1, "gone"), Timestamp(40)).await.is_err());
        let mut early = statement("east-cell", 1, "gone");
        early.destroyed.holds = RegionHoldDecision::NoneStands { readings: [3; 32], read_at: Timestamp(17) };
        assert!(record_region_destruction(&store, CHILD, early, Timestamp(40)).await.is_err(), "the holds were read at the certified cut");
        let first = record_region_destruction(&store, CHILD, statement("east-cell", 1, "gone"), Timestamp(40)).await.unwrap();
        assert_eq!(record_region_destruction(&store, CHILD, statement("east-cell", 1, "again"), Timestamp(50)).await.unwrap(), first);
        let destroyed = async |lost: &ReplacedRegion| {
            region_destruction(&store, lost).await.unwrap().map(CheckedRegionDestruction::into_record)
        };
        let regions: Vec<_> = both.iter().collect();
        assert_eq!(destroyed(regions[0]).await, Some(first));
        assert_eq!(destroyed(regions[1]).await, None, "the later region still holds its copies");
        assert!(region_destruction(&bare, regions[0]).await.is_err(), "a node that cannot check the signature ends no wait");
    }

    #[tokio::test]
    async fn a_database_is_born_into_one_family() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        write_birth(store.as_ref(), ROOT, ROOT).await.unwrap();
        write_birth(store.as_ref(), CHILD, ROOT).await.unwrap();
        write_birth(store.as_ref(), CHILD, ROOT).await.unwrap();
        assert_eq!(write_birth(store.as_ref(), CHILD, CHILD).await.unwrap_err().code.name, "rtdb/birth-record");
    }
}
