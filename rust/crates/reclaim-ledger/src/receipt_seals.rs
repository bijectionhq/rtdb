//! The kept evidence for adapter cuts and restore retries under one disposal prefix.

use rtdb_unit_store::{scoped_path::ScopedObjectPath, unit_store::UnitStore};
use rtdb_store::ObjectRead;
use bytes::Bytes;
use logkeeper_contract::Replication;
use rtdb_blob::key::ObjectKey;
use rtdb_log::sealed_frame::{Lsn, SealedRestore};
use rtdb_history::frame_facts::FrameFacts;
use rtdb_value::{codec::{image, read_image}, coord::Version, error::Result, format_tag};
use uuid::Uuid;

mod stored;

const RESTORE_VERSION: &[u8] = format_tag::named(b"rtdb/restore-version/v1\0");

/// Everything `database` keeps here, which its disposal sweeps.
pub fn prefix(domain: &str, database: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::directory(database, directory(domain, database))?)
}

pub(crate) fn directory(domain: &str, database: Uuid) -> String {
    format!("data/{domain}/adapter-seals/{}", database.simple())
}

/// Whether the database keeps this object's evidence independently of its current root.
pub fn owns(domain: &str, database: Uuid, key: &ObjectKey) -> bool {
    key.as_str().strip_prefix(&directory(domain, database)).is_some_and(|tail| tail.starts_with('/'))
}

fn restore_key(domain: &str, database: Uuid, retry: &[u8; 32]) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/restores/{}", directory(domain, database), crate::collection::hex(retry)))?)
}

pub async fn restore(store: &UnitStore, domain: &str, database: Uuid, retry: &[u8; 32]) -> Result<Option<Bytes>> {
    read(store, &restore_key(domain, database, retry)?).await
}

pub async fn record_restore(store: &UnitStore, domain: &str, database: Uuid, retry: &[u8; 32], receipt: Bytes) -> Result<()> {
    keep(store, restore_key(domain, database, retry)?, receipt).await
}

fn restore_opening_key(domain: &str, database: Uuid, at: Lsn) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/restore-openings/{:020}", directory(domain, database), at.0))?)
}

fn restore_version_key(domain: &str, database: Uuid, version: Version) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/restore-versions/{:020}", directory(domain, database), version.0))?)
}

/// Resolves a version through the retained restore index and checks the signed opening at the resulting LSN.
pub async fn restore_marker(
    store: &UnitStore, domain: &str, db: &logkeeper_contract::DbRef, version: Version,
    facts: &dyn FrameFacts,
) -> Result<Option<SealedRestore>> {
    let database = rtdb_log::log_address::database(db);
    let Some(pointer) = read(store, &restore_version_key(domain, database, version)?).await? else { return Ok(None); };
    let pointer = format_tag::body(RESTORE_VERSION, &pointer).ok_or_else(rtdb_log::seal_pack::malformed)?;
    let stored::RestorePointer { at } = read_image(pointer).map_err(|_| rtdb_log::seal_pack::malformed())?;
    let at = Lsn(at);
    let restore = restore_opening(store, domain, db, at, facts, Replication::Standard).await?.ok_or_else(rtdb_log::seal_pack::malformed)?;
    if restore.marker_version() != version { return Err(rtdb_log::seal_pack::malformed()); }
    Ok(Some(restore))
}

/// The restore evidence kept for the record at `at`. It is written before its version resolves to it.
pub async fn restore_opening(
    store: &UnitStore, domain: &str, db: &logkeeper_contract::DbRef, at: Lsn, facts: &dyn FrameFacts,
    replication: Replication,
) -> Result<Option<SealedRestore>> {
    let database = rtdb_log::log_address::database(db);
    let Some(bytes) = read(store, &restore_opening_key(domain, database, at)?).await? else { return Ok(None); };
    let restore = SealedRestore::decode_with_replication(&bytes, facts, replication)?;
    if !restore.sealed.genesis.db.same_database(db) || restore.marker_position() != at {
        return Err(rtdb_log::seal_pack::malformed());
    }
    Ok(Some(restore))
}

pub async fn record_restore_opening(
    sealing: &UnitStore, domain: &str, database: Uuid, restore: &SealedRestore, facts: &dyn FrameFacts,
) -> Result<()> {
    let db = &restore.sealed.genesis.db;
    if database != rtdb_log::log_address::database(db) {
        return Err(rtdb_log::seal_pack::malformed());
    }
    let encoded = restore.encode(facts)?;
    let at = restore.marker_position();
    let version = restore.marker_version();
    keep(sealing, restore_opening_key(domain, database, at)?, encoded.into()).await?;
    keep(sealing, restore_version_key(domain, database, version)?, [RESTORE_VERSION, &image(&stored::RestorePointer { at: at.0 })].concat().into()).await
}

/// Keeps `restore`, or answers the evidence another writer already kept for the same record. A batch signed again at a
/// later commit gives other valid bytes, and the head must hold those the index resolves to.
pub async fn keep_restore_opening(
    sealing: &UnitStore, domain: &str, database: Uuid, restore: SealedRestore, facts: &dyn FrameFacts,
    replication: Replication,
) -> Result<SealedRestore> {
    let (db, at) = (restore.sealed.genesis.db.clone(), restore.marker_position());
    let name = rtdb_unit_store::unit_name::UnitName::new(restore_opening_key(domain, database, at)?)?;
    let restore = match sealing.put_unit(&name, &rtdb_layout::FIXED, restore.encode(facts)?.into()).await {
        Ok(_) => restore,
        Err(rtdb_blob::error::Error::ConflictingObject(_)) => {
            restore_opening(sealing, domain, &db, at, facts, replication).await?
                .ok_or_else(rtdb_log::seal_pack::malformed)?
        }
        Err(error) => return Err(error.into()),
    };
    record_restore_opening(sealing, domain, database, &restore, facts).await?;
    Ok(restore)
}

pub(super) async fn keep(sealing: &UnitStore, key: ObjectKey, bytes: Bytes) -> Result<()> {
    let name = rtdb_unit_store::unit_name::UnitName::new(key)?;
    sealing.put_unit(&name, &rtdb_layout::FIXED, bytes).await?;
    Ok(())
}

async fn read(store: &UnitStore, key: &ObjectKey) -> Result<Option<Bytes>> {
    match store.read_object(key, ObjectRead::Whole).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}
