//! The kept evidence for adapter cuts and restore retries under one disposal prefix.

use rtdb_unit_contract::scoped_path::ScopedObjectPath;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_log::{CommittedPacket, RtdbLog, StorageRefusal};
use rtdb_frame_evidence::{frame_header::RestoredRecordOpening, stored_frame::StoredFrame};
use rtdb_storage_encoding::{coord::{Lsn, Version}, format_tag};
use rtdb_value::{codec::{image, read_image}, error::{Anomaly, Result}};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod address;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

const RESTORE_VERSION: &[u8] = format_tag::named(b"rtdb/restore-version/v1\0");
const RESTORE_OPENING: &[u8] = format_tag::named(b"rtdb/restore-opening/v2\0");

/// What a damaged pack, index or restore opening is refused with.
pub(crate) fn malformed() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::CUT_EVIDENCE, "The kept evidence of the log does not read back")
}

/// Everything `database` keeps here, which its disposal sweeps.
pub fn prefix(domain: &str, database: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::new(format!("data/{domain}/adapter-seals"), database)?)
}

/// Whether the database keeps this object's evidence independently of its current root.
pub fn owns(domain: &str, database: Uuid, key: &ObjectKey) -> bool {
    prefix(domain, database).is_ok_and(|owned| owned.name(key.as_str()).is_some())
}

fn restore_key(domain: &str, database: Uuid, retry: &[u8; 32]) -> Result<ObjectKey> {
    Ok(prefix(domain, database)?.object(format!("restores/{}", crate::key_segment::hex(retry)))?)
}

pub async fn restore(store: &UnitStore, domain: &str, database: Uuid, retry: &[u8; 32]) -> Result<Option<Bytes>> {
    read(store, &restore_key(domain, database, retry)?).await
}

pub async fn record_restore(store: &UnitStore, domain: &str, database: Uuid, retry: &[u8; 32], receipt: Bytes) -> Result<()> {
    keep(store, restore_key(domain, database, retry)?, receipt).await
}

fn restore_opening_key(domain: &str, database: Uuid, at: Lsn) -> Result<ObjectKey> {
    Ok(prefix(domain, database)?.object(format!("restore-openings/{:020}", at.0))?)
}

fn restore_version_key(domain: &str, database: Uuid, version: Version) -> Result<ObjectKey> {
    Ok(prefix(domain, database)?.object(format!("restore-versions/{:020}", version.0))?)
}

/// The keyless evidence of one restore: the packet that committed its marker, and the opening of what the marker's header
/// commits to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptRestore {
    pub packet: CommittedPacket,
    pub opening: RestoredRecordOpening,
}

impl KeptRestore {
    pub fn marker_position(&self) -> Lsn { self.opening.fields.marker_position }
    pub fn marker_version(&self) -> Version { self.opening.fields.marker_version }

    /// The log proves the packet, and the marker's own header has to commit to this opening at this cut.
    pub fn verify(&self, log: &dyn RtdbLog, database: Uuid) -> Result<()> {
        let at = address::publication_slot(database.as_u128(), self.packet.database().uuid().as_u128(), &self.opening.fields)
            .map(Lsn).ok_or_else(malformed)?;
        self.packet.verify(log).map_err(StorageRefusal::anomaly)?;
        let marker = self.packet.frame(at).ok_or_else(malformed)?;
        let digest = StoredFrame::decode(&marker.body)?.opening.header.restore_digest()?.ok_or_else(malformed)?;
        if !address::at_version(marker.cut.version(), &self.opening.fields) || !self.opening.verifies_digest(digest)? { return Err(malformed()); }
        Ok(())
    }

    fn encode(&self) -> Result<Bytes> {
        let opening = self.opening.encode()?;
        let length = address::opening_length(opening.len()).ok_or_else(malformed)?;
        let packet = self.packet.encode().map_err(|_| malformed())?;
        Ok([RESTORE_OPENING, &length.to_be_bytes(), &opening, &packet].concat().into())
    }

    fn decode(bytes: &Bytes) -> Result<Self> {
        let rest = format_tag::body(RESTORE_OPENING, bytes).ok_or_else(malformed)?;
        let (length, rest) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
        let length = usize::try_from(u32::from_be_bytes(*length)).map_err(|_| malformed())?;
        let (opening, packet) = rest.split_at_checked(length).ok_or_else(malformed)?;
        Ok(Self {
            packet: CommittedPacket::decode(bytes.slice_ref(packet)).map_err(|_| malformed())?,
            opening: RestoredRecordOpening::decode(opening)?,
        })
    }
}

/// Resolves a version through the retained restore index and checks the evidence at the resulting position.
pub async fn restore_marker(
    store: &UnitStore, domain: &str, database: Uuid, version: Version, log: &dyn RtdbLog,
) -> Result<Option<KeptRestore>> {
    let Some(pointer) = read(store, &restore_version_key(domain, database, version)?).await? else { return Ok(None); };
    let pointer = format_tag::body(RESTORE_VERSION, &pointer).ok_or_else(malformed)?;
    let stored::RestorePointer { at } = read_image(pointer).map_err(|_| malformed())?;
    let restore = restore_opening(store, domain, database, Lsn(at), log).await?.ok_or_else(malformed)?;
    if !address::at_version(version, &restore.opening.fields) { return Err(malformed()); }
    Ok(Some(restore))
}

/// The restore evidence kept for the record at `at`. It is written before its version resolves to it.
pub async fn restore_opening(
    store: &UnitStore, domain: &str, database: Uuid, at: Lsn, log: &dyn RtdbLog,
) -> Result<Option<KeptRestore>> {
    let Some(bytes) = read(store, &restore_opening_key(domain, database, at)?).await? else { return Ok(None); };
    let restore = KeptRestore::decode(&bytes)?;
    restore.verify(log, database)?;
    if !address::at_position(true, at, &restore.opening.fields) { return Err(malformed()); }
    Ok(Some(restore))
}

/// Keeps `restore`, or answers the evidence another writer already kept for the same record. The log can prove the same
/// commit in more than one way, and the head must hold the evidence that the index resolves to.
pub async fn keep_restore_opening(
    sealing: &UnitStore, domain: &str, database: Uuid, restore: KeptRestore, log: &dyn RtdbLog,
) -> Result<KeptRestore> {
    restore.verify(log, database)?;
    let at = address::publication_slot(database.as_u128(), restore.packet.database().uuid().as_u128(), &restore.opening.fields)
        .map(Lsn).ok_or_else(malformed)?;
    let name = rtdb_unit_contract::unit_name::UnitName::new(restore_opening_key(domain, database, at)?)?;
    let restore = match sealing.put_unit(&name, &rtdb_storage_encoding::page_layout::FIXED, restore.encode()?).await {
        Ok(_) => restore,
        Err(rtdb_unit_contract::error::Error::ConflictingObject(_)) => {
            restore_opening(sealing, domain, database, at, log).await?
                .filter(|kept| kept.opening == restore.opening).ok_or_else(malformed)?
        }
        Err(error) => return Err(error.into()),
    };
    let pointer = [RESTORE_VERSION, &image(&stored::RestorePointer { at: at.0 })].concat().into();
    keep(sealing, restore_version_key(domain, database, restore.marker_version())?, pointer).await?;
    Ok(restore)
}

pub(super) async fn keep(sealing: &UnitStore, key: ObjectKey, bytes: Bytes) -> Result<()> {
    let name = rtdb_unit_contract::unit_name::UnitName::new(key)?;
    sealing.put_unit(&name, &rtdb_storage_encoding::page_layout::FIXED, bytes).await?;
    Ok(())
}

async fn read(store: &UnitStore, key: &ObjectKey) -> Result<Option<Bytes>> {
    match store.read_object(key, ObjectRead::Whole).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_unit_contract::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}
