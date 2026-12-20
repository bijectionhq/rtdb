//! Immutable upload claims and their canonical names.

use bytes::Bytes;
use rtdb_blob::{ObjectKey, error::{Error, Result}};
use rtdb_keys::names::{KeyringId, LineageId};
use rtdb_value::ordered_hex::hex_bytes as hex;
use uuid::Uuid;

use crate::{passthrough::Passthrough, unit_name::exclusive_database, unit_store::UnitStore};

/// What holds an uploaded object against collection while no current root reaches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Claimant {
    /// A database writer epoch (or a worker acting under it). `projected` is the version of the database the object's
    /// content was taken from: every erase its history orders at or below that version is already out of it. Zero where
    /// the uploader names no version, which proves nothing. `expires` is an optional keeper-witnessed attempt lease
    /// deadline (Unix microseconds; `0` = unleased / fork genesis).
    WriterEpoch { epoch: u64, projected: u64, expires: u64 },
    /// A published object or census snapshot named by a log record beyond the newest root. `projected` is `0` before
    /// commit (a fenced writer's record position proves nothing of its content) and the committed version once a
    /// census snapshot's record has landed.
    LogTail { position: u64, projected: u64 },
    /// A rewrite/compaction job upload before publication.
    Rewrite(Uuid),
    /// An erase job's successor/patch upload until its keyring swap names it or its keeper-witnessed
    /// attempt lease (`expires`, Unix microseconds; `0` for an unleased progress mark) lapses.
    EraseJob { issuer: Uuid, position: u64, expires: u64 },
}

impl Claimant {
    fn encode_segment(self) -> String {
        match self {
            Self::WriterEpoch { epoch, projected, expires } => format!("epoch.{epoch:020}.{projected:020}.{expires:020}"),
            Self::LogTail { position, projected } => format!("log-tail.{position:020}.{projected:020}"),
            Self::Rewrite(job) => format!("rewrite.{}", job.simple()),
            Self::EraseJob { issuer, position, expires } => {
                format!("erase-job.{}.{position:016x}.{expires:020}", issuer.simple())
            }
        }
    }

    fn parse_segment(text: &str) -> Option<Self> {
        if let Some(rest) = text.strip_prefix("epoch.") {
            let mut parts = rest.splitn(3, '.');
            let (Some(epoch), Some(projected), Some(expires)) = (parts.next(), parts.next(), parts.next()) else {
                return None;
            };
            return Some(Self::WriterEpoch {
                epoch: parse_u64_dec20(epoch)?,
                projected: parse_u64_dec20(projected)?,
                expires: parse_u64_dec20(expires)?,
            });
        }
        if let Some(rest) = text.strip_prefix("log-tail.") {
            let (position, projected) = rest.split_once('.')?;
            return Some(Self::LogTail {
                position: parse_u64_dec20(position)?,
                projected: parse_u64_dec20(projected)?,
            });
        }
        if let Some(rest) = text.strip_prefix("rewrite.") {
            return parse_simple_uuid(rest).map(Self::Rewrite);
        }
        if let Some(rest) = text.strip_prefix("erase-job.") {
            let mut parts = rest.splitn(3, '.');
            let (Some(issuer), Some(position), Some(expires)) = (parts.next(), parts.next(), parts.next()) else {
                return None;
            };
            return Some(Self::EraseJob {
                issuer: parse_simple_uuid(issuer)?,
                position: parse_u64_hex16(position)?,
                expires: parse_u64_dec20(expires)?,
            });
        }
        None
    }
}

const UNSEALED_RING: &str = "-";

fn encode_ring(ring: Option<KeyringId>) -> String {
    ring.map_or_else(
        || UNSEALED_RING.to_owned(),
        |ring| format!("{}.{}", hex(&ring.lineage.0), hex(&ring.keyring)),
    )
}

fn parse_ring(text: &str) -> Option<Option<KeyringId>> {
    if text == UNSEALED_RING {
        return Some(None);
    }
    let (lineage, keyring) = text.split_once('.')?;
    if lineage.bytes().any(|b| b.is_ascii_uppercase()) || keyring.bytes().any(|b| b.is_ascii_uppercase()) {
        return None;
    }
    Some(Some(KeyringId {
        lineage: LineageId(unhex(lineage)?),
        keyring: unhex(keyring)?,
    }))
}

fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != 2 * N {
        return None;
    }
    let mut bytes = [0u8; N];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(2 * index..2 * index + 2)?, 16).ok()?;
    }
    Some(bytes)
}

fn parse_simple_uuid(text: &str) -> Option<Uuid> {
    if text.len() != 32 || !text.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) {
        return None;
    }
    Uuid::try_parse(text).ok()
}

fn parse_u64_dec20(text: &str) -> Option<u64> {
    if text.len() != 20 || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn parse_u64_hex16(text: &str) -> Option<u64> {
    if text.len() != 16 || !text.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) {
        return None;
    }
    u64::from_str_radix(text, 16).ok()
}

/// Proof ticket returned by the create-only publication claim write.
/// Pass L's sealed put takes this ticket by value so no upload can bypass claiming.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claimed<O = ObjectKey> {
    object: O,
    claim_key: ObjectKey,
}

impl<O> Claimed<O> {
    pub fn object(&self) -> &O {
        &self.object
    }

    pub fn into_object(self) -> O {
        self.object
    }

    pub fn claim_key(&self) -> &ObjectKey {
        &self.claim_key
    }
}

/// The claimant, keyring and protected object encoded in one immutable record name.
pub struct ClaimName {
    pub database: Uuid,
    pub claimant: Claimant,
    pub ring: Option<KeyringId>,
    pub object: ObjectKey,
}

impl ClaimName {
    pub fn encode(database: Uuid, claimant: Claimant, ring: Option<KeyringId>, object: &ObjectKey) -> Result<ObjectKey> {
        if exclusive_database(object).is_some_and(|owner| owner != database) {
            return Err(Error::InvalidKey(object.to_string()));
        }
        Ok(Passthrough::collection(&format!("claims/{}/{}/{}/{}", database.simple(), claimant.encode_segment(), encode_ring(ring), object))?.key().clone())
    }

    pub fn parse(key: &ObjectKey) -> Result<Self> {
        let invalid = || Error::InvalidKey(key.to_string());
        let Some(tail) = key.as_str().strip_prefix("collection/claims/") else { return Err(invalid()) };
        let mut parts = tail.splitn(4, '/');
        let (Some(database), Some(claimant), Some(ring), Some(object)) =
            (parts.next(), parts.next(), parts.next(), parts.next()) else { return Err(invalid()) };
        let database = parse_simple_uuid(database).ok_or_else(invalid)?;
        let claimant = Claimant::parse_segment(claimant).ok_or_else(invalid)?;
        let ring = parse_ring(ring).ok_or_else(invalid)?;
        let object = ObjectKey::new(object)?;
        if exclusive_database(&object).is_some_and(|owner| owner != database) { return Err(invalid()); }
        Ok(Self { database, claimant, ring, object })
    }

    pub async fn publish(self, store: &UnitStore) -> Result<Claimed> {
        let claim_key = Self::encode(self.database, self.claimant, self.ring, &self.object)?;
        store.require_open_name(&self.object).await?;
        store.put(&claim_key, Bytes::from_static(&[1])).await?;
        store.admit_object(&self.object).await?;
        Ok(Claimed { object: self.object, claim_key })
    }
}
