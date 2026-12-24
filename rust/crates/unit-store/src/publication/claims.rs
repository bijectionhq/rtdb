//! Immutable upload claims and their canonical names.

use bytes::Bytes;
use rtdb_blob::{ObjectKey, error::{Error, Result}};
use rtdb_keys::names::{KeyringId, LineageId};
use rtdb_store::ObjectRead;
use rtdb_value::{coord::{Version, WriterEpoch}, decimal20, error::Anomaly, ordered_hex::{Hex16, hex_bytes as hex, parse_hex_bytes, parse_simple_uuid, parse_u64_hex16}};
use uuid::Uuid;

use crate::{collection_kind::CollectionKind, unit_name::exclusive_database, unit_store::UnitStore};

/// What holds an uploaded object against collection while no current root reaches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Claimant {
    /// A database writer epoch (or a worker acting under it). `projected` is the version of the database the object's
    /// content was taken from: every erase its history orders at or below that version is already out of it. Zero where
    /// the uploader names no version, which proves nothing. `expires` is an optional keeper-witnessed attempt lease
    /// deadline (Unix microseconds; `0` = unleased / fork genesis).
    WriterEpoch { epoch: WriterEpoch, projected: Version, expires: u64 },
    /// A published object or census snapshot named by a log record beyond the newest root. `projected` is `0` before
    /// commit (a fenced writer's record position proves nothing of its content) and the committed version once a
    /// census snapshot's record has landed.
    LogTail { position: u64, projected: Version },
    /// A rewrite/compaction job upload before publication.
    Rewrite(Uuid),
    /// An erase job's successor/patch upload until its keyring swap names it or its keeper-witnessed
    /// attempt lease (`expires`, Unix microseconds; `0` for an unleased progress mark) lapses.
    EraseJob { issuer: Uuid, position: u64, expires: u64 },
}

impl Claimant {
    /// Whether the end of the claiming database ends this claimant too. An erase job of an ended database goes on, because its
    /// relatives still need what it stores.
    fn ends_with_its_database(self) -> bool { !matches!(self, Self::EraseJob { .. }) }

    fn encode_segment(self) -> String {
        match self {
            Self::WriterEpoch { epoch, projected, expires } => format!("epoch.{:020}.{:020}.{expires:020}", epoch.0, projected.0),
            Self::LogTail { position, projected } => format!("log-tail.{position:020}.{:020}", projected.0),
            Self::Rewrite(job) => format!("rewrite.{}", job.simple()),
            Self::EraseJob { issuer, position, expires } => {
                format!("erase-job.{}.{}.{expires:020}", issuer.simple(), Hex16(position))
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
                epoch: WriterEpoch(decimal20::parse(epoch.as_bytes())?),
                projected: Version(decimal20::parse(projected.as_bytes())?),
                expires: decimal20::parse(expires.as_bytes())?,
            });
        }
        if let Some(rest) = text.strip_prefix("log-tail.") {
            let (position, projected) = rest.split_once('.')?;
            return Some(Self::LogTail {
                position: decimal20::parse(position.as_bytes())?,
                projected: Version(decimal20::parse(projected.as_bytes())?),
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
                expires: decimal20::parse(expires.as_bytes())?,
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
    Some(Some(KeyringId {
        lineage: LineageId(parse_hex_bytes(lineage)?),
        keyring: parse_hex_bytes(keyring)?,
    }))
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
#[derive(Clone, Debug)]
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
        CollectionKind::Claim.of(database)?.object(format!("{}/{}/{object}", claimant.encode_segment(), encode_ring(ring)))
    }

    pub fn parse(key: &ObjectKey) -> Result<Self> {
        let invalid = || Error::InvalidKey(key.to_string());
        let Some((CollectionKind::Claim, database, Some(name))) = CollectionKind::read(key) else { return Err(invalid()) };
        let mut parts = name.splitn(3, '/');
        let (Some(claimant), Some(ring), Some(object)) = (parts.next(), parts.next(), parts.next()) else { return Err(invalid()) };
        let claimant = Claimant::parse_segment(claimant).ok_or_else(invalid)?;
        let ring = parse_ring(ring).ok_or_else(invalid)?;
        let object = ObjectKey::new(object)?;
        if exclusive_database(&object).is_some_and(|owner| owner != database) { return Err(invalid()); }
        Ok(Self { database, claimant, ring, object })
    }

    /// Claims the object. The disposal of a database first closes its claims and then lists them, and this writes the claim
    /// first and then reads whether they are closed. So a claim that gets a ticket is in every list that the disposal reads,
    /// and a writer that comes later is refused before it stores a byte.
    /// Lean `RTDB.Reclaim.Provider.Fork.an_admitted_claim_is_in_every_later_list`.
    ///
    /// A refused claim stays: a former claim of the same name can protect an object that is stored.
    pub async fn publish(self, store: &UnitStore) -> Result<Claimed> {
        let claim_key = Self::encode(self.database, self.claimant, self.ring, &self.object)?;
        store.require_open_name(&self.object).await?;
        store.put(&claim_key, Bytes::from_static(&[1])).await?;
        if self.claimant.ends_with_its_database() { require_open_claims(store, self.database).await?; }
        store.admit_object(&self.object).await?;
        Ok(Claimed { object: self.object, claim_key })
    }
}

/// Refuses every later claim of a writer of `database`, for ever. The caller has decided that the database goes, and reads its
/// claims once more after this. A refused writer can hold the only copy of commits of a lost log, so the owner of the loss
/// records decides when a lost database closes its claims.
pub async fn close_claims(store: &UnitStore, database: Uuid) -> Result<()> {
    store.put(&CollectionKind::ClaimsClosed.of(database)?.into_key(), Bytes::from_static(&[1])).await
}

/// Refuses where the claims of `database` are closed. A caller has written its own claim before it asks.
pub async fn require_open_claims(store: &UnitStore, database: Uuid) -> Result<()> {
    match store.read_object(&CollectionKind::ClaimsClosed.of(database)?.into_key(), ObjectRead::Fresh).await {
        Err(Error::MissingObject(_)) => Ok(()),
        Ok(_) => Err(Anomaly::from_code(crate::errors::CLAIMS_CLOSED,
            format!("The database {database} is being disposed of, so nothing more is stored for it")).into()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn closed_claims_refuse_every_writer_of_that_database_and_no_erase_job() {
        let store = crate::memory::units();
        let (closed, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let object = ObjectKey::new("~objects/ab/0000000000000002").unwrap();
        let writers = [
            Claimant::WriterEpoch { epoch: WriterEpoch(1), projected: Version(0), expires: 0 },
            Claimant::LogTail { position: 3, projected: Version(0) },
            Claimant::Rewrite(Uuid::from_u128(4)),
        ];
        let job = Claimant::EraseJob { issuer: closed, position: 5, expires: 0 };
        let claim = async |database, claimant| ClaimName { database, claimant, ring: None, object: object.clone() }.publish(&store).await;
        for writer in writers { claim(closed, writer).await.unwrap(); }

        for _ in 0..2 { close_claims(&store, closed).await.unwrap(); }
        for writer in writers {
            let refused = claim(closed, writer).await.unwrap_err();
            assert_eq!(Anomaly::from(refused).code, crate::errors::CLAIMS_CLOSED, "{writer:?}");
            claim(other, writer).await.unwrap();
        }
        claim(closed, job).await.unwrap();
    }
}
