//! Immutable upload claims and their canonical names.

#[path = "claims_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod claims_step;

use bytes::Bytes;
use rtdb_unit_contract::{ObjectKey, error::{Error, Result}};
use rtdb_keys::names::{KeyringId, LineageId};
use rtdb_storage_encoding::coord::{Version, WriterEpoch};
use {rtdb_scalar::decimal20, rtdb_storage_encoding::ordered_hex::{Hex16, hex_bytes as hex, parse_hex_bytes, parse_simple_uuid, parse_u64_hex16}};
use uuid::Uuid;

use rtdb_unit_contract::{collection_kind::CollectionKind, writer_kind::WriterKind, unit_name::exclusive_database};
use crate::{ending, unit_store::UnitStore};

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
    /// The kind of writer that claims, which says when a disposal of the claiming database ends it.
    fn kind(self) -> WriterKind {
        match self {
            Self::WriterEpoch { .. } => WriterKind::Epoch,
            Self::LogTail { .. } => WriterKind::LogTail,
            Self::Rewrite(_) => WriterKind::Rewrite,
            Self::EraseJob { .. } => WriterKind::EraseJob,
        }
    }

    fn encode_segment(self) -> String {
        match self {
            Self::WriterEpoch { epoch, projected, expires } => format!("{}.{:020}.{:020}.{expires:020}", claims_step::epoch_tag(), epoch.0, projected.0),
            Self::LogTail { position, projected } => format!("{}.{position:020}.{:020}", claims_step::tail_tag(), projected.0),
            Self::Rewrite(job) => format!("{}.{}", claims_step::rewrite_tag(), job.simple()),
            Self::EraseJob { issuer, position, expires } => {
                format!("{}.{}.{}.{expires:020}", claims_step::erase_tag(), issuer.simple(), Hex16(position))
            }
        }
    }

    fn parse_epoch(rest: &str) -> Option<Self> {
        let (epoch, projected, expires) = three_parts(rest, '.')?;
        let (epoch, projected, expires) = claims_step::claim_fields(
            decimal20::parse(epoch.as_bytes()), decimal20::parse(projected.as_bytes()), decimal20::parse(expires.as_bytes()),
        )?;
        Some(Self::WriterEpoch { epoch: WriterEpoch(epoch), projected: Version(projected), expires })
    }

    fn parse_segment(text: &str) -> Option<Self> {
        use claims_step::Segment;
        let (tag, rest) = text.split_once('.')?;
        match claims_step::segment(tag)? {
            Segment::Epoch => Self::parse_epoch(rest),
            Segment::Tail => {
                let (position, projected) = rest.split_once('.')?;
                let position = decimal20::parse(position.as_bytes())?;
                let projected = Version(decimal20::parse(projected.as_bytes())?);
                Some(Self::LogTail { position, projected })
            }
            Segment::Rewrite => parse_simple_uuid(rest).map(Self::Rewrite),
            Segment::Erase => {
                let (issuer, position, expires) = three_parts(rest, '.')?;
                let (issuer, position, expires) = claims_step::claim_fields(
                    parse_simple_uuid(issuer), parse_u64_hex16(position), decimal20::parse(expires.as_bytes()),
                )?;
                Some(Self::EraseJob { issuer, position, expires })
            }
        }
    }
}

fn three_parts(text: &str, separator: char) -> Option<(&str, &str, &str)> {
    let mut parts = text.splitn(3, separator);
    Some((parts.next()?, parts.next()?, parts.next()?))
}

fn allowed(object: &ObjectKey, database: Uuid) -> bool {
    claims_step::owner_allows(exclusive_database(object).map(|id| id.as_u128()), database.as_u128())
}

fn encode_ring(ring: Option<KeyringId>) -> String {
    ring.map_or_else(
        || claims_step::unsealed_tag().to_owned(),
        |ring| format!("{}.{}", hex(&ring.lineage.0), hex(&ring.keyring)),
    )
}

fn parse_ring(text: &str) -> Option<Option<KeyringId>> {
    if claims_step::same_tag(text, claims_step::unsealed_tag()) {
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
        if !allowed(object, database) {
            return Err(Error::InvalidKey(object.to_string()));
        }
        CollectionKind::Claim.of(database)?.object(format!("{}/{}/{object}", claimant.encode_segment(), encode_ring(ring)))
    }

    /// The name of this claim's record.
    pub(super) fn key(&self) -> Result<ObjectKey> { Self::encode(self.database, self.claimant, self.ring, &self.object) }

    pub fn parse(key: &ObjectKey) -> Result<Self> {
        let invalid = || Error::InvalidKey(key.to_string());
        let Some((CollectionKind::Claim, database, Some(name))) = CollectionKind::read(key) else { return Err(invalid()) };
        let (claimant, ring, object) = three_parts(name, '/').ok_or_else(invalid)?;
        let claimant = Claimant::parse_segment(claimant).ok_or_else(invalid)?;
        let ring = parse_ring(ring).ok_or_else(invalid)?;
        let object = ObjectKey::new(object)?;
        if !allowed(&object, database) { return Err(invalid()); }
        Ok(Self { database, claimant, ring, object })
    }

    /// Claims the object, and asks then for the mark that ends this kind of writer ([`ending`]). So a claim that gets a
    /// ticket is in every list that the disposal reads after the mark, and a writer that comes later is refused before it
    /// stores a byte. Lean `RTDB.Reclaim.Provider.Fork.an_admitted_claim_is_in_every_later_list`.
    ///
    /// A refused claim stays: a former claim of the same name can protect an object that is stored.
    pub async fn publish(self, store: &UnitStore) -> Result<Claimed> {
        let claim_key = self.key()?;
        store.require_open_name(&self.object).await?;
        store.put(&claim_key, Bytes::from_static(&[1])).await?;
        ending::require_open(store, self.database, self.claimant.kind()).await?;
        store.admit_object(&self.object).await?;
        Ok(Claimed { object: self.object, claim_key })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::Anomaly;

    use super::*;
    use rtdb_unit_contract::writer_kind::EndMark;
    use crate::ending::close;

    #[tokio::test]
    async fn closed_claims_refuse_every_writer_of_that_database_and_its_erase_jobs_only_by_their_own_mark() {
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

        for _ in 0..2 { close(&store, closed, EndMark::Writers).await.unwrap(); }
        for writer in writers {
            let refused = claim(closed, writer).await.unwrap_err();
            assert_eq!(Anomaly::from(refused).code, rtdb_unit_contract::errors::CLAIMS_CLOSED, "{writer:?}");
            claim(other, writer).await.unwrap();
        }
        claim(closed, job).await.unwrap();

        close(&store, closed, EndMark::Erases).await.unwrap();
        let refused = claim(closed, job).await.unwrap_err();
        assert_eq!(Anomaly::from(refused).code, rtdb_unit_contract::errors::CLAIMS_CLOSED);
        claim(other, job).await.unwrap();
    }
}
