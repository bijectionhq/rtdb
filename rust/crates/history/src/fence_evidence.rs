//! A checkpoint bound to a fence decision or the retirement of an unborn database.

use logkeeper_contract::{Checkpoint, CheckpointEvidence, DbId, EvidenceVerifier, Lsn, RootBasis, UnbornFenceReceipt};

use crate::certificate::Invalid;

/// A discard binds the authenticated placement, child, requested feed and
/// original fork key. No selection or selection digest enters either commitment.
pub fn discard_digests(
    cell: &str, pool: &str, child: [u8; 16], feed_key: &[u8], retry_key: [u8; 32],
) -> ([u8; 32], [u8; 32]) {
    use sha2::{Digest, Sha256};
    let reservation: [u8; 32] = Sha256::new()
        .chain_update(b"rtdb/fork-reservation/v1\0")
        .chain_update(cell.as_bytes())
        .chain_update([0])
        .chain_update(pool.as_bytes())
        .chain_update([0])
        .chain_update(child)
        .chain_update(feed_key)
        .chain_update(retry_key)
        .finalize()
        .into();
    let decision = Sha256::new()
        .chain_update(b"rtdb/fork-discard/v1\0")
        .chain_update(reservation)
        .finalize()
        .into();
    (reservation, decision)
}

/// Open the exact head-slot receipt under the reservation that the caller ordered.
/// The wire names the pool within the cell. The receipt carries its storage domain too.
pub fn verify_unborn(
    bytes: &[u8], cell: &str, pool: &str, child: [u8; 16], feed_key: &[u8],
    reservation: [u8; 32], decision: [u8; 32],
) -> Result<(), Invalid> {
    let fence = UnbornFenceReceipt::decode(bytes).ok_or(Invalid::Malformed)?;
    if fence.bytes() != bytes
        || fence.child.cell.as_str() != cell
        || fence.child.pool.name.as_str() != pool
        || fence.child.db != DbId(u128::from_be_bytes(child))
        || fence.feed_key.as_bytes() != feed_key
        || fence.reservation != reservation
        || fence.decision != decision
    {
        return Err(Invalid::Identity);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FenceClaim {
    pub database: [u8; 16],
    pub writer_epoch: u64,
    pub through: u64,
    pub chain: [u8; 32],
}

/// A canonical checkpoint matching the supplied decision coordinates.
/// This structural binding alone makes no assertion about the signers.
#[derive(Debug)]
pub struct FencedCheckpoint(Checkpoint);

impl FencedCheckpoint {
    pub fn bind(claim: FenceClaim, writer_epoch: u64, bytes: &[u8]) -> Result<Self, Invalid> {
        let checkpoint = Checkpoint::decode(bytes).ok_or(Invalid::Malformed)?;
        if checkpoint.bytes() != bytes
            || claim.writer_epoch == 0
            || writer_epoch != claim.writer_epoch
            || checkpoint.db.db != DbId(u128::from_be_bytes(claim.database))
            || checkpoint.genesis().db != checkpoint.db
            || checkpoint.through != Lsn(claim.through)
            || checkpoint.chain != claim.chain
            || !matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. })
        {
            return Err(Invalid::Seal);
        }
        Ok(Self(checkpoint))
    }

    pub fn into_checkpoint(self) -> Checkpoint {
        self.0
    }
}

/// A bound checkpoint authenticated under the caller's trusted cell identities.
/// Keepers certify the position and chain. RTDB supplies the epoch separately.
#[derive(Debug)]
pub struct VerifiedFence(Checkpoint);

impl VerifiedFence {
    pub fn verify(
        cell: &str, identities: &dyn EvidenceVerifier, claim: FenceClaim, writer_epoch: u64, bytes: &[u8],
    ) -> Result<Self, Invalid> {
        let checkpoint = FencedCheckpoint::bind(claim, writer_epoch, bytes)?.into_checkpoint();
        if checkpoint.db.cell.as_str() != cell {
            return Err(Invalid::Identity);
        }
        checkpoint.verify_evidence(identities).map_err(|_| Invalid::Seal)?;
        Ok(Self(checkpoint))
    }

    pub fn cell(&self) -> &str {
        self.0.db.cell.as_str()
    }

    pub(crate) fn anchor(&self) -> (u128, u64) {
        (self.0.genesis().id().0, self.0.through.0)
    }

    pub fn binds_root(&self, root: &[u8], basis: &[u8], last_masking: u64) -> bool {
        self.0.last_masking == Lsn(last_masking)
            && self.0.names(root)
            && RootBasis::decode(basis).is_some_and(|basis| basis.checkpoint() == Some(&self.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{CellId, DbRef, DomainId, FeedKey, PoolId, PoolName};

    #[test]
    fn unborn_retirement_requires_the_whole_original_reservation() {
        let fence = UnbornFenceReceipt {
            child: DbRef {
                cell: CellId::new("cell").unwrap(),
                pool: PoolId::new(DomainId::new("domain").unwrap(), PoolName::new("pool").unwrap()),
                db: DbId(7),
            },
            feed_key: FeedKey::new(b"reserved".to_vec()).unwrap(),
            reservation: [1; 32],
            decision: [2; 32],
        };
        let bytes = fence.bytes();
        let check = |cell: &str, pool: &str, child: u128, key: &[u8], reservation, decision| {
            verify_unborn(&bytes, cell, pool, child.to_be_bytes(), key, reservation, decision)
        };
        assert!(check("cell", "pool", 7, b"reserved", [1; 32], [2; 32]).is_ok());
        assert!(check("other", "pool", 7, b"reserved", [1; 32], [2; 32]).is_err());
        assert!(check("cell", "other", 7, b"reserved", [1; 32], [2; 32]).is_err());
        assert!(check("cell", "pool", 8, b"reserved", [1; 32], [2; 32]).is_err());
        assert!(check("cell", "pool", 7, b"other", [1; 32], [2; 32]).is_err());
        assert!(check("cell", "pool", 7, b"reserved", [9; 32], [2; 32]).is_err());
        assert!(check("cell", "pool", 7, b"reserved", [1; 32], [9; 32]).is_err());
    }
}
