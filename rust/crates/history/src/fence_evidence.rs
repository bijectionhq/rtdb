//! Checkpoint evidence bound to a fence decision and, for a parked head, its root.

use logkeeper_contract::{Checkpoint, CheckpointEvidence, DbId, Lsn, RootBasis};

use crate::certificate::Invalid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FenceClaim {
    pub database: [u8; 16],
    pub writer_epoch: u64,
    pub through: u64,
    pub chain: [u8; 32],
}

/// A canonical checkpoint bound to an authenticated RTDB fence decision.
/// Checking this binding requires the expected decision coordinates.
/// Offline quorum verification also requires the cell's trusted keeper identities.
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

    pub fn cell(&self) -> &str {
        self.0.db.cell.as_str()
    }
    pub fn pool(&self) -> &str {
        self.0.db.pool.name.as_str()
    }
    pub fn is_empty_continuation(&self) -> bool {
        self.0.through < self.0.genesis().base
    }

    pub fn binds_root(&self, root: &[u8], basis: &[u8], last_masking: u64) -> bool {
        self.0.last_masking == Lsn(last_masking)
            && self.0.names(root)
            && RootBasis::decode(basis).is_some_and(|basis| basis.checkpoint() == Some(&self.0))
    }

    pub fn into_checkpoint(self) -> Checkpoint {
        self.0
    }
}
