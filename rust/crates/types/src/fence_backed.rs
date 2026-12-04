use logkeeper_contract::{Checkpoint, CheckpointEvidence, DbId, Digest32, IdentityVerifier, Lsn};
use serde::{Deserialize, Serialize};

/// Evidence of a fenced end. The checkpoint carries the signing keepers' certificate chains.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FenceBacked {
    pub writer_epoch: u64,
    pub checkpoint: Vec<u8>,
}

impl FenceBacked {
    /// Bind the checkpoint to the database, epoch, cut and chain supplied by the decision.
    pub fn checkpoint_for(&self, database: DbId, writer_epoch: u64, through: Lsn, chain: Digest32) -> Option<Checkpoint> {
        let checkpoint = Checkpoint::decode(&self.checkpoint)?;
        (writer_epoch != 0 && self.writer_epoch == writer_epoch
            && checkpoint.db.db == database && checkpoint.genesis().db == checkpoint.db
            && checkpoint.through == through && checkpoint.chain == chain
            && matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. })).then_some(checkpoint)
    }

    /// Verify the fenced end using the cell's trusted keeper identities.
    pub fn verify(&self, database: DbId, writer_epoch: u64, through: Lsn, chain: Digest32, verifier: &dyn IdentityVerifier) -> Option<Checkpoint> {
        let checkpoint = self.checkpoint_for(database, writer_epoch, through, chain)?;
        checkpoint.verify_evidence(verifier).ok()?;
        Some(checkpoint)
    }
}
