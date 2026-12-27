use logkeeper_contract::{Checkpoint, Digest32, EvidenceVerifier, Lsn};
use rtdb_frame_evidence::fence_evidence::{FenceClaim, FencedCheckpoint};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Evidence of a fenced end. The checkpoint carries the signing keepers' certificate chains.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceBacked {
    pub writer_epoch: u64,
    pub checkpoint: Vec<u8>,
}

impl FenceBacked {
    /// Bind the checkpoint to the database, epoch, cut and chain supplied by the decision.
    pub fn checkpoint_for(&self, database: Uuid, writer_epoch: u64, through: Lsn, chain: Digest32) -> Option<Checkpoint> {
        let claim = FenceClaim { database: *database.as_bytes(), writer_epoch, through: through.0, chain };
        Some(FencedCheckpoint::bind(claim, self.writer_epoch, &self.checkpoint).ok()?.into_checkpoint())
    }

    /// Verify the fenced end using the cell's trusted keeper identities.
    pub fn verify(&self, database: Uuid, writer_epoch: u64, through: Lsn, chain: Digest32, verifier: &dyn EvidenceVerifier) -> Option<Checkpoint> {
        let checkpoint = self.checkpoint_for(database, writer_epoch, through, chain)?;
        checkpoint.verify_evidence(verifier).ok()?;
        Some(checkpoint)
    }
}
