//! A writer seal with the genesis of its segment, the form a reply's seal evidence and a kept seal take.

use logkeeper_contract::{BatchSeal, Checkpoint, CheckpointEvidence, Lsn, SegmentGenesis};
use rtdb_history::writer_evidence::VerifiedSeal;

mod codec;

/// The writer's own evidence of its committed tip: the genesis of the segment it writes, and its seal of the tip, or none
/// while it has appended nothing to that segment, whose genesis then names the history below it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterSeal {
    pub genesis: SegmentGenesis,
    pub seal: Option<BatchSeal>,
}

impl WriterSeal {
    /// Recover exact evidence from a checked checkpoint. The segment header
    /// binds the key and bounds. A later commit may re-sign the same batch.
    pub fn opens_checkpoint(&self, checkpoint: &Checkpoint, at: Lsn) -> bool {
        let Some(seal) = &self.seal else { return false };
        if &self.genesis.header() != checkpoint.genesis() { return false; }
        let committed = match &checkpoint.evidence {
            CheckpointEvidence::Committed { batch_seal, .. } => Some(batch_seal),
            CheckpointEvidence::Sealed { .. } => None,
        };
        VerifiedSeal::verify(&self.genesis, seal).is_ok_and(|verified| {
            verified.opens_checkpoint(at, checkpoint.through, &checkpoint.chain, committed)
        })
    }

    pub fn authenticates_exact(sealed: &[u8], database: [u8; 16], position: u64) -> bool {
        position > 0 && Self::decode(sealed).is_some_and(|seal| {
            crate::log_address::database(&seal.genesis.db).into_bytes() == database
                && seal.seal.is_some_and(|batch| VerifiedSeal::verify(&seal.genesis, &batch).is_ok_and(|verified| verified.holds(Lsn(position))))
        })
    }

    /// The entire genesis followed by one fixed-width signed batch. No bytes represent an absent seal.
    pub fn bytes(&self) -> Option<Vec<u8>> {
        let seal = self.seal.as_ref()?;
        codec::finish(self.genesis.bytes(), seal)
    }

    /// The seal [`Self::bytes`] encoded.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (genesis, seal) = codec::decode(bytes, SegmentGenesis::decode)?;
        Some(Self { genesis, seal: Some(seal) })
    }
}

#[cfg(test)]
mod tests {
    use super::WriterSeal;
    use logkeeper_contract::BATCH_SEAL_BYTES;

    #[test]
    fn kept_seal_requires_both_genesis_and_batch_evidence() {
        assert!(WriterSeal::decode(&[]).is_none());
        assert!(WriterSeal::decode(&[0; BATCH_SEAL_BYTES - 1]).is_none());
        assert!(WriterSeal::decode(&[0; BATCH_SEAL_BYTES]).is_none());
        assert!(WriterSeal::decode(&[0; BATCH_SEAL_BYTES + 1]).is_none());
    }
}
