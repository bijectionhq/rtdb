//! A writer seal with the genesis of its segment, the form a reply's seal evidence and a kept seal take.

use logkeeper_contract::{BatchSeal, Lsn, SegmentGenesis};
use rtdb_history::writer_evidence::VerifiedSeal;

/// The writer's own evidence of its committed tip: the genesis of the segment it writes, and its seal of the tip, or none
/// while it has appended nothing to that segment, whose genesis then names the history below it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterSeal {
    pub genesis: SegmentGenesis,
    pub seal: Option<BatchSeal>,
}

impl WriterSeal {
    pub fn authenticates_exact(sealed: &[u8], database: [u8; 16], position: u64) -> bool {
        position > 0 && Self::decode(sealed).is_some_and(|seal| {
            crate::log_address::database(&seal.genesis.db).into_bytes() == database
                && seal.seal.is_some_and(|batch| VerifiedSeal::verify(&seal.genesis, &batch).is_ok_and(|verified| verified.holds(Lsn(position))))
        })
    }

    /// `genesis length u32 ‖ SegmentGenesis::bytes ‖ BatchSeal::put`, for a seal kept beside a receipt; `None` without a seal.
    pub fn bytes(&self) -> Option<Vec<u8>> {
        let seal = self.seal.as_ref()?;
        let genesis = self.genesis.bytes();
        let mut out = Vec::with_capacity(4 + genesis.len() + logkeeper_contract::BATCH_SEAL_BYTES);
        out.extend_from_slice(&u32::try_from(genesis.len()).ok()?.to_be_bytes());
        out.extend_from_slice(&genesis);
        seal.put(&mut out);
        Some(out)
    }

    /// The seal [`Self::bytes`] encoded.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (length, rest) = bytes.split_first_chunk::<4>()?;
        let (genesis, seal) = rest.split_at_checked(usize::try_from(u32::from_be_bytes(*length)).ok()?)?;
        Some(Self { genesis: SegmentGenesis::decode(genesis)?, seal: Some(BatchSeal::decode(seal)?) })
    }
}

#[cfg(test)]
mod tests {
    use super::WriterSeal;

    #[test]
    fn kept_seal_requires_both_genesis_and_batch_evidence() {
        assert!(WriterSeal::decode(&[]).is_none());
        assert!(WriterSeal::decode(&0u32.to_be_bytes()).is_none());
        assert!(WriterSeal::decode(&u32::MAX.to_be_bytes()).is_none());
    }
}
