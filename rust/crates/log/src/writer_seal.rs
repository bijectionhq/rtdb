//! A writer seal with the genesis of its segment, the form a reply's seal evidence and a kept seal take.

use logkeeper_contract::{BatchSeal, Digest32, Lsn, SegmentGenesis, SegmentId, chain_base};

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
                && seal.seal.is_some_and(|batch| batch.span_valid(seal.genesis.base)
                    && batch.holds(Lsn(position)) && batch.verifies_batch(&seal.genesis.header()))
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealVerificationError {
    BadSignature,
    BadSpan,
}

/// A writer seal that verified under its segment's genesis.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedSeal {
    segment: SegmentId,
    seal: BatchSeal,
}

/// A batch end with its chain digest, including the point before a segment's first batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchEnd {
    pub segment: SegmentId,
    pub last: Lsn,
    pub chain: Digest32,
}

impl VerifiedSeal {
    pub fn verify(genesis: &SegmentGenesis, seal: &BatchSeal) -> Result<Self, SealVerificationError> {
        if !seal.verifies_batch(&genesis.header()) {
            return Err(SealVerificationError::BadSignature);
        }
        if !seal.span_valid(genesis.base) {
            return Err(SealVerificationError::BadSpan);
        }
        Ok(Self { segment: genesis.id(), seal: *seal })
    }

    pub fn seal(&self) -> &BatchSeal { &self.seal }

    /// Whether the writer had committed this seal's batch when it signed. A seal it sent with the batch's append
    /// carries the commit before it; a later seal whose commit reaches the batch confirms it.
    pub fn committed(&self) -> bool {
        self.seal.commit >= self.seal.last
    }

    pub fn end(&self) -> BatchEnd {
        BatchEnd { segment: self.segment, last: self.seal.last, chain: self.seal.chain }
    }

    /// Whether this seal's batch holds the position `at`, so that it is the exact seal of a cut there.
    pub fn holds(&self, at: Lsn) -> bool {
        self.seal.holds(at)
    }

    /// Whether this seal and `other` cannot both lie on one history of their segment (Logkeeper's
    /// `BatchSeal::equivocates`): one batch end under two spans, previous chains or chains, a batch that starts where
    /// the other ends but names another chain there, or two overlapping batches.
    pub fn equivocates_with(&self, other: &VerifiedSeal) -> bool {
        self.segment == other.segment && self.seal.equivocates(&other.seal)
    }
}

impl BatchEnd {
    /// The point before `genesis`'s first batch, which that batch's seal names as its `previous`.
    pub fn genesis(genesis: &SegmentGenesis) -> Self {
        let segment = genesis.id();
        BatchEnd { segment, last: genesis.predecessor_end(), chain: chain_base(segment) }
    }

    /// Whether a path of verified seals from this point reaches `target` in the same segment.
    /// The first seal starts at this point, and each later seal either links to or re-signs the preceding seal.
    /// A re-signature preserves the batch's span, previous chain, end chain and plaintext root.
    pub fn reaches(&self, path: &[VerifiedSeal], target: &BatchEnd) -> bool {
        let mut at = *self;
        let mut before: Option<&BatchSeal> = None;
        for next in path {
            let linked = match before {
                Some(before) if next.seal.last == before.last => next.seal.reseals(before),
                Some(before) => next.seal.links_onto(before),
                None => next.seal.previous_last == at.last && next.seal.previous == at.chain && next.seal.last > at.last,
            };
            if next.segment != at.segment || !linked {
                return false;
            }
            at = next.end();
            before = Some(&next.seal);
        }
        at == *target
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
