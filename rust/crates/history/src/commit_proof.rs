//! Whether a signed batch was committed, from signatures alone.
//!
//! A writer signs a batch before a keeper quorum holds it, so a batch seal by itself proves only what the writer wrote. Its
//! `commit` field states how far the writer saw its segment committed. This proof reaches such a statement at or above a
//! position in one of three ways: in the batch's own seal, in a later seal of the same segment that links onto it, or in
//! the segment that continues it, whose certified writer signs only after its installation fixed where this one ends.
//!
//! Every way rests on the word of a writer the cell certified. No keeper signature is read here.

use logkeeper_contract::{BatchSeal, IdentityVerifier, Lsn, Predecessor, SegmentGenesis};

use crate::certificate::{Invalid, MAX_GENESIS_BYTES, verify_writer};
use crate::writer_evidence::{BatchEnd, Continuation, VerifiedSeal, shown};

/// The most later seals one proof carries. A writer's unacknowledged batches are far fewer.
pub const MAX_LINKS: usize = 64;

/// The seals past a batch that show its commit. Empty when the batch's own seal does.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommitProof {
    /// Later seals of the batch's segment, each linking onto the one before.
    pub links: Vec<BatchSeal>,
    /// The segment that continues the last link, and a seal of its writer whose commit reaches that segment's records.
    pub successor: Option<Box<(SegmentGenesis, BatchSeal)>>,
}

impl CommitProof {
    /// The proof of the wire evidence's fields: the links, then the successor's genesis and seal, both empty without one.
    /// Decoding verifies nothing: [`Self::commits`] does.
    pub fn decode<S: AsRef<[u8]>>(links: &[S], successor: &[u8], successor_seal: &[u8]) -> Result<Self, Invalid> {
        let seal = |bytes: &[u8]| BatchSeal::decode(bytes).ok_or(Invalid::Malformed);
        if links.len() > MAX_LINKS || successor.len() > MAX_GENESIS_BYTES { return Err(Invalid::Malformed); }
        let successor = match (successor.is_empty(), successor_seal.is_empty()) {
            (true, true) => None,
            (false, false) => Some(Box::new((SegmentGenesis::decode(successor).ok_or(Invalid::Malformed)?, seal(successor_seal)?))),
            _ => return Err(Invalid::Malformed),
        };
        Ok(Self { links: links.iter().map(|link| seal(link.as_ref())).collect::<Result<_, _>>()?, successor })
    }

    /// The fields [`Self::decode`] takes.
    pub fn encode(&self) -> (Vec<Vec<u8>>, Vec<u8>, Vec<u8>) {
        let signed = |seal: &BatchSeal| {
            let mut bytes = Vec::new();
            seal.put(&mut bytes);
            bytes
        };
        let (successor, seal) = self.successor.as_deref().map(|(genesis, seal)| (genesis.bytes(), signed(seal))).unwrap_or_default();
        (self.links.iter().map(signed).collect(), successor, seal)
    }

    /// Whether the signatures show `at` committed, for a batch that `seal` seals in `segment` and that holds `at`.
    /// The caller has authenticated both. A proof that does not verify is an error, never a weaker answer.
    pub fn commits(
        &self, segment: &SegmentGenesis, seal: &BatchSeal, at: Lsn, trust: &dyn IdentityVerifier,
    ) -> Result<bool, Invalid> {
        if self.links.len() > MAX_LINKS { return Err(Invalid::Malformed); }
        let links = self.links.iter().map(|link| VerifiedSeal::verify(segment, link)).collect::<Result<Vec<_>, _>>()
            .map_err(|_| Invalid::Seal)?;
        let next = match self.successor.as_deref() {
            None => None,
            Some((next, sealed)) => {
                verify_writer(next, trust)?;
                if !next.db.same_database(&segment.db) { return Err(Invalid::Seal); }
                Some(Continuation {
                    after: predecessor_end(next).ok_or(Invalid::Seal)?,
                    base: next.base,
                    seal: VerifiedSeal::verify(next, sealed).map_err(|_| Invalid::Seal)?,
                })
            }
        };
        shown(segment.id(), seal, &links, next, at).ok_or(Invalid::Seal)
    }
}

/// The end of the segment `next` continues, or `None` when it continues no segment.
pub fn predecessor_end(next: &SegmentGenesis) -> Option<BatchEnd> {
    match &next.predecessor {
        Predecessor::Segment { id, end, chain, .. } => Some(BatchEnd { segment: *id, last: *end, chain: *chain }),
        Predecessor::Checkpoint(checkpoint) =>
            Some(BatchEnd { segment: checkpoint.genesis().id(), last: checkpoint.through, chain: checkpoint.chain }),
        Predecessor::Empty | Predecessor::Root { .. } => None,
    }
}
