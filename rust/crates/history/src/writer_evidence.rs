//! Shared checks of a writer's segment, signed batches, and frame openings.

use logkeeper_contract::{
    BatchSeal, Digest32, Lsn, PlainCommitmentPath, Replication, SegmentGenesis, SegmentId, chain_base,
};

use crate::{
    certificate::{Invalid, OpenedFrame},
    frame_facts::VerifiedOpening,
    frame_header::{FrameHeader, FrameOpening, open_receipt},
};

/// R79 §3.2: the domain-separated SHA-256 of a segment's canonical genesis bytes.
pub fn segment_genesis_digest(genesis: &[u8]) -> Digest32 {
    use sha2::{Digest as _, Sha256};
    let mut hash = Sha256::new_with_prefix(b"rtdb/owner-genesis/v1\0");
    hash.update(genesis);
    hash.finalize().into()
}

/// Authenticates the frame opening at its physical position without interpreting the header.
pub(crate) fn authenticate_frame(
    genesis: &SegmentGenesis, seal: &BatchSeal, opening: &FrameOpening, path: &PlainCommitmentPath, at: Lsn,
    replication: Replication,
) -> Result<(), Invalid> {
    if !opening.matches_seal(genesis, seal, at, path, replication).map_err(|_| Invalid::Malformed)? {
        return Err(Invalid::Seal);
    }
    Ok(())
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
    pub fn verify(
        genesis: &SegmentGenesis,
        seal: &BatchSeal,
    ) -> Result<Self, SealVerificationError> {
        if !seal.verifies_batch(&genesis.header()) {
            return Err(SealVerificationError::BadSignature);
        }
        if !seal.span_valid(genesis.base) || seal.last > genesis.last_allowed {
            return Err(SealVerificationError::BadSpan);
        }
        Ok(Self {
            segment: genesis.id(),
            seal: *seal,
        })
    }

    pub fn seal(&self) -> &BatchSeal {
        &self.seal
    }

    /// Whether the writer had committed this seal's batch when it signed. A seal it sent with the batch's append
    /// carries the commit before it; a later seal whose commit reaches the batch confirms it.
    pub fn committed(&self) -> bool {
        self.seal.commit >= self.seal.last
    }

    pub fn end(&self) -> BatchEnd {
        BatchEnd {
            segment: self.segment,
            last: self.seal.last,
            chain: self.seal.chain,
        }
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
        BatchEnd {
            segment,
            last: genesis.predecessor_end(),
            chain: chain_base(segment),
        }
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
                None => {
                    next.seal.previous_last == at.last
                        && next.seal.previous == at.chain
                        && next.seal.last > at.last
                }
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

/// A segment genesis bound to a database and segment identifier supplied by the caller.
/// The caller admits the genesis as the first segment or establishes its continuity separately.
pub(crate) fn segment_replication(genesis: &SegmentGenesis) -> Result<Replication, Invalid> {
    if genesis.well_formed_with_replication(Replication::Standard) {
        Ok(Replication::Standard)
    } else if genesis.well_formed_with_replication(Replication::LocalSingleKeeper) {
        Ok(Replication::LocalSingleKeeper)
    } else {
        Err(Invalid::Malformed)
    }
}

pub struct WriterSegment(SegmentGenesis, Replication);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedBatch {
    database: [u8; 16],
    seal: VerifiedSeal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchRelation {
    Reseal,
    Links,
    Equivocation,
    Unproved,
}

impl WriterSegment {
    pub fn decode(database: [u8; 16], segment: [u8; 16], bytes: &[u8]) -> Result<Self, Invalid> {
        let genesis = SegmentGenesis::decode(bytes).ok_or(Invalid::Malformed)?;
        let replication = segment_replication(&genesis)?;
        if genesis.id().0.to_be_bytes() != segment || genesis.db.db.0.to_be_bytes() != database {
            return Err(Invalid::Identity);
        }
        Ok(Self(genesis, replication))
    }

    pub fn cell(&self) -> &str {
        self.0.db.cell.as_str()
    }
    pub fn pool(&self) -> &str {
        self.0.db.pool.name.as_str()
    }
    pub fn feed_key(&self) -> &[u8] {
        self.0.feed_key.as_bytes()
    }
    pub fn before_first_batch(&self) -> u64 {
        self.0.predecessor_end().0
    }
    pub fn first_position(&self) -> u64 {
        self.0.base.0
    }
    pub fn genesis_chain(&self) -> [u8; 32] {
        chain_base(self.0.id())
    }
    pub fn is_create(&self) -> bool {
        matches!(self.0.predecessor, logkeeper_contract::Predecessor::Empty)
            && self.first_position() == 1
    }

    pub fn verify(&self, bytes: &[u8]) -> Result<VerifiedBatch, Invalid> {
        let batch = BatchSeal::decode(bytes).ok_or(Invalid::Malformed)?;
        let seal = VerifiedSeal::verify(&self.0, &batch).map_err(|_| Invalid::Seal)?;
        if batch.previous_last == self.0.predecessor_end() {
            let base = self.genesis_chain();
            if batch.previous != base || (batch.last == batch.previous_last && batch.chain != base)
            {
                return Err(Invalid::Seal);
            }
        }
        Ok(VerifiedBatch {
            database: self.0.db.db.0.to_be_bytes(),
            seal,
        })
    }

    pub fn verify_exact(&self, position: u64, bytes: &[u8]) -> Result<VerifiedBatch, Invalid> {
        let batch = self.verify(bytes)?;
        if position == 0 || !batch.holds(position) {
            return Err(Invalid::Seal);
        }
        Ok(batch)
    }

    pub fn starts_with(&self, batch: &VerifiedBatch) -> bool {
        batch.seal.segment == self.0.id()
            && batch.previous_end() == self.before_first_batch()
            && batch.seal.seal.previous == self.genesis_chain()
    }

    /// Opens a receipt from a verified writer batch. Unlike a single-log
    /// read certificate, the receipt can name the segment's birth.
    pub fn open_frame(
        &self, batch: &VerifiedBatch, header: &[u8], record_leaf: [u8; 32],
        index: u64, siblings: &[[u8; 32]],
    ) -> Result<OpenedFrame, Invalid> {
        let seal = batch.seal.seal();
        let verified = open_receipt(
            self.0.id().0, batch.seal.segment.0, header, index, siblings, Invalid::Seal, Invalid::Malformed,
            |bytes, index| {
                let header = FrameHeader::decode(bytes).ok()?;
                let canonical = header.encode().ok()?;
                let opening = FrameOpening { header, record_leaf };
                let at = opening.batch_position(&self.0, seal, index).map(|p| p.0);
                Some((opening, canonical, at))
            },
            |opening, at, index, siblings| {
                let path = PlainCommitmentPath { index, siblings: siblings.to_vec() };
                VerifiedOpening::verify(Lsn(at), opening, &self.0, seal, &path, self.1)
            },
        )?;
        OpenedFrame::from_authenticated(verified.at(), verified.into_opening().header, batch.database())
    }
}

/// The chain point before the first batch of a named segment.
pub fn genesis_chain(segment: [u8; 16]) -> [u8; 32] {
    chain_base(SegmentId(u128::from_be_bytes(segment)))
}

impl VerifiedBatch {
    pub fn database(&self) -> [u8; 16] {
        self.database
    }
    pub fn segment(&self) -> [u8; 16] {
        self.seal.segment.0.to_be_bytes()
    }
    pub fn end(&self) -> u64 {
        self.seal.seal.last.0
    }
    pub fn chain(&self) -> [u8; 32] {
        self.seal.seal.chain
    }
    pub fn previous_end(&self) -> u64 {
        self.seal.seal.previous_last.0
    }
    pub fn committed(&self) -> bool {
        self.seal.committed()
    }
    pub fn holds(&self, position: u64) -> bool {
        self.seal.holds(Lsn(position))
    }
    pub fn commits_through(&self, position: u64) -> bool {
        self.holds(position) && Lsn(position) <= self.seal.seal.commit
    }

    pub fn signed_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.seal.seal.put(&mut bytes);
        bytes
    }

    pub fn relation_to(&self, next: &Self) -> BatchRelation {
        if self.seal.segment != next.seal.segment {
            return BatchRelation::Unproved;
        }
        let (before, after) = (self.seal.seal(), next.seal.seal());
        if after.reseals(before) {
            BatchRelation::Reseal
        } else if after.last == before.last || after.equivocates(before) {
            BatchRelation::Equivocation
        } else if after.links_onto(before) {
            BatchRelation::Links
        } else {
            BatchRelation::Unproved
        }
    }
}
