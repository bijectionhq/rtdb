//! The writer-signed evidence of a database's history (`SealEvidence`): how a server encodes it, and how a client
//! checks it for itself — one seal under its segment's genesis, the path that links two batch ends of one segment, a
//! roll's link to the segment before it, and the pair of seals that proves the writer equivocated.
//!
//! Nothing here trusts RTDB or the keepers: every check is against the writer key the genesis names, and the genesis
//! against the segment id it digests to.

use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Digest32, Lsn, Predecessor, SegmentGenesis, SegmentId, chain_base};

use crate::proto;

/// `genesis`'s segment and the writer's seal of one of its batch ends, of `kind`, in the form every reply carries them.
pub fn seal_evidence(genesis: &SegmentGenesis, seal: Option<&BatchSeal>, kind: proto::SealKind) -> proto::SealEvidence {
    let mut sealed = Vec::new();
    if let Some(seal) = seal {
        seal.put(&mut sealed);
    }
    proto::SealEvidence {
        segment_id: Bytes::copy_from_slice(&genesis.id().0.to_be_bytes()),
        genesis: Bytes::from(genesis.bytes()),
        seal: Bytes::from(sealed),
        kind: kind.into(),
    }
}

/// Why a client refuses seal evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealRefused {
    /// A field does not decode, or the segment id is not 16 bytes.
    Malformed,
    /// The evidence omits the genesis and the client holds none for its segment.
    UnknownSegment,
    /// The genesis does not digest to the segment id, or a predecessor is not the segment it names.
    OtherSegment,
    /// The seal does not verify under the genesis's writer key.
    BadSignature,
    /// The seal lies below its segment's first position.
    BelowBase,
    /// A roll's predecessor end is not the one its seal, or its empty segment, ends at.
    Discontinuous,
}

/// A writer seal that verified under its segment's genesis.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedSeal {
    pub segment: SegmentId,
    pub seal: BatchSeal,
}

/// A point of a segment's history: a batch end and the chain digest there, or the point before its first batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchEnd {
    pub segment: SegmentId,
    pub last: Lsn,
    pub chain: Digest32,
}

/// The genesis and seal of `evidence`, the genesis from `known` when the evidence omits it.
pub fn decode(evidence: &proto::SealEvidence, known: Option<&SegmentGenesis>) -> Result<(SegmentGenesis, Option<BatchSeal>), SealRefused> {
    let segment = SegmentId(u128::from_be_bytes(evidence.segment_id.as_ref().try_into().map_err(|_| SealRefused::Malformed)?));
    let genesis = match evidence.genesis.is_empty() {
        true => known.cloned().ok_or(SealRefused::UnknownSegment)?,
        false => SegmentGenesis::decode(&evidence.genesis).ok_or(SealRefused::Malformed)?,
    };
    if genesis.id() != segment {
        return Err(SealRefused::OtherSegment);
    }
    let seal = match evidence.seal.is_empty() {
        true => None,
        false => Some(BatchSeal::decode(&evidence.seal).ok_or(SealRefused::Malformed)?),
    };
    Ok((genesis, seal))
}

/// `seal`, checked under `genesis`: signed by its writer key, and of a batch end at or above its base.
pub fn verify(genesis: &SegmentGenesis, seal: &BatchSeal) -> Result<VerifiedSeal, SealRefused> {
    if !seal.verifies_batch(&genesis.header()) {
        return Err(SealRefused::BadSignature);
    }
    if seal.last < genesis.base {
        return Err(SealRefused::BelowBase);
    }
    Ok(VerifiedSeal { segment: genesis.id(), seal: *seal })
}

impl VerifiedSeal {
    /// Whether the writer had committed this seal's batch when it signed. A seal it sent with the batch's append
    /// carries the commit before it; a later seal whose commit reaches the batch confirms it.
    pub fn committed(&self) -> bool {
        self.seal.commit >= self.seal.last
    }

    pub fn end(&self) -> BatchEnd {
        BatchEnd { segment: self.segment, last: self.seal.last, chain: self.seal.chain }
    }

    /// Whether this seal and `other` cannot both lie on one history of their segment: the same batch end under two
    /// chains, or two batches after the same one.
    pub fn equivocates_with(&self, other: &VerifiedSeal) -> bool {
        self.segment == other.segment
            && self.seal.chain != other.seal.chain
            && (self.seal.last == other.seal.last || self.seal.previous == other.seal.previous)
    }
}

impl BatchEnd {
    /// The point before `genesis`'s first batch, which that batch's seal names as its `previous`.
    pub fn genesis(genesis: &SegmentGenesis) -> Self {
        let segment = genesis.id();
        BatchEnd { segment, last: genesis.predecessor_end(), chain: chain_base(segment) }
    }

    /// Whether `path` leads from this point to `target`: each seal names the chain of the batch end before it as its
    /// `previous`, or seals that same batch end again.
    pub fn reaches(&self, path: &[VerifiedSeal], target: &BatchEnd) -> bool {
        let mut at = *self;
        for next in path {
            let again = next.seal.last == at.last && next.seal.chain == at.chain;
            let follows = next.seal.last > at.last && next.seal.previous == at.chain;
            if next.segment != at.segment || !(again || follows) {
                return false;
            }
            at = next.end();
        }
        at == *target
    }
}

/// The batch end of `predecessor` that `successor`'s genesis continues: its final seal's, which must verify under
/// `predecessor`, or the point before its first batch when it held none.
pub fn continues(predecessor: &SegmentGenesis, successor: &SegmentGenesis) -> Result<BatchEnd, SealRefused> {
    let Predecessor::Segment { id, end, chain, seal, .. } = &successor.predecessor else {
        return Err(SealRefused::OtherSegment);
    };
    if *id != predecessor.id() || successor.base.0.checked_sub(1) != Some(end.0) {
        return Err(SealRefused::OtherSegment);
    }
    let reached = match seal {
        Some(seal) => verify(predecessor, seal)?.end(),
        None => BatchEnd::genesis(predecessor),
    };
    match reached == (BatchEnd { segment: *id, last: *end, chain: *chain }) {
        true => Ok(reached),
        false => Err(SealRefused::Discontinuous),
    }
}

#[cfg(test)]
pub(crate) mod tests;
