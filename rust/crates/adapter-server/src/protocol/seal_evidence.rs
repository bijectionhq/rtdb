//! The writer-signed evidence of a database's history (`SealEvidence`): how a server encodes it, and how a client
//! checks it for itself — one seal under its segment's genesis, the path that links two batch ends of one segment, a
//! roll's link to the segment before it, and the pair of seals that proves the writer equivocated.
//!
//! Nothing here trusts RTDB or the keepers: every check is against the writer key the genesis names, and the genesis
//! against the segment id it digests to.

use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Digest32, Lsn, Predecessor, SegmentGenesis, SegmentId, chain_base};

use crate::protocol::proto;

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
    /// The seal's batch is not one of its segment's: it starts below the segment's base, or it is empty past the point
    /// before the first batch.
    BadSpan,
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

/// `seal`, checked under `genesis`: signed by its writer key, over a batch `(previous_last, last]` of its segment.
pub fn verify(genesis: &SegmentGenesis, seal: &BatchSeal) -> Result<VerifiedSeal, SealRefused> {
    if !seal.verifies_batch(&genesis.header()) {
        return Err(SealRefused::BadSignature);
    }
    if !seal.span_valid(genesis.base) {
        return Err(SealRefused::BadSpan);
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

    /// Whether `path` leads from this point to `target`: each seal's batch starts at the batch end before it and names
    /// that end's chain as its `previous`, or re-signs the batch before it (Logkeeper's `BatchSeal::reseals`: the same
    /// span, `previous` and chain). A re-signature under another `previous` equivocates, so it never extends a path; and a
    /// path from a bare point starts with the batch after it, since the point carries no `previous` a re-signature could
    /// be checked against.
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
