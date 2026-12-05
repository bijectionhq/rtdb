//! The writer-signed evidence of a database's history (`SealEvidence`): how a server encodes it, and how a client
//! checks it for itself — one seal under its segment's genesis, the path that links two batch ends of one segment, a
//! roll's link to the segment before it, and the pair of seals that proves the writer equivocated.
//!
//! Writer evidence checks the writer key in the segment genesis and the segment id that genesis digests to.
//! FenceBacked evidence checks the certified cut under trusted keeper identities.

use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Checkpoint, DbId, Digest32, IdentityVerifier, Lsn, Predecessor, RootBasis, SegmentGenesis, SegmentId, chain_base};
use rtdb_types::fence_backed::FenceBacked;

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

pub fn fence_backed(evidence: FenceBacked) -> proto::FenceBacked {
    proto::FenceBacked { writer_epoch: evidence.writer_epoch, checkpoint: Bytes::from(evidence.checkpoint) }
}

/// Verify a terminal receipt's fenced cut offline with the cell's trusted CA.
/// The receipt supplies the terminal decision's database, parked epoch, cut and chain.
pub fn verify_terminal_fence(receipt: &proto::TerminalSealed, verifier: &dyn IdentityVerifier) -> Result<Checkpoint, SealRefused> {
    let checkpoint = terminal_fence(receipt)?;
    checkpoint.verify_evidence(verifier).map_err(|_| SealRefused::BadSignature)?;
    Ok(checkpoint)
}

pub(super) fn terminal_fence(receipt: &proto::TerminalSealed) -> Result<Checkpoint, SealRefused> {
    let Some(proto::terminal_sealed::Evidence::FenceBacked(evidence)) = &receipt.evidence else { return Err(SealRefused::Malformed) };
    let cut = receipt.r#final.as_ref().filter(|cut| cut.database_id == receipt.database_id && cut.position > 0)
        .ok_or(SealRefused::Malformed)?;
    let writer_epoch = receipt.writer_epoch.ok_or(SealRefused::Malformed)?;
    let checkpoint = fence_checkpoint(evidence, &receipt.database_id, writer_epoch, cut.position, &receipt.fenced_chain)?;
    (checkpoint.through < checkpoint.genesis().base).then_some(checkpoint).ok_or(SealRefused::Malformed)
}

fn fence_checkpoint(
    evidence: &proto::FenceBacked, database: &[u8], writer_epoch: u64, through: u64, chain: &[u8],
) -> Result<Checkpoint, SealRefused> {
    let database = DbId(u128::from_be_bytes(database.try_into().map_err(|_| SealRefused::Malformed)?));
    let chain = chain.try_into().map_err(|_| SealRefused::Malformed)?;
    let evidence = FenceBacked { writer_epoch: evidence.writer_epoch, checkpoint: evidence.checkpoint.to_vec() };
    evidence.checkpoint_for(database, writer_epoch, Lsn(through), chain).ok_or(SealRefused::Malformed)
}

/// Verify the signed batch holding the cut of a parked heads answer.
pub fn verify_parked_exact(head: &proto::HeadEvidence) -> Result<VerifiedSeal, SealRefused> {
    let Some(proto::head_evidence::Head::Parked(parked)) = &head.head else { return Err(SealRefused::Malformed) };
    let Some(proto::parked_head::Evidence::Exact(exact)) = &parked.evidence else { return Err(SealRefused::Malformed) };
    let cut = head.cut.as_ref().filter(|cut| cut.position == parked.through && cut.database_id == head.database_id)
        .ok_or(SealRefused::Malformed)?;
    if exact.kind() != proto::SealKind::Exact || head.frame_digest.as_ref().is_none_or(|digest| digest.len() != 32) {
        return Err(SealRefused::Malformed);
    }
    let (genesis, seal) = decode(exact, None)?;
    let seal = seal.ok_or(SealRefused::Malformed)?;
    let verified = verify(&genesis, &seal)?;
    if !verified.holds(Lsn(cut.position)) || seal.last.0 != cut.position || seal.chain.as_slice() != parked.chain.as_ref()
        || genesis.db.db.0.to_be_bytes().as_slice() != head.database_id.as_ref()
    {
        return Err(SealRefused::Discontinuous);
    }
    Ok(verified)
}

/// Verify the fenced end of a parked heads answer offline with trusted keeper identities.
pub fn verify_parked_fence(head: &proto::HeadEvidence, verifier: &dyn IdentityVerifier) -> Result<Checkpoint, SealRefused> {
    let checkpoint = parked_fence(head)?;
    checkpoint.verify_evidence(verifier).map_err(|_| SealRefused::BadSignature)?;
    Ok(checkpoint)
}

pub(super) fn parked_fence(head: &proto::HeadEvidence) -> Result<Checkpoint, SealRefused> {
    let Some(proto::head_evidence::Head::Parked(parked)) = &head.head else { return Err(SealRefused::Malformed) };
    let Some(proto::parked_head::Evidence::FenceBacked(evidence)) = &parked.evidence else { return Err(SealRefused::Malformed) };
    let cut = head.cut.as_ref().filter(|cut| cut.position == parked.through && cut.database_id == head.database_id)
        .ok_or(SealRefused::Malformed)?;
    let scope = head.scope.as_ref().and_then(|scope| scope.r#ref.as_ref())
        .filter(|scope| scope.database_id == head.database_id && scope.writer_epoch > 0 && scope.writer_epoch <= head.version)
        .ok_or(SealRefused::Malformed)?;
    let checkpoint = fence_checkpoint(evidence, &head.database_id, scope.writer_epoch, cut.position, &parked.chain)?;
    let basis = RootBasis::decode(&parked.basis).ok_or(SealRefused::Malformed)?;
    if basis.checkpoint() != Some(&checkpoint) || !checkpoint.names(&parked.root) {
        return Err(SealRefused::Malformed);
    }
    Ok(checkpoint)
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


pub fn frame_evidence(frame: &rtdb_types::sealed_frame::FrameProof) -> rtdb_types::Result<proto::FrameEvidence> {
    Ok(proto::FrameEvidence {
        header: frame.opening.header.encode()?.into(),
        record_leaf: bytes::Bytes::copy_from_slice(&frame.opening.record_leaf),
        batch_index: frame.path.index,
        siblings: frame.path.siblings.iter().map(|value| bytes::Bytes::copy_from_slice(value)).collect(),
    })
}

pub fn fork_birth(birth: &rtdb_types::sealed_frame::SealedBirth) -> rtdb_types::Result<proto::ForkBirthEvidence> {
    Ok(proto::ForkBirthEvidence {
        sealed: Some(seal_evidence(&birth.witness.genesis, birth.witness.seal.as_ref(), proto::SealKind::Exact)),
        frame: Some(frame_evidence(&birth.frame)?),
    })
}

pub fn verify_frame(
    frame: &proto::FrameEvidence, sealed: &proto::SealEvidence, position: Lsn,
) -> Result<rtdb_types::frame_header::FrameHeader, SealRefused> {
    use rtdb_types::{frame_header::{FrameHeader, FrameOpening}, sealed_frame::FrameProof, writer_seal::WriterSeal};

    let (genesis, seal) = decode(sealed, None)?;
    if sealed.kind() != proto::SealKind::Exact { return Err(SealRefused::Malformed); }
    let header = FrameHeader::decode(&frame.header).map_err(|_| SealRefused::Malformed)?;
    let record_leaf = frame.record_leaf.as_ref().try_into().map_err(|_| SealRefused::Malformed)?;
    let siblings = frame.siblings.iter().map(|hash| hash.as_ref().try_into().map_err(|_| SealRefused::Malformed))
        .collect::<Result<Vec<_>, _>>()?;
    let proof = FrameProof {
        opening: FrameOpening { header, record_leaf },
        path: logkeeper_contract::PlainCommitmentPath { index: frame.batch_index, siblings },
    };
    proof.verify(&WriterSeal { genesis, seal }, position).map_err(|_| SealRefused::BadSignature)?;
    Ok(proof.opening.header)
}


pub fn verify_fork_birth(
    evidence: &proto::ForkBirthEvidence,
) -> Result<rtdb_types::frame_header::ForkBirth, SealRefused> {
    let sealed = evidence.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let frame = evidence.frame.as_ref().ok_or(SealRefused::Malformed)?;
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    if batch.last != genesis.base || batch.previous_last != genesis.predecessor_end() {
        return Err(SealRefused::Discontinuous);
    }
    let header = verify_frame(frame, sealed, genesis.base)?;
    let birth = header.birth.ok_or(SealRefused::Malformed)?;
    if birth.cut.child != rtdb_types::log_address::database(&genesis.db) { return Err(SealRefused::Discontinuous); }
    Ok(birth)
}

pub fn verify_fork_filter_opening(
    evidence: &proto::ForkBirthEvidence, opening: &proto::ForkFilterOpening,
) -> Result<rtdb_types::lineage::ForkFilter, SealRefused> {
    use rtdb_types::{frame_header::ForkFilterOpening, lineage::ForkFilter};

    let birth = verify_fork_birth(evidence)?;
    let filter = ForkFilter::from_split_bytes(&opening.canonical_filter).map_err(|_| SealRefused::Malformed)?;
    let salt = opening.salt.as_ref().try_into().map_err(|_| SealRefused::Malformed)?;
    let opening = ForkFilterOpening { filter, salt };
    if !opening.verifies(&birth).map_err(|_| SealRefused::Malformed)? { return Err(SealRefused::BadSignature); }
    Ok(opening.filter)
}
