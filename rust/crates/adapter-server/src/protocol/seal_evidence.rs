//! Wire evidence for writer seals, fenced cuts and fork births.
//!
//! Writer evidence checks the writer key in the segment genesis and the segment id that genesis digests to.
//! FenceBacked evidence checks the certified cut under trusted keeper identities.

use bytes::Bytes;
use logkeeper_contract::{BatchSeal, Checkpoint, DbId, IdentityVerifier, Lsn, RootBasis, SegmentGenesis, SegmentId};
use rtdb_log::{fence_backed::FenceBacked, writer_seal::SealVerificationError, writer_seal::VerifiedSeal};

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
    let verified = VerifiedSeal::verify(&genesis, &seal)?;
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
    /// The genesis does not digest to the segment id.
    OtherSegment,
    /// The seal does not verify under the genesis's writer key.
    BadSignature,
    /// The seal's batch is not one of its segment's: it starts below the segment's base, or it is empty past the point
    /// before the first batch.
    BadSpan,
    /// A roll's predecessor end is not the one its seal, or its empty segment, ends at.
    Discontinuous,
}

impl From<SealVerificationError> for SealRefused {
    fn from(error: SealVerificationError) -> Self {
        match error {
            SealVerificationError::BadSignature => Self::BadSignature,
            SealVerificationError::BadSpan => Self::BadSpan,
        }
    }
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

#[cfg(test)]
pub(crate) mod tests;


pub fn frame_evidence(frame: &rtdb_log::sealed_frame::FrameProof) -> rtdb_value::error::Result<proto::FrameEvidence> {
    Ok(proto::FrameEvidence {
        header: frame.opening.header.encode()?.into(),
        record_leaf: bytes::Bytes::copy_from_slice(&frame.opening.record_leaf),
        batch_index: frame.path.index,
        siblings: frame.path.siblings.iter().map(|value| bytes::Bytes::copy_from_slice(value)).collect(),
    })
}

pub fn created_birth(birth: &rtdb_log::sealed_frame::SealedBirth) -> rtdb_value::error::Result<proto::CreatedBirthEvidence> {
    if !birth.is_created() { return Err(rtdb_log::seal_pack::malformed()); }
    Ok(proto::CreatedBirthEvidence {
        sealed: Some(seal_evidence(&birth.witness.genesis, birth.witness.seal.as_ref(), proto::SealKind::Exact)),
        frame: Some(frame_evidence(&birth.frame)?),
    })
}

pub fn fork_birth(birth: &rtdb_log::sealed_frame::SealedBirth) -> rtdb_value::error::Result<proto::ForkBirthEvidence> {
    if !birth.is_forked() { return Err(rtdb_log::seal_pack::malformed()); }
    Ok(proto::ForkBirthEvidence {
        sealed: Some(seal_evidence(&birth.witness.genesis, birth.witness.seal.as_ref(), proto::SealKind::Exact)),
        frame: Some(frame_evidence(&birth.frame)?),
    })
}

pub fn birth_evidence(birth: &rtdb_log::sealed_frame::SealedBirth) -> rtdb_value::error::Result<proto::BirthEvidence> {
    use proto::birth_evidence::Birth;
    let birth = match birth.birth().ok_or_else(rtdb_log::seal_pack::malformed)? {
        rtdb_log::frame_header::FrameBirth::Created(_) => Birth::Created(created_birth(birth)?),
        rtdb_log::frame_header::FrameBirth::Forked(_) => Birth::Forked(fork_birth(birth)?),
    };
    Ok(proto::BirthEvidence { birth: Some(birth) })
}

pub fn verify_frame(
    frame: &proto::FrameEvidence, sealed: &proto::SealEvidence, position: Lsn,
) -> Result<rtdb_log::frame_header::FrameHeader, SealRefused> {
    use rtdb_log::{frame_header::{FrameHeader, FrameOpening}, sealed_frame::FrameProof, writer_seal::WriterSeal};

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


pub fn verify_created_birth(
    evidence: &proto::CreatedBirthEvidence,
) -> Result<(rtdb_log::frame_header::CreatedBirth, SegmentGenesis), SealRefused> {
    let sealed = evidence.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let frame = evidence.frame.as_ref().ok_or(SealRefused::Malformed)?;
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    if !matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty)
        || !genesis.well_formed()
        || batch.last != genesis.base
        || batch.previous_last != genesis.predecessor_end()
    {
        return Err(SealRefused::Discontinuous);
    }
    let header = verify_frame(frame, sealed, genesis.base)?;
    let birth = header.birth.and_then(|birth| birth.created()).ok_or(SealRefused::Malformed)?;
    if birth.database != rtdb_log::log_address::database(&genesis.db)
        || birth.database.is_nil()
        || birth.history.is_nil()
        || birth.writer_epoch == 0
    {
        return Err(SealRefused::Discontinuous);
    }
    Ok((birth, genesis))
}

pub fn verify_fork_birth(
    evidence: &proto::ForkBirthEvidence,
) -> Result<rtdb_log::frame_header::ForkBirth, SealRefused> {
    let (birth, _) = verify_fork_birth_with_genesis(evidence)?;
    Ok(birth)
}

pub fn verify_fork_birth_with_genesis(
    evidence: &proto::ForkBirthEvidence,
) -> Result<(rtdb_log::frame_header::ForkBirth, SegmentGenesis), SealRefused> {
    let sealed = evidence.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let frame = evidence.frame.as_ref().ok_or(SealRefused::Malformed)?;
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    if batch.last != genesis.base || batch.previous_last != genesis.predecessor_end() {
        return Err(SealRefused::Discontinuous);
    }
    let header = verify_frame(frame, sealed, genesis.base)?;
    let birth = header.birth.and_then(|birth| match birth {
        rtdb_log::frame_header::FrameBirth::Forked(fork) => Some(fork),
        rtdb_log::frame_header::FrameBirth::Created(_) => None,
    }).ok_or(SealRefused::Malformed)?;
    if birth.cut.child != rtdb_log::log_address::database(&genesis.db) { return Err(SealRefused::Discontinuous); }
    Ok((birth, genesis))
}

pub fn verify_birth(
    evidence: &proto::BirthEvidence,
) -> Result<(rtdb_log::frame_header::FrameBirth, SegmentGenesis), SealRefused> {
    use proto::birth_evidence::Birth;
    match evidence.birth.as_ref().ok_or(SealRefused::Malformed)? {
        Birth::Created(created) => verify_created_birth(created)
            .map(|(birth, genesis)| (rtdb_log::frame_header::FrameBirth::Created(birth), genesis)),
        Birth::Forked(forked) => verify_fork_birth_with_genesis(forked)
            .map(|(birth, genesis)| (rtdb_log::frame_header::FrameBirth::Forked(birth), genesis)),
    }
}

pub fn verify_fork_filter_opening(
    evidence: &proto::ForkBirthEvidence, opening: &proto::ForkFilterOpening,
) -> Result<rtdb_value::lineage::ForkFilter, SealRefused> {
    use {rtdb_log::frame_header::ForkFilterOpening, rtdb_value::lineage::ForkFilter};

    let birth = verify_fork_birth(evidence)?;
    let filter = ForkFilter::from_split_bytes(&opening.canonical_filter).map_err(|_| SealRefused::Malformed)?;
    let salt = opening.salt.as_ref().try_into().map_err(|_| SealRefused::Malformed)?;
    let opening = ForkFilterOpening { filter, salt };
    if !opening.verifies(&birth).map_err(|_| SealRefused::Malformed)? { return Err(SealRefused::BadSignature); }
    Ok(opening.filter)
}
