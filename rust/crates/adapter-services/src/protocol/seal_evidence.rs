//! Wire evidence for writer seals, fenced cuts and fork births.
//!
//! Writer evidence checks the writer key in the segment genesis and the segment id that genesis digests to.
//! FenceBacked evidence checks the certified cut under trusted keeper identities.

use bytes::Bytes;
use rtdb_frame_evidence::frame_facts::{FrameFacts, VerifiedOpening};
use rtdb_history::lineage::{Birth, ForkedBirth};
use rtdb_value::coord::{DatabaseId, WriterEpoch};
use rtdb_log::physical::{BatchSeal, Checkpoint, DurablePoint, EvidenceVerifier, Lsn, SegmentGenesis, SegmentId};
use rtdb_frame_evidence::fence_evidence::{FenceClaim, FencedCheckpoint, durable_point_bytes};
use rtdb_frame_evidence::writer_evidence::{SealVerificationError, VerifiedSeal};
use rtdb_log::{fence_backed::FenceBacked, writer_seal::WriterSeal};

use crate::protocol::proto;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seal_evidence_step;
pub(crate) use seal_evidence_step::{FloorProof, write_floor};
pub use rtdb_frame_evidence::chain_page::{RestoreChainStart, RestoreContinuation, VerifiedChainEnd};
use rtdb_frame_evidence::chain_page::{ChainPage, ClaimedEnd, Refused};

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

/// The Exact evidence of `sealed`: its genesis and the writer's signature of the batch, so that it verifies with nothing
/// else. Every Exact answer over a [`WriterSeal`] is built here. A seal without a signed batch proves no cut, so it is refused as malformed.
pub fn exact_evidence(sealed: &WriterSeal) -> rtdb_value::error::Result<proto::SealEvidence> {
    let batch = sealed.seal.as_ref().ok_or_else(rtdb_log::seal_pack::malformed)?;
    Ok(seal_evidence(&sealed.genesis, Some(batch), proto::SealKind::Exact))
}

/// The writer's signed tip as an answer below it carries it, its genesis inlined.
pub fn signed_cut(tip: &rtdb_log::sealed_frame::CommittedTip) -> rtdb_value::error::Result<proto::SignedCut> {
    let mut sealed = Vec::new();
    if let Some(seal) = &tip.seal.seal {
        seal.put(&mut sealed);
    }
    Ok(proto::SignedCut {
        segment_id: Bytes::copy_from_slice(&tip.seal.genesis.id().0.to_be_bytes()),
        genesis: Bytes::from(tip.seal.genesis.bytes()),
        seal: Bytes::from(sealed),
        frame: tip.frame.as_ref().map(frame_evidence).transpose()?,
    })
}

pub fn fence_backed(evidence: FenceBacked) -> proto::FenceBacked {
    proto::FenceBacked { writer_epoch: evidence.writer_epoch, checkpoint: Bytes::from(evidence.checkpoint) }
}

/// The proof that a head carries on the wire. `None` for any bytes that [`durable_point_bytes`] does not write.
pub(crate) fn read_proof(bytes: &[u8]) -> Option<DurablePoint> {
    use seal_evidence_step::PointForm;
    let (&tag, payload) = bytes.split_first()?;
    let point = match seal_evidence_step::point_form(tag, payload.len())? {
        PointForm::Empty => DurablePoint::Empty,
        PointForm::Checkpoint => DurablePoint::Checkpoint(Box::new(Checkpoint::decode(payload)?)),
    };
    (durable_point_bytes(&point) == bytes).then_some(point)
}

/// Verify the signed batch holding the cut of a parked heads answer.
pub fn verify_parked_exact(head: &proto::HeadEvidence) -> Result<VerifiedSeal, SealRefused> {
    let Some(proto::head_evidence::Head::Parked(parked)) = &head.head else { return Err(SealRefused::Malformed) };
    let Some(proto::parked_head::Evidence::Exact(exact)) = &parked.evidence else { return Err(SealRefused::Malformed) };
    let cut = head.cut.as_ref().ok_or(SealRefused::Malformed)?;
    if !seal_evidence_step::parked_cut_matches(cut.position, parked.through, cut.database_id == head.database_id) {
        return Err(SealRefused::Malformed);
    }
    let frame_digest_len = head.frame_digest.as_ref().map_or(0, Bytes::len);
    if !seal_evidence_step::parked_exact_shape_valid(
        exact.kind() == proto::SealKind::Exact,
        head.frame_digest.is_some(),
        frame_digest_len,
    ) {
        return Err(SealRefused::Malformed);
    }
    let (genesis, seal) = decode(exact, None)?;
    let seal = seal.ok_or(SealRefused::Malformed)?;
    let verified = VerifiedSeal::verify(&genesis, &seal)?;
    if !seal_evidence_step::parked_exact_continuity_valid(
        verified.holds(Lsn(parked.through)),
        seal.last.0,
        parked.through,
        seal.chain.as_slice() == parked.chain.as_ref(),
        genesis.log_ref.log.0.to_be_bytes().as_slice() == head.database_id.as_ref(),
    ) || !proof_is_of(parked, &genesis)? {
        return Err(SealRefused::Discontinuous);
    }
    Ok(verified)
}

/// Whether the proof of a parked head is a checkpoint of `genesis`'s log at the cut and the root that the head states.
fn proof_is_of(parked: &proto::ParkedHead, genesis: &SegmentGenesis) -> Result<bool, SealRefused> {
    let proof = read_proof(&parked.proof).ok_or(SealRefused::Malformed)?;
    Ok(proof.checkpoint().is_some_and(|checkpoint| {
        seal_evidence_step::binds_parked_head(
            checkpoint.has_root(), checkpoint.log_ref == genesis.log_ref, checkpoint.through.0, parked.through,
            checkpoint.chain.as_slice() == parked.chain.as_ref(),
            checkpoint.opaque_root_digest.as_slice() == parked.opaque_root_digest.as_ref(),
        )
    }))
}

/// Verify the fenced end of a parked heads answer offline with trusted keeper identities.
/// The server checks only the form of the evidence that it sends, so a client must do this check: without it, it knows
/// what the server says of the parked end, and not that a quorum of keepers signed it.
pub fn verify_parked_fence(head: &proto::HeadEvidence, verifier: &dyn EvidenceVerifier) -> Result<Checkpoint, SealRefused> {
    let checkpoint = parked_fence(head)?;
    checkpoint.verify_evidence(verifier).map_err(|_| SealRefused::BadSignature)?;
    Ok(checkpoint)
}

fn parked_fence_parts(head: &proto::HeadEvidence) -> Result<(&proto::ParkedHead, &proto::FenceBacked), SealRefused> {
    let Some(proto::head_evidence::Head::Parked(parked)) = &head.head else { return Err(SealRefused::Malformed) };
    let Some(proto::parked_head::Evidence::FenceBacked(evidence)) = &parked.evidence else { return Err(SealRefused::Malformed) };
    Ok((parked, evidence))
}

pub fn parked_fence(head: &proto::HeadEvidence) -> Result<Checkpoint, SealRefused> {
    let (parked, evidence) = parked_fence_parts(head)?;
    head.cut.as_ref().filter(|cut| cut.position == Some(parked.through) && cut.database_id == head.database_id)
        .ok_or(SealRefused::Malformed)?;
    let scope = head.scope.as_ref().and_then(|scope| scope.r#ref.as_ref())
        .filter(|scope| scope.database_id == head.database_id && scope.writer_epoch > 0 && scope.writer_epoch <= head.version)
        .ok_or(SealRefused::Malformed)?;
    let claim = FenceClaim {
        database: head.database_id.as_ref().try_into().map_err(|_| SealRefused::Malformed)?,
        writer_epoch: scope.writer_epoch,
        through: parked.through,
        chain: parked.chain.as_ref().try_into().map_err(|_| SealRefused::Malformed)?,
    };
    let fence = FencedCheckpoint::bind(claim, evidence.writer_epoch, &evidence.checkpoint).map_err(|_| SealRefused::Malformed)?;
    if !fence.binds_head(&parked.opaque_root_digest, &parked.proof) { return Err(SealRefused::Malformed); }
    Ok(fence.into_checkpoint())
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
    /// The signed span, initial chain or commit claim violates the segment's bounds.
    BadSpan,
    /// A roll's predecessor end is not the one its seal, or its empty segment, ends at.
    Discontinuous,
    /// The evidence carries a placed certificate and the composition installs no cut verifier: it is refused, never accepted
    /// unverified.
    UnsupportedExtension,
    /// Another replication policy than the caller's wrote the segment. It is no damage, and a caller with that policy reads it.
    OtherReplication,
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
    let genesis = match seal_evidence_step::decode_genesis_source(evidence.genesis.len(), known.is_some()) {
        seal_evidence_step::GenesisSource::DecodeInline => SegmentGenesis::decode(&evidence.genesis).ok_or(SealRefused::Malformed)?,
        seal_evidence_step::GenesisSource::UseKnown => known.cloned().ok_or(SealRefused::UnknownSegment)?,
        seal_evidence_step::GenesisSource::UnknownSegment => return Err(SealRefused::UnknownSegment),
    };
    if genesis.id() != segment {
        return Err(SealRefused::OtherSegment);
    }
    let seal = if seal_evidence_step::seal_has_batch_bytes(evidence.seal.len()) {
        Some(BatchSeal::decode(&evidence.seal).ok_or(SealRefused::Malformed)?)
    } else {
        None
    };
    Ok((genesis, seal))
}

#[cfg(test)]
pub mod tests;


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
        sealed: Some(exact_evidence(&birth.witness)?),
        frame: Some(frame_evidence(&birth.frame)?),
    })
}

/// The singleton Exact birth proof of a fork.
pub fn fork_birth(
    birth: &rtdb_log::sealed_frame::SealedBirth,
) -> rtdb_value::error::Result<proto::ForkBirthEvidence> {
    let facts = &rtdb_frame_evidence::frame_facts::AlignedFacts;
    if birth.forked(facts)?.is_none() { return Err(rtdb_log::seal_pack::malformed()); }
    Ok(proto::ForkBirthEvidence {
        sealed: Some(exact_evidence(&birth.witness)?),
        frame: Some(frame_evidence(&birth.frame)?),
    })
}

pub fn birth_evidence(
    birth: &rtdb_log::sealed_frame::SealedBirth,
) -> rtdb_value::error::Result<proto::BirthEvidence> {
    use proto::birth_evidence::Birth as WireBirth;
    let birth = if birth.is_created() {
        WireBirth::Created(created_birth(birth)?)
    } else {
        WireBirth::Forked(fork_birth(birth)?)
    };
    Ok(proto::BirthEvidence { birth: Some(birth) })
}

/// `birth` as the bytes of the message `rtdb.cell.v1.BirthEvidence`, which a client of `Heads` verifies.
pub fn birth_evidence_bytes(birth: &rtdb_log::sealed_frame::SealedBirth) -> rtdb_value::error::Result<Vec<u8>> {
    Ok(prost::Message::encode_to_vec(&birth_evidence(birth)?))
}

fn segment_replication(genesis: &SegmentGenesis) -> rtdb_log::physical::Replication {
    if genesis.well_formed_with_replication(rtdb_log::physical::Replication::LocalSingleKeeper) {
        rtdb_log::physical::Replication::LocalSingleKeeper
    } else {
        rtdb_log::physical::Replication::Standard
    }
}

pub fn verify_frame(
    frame: &proto::FrameEvidence, sealed: &proto::SealEvidence, position: Lsn,
) -> Result<VerifiedOpening, SealRefused> {
    let (genesis, _) = decode(sealed, None)?;
    verify_frame_with_replication(frame, sealed, position, segment_replication(&genesis))
}

pub fn verify_frame_with_replication(
    frame: &proto::FrameEvidence, sealed: &proto::SealEvidence, position: Lsn,
    replication: rtdb_log::physical::Replication,
) -> Result<VerifiedOpening, SealRefused> {
    use rtdb_frame_evidence::frame_header::{FrameHeader, FrameOpening};
    use rtdb_log::sealed_frame::FrameProof;

    let (genesis, seal) = decode(sealed, None)?;
    if sealed.kind() != proto::SealKind::Exact { return Err(SealRefused::Malformed); }
    let header = FrameHeader::decode(&frame.header).map_err(|_| SealRefused::Malformed)?;
    let record_leaf = frame.record_leaf.as_ref().try_into().map_err(|_| SealRefused::Malformed)?;
    let siblings = frame.siblings.iter().map(|hash| hash.as_ref().try_into().map_err(|_| SealRefused::Malformed))
        .collect::<Result<Vec<_>, _>>()?;
    let proof = FrameProof::new(
        FrameOpening { header, record_leaf },
        rtdb_log::physical::PlainCommitmentPath { index: frame.batch_index, siblings },
        replication,
    );
    proof.verify(&WriterSeal { genesis, seal }, position).map_err(|error| {
        if error.code == rtdb_frame_evidence::errors::REPLICATION_DIFFERS { SealRefused::OtherReplication } else { SealRefused::BadSignature }
    })
}

fn frame_fact_error(error: rtdb_value::error::Anomaly, invalid: SealRefused) -> SealRefused {
    if seal_evidence_step::frame_fact_is_unsupported_extension(error.code == rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED) {
        SealRefused::UnsupportedExtension
    } else {
        invalid
    }
}

/// Opens the frame that binds the requested version, using the signed batch and the path to locate its LSN.
pub fn exact_version_frame(
    database: &[u8], version: rtdb_value::coord::Version,
    sealed: &proto::SealEvidence, frame: &proto::FrameEvidence, facts: &dyn FrameFacts,
) -> Result<VerifiedOpening, SealRefused> {
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    let replication = segment_replication(&genesis);
    if !genesis.well_formed_with_replication(replication) || genesis.log_ref.log.0.to_be_bytes().as_slice() != database {
        return Err(SealRefused::Discontinuous);
    }
    let at = seal_evidence_step::exact_version_frame_lsn(batch.previous_last.0, frame.batch_index)
        .map(Lsn).ok_or(SealRefused::Malformed)?;
    let verified = verify_frame(frame, sealed, at)?;
    let found = facts.home_version(&verified).map_err(|error| frame_fact_error(error, SealRefused::Discontinuous))?;
    if !seal_evidence_step::exact_version_matches(found.0, version.0) {
        return Err(SealRefused::Discontinuous);
    }
    Ok(verified)
}


pub fn verify_created_birth(
    evidence: &proto::CreatedBirthEvidence,
) -> Result<(Birth, SegmentGenesis), SealRefused> {
    let sealed = evidence.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let (genesis, _) = decode(sealed, None)?;
    verify_created_birth_with_replication(evidence, segment_replication(&genesis))
}

pub fn verify_created_birth_with_replication(
    evidence: &proto::CreatedBirthEvidence,
    replication: rtdb_log::physical::Replication,
) -> Result<(Birth, SegmentGenesis), SealRefused> {
    let sealed = evidence.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let frame = evidence.frame.as_ref().ok_or(SealRefused::Malformed)?;
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    replication.refuse_other(&genesis.members).map_err(|_| SealRefused::OtherReplication)?;
    if !seal_evidence_step::created_birth_genesis_valid(
        matches!(genesis.predecessor, rtdb_log::physical::Predecessor::Empty { .. }),
        genesis.well_formed_with_replication(replication),
        batch.last.0,
        genesis.base.0,
        batch.previous_last.0,
        genesis.predecessor_end().0,
    ) {
        return Err(SealRefused::Discontinuous);
    }
    let header = verify_frame_with_replication(frame, sealed, genesis.base, replication)?;
    let birth = header.opening().header.birth().ok_or(SealRefused::Malformed)?;
    let (database, writer_epoch) = birth.created().ok_or(SealRefused::Malformed)?;
    if !seal_evidence_step::created_birth_identity_valid(
        database.0 == genesis.log_ref.log.0.to_be_bytes(),
        database == DatabaseId::default(),
        writer_epoch.0,
    ) {
        return Err(SealRefused::Discontinuous);
    }
    Ok((birth, genesis))
}

pub fn verify_fork_birth(
    evidence: &proto::ForkBirthEvidence,
) -> Result<ForkedBirth, SealRefused> {
    let (birth, _) = verify_fork_birth_with_genesis(evidence)?;
    Ok(birth)
}

pub fn verify_fork_birth_with_genesis(
    evidence: &proto::ForkBirthEvidence,
) -> Result<(ForkedBirth, SegmentGenesis), SealRefused> {
    let sealed = evidence.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let frame = evidence.frame.as_ref().ok_or(SealRefused::Malformed)?;
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    if batch.last != genesis.base || batch.previous_last != genesis.predecessor_end() {
        return Err(SealRefused::Discontinuous);
    }
    let header = verify_frame(frame, sealed, genesis.base)?;
    let facts = &rtdb_frame_evidence::frame_facts::AlignedFacts;
    let birth = facts.birth(&header).map_err(|error| frame_fact_error(error, SealRefused::Malformed))?
        .and_then(Birth::forked).ok_or(SealRefused::Malformed)?;
    // `verify_frame` opened this frame at the genesis base, the only position an import may start at.
    if birth.import_cut().is_some()
        && facts.imported(&header).map_err(|error| frame_fact_error(error, SealRefused::Malformed))?.is_none()
    {
        return Err(SealRefused::Discontinuous);
    }
    if birth.child().0 != genesis.log_ref.log.0.to_be_bytes() { return Err(SealRefused::Discontinuous); }
    Ok((birth, genesis))
}

pub fn verify_birth(
    evidence: &proto::BirthEvidence,
) -> Result<(Birth, SegmentGenesis), SealRefused> {
    use proto::birth_evidence::Birth as WireBirth;
    match evidence.birth.as_ref().ok_or(SealRefused::Malformed)? {
        WireBirth::Created(created) => verify_created_birth(created),
        WireBirth::Forked(forked) => verify_fork_birth_with_genesis(forked)
            .map(|(birth, genesis)| (Birth::Forked(birth), genesis)),
    }
}

/// Verify that `opening` is the filter whose digest the signed birth of the fork holds.
/// The server answers the birth and the opening apart, so a client must do this check: without it, it knows that the fork
/// was filtered, and not which rows the filter left out.
pub fn verify_fork_filter_opening(
    evidence: &proto::ForkBirthEvidence, opening: &proto::ForkFilterOpening,
) -> Result<rtdb_history::fork_scope::ForkScopeFilter, SealRefused> {
    let birth = verify_fork_birth(evidence)?;
    let digest = birth.point().and_then(|point| point.filter).ok_or(SealRefused::Malformed)?;
    let salt = opening.salt.as_ref().try_into().map_err(|_| SealRefused::Malformed)?;
    let proof = rtdb_history::lineage::ForkBirthProof::from_canonical(&opening.canonical_filter, salt).map_err(|_| SealRefused::Malformed)?;
    if !proof.verifies(digest).map_err(|_| SealRefused::Malformed)? { return Err(SealRefused::BadSignature); }
    Ok(proof.into_filter())
}

pub fn restored_record_opening(
    database_id: &Bytes,
    opening: &rtdb_frame_evidence::frame_header::RestoredRecordOpening,
) -> rtdb_value::error::Result<proto::RestoredRecordOpening> {
    let plaintext = opening.plaintext()?;
    Ok(proto::RestoredRecordOpening {
        marker_position: opening.fields.marker_position.0,
        marker_version: Some(opening.fields.marker_version.0),
        cap: Some(proto::Cut {
            database_id: database_id.clone(),
            position: Some(opening.fields.cap_position.0),
            time_micros: opening.fields.cap_time_micros,
        }),
        previous_marker: opening.fields.previous_marker.map(|version| version.0),
        restore_time_micros: opening.fields.restore_time_micros,
        salt: Bytes::copy_from_slice(&opening.salt),
        plaintext: Bytes::from(plaintext),
    })
}

pub fn sealed_restore(
    database_id: &Bytes,
    restore: &rtdb_log::sealed_frame::SealedRestore,
) -> rtdb_value::error::Result<proto::SealedRestore> {
    Ok(proto::SealedRestore {
        sealed: Some(exact_evidence(&restore.sealed)?),
        frame: Some(frame_evidence(&restore.frame)?),
        opening: Some(restored_record_opening(database_id, &restore.opening)?),
    })
}

pub fn last_restore_evidence(
    database_id: &Bytes, restore: &rtdb_log::sealed_frame::SealedRestore,
) -> rtdb_value::error::Result<proto::LastRestoreEvidence> {
    let time_micros = restore.cap_time_micros();
    Ok(proto::LastRestoreEvidence {
        marker: Some(proto::Cut {
            database_id: database_id.clone(),
            position: Some(restore.marker_position().0),
            time_micros,
        }),
        cap: Some(proto::Cut {
            database_id: database_id.clone(),
            position: Some(restore.cap_position().0),
            time_micros,
        }),
        sealed: Some(exact_evidence(&restore.sealed)?),
        frame: Some(frame_evidence(&restore.frame)?),
        opening: Some(restored_record_opening(database_id, &restore.opening)?),
    })
}

fn expected_restored_opening(
    database_id: &[u8],
    opening: &proto::RestoredRecordOpening,
) -> Result<(rtdb_frame_evidence::frame_header::RestoredControlFields, [u8; 32]), SealRefused> {
    use rtdb_frame_evidence::frame_header::RestoredControlFields;
    use rtdb_value::coord::Version;

    let cap = opening.cap.as_ref().ok_or(SealRefused::Malformed)?
        .told().map_err(|_| SealRefused::Malformed)?;
    if cap.database.as_slice() != database_id {
        return Err(SealRefused::Malformed);
    }
    let expected_fields = RestoredControlFields {
        marker_position: Lsn(opening.marker_position),
        marker_version: Version(opening.marker_version.ok_or(SealRefused::Malformed)?),
        cap_position: Version(cap.position),
        cap_time_micros: cap.time_micros,
        previous_marker: opening.previous_marker.map(Version),
        restore_time_micros: opening.restore_time_micros,
    };
    let salt: [u8; 32] = opening.salt.as_ref().try_into().map_err(|_| SealRefused::Malformed)?;
    Ok((expected_fields, salt))
}

pub fn verify_restored_opening(
    database_id: &[u8],
    sealed: &proto::SealEvidence,
    frame: &proto::FrameEvidence,
    opening: &proto::RestoredRecordOpening,
    facts: &dyn FrameFacts,
) -> Result<(rtdb_frame_evidence::frame_header::RestoredControlFields, SegmentGenesis), SealRefused> {
    use rtdb_frame_evidence::frame_header::RestoredRecordOpening;

    let (expected_fields, salt) = expected_restored_opening(database_id, opening)?;
    let parsed = RestoredRecordOpening::from_plaintext(salt, &opening.plaintext)
        .map_err(|_| SealRefused::Malformed)?;
    if parsed.fields != expected_fields {
        return Err(SealRefused::Malformed);
    }
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    let replication = segment_replication(&genesis);
    if !seal_evidence_step::restored_opening_continuity_valid(
        genesis.log_ref.log.0.to_be_bytes().as_slice() == database_id,
        genesis.well_formed_with_replication(replication),
        batch.holds(parsed.fields.marker_position),
    ) {
        return Err(SealRefused::Discontinuous);
    }
    let verified = verify_frame(frame, sealed, parsed.fields.marker_position)?;
    let commitment = facts.restore_commitment(&verified)
        .map_err(|error| frame_fact_error(error, SealRefused::Malformed))?.ok_or(SealRefused::Malformed)?;
    if !parsed.verifies_commitment(&commitment).map_err(|_| SealRefused::Malformed)? {
        return Err(SealRefused::BadSignature);
    }
    Ok((parsed.fields, genesis))
}

pub fn verify_sealed_restore(
    database_id: &[u8], entry: &proto::SealedRestore, facts: &dyn FrameFacts,
) -> Result<(rtdb_frame_evidence::frame_header::RestoredControlFields, SegmentGenesis), SealRefused> {
    let sealed = entry.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let frame = entry.frame.as_ref().ok_or(SealRefused::Malformed)?;
    let opening = entry.opening.as_ref().ok_or(SealRefused::Malformed)?;
    verify_restored_opening(database_id, sealed, frame, opening, facts)
}

/// Verifies a reverse-order page of `SealedRestore` entries, their backward `previous_marker`
/// linkage, and the page's typed `end` (`next_marker`, `birth`, or authenticated `floor`).
///
/// When `start` is `RestoreChainStart::FromHead(last_restore)` (corresponding to a request with
/// `from_marker: None`), the first entry must equal the `HeadEvidence.last_restore` the client
/// verified (or the page must be empty ending at `Birth` if `last_restore` is `None`, or empty
/// ending at an authenticated `Floor` strictly above `last_restore.marker_version`). Once a
/// verified entry has `previous_marker == None`, any further entry is refused as `Discontinuous`
/// and `end` must be `Birth`.
pub fn verify_restore_chain_page(
    database_id: &[u8],
    start: RestoreChainStart<'_>,
    page: &proto::RestoreChainPage,
    facts: &dyn FrameFacts,
) -> Result<(Vec<rtdb_frame_evidence::frame_header::RestoredControlFields>, VerifiedChainEnd), SealRefused> {
    let database = DatabaseId::from_slice(database_id).ok_or(SealRefused::Malformed)?;
    let walk = ChainPage::open(database, start).ok_or(SealRefused::Discontinuous)?;
    read_restore_chain_page(database_id, walk, page, facts)
}

/// Server-side reply self-check for `RestoreChainRequest` -> `RestoreChainPage`, where no separate
/// `HeadEvidence` is in scope for `from_marker: None`. Clients verifying a page must call
/// `verify_restore_chain_page` and pass the issued continuation for every later page.
pub fn verify_restore_chain_reply(
    database_id: &[u8],
    from_marker: Option<u64>,
    page: &proto::RestoreChainPage,
    facts: &dyn FrameFacts,
) -> Result<(Vec<rtdb_frame_evidence::frame_header::RestoredControlFields>, VerifiedChainEnd), SealRefused> {
    let database = DatabaseId::from_slice(database_id).ok_or(SealRefused::Malformed)?;
    let walk = match from_marker {
        Some(marker) => ChainPage::open(database, RestoreChainStart::FromMarker(marker)).ok_or(SealRefused::Discontinuous)?,
        None => ChainPage::unanchored(database),
    };
    read_restore_chain_page(database_id, walk, page, facts)
}

/// Authenticate each record and the claimed end. `ChainPage` alone decides whether they continue the walk.
fn read_restore_chain_page(
    database_id: &[u8],
    walk: ChainPage<'_>,
    page: &proto::RestoreChainPage,
    facts: &dyn FrameFacts,
) -> Result<(Vec<rtdb_frame_evidence::frame_header::RestoredControlFields>, VerifiedChainEnd), SealRefused> {
    use proto::restore_chain_page::End;

    let read = walk
        .read(&page.entries, |entry: &proto::SealedRestore| {
            verify_sealed_restore(database_id, entry, facts).map(|(fields, _)| fields)
        })
        .map_err(|refused| match refused {
            Refused::Entry(error) => error,
            Refused::Chain => SealRefused::Discontinuous,
        })?;
    let claimed = match page.end.as_ref().ok_or(SealRefused::Malformed)? {
        End::NextMarker(marker) => ClaimedEnd::More(*marker),
        End::Birth(_) => ClaimedEnd::Birth,
        End::Floor(floor) => ClaimedEnd::Floor(verify_restorable_floor(database_id, floor, facts)?),
    };
    read.finish(claimed).ok_or(SealRefused::Discontinuous)
}

fn verify_genesis_floor(
    start_position: u64,
    start_time_micros: Option<i64>,
    genesis: &proto::GenesisStart,
) -> Result<u64, SealRefused> {
    if !seal_evidence_step::genesis_floor_header_valid(start_position, start_time_micros.is_some(), genesis.position) {
        return Err(SealRefused::Malformed);
    }
    let chain_matches = match <[u8; 16]>::try_from(genesis.segment_id.as_ref()) {
        Ok(id) => genesis.chain_base.as_ref() == rtdb_log::physical::chain_base(
            rtdb_log::physical::SegmentId(u128::from_be_bytes(id)),
        ).as_slice(),
        Err(_) => false,
    };
    if seal_evidence_step::genesis_floor_chain_valid(genesis.segment_id.len(), genesis.chain_base.len(), chain_matches) {
        Ok(0)
    } else {
        Err(SealRefused::Malformed)
    }
}

fn verify_fork_floor(
    database_id: &[u8],
    start_position: u64,
    start_time_micros: Option<i64>,
    proof: &proto::ForkBirthEvidence,
) -> Result<u64, SealRefused> {
    let birth = verify_fork_birth(proof)?;
    let (position, time_micros) = birth.point()
        .map_or((0, None), |point| (point.cut.basis.version.0, point.time_micros()));
    if !seal_evidence_step::fork_floor_matches(
        birth.child().0.as_slice() == database_id,
        position,
        start_position,
        time_micros,
        start_time_micros,
    ) {
        return Err(SealRefused::Discontinuous);
    }
    Ok(start_position)
}

pub(crate) fn floor_proof(
    floor: &proto::RestorableFloor,
) -> Option<FloorProof<(&proto::SealEvidence, &proto::FrameEvidence), &proto::GenesisStart, &proto::ForkBirthEvidence>> {
    use proto::restorable_floor::Evidence;
    let evidence = floor.evidence.as_ref().map(|evidence| match evidence {
        Evidence::Exact(seal) => FloorProof::Exact(seal),
        Evidence::Genesis(genesis) => FloorProof::Genesis(genesis),
        Evidence::ForkBirth(birth) => FloorProof::Fork(birth),
    });
    seal_evidence_step::read_floor(evidence, floor.exact_frame.as_ref())
}

pub fn verify_restorable_floor(
    database_id: &[u8], floor: &proto::RestorableFloor, facts: &dyn FrameFacts,
) -> Result<u64, SealRefused> {
    let start = floor.cut.as_ref().ok_or(SealRefused::Malformed)?
        .told().map_err(|_| SealRefused::Malformed)?;
    if start.database.as_slice() != database_id {
        return Err(SealRefused::Malformed);
    }
    match floor_proof(floor).ok_or(SealRefused::Malformed)? {
        FloorProof::Exact((exact, frame)) => {
            if !seal_evidence_step::exact_floor_position_valid(start.position) { return Err(SealRefused::Malformed); }
            exact_floor_frame(database_id, start.position, exact, frame, facts)?;
            Ok(start.position)
        }
        FloorProof::Genesis(genesis) => verify_genesis_floor(start.position, start.time_micros, genesis),
        FloorProof::Fork(proof) => verify_fork_floor(database_id, start.position, start.time_micros, proof),
    }
}

pub fn exact_floor_frame(
    database: &[u8], version: u64, sealed: &proto::SealEvidence, frame: &proto::FrameEvidence, facts: &dyn FrameFacts,
) -> Result<Lsn, SealRefused> {
    let frame = exact_version_frame(database, rtdb_value::coord::Version(version), sealed, frame, facts)?;
    Ok(frame.at())
}
