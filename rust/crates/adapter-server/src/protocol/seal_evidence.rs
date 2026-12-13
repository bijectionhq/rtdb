//! Wire evidence for writer seals, fenced cuts and fork births.
//!
//! Writer evidence checks the writer key in the segment genesis and the segment id that genesis digests to.
//! FenceBacked evidence checks the certified cut under trusted keeper identities.

use bytes::Bytes;
use rtdb_adapter_api::evidence::certificate::CutVerifier;
use rtdb_history::frame_facts::{FrameFacts, LineKind, LinePosition, VerifiedOpening};
use rtdb_history::lineage::{Birth, ForkedBirth};
use rtdb_value::coord::{DatabaseId, WriterEpoch};
use logkeeper_contract::{BatchSeal, Checkpoint, DbId, IdentityVerifier, Lsn, RootBasis, SegmentGenesis, SegmentId};
use rtdb_history::writer_evidence::{SealVerificationError, VerifiedSeal};
use rtdb_log::fence_backed::FenceBacked;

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
    /// The evidence carries a placed certificate and the composition installs no cut verifier: it is refused, never accepted
    /// unverified.
    UnsupportedExtension,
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

/// A fork birth's evidence. Its parent certificate, when carried, is encoded by the installed verifier and refused typed
/// without one.
pub fn fork_birth(
    birth: &rtdb_log::sealed_frame::SealedBirth, verifier: Option<&'static dyn CutVerifier>,
) -> rtdb_value::error::Result<proto::ForkBirthEvidence> {
    let facts = verifier.map_or(&rtdb_history::frame_facts::AlignedFacts as &dyn FrameFacts, CutVerifier::frame_facts);
    if birth.forked(facts)?.is_none() { return Err(rtdb_log::seal_pack::malformed()); }
    Ok(proto::ForkBirthEvidence {
        sealed: Some(seal_evidence(&birth.witness.genesis, birth.witness.seal.as_ref(), proto::SealKind::Exact)),
        frame: Some(frame_evidence(&birth.frame)?),
        parent_certificate: birth.parent_certificate.as_ref()
            .map(|certificate| rtdb_adapter_api::evidence::certificate::encode_evidence(certificate, verifier)).transpose()?,
    })
}

pub fn birth_evidence(
    birth: &rtdb_log::sealed_frame::SealedBirth, verifier: Option<&'static dyn CutVerifier>,
) -> rtdb_value::error::Result<proto::BirthEvidence> {
    use proto::birth_evidence::Birth as WireBirth;
    let birth = if birth.is_created() {
        WireBirth::Created(created_birth(birth)?)
    } else {
        WireBirth::Forked(fork_birth(birth, verifier)?)
    };
    Ok(proto::BirthEvidence { birth: Some(birth) })
}

pub fn verify_frame(
    frame: &proto::FrameEvidence, sealed: &proto::SealEvidence, position: Lsn,
) -> Result<VerifiedOpening, SealRefused> {
    use rtdb_history::frame_header::{FrameHeader, FrameOpening};
    use rtdb_log::{sealed_frame::FrameProof, writer_seal::WriterSeal};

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
    proof.verify(&WriterSeal { genesis, seal }, position).map_err(|_| SealRefused::BadSignature)
}

fn frame_fact_error(error: rtdb_value::error::Anomaly, invalid: SealRefused) -> SealRefused {
    if error.code == rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED { SealRefused::UnsupportedExtension } else { invalid }
}

/// Opens the frame that binds the requested version, using the signed batch and the path to locate its LSN.
pub(crate) fn exact_version_frame(
    database: &[u8], version: rtdb_value::coord::Version,
    sealed: &proto::SealEvidence, frame: &proto::FrameEvidence, facts: &dyn FrameFacts,
) -> Result<(VerifiedOpening, LinePosition), SealRefused> {
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    if !genesis.well_formed() || genesis.db.db.0.to_be_bytes().as_slice() != database {
        return Err(SealRefused::Discontinuous);
    }
    let at = batch.previous_last.0.checked_add(1)
        .and_then(|first| first.checked_add(frame.batch_index)).map(Lsn).ok_or(SealRefused::Malformed)?;
    let verified = verify_frame(frame, sealed, at)?;
    let line = facts.line(&verified).map_err(|error| frame_fact_error(error, SealRefused::Discontinuous))?;
    if line.version != version {
        return Err(SealRefused::Discontinuous);
    }
    Ok((verified, line))
}


pub fn verify_created_birth(
    evidence: &proto::CreatedBirthEvidence,
) -> Result<((DatabaseId, WriterEpoch), SegmentGenesis), SealRefused> {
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
    let (database, writer_epoch) = header.opening().header.birth().and_then(Birth::created).ok_or(SealRefused::Malformed)?;
    if database.0 != genesis.db.db.0.to_be_bytes()
        || database == DatabaseId::default()
        || writer_epoch.0 == 0
    {
        return Err(SealRefused::Discontinuous);
    }
    Ok(((database, writer_epoch), genesis))
}

pub fn verify_fork_birth(
    evidence: &proto::ForkBirthEvidence, verifier: Option<&'static dyn CutVerifier>,
) -> Result<ForkedBirth, SealRefused> {
    let (birth, _) = verify_fork_birth_with_genesis(evidence, verifier)?;
    Ok(birth)
}

pub fn verify_fork_birth_with_genesis(
    evidence: &proto::ForkBirthEvidence, verifier: Option<&'static dyn CutVerifier>,
) -> Result<(ForkedBirth, SegmentGenesis), SealRefused> {
    let sealed = evidence.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let frame = evidence.frame.as_ref().ok_or(SealRefused::Malformed)?;
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    if batch.last != genesis.base || batch.previous_last != genesis.predecessor_end() {
        return Err(SealRefused::Discontinuous);
    }
    let header = verify_frame(frame, sealed, genesis.base)?;
    let facts = verifier.map_or(&rtdb_history::frame_facts::AlignedFacts as &dyn FrameFacts, CutVerifier::frame_facts);
    let birth = facts.birth(&header).map_err(|error| frame_fact_error(error, SealRefused::Malformed))?
        .and_then(Birth::forked).ok_or(SealRefused::Malformed)?;
    if birth.child().0 != genesis.db.db.0.to_be_bytes() { return Err(SealRefused::Discontinuous); }
    if let Some(certificate) = &evidence.parent_certificate {
        let verifier = verifier.ok_or(SealRefused::UnsupportedExtension)?;
        let incarnation_lsn = verifier.incarnation(certificate).map_err(|_| SealRefused::Discontinuous)?;
        let mut state = rtdb_adapter_api::evidence::certificate::ClientState::with_verifier(
            verifier,
            rtdb_history::certificate::ClientState { incarnation_lsn, ..Default::default() },
        );
        rtdb_adapter_api::evidence::certificate::verify_fork_birth(evidence, birth.child().0, &mut state)
            .map_err(|_| SealRefused::Discontinuous)?;
    }
    Ok((birth, genesis))
}

/// `F′`, the first version of the own line of the loss successor `database_id` (SHARD-v2 R60 RV2, A6), as its signed `SucceedsLoss`
/// birth places it: the Exact birth batch at the genesis base, its frame opened against the seal, the birth naming the database, and
/// the frame's coordinates placing it above its log position. A restore chain whose oldest
/// entry names `F′` as its predecessor ends at this birth, since no `Restored` frame holds `F′`.
///
pub fn verify_succession_birth(database_id: &[u8], evidence: &proto::ForkBirthEvidence, facts: &dyn FrameFacts) -> Result<u64, SealRefused> {
    let sealed = evidence.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let frame = evidence.frame.as_ref().ok_or(SealRefused::Malformed)?;
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    if batch.last != genesis.base || batch.previous_last != genesis.predecessor_end() {
        return Err(SealRefused::Discontinuous);
    }
    let header = verify_frame(frame, sealed, genesis.base)?;
    let birth = facts.birth(&header).map_err(|error| frame_fact_error(error, SealRefused::Malformed))?
        .and_then(Birth::forked).ok_or(SealRefused::Malformed)?;
    if birth.child().0 != genesis.db.db.0.to_be_bytes() || birth.child().0.as_slice() != database_id {
        return Err(SealRefused::Discontinuous);
    }
    facts.succession_first(&header).map_err(|error| frame_fact_error(error, SealRefused::Discontinuous))?
        .map(|first| first.0).ok_or(SealRefused::Discontinuous)
}

pub fn verify_birth(
    evidence: &proto::BirthEvidence, verifier: Option<&'static dyn CutVerifier>,
) -> Result<(Birth, SegmentGenesis), SealRefused> {
    use proto::birth_evidence::Birth as WireBirth;
    match evidence.birth.as_ref().ok_or(SealRefused::Malformed)? {
        WireBirth::Created(created) => verify_created_birth(created)
            .map(|((database, writer_epoch), genesis)| (Birth::Created { database, writer_epoch }, genesis)),
        WireBirth::Forked(forked) => verify_fork_birth_with_genesis(forked, verifier)
            .map(|(birth, genesis)| (Birth::Forked(birth), genesis)),
    }
}

pub fn verify_fork_filter_opening(
    evidence: &proto::ForkBirthEvidence, opening: &proto::ForkFilterOpening, verifier: Option<&'static dyn CutVerifier>,
) -> Result<rtdb_history::fork_filter::ForkFilter, SealRefused> {
    use rtdb_history::lineage::{ForkFilterOpening};
    use rtdb_history::fork_filter::ForkFilter;

    let birth = verify_fork_birth(evidence, verifier)?;
    let digest = birth.point().and_then(|point| point.filter).ok_or(SealRefused::Malformed)?;
    let filter = ForkFilter::from_split_bytes(&opening.canonical_filter).map_err(|_| SealRefused::Malformed)?;
    let salt = opening.salt.as_ref().try_into().map_err(|_| SealRefused::Malformed)?;
    let opening = ForkFilterOpening { filter, salt };
    if !opening.verifies(digest).map_err(|_| SealRefused::Malformed)? { return Err(SealRefused::BadSignature); }
    Ok(opening.filter)
}

pub fn restored_record_opening(
    database_id: &Bytes,
    opening: &rtdb_history::frame_header::RestoredRecordOpening,
) -> rtdb_value::error::Result<proto::RestoredRecordOpening> {
    let plaintext = opening.plaintext()?;
    Ok(proto::RestoredRecordOpening {
        marker_position: opening.fields.marker_position.0,
        marker_version: Some(opening.fields.marker_version.0),
        cap: Some(proto::Cut {
            database_id: database_id.clone(),
            position: opening.fields.cap_position.0,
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
        sealed: Some(seal_evidence(&restore.sealed.genesis, restore.sealed.seal.as_ref(), proto::SealKind::Exact)),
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
            position: restore.marker_position().0,
            time_micros,
        }),
        cap: Some(proto::Cut {
            database_id: database_id.clone(),
            position: restore.cap_position().0,
            time_micros,
        }),
        sealed: Some(seal_evidence(&restore.sealed.genesis, restore.sealed.seal.as_ref(), proto::SealKind::Exact)),
        frame: Some(frame_evidence(&restore.frame)?),
        opening: Some(restored_record_opening(database_id, &restore.opening)?),
    })
}

pub fn verify_restored_opening(
    database_id: &[u8],
    sealed: &proto::SealEvidence,
    frame: &proto::FrameEvidence,
    opening: &proto::RestoredRecordOpening,
    facts: &dyn FrameFacts,
) -> Result<(rtdb_history::frame_header::RestoredControlFields, SegmentGenesis), SealRefused> {
    use rtdb_history::frame_header::{RestoredControlFields, RestoredRecordOpening};
    use rtdb_value::coord::Version;

    let cap = opening.cap.as_ref()
        .filter(|cap| cap.database_id.as_ref() == database_id)
        .ok_or(SealRefused::Malformed)?;
    let expected_fields = RestoredControlFields {
        marker_position: Lsn(opening.marker_position),
        marker_version: Version(opening.marker_version.ok_or(SealRefused::Malformed)?),
        cap_position: Version(cap.position),
        cap_time_micros: cap.time_micros,
        previous_marker: opening.previous_marker.map(Version),
        restore_time_micros: opening.restore_time_micros,
    };
    let salt: [u8; 32] = opening.salt.as_ref().try_into().map_err(|_| SealRefused::Malformed)?;
    let parsed = RestoredRecordOpening::from_plaintext(salt, &opening.plaintext)
        .map_err(|_| SealRefused::Malformed)?;
    if parsed.fields != expected_fields {
        return Err(SealRefused::Malformed);
    }
    let (genesis, batch) = decode(sealed, None)?;
    let batch = batch.ok_or(SealRefused::Malformed)?;
    if genesis.db.db.0.to_be_bytes().as_slice() != database_id
        || !genesis.well_formed()
        || !batch.holds(parsed.fields.marker_position)
    {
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
) -> Result<(rtdb_history::frame_header::RestoredControlFields, SegmentGenesis), SealRefused> {
    let sealed = entry.sealed.as_ref().ok_or(SealRefused::Malformed)?;
    let frame = entry.frame.as_ref().ok_or(SealRefused::Malformed)?;
    let opening = entry.opening.as_ref().ok_or(SealRefused::Malformed)?;
    verify_restored_opening(database_id, sealed, frame, opening, facts)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VerifiedChainEnd {
    More(u64),
    Birth,
    Floor(u64),
    /// The chain reached a loss successor's signed birth, whose first version `F′` the oldest entry names as its predecessor
    /// (SHARD-v2 R60 RV2).
    Succession(u64),
}

/// How a client anchors the first entry of a `RestoreChainPage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreChainStart<'a> {
    /// Page requested with `from_marker: None`, bound to the `HeadEvidence.last_restore`
    /// the client verified (`None` when the verified head carried no restore).
    FromHead(Option<&'a rtdb_history::frame_header::RestoredControlFields>),
    /// Page requested with `from_marker: Some(marker)` (for example `VerifiedChainEnd::More(next)`).
    FromMarker(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExpectedLink<'a> {
    /// Outbound server reply validation for `from_marker: None`, where no `HeadEvidence` is in scope.
    UnanchoredFirst,
    /// First entry must equal the verified `HeadEvidence.last_restore` (or empty `Floor` above it).
    Head(&'a rtdb_history::frame_header::RestoredControlFields),
    /// Next entry must be at this nonzero marker position (or `NextMarker`/`Floor` for it).
    Marker(u64),
    /// Chain reached birth (either verified `last_restore` was `None`, or a verified entry had
    /// `previous_marker == None`). Any further entry is refused and `End` must be `Birth`.
    Birth,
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
    verifier: Option<&'static dyn CutVerifier>,
    facts: &dyn FrameFacts,
) -> Result<(Vec<rtdb_history::frame_header::RestoredControlFields>, VerifiedChainEnd), SealRefused> {
    let expected = match start {
        RestoreChainStart::FromHead(Some(last_restore)) => ExpectedLink::Head(last_restore),
        RestoreChainStart::FromHead(None) => ExpectedLink::Birth,
        RestoreChainStart::FromMarker(marker) => ExpectedLink::Marker(marker),
    };
    verify_restore_chain_page_with(database_id, expected, page, verifier, facts)
}

/// Server-side reply self-check for `RestoreChainRequest` -> `RestoreChainPage`, where no separate
/// `HeadEvidence` is in scope for `from_marker: None`. Clients verifying a page must call
/// `verify_restore_chain_page` with `RestoreChainStart::FromHead` or `RestoreChainStart::FromMarker`.
pub(super) fn verify_restore_chain_reply(
    database_id: &[u8],
    from_marker: Option<u64>,
    page: &proto::RestoreChainPage,
    verifier: Option<&'static dyn CutVerifier>,
    facts: &dyn FrameFacts,
) -> Result<(Vec<rtdb_history::frame_header::RestoredControlFields>, VerifiedChainEnd), SealRefused> {
    let expected = match from_marker {
        Some(marker) => ExpectedLink::Marker(marker),
        None => ExpectedLink::UnanchoredFirst,
    };
    verify_restore_chain_page_with(database_id, expected, page, verifier, facts)
}

fn verify_restore_chain_page_with(
    database_id: &[u8],
    mut expected: ExpectedLink<'_>,
    page: &proto::RestoreChainPage,
    verifier: Option<&'static dyn CutVerifier>,
    facts: &dyn FrameFacts,
) -> Result<(Vec<rtdb_history::frame_header::RestoredControlFields>, VerifiedChainEnd), SealRefused> {
    use proto::restore_chain_page::End;

    match expected {
        ExpectedLink::Marker(0) => return Err(SealRefused::Discontinuous),
        ExpectedLink::Head(head) if !head.valid() => return Err(SealRefused::Malformed),
        _ => {}
    }

    let mut verified = Vec::with_capacity(page.entries.len());
    for entry in &page.entries {
        let (fields, _) = verify_sealed_restore(database_id, entry, facts)?;
        match expected {
            ExpectedLink::UnanchoredFirst => {}
            ExpectedLink::Head(head) if fields == *head => {}
            ExpectedLink::Marker(marker) if fields.marker_version.0 == marker => {}
            ExpectedLink::Head(_) | ExpectedLink::Marker(_) | ExpectedLink::Birth => {
                return Err(SealRefused::Discontinuous);
            }
        }
        expected = match fields.previous_marker {
            Some(prev) => ExpectedLink::Marker(prev.0),
            None => ExpectedLink::Birth,
        };
        verified.push(fields);
    }
    let end = match page.end.as_ref().ok_or(SealRefused::Malformed)? {
        End::NextMarker(next) => {
            if *next == 0 || verified.is_empty() || expected != ExpectedLink::Marker(*next) {
                return Err(SealRefused::Discontinuous);
            }
            VerifiedChainEnd::More(*next)
        }
        End::Birth(_) => {
            if !matches!(expected, ExpectedLink::Birth | ExpectedLink::UnanchoredFirst) {
                return Err(SealRefused::Discontinuous);
            }
            VerifiedChainEnd::Birth
        }
        End::Succession(birth) => {
            let first = verify_succession_birth(database_id, birth, facts)?;
            if expected != ExpectedLink::Marker(first) {
                return Err(SealRefused::Discontinuous);
            }
            VerifiedChainEnd::Succession(first)
        }
        End::Floor(floor) => {
            let floor_pos = verify_restorable_floor(database_id, floor, verifier, facts)?;
            match expected {
                ExpectedLink::Marker(stopped_at) if stopped_at < floor_pos => {}
                ExpectedLink::Head(head) if head.marker_version.0 < floor_pos => {}
                ExpectedLink::UnanchoredFirst if floor_pos > 1 => {}
                _ => return Err(SealRefused::Discontinuous),
            }
            VerifiedChainEnd::Floor(floor_pos)
        }
    };
    Ok((verified, end))
}

pub fn verify_restorable_floor(
    database_id: &[u8], floor: &proto::RestorableFloor, verifier: Option<&'static dyn CutVerifier>, facts: &dyn FrameFacts,
) -> Result<u64, SealRefused> {
    use proto::restorable_floor::Evidence;

    let start = floor.cut.as_ref()
        .filter(|cut| cut.database_id.as_ref() == database_id)
        .ok_or(SealRefused::Malformed)?;
    match (floor.evidence.as_ref().ok_or(SealRefused::Malformed)?, floor.exact_frame.as_ref()) {
        (Evidence::Exact(exact), Some(frame)) if start.position > 0 => {
            exact_floor_frame(database_id, start.position, exact, frame, facts)?;
            Ok(start.position)
        }
        (Evidence::Genesis(genesis), None) if start.position == 0 && start.time_micros.is_none() && genesis.position == 0 => {
            match <[u8; 16]>::try_from(genesis.segment_id.as_ref()) {
                Ok(id) if genesis.chain_base.as_ref() == logkeeper_contract::chain_base(
                    logkeeper_contract::SegmentId(u128::from_be_bytes(id))).as_slice() => Ok(0),
                Err(_) if genesis.segment_id.is_empty() && genesis.chain_base.is_empty() => Ok(0),
                _ => Err(SealRefused::Malformed),
            }
        }
        (Evidence::ForkBirth(proof), None) => {
            let birth = verify_fork_birth(proof, verifier)?;
            let (position, time_micros) = birth.point()
                .map_or((0, None), |point| (point.cut.basis.version.0, point.time_micros()));
            if birth.child().0.as_slice() != database_id
                || position != start.position
                || time_micros != start.time_micros
            {
                return Err(SealRefused::Discontinuous);
            }
            Ok(start.position)
        }
        _ => Err(SealRefused::Malformed),
    }
}

pub(crate) fn exact_floor_frame(
    database: &[u8], version: u64, sealed: &proto::SealEvidence, frame: &proto::FrameEvidence, facts: &dyn FrameFacts,
) -> Result<Lsn, SealRefused> {
    let (frame, line) = exact_version_frame(database, rtdb_value::coord::Version(version), sealed, frame, facts)?;
    if line.kind != LineKind::Anchor {
        return Err(SealRefused::Discontinuous);
    }
    Ok(frame.at())
}
