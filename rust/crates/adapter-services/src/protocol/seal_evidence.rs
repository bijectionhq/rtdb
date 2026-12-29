//! Wire evidence of committed packets, and the checks that this node makes of a reply before it leaves.
//!
//! The log proves a packet as a whole. A reply shows one frame of it: the payload that was appended, the tags of the whole
//! batch, and the genesis and the writer's seal that the proof of the packet carries. Whoever sends a packet has asked the
//! log about it, so nothing here asks the log.

use bytes::Bytes;
use rtdb_adapter_api::evidence::{certificate::{encode_frame, sealed_frame}, commit};
use rtdb_cell_registers::standing::KeptSeal;
use rtdb_frame_evidence::certificate::{Invalid, MAX_GENESIS_BYTES, SealedFrame};
use rtdb_frame_evidence::chain_page::{ChainPage, ClaimedEnd, Refused};
pub use rtdb_frame_evidence::chain_page::{RestoreChainStart, RestoreContinuation, VerifiedChainEnd};
use rtdb_frame_evidence::frame_facts::{AlignedFacts, FrameFacts, VerifiedOpening};
use rtdb_frame_evidence::frame_header::{FrameOpening, RestoredControlFields, RestoredRecordOpening};
use rtdb_frame_evidence::stored_frame::StoredFrame;
use rtdb_frame_evidence::writer_evidence::WriterSegment;
use rtdb_history::lineage::{Birth, ForkedBirth};
use rtdb_log::CommittedPacket;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, Version};
use rtdb_value::error::{Anomaly, Result};

use crate::protocol::proto;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "The loop invariant bounds both indices.")]
mod seal_evidence_step;
pub(crate) use seal_evidence_step::same_evidence_bytes;
pub(crate) use seal_evidence_step::{FloorProof, write_floor};

/// The first record of a log, which states the birth of its database.
pub(crate) const BIRTH: Lsn = Lsn(1);

fn malformed() -> Anomaly { Invalid::Malformed.anomaly() }

/// The frame at `at` of `packet` under the seal of its batch. Every frame that a reply shows is built here.
pub fn committed_frame(packet: &CommittedPacket, at: Lsn) -> Result<SealedFrame> {
    let (genesis, seal) = packet.proof().sealed_batch().ok_or_else(malformed)?;
    let (payload, path) = packet.frame_opening(at).ok_or_else(malformed)?;
    Ok(SealedFrame { genesis, seal, payload, path })
}

/// A frame as a reply shows it, with what shows that its batch committed.
pub struct ExactFrame {
    pub sealed: proto::SealEvidence,
    pub frame: proto::FrameEvidence,
    pub commit: proto::CommitProof,
}

pub fn exact_frame(packet: &CommittedPacket, at: Lsn) -> Result<ExactFrame> {
    let (sealed, frame) = encode_frame(&committed_frame(packet, at)?)?;
    Ok(ExactFrame { sealed, frame, commit: commit::to_wire(packet.proof()) })
}

/// The place of the frame that made `version`. A control frame after it repeats the version.
pub fn frame_of_version(packet: &CommittedPacket, version: Version) -> Option<Lsn> {
    (packet.first().0..=packet.last().0).zip(packet.frames())
        .find_map(|(at, frame)| seal_evidence_step::version_candidate(at, frame.cut.version().0, version.0))
        .map(Lsn)
}

/// The public opening of the frame at `at`.
pub fn opening_at(packet: &CommittedPacket, at: Lsn) -> Result<FrameOpening> {
    Ok(StoredFrame::decode(&packet.frame(at).ok_or_else(malformed)?.body)?.opening)
}

/// The opening of the birth that `packet` holds.
pub fn birth_opening(packet: &CommittedPacket) -> Result<FrameOpening> { opening_at(packet, BIRTH) }

/// The birth that `packet` holds.
pub fn birth_of(packet: &CommittedPacket) -> Result<Birth> {
    birth_opening(packet)?.header.birth().ok_or_else(malformed)
}

/// The signed receipt of a park, as the seal of the batch that ends at the parked cut. `None` for a proof of another form.
pub fn parked_seal(kept: &KeptSeal) -> Option<proto::SealEvidence> {
    let (genesis, seal) = kept.proof().sealed_batch()?;
    let mut signed = Vec::new();
    seal.put(&mut signed);
    Some(proto::SealEvidence {
        proof: Some(proto::CommitProof::batch(&genesis.id().0.to_be_bytes(), &genesis.bytes(), &signed)),
        kind: proto::SealKind::Exact.into(),
    })
}

/// The writer's signed tip as an answer below it carries it.
pub fn signed_cut(tip: &CommittedPacket) -> Result<proto::SignedCut> {
    let ExactFrame { sealed, frame, .. } = exact_frame(tip, tip.last())?;
    Ok(proto::SignedCut { proof: sealed.proof, frame: Some(frame) })
}

fn created_birth(packet: &CommittedPacket) -> Result<proto::CreatedBirthEvidence> {
    let ExactFrame { sealed, frame, .. } = exact_frame(packet, BIRTH)?;
    Ok(proto::CreatedBirthEvidence { sealed: Some(sealed), frame: Some(frame) })
}

/// The birth of a fork. A packet that holds another birth is refused.
pub fn fork_birth(packet: &CommittedPacket) -> Result<proto::ForkBirthEvidence> {
    birth_of(packet)?.forked().ok_or_else(malformed)?;
    let ExactFrame { sealed, frame, .. } = exact_frame(packet, BIRTH)?;
    Ok(proto::ForkBirthEvidence { sealed: Some(sealed), frame: Some(frame) })
}

pub fn birth_evidence(packet: &CommittedPacket) -> Result<proto::BirthEvidence> {
    use proto::birth_evidence::Birth as Wire;
    let birth = match birth_of(packet)? {
        Birth::Created { .. } => Wire::Created(created_birth(packet)?),
        Birth::Forked(_) => Wire::Forked(fork_birth(packet)?),
    };
    Ok(proto::BirthEvidence { birth: Some(birth) })
}

/// `packet` as the bytes of the message `rtdb.peer.observation.v1.BirthEvidence`, which a client of `Heads` verifies.
pub fn birth_evidence_bytes(packet: &CommittedPacket) -> Result<Vec<u8>> {
    Ok(prost::Message::encode_to_vec(&birth_evidence(packet)?))
}

fn restored_cut(database_id: &Bytes, position: u64, time_micros: Option<i64>) -> proto::Cut {
    proto::Cut { database_id: database_id.clone(), position: Some(position), time_micros }
}

pub fn restored_record_opening(database_id: &Bytes, opening: &RestoredRecordOpening) -> Result<proto::RestoredRecordOpening> {
    let fields = &opening.fields;
    Ok(proto::RestoredRecordOpening {
        marker_position: fields.marker_position.0,
        marker_version: Some(fields.marker_version.0),
        cap: Some(restored_cut(database_id, fields.cap_position.0, fields.cap_time_micros)),
        previous_marker: fields.previous_marker.map(|version| version.0),
        restore_time_micros: fields.restore_time_micros,
        salt: Bytes::copy_from_slice(&opening.salt),
        plaintext: Bytes::from(opening.plaintext()?),
    })
}

/// The restore frame that `opening` opens, which `packet` holds.
pub fn sealed_restore(database_id: &Bytes, packet: &CommittedPacket, opening: &RestoredRecordOpening) -> Result<proto::SealedRestore> {
    let ExactFrame { sealed, frame, .. } = exact_frame(packet, opening.fields.marker_position)?;
    Ok(proto::SealedRestore {
        sealed: Some(sealed), frame: Some(frame), opening: Some(restored_record_opening(database_id, opening)?),
    })
}

pub fn last_restore_evidence(
    database_id: &Bytes, packet: &CommittedPacket, opening: &RestoredRecordOpening,
) -> Result<proto::LastRestoreEvidence> {
    let proto::SealedRestore { sealed, frame, opening: opened } = sealed_restore(database_id, packet, opening)?;
    let fields = &opening.fields;
    let (marker, cap) = seal_evidence_step::restore_coordinates(
        fields.marker_position.0, fields.cap_position.0, fields.cap_time_micros,
    );
    Ok(proto::LastRestoreEvidence {
        marker: Some(restored_cut(database_id, marker.0, marker.1)),
        cap: Some(restored_cut(database_id, cap.0, cap.1)),
        sealed, frame, opening: opened,
    })
}

/// A shown frame that its writer's seal holds. That the cell certified the writer is for the client to check.
pub struct OpenedEvidence {
    pub sealed: SealedFrame,
    pub opening: VerifiedOpening,
}

impl OpenedEvidence {
    pub fn cell(&self) -> &str { self.sealed.genesis.log_ref.cluster.as_str() }

    pub fn pool(&self) -> &str { self.sealed.genesis.log_ref.owner.group.as_str() }

    pub fn database(&self) -> [u8; 16] { self.sealed.genesis.log_ref.log.0.to_be_bytes() }

    pub fn at(&self) -> Lsn { self.opening.at() }
}

fn required<T>(field: Option<&T>) -> Result<&T> {
    seal_evidence_step::required_field(field).map_err(|()| malformed())
}

pub fn verify_frame(sealed: &proto::SealEvidence, frame: &proto::FrameEvidence) -> Result<OpenedEvidence> {
    let sealed = sealed_frame(sealed, frame)?;
    let opening = sealed.verified_opening().map_err(Invalid::anomaly)?;
    Ok(OpenedEvidence { sealed, opening })
}

/// Opens the frame that made `version` in `database`.
pub fn exact_version_frame(
    database: &[u8], version: Version, sealed: &proto::SealEvidence, frame: &proto::FrameEvidence, facts: &dyn FrameFacts,
) -> Result<OpenedEvidence> {
    let opened = verify_frame(sealed, frame)?;
    if !same_evidence_bytes(opened.database().as_slice(), database) || facts.home_version(&opened.opening)? != version {
        return Err(Invalid::SingleLog.anomaly());
    }
    Ok(opened)
}

fn verify_created_birth(evidence: &proto::CreatedBirthEvidence) -> Result<(Birth, OpenedEvidence)> {
    let opened = verify_frame(required(evidence.sealed.as_ref())?, required(evidence.frame.as_ref())?)?;
    let birth = opened.sealed.birth(&AlignedFacts)?;
    let (database, writer_epoch) = birth.created().ok_or_else(malformed)?;
    if !seal_evidence_step::created_birth_identity_valid(
        database.0 == opened.database(), database == DatabaseId::default(), writer_epoch.0,
    ) {
        return Err(Invalid::Identity.anomaly());
    }
    Ok((birth, opened))
}

pub(crate) fn opened_fork_birth(evidence: &proto::ForkBirthEvidence) -> Result<(ForkedBirth, OpenedEvidence)> {
    let opened = verify_frame(required(evidence.sealed.as_ref())?, required(evidence.frame.as_ref())?)?;
    Ok((opened.sealed.forked_birth(&AlignedFacts)?, opened))
}

pub fn verify_fork_birth(evidence: &proto::ForkBirthEvidence) -> Result<ForkedBirth> {
    opened_fork_birth(evidence).map(|(birth, _)| birth)
}

pub fn verify_birth(evidence: &proto::BirthEvidence) -> Result<(Birth, OpenedEvidence)> {
    use proto::birth_evidence::Birth as Wire;
    match required(evidence.birth.as_ref())? {
        Wire::Created(created) => verify_created_birth(created),
        Wire::Forked(forked) => opened_fork_birth(forked).map(|(birth, opened)| (Birth::Forked(birth), opened)),
    }
}

/// The last position of the batch of `database` that `sealed` shows without a frame. The seal must be exact. A writer signs it
/// before a quorum holds the batch, so it does not show a commit: the caller reads the log up to this position, or took the
/// seal from it.
pub fn batch_end(database: &DatabaseId, sealed: &proto::SealEvidence) -> Result<Lsn> {
    let [segment, genesis, seal] = sealed.batch_fields().ok_or_else(malformed)?;
    let segment = segment.try_into().map_err(|_| malformed())?;
    if !seal_evidence_step::batch_admissible(sealed.kind() == proto::SealKind::Exact, genesis.len(), MAX_GENESIS_BYTES) { return Err(malformed()); }
    let batch = WriterSegment::decode(database.0, segment, genesis).and_then(|writer| writer.verify(seal)).map_err(Invalid::anomaly)?;
    Ok(Lsn(batch.end()))
}

/// The fields that a wire opening states of a restore of `database_id`, with its salt.
fn stated_restore(database_id: &[u8], opening: &proto::RestoredRecordOpening) -> Result<(RestoredControlFields, [u8; 32])> {
    let cap = required(opening.cap.as_ref())?.told().map_err(|_| malformed())?;
    if !same_evidence_bytes(cap.database.as_slice(), database_id) { return Err(malformed()); }
    let fields = RestoredControlFields {
        marker_position: Lsn(opening.marker_position),
        marker_version: Version(opening.marker_version.ok_or_else(malformed)?),
        cap_position: Version(cap.position),
        cap_time_micros: cap.time_micros,
        previous_marker: opening.previous_marker.map(Version),
        restore_time_micros: opening.restore_time_micros,
    };
    Ok((fields, opening.salt.as_ref().try_into().map_err(|_| malformed())?))
}

pub fn verify_restored_opening(
    database_id: &[u8], sealed: &proto::SealEvidence, frame: &proto::FrameEvidence, opening: &proto::RestoredRecordOpening,
    facts: &dyn FrameFacts,
) -> Result<(RestoredControlFields, OpenedEvidence)> {
    let (stated, salt) = stated_restore(database_id, opening)?;
    let parsed = RestoredRecordOpening::from_plaintext(salt, &opening.plaintext).map_err(|_| malformed())?;
    if parsed.fields != stated { return Err(malformed()); }
    let opened = verify_frame(sealed, frame)?;
    if !seal_evidence_step::restored_opening_placed(
        opened.database().as_slice() == database_id, opened.at().0, parsed.fields.marker_position.0,
    ) {
        return Err(Invalid::SingleLog.anomaly());
    }
    let commitment = facts.restore_commitment(&opened.opening)?.ok_or_else(malformed)?;
    if !parsed.verifies_commitment(&commitment)? { return Err(Invalid::Seal.anomaly()); }
    Ok((parsed.fields, opened))
}

pub fn verify_sealed_restore(
    database_id: &[u8], entry: &proto::SealedRestore, facts: &dyn FrameFacts,
) -> Result<(RestoredControlFields, OpenedEvidence)> {
    verify_restored_opening(
        database_id, required(entry.sealed.as_ref())?, required(entry.frame.as_ref())?, required(entry.opening.as_ref())?, facts,
    )
}

fn discontinuous() -> Anomaly { Invalid::Downgrade.anomaly() }

/// Verifies a reverse-order page of `SealedRestore` entries, their backward `previous_marker`
/// linkage, and the page's typed `end` (`next_marker`, `birth`, or authenticated `floor`).
///
/// When `start` is `RestoreChainStart::FromHead(last_restore)` (corresponding to a request with
/// `from_marker: None`), the first entry must equal the `HeadEvidence.last_restore` the client
/// verified (or the page must be empty ending at `Birth` if `last_restore` is `None`, or empty
/// ending at an authenticated `Floor` strictly above `last_restore.marker_version`). Once a
/// verified entry has `previous_marker == None`, any further entry is refused and `end` must be `Birth`.
pub fn verify_restore_chain_page(
    database_id: &[u8], start: RestoreChainStart<'_>, page: &proto::RestoreChainPage, facts: &dyn FrameFacts,
) -> Result<(Vec<RestoredControlFields>, VerifiedChainEnd)> {
    let database = DatabaseId::from_slice(database_id).ok_or_else(malformed)?;
    let walk = ChainPage::open(database, start).ok_or_else(discontinuous)?;
    read_restore_chain_page(database_id, walk, page, facts)
}

/// Server-side reply self-check for `RestoreChainRequest` -> `RestoreChainPage`, where no separate
/// `HeadEvidence` is in scope for `from_marker: None`. Clients verifying a page must call
/// `verify_restore_chain_page` and pass the issued continuation for every later page.
pub fn verify_restore_chain_reply(
    database_id: &[u8], from_marker: Option<u64>, page: &proto::RestoreChainPage, facts: &dyn FrameFacts,
) -> Result<(Vec<RestoredControlFields>, VerifiedChainEnd)> {
    let database = DatabaseId::from_slice(database_id).ok_or_else(malformed)?;
    let walk = match from_marker {
        Some(marker) => ChainPage::open(database, RestoreChainStart::FromMarker(marker)).ok_or_else(discontinuous)?,
        None => ChainPage::unanchored(database),
    };
    read_restore_chain_page(database_id, walk, page, facts)
}

/// Authenticate each record and the claimed end. `ChainPage` alone decides whether they continue the walk.
fn read_restore_chain_page(
    database_id: &[u8], walk: ChainPage<'_>, page: &proto::RestoreChainPage, facts: &dyn FrameFacts,
) -> Result<(Vec<RestoredControlFields>, VerifiedChainEnd)> {
    use proto::restore_chain_page::End;

    let read = walk
        .read(&page.entries, |entry: &proto::SealedRestore| verify_sealed_restore(database_id, entry, facts).map(|(fields, _)| fields))
        .map_err(|refused| match refused {
            Refused::Entry(error) => error,
            Refused::Chain => discontinuous(),
        })?;
    let claimed = match required(page.end.as_ref())? {
        End::NextMarker(marker) => ClaimedEnd::More(*marker),
        End::Birth(_) => ClaimedEnd::Birth,
        End::Floor(floor) => ClaimedEnd::Floor(verify_restorable_floor(database_id, floor, facts)?.position),
    };
    read.finish(claimed).ok_or_else(discontinuous)
}

fn verify_fork_floor(database_id: &[u8], position: u64, time_micros: Option<i64>, proof: &proto::ForkBirthEvidence) -> Result<()> {
    let birth = verify_fork_birth(proof)?;
    let (born, born_at) = birth.point().map_or((0, None), |point| (point.cut.basis.version().0, point.time_micros()));
    if !seal_evidence_step::fork_floor_matches(birth.child().0.as_slice() == database_id, born, position, born_at, time_micros) {
        return Err(Invalid::Identity.anomaly());
    }
    Ok(())
}

fn floor_proof(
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

/// A floor whose evidence proves it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedFloor {
    /// The version that the history begins at.
    pub position: u64,
    /// The record that made this version. `None` where the database was born at its floor.
    pub made_at: Option<Lsn>,
}

pub fn verify_restorable_floor(database_id: &[u8], floor: &proto::RestorableFloor, facts: &dyn FrameFacts) -> Result<VerifiedFloor> {
    let start = required(floor.cut.as_ref())?.told().map_err(|_| malformed())?;
    if start.database.as_slice() != database_id { return Err(malformed()); }
    let made_at = match floor_proof(floor).ok_or_else(malformed)? {
        FloorProof::Exact((exact, frame)) => {
            if !seal_evidence_step::exact_floor_position_valid(start.position) { return Err(malformed()); }
            Some(exact_version_frame(database_id, Version(start.position), exact, frame, facts)?.at())
        }
        FloorProof::Genesis(genesis) => {
            if !seal_evidence_step::genesis_floor_valid(start.position, start.time_micros.is_some(), genesis.position) {
                return Err(malformed());
            }
            None
        }
        FloorProof::Fork(proof) => {
            verify_fork_floor(database_id, start.position, start.time_micros, proof)?;
            None
        }
    };
    Ok(VerifiedFloor { position: start.position, made_at })
}

#[cfg(test)]
pub mod test_log;
#[cfg(test)]
mod tests;
