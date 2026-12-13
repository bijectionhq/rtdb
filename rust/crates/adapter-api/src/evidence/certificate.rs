//! Authenticated Home cut evidence for the adapter wire.

use bytes::Bytes;
use rtdb_typed::query::{ScanCertificateOpening, ScanPredecessor};
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use rtdb_history::{
    certificate::{self as core, ClientState as HistoryState, CutEvidence, Invalid, ReadKind, SealedFrame, Selection,
        Verdict, Verified},
    mark_fold::FoldLeaf,
    merkle::RangeProof,
};
use rtdb_value::{cell::CellRange, coord::Lsn, error::{Anomaly, Code, Kind, Result, UnsupportedKind}};

use crate::data::v1::{self as proto, cut_certificate::Opening};

pub use rtdb_history::errors::CERTIFICATE_INVALID;
pub use rtdb_history::certificate::{OwnerIdentity, VerifiedBoundary};



pub const UNSUPPORTED_CUT_EXTENSION: Code =
    Code::new("rtdb.adapter/unsupported-cut-extension", Kind::Unsupported(UnsupportedKind::Unsupported));




pub(crate) fn unsupported_extension() -> Anomaly {
    Anomaly::from_code(UNSUPPORTED_CUT_EXTENSION, "The cut requires an installed cut verifier")
}

/// Evidence verification for an ordered client stream.
#[derive(Clone)]
pub struct ClientState {
    pub history: HistoryState,
    keepers: Option<std::sync::Arc<dyn core::IdentityVerifier>>,
}

impl Default for ClientState {
    fn default() -> Self {
        Self { history: HistoryState::default(), keepers: None }
    }
}

impl ClientState {
    /// Installs the cell keeper verifier required to admit signed idle Beacon evidence.
    pub fn with_keeper_verifier(mut self, verifier: std::sync::Arc<dyn core::IdentityVerifier>) -> Self {
        self.keepers = Some(verifier);
        self
    }



}



/// The authenticated Exact Applied address.
#[derive(Debug)]
pub struct AppliedOpening {
    pub version: u64,
    pub time: i64,
    pub owner: u32,
}

/// Opens the frame of an Exact Applied reply and verifies that it names the cut.
pub fn exact_applied_frame(
    applied: &proto::Applied, database: [u8; 16],
) -> Result<AppliedOpening> {
    use rtdb_history::frame_facts::{AlignedFacts, FrameClock, FrameFacts};

    let invalid = || Invalid::Ack.anomaly();
    let cut = required(&applied.cut)?;
    let time = cut.time_micros.ok_or_else(invalid)?;
    if cut.database_id.as_ref() != database || cut.position == 0 || applied.batch_digest.len() != 32 {
        return Err(invalid());
    }
    let frame = sealed_frame(required(&applied.sealed)?, required(&applied.frame)?)?;
    let opening = frame.verified_opening().map_err(Invalid::anomaly)?;
    if opening.opening().header.requires_extension() {
        return Err(unsupported_extension());
    }
    if frame.genesis.db.db.0.to_be_bytes() != database
        || AlignedFacts.line(&opening)?.version.0 != cut.position
        || AlignedFacts.clock(&opening)? != FrameClock::Batch(rtdb_value::timestamp::Timestamp(time))
    {
        return Err(invalid());
    }
    Ok(AppliedOpening { version: cut.position, time, owner: 0 })
}

/// Checks an Exact acknowledgement before advancing the client watermark.
pub fn verify_applied(
    applied: &proto::Applied, database: [u8; 16], state: &mut ClientState,
) -> Result<()> {
    let AppliedOpening { version, .. } = exact_applied_frame(applied, database)?;
    state.history.require_single_log(version).map_err(Invalid::anomaly)?;
    state.history.single_log_high = state.history.single_log_high.max(version);
    state.history.head_watermark = state.history.head_watermark.max(version);
    Ok(())
}



/// The frame `frame` opens under `sealed`, which must be an Exact seal with its segment's genesis inlined (a certificate
/// judges an owner's segment by that genesis). Decoding verifies nothing; [`verify_wire`] and [`judge`] do.
pub fn sealed_frame(sealed: &proto::SealEvidence, frame: &proto::FrameEvidence) -> Result<SealedFrame> {
    if sealed.kind() != proto::SealKind::Exact || sealed.genesis.is_empty() || sealed.seal.is_empty() {
        return Err(Invalid::Malformed.anomaly());
    }
    SealedFrame::decode(
        &sealed.segment_id, &sealed.genesis, &sealed.seal, &frame.header, &frame.record_leaf, frame.batch_index, &frame.siblings,
    ).map_err(Invalid::anomaly)
}

/// Authenticates the placement boundary in one Cell head observation.
pub fn verify_head_observation(
    head: &crate::cell::v1::HeadEvidence, database: [u8; 16], state: &mut ClientState,
) -> Result<()> {
    if head.database_id.as_ref() != database {
        return Err(Invalid::Malformed.anomaly());
    }
    verify_head_placement(None, state)
}

/// Refuses a retired placement indication before updating the single-log history.
pub fn verify_head_placement(placed_from: Option<u64>, state: &ClientState) -> Result<()> {
    if placed_from.is_some() {
        return Err(unsupported_extension());
    }
    if state.history.placed_from.is_some() {
        return Err(Invalid::Downgrade.anomaly());
    }
    Ok(())
}

/// Verifies a singleton fork or loss successor birth and its predecessor's full placed cut.
pub fn verify_fork_birth(
    evidence: &crate::cell::v1::ForkBirthEvidence, child: [u8; 16], parent_state: &mut ClientState,
) -> Result<rtdb_history::lineage::ForkedBirth> {
    let sealed = required(&evidence.sealed)?;
    let opened = required(&evidence.frame)?;
    if sealed.kind() != proto::SealKind::Exact || sealed.genesis.is_empty() || sealed.seal.is_empty() {
        return Err(Invalid::Malformed.anomaly());
    }
    let frame = SealedFrame::decode_birth(
        &sealed.segment_id, &sealed.genesis, &sealed.seal, &opened.header, &opened.record_leaf, opened.batch_index, &opened.siblings,
    ).map_err(Invalid::anomaly)?;
    let facts = &rtdb_history::frame_facts::AlignedFacts;
    let birth = frame.forked_birth(facts)?;
    if birth.child().0 != child { return Err(Invalid::Identity.anomaly()); }
    if birth.point().is_some_and(|point| {
        parent_state.history.placed_from.is_some_and(|first| point.cut.basis.position() >= first)
    }) {
        return Err(Invalid::Downgrade.anomaly());
    }
    Ok(birth)
}

/// Verifies the surviving prefix of a declared home loss.
pub fn verify_loss(
    loss: &proto::refusal::Gone, database: [u8; 16], state: &mut ClientState,
) -> Result<Option<Verified>> {
    let rescope = required(&loss.rescope)?;
    let cut = required(&rescope.surviving_prefix)?;
    if loss.cause() != proto::refusal::GoneCause::Lost || cut.database_id.as_ref() != database
        || !rescope.database_id.as_ref().is_some_and(|id| id.len() == 16 && id.as_ref() != database)
    {
        return Err(Invalid::Loss.anomaly());
    }
    match &rescope.certificate {
        Some(wire) => verify_wire(wire, database, cut.position, &coverage(), &ReadKind::Coverage, state).map(Some),
        None if state.history.placed_from.is_some_and(|first| cut.position >= first) => Err(Invalid::Downgrade.anomaly()),
        None => Ok(None),
    }
}




fn coverage() -> Selection {
    Selection { tables: Vec::new(), windows: vec![rtdb_value::cell::CellRange::ALL] }
}

/// A required wire field, refused as malformed evidence when absent.
pub fn required<T>(field: &Option<T>) -> Result<&T> {
    field.as_ref().ok_or_else(|| Invalid::Malformed.anomaly())
}

fn hashes(bytes: &[Bytes]) -> Result<Vec<[u8; 32]>> {
    bytes.iter().map(|hash| hash.as_ref().try_into().map_err(|_| Invalid::Malformed.anomaly())).collect()
}

/// A run of encoded fold leaves.
pub fn leaves<L: FoldLeaf>(wire: &[Bytes]) -> Result<Vec<L>> {
    wire.iter().map(|leaf| L::decode(leaf).ok_or_else(|| Invalid::Malformed.anomaly())).collect()
}

/// A non-empty leaf run and its range proof.
pub fn range<L: FoldLeaf>(wire: &proto::RangeProof) -> Result<(Vec<L>, RangeProof)> {
    if wire.leaves.is_empty() || wire.left.len() > u64::BITS as usize || wire.right.len() > u64::BITS as usize {
        return Err(Invalid::Malformed.anomaly());
    }
    Ok((leaves(&wire.leaves)?, RangeProof { first: wire.first, left: hashes(&wire.left)?, right: hashes(&wire.right)? }))
}


pub fn page_digest(wire: &proto::CutCertificate) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/r105/page-certificate/v1\0");
    digest.update(wire.encode_to_vec());
    digest.finalize().into()
}

fn page_window(wire: &proto::CutCertificate) -> Option<CellRange> {
    wire.scan_window.as_ref().map(|window| CellRange { start: window.start, end: window.end })
}

/// Checks the certificate from a wire reply against the requested cut and selection.
pub fn verify_wire(
    wire: &proto::CutCertificate, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
) -> Result<Verified> {
    let opening = required(&wire.opening)?;
    let scanned;
    let selection = match (kind, page_window(wire)) {
        (ReadKind::ScanPage { covered_from }, Some(window)) => {
            scanned = core::scan_page_selection(selection, window, *covered_from).map_err(Invalid::anomaly)?;
            &scanned
        }
        (ReadKind::ScanPage { .. }, None) | (_, Some(_)) => return Err(Invalid::ScanWindow.anomaly()),
        (_, None) => selection,
    };
    match opening {
        Opening::SingleLog(frame) => {
            if wire.version != v {
                return Err(Invalid::Malformed.anomaly());
            }
            let frame = match kind {
                ReadKind::ScanPage { .. } => decode_single_log_frame(frame)?,
                ReadKind::OwnerPage { .. } => decode_single_log(wire, frame)?,
                _ => return Err(Invalid::Malformed.anomaly()),
            };
            core::verify_single_log_owner_cut(&frame, database, v, selection, kind, &mut state.history, state.keepers.as_deref())
                .map_err(Invalid::anomaly)
        }
    }
}

/// Verifies the evidence of a wire read for the caller's selection, including the single-log downgrade check.
pub fn verify_read_page(
    page: &proto::ReadPage, database: [u8; 16], selection: &Selection, kind: &ReadKind, state: &mut ClientState,
) -> Result<Option<Verdict>> {
    let invalid = || Invalid::Malformed.anomaly();
    let cut = required(&page.cut)?;
    if cut.database_id.as_ref() != database { return Err(invalid()); }
    let evidence = required(&page.evidence)?;
    let opening = evidence.certificate.as_ref().map(super::edep::Opening::of).transpose()?
        .unwrap_or(super::edep::Opening::SingleLog);
    super::edep::admit(page.edep_evidence.as_ref(), Some(opening))?;
    super::edep::check_footprints(page, Some(opening))?;
    if let Some(wire) = &evidence.certificate {
        if matches!(kind, ReadKind::Exact) {
            return Err(unsupported_extension());
        }
        if matches!(kind, ReadKind::ScanPage { .. }) {
            if evidence.anchor.is_some() || evidence.frame.is_some() || evidence.sealed.is_some() || evidence.frame_sealed.is_some() {
                return Err(invalid());
            }
            let ends_at = page_window(wire).ok_or_else(|| Invalid::ScanWindow.anomaly())?.end;
            let [requested] = selection.windows.as_slice() else { return Err(Invalid::ScanWindow.anomaly()) };
            if page.complete != (ends_at == requested.end) {
                return Err(Invalid::ScanWindow.anomaly());
            }
        }
        if let (ReadKind::ScanPage { .. }, Some(Opening::SingleLog(frame))) = (kind, &wire.opening) {
            let frame = decode_single_log_frame(frame)?.open().map_err(Invalid::anomaly)?;
            if frame.header.system_time()?.is_some_and(|time| Some(time.0) != cut.time_micros) {
                return Err(Invalid::Judge.anomaly());
            }
            verify_wire(wire, database, cut.position, selection, kind, state)?;
            return Ok(Some(Verdict::SingleLog { at: frame.at }));
        }
        return verify_wire(wire, database, cut.position, selection, kind, state).map(Verdict::Certified).map(Some);
    }
    if matches!(kind, ReadKind::ScanPage { .. }) {
        return Err(Invalid::ScanWindow.anomaly());
    }
    if matches!(kind, ReadKind::OwnerPage { .. }) {
        return Err(Invalid::Downgrade.anomaly());
    }
    state.history.require_single_log(cut.position).map_err(Invalid::anomaly)?;
    match &evidence.anchor {
        Some(proto::read_cut_evidence::Anchor::Genesis(_)) if cut.position == 0
            && evidence.frame.is_none() && evidence.sealed.is_none() && evidence.frame_sealed.is_none() => Ok(None),
        Some(proto::read_cut_evidence::Anchor::Record(_)) => {
            let evidence = CutEvidence::SingleLog { frame: Box::new(read_cut_frame(evidence)?) };
            judge(&evidence, database, cut.position, selection, kind, &mut state.history).map(Some)
        }
        _ => Err(invalid()),
    }
}

/// Verifies a named-position row read against the pool's signed selection.
pub fn verify_row_image_page(
    page: &proto::ReadPage, database: [u8; 16], bound: &super::read_selection::BoundSelection, state: &mut ClientState,
) -> Result<Option<Verdict>> {
    let downgrade = || Invalid::Downgrade.anomaly();
    let evidence = page.evidence.as_ref().ok_or_else(downgrade)?;
    let kind = if bound.cell_bound() {
        if evidence.anchor.is_some() || evidence.sealed.is_some() || evidence.frame.is_some() || evidence.frame_sealed.is_some() {
            return Err(downgrade());
        }
        ReadKind::Pinned
    } else {
        if !matches!(evidence.anchor, Some(proto::read_cut_evidence::Anchor::Record(_)))
            || evidence.sealed.is_none() || evidence.frame.is_none()
        {
            return Err(downgrade());
        }
        ReadKind::Exact
    };
    let wire = evidence.certificate.as_ref().ok_or_else(downgrade)?;
    let cut = required(&page.cut)?;
    if !bound.opens(cut, wire) {
        return Err(Invalid::Malformed.anomaly());
    }
    verify_read_page(page, database, bound.selection(), &kind, state)
}

fn read_cut_frame(evidence: &proto::ReadCutEvidence) -> Result<SealedFrame> {
    let invalid = || Invalid::Malformed.anomaly();
    let Some(proto::read_cut_evidence::Anchor::Record(anchor)) = &evidence.anchor else { return Err(invalid()) };
    let sealed = evidence.frame_sealed.as_ref().or(evidence.sealed.as_ref()).ok_or_else(invalid)?;
    let frame = sealed_frame(sealed, required(&evidence.frame)?)?;
    if anchor.frame_digest.as_ref() != frame.opening.header.digest() {
        return Err(invalid());
    }
    Ok(frame)
}

/// Opens an owner pass at a retained read cut, authenticating the selected tiling.
/// A selection with no tables requests the full database's coverage.
pub fn verify_owner_pass_cut(
    page: &proto::ReadPage, database: [u8; 16], selection: &Selection, state: &mut ClientState,
) -> Result<Verified> {
    let kind = if selection.tables.is_empty() { ReadKind::Coverage } else { ReadKind::Pinned };
    let evidence = required(&page.evidence)?;
    let cut = required(&page.cut)?;
    if cut.database_id.as_ref() != database {
        return Err(Invalid::Malformed.anomaly());
    }
    if evidence.certificate.is_some() {
        let mut next = state.clone();
        let Some(Verdict::Certified(verified)) = verify_read_page(page, database, selection, &kind, &mut next)? else {
            return Err(Invalid::Placement.anomaly());
        };
        if verified.owner_windows.is_empty() {
            return Err(Invalid::Placement.anomaly());
        }
        *state = next;
        return Ok(verified);
    }
    let frame = read_cut_frame(evidence)?;
    if frame.opening.header.system_time()?.is_some_and(|time| Some(time.0) != cut.time_micros) {
        return Err(Invalid::Judge.anomaly());
    }
    core::verify_single_log_owner_cut(&frame, database, cut.position, selection, &kind, &mut state.history, state.keepers.as_deref()).map_err(Invalid::anomaly)
}

/// The owner rows and placement authenticated immediately before a handoff.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Predecessor {
    pub rows: Vec<OwnerIdentity>,
    pub owner_windows: Vec<rtdb_history::mark_fold::PlacementLeaf>,
}

/// Opens the predecessor read for an already verified handoff.
pub fn verify_handoff_predecessor(
    page: &proto::ReadPage, database: [u8; 16], after: u64, boundary: &Verified,
    window: CellRange, state: &mut ClientState,
) -> Result<Predecessor> {
    let downgrade = || Invalid::Downgrade.anomaly();
    let edge = boundary.boundary.as_ref().ok_or_else(downgrade)?;
    if boundary.database != database || boundary.feed_after != Some(after) || edge.version != boundary.version
        || after.checked_add(1) != Some(boundary.version)
    {
        return Err(downgrade());
    }
    if boundary.incarnation_lsn != state.history.incarnation_lsn {
        return Err(Invalid::Incarnation.anomaly());
    }
    let cut = required(&page.cut)?;
    if cut.database_id.as_ref() != database || cut.position != after {
        return Err(Invalid::Malformed.anomaly());
    }
    let evidence = required(&page.evidence)?;
    let verified = if evidence.certificate.is_some() {
        let Some(Verdict::Certified(verified)) = verify_read_page(page, database, &coverage(), &ReadKind::Coverage, state)? else {
            return Err(downgrade());
        };
        verified
    } else {
        if !edge.first_placement || after.checked_add(1) != Some(boundary.placed_from) {
            return Err(downgrade());
        }
        if boundary.undone.iter().any(|interval| interval.holds(after)) {
            return Err(Invalid::Undone.anomaly());
        }
        let frame = read_cut_frame(evidence)?;
        if frame.opening.header.system_time()?.is_some_and(|time| Some(time.0) != cut.time_micros) {
            return Err(Invalid::Judge.anomaly());
        }
        let selection = Selection { tables: Vec::new(), windows: vec![window] };
        core::verify_single_log_owner_cut(&frame, database, after, &selection, &ReadKind::Coverage, &mut state.history, state.keepers.as_deref())
            .map_err(Invalid::anomaly)?
    };
    Ok(Predecessor { rows: verified.rows, owner_windows: verified.owner_windows })
}

/// Verifies a requested change page and its exact resume position.
pub fn verify_change_page(
    page: &proto::RowChangePage, database: [u8; 16], after: u64, selection: &Selection, state: &mut ClientState,
) -> Result<Option<Verdict>> {
    let invalid = || Invalid::Malformed.anomaly();
    let cut = required(&page.through)?;
    if cut.database_id.as_ref() != database || page.after != after || cut.position < after || page.owner_complete_through.is_some()
    {
        return Err(invalid());
    }
    let kind = ReadKind::Feed { after };
    let opening = page.certificate.as_ref().map(super::edep::Opening::of).transpose()?
        .unwrap_or(super::edep::Opening::SingleLog);
    super::edep::admit(page.edep_evidence.as_ref(), Some(opening))?;
    if let Some(certificate) = &page.certificate {
        return verify_wire(certificate, database, cut.position, selection, &kind, state).map(Verdict::Certified).map(Some);
    }
    if cut.position == 0 && page.frame.is_none() && page.frame_sealed.is_none() && page.sealed.is_none() {
        return Ok(None);
    }
    let sealed = page.frame_sealed.as_ref().or(page.sealed.as_ref()).ok_or_else(invalid)?;
    let evidence = CutEvidence::SingleLog { frame: Box::new(sealed_frame(sealed, required(&page.frame)?)?) };
    judge(&evidence, database, cut.position, selection, &kind, &mut state.history).map(Some)
}


/// Encodes an aligned time witness in the existing owner-page wire envelope.
pub fn encode_single_log_time_witness(witness: &core::SingleLogTimeWitness) -> Result<proto::TimeWitness> {
    use proto::time_witness::Source;
    let source = match witness {
        core::SingleLogTimeWitness::Judge => Source::Judge(proto::Empty {}),
        core::SingleLogTimeWitness::OwnerFrame(frame) => Source::OwnerFrame(encode_single_log_frame(frame)?),
    };
    Ok(proto::TimeWitness { source: Some(source) })
}


/// Verifies an owner page against the caller's single table and cell window and the expected owner.
pub fn verify_owner_change_page(
    page: &proto::RowChangePage, database: [u8; 16], after: u64, selection: &Selection, owner: u32, state: &mut ClientState,
) -> Result<Verified> {
    let invalid = || Invalid::Malformed.anomaly();
    let cut = required(&page.through)?;
    let complete = required(&page.owner_complete_through)?;
    if cut.database_id.as_ref() != database || page.after != after || cut.position < after || cut.position > complete.version
        || (cut.position == after && page.after_event.as_ref().is_none_or(|start| {
            start.event_key.len() != 32 || page.through_event.as_ref().is_some_and(|end| {
                end.event_key.len() != 32 || (&end.event_key, end.interest) <= (&start.event_key, start.interest)
            })
        }))
        || complete.owner != owner || page.certificate.is_some()
        || page.sealed.is_some() || page.frame.is_some() || page.frame_sealed.is_some()
    {
        return Err(invalid());
    }
    let certificate = required(&complete.certificate)?;
    let opening = Some(super::edep::Opening::of(certificate)?);
    super::edep::admit(page.edep_evidence.as_ref(), opening)?;
    super::edep::admit(complete.edep_evidence.as_ref(), opening)?;
    let witness = complete.time_witness.as_ref().map(decode_single_log_time_witness).transpose()?;
    let kind = ReadKind::OwnerPage { after, owner, witness };
    let mut next = state.clone();
    let verified = verify_wire(certificate, database, complete.version, selection, &kind, &mut next)?;
    let progress = verified.owner_page.as_ref().ok_or_else(invalid)?;
    if progress.epoch != complete.epoch || progress.time.map(|time| time.0) != complete.time_micros {
        return Err(invalid());
    }
    *state = next;
    Ok(verified)
}

fn decode_single_log_time_witness(wire: &proto::TimeWitness) -> Result<core::SingleLogTimeWitness> {
    use proto::time_witness::Source;
    match required(&wire.source)? {
        Source::Judge(_) => Ok(core::SingleLogTimeWitness::Judge),
        Source::OwnerFrame(opened) => decode_single_log_frame(opened).map(Box::new).map(core::SingleLogTimeWitness::OwnerFrame),
    }
}

/// Encodes a leaf run and its range proof.
pub fn encode_range<L: FoldLeaf>(leaves: &[L], proof: &RangeProof) -> proto::RangeProof {
    proto::RangeProof {
        first: proof.first,
        leaves: leaves.iter().map(|leaf| Bytes::from(leaf.encode())).collect(),
        left: proof.left.iter().map(|hash| Bytes::copy_from_slice(hash)).collect(),
        right: proof.right.iter().map(|hash| Bytes::copy_from_slice(hash)).collect(),
    }
}

/// Encodes the original Exact seal and the opening of its frame.
pub fn encode_frame(frame: &SealedFrame) -> Result<(proto::SealEvidence, proto::FrameEvidence)> {
    let mut seal = Vec::new();
    frame.seal.put(&mut seal);
    let sealed = proto::SealEvidence {
        segment_id: Bytes::copy_from_slice(&frame.genesis.id().0.to_be_bytes()),
        genesis: Bytes::from(frame.genesis.bytes()),
        seal: Bytes::from(seal),
        kind: proto::SealKind::Exact.into(),
    };
    let opened = proto::FrameEvidence {
        header: Bytes::from(frame.opening.header.encode()?),
        record_leaf: Bytes::copy_from_slice(&frame.opening.record_leaf),
        batch_index: frame.path.index,
        siblings: frame.path.siblings.iter().map(|hash| Bytes::copy_from_slice(hash)).collect(),
    };
    Ok((sealed, opened))
}

fn decode_single_log(
    wire: &proto::CutCertificate, frame: &proto::owner_frame::Sealed,
) -> Result<SealedFrame> {
    if wire.scan_window.is_some() || wire.read_selection.is_some() {
        return Err(Invalid::Malformed.anomaly());
    }
    decode_single_log_frame(frame)
}

fn decode_single_log_frame(frame: &proto::owner_frame::Sealed) -> Result<SealedFrame> {
    sealed_frame(required(&frame.sealed)?, required(&frame.frame)?)
}

fn encode_single_log_frame(frame: &SealedFrame) -> Result<proto::owner_frame::Sealed> {
    let (sealed, frame) = encode_frame(frame)?;
    Ok(proto::owner_frame::Sealed { sealed: Some(sealed), frame: Some(frame), ..Default::default() })
}

/// Encodes an owner cut using Home's existing single-log evidence.
pub fn encode_single_log(version: u64, frame: &SealedFrame) -> Result<proto::CutCertificate> {
    Ok(proto::CutCertificate {
        version,
        opening: Some(Opening::SingleLog(encode_single_log_frame(frame)?)),
        ..Default::default()
    })
}





/// Writes the page window and omits shared openings that the authenticated scan cursor has already delivered.
pub fn reduce_scan(
    wire: &mut proto::CutCertificate, window: CellRange, _prior: Option<&ScanPredecessor>,
) -> Option<ScanCertificateOpening> {
    wire.scan_window = Some(proto::CellWindow { start: window.start, end: window.end });
    None
}

/// Remembers the delivered form, including its pool-signed query bindings.
pub fn scan_predecessor(wire: &proto::CutCertificate, opening: ScanCertificateOpening) -> ScanPredecessor {
    ScanPredecessor { digest: page_digest(wire), opening }
}




/// Judges authenticated Home evidence and the embedded engine's evidence-free cut.
pub fn judge(
    evidence: &CutEvidence, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut HistoryState,
) -> Result<Verdict> {
    core::judge(evidence, database, v, selection, kind, state, None).map_err(Invalid::anomaly)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn evidence(kind: proto::SealKind, genesis: &[u8]) -> proto::SealEvidence {
        proto::SealEvidence {
            segment_id: Bytes::from_static(&[0; 16]), genesis: Bytes::copy_from_slice(genesis), seal: Bytes::from_static(&[1; 8]),
            kind: kind.into(),
        }
    }

    #[test]
    fn only_an_exact_seal_with_its_genesis_inlined_decodes_and_every_refusal_is_certificate_invalid() {
        let frame = proto::FrameEvidence::default();
        for sealed in [evidence(proto::SealKind::Covering, &[1]), evidence(proto::SealKind::Exact, &[]), evidence(proto::SealKind::Exact, &[1])] {
            assert_eq!(sealed_frame(&sealed, &frame).unwrap_err().code.name, CERTIFICATE_INVALID.name);
        }
    }

    #[test]
    fn aligned_judge_witness_round_trips() {
        let aligned = encode_single_log_time_witness(&core::SingleLogTimeWitness::Judge).unwrap();
        assert_eq!(decode_single_log_time_witness(&aligned).unwrap(), core::SingleLogTimeWitness::Judge);
    }

    #[test]
    fn retired_cut_certificate_wire_is_refused_without_advancing_client_state() {
        let r58 = [
            0x08, 7, 0x10, 8,
            0x1a, 4, 0x08, 1, 0x10, 8,
            0x22, 6, 0x08, 1, 0x10, 1, 0x18, 8,
        ];
        let message = <proto::CutCertificate as prost::Message>::decode(r58.as_slice()).unwrap();
        let mut state = ClientState::default();
        let error = verify_wire(&message, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut state).unwrap_err();
        assert_eq!(error.code, CERTIFICATE_INVALID);
        assert_eq!(state.history, HistoryState::default());
    }



    #[test]
    fn exact_cut_certificate_keeps_its_ordinary_v1_bytes() {
        let exact = proto::CutCertificate {
            version: 7,
            scan_window: Some(proto::CellWindow { start: 5, end: Some(9) }),
            read_selection: Some(proto::ReadSelectionBindings::default()),
            opening: Some(Opening::SingleLog(proto::owner_frame::Sealed::default())),
        };
        let v1 = [0x08, 7, 0x62, 18, 0x09, 5, 0, 0, 0, 0, 0, 0, 0,
            0x11, 9, 0, 0, 0, 0, 0, 0, 0, 0x7a, 0, 0x82, 0x01, 0];
        assert_eq!(exact.encode_to_vec(), v1);
        assert_eq!(proto::CutCertificate::decode(v1.as_slice()).unwrap(), exact);
    }


    #[test]
    fn owner_complete_through_distinguishes_an_absent_dependency_from_zero() {
        use super::super::edep::{Opening, admit};
        let zero = proto::EdepEvidence { observation: Some(proto::edep_evidence::Observation::Base(0)) };
        for (edep_evidence, expected) in [(None, None), (Some(zero), Some((Opening::SingleLog, 0)))] {
            let wire = proto::OwnerCompleteThrough { edep_evidence: edep_evidence.clone(), ..Default::default() };
            let decoded = proto::OwnerCompleteThrough::decode(wire.encode_to_vec().as_slice()).unwrap();
            assert_eq!(decoded.edep_evidence, edep_evidence);
            assert_eq!(admit(decoded.edep_evidence.as_ref(), Some(Opening::SingleLog), None).unwrap(), expected);
        }
    }

    #[test]
    fn owner_change_wire_preserves_absent_time_and_requires_its_nested_certificate() {
        use prost::Message as _;
        let t = |time_micros| proto::OwnerCompleteThrough { owner: 2, epoch: 3, version: 11, time_micros, ..Default::default() };
        assert_eq!(proto::OwnerCompleteThrough::decode(t(None).encode_to_vec().as_slice()).unwrap().time_micros, None);
        assert_eq!(proto::OwnerCompleteThrough::decode(t(Some(0)).encode_to_vec().as_slice()).unwrap().time_micros, Some(0));
        let page = proto::RowChangePage {
            after: 10,
            through: Some(proto::Cut { database_id: Bytes::from_static(&[1; 16]), position: 11, time_micros: None }),
            owner_complete_through: Some(t(None)),
            ..Default::default()
        };
        let mut state = ClientState::default();
        let selection = Selection::default();
        assert_eq!(verify_owner_change_page(&page, [1; 16], 10, &selection, 2, &mut state).unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(verify_change_page(&page, [1; 16], 10, &selection, &mut state).unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(state.history, HistoryState::default());
    }




    #[test]
    fn an_observed_placement_or_loss_cannot_downgrade_to_unsigned_evidence() {
        let mut state = ClientState { history: HistoryState { placed_from: Some(5), ..HistoryState::default() }, ..ClientState::default() };
        let before = state.clone();
        let db = [1; 16];
        assert_eq!(verify_head_placement(None, &state).unwrap_err().code, CERTIFICATE_INVALID);
        let loss = proto::refusal::Gone {
            cause: proto::refusal::GoneCause::Lost.into(),
            rescope: Some(proto::refusal::Rescope {
                database_id: Some(Bytes::from_static(&[2; 16])),
                surviving_prefix: Some(proto::Cut { database_id: Bytes::from_static(&[1; 16]), position: 7, time_micros: None }),
                certificate: None,
            }),
            ..Default::default()
        };
        assert_eq!(verify_loss(&loss, db, &mut state).unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(state.history, before.history);
    }

    #[test]
    fn the_embedded_database_judges_through_the_same_verifier() {
        let verdict = judge(&CutEvidence::Embedded, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut HistoryState::default());
        assert_eq!(verdict.unwrap(), Verdict::Embedded);
    }
}
