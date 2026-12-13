//! The one verifier of a reply's cut evidence (R79 §3.3), at the wire: RTDB's tests and Bijection decode a reply's
//! `SealEvidence` and `FrameEvidence` here, and judge its evidence with the verifier `rtdb_history::certificate` holds,
//! which the embedded database judges with too. There is no other certificate parser.
//!
//! Invalid evidence answers [`CERTIFICATE_INVALID`]. An uninstalled opening answers [`UNSUPPORTED_CUT_EXTENSION`].

use bytes::Bytes;
use rtdb_typed::query::{ScanCertificateOpening, ScanPredecessor};
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use rtdb_history::{
    AlignedFrames, FrameExtension,
    frame_header::FrameHeader,
    certificate::{self as core, Certificate, ClientState as HistoryState, CutEvidence, HomeProof, Invalid, OwnerEvidence, OwnerProof, PlacementProof,
        ProvenRow, ReadKind, RowAtU, SealedFrame, SealedOwner, SegmentProof, Selection, TableClass, TenancyProof, TenureProof, TrailProof, Verdict, Verified},
    mark_fold::{FoldLeaf, MarkFold, UndoneLeaf},
    merkle::RangeProof,
};
use rtdb_value::{cell::CellRange, coord::{Lsn, Version}, error::{Anomaly, Code, Kind, Result, UnsupportedKind}, place::FamilyId};

use crate::data::v1::{self as proto, cut_certificate::Opening};

pub use rtdb_history::errors::CERTIFICATE_INVALID;
use rtdb_history::evidence::PlacedEvidence;
pub use rtdb_history::certificate::{AckVerdict, OwnerIdentity, VerifiedAckRoster, VerifiedBoundary};

pub const UNSUPPORTED_CUT_EXTENSION: Code =
    Code::new("rtdb.adapter/unsupported-cut-extension", Kind::Unsupported(UnsupportedKind::Unsupported));

/// The codec of the required opening installed by the application.
pub trait CutExtension: Send + Sync {
    fn decode_home(&self, judge: &proto::HomeProof) -> Result<HomeProof>;
    fn decode(&self, wire: &proto::CutCertificate) -> Result<Certificate>;
    fn decode_page(
        &self, wire: &proto::CutCertificate, database: [u8; 16], version: u64, kind: &ReadKind, state: &HistoryState,
    ) -> Result<Certificate>;
}

/// Evidence verification for an ordered client stream.
#[derive(Clone)]
pub struct ClientState {
    pub history: HistoryState,
    frames: &'static dyn FrameExtension,
    keepers: Option<std::sync::Arc<dyn core::IdentityVerifier>>,
    extension: Option<&'static dyn CutExtension>,
}

impl Default for ClientState {
    fn default() -> Self {
        Self { history: HistoryState::default(), frames: &AlignedFrames, keepers: None, extension: None }
    }
}

impl ClientState {
    pub fn with_frames(mut self, frames: &'static dyn FrameExtension) -> Self {
        self.frames = frames;
        self
    }

    /// Installs the cell keeper verifier required to admit signed idle Beacon evidence.
    pub fn with_keeper_verifier(mut self, verifier: std::sync::Arc<dyn core::IdentityVerifier>) -> Self {
        self.keepers = Some(verifier);
        self
    }

    pub fn with_extension(extension: &'static dyn CutExtension, history: HistoryState) -> Self {
        Self { history, extension: Some(extension), ..Self::default() }
    }

    fn require_extension(&self) -> Result<&'static dyn CutExtension> {
        self.extension.ok_or_else(|| Anomaly::from_code(UNSUPPORTED_CUT_EXTENSION, "The cut requires an evidence extension"))
    }
}

/// The existing placed proof codec, installed only for clients that support this opening.
pub struct PlacedCutDecoder;

impl CutExtension for PlacedCutDecoder {
    fn decode_home(&self, judge: &proto::HomeProof) -> Result<HomeProof> {
        decode_home_proof(judge)
    }


    fn decode(&self, wire: &proto::CutCertificate) -> Result<Certificate> {
        decode_placed(wire)
    }

    fn decode_page(
        &self, wire: &proto::CutCertificate, database: [u8; 16], version: u64, kind: &ReadKind, state: &HistoryState,
    ) -> Result<Certificate> {
        decode_page(wire, database, version, kind, state)
    }
}

fn placed_opening(wire: &proto::CutCertificate) -> Result<&proto::PlacedCutCertificate> {
    match &wire.opening {
        Some(Opening::CriticalPlaced(opening)) => Ok(opening),
        Some(Opening::SingleLog(_)) | None => Err(Invalid::Malformed.anomaly()),
    }
}

/// Opens the frame of an Exact Applied reply. This step authenticates the
/// commit coordinates and, for an Xact, the coordinator's public opening.
pub fn exact_applied_frame(applied: &proto::Applied, database: [u8; 16]) -> Result<(u64, core::OpenedFrame)> {
    use rtdb_history::frame_header::FrameHeader;

    let invalid = || Invalid::Ack.anomaly();
    let cut = required(&applied.cut)?;
    if cut.database_id.as_ref() != database || cut.position == 0 || cut.time_micros.is_none()
        || applied.batch_digest.len() != 32
    {
        return Err(invalid());
    }
    let frame = sealed_frame(required(&applied.sealed)?, required(&applied.frame)?)?.open().map_err(Invalid::anomaly)?;
    if let Some(wire) = &applied.xact_opening {
        let opening = core::XactOpening { version: wire.version, coordinator: wire.coordinator, participants: wire.participants.clone() };
        if !opening.opens(&frame, cut.position) { return Err(invalid()); }
    } else {
        let FrameHeader::Continuing(header) = &frame.header else { return Err(invalid()) };
        if header.control().is_some() || header.system_time().map(|time| time.0) != cut.time_micros
            || frame.version != cut.position
        {
            return Err(invalid());
        }
    }
    if (frame.shard() == 0 && frame.database != database) || (frame.shard() != 0 && !frame.header.placed()) {
        return Err(invalid());
    }
    Ok((cut.position, frame))
}

/// Checks an Exact acknowledgement against the current verified roster, if it covers the commit.
/// A provisional result can be retried locally after an evidenced zero-query head read refreshes the roster.
pub fn verify_applied(
    applied: &proto::Applied, database: [u8; 16], cache: Option<&VerifiedAckRoster>, state: &mut ClientState,
) -> Result<AckVerdict> {
    let (version, frame) = exact_applied_frame(applied, database)?;
    if frame.header.placed() {
        state.require_extension()?;
        return core::verify_placed_ack(database, version, &frame, cache, &mut state.history).map_err(Invalid::anomaly);
    }
    state.history.require_single_log(version).map_err(Invalid::anomaly)?;
    state.history.single_log_high = state.history.single_log_high.max(version);
    state.history.head_watermark = state.history.head_watermark.max(version);
    Ok(AckVerdict::Verified)
}

/// Verifies an evidenced zero-query head reply and authenticates the roster
/// for local verification of Exact acknowledgements.
pub fn verify_ack_refresh(
    page: &proto::ReadPage, database: [u8; 16], state: &mut ClientState,
) -> Result<VerifiedAckRoster> {
    let cut = required(&page.cut)?;
    if cut.database_id.as_ref() != database || !page.answers.is_empty() || page.speculative.is_some() {
        return Err(Invalid::Ack.anomaly());
    }
    let opening = required(&required(&page.evidence)?.certificate)?;
    placed_opening(opening)?;
    let certificate = state.require_extension()?.decode(opening)?;
    let wire = required(&page.ack_roster)?;
    let roster = core::AckRoster {
        owners: leaves(&wire.owners)?, segments: leaves(&wire.segments)?, tenures: leaves(&wire.tenures)?,
        trail: {
            let (leaves, proof) = range(required(&wire.trail)?)?;
            TrailProof { leaves, proof }
        },
        historical: wire.historical.iter().map(|step| leaves(&step.rows)).collect::<Result<_>>()?,
    };
    roster.verify(&certificate, database, cut.position, &mut state.history).map_err(Invalid::anomaly)
}

/// Encodes a carried roster for the wire, opening it at this transport edge.
pub fn encode_roster_evidence(roster: &PlacedEvidence) -> Result<proto::AckRoster> {
    Ok(encode_ack_roster(&core::AckRoster::open(roster).map_err(Invalid::anomaly)?))
}

pub fn encode_ack_roster(roster: &core::AckRoster) -> proto::AckRoster {
    fn encoded<L: FoldLeaf>(leaves: &[L]) -> Vec<Bytes> { leaves.iter().map(|leaf| Bytes::from(leaf.encode())).collect() }
    proto::AckRoster {
        owners: encoded(&roster.owners), segments: encoded(&roster.segments), tenures: encoded(&roster.tenures),
        trail: Some(encode_range(&roster.trail.leaves, &roster.trail.proof)),
        historical: roster.historical.iter().map(|rows| proto::ack_roster::OwnerRows { rows: encoded(rows) }).collect(),
    }
}

/// The frame `frame` opens under `sealed`, which must be an Exact seal with its segment's genesis inlined (a certificate
/// judges an owner's segment by that genesis). Decoding verifies nothing; [`verify`] and [`judge`] do.
pub fn sealed_frame(sealed: &proto::SealEvidence, frame: &proto::FrameEvidence) -> Result<SealedFrame> {
    sealed_frame_with(sealed, frame, FrameHeader::decode_continuing)
}

fn sealed_frame_with(
    sealed: &proto::SealEvidence, frame: &proto::FrameEvidence, decode: impl FnOnce(&[u8]) -> Result<FrameHeader>,
) -> Result<SealedFrame> {
    if sealed.kind() != proto::SealKind::Exact || sealed.genesis.is_empty() || sealed.seal.is_empty() {
        return Err(Invalid::Malformed.anomaly());
    }
    SealedFrame::decode_with(
        &sealed.segment_id, &sealed.genesis, &sealed.seal, &frame.header, &frame.record_leaf, frame.batch_index, &frame.siblings, decode,
    ).map_err(Invalid::anomaly)
}

/// Authenticates the placement boundary in one Cell head observation.
pub fn verify_head_observation(
    head: &crate::cell::v1::HeadEvidence, database: [u8; 16], state: &mut ClientState,
) -> Result<()> {
    if head.database_id.as_ref() != database {
        return Err(Invalid::Malformed.anomaly());
    }
    verify_head_placement(head.placed_from, head.placement_mark.as_ref(), database, state)
}

/// Shared by Heads and PoolWatch. The first Mark authenticates placement,
/// and its historical tenure never advances a current-head watermark.
pub fn verify_head_placement(
    placed_from: Option<u64>, mark: Option<&proto::HomeProof>, database: [u8; 16], state: &mut ClientState,
) -> Result<()> {
    match (placed_from, mark) {
        (None, None) if state.history.placed_from.is_none() => Ok(()),
        (Some(first), Some(mark)) => {
            let proof = state.require_extension()?.decode_home(mark)?;
            proof.authenticates(database).map_err(Invalid::anomaly)?;
            if first == 0 || first > proof.fold.w || proof.fold.placed_from != first
                || state.history.placed_from.is_some_and(|known| first != known)
            {
                return Err(Invalid::Membership.anomaly());
            }
            if state.history.single_log_high >= first {
                return Err(Invalid::Downgrade.anomaly());
            }
            state.history.placed_from = Some(first);
            Ok(())
        }
        _ => Err(Invalid::Downgrade.anomaly()),
    }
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
    let birth = frame.forked_birth().map_err(Invalid::anomaly)?;
    if birth.child().0 != child { return Err(Invalid::Identity.anomaly()); }
    match (birth.point(), evidence.parent_certificate.as_ref()) {
        (Some(point), Some(certificate)) => {
            let parent = point.cut.basis.database_id();
            verify_wire(certificate, parent, point.cut.basis.position(), &coverage(), &ReadKind::Coverage, parent_state)?;
        }
        (Some(point), None) if parent_state.history.placed_from.is_some_and(|first| point.cut.basis.position() >= first) => {
            return Err(Invalid::Downgrade.anomaly());
        }
        (None, Some(_)) => return Err(Invalid::Malformed.anomaly()),
        (_, None) => {}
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

/// Opens a full-coverage certificate at the cut's logical coordinate, without requiring an anchor frame at the cut.
pub fn certified_version_cut(cut: &proto::Cut, wire: &proto::CutCertificate) -> Result<core::CertifiedVersionCut> {
    let database = cut.database_id.as_ref().try_into().map_err(|_| Invalid::Identity.anomaly())?;
    core::CertifiedVersionCut::admit(rtdb_value::coord::Cut::new(database, cut.position), decode_placed(wire)?)
        .map_err(Invalid::anomaly)
}

/// Verifies a sharded restore's full surviving cut and the new incarnation named by the signed Mark.
pub fn verify_restore(
    done: &crate::cell::v1::RestoreDone, database: [u8; 16], state: &mut ClientState,
) -> Result<Option<Verified>> {
    let Some(wire) = &done.certificate else {
        if done.cut.as_ref().is_some_and(|cut| state.history.placed_from.is_some_and(|first| cut.position >= first)) {
            return Err(Invalid::Downgrade.anomaly());
        }
        return Ok(None);
    };
    let cut = required(&done.cut)?;
    let undone = required(&done.undone)?;
    let marker_lsn = done.marker_home_lsn.map(Lsn).filter(|marker| *marker > Lsn(0))
        .ok_or_else(|| Invalid::Incarnation.anomaly())?;
    if let Some(Opening::SingleLog(frame)) = &wire.opening {
        // SHARD decision 11.1: a cut before the first Place is Home's own frame at it, accepted only while the authenticated
        // first Place, if any is known, is later than the cut.
        if cut.database_id.as_ref() != database || wire.version != cut.position || cut.position != undone.after
            || undone.through <= cut.position || marker_lsn < state.history.incarnation_lsn
        {
            return Err(Invalid::Incarnation.anomaly());
        }
        state.history.require_single_log(cut.position).map_err(Invalid::anomaly)?;
        if wire.tenancy.is_some() {
            return Err(Invalid::Malformed.anomaly());
        }
        let frame = decode_single_log(wire, frame, state.frames)?;
        let mut next = state.clone();
        let verified = core::verify_single_log_owner_cut(
            &frame, None, database, cut.position, &coverage(), &ReadKind::Coverage, &mut next.history,
            next.keepers.as_deref(),
        ).map_err(Invalid::anomaly)?;
        *state = next;
        return Ok(Some(verified));
    }
    let certificate = state.require_extension()?.decode(wire)?;
    let incarnation = certificate.judge.fold.incarnation;
    let cap_version = Version(cut.position);
    let marker_version = Version(undone.through);
    if cut.database_id.as_ref() != database || cap_version != Version(undone.after)
        || marker_version <= cap_version || incarnation.marker_position() != marker_lsn
        || Version(incarnation.cap_version) != cap_version || Version(incarnation.marker_version) != marker_version
        || marker_version > Version(certificate.judge.fold.w) || marker_lsn < state.history.incarnation_lsn
        || !certificate.undone.contains(&UndoneLeaf { cap_version: cap_version.0, marker_version: marker_version.0 })
    {
        return Err(Invalid::Incarnation.anomaly());
    }
    let mut next = state.clone();
    next.history.incarnation_lsn = marker_lsn;
    let verified = verify(&certificate, database, cap_version.0, &coverage(), &ReadKind::Coverage, &mut next.history)?;
    *state = next;
    Ok(Some(verified))
}

fn coverage() -> Selection {
    Selection { tables: Vec::new(), windows: vec![rtdb_value::cell::CellRange::ALL] }
}

fn required<T>(field: &Option<T>) -> Result<&T> {
    field.as_ref().ok_or_else(|| Invalid::Malformed.anomaly())
}

fn hashes(bytes: &[Bytes]) -> Result<Vec<[u8; 32]>> {
    bytes.iter().map(|hash| hash.as_ref().try_into().map_err(|_| Invalid::Malformed.anomaly())).collect()
}

fn leaves<L: FoldLeaf>(wire: &[Bytes]) -> Result<Vec<L>> {
    wire.iter().map(|leaf| L::decode(leaf).ok_or_else(|| Invalid::Malformed.anomaly())).collect()
}

fn range<L: FoldLeaf>(wire: &proto::RangeProof) -> Result<(Vec<L>, RangeProof)> {
    if wire.leaves.is_empty() || wire.left.len() > u64::BITS as usize || wire.right.len() > u64::BITS as usize {
        return Err(Invalid::Malformed.anomaly());
    }
    Ok((leaves(&wire.leaves)?, RangeProof { first: wire.first, left: hashes(&wire.left)?, right: hashes(&wire.right)? }))
}

fn singleton<L: FoldLeaf>(wire: &proto::RangeProof) -> Result<(L, RangeProof)> {
    let (mut leaves, proof) = range(wire)?;
    if leaves.len() != 1 {
        return Err(Invalid::Malformed.anomaly());
    }
    Ok((leaves.remove(0), proof))
}

fn trail(wire: &proto::TrailProof) -> Result<TrailProof> {
    let (leaves, proof) = range(required(&wire.run)?)?;
    Ok(TrailProof { leaves, proof })
}

fn row(wire: &proto::RangeProof) -> Result<ProvenRow> {
    let (row, proof) = singleton(wire)?;
    Ok(ProvenRow { row, proof })
}

fn owner_frame(wire: &proto::OwnerFrame) -> Result<OwnerEvidence> {
    use proto::owner_frame::Evidence;
    match required(&wire.evidence)? {
        Evidence::Fenced(_) => Ok(OwnerEvidence::Fenced),
        Evidence::Sealed(opened) => decode_sealed_owner(opened).map(Box::new).map(OwnerEvidence::Sealed),
    }
}

fn decode_sealed_owner(opened: &proto::owner_frame::Sealed) -> Result<SealedOwner> {
    let frame = sealed_frame(required(&opened.sealed)?, required(&opened.frame)?)?;
    let row_at_u = opened.row_at_frame.as_ref().map(|at| {
        Ok::<_, rtdb_value::error::Anomaly>(RowAtU { trail: trail(required(&at.trail)?)?, row: row(required(&at.row)?)? })
    }).transpose()?;
    let segment = opened.segment.as_ref().map(|segment| {
        let (entries, proof) = range(segment)?;
        Ok::<_, rtdb_value::error::Anomaly>(SegmentProof { entries, proof })
    }).transpose()?;
    let tenure = opened.tenure.as_ref().map(|tenure| {
        let (row, proof) = singleton(tenure)?;
        Ok::<_, rtdb_value::error::Anomaly>(TenureProof { row, proof })
    }).transpose()?;
    Ok(SealedOwner { frame, row_at_u, segment, tenure })
}

fn decode_home_proof(judge: &proto::HomeProof) -> Result<HomeProof> {
    let fold = MarkFold::decode(&judge.fold).ok_or_else(|| Invalid::Malformed.anomaly())?;
    Ok(HomeProof { frame: sealed_frame(required(&judge.sealed)?, required(&judge.frame)?)?, fold })
}

pub fn encode_home_proof(judge: &HomeProof) -> Result<proto::HomeProof> {
    let (sealed, frame) = encode_frame(&judge.frame)?;
    Ok(proto::HomeProof { sealed: Some(sealed), frame: Some(frame), fold: Bytes::from(judge.fold.encode()) })
}

/// Decodes only the authenticated R79 fields. Use [`verify_wire`] to check a reply.
pub fn decode_placed(wire: &proto::CutCertificate) -> Result<Certificate> {
    let opening = placed_opening(wire)?;
    if opening.reuse_of.is_some() || !opening.reused_owners.is_empty() {
        return Err(Invalid::Malformed.anomaly());
    }
    let judge = decode_home_proof(required(&opening.judge)?)?;
    let at_version = trail(required(&opening.at_version)?)?;
    let owners = decode_owners(opening)?;
    let placement = decode_placement(opening)?;
    let tables = required(&opening.tables)?;
    let undone = leaves::<UndoneLeaf>(&tables.undone)?;
    let tables = decode_table_classes(tables)?;
    let tenancy = decode_tenancy_proof(wire)?;
    Ok(Certificate { version: wire.version, judge, at_version, tables, placement, owners, undone, tenancy })
}

pub(super) fn decode_table_classes(tables: &proto::TableProof) -> Result<Vec<TableClass>> {
    tables.classes.iter().map(|class| {
        let (run, proof) = match &class.run {
            Some(wire) => {
                let (run, proof) = range(wire)?;
                (run, Some(proof))
            }
            None => (Vec::new(), None),
        };
        Ok(TableClass { oid: class.oid, run, proof })
    }).collect()
}

fn decode_owners(wire: &proto::PlacedCutCertificate) -> Result<Vec<OwnerProof>> {
    if wire.rows.len() != wire.owners.len() {
        return Err(Invalid::Malformed.anomaly());
    }
    wire.rows.iter().zip(&wire.owners).map(|(rows, frame)| {
        let at_v = row(required(&rows.at_version)?)?;
        let at_j = row(required(&rows.at_judge)?)?;
        if frame.shard != at_v.row.shard || frame.shard != at_j.row.shard {
            return Err(Invalid::Malformed.anomaly());
        }
        Ok(OwnerProof { at_v, at_j, evidence: owner_frame(frame)? })
    }).collect()
}

fn decode_placement(wire: &proto::PlacedCutCertificate) -> Result<Option<PlacementProof>> {
    wire.placement.as_ref().map(|proof| {
        let (leaves, proof) = range(proof)?;
        Ok::<_, rtdb_value::error::Anomaly>(PlacementProof { leaves, proof })
    }).transpose()
}

fn decode_tenancy_proof(wire: &proto::CutCertificate) -> Result<Option<TenancyProof>> {
    wire.tenancy.as_ref().map(|proof| {
        let (leaves, proof) = range(proof)?;
        Ok::<_, rtdb_value::error::Anomaly>(TenancyProof { leaves, proof })
    }).transpose()
}

pub(super) fn page_digest(wire: &proto::CutCertificate) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/r105/page-certificate/v1\0");
    digest.update(wire.encode_to_vec());
    digest.finalize().into()
}

fn decode_page(
    wire: &proto::CutCertificate, database: [u8; 16], version: u64, kind: &ReadKind, state: &HistoryState,
) -> Result<Certificate> {
    let opening = placed_opening(wire)?;
    let Some(reuse_of) = &opening.reuse_of else { return decode_placed(wire) };
    if opening.judge.is_some() || opening.at_version.is_some() || opening.tables.is_some()
        || !opening.reused_owners.windows(2).all(|pair| pair[0] < pair[1])
    {
        return Err(Invalid::Reuse.anomaly());
    }
    let digest = reuse_of.as_ref().try_into().map_err(|_| Invalid::Reuse.anomaly())?;
    let prior = state.reuse_page(digest, database, version, kind).map_err(Invalid::anomaly)?;
    let mut owners = decode_owners(opening)?;
    if !owners.windows(2).all(|pair| pair[0].at_v.row.shard < pair[1].at_v.row.shard) {
        return Err(Invalid::Reuse.anomaly());
    }
    for &shard in &opening.reused_owners {
        let index = prior.owners.binary_search_by_key(&shard, |owner| owner.at_v.row.shard)
            .map_err(|_| Invalid::Reuse.anomaly())?;
        owners.push(prior.owners[index].clone());
    }
    owners.sort_unstable_by_key(|owner| owner.at_v.row.shard);
    if !owners.windows(2).all(|pair| pair[0].at_v.row.shard < pair[1].at_v.row.shard) {
        return Err(Invalid::Reuse.anomaly());
    }
    Ok(Certificate {
        version: wire.version, judge: prior.judge.clone(), at_version: prior.at_version.clone(),
        tables: prior.tables.clone(), undone: prior.undone.clone(), owners,
        placement: decode_placement(opening)?, tenancy: decode_tenancy_proof(wire)?,
    })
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
                ReadKind::ScanPage { .. } => decode_single_log_frame(frame, state.frames)?,
                ReadKind::OwnerPage { .. } | ReadKind::Tenancy { .. } => decode_single_log(wire, frame, state.frames)?,
                _ => return Err(Invalid::Malformed.anomaly()),
            };
            let tenancy = decode_tenancy_proof(wire)?;
            core::verify_single_log_owner_cut(&frame, tenancy.as_ref(), database, v, selection, kind, &mut state.history, state.keepers.as_deref())
                .map_err(Invalid::anomaly)
        }
        Opening::CriticalPlaced(_) => {
            let certificate = state.require_extension()?.decode_page(wire, database, v, kind, &state.history)?;
            core::verify_and_remember_page(certificate, page_digest(wire), database, v, selection, kind, &mut state.history)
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
    if let Some(wire) = &evidence.certificate {
        if matches!(kind, ReadKind::Exact) {
            placed_opening(wire)?;
            let certificate = state.require_extension()?.decode(wire)?;
            let frame = sealed_frame(required(&evidence.sealed)?, required(&evidence.frame)?)?;
            let at_cut = frame.open().map_err(Invalid::anomaly)?.version == cut.position;
            let belongs = certificate.owners.iter().any(|owner| matches!(&owner.evidence,
                OwnerEvidence::Sealed(owner) if owner.frame == frame));
            if !at_cut || !belongs {
                return Err(invalid());
            }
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
            let frame = decode_single_log_frame(frame, state.frames)?.open().map_err(Invalid::anomaly)?;
            if frame.header.system_time().is_some_and(|time| Some(time.0) != cut.time_micros) {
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
    if matches!(kind, ReadKind::OwnerPage { .. } | ReadKind::PlacedOwnerPage { .. } | ReadKind::Tenancy { .. }) {
        return Err(Invalid::Downgrade.anomaly());
    }
    state.history.require_single_log(cut.position).map_err(Invalid::anomaly)?;
    match &evidence.anchor {
        Some(proto::read_cut_evidence::Anchor::Genesis(_)) if cut.position == 0
            && evidence.frame.is_none() && evidence.sealed.is_none() && evidence.frame_sealed.is_none() => Ok(None),
        Some(proto::read_cut_evidence::Anchor::Record(_)) => {
            let evidence = CutEvidence::SingleLog { frame: Box::new(read_cut_frame(evidence)?), tenancy: None };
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
    if frame.opening.header.system_time().is_some_and(|time| Some(time.0) != cut.time_micros) {
        return Err(Invalid::Judge.anomaly());
    }
    core::verify_single_log_owner_cut(&frame, None, database, cut.position, selection, &kind, &mut state.history, state.keepers.as_deref()).map_err(Invalid::anomaly)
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
        if frame.opening.header.system_time().is_some_and(|time| Some(time.0) != cut.time_micros) {
            return Err(Invalid::Judge.anomaly());
        }
        let selection = Selection { tables: Vec::new(), windows: vec![window] };
        core::verify_single_log_owner_cut(&frame, None, database, after, &selection, &ReadKind::Coverage, &mut state.history, state.keepers.as_deref())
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
        || (page.tenancy_boundary && (page.placement_boundary || !page.groups.is_empty()))
    {
        return Err(invalid());
    }
    let kind = if page.tenancy_boundary {
        ReadKind::TenancyBoundary { after }
    } else if page.placement_boundary {
        ReadKind::FeedBoundary { after }
    } else {
        ReadKind::Feed { after }
    };
    if let Some(certificate) = &page.certificate {
        return verify_wire(certificate, database, cut.position, selection, &kind, state).map(Verdict::Certified).map(Some);
    }
    if page.placement_boundary || page.tenancy_boundary { return Err(invalid()); }
    if cut.position == 0 && page.frame.is_none() && page.frame_sealed.is_none() && page.sealed.is_none() {
        return Ok(None);
    }
    let sealed = page.frame_sealed.as_ref().or(page.sealed.as_ref()).ok_or_else(invalid)?;
    let evidence = CutEvidence::SingleLog { frame: Box::new(sealed_frame(sealed, required(&page.frame)?)?), tenancy: None };
    judge(&evidence, database, cut.position, selection, &kind, &mut state.history).map(Some)
}

pub fn decode_owner_tenancy(wire: &proto::TenancyRef) -> Result<core::OwnerTenancy> {
    let invalid = || Invalid::Malformed.anomaly();
    let participant = wire.participant.as_ref().try_into().map_err(|_| invalid())?;
    let family = FamilyId(wire.family.as_ref().try_into().map_err(|_| invalid())?);
    if wire.tenure == 0 { return Err(invalid()); }
    Ok(core::OwnerTenancy { family, participant, tenure: wire.tenure })
}

pub fn encode_owner_tenancy(tenancy: core::OwnerTenancy) -> proto::TenancyRef {
    proto::TenancyRef {
        participant: Bytes::copy_from_slice(&tenancy.participant),
        tenure: tenancy.tenure,
        family: Bytes::copy_from_slice(&tenancy.family.0),
    }
}

/// Encodes the three-valued time proof attached to a certified owner page.
pub fn encode_time_witness(witness: &core::TimeWitness) -> Result<proto::TimeWitness> {
    use proto::time_witness::Source;
    let source = match witness {
        core::TimeWitness::Judge => Source::Judge(proto::Empty {}),
        core::TimeWitness::OwnerFrame(owner) => Source::OwnerFrame(encode_sealed_owner(owner)?),
    };
    Ok(proto::TimeWitness { source: Some(source) })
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
/// A placement boundary uses `verify_change_page` at the handoff version.
pub fn verify_owner_change_page(
    page: &proto::RowChangePage, database: [u8; 16], after: u64, selection: &Selection, owner: u32, state: &mut ClientState,
) -> Result<Verified> {
    verify_owner_progress(page, database, after, selection, owner, None, state)
}

/// Verifies one owner's clipped window of a seated span. The caller supplies the requested tenancy.
pub fn verify_tenancy_owner_change_page(
    page: &proto::RowChangePage, database: [u8; 16], after: u64, selection: &Selection, owner: u32,
    tenancy: &proto::TenancyRef, state: &mut ClientState,
) -> Result<Verified> {
    verify_owner_progress(page, database, after, selection, owner, Some(tenancy), state)
}

/// Recognizes the wire shape of a placed owner's time-only page. The caller still verifies its certificate.
pub fn idle_owner_page_time(page: &proto::RowChangePage) -> Option<i64> {
    let progress = page.owner_complete_through.as_ref()?;
    if page.through.as_ref()?.position != page.after || progress.version != page.after
        || !page.groups.is_empty() || page.after_event.is_some() || page.through_event.is_some()
        || placed_opening(progress.certificate.as_ref()?).ok()?.judge.is_none()
        || !matches!(&progress.time_witness.as_ref()?.source, Some(proto::time_witness::Source::Judge(_)))
    {
        return None;
    }
    progress.time_micros
}

fn verify_owner_progress(
    page: &proto::RowChangePage, database: [u8; 16], after: u64, selection: &Selection, owner: u32,
    tenancy: Option<&proto::TenancyRef>, state: &mut ClientState,
) -> Result<Verified> {
    let invalid = || Invalid::Malformed.anomaly();
    let cut = required(&page.through)?;
    let complete = required(&page.owner_complete_through)?;
    if cut.database_id.as_ref() != database || page.after != after || cut.position < after || cut.position > complete.version
        || (cut.position == after && idle_owner_page_time(page).is_none() && page.after_event.as_ref().is_none_or(|start| {
            start.event_key.len() != 32 || page.through_event.as_ref().is_some_and(|end| {
                end.event_key.len() != 32 || (&end.event_key, end.interest) <= (&start.event_key, start.interest)
            })
        }))
        || complete.owner != owner || complete.tenancy.as_ref() != tenancy || page.certificate.is_some()
        || page.placement_boundary || page.tenancy_boundary
        || page.sealed.is_some() || page.frame.is_some() || page.frame_sealed.is_some()
    {
        return Err(invalid());
    }
    let certificate = required(&complete.certificate)?;
    let kind = match required(&certificate.opening)? {
        Opening::SingleLog(_) => {
            let witness = complete.time_witness.as_ref().map(|wire| decode_single_log_time_witness(wire, state.frames)).transpose()?;
            let tenancy = tenancy.map(decode_owner_tenancy).transpose()?;
            ReadKind::OwnerPage { after, owner, witness, tenancy }
        }
        Opening::CriticalPlaced(_) => {
            let witness = complete.time_witness.as_ref().map(decode_time_witness).transpose()?;
            let tenancy = tenancy.map(decode_owner_tenancy).transpose()?;
            ReadKind::PlacedOwnerPage { after, owner, witness, tenancy }
        }
    };
    let mut next = state.clone();
    let verified = verify_wire(certificate, database, complete.version, selection, &kind, &mut next)?;
    let progress = verified.owner_page.as_ref().ok_or_else(invalid)?;
    if progress.epoch != complete.epoch || progress.time.map(|time| time.0) != complete.time_micros {
        return Err(invalid());
    }
    *state = next;
    Ok(verified)
}

fn decode_time_witness(wire: &proto::TimeWitness) -> Result<core::TimeWitness> {
    use proto::time_witness::Source;
    match required(&wire.source)? {
        Source::Judge(_) => Ok(core::TimeWitness::Judge),
        Source::OwnerFrame(opened) => decode_sealed_owner(opened).map(Box::new).map(core::TimeWitness::OwnerFrame),
    }
}

fn decode_single_log_time_witness(wire: &proto::TimeWitness, frames: &dyn FrameExtension) -> Result<core::SingleLogTimeWitness> {
    use proto::time_witness::Source;
    match required(&wire.source)? {
        Source::Judge(_) => Ok(core::SingleLogTimeWitness::Judge),
        Source::OwnerFrame(opened) => decode_single_log_frame(opened, frames).map(Box::new).map(core::SingleLogTimeWitness::OwnerFrame),
    }
}

fn encode_range<L: FoldLeaf>(leaves: &[L], proof: &RangeProof) -> proto::RangeProof {
    proto::RangeProof {
        first: proof.first,
        leaves: leaves.iter().map(|leaf| Bytes::from(leaf.encode())).collect(),
        left: proof.left.iter().map(|hash| Bytes::copy_from_slice(hash)).collect(),
        right: proof.right.iter().map(|hash| Bytes::copy_from_slice(hash)).collect(),
    }
}

fn encode_trail(trail: &TrailProof) -> proto::TrailProof {
    proto::TrailProof { run: Some(encode_range(&trail.leaves, &trail.proof)) }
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

fn encode_sealed_owner(owner: &core::SealedOwner) -> Result<proto::owner_frame::Sealed> {
    let (sealed, frame) = encode_frame(&owner.frame)?;
    Ok(proto::owner_frame::Sealed {
        sealed: Some(sealed), frame: Some(frame),
        row_at_frame: owner.row_at_u.as_ref().map(|at| proto::owner_frame::HistoricalRow {
            trail: Some(encode_trail(&at.trail)), row: Some(encode_range(&[at.row.row], &at.row.proof)),
        }),
        segment: owner.segment.as_ref().map(|segment| encode_range(&segment.entries, &segment.proof)),
        tenure: owner.tenure.as_ref().map(|tenure| encode_range(&[tenure.row], &tenure.proof)),
    })
}

fn decode_single_log(
    wire: &proto::CutCertificate, frame: &proto::owner_frame::Sealed, frames: &dyn FrameExtension,
) -> Result<SealedFrame> {
    if wire.scan_window.is_some() || wire.read_selection.is_some() {
        return Err(Invalid::Malformed.anomaly());
    }
    decode_single_log_frame(frame, frames)
}

fn decode_single_log_frame(frame: &proto::owner_frame::Sealed, frames: &dyn FrameExtension) -> Result<SealedFrame> {
    if frame.row_at_frame.is_some() || frame.segment.is_some() || frame.tenure.is_some() {
        return Err(Invalid::Malformed.anomaly());
    }
    sealed_frame_with(required(&frame.sealed)?, required(&frame.frame)?, |encoded| {
        let header = frames.decode_header(encoded)?;
        if !matches!(header, FrameHeader::Continuing(_)) {
            return Err(Invalid::Malformed.anomaly());
        }
        Ok(header)
    })
}

fn encode_single_log_frame(frame: &SealedFrame) -> Result<proto::owner_frame::Sealed> {
    let (sealed, frame) = encode_frame(frame)?;
    Ok(proto::owner_frame::Sealed { sealed: Some(sealed), frame: Some(frame), ..Default::default() })
}

/// Encodes an owner cut using Home's existing single-log evidence.
pub fn encode_single_log(version: u64, frame: &SealedFrame, tenancy: Option<&TenancyProof>) -> Result<proto::CutCertificate> {
    Ok(proto::CutCertificate {
        version,
        opening: Some(Opening::SingleLog(encode_single_log_frame(frame)?)),
        tenancy: tenancy.map(|run| encode_range(&run.leaves, &run.proof)),
        ..Default::default()
    })
}

/// Encodes a lifecycle receipt's opening of its cut at `version` (SHARD decision 11.1).
pub fn encode_opening(version: u64, opening: &core::CutOpening) -> Result<proto::CutCertificate> {
    match opening {
        core::CutOpening::SingleLog(frame) => encode_single_log(version, frame, None),
        core::CutOpening::CriticalPlaced(evidence) => {
            let certificate = Certificate::open(evidence).map_err(Invalid::anomaly)?;
            if certificate.version != version { return Err(Invalid::Malformed.anomaly()); }
            encode(&certificate)
        }
    }
}

/// Encodes a carried certificate for the wire, opening it at this transport edge (the one place a base carrier's certificate
/// is read back; a malformed one is refused typed).
pub fn encode_evidence(evidence: &PlacedEvidence) -> Result<proto::CutCertificate> {
    encode(&Certificate::open(evidence).map_err(Invalid::anomaly)?)
}

/// Projects a writer's certificate to the authenticated wire fields.
pub fn encode(certificate: &Certificate) -> Result<proto::CutCertificate> {
    use proto::owner_frame::Evidence;
    let judge = encode_home_proof(&certificate.judge)?;
    let rows = certificate.owners.iter().map(|owner| proto::OwnerRow {
        at_version: Some(encode_range(&[owner.at_v.row], &owner.at_v.proof)),
        at_judge: Some(encode_range(&[owner.at_j.row], &owner.at_j.proof)),
    }).collect();
    let owners = certificate.owners.iter().map(|owner| {
        let evidence = match &owner.evidence {
            OwnerEvidence::Fenced => Evidence::Fenced(proto::Empty {}),
            OwnerEvidence::Sealed(owner) => {
                Evidence::Sealed(encode_sealed_owner(owner)?)
            }
        };
        Ok(proto::OwnerFrame { shard: owner.at_v.row.shard, evidence: Some(evidence) })
    }).collect::<Result<_>>()?;
    let tables = proto::TableProof {
        classes: certificate.tables.iter().map(|class| proto::table_proof::Class {
            oid: class.oid, run: class.proof.as_ref().map(|proof| encode_range(&class.run, proof)),
        }).collect(),
        undone: certificate.undone.iter().map(|leaf| Bytes::from(leaf.encode())).collect(),
    };
    Ok(proto::CutCertificate {
        version: certificate.version,
        tenancy: certificate.tenancy.as_ref().map(|at| encode_range(&at.leaves, &at.proof)),
        opening: Some(Opening::CriticalPlaced(proto::PlacedCutCertificate {
            judge: Some(judge), at_version: Some(encode_trail(&certificate.at_version)), rows, owners,
            placement: certificate.placement.as_ref().map(|at| encode_range(&at.leaves, &at.proof)), tables: Some(tables),
            ..Default::default()
        })),
        ..Default::default()
    })
}

/// Writes the page window and omits shared openings that the authenticated scan cursor has already delivered.
pub fn reduce_scan(
    wire: &mut proto::CutCertificate, window: CellRange, prior: Option<&ScanPredecessor>,
) -> Option<ScanCertificateOpening> {
    wire.scan_window = Some(proto::CellWindow { start: window.start, end: window.end });
    let Some(Opening::CriticalPlaced(placed)) = &mut wire.opening else { return None };
    let shared = page_digest(&proto::CutCertificate {
        version: wire.version,
        opening: Some(Opening::CriticalPlaced(proto::PlacedCutCertificate {
            judge: placed.judge.clone(), at_version: placed.at_version.clone(), tables: placed.tables.clone(),
            ..Default::default()
        })),
        ..Default::default()
    });
    let owners = placed.rows.iter().zip(&placed.owners).map(|(row, frame)| {
        let mut digest = Sha256::new_with_prefix(b"rtdb/r105/owner-opening/v1\0");
        digest.update(row.encode_length_delimited_to_vec());
        digest.update(frame.encode_length_delimited_to_vec());
        (frame.shard, digest.finalize().into())
    }).collect();
    let opening = ScanCertificateOpening { shared, owners };
    if let Some(prior) = prior.filter(|prior| prior.opening.shared == opening.shared) {
        placed.reuse_of = Some(Bytes::copy_from_slice(&prior.digest));
        placed.judge = None;
        placed.at_version = None;
        placed.tables = None;
        let evidence = std::mem::take(&mut placed.rows).into_iter().zip(std::mem::take(&mut placed.owners));
        for (fingerprint, (row, frame)) in opening.owners.iter().zip(evidence) {
            if prior.opening.owners.binary_search(fingerprint).is_ok() {
                placed.reused_owners.push(frame.shard);
            } else {
                placed.rows.push(row);
                placed.owners.push(frame);
            }
        }
    }
    Some(opening)
}

/// Remembers the delivered form, including its pool-signed query bindings.
pub fn scan_predecessor(wire: &proto::CutCertificate, opening: ScanCertificateOpening) -> ScanPredecessor {
    ScanPredecessor { digest: page_digest(wire), opening }
}

/// Certificate state for one ordered page stream.
#[derive(Default)]
pub struct PageCertificates {
    prior: Option<([u8; 32], Certificate)>,
}

impl PageCertificates {
    /// A scan includes its completed window. A feed supplies the previous inclusive version as `after`.
    pub fn encode_next(
        &mut self, certificate: Certificate, window: Option<CellRange>, after: Option<u64>,
    ) -> Result<proto::CutCertificate> {
        let mut wire = encode(&certificate)?;
        wire.scan_window = window.map(|window| proto::CellWindow { start: window.start, end: window.end });
        self.reduce(&mut wire, certificate, window, after);
        Ok(wire)
    }

    /// Shortens an already verified full feed certificate at the delivery point.
    pub fn reduce_feed(&mut self, wire: &mut proto::CutCertificate, after: u64) -> Result<()> {
        if let Some(Opening::SingleLog(frame)) = &wire.opening {
            decode_single_log(wire, frame, &AlignedFrames)?;
            self.at_boundary();
            return Ok(());
        }
        let certificate = decode_placed(wire)?;
        self.reduce(wire, certificate, None, Some(after));
        Ok(())
    }

    fn reduce(&mut self, wire: &mut proto::CutCertificate, certificate: Certificate, window: Option<CellRange>, after: Option<u64>) {
        let Some(Opening::CriticalPlaced(placed)) = &mut wire.opening else { unreachable!("the placed encoder constructs this arm") };
        if let Some((digest, prior)) = &self.prior
            && (after == Some(prior.version) || window.is_some() && certificate.version == prior.version)
            && prior.same_page_leaf(certificate.version)
            && prior.judge == certificate.judge && prior.at_version == certificate.at_version
            && prior.tables == certificate.tables && prior.undone == certificate.undone
        {
            placed.reuse_of = Some(Bytes::copy_from_slice(digest));
            placed.judge = None;
            placed.at_version = None;
            placed.tables = None;
            let mut rows = Vec::new();
            let mut frames = Vec::new();
            let evidence = std::mem::take(&mut placed.rows).into_iter().zip(std::mem::take(&mut placed.owners));
            for (owner, (row, frame)) in certificate.owners.iter().zip(evidence) {
                let previous = prior.owners.binary_search_by_key(&frame.shard, |held| held.at_v.row.shard);
                if previous.is_ok_and(|index| &prior.owners[index] == owner) {
                    placed.reused_owners.push(frame.shard);
                } else {
                    rows.push(row);
                    frames.push(frame);
                }
            }
            placed.rows = rows;
            placed.owners = frames;
        }
        self.prior = Some((page_digest(wire), certificate));
    }

    pub fn at_boundary(&mut self) { self.prior = None; }
}

/// Verifies `certificate` for a reply at `v` on `database` (R79 §3.3 steps 1–6), raising `state` only on success.
pub fn verify(
    certificate: &Certificate, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut HistoryState,
) -> Result<Verified> {
    core::verify(certificate, database, v, selection, kind, state).map_err(Invalid::anomaly)
}

/// Judges a reply's cut evidence: a certificate, single-log evidence (never `PLACED`), or the embedded database's none.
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
    fn aligned_and_placed_judges_keep_the_same_time_witness_wire_arm() {
        let aligned = encode_single_log_time_witness(&core::SingleLogTimeWitness::Judge).unwrap();
        let placed = encode_time_witness(&core::TimeWitness::Judge).unwrap();
        assert_eq!(aligned.encode_to_vec(), placed.encode_to_vec());
        assert_eq!(decode_single_log_time_witness(&aligned, &AlignedFrames).unwrap(), core::SingleLogTimeWitness::Judge);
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
    fn critical_placed_cut_requires_the_installed_decoder() {
        let wire = proto::CutCertificate {
            version: 7,
            opening: Some(Opening::CriticalPlaced(proto::PlacedCutCertificate::default())),
            ..Default::default()
        };
        let decoded = proto::CutCertificate::decode(wire.encode_to_vec().as_slice()).unwrap();
        let mut state = ClientState::default();
        let verdict = verify_wire(&decoded, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut state);
        assert_eq!(verdict.unwrap_err().code, UNSUPPORTED_CUT_EXTENSION);
        assert_eq!(state.history, HistoryState::default());

        let mut installed = ClientState::with_extension(&PlacedCutDecoder, HistoryState::default());
        let verdict = verify_wire(&decoded, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut installed);
        assert_eq!(verdict.unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(installed.history, HistoryState::default());
    }

    #[test]
    fn exact_cut_certificate_keeps_its_v1_bytes() {
        let exact = proto::CutCertificate {
            version: 7,
            tenancy: Some(proto::RangeProof::default()),
            scan_window: Some(proto::CellWindow { start: 5, end: Some(9) }),
            read_selection: Some(proto::ReadSelectionBindings::default()),
            opening: Some(Opening::SingleLog(proto::owner_frame::Sealed::default())),
        };
        let v1 = [0x08, 7, 0x5a, 0, 0x62, 18, 0x09, 5, 0, 0, 0, 0, 0, 0, 0,
            0x11, 9, 0, 0, 0, 0, 0, 0, 0, 0x7a, 0, 0x82, 0x01, 0];
        assert_eq!(exact.encode_to_vec(), v1);
        assert_eq!(proto::CutCertificate::decode(v1.as_slice()).unwrap(), exact);
    }

    #[test]
    fn incomplete_r79_wire_cannot_advance_client_state() {
        let mut state = ClientState::with_extension(&PlacedCutDecoder, HistoryState::default());
        for placed in [
            proto::PlacedCutCertificate { judge: Some(proto::HomeProof::default()), ..Default::default() },
            proto::PlacedCutCertificate { rows: vec![proto::OwnerRow::default()], ..Default::default() },
        ] {
            let message = proto::CutCertificate { version: 7, opening: Some(Opening::CriticalPlaced(placed)), ..Default::default() };
            let error = verify_wire(&message, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut state).unwrap_err();
            assert_eq!(error.code, CERTIFICATE_INVALID);
            assert_eq!(state.history, HistoryState::default());
        }
    }

    #[test]
    fn wire_reuse_requires_a_previously_verified_page() {
        let wire = proto::CutCertificate {
            version: 11,
            opening: Some(Opening::CriticalPlaced(proto::PlacedCutCertificate {
                reuse_of: Some(Bytes::from_static(&[5; 32])), reused_owners: vec![0], ..Default::default()
            })),
            ..Default::default()
        };
        let mut state = ClientState::with_extension(&PlacedCutDecoder, HistoryState::default());
        let error = verify_wire(&wire, [1; 16], 11, &Selection::default(), &ReadKind::Feed { after: 10 }, &mut state).unwrap_err();
        assert_eq!(error.code, CERTIFICATE_INVALID);
        assert_eq!(state.history, HistoryState::default());
        assert!(decode_placed(&wire).is_err());
    }

    #[test]
    fn wire_range_keeps_its_leaf_and_boundary_positions() {
        use rtdb_history::mark_fold::TableLeaf;
        let table = TableLeaf { oid: 19 };
        let proof = RangeProof { first: 3, left: vec![[1; 32]], right: vec![[2; 32]] };
        let mut message = encode_range(&[table], &proof);
        assert_eq!(singleton::<TableLeaf>(&message).unwrap(), (table, proof));
        message.right[0] = Bytes::from_static(&[2; 31]);
        assert_eq!(singleton::<TableLeaf>(&message).unwrap_err().code, CERTIFICATE_INVALID);
    }

    #[test]
    fn wire_read_and_feed_boundaries_refuse_a_dropped_certificate() {
        let cut = proto::Cut { database_id: Bytes::from_static(&[1; 16]), position: 11, time_micros: None };
        let mut state = ClientState::default();
        let selection = Selection::default();
        let read = proto::ReadPage { cut: Some(cut.clone()), placed_from: Some(11), evidence: Some(Default::default()), ..Default::default() };
        let feed = proto::RowChangePage { through: Some(cut), after: 10, placement_boundary: true, ..Default::default() };
        assert_eq!(verify_read_page(&read, [1; 16], &selection, &ReadKind::Head, &mut state).unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(verify_change_page(&feed, [1; 16], 10, &selection, &mut state).unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(state.history, HistoryState::default());
    }

    #[test]
    fn owner_complete_through_distinguishes_an_absent_dependency_from_zero() {
        let wire = proto::OwnerCompleteThrough { edep_cover: Some(Default::default()), ..Default::default() };
        assert_eq!(proto::OwnerCompleteThrough::decode(wire.encode_to_vec().as_slice()).unwrap().edep_cover, Some(Default::default()));
        assert!(proto::OwnerCompleteThrough::default().encode_to_vec().is_empty());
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
    fn a_placed_restore_cannot_drop_its_certificate() {
        let database = [1; 16];
        let mut state = ClientState { history: HistoryState { placed_from: Some(5), ..HistoryState::default() }, ..ClientState::default() };
        let before = state.clone();
        let reply = crate::cell::v1::RestoreDone {
            cut: Some(proto::Cut { database_id: Bytes::from_static(&[1; 16]), position: 9, time_micros: Some(10) }),
            marker_home_lsn: Some(15),
            ..Default::default()
        };
        assert_eq!(verify_restore(&reply, database, &mut state).unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(state.history, before.history);
    }

    /// SHARD decision 11.1 (UNRUN): a single-log restore opening is refused once the authenticated first Place is at or below
    /// its cut, before the frame is opened and without moving the client's state. The positive case, a pre-Place cut after a
    /// Place, runs end to end in `host/tests/shard_lifecycle_guard.rs`.
    #[test]
    fn a_single_log_restore_opening_is_refused_at_or_after_the_first_place() {
        let database = [1; 16];
        let reply = |position: u64| crate::cell::v1::RestoreDone {
            cut: Some(proto::Cut { database_id: Bytes::from_static(&[1; 16]), position, time_micros: Some(10) }),
            undone: Some(crate::cell::v1::RestoreUndone { after: position, through: position + 3, owners: Vec::new() }),
            marker_home_lsn: Some(15),
            certificate: Some(proto::CutCertificate {
                version: position,
                opening: Some(Opening::SingleLog(proto::owner_frame::Sealed::default())),
                ..Default::default()
            }),
            ..Default::default()
        };
        for position in [5, 9] {
            let mut state = ClientState { history: HistoryState { placed_from: Some(5), ..HistoryState::default() }, ..ClientState::default() };
            let before = state.clone();
            let error = verify_restore(&reply(position), database, &mut state).unwrap_err();
            assert_eq!(error.code, CERTIFICATE_INVALID);
            assert!(error.message.as_deref().is_some_and(|message| message.contains("Downgrade")), "{error:?}");
            assert_eq!(state.history, before.history);
        }
        // Below the first Place the opening passes the topology check and is judged as Home's frame, which this empty one is not.
        let mut state = ClientState { history: HistoryState { placed_from: Some(5), ..HistoryState::default() }, ..ClientState::default() };
        let error = verify_restore(&reply(4), database, &mut state).unwrap_err();
        assert!(!error.message.as_deref().is_some_and(|message| message.contains("Downgrade")), "{error:?}");
    }

    #[test]
    fn an_observed_placement_or_loss_cannot_downgrade_to_unsigned_evidence() {
        let mut state = ClientState { history: HistoryState { placed_from: Some(5), ..HistoryState::default() }, ..ClientState::default() };
        let before = state.clone();
        let db = [1; 16];
        assert_eq!(verify_head_placement(None, None, db, &mut state).unwrap_err().code, CERTIFICATE_INVALID);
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
