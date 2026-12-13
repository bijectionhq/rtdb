//! The one verifier of a reply's cut evidence (R79 §3.3), at the wire: RTDB's tests and Bijection decode a reply's
//! `SealEvidence` and `FrameEvidence` here. Base evidence is judged with the verifier `rtdb_history::certificate` holds,
//! which the embedded database judges with too; a critical placed opening is decoded, verified and reduced only by the
//! installed [`CutVerifier`]. There is no other certificate parser.
//!
//! Invalid evidence answers [`CERTIFICATE_INVALID`]. An uninstalled opening answers [`UNSUPPORTED_CUT_EXTENSION`].

use bytes::Bytes;
use rtdb_typed::query::{ScanCertificateOpening, ScanPredecessor};
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use rtdb_history::{
    AlignedFrames, FrameExtension,
    frame_header::FrameHeader,
    certificate::{self as core, ClientState as HistoryState, CutEvidence, Invalid, ReadKind, SealedFrame, Selection,
        Verdict, Verified},
    mark_fold::FoldLeaf,
    merkle::RangeProof,
};
use rtdb_value::{cell::CellRange, coord::Lsn, error::{Anomaly, Code, Kind, Result, UnsupportedKind}};

use crate::data::v1::{self as proto, cut_certificate::Opening};

pub use rtdb_history::errors::CERTIFICATE_INVALID;
use rtdb_history::evidence::{CarriedVersionCut, PlacedEvidence};
pub use rtdb_history::certificate::{OwnerIdentity, VerifiedBoundary};

/// What judging an Exact acknowledgement under a verified roster established.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckVerdict {
    Verified,
    Provisional,
    /// An authenticated owner row or segment range excludes the acknowledged frame.
    Contradiction(Invalid),
}

/// An acknowledgement roster the installed verifier authenticated (R79 §3.5). Only it judges a placed Exact acknowledgement's
/// actual frame; a roster that does not cover the frame answers [`AckVerdict::Provisional`].
pub trait VerifiedRoster: Send + Sync + std::fmt::Debug {
    fn verify_ack(
        &self, database: [u8; 16], v: u64, frame: &PlacedEvidence, state: &mut HistoryState,
    ) -> std::result::Result<AckVerdict, Invalid>;
}

pub const UNSUPPORTED_CUT_EXTENSION: Code =
    Code::new("rtdb.adapter/unsupported-cut-extension", Kind::Unsupported(UnsupportedKind::Unsupported));

/// The placed cut verifier, installed at the composition point (host). adapter-api names only this interface and never
/// its implementation, which `rtdb-shard-proof` owns; without one, a critical placed opening is refused typed as
/// [`UNSUPPORTED_CUT_EXTENSION`] before any client floor rises.
pub trait CutVerifier: Send + Sync {
    fn carry_edep(&self, version: u64) -> PlacedEvidence;
    fn encode_edep(&self, evidence: &PlacedEvidence) -> Result<proto::PlacedEdepEvidence>;
    fn admit_edep(&self, wire: &proto::PlacedEdepEvidence) -> Result<(PlacedEvidence, u64)>;

    /// Admits a delivered first placement Mark for `database` and answers the first placed version it authenticates.
    fn admit_mark(&self, mark: &proto::HomeProof, database: [u8; 16]) -> Result<u64>;
    /// Re-admits a retained first placement Mark (the log's bytes) for `database`, answering its first placed version and
    /// its wire form.
    fn encode_mark(&self, mark: &PlacedEvidence, database: [u8; 16]) -> Result<(u64, proto::HomeProof)>;
    /// The incarnation a delivered placed certificate names, unverified; the caller binds it to what it verifies next.
    fn incarnation(&self, wire: &proto::CutCertificate) -> Result<Lsn>;
    /// Verifies a delivered placed page (R79 §3.3, R105 reuse), raising `state` only on success and remembering its opening
    /// for the adjacent page.
    fn verify_page(
        &self, wire: &proto::CutCertificate, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind,
        state: &mut HistoryState,
    ) -> Result<Verified>;
    /// Verifies a carried placed certificate (R79 §3.3), raising `state` only on success.
    fn verify_evidence(
        &self, evidence: &PlacedEvidence, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind,
        state: &mut HistoryState,
    ) -> Result<Verified>;
    /// Checks that an Exact read's frame, at the read's own cut `position`, is a sealed owner of its placed certificate.
    fn verify_exact(&self, wire: &proto::CutCertificate, evidence: &proto::ReadCutEvidence, position: u64) -> Result<()>;
    /// Opens an Exact Applied's placed frame and its coordinator receipt before roster verification.
    fn open_applied(
        &self, frame: &SealedFrame, xact_opening: Option<&proto::XactOpening>, cut: &proto::Cut, database: [u8; 16],
    ) -> Result<AppliedOpening>;
    /// Authenticates an evidenced zero-query head's roster under its placed certificate's Mark (R79 §3.5).
    fn verify_ack_refresh(
        &self, opening: &proto::CutCertificate, roster: &Option<proto::AckRoster>, database: [u8; 16], version: u64,
        state: &mut HistoryState,
    ) -> Result<Box<dyn VerifiedRoster>>;
    /// Verifies a sharded restore's full surviving cut and the incarnation its signed Mark names (R79 §6).
    fn verify_restore(
        &self, wire: &proto::CutCertificate, cut: &proto::Cut, undone: &crate::cell::v1::RestoreUndone, marker_lsn: Lsn,
        database: [u8; 16], state: &mut HistoryState,
    ) -> Result<Verified>;
    /// Admits a full-coverage placed certificate at the cut's logical coordinate, carried opaque.
    fn certified_version_cut(&self, cut: rtdb_value::coord::Cut, wire: &proto::CutCertificate) -> Result<CarriedVersionCut>;
    /// The incarnation a carried placed certificate names: its Mark's home log position.
    fn certified_incarnation(&self, certificate: &PlacedEvidence) -> Result<Lsn>;
    /// The placed reduction of one ordered feed stream.
    fn feed_reducer(&self) -> Box<dyn FeedReducer>;
    /// The time witness of a placed owner page, carried opaque for the request that names it.
    fn decode_time_witness(&self, wire: &proto::TimeWitness) -> Result<PlacedEvidence>;
    /// The tables a placed opening's table proof classes as placed (unverified: the cut verifier checks them against the
    /// authenticated trail).
    fn placed_tables(&self, tables: &proto::TableProof) -> Result<std::collections::BTreeSet<u32>>;
    /// The server side of [`Self::decode`]: a carried certificate's authenticated wire fields.
    fn encode(&self, evidence: &PlacedEvidence) -> Result<proto::CutCertificate>;
    /// The sealed owner frame at a carried certificate's own version, which an Exact named cut ships beside it.
    fn exact_owner(&self, evidence: &PlacedEvidence) -> Result<Option<SealedFrame>>;
    /// A carried acknowledgement roster's wire form.
    fn encode_roster(&self, roster: &PlacedEvidence) -> Result<proto::AckRoster>;
    /// The server side of [`Self::decode_time_witness`].
    fn encode_time_witness(&self, witness: &PlacedEvidence) -> Result<proto::TimeWitness>;
}

/// The placed reduction of one ordered page stream (R105), owned by the installed verifier: it shortens an already verified
/// full feed certificate against the stream's previous page and remembers this one.
pub trait FeedReducer: Send + Sync {
    fn reduce(&mut self, wire: &mut proto::CutCertificate, after: u64) -> Result<()>;
}

/// The installed verifier, or the typed refusal of a composition that installs none.
pub(crate) fn require(verifier: Option<&'static dyn CutVerifier>) -> Result<&'static dyn CutVerifier> {
    verifier.ok_or_else(|| Anomaly::from_code(UNSUPPORTED_CUT_EXTENSION, "The cut requires an installed cut verifier"))
}

/// Evidence verification for an ordered client stream.
#[derive(Clone)]
pub struct ClientState {
    pub history: HistoryState,
    frames: &'static dyn FrameExtension,
    keepers: Option<std::sync::Arc<dyn core::IdentityVerifier>>,
    verifier: Option<&'static dyn CutVerifier>,
}

impl Default for ClientState {
    fn default() -> Self {
        Self { history: HistoryState::default(), frames: &AlignedFrames, keepers: None, verifier: None }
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

    pub fn with_verifier(verifier: &'static dyn CutVerifier, history: HistoryState) -> Self {
        Self { history, verifier: Some(verifier), ..Self::default() }
    }

    /// The client state of a composition, which installs one cut verifier or none.
    pub fn installed(verifier: Option<&'static dyn CutVerifier>, history: HistoryState) -> Self {
        Self { history, verifier, ..Self::default() }
    }

    fn require_verifier(&self) -> Result<&'static dyn CutVerifier> {
        require(self.verifier)
    }
}

/// The critical placed arm of a cut certificate, unopened. Its fields are decoded only by the installed verifier.
pub fn placed_opening(wire: &proto::CutCertificate) -> Result<&proto::PlacedCutCertificate> {
    match &wire.opening {
        Some(Opening::CriticalPlaced(opening)) => Ok(opening),
        Some(Opening::SingleLog(_)) | None => Err(Invalid::Malformed.anomaly()),
    }
}

/// The authenticated Exact Applied address and the optional opening for comparison with a placed roster.
#[derive(Debug)]
pub struct AppliedOpening {
    pub version: u64,
    pub time: i64,
    pub owner: u32,
    pub placed: Option<PlacedEvidence>,
}

/// Opens the frame of an Exact Applied reply and verifies that it names the cut.
pub fn exact_applied_frame(
    applied: &proto::Applied, database: [u8; 16], verifier: Option<&'static dyn CutVerifier>,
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
        return require(verifier)?.open_applied(&frame, applied.xact_opening.as_ref(), cut, database);
    }
    if applied.xact_opening.is_some() || frame.genesis.db.db.0.to_be_bytes() != database
        || AlignedFacts.line(&opening)?.version.0 != cut.position
        || AlignedFacts.clock(&opening)? != FrameClock::Batch(rtdb_value::timestamp::Timestamp(time))
    {
        return Err(invalid());
    }
    Ok(AppliedOpening { version: cut.position, time, owner: 0, placed: None })
}

/// Checks an Exact acknowledgement against the current verified roster, if it covers the commit.
/// A provisional result can be retried locally after an evidenced zero-query head read refreshes the roster.
pub fn verify_applied(
    applied: &proto::Applied, database: [u8; 16], cache: Option<&dyn VerifiedRoster>, state: &mut ClientState,
) -> Result<AckVerdict> {
    let AppliedOpening { version, placed, .. } = exact_applied_frame(applied, database, state.verifier)?;
    if let Some(frame) = placed {
        let Some(cache) = cache else { return Ok(AckVerdict::Provisional) };
        return cache.verify_ack(database, version, &frame, &mut state.history).map_err(Invalid::anomaly);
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
) -> Result<Box<dyn VerifiedRoster>> {
    let cut = required(&page.cut)?;
    if cut.database_id.as_ref() != database || !page.answers.is_empty() || page.speculative.is_some() {
        return Err(Invalid::Ack.anomaly());
    }
    let opening = required(&required(&page.evidence)?.certificate)?;
    placed_opening(opening)?;
    state.require_verifier()?.verify_ack_refresh(opening, &page.ack_roster, database, cut.position, &mut state.history)
}

/// Encodes a carried roster for the wire through the installed verifier, refused typed without one.
pub fn encode_roster_evidence(roster: &PlacedEvidence, verifier: Option<&'static dyn CutVerifier>) -> Result<proto::AckRoster> {
    require(verifier)?.encode_roster(roster)
}

/// The frame `frame` opens under `sealed`, which must be an Exact seal with its segment's genesis inlined (a certificate
/// judges an owner's segment by that genesis). Decoding verifies nothing; [`verify_wire`] and [`judge`] do.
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
            // The installed verifier authenticates the Mark for `database` and refuses a fold that names no placement or does
            // not cover it (`0 < placed_from <= w`).
            let placed_from = state.require_verifier()?.admit_mark(mark, database)?;
            if placed_from != first || state.history.placed_from.is_some_and(|known| first != known) {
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

/// Opens a full-coverage certificate at the cut's logical coordinate, without requiring an anchor frame at the cut. The
/// installed verifier decodes it; a composition without one refuses typed.
pub fn certified_version_cut(
    cut: &proto::Cut, wire: &proto::CutCertificate, verifier: Option<&'static dyn CutVerifier>,
) -> Result<CarriedVersionCut> {
    let database = cut.database_id.as_ref().try_into().map_err(|_| Invalid::Identity.anomaly())?;
    require(verifier)?.certified_version_cut(rtdb_value::coord::Cut::new(database, cut.position), wire)
}

/// The incarnation a carried placed certificate names, read by the installed verifier; a composition without one refuses
/// typed.
pub fn certified_incarnation(certificate: &PlacedEvidence, verifier: Option<&'static dyn CutVerifier>) -> Result<Lsn> {
    require(verifier)?.certified_incarnation(certificate)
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
        let frame = decode_single_log(wire, frame, state.frames)?;
        let mut next = state.clone();
        let verified = core::verify_single_log_owner_cut(
            &frame, database, cut.position, &coverage(), &ReadKind::Coverage, &mut next.history,
            next.keepers.as_deref(),
        ).map_err(Invalid::anomaly)?;
        *state = next;
        return Ok(Some(verified));
    }
    state.require_verifier()?.verify_restore(wire, cut, undone, marker_lsn, database, &mut state.history).map(Some)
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

/// Renders a retained first placement Mark through the installed verifier, which re-admits it for `database`; refused typed
/// without one.
pub fn encode_mark(
    mark: &PlacedEvidence, database: [u8; 16], verifier: Option<&'static dyn CutVerifier>,
) -> Result<(u64, proto::HomeProof)> {
    require(verifier)?.encode_mark(mark, database)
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
                ReadKind::ScanPage { .. } => decode_single_log_frame(frame, state.frames)?,
                ReadKind::OwnerPage { .. } => decode_single_log(wire, frame, state.frames)?,
                _ => return Err(Invalid::Malformed.anomaly()),
            };
            core::verify_single_log_owner_cut(&frame, database, v, selection, kind, &mut state.history, state.keepers.as_deref())
                .map_err(Invalid::anomaly)
        }
        Opening::CriticalPlaced(_) => state.require_verifier()?.verify_page(wire, database, v, selection, kind, &mut state.history),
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
    super::edep::admit(page.edep_evidence.as_ref(), Some(opening), state.verifier)?;
    super::edep::check_footprints(page, Some(opening), state.verifier)?;
    if let Some(wire) = &evidence.certificate {
        if matches!(kind, ReadKind::Exact) {
            placed_opening(wire)?;
            state.require_verifier()?.verify_exact(wire, evidence, cut.position)?;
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
    if matches!(kind, ReadKind::OwnerPage { .. } | ReadKind::PlacedOwnerPage { .. }) {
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
    if frame.opening.header.system_time().is_some_and(|time| Some(time.0) != cut.time_micros) {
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
        if frame.opening.header.system_time().is_some_and(|time| Some(time.0) != cut.time_micros) {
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
    let kind = if page.placement_boundary {
        ReadKind::FeedBoundary { after }
    } else {
        ReadKind::Feed { after }
    };
    let opening = page.certificate.as_ref().map(super::edep::Opening::of).transpose()?
        .unwrap_or(super::edep::Opening::SingleLog);
    super::edep::admit(page.edep_evidence.as_ref(), Some(opening), state.verifier)?;
    if let Some(certificate) = &page.certificate {
        return verify_wire(certificate, database, cut.position, selection, &kind, state).map(Verdict::Certified).map(Some);
    }
    if page.placement_boundary { return Err(invalid()); }
    if cut.position == 0 && page.frame.is_none() && page.frame_sealed.is_none() && page.sealed.is_none() {
        return Ok(None);
    }
    let sealed = page.frame_sealed.as_ref().or(page.sealed.as_ref()).ok_or_else(invalid)?;
    let evidence = CutEvidence::SingleLog { frame: Box::new(sealed_frame(sealed, required(&page.frame)?)?) };
    judge(&evidence, database, cut.position, selection, &kind, &mut state.history).map(Some)
}

/// Encodes the time proof attached to a placed owner page through the installed verifier, refused typed without one.
pub fn encode_time_witness(witness: &PlacedEvidence, verifier: Option<&'static dyn CutVerifier>) -> Result<proto::TimeWitness> {
    require(verifier)?.encode_time_witness(witness)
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

/// Verifies an owner page against the caller's single table and cell window and the expected owner.
/// A placement boundary uses `verify_change_page` at the handoff version.
pub fn verify_owner_change_page(
    page: &proto::RowChangePage, database: [u8; 16], after: u64, selection: &Selection, owner: u32, state: &mut ClientState,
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
        || complete.owner != owner || page.certificate.is_some()
        || page.placement_boundary
        || page.sealed.is_some() || page.frame.is_some() || page.frame_sealed.is_some()
    {
        return Err(invalid());
    }
    let certificate = required(&complete.certificate)?;
    let opening = Some(super::edep::Opening::of(certificate)?);
    super::edep::admit(page.edep_evidence.as_ref(), opening, state.verifier)?;
    super::edep::admit(complete.edep_evidence.as_ref(), opening, state.verifier)?;
    let kind = match required(&certificate.opening)? {
        Opening::SingleLog(_) => {
            let witness = complete.time_witness.as_ref().map(|wire| decode_single_log_time_witness(wire, state.frames)).transpose()?;
            ReadKind::OwnerPage { after, owner, witness }
        }
        Opening::CriticalPlaced(_) => {
            let verifier = state.require_verifier()?;
            let witness = complete.time_witness.as_ref().map(|wire| verifier.decode_time_witness(wire)).transpose()?;
            ReadKind::PlacedOwnerPage { after, owner, witness }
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

fn decode_single_log_time_witness(wire: &proto::TimeWitness, frames: &dyn FrameExtension) -> Result<core::SingleLogTimeWitness> {
    use proto::time_witness::Source;
    match required(&wire.source)? {
        Source::Judge(_) => Ok(core::SingleLogTimeWitness::Judge),
        Source::OwnerFrame(opened) => decode_single_log_frame(opened, frames).map(Box::new).map(core::SingleLogTimeWitness::OwnerFrame),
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
pub fn encode_single_log(version: u64, frame: &SealedFrame) -> Result<proto::CutCertificate> {
    Ok(proto::CutCertificate {
        version,
        opening: Some(Opening::SingleLog(encode_single_log_frame(frame)?)),
        ..Default::default()
    })
}

/// Encodes a lifecycle receipt's opening of its cut at `version` (SHARD decision 11.1). The placed arm is encoded by the
/// installed verifier and refused typed without one.
pub fn encode_opening(
    version: u64, opening: &core::CutOpening, verifier: Option<&'static dyn CutVerifier>,
) -> Result<proto::CutCertificate> {
    match opening {
        core::CutOpening::SingleLog(frame) => encode_single_log(version, frame),
        core::CutOpening::CriticalPlaced(evidence) => {
            let wire = encode_evidence(evidence, verifier)?;
            if wire.version != version { return Err(Invalid::Malformed.anomaly()); }
            Ok(wire)
        }
    }
}

/// The sealed owner frame at a carried certificate's own version, chosen by the installed verifier and refused typed without one.
pub fn exact_owner(evidence: &PlacedEvidence, verifier: Option<&'static dyn CutVerifier>) -> Result<Option<SealedFrame>> {
    require(verifier)?.exact_owner(evidence)
}

/// Encodes a carried certificate for the wire through the installed verifier (the one place a base carrier's certificate is
/// read back), refused typed without one; a malformed one is refused typed by the verifier.
pub fn encode_evidence(evidence: &PlacedEvidence, verifier: Option<&'static dyn CutVerifier>) -> Result<proto::CutCertificate> {
    require(verifier)?.encode(evidence)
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
pub struct PageCertificates {
    verifier: Option<&'static dyn CutVerifier>,
    placed: Option<Box<dyn FeedReducer>>,
}

impl PageCertificates {
    /// A stream of the composition's installed verifier, which alone decodes and reduces a delivered placed certificate.
    pub fn new(verifier: Option<&'static dyn CutVerifier>) -> Self {
        Self { verifier, placed: None }
    }

    /// Shortens an already verified full feed certificate at the delivery point.
    pub fn reduce_feed(&mut self, wire: &mut proto::CutCertificate, after: u64) -> Result<()> {
        if let Some(Opening::SingleLog(frame)) = &wire.opening {
            decode_single_log(wire, frame, &AlignedFrames)?;
            self.at_boundary();
            return Ok(());
        }
        let placed = match self.placed.take() {
            Some(placed) => placed,
            None => require(self.verifier)?.feed_reducer(),
        };
        self.placed.insert(placed).reduce(wire, after)
    }

    pub fn at_boundary(&mut self) { self.placed = None; }
}

/// Verifies carried placed evidence for a reply at `v` on `database` (R79 §3.3 steps 1–6) with the installed verifier,
/// raising `state` only on success; a composition without one refuses typed.
pub fn verify_evidence(
    evidence: &PlacedEvidence, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
) -> Result<Verified> {
    state.require_verifier()?.verify_evidence(evidence, database, v, selection, kind, &mut state.history)
}

/// Judges a reply's base cut evidence: single-log evidence (never `PLACED`) or the embedded database's none. Placed evidence
/// is judged only by the installed verifier.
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
    fn aligned_judge_witness_round_trips_and_a_placed_one_requires_the_installed_verifier() {
        let aligned = encode_single_log_time_witness(&core::SingleLogTimeWitness::Judge).unwrap();
        assert_eq!(decode_single_log_time_witness(&aligned, &AlignedFrames).unwrap(), core::SingleLogTimeWitness::Judge);
        let placed = PlacedEvidence::framed(rtdb_history::evidence::EvidenceTag::TIME_WITNESS, b"\"Judge\"".to_vec());
        assert_eq!(encode_time_witness(&placed, None).unwrap_err().code, UNSUPPORTED_CUT_EXTENSION);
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
    fn placed_reduction_and_carried_verification_require_the_installed_verifier() {
        let mut wire = proto::CutCertificate {
            version: 7,
            opening: Some(Opening::CriticalPlaced(proto::PlacedCutCertificate::default())),
            ..Default::default()
        };
        let before = wire.clone();
        let mut pages = PageCertificates::new(None);
        assert_eq!(pages.reduce_feed(&mut wire, 6).unwrap_err().code, UNSUPPORTED_CUT_EXTENSION);
        assert_eq!(wire, before);
        let evidence = PlacedEvidence::framed(rtdb_history::evidence::EvidenceTag::CUT_CERTIFICATE, b"{}".to_vec());
        let mut state = ClientState::default();
        let verdict = verify_evidence(&evidence, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut state);
        assert_eq!(verdict.unwrap_err().code, UNSUPPORTED_CUT_EXTENSION);
        assert_eq!(state.history, HistoryState::default());
    }

    #[test]
    fn critical_placed_cut_requires_the_installed_verifier() {
        let wire = proto::CutCertificate {
            version: 7,
            opening: Some(Opening::CriticalPlaced(proto::PlacedCutCertificate::default())),
            ..Default::default()
        };
        let decoded = proto::CutCertificate::decode(wire.encode_to_vec().as_slice()).unwrap();
        for mut state in [ClientState::default(), ClientState::installed(None, HistoryState::default())] {
            let verdict = verify_wire(&decoded, [1; 16], 7, &Selection::default(), &ReadKind::Head, &mut state);
            assert_eq!(verdict.unwrap_err().code, UNSUPPORTED_CUT_EXTENSION);
            assert_eq!(state.history, HistoryState::default());
        }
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
