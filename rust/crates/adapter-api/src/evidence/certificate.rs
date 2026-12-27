//! Authenticated Home cut evidence for the adapter wire.

use bytes::Bytes;
use rtdb_typed_model::query::{ScanCertificateOpening, ScanPredecessor};
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use rtdb_frame_evidence::certificate::{self as core, ClientState as HistoryState, CutEvidence, Invalid, ReadKind, SealedFrame, Selection, Verdict, Verified};
use rtdb_value::{coord::Lsn, error::{Anomaly, Code, Kind, Result, UnsupportedKind}};
use rtdb_domain::{cell::CellRange};

use crate::{data::v1::{self as proto, cut_certificate::Opening}, told::cut::Named};

pub use rtdb_frame_evidence::errors::CERTIFICATE_INVALID;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod certificate_step;
pub(crate) use certificate_step::event_follows;
use certificate_step as step;



pub const UNSUPPORTED_CUT_EXTENSION: Code =
    Code::new("rtdb.adapter/unsupported-cut-extension", Kind::Unsupported(UnsupportedKind::Unsupported));




pub(crate) fn unsupported_extension() -> Anomaly {
    Anomaly::from_code(UNSUPPORTED_CUT_EXTENSION, "The cut requires an installed cut verifier")
}

/// Evidence verification for an ordered client stream.
#[derive(Clone)]
pub struct ClientState {
    pub history: HistoryState,
    keepers: Option<std::sync::Arc<dyn core::EvidenceVerifier>>,
}

impl Default for ClientState {
    fn default() -> Self {
        Self { history: HistoryState::default(), keepers: None }
    }
}

impl ClientState {
    /// Installs the cell keeper verifier required to admit signed idle Beacon evidence.
    pub fn with_keeper_verifier(mut self, verifier: std::sync::Arc<dyn core::EvidenceVerifier>) -> Self {
        self.keepers = Some(verifier);
        self
    }



}



/// The authenticated Exact Applied address.
#[derive(Debug)]
pub struct AppliedOpening {
    /// Digest of the authenticated member header, including for an interior position.
    pub header_digest: [u8; 32],
    pub version: u64,
    pub time: i64,
    pub owner: u32,
    /// The signed commitment to the outcome recorded at this cut. [`super::reply::ReplyVerifier::applied`] and
    /// [`super::reply::ReplyVerifier::refused`] open it.
    pub decision: Option<[u8; 32]>,
}

/// Opens the frame of an Exact Applied reply and verifies that it names the cut.
///
/// The genesis brings its own key, so this does not show that a writer the cell certified signed anything:
/// [`super::reply::ReplyVerifier::applied`] does, and says whether the decision is shown committed.
pub fn exact_applied_frame(
    applied: &proto::Applied, database: [u8; 16],
) -> Result<AppliedOpening> {
    if !step::digest_sized(applied.batch_digest.len()) { return Err(Invalid::Ack.anomaly()); }
    exact_frame_at(required(&applied.sealed)?, required(&applied.frame)?, required(&applied.cut)?, database).map(|(_, opening)| opening)
}

/// Opens `frame` under its Exact seal and verifies that it is the frame of `database` at `cut`, taken at the cut's time.
/// The segment's own key proves this. Whether the cell certified that key's writer, and whether the batch was committed, are
/// [`super::reply::ReplyVerifier`]'s checks.
pub(super) fn exact_frame_at(
    sealed: &proto::SealEvidence, frame: &proto::FrameEvidence, cut: &proto::Cut, database: [u8; 16],
) -> Result<(SealedFrame, AppliedOpening)> {
    use rtdb_frame_evidence::frame_facts::{AlignedFacts, FrameClock, FrameFacts, VerifiedOpening};
    use rtdb_frame_evidence::writer_evidence::{TimedVersion, open_at_cut};

    let invalid = || Invalid::Ack.anomaly();
    let cut = cut.told().map_err(|_| invalid())?;
    let time = cut.time_micros.ok_or_else(invalid)?;
    let stated = TimedVersion {
        database: cut.database, version: cut.position, time: Some(time),
    };
    let ((frame, opening), decision) = open_at_cut(
        &database, &stated,
        || {
            let frame = sealed_frame(sealed, frame)?;
            let opening = frame.verified_opening().map_err(Invalid::anomaly)?;
            Ok((frame, opening))
        },
        |(frame, opening): &(SealedFrame, VerifiedOpening)| {
            if opening.opening().header.requires_extension() {
                return Err(unsupported_extension());
            }
            let signed = TimedVersion {
                database: frame.genesis.log_ref.log.0.to_be_bytes(),
                version: AlignedFacts.home_version(opening)?.0,
                time: match AlignedFacts.clock(opening)? {
                    FrameClock::Untimed => None,
                    FrameClock::Batch(time) => Some(time.0),
                },
            };
            Ok((signed, opening.opening().header.decision_digest()))
        },
        invalid(),
    )?;
    let opened = AppliedOpening { header_digest: opening.opening().header.digest(), version: cut.position, time, owner: 0, decision };
    Ok((frame, opened))
}

fn opens_frame(sealed: &proto::SealEvidence) -> bool {
    sealed.batch_fields().is_some_and(|[_, genesis, seal]| step::seal_inlined(sealed.kind() == proto::SealKind::Exact, genesis.len(), seal.len()))
}

/// The frame `frame` opens under `sealed`, which must be an Exact seal with its segment's genesis inlined (a certificate
/// judges an owner's segment by that genesis). Decoding verifies nothing; [`verify_wire`] and [`judge`] check the seal, and
/// [`SealedFrame::verify_writer`] checks who signed it.
pub fn sealed_frame(sealed: &proto::SealEvidence, frame: &proto::FrameEvidence) -> Result<SealedFrame> {
    if !opens_frame(sealed) {
        return Err(Invalid::Malformed.anomaly());
    }
    let [id, genesis, seal] = sealed.batch_fields().ok_or_else(|| Invalid::Malformed.anomaly())?;
    SealedFrame::decode(
        id, genesis, seal, &frame.header, &frame.record_leaf, frame.batch_index, &frame.siblings,
    ).map_err(Invalid::anomaly)
}

/// Checks the database named by a Cell head observation.
pub fn verify_head_observation(
    head: &crate::cell::v1::HeadEvidence, database: [u8; 16],
) -> Result<()> {
    if head.database_id.as_ref() != database {
        return Err(Invalid::Malformed.anomaly());
    }
    Ok(())
}

/// Verifies a singleton fork or loss successor birth.
///
/// The genesis brings its own key, so this does not show that a writer the cell certified signed anything:
/// [`super::reply::ReplyVerifier::birth`] does.
pub fn verify_fork_birth(
    evidence: &crate::cell::v1::ForkBirthEvidence, child: [u8; 16],
) -> Result<rtdb_history::lineage::ForkedBirth> {
    let sealed = required(&evidence.sealed)?;
    let opened = required(&evidence.frame)?;
    let frame = decode_birth_frame(sealed, opened)?;
    let facts = &rtdb_frame_evidence::frame_facts::AlignedFacts;
    let birth = frame.forked_birth(facts)?;
    if birth.child().0 != child { return Err(Invalid::Identity.anomaly()); }
    Ok(birth)
}

/// The frame of a birth, under an Exact seal that brings its genesis. Decoding verifies nothing.
fn decode_birth_frame(sealed: &proto::SealEvidence, opened: &proto::FrameEvidence) -> Result<SealedFrame> {
    if !opens_frame(sealed) {
        return Err(Invalid::Malformed.anomaly());
    }
    let [id, genesis, seal] = sealed.batch_fields().ok_or_else(|| Invalid::Malformed.anomaly())?;
    SealedFrame::decode_birth(
        id, genesis, seal, &opened.header, &opened.record_leaf, opened.batch_index, &opened.siblings,
    ).map_err(Invalid::anomaly)
}

/// A required wire field, refused as malformed evidence when absent.
pub fn required<T>(field: &Option<T>) -> Result<&T> {
    field.as_ref().ok_or_else(|| Invalid::Malformed.anomaly())
}

/// The cut that `cut` names. One without its position names none, and is never the empty database.
pub(super) fn told_cut(cut: &proto::Cut) -> Result<Named> {
    cut.told().map_err(|_| Invalid::Malformed.anomaly())
}

pub fn page_digest(wire: &proto::CutCertificate) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/r105/page-certificate/v1\0");
    digest.update(wire.encode_to_vec());
    digest.finalize().into()
}

/// Refuses a cut whose stated time is not the one its frame signs. A birth, a restore marker, an idle Beacon and any other
/// record without a transaction sign none, and there the time is the server's word.
fn stands_at_signed_time(header: &rtdb_frame_evidence::frame_header::FrameHeader, cut: &proto::Cut) -> Result<()> {
    if !step::signed_time_stands(header.system_time()?.map(|time| time.0), cut.time_micros) {
        return Err(Invalid::Judge.anomaly());
    }
    Ok(())
}

fn page_window(wire: &proto::CutCertificate) -> Result<Option<CellRange>> {
    let Some(window) = &wire.scan_window else { return Ok(None) };
    let start = window.start.ok_or_else(|| Invalid::ScanWindow.anomaly())?;
    Ok(Some(CellRange { start, end: window.end }))
}

/// Checks the certificate from a wire reply against the requested cut and selection.
///
/// The genesis brings its own key, so this does not show that a writer the cell certified signed anything:
/// [`super::reply::ReplyVerifier::signed_cut`] does. The time of the cut is not compared here.
pub fn verify_wire(
    wire: &proto::CutCertificate, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
) -> Result<Verified> {
    let opening = required(&wire.opening)?;
    let scanned;
    let selection = match (kind, page_window(wire)?) {
        (ReadKind::ScanPage { covered_from }, Some(window)) => {
            scanned = core::scan_page_selection(selection, window, *covered_from).map_err(Invalid::anomaly)?;
            &scanned
        }
        (ReadKind::ScanPage { .. }, None) | (_, Some(_)) => return Err(Invalid::ScanWindow.anomaly()),
        (_, None) => selection,
    };
    match opening {
        Opening::SingleLog(frame) => {
            if !step::version_agrees(wire.version, v) {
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

impl super::reply::ReplyVerifier<'_> {
    /// Admit one strict physical page, including its cursor, under the exact
    /// signed query, catalog selection, writer and prior in-memory hold.
    /// The caller still judges row contents and disclosure.
    pub fn strict_scan(
        &self, page: &proto::ReadPage, queries: &[proto::Query], pool: &str,
        slot: &rtdb_trust::capability::PoolSignerSlot, state: &ClientState,
        previous: Option<&core::ScanContinuation>,
    ) -> Result<(Verified, Option<core::ScanContinuation>)> {
        let invalid = || Invalid::ScanWindow.anomaly();
        let strict = queries.first().filter(|query| matches!(query.shape, Some(proto::query::Shape::StrictScan(_))));
        let query = step::scan_item(queries.len(), strict).ok_or_else(invalid)?;
        let cut = required(&page.cut)?;
        let at = told_cut(cut)?;
        if at.database != self.database { return Err(Invalid::Identity.anomaly()); }
        let wire = required(&required(&page.evidence)?.certificate)?;
        page.admitted_edep()?;
        let binding = super::read_selection::verify(cut, wire, queries, self.cell, pool, slot)?;
        check_scan_page(page, wire, binding.selection())?;
        let window = page_window(wire)?.ok_or_else(invalid)?;
        let Opening::SingleLog(opening) = required(&wire.opening)?;
        let frame = decode_single_log_frame(opening)?;
        self.admit_writer(&frame)?;
        stands_at_signed_time(&frame.opening.header, cut)?;
        let mut original = query.clone();
        let supplied = original.section_after.take();
        let next = scan_successor(page)?;
        let (before, after) = step::scan_tokens(
            supplied.as_ref().map(|cursor| (cursor.cut.as_ref() == Some(cut), cursor.token.as_ref())),
            next.map(|cursor| (cursor.cut.as_ref() == Some(cut), cursor.token.as_ref())),
        ).ok_or_else(invalid)?;
        let request = core::ScanRequest {
            cut: rtdb_value::coord::Cut::new(at.database, at.position),
            time_micros: at.time_micros,
            query: super::read_selection::query_digest(&[original]),
            selection: binding.selection().clone(),
        };
        request.admit_page(&state.history, &frame, window, previous, before, after).map_err(Invalid::anomaly)
    }
}

/// A strict scan ends with ordinary rows or continues with one section of rows.
/// Neither form may carry an independent keyset or ranked continuation.
fn scan_successor(page: &proto::ReadPage) -> Result<Option<&proto::SectionCursor>> {
    use proto::answer::{Answer, section_page::Fragment};
    let invalid = || Invalid::ScanWindow.anomaly();
    let answer = step::scan_item(page.answers.len(), page.answers.first()).ok_or_else(invalid)?;
    let (rows, next) = match required(&answer.answer)? {
        Answer::Rows(rows) if step::scan_shape(page.complete, false) => (rows, None),
        Answer::SectionPage(section) if step::scan_shape(page.complete, true) => {
            let Fragment::Rows(rows) = required(&section.fragment)? else { return Err(invalid()) };
            (rows, Some(required(&section.resume)?))
        }
        _ => return Err(invalid()),
    };
    step::scan_next(rows.resume.is_some(), rows.ranked_resume.is_some(), rows.ranked_meta.is_some(), next)
        .map_err(|()| invalid())
}

/// Verifies the evidence of a wire read for the caller's selection, including the single-log downgrade check.
///
/// The genesis brings its own key, so this does not show that a writer the cell certified signed anything:
/// [`super::reply::ReplyVerifier::read_page`] does, for a request that asked for the signed cut. It also shows whether the
/// cut is committed. Where the frame signs no time, the time of the cut is the server's word.
pub fn verify_read_page(
    page: &proto::ReadPage, database: [u8; 16], selection: &Selection, kind: &ReadKind, state: &mut ClientState,
) -> Result<Option<Verdict>> {
    let cut = required(&page.cut)?;
    let at = told_cut(cut)?;
    if at.database != database { return Err(Invalid::Malformed.anomaly()); }
    let evidence = required(&page.evidence)?;
    page.admitted_edep()?;
    match &evidence.certificate {
        Some(wire) => certified_read_page(page, wire, database, selection, kind, state).map(Some),
        None => framed_read_page(evidence, cut, database, selection, kind, state),
    }
}

/// Judges a read page by its certificate, after the caller has bound its cut to `database`.
fn certified_read_page(
    page: &proto::ReadPage, wire: &proto::CutCertificate, database: [u8; 16], selection: &Selection, kind: &ReadKind,
    state: &mut ClientState,
) -> Result<Verdict> {
    let cut = required(&page.cut)?;
    let at = told_cut(cut)?;
    if matches!(kind, ReadKind::Exact) {
        return Err(unsupported_extension());
    }
    if matches!(kind, ReadKind::ScanPage { .. }) {
        check_scan_page(page, wire, selection)?;
        if let Some(Opening::SingleLog(frame)) = &wire.opening {
            let frame = decode_single_log_frame(frame)?.open().map_err(Invalid::anomaly)?;
            stands_at_signed_time(&frame.header, cut)?;
            verify_wire(wire, database, at.position, selection, kind, state)?;
            return Ok(Verdict::SingleLog { at: frame.at });
        }
    }
    verify_wire(wire, database, at.position, selection, kind, state).map(Verdict::Certified)
}

/// The record that a certified writer signed at the cut of a page of ordinary answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum PageRecord {
    /// The cut is the empty database, which has no record.
    Empty,
    /// `signs_time`: the time of the cut is the signed one. Otherwise the record signs none, and the time is the server's word.
    Frame { digest: [u8; 32], signs_time: bool },
    /// The cut this database was born at. The caller judges the origin.
    Birth { digest: [u8; 32], birth: BirthCut },
}

impl super::reply::ReplyVerifier<'_> {
    /// Opens the evidence of a page whose request set `ReadRequest.require_cut_evidence`: a writer the cell certified for this
    /// database signed the record that stands at the page's cut. [`Self::read_page`] says whether that cut is shown committed.
    ///
    /// The rows are the serving node's word. A scan page has a certificate of its own, which [`Self::strict_scan`] checks.
    pub fn page_record(&self, page: &proto::ReadPage) -> Result<PageRecord> {
        use proto::read_cut_evidence::Anchor;
        let cut = required(&page.cut)?;
        let at = told_cut(cut)?;
        if at.database != self.database { return Err(Invalid::Identity.anomaly()); }
        let evidence = required(&page.evidence)?;
        if evidence.certificate.is_some() { return Err(Invalid::Malformed.anomaly()); }
        match required(&evidence.anchor)? {
            Anchor::Genesis(_) if step::origin_stands_alone(at.position, evidence.frame.is_some(), evidence.sealed.is_some()) => {
                Ok(PageRecord::Empty)
            }
            Anchor::Genesis(_) => Err(Invalid::Malformed.anomaly()),
            Anchor::Record(_) => {
                let frame = read_cut_frame(evidence)?;
                self.admit_writer(&frame)?;
                core::single_log(&frame, self.database, at.position).map_err(Invalid::anomaly)?;
                let header = &frame.opening.header;
                stands_at_signed_time(header, cut)?;
                Ok(PageRecord::Frame { digest: header.digest(), signs_time: header.system_time()?.is_some() })
            }
            Anchor::Birth(_) => {
                let (frame, birth) = birth_cut_frame(evidence, cut, self.database)?;
                self.admit_writer(&frame)?;
                Ok(PageRecord::Birth { digest: frame.opening.header.digest(), birth })
            }
        }
    }
}

/// A scan page brings its certificate alone, and says that it is complete exactly when its window ends the requested one.
fn check_scan_page(page: &proto::ReadPage, wire: &proto::CutCertificate, selection: &Selection) -> Result<()> {
    let evidence = required(&page.evidence)?;
    if !step::scan_evidence_bare(evidence.anchor.is_some(), evidence.frame.is_some(), evidence.sealed.is_some()) {
        return Err(Invalid::Malformed.anomaly());
    }
    let ends_at = page_window(wire)?.ok_or_else(|| Invalid::ScanWindow.anomaly())?.end;
    let [requested] = selection.windows.as_slice() else { return Err(Invalid::ScanWindow.anomaly()) };
    if !step::completes_window(page.complete, ends_at, requested.end) {
        return Err(Invalid::ScanWindow.anomaly());
    }
    Ok(())
}

/// Judges a read page without a certificate by the frame it brings.
fn framed_read_page(
    evidence: &proto::ReadCutEvidence, cut: &proto::Cut, database: [u8; 16], selection: &Selection, kind: &ReadKind,
    state: &mut ClientState,
) -> Result<Option<Verdict>> {
    let invalid = || Invalid::Malformed.anomaly();
    let at = told_cut(cut)?;
    match kind {
        ReadKind::ScanPage { .. } => return Err(Invalid::ScanWindow.anomaly()),
        ReadKind::OwnerPage { .. } => return Err(Invalid::Downgrade.anomaly()),
        _ => {}
    }
    match &evidence.anchor {
        Some(proto::read_cut_evidence::Anchor::Genesis(_))
            if step::origin_stands_alone(at.position, evidence.frame.is_some(), evidence.sealed.is_some()) => Ok(None),
        Some(proto::read_cut_evidence::Anchor::Record(_)) => {
            let frame = read_cut_frame(evidence)?;
            stands_at_signed_time(&frame.opening.header, cut)?;
            let evidence = CutEvidence::SingleLog { frame: Box::new(frame) };
            judge(&evidence, database, at.position, selection, kind, &mut state.history).map(Some)
        }
        _ => Err(invalid()),
    }
}

/// The signed birth of a database that began with another's history, opened for the cut it was born at.
///
/// It says that this database began with the source's history through exactly this cut, and from which root object. It is
/// not a record of the cut: the source committed that one, in its own log. So [`verify_read_page`] refuses this evidence,
/// and a caller that wants it asks [`verify_birth_cut`] and judges the origin.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub struct BirthCut {
    /// Names the source, the cut, and whether this database succeeds its declared loss or branches from it.
    pub birth: rtdb_history::lineage::ForkedBirth,
    /// The digest of the root object this database was born on, which holds the rows at the cut. A fork or a loss successor
    /// states it in the segment genesis, and an import in the birth record. `None` when an empty segment came before the
    /// birth record: then only the record leaf commits to it, and that opens with the database's keys.
    pub root: Option<[u8; 32]>,
}

impl BirthCut {
    /// The database whose declared loss this one succeeds. A branch is refused: it continues a database that still stands.
    ///
    /// A client can prove a loss with this. The refusal of the lost database, with the successor and the cut that it names,
    /// is only the server's word and carries no certificate. The successor's writer signed both in this birth. A client
    /// that takes the refusal's word must compare the lost database and the cut with it. No client does so yet: outside
    /// tests nothing calls this function.
    pub fn succeeds_loss(&self) -> Result<rtdb_value::coord::DatabaseId> {
        match self.birth.origin() {
            rtdb_history::lineage::ForkOrigin::SucceedsLoss { lost, .. } => Ok(lost),
            rtdb_history::lineage::ForkOrigin::Branch { .. } => Err(Invalid::Loss.anomaly()),
        }
    }
}

/// Opens the birth evidence of a read of exactly the cut `database` was born at.
///
/// The caller checks the writer of the frame's segment, as for any frame. [`super::reply::ReplyVerifier::birth_cut`] does both.
pub fn verify_birth_cut(
    evidence: &proto::ReadCutEvidence, cut: &proto::Cut, database: [u8; 16],
) -> Result<BirthCut> {
    birth_cut_frame(evidence, cut, database).map(|(_, birth)| birth)
}

pub(super) fn birth_cut_frame(
    evidence: &proto::ReadCutEvidence, cut: &proto::Cut, database: [u8; 16],
) -> Result<(SealedFrame, BirthCut)> {
    let cut = told_cut(cut)?;
    if !step::anchor_matches(&cut.database, &database) { return Err(Invalid::Identity.anomaly()); }
    let (frame, birth) = birth_frame(evidence, database)?;
    let point = birth.birth.point().ok_or_else(|| Invalid::Malformed.anomaly())?.cut;
    if !step::birth_end(cut.position, cut.time_micros, point.basis.position(), point.system_time.0) {
        return Err(Invalid::Judge.anomaly());
    }
    Ok((frame, birth))
}

/// Verifies a requested change page that ends in the history `database` began with, and its exact resume position.
///
/// The birth record proves that the page's range belongs to the history this database began with, and from which root;
/// [`BirthCut::root`] is `None` when the evidence names none, and then only the cut is proved. It signs no frame of the
/// page's end, so [`verify_change_page`] refuses such a page, and the time of an end below the birth cut is the server's
/// word. That the page leaves no change out rests on the server running its own code (X-13), as for a page with its own
/// frame. The caller checks the writer, or asks
/// [`super::reply::ReplyVerifier::inherited_page`].
pub fn verify_inherited_page(page: &proto::RowChangePage, database: [u8; 16], after: u64) -> Result<BirthCut> {
    inherited_page_frame(page, database, after).map(|(_, birth)| birth)
}

pub(super) fn inherited_page_frame(
    page: &proto::RowChangePage, database: [u8; 16], after: u64,
) -> Result<(SealedFrame, BirthCut)> {
    let invalid = || Invalid::Malformed.anomaly();
    let cut = required(&page.through)?;
    let at = told_cut(cut)?;
    if at.database != database { return Err(Invalid::Identity.anomaly()); }
    if !step::inherited_page_admitted(page.after == after, at.position, after) { return Err(invalid()); }
    if !step::inherited_evidence_bare(
        page.sealed.is_some(), page.frame.is_some(), page.certificate.is_some(), page.owner_complete_through.is_some(),
    ) {
        return Err(invalid());
    }
    page.admitted_edep()?;
    inherited_cut_frame(required(&page.inherited)?, cut, database)
}

/// Verifies that `cut` lies in the history `database` began with. It says no more of the cut than [`verify_inherited_page`]
/// says of a page's end. The caller checks the writer, or asks [`super::reply::ReplyVerifier::inherited_cut`].
pub fn verify_inherited_cut(evidence: &proto::ReadCutEvidence, cut: &proto::Cut, database: [u8; 16]) -> Result<BirthCut> {
    inherited_cut_frame(evidence, cut, database).map(|(_, birth)| birth)
}

pub(super) fn inherited_cut_frame(
    evidence: &proto::ReadCutEvidence, cut: &proto::Cut, database: [u8; 16],
) -> Result<(SealedFrame, BirthCut)> {
    let cut = told_cut(cut)?;
    if !step::anchor_matches(&cut.database, &database) { return Err(Invalid::Identity.anomaly()); }
    if !step::real_position(cut.position) { return Err(Invalid::Malformed.anomaly()); }
    let (frame, birth) = birth_frame(evidence, database)?;
    let point = birth.birth.point().ok_or_else(|| Invalid::Malformed.anomaly())?.cut;
    if !step::inherited_end(cut.position, cut.time_micros, point.basis.position(), point.system_time.0) {
        return Err(Invalid::Judge.anomaly());
    }
    Ok((frame, birth))
}

/// Opens a birth anchor of `database`, whatever cut it states.
pub(super) fn birth_frame(evidence: &proto::ReadCutEvidence, database: [u8; 16]) -> Result<(SealedFrame, BirthCut)> {
    use rtdb_frame_evidence::frame_facts::FrameFacts as _;
    let invalid = || Invalid::Malformed.anomaly();
    let Some(proto::read_cut_evidence::Anchor::Birth(anchor)) = &evidence.anchor else { return Err(invalid()) };
    let (sealed, opened) = step::birth_inputs(
        evidence.certificate.is_some(), evidence.sealed.as_ref(), evidence.frame.as_ref(),
    ).ok_or_else(invalid)?;
    let frame = decode_birth_frame(sealed, opened)?;
    if !step::anchor_matches(anchor.frame_digest.as_ref(), &frame.opening.header.digest()) { return Err(invalid()); }
    let facts = &rtdb_frame_evidence::frame_facts::AlignedFacts;
    let birth = frame.birth(facts)?.forked().ok_or_else(invalid)?;
    if !step::anchor_matches(&birth.child().0, &database) { return Err(Invalid::Identity.anomaly()); }
    let source = match birth.imported_root() {
        Some(root) => step::BirthRoot::Imported {
            root,
            opened: facts.imported(&frame.verified_opening().map_err(Invalid::anomaly)?)?.is_some(),
        },
        None => step::BirthRoot::Genesis(frame.genesis_root()),
    };
    let root = step::birth_root(source).ok_or_else(invalid)?;
    Ok((frame, BirthCut { birth, root }))
}

/// Open the comparison origin under the key in the supplied segment.
/// Clients use [`super::reply::ReplyVerifier::registry_comparison_base`] to check the writer as well.
pub fn verify_registry_comparison_base(
    evidence: Option<&proto::ReadCutEvidence>, database: [u8; 16], after: u64,
) -> Result<u64> {
    let Some(evidence) = evidence else { return Ok(after) };
    registry_comparison_frame(evidence, database, after).map(|(_, base)| base)
}

pub(super) fn registry_comparison_frame(
    evidence: &proto::ReadCutEvidence, database: [u8; 16], after: u64,
) -> Result<(SealedFrame, u64)> {
    use rtdb_frame_evidence::frame_facts::{AlignedFacts, FrameFacts as _};
    let (frame, birth) = birth_frame(evidence, database)?;
    let first = AlignedFacts.home_version(&frame.verified_opening().map_err(Invalid::anomaly)?)?;
    let selected = birth.birth.point().map(|point| point.cut.basis.position());
    let base = step::registry_base(after, selected, first.0).ok_or_else(|| Invalid::Judge.anomaly())?;
    Ok((frame, base))
}

fn read_cut_frame(evidence: &proto::ReadCutEvidence) -> Result<SealedFrame> {
    let invalid = || Invalid::Malformed.anomaly();
    let Some(proto::read_cut_evidence::Anchor::Record(anchor)) = &evidence.anchor else { return Err(invalid()) };
    let sealed = evidence.sealed.as_ref().ok_or_else(invalid)?;
    let frame = sealed_frame(sealed, required(&evidence.frame)?)?;
    if anchor.frame_digest.as_ref() != frame.opening.header.digest() {
        return Err(invalid());
    }
    Ok(frame)
}

/// Opens the requested Home window at a retained read cut.
///
/// The genesis brings its own key, so this does not show that a writer the cell certified signed anything:
/// [`super::reply::ReplyVerifier::signed_cut`] does.
///
/// A selection with no tables requests the full database's coverage.
pub fn verify_owner_pass_cut(
    page: &proto::ReadPage, database: [u8; 16], selection: &Selection, state: &mut ClientState,
) -> Result<Verified> {
    let kind = if step::covers_database(selection.tables.len()) { ReadKind::Coverage } else { ReadKind::Pinned };
    let evidence = required(&page.evidence)?;
    let cut = required(&page.cut)?;
    let at = told_cut(cut)?;
    if at.database != database {
        return Err(Invalid::Malformed.anomaly());
    }
    if let Some(certificate) = &evidence.certificate {
        return verify_wire(certificate, database, at.position, selection, &kind, state);
    }
    let frame = read_cut_frame(evidence)?;
    stands_at_signed_time(&frame.opening.header, cut)?;
    core::verify_single_log_owner_cut(&frame, database, at.position, selection, &kind, &mut state.history, state.keepers.as_deref()).map_err(Invalid::anomaly)
}

/// Verifies a requested change page and its exact resume position.
///
/// The genesis brings its own key, so this does not show that a writer the cell certified signed anything: the caller asks
/// [`SealedFrame::verify_writer`] of the frame that [`sealed_frame`] opens. That the page leaves no change out rests on the
/// server running its own code. Where the frame signs no time, the time of the page's end is the server's word.
pub fn verify_change_page(
    page: &proto::RowChangePage, database: [u8; 16], after: u64, selection: &Selection, state: &mut ClientState,
) -> Result<Option<Verdict>> {
    let invalid = || Invalid::Malformed.anomaly();
    let cut = required(&page.through)?;
    let at = told_cut(cut)?;
    if at.database != database { return Err(invalid()); }
    if !step::change_page_admitted(
        page.after == after, at.position, after, page.owner_complete_through.is_some(), page.inherited.is_some(),
    ) {
        return Err(invalid());
    }
    let kind = ReadKind::Feed { after };
    page.admitted_edep()?;
    if let Some(certificate) = &page.certificate {
        return verify_wire(certificate, database, at.position, selection, &kind, state).map(Verdict::Certified).map(Some);
    }
    if step::origin_stands_alone(at.position, page.frame.is_some(), page.sealed.is_some()) {
        return Ok(None);
    }
    let sealed = page.sealed.as_ref().ok_or_else(invalid)?;
    let frame = sealed_frame(sealed, required(&page.frame)?)?;
    stands_at_signed_time(&frame.opening.header, cut)?;
    let evidence = CutEvidence::SingleLog { frame: Box::new(frame) };
    judge(&evidence, database, at.position, selection, &kind, &mut state.history).map(Some)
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


/// Refuses an owner page that does not lie between `after` and the position its owner is complete through, that names another
/// owner, or that carries evidence beside its owner's.
fn check_owner_page(
    page: &proto::RowChangePage, complete: &proto::OwnerCompleteThrough, position: u64, after: u64, owner: u32,
) -> Result<()> {
    let bare = step::owner_evidence_bare(
        complete.owner == Some(owner), page.sealed.is_some(), page.frame.is_some(), page.certificate.is_some(), page.inherited.is_some(),
    );
    match step::owner_route(page.after, after, position, complete.version, bare) {
        step::OwnerRoute::Refuse => Err(Invalid::Malformed.anomaly()),
        step::OwnerRoute::CheckEvents => moves_within_version(page).then_some(()).ok_or_else(|| Invalid::Malformed.anomaly()),
        step::OwnerRoute::Advanced => Ok(()),
    }
}

/// Whether a page that ends in the version it resumes at names events that lie behind each other.
fn moves_within_version(page: &proto::RowChangePage) -> bool {
    let (start, end) = (page.after_event.as_ref(), page.through_event.as_ref());
    let later = start.zip(end).is_some_and(|(start, end)| {
        step::event_follows(start.event_key.cmp(&end.event_key), start.interest, end.interest)
    });
    step::event_window_admitted(start.map(|start| start.event_key.len()), end.map(|end| end.event_key.len()), later)
}

/// Verifies an owner page against the caller's single table and cell window and the expected owner.
///
/// The genesis brings its own key, so this does not show that a writer the cell certified signed anything: the caller asks
/// [`SealedFrame::verify_writer`] of the page's frames.
pub fn verify_owner_change_page(
    page: &proto::RowChangePage, database: [u8; 16], after: u64, selection: &Selection, owner: u32, state: &mut ClientState,
) -> Result<Verified> {
    let invalid = || Invalid::Malformed.anomaly();
    let cut = told_cut(required(&page.through)?)?;
    let complete = required(&page.owner_complete_through)?;
    if cut.database != database { return Err(invalid()); }
    check_owner_page(page, complete, cut.position, after, owner)?;
    let certificate = required(&complete.certificate)?;
    page.admitted_edep()?;
    let witness = complete.time_witness.as_ref().map(decode_single_log_time_witness).transpose()?;
    let kind = ReadKind::OwnerPage { after, owner, witness };
    let mut next = state.clone();
    let verified = verify_wire(certificate, database, complete.version, selection, &kind, &mut next)?;
    let progress = verified.owner_page.as_ref().ok_or_else(invalid)?;
    *state = step::owner_history(
        progress.epoch, progress.time.map(|time| time.0), complete.epoch, complete.time_micros, next,
    ).ok_or_else(invalid)?;
    Ok(verified)
}

fn decode_single_log_time_witness(wire: &proto::TimeWitness) -> Result<core::SingleLogTimeWitness> {
    use proto::time_witness::Source;
    match required(&wire.source)? {
        Source::Judge(_) => Ok(core::SingleLogTimeWitness::Judge),
        Source::OwnerFrame(opened) => decode_single_log_frame(opened).map(Box::new).map(core::SingleLogTimeWitness::OwnerFrame),
    }
}

/// Encodes the original Exact seal and the opening of its frame.
pub fn encode_frame(frame: &SealedFrame) -> Result<(proto::SealEvidence, proto::FrameEvidence)> {
    let mut seal = Vec::new();
    frame.seal.put(&mut seal);
    let sealed = proto::SealEvidence {
        proof: Some(proto::CommitProof::batch(&frame.genesis.id().0.to_be_bytes(), &frame.genesis.bytes(), &seal)),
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
    if !step::owner_opening_bare(wire.scan_window.is_some(), wire.read_selection.is_some()) {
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
    wire.scan_window = Some(proto::CellWindow { start: Some(window.start), end: window.end });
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

    #[test]
    fn strict_scan_rows_have_exactly_one_continuation_kind() {
        use proto::answer::{Answer, Rows, SectionPage, section_page::Fragment};
        let mut page = proto::ReadPage { complete: true, ..Default::default() };
        assert!(scan_successor(&page).is_err());
        page.answers.push(proto::Answer { answer: Some(Answer::Rows(Rows::default())), ..Default::default() });
        assert_eq!(scan_successor(&page).unwrap(), None);
        page.answers.push(page.answers[0].clone());
        assert!(scan_successor(&page).is_err());
        page.answers.truncate(1);
        page.complete = false;
        assert!(scan_successor(&page).is_err());
        let next = proto::SectionCursor { cut: Some(Default::default()), token: Bytes::from_static(b"next") };
        let section = |rows, resume| Some(Answer::SectionPage(SectionPage { fragment: Some(Fragment::Rows(rows)), resume }));
        page.answers[0].answer = section(Rows::default(), None);
        assert!(scan_successor(&page).is_err());
        page.answers[0].answer = section(Rows::default(), Some(next.clone()));
        assert_eq!(scan_successor(&page).unwrap(), Some(&next));
        page.complete = true;
        assert!(scan_successor(&page).is_err());
        page.complete = false;
        for rows in [
            Rows { resume: Some(Default::default()), ..Default::default() },
            Rows { ranked_resume: Some(Default::default()), ..Default::default() },
            Rows { ranked_meta: Some(Default::default()), ..Default::default() },
        ] {
            page.answers[0].answer = section(rows, Some(next.clone()));
            assert!(scan_successor(&page).is_err());
        }
        assert_eq!(step::scan_tokens(Some((true, 1)), Some((true, 2))), Some((Some(1), Some(2))));
        assert_eq!(step::scan_tokens(Some((false, 1)), Some((true, 2))), None);
        assert_eq!(step::scan_tokens(Some((true, 1)), Some((false, 2))), None);
    }

    #[test]
    fn only_a_real_signed_endpoint_serves_both_exact_and_inherited_reads() {
        assert!(!step::real_position(0));
        assert!(!step::birth_end(0, Some(9), 0, 9));
        assert!(!step::birth_end(1, Some(9), 2, 9));
        assert!(step::inherited_end(1, None, 2, 9));
        assert!(step::inherited_end(1, Some(5), 2, 9));
        assert!(!step::inherited_end(3, Some(9), 2, 9));
        assert!(!step::inherited_end(2, None, 2, 9));
        assert!(!step::birth_end(2, Some(8), 2, 9));
        assert!(step::inherited_end(2, Some(9), 2, 9));
        assert!(step::birth_end(2, Some(9), 2, 9));
    }

    #[test]
    fn a_birth_requires_its_own_opening_and_the_entire_anchor() {
        assert_eq!(step::birth_inputs(false, Some(1), Some(2)), Some((1, 2)));
        assert_eq!(step::birth_inputs(true, Some(1), Some(2)), None);
        assert_eq!(step::birth_inputs(false, None::<u8>, Some(2)), None);
        assert_eq!(step::birth_inputs(false, Some(1), None::<u8>), None);
        assert!(!step::anchor_matches(&[7; 31], &[7; 32]));
        assert!(!step::anchor_matches(&[7; 16], &[8; 16]));
        assert!(step::anchor_matches(&[7; 32], &[7; 32]));
    }

    #[test]
    fn a_missing_genesis_root_is_allowed_but_an_unopened_import_is_refused() {
        use step::BirthRoot::{Genesis, Imported};
        assert_eq!(step::birth_root(Genesis(None::<u8>)), Some(None));
        assert_eq!(step::birth_root(Genesis(Some(1))), Some(Some(1)));
        assert_eq!(step::birth_root(Imported { root: 2, opened: true }), Some(Some(2)));
        assert_eq!(step::birth_root(Imported { root: 2, opened: false }), None);
    }

    fn evidence(kind: proto::SealKind, genesis: &[u8]) -> proto::SealEvidence {
        proto::SealEvidence {
            proof: Some(proto::CommitProof::batch(&[0; 16], genesis, &[1; 8])),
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
            scan_window: Some(proto::CellWindow { start: Some(5), end: Some(9) }),
            read_selection: Some(proto::ReadSelectionBindings::default()),
            opening: Some(Opening::SingleLog(proto::owner_frame::Sealed::default())),
        };
        let v1 = [0x08, 7, 0x62, 18, 0x09, 5, 0, 0, 0, 0, 0, 0, 0,
            0x11, 9, 0, 0, 0, 0, 0, 0, 0, 0x7a, 0, 0x82, 0x01, 0];
        assert_eq!(exact.encode_to_vec(), v1);
        assert_eq!(proto::CutCertificate::decode(v1.as_slice()).unwrap(), exact);
    }


    #[test]
    fn owner_complete_through_distinguishes_no_dependency_from_zero() {
        use super::super::edep::{Opening, admit, encode};
        for (dependency, expected) in [(None, None), (Some(0), Some((Opening::SingleLog, 0)))] {
            let edep_evidence = encode(dependency, Opening::SingleLog, 11).unwrap();
            let wire = proto::OwnerCompleteThrough { edep_evidence: edep_evidence.clone(), ..Default::default() };
            let decoded = proto::OwnerCompleteThrough::decode(wire.encode_to_vec().as_slice()).unwrap();
            assert_eq!(decoded.edep_evidence, edep_evidence);
            assert_eq!(admit(decoded.edep_evidence.as_ref(), Some(Opening::SingleLog), 11).unwrap(), expected);
        }
    }

    #[test]
    fn owner_resume_orders_interests_only_within_the_same_event() {
        use prost::Message as _;
        let complete = proto::OwnerCompleteThrough { owner: Some(0), version: 12, ..Default::default() };
        let event = |last, interest| {
            let mut key = [0u8; 32];
            key[31] = last;
            proto::ChangeEventPosition { event_key: key.to_vec().into(), interest }
        };
        let mut page = proto::RowChangePage {
            after: 10, after_event: Some(event(4, 17)), owner_complete_through: Some(complete.clone()), ..Default::default()
        };
        for (end, accepted) in [
            (None, true), (Some(event(3, u64::MAX)), false), (Some(event(4, 17)), false),
            (Some(event(4, 18)), true), (Some(event(5, 0)), true), (Some(proto::ChangeEventPosition::default()), false),
        ] {
            page.through_event = end;
            let decoded = proto::RowChangePage::decode(page.encode_to_vec().as_slice()).unwrap();
            let report = decoded.owner_complete_through.as_ref().unwrap();
            assert_eq!(check_owner_page(&decoded, report, 10, 10, 0).is_ok(), accepted);
        }
        page.after_event = None;
        assert!(check_owner_page(&page, &complete, 10, 10, 0).is_err());
        assert!(check_owner_page(&page, &complete, 12, 10, 0).is_ok());
        assert!(check_owner_page(&page, &complete, 13, 10, 0).is_err());
        assert!(check_owner_page(&page, &complete, 12, 11, 0).is_err());
        assert!(check_owner_page(&page, &complete, 12, 10, 1).is_err());
    }

    #[test]
    fn owner_history_requires_exact_epoch_and_time_presence_after_protobuf() {
        use prost::Message as _;
        let times = [None, Some(i64::MIN), Some(0), Some(i64::MAX)];
        for time_micros in times {
            let progress = proto::OwnerCompleteThrough { epoch: u64::MAX, time_micros, ..Default::default() };
            let decoded = proto::OwnerCompleteThrough::decode(progress.encode_to_vec().as_slice()).unwrap();
            for signed in times {
                let staged = step::owner_history(u64::MAX, signed, decoded.epoch, decoded.time_micros, 83);
                assert_eq!(staged, (time_micros == signed).then_some(83));
                assert_eq!(step::owner_history(0, signed, decoded.epoch, decoded.time_micros, 83), None);
            }
        }
    }

    #[test]
    fn owner_change_wire_preserves_absent_time_and_requires_its_nested_certificate() {
        use prost::Message as _;
        let t = |time_micros| proto::OwnerCompleteThrough { owner: Some(2), epoch: 3, version: 11, time_micros, ..Default::default() };
        assert_eq!(proto::OwnerCompleteThrough::decode(t(None).encode_to_vec().as_slice()).unwrap().time_micros, None);
        assert_eq!(proto::OwnerCompleteThrough::decode(t(Some(0)).encode_to_vec().as_slice()).unwrap().time_micros, Some(0));
        let page = proto::RowChangePage {
            after: 10,
            through: Some(proto::Cut { database_id: Bytes::from_static(&[1; 16]), position: Some(11), time_micros: None }),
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
    fn the_embedded_database_judges_through_the_same_verifier() {
        let cut = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new([1; 16], 7), system_time: rtdb_value::timestamp::Timestamp(17),
        };
        let check = |database, position| judge(&CutEvidence::Embedded { cut }, database, position,
            &Selection::default(), &ReadKind::Head, &mut HistoryState::default());
        assert_eq!(check([1; 16], 7).unwrap(), Verdict::Embedded { cut });
        assert!(check([2; 16], 7).is_err());
        assert!(check([1; 16], 8).is_err());
    }
}
