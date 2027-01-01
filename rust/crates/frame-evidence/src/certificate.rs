//! The base judge of a reply's cut evidence (R79 §5, CR5): what a client checks of single-log and embedded evidence, from
//! the reply alone, with no writer epoch and without asking any node.
//!
//! **Where it lives.** RTDB's tests, Bijection (through `rtdb_adapter_api::evidence::certificate`) and the embedded
//! writer all judge base evidence with [`judge`] here. The code sits in this Foundation
//! crate, beside the frame header it opens, so `rtdb-embedded` and hosted adapters share one
//! base verifier without taking a transport dependency: one code serves every path, and the
//! embedded path names its absent frame ([`CutEvidence::Embedded`]) rather than skipping a check.
//!

//!
//! Single-log evidence (CR5) is the anchor frame at `v` under its Exact seal, which must not carry `PLACED`: a placed
//! database's answer never reaches a client as single-log evidence. In the log of an embedded database several frames stand at
//! one version, and only the one that made it, or that a segment begins with, shows that it was committed. The signed header
//! says which, so the judge needs no body.

#![allow(unexpected_cfgs)]

#[path = "certificate_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod certificate_step;
use certificate_step::{self as step, AnomalyKind, Route};
#[path = "certificate_w32_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod certificate_w32_step;
use certificate_w32_step::{self as page_step, EmbeddedCut, Turn};

pub use logkeeper_contract::EvidenceVerifier;
pub use crate::errors::Invalid;

use logkeeper_contract::{BatchSeal, Lsn, SegmentGenesis, SegmentId};
use rtdb_storage_encoding::coord::{HOME_OWNER, Lsn as HomeLsn, Version};
use rtdb_value::{error::Anomaly, timestamp::Timestamp};
use rtdb_domain::cell::CellRange;

use crate::frame_header::{FrameCoordinates, FrameHeader, FrameOpening, is_local_cell};
use crate::writer_evidence::BatchOpening;
use crate::writer_evidence::{VerifiedBatch, WriterSegment, admit_segment, authenticate_frame};
use crate::{frame_facts::VerifiedOpening, frame_header::open_receipt};
use crate::commit::{CommitEnvelope, ProofVerifier, VerifiedCommit};

/// The most bytes of a segment genesis a verifier decodes from a reply. A genesis holds its members, one certified writer
/// key and at most one predecessor fence, so a real one is a small fraction of this.
pub const MAX_GENESIS_BYTES: usize = 64 << 10;

impl Invalid {
    pub fn anomaly(self) -> Anomaly {
        match step::anomaly_kind(self == Self::FrameExtensionUnsupported, self == Self::OtherReplication) {
            AnomalyKind::Extension => crate::frame_header::extension_unsupported(),
            AnomalyKind::Replication => Anomaly::from_code(crate::errors::REPLICATION_DIFFERS,
                "Another replication policy than this one wrote the evidence"),
            AnomalyKind::Invalid => Anomaly::from_code(crate::errors::CERTIFICATE_INVALID,
                format!("The cut evidence fails its check: {self:?}")),
        }
    }
}

/// Why an authenticated frame opens no fork of its segment's database.
#[derive(Debug)]
pub enum ForkRefused {
    /// The installed interpreter refused the frame.
    Facts(Anomaly),
    /// `Malformed` where the frame carries no fork. Otherwise its birth is not the one that this segment begins with.
    Birth(Invalid),
}

/// The fork that the authenticated `opening` records: that of the segment's database, alone in the segment's first batch.
/// An imported birth must also open its regional import at this frame's position and coordinates.
/// The caller has authenticated `opening` under `genesis` and `seal`.
pub fn opened_fork(
    genesis: &SegmentGenesis, seal: &BatchSeal, opening: &crate::frame_facts::VerifiedOpening, facts: &dyn crate::frame_facts::FrameFacts,
) -> Result<rtdb_history::lineage::ForkedBirth, ForkRefused> {
    let birth = facts.birth(opening).map_err(ForkRefused::Facts)?
        .and_then(rtdb_history::lineage::Birth::forked).ok_or(ForkRefused::Birth(Invalid::Malformed))?;
    begins_segment(genesis, seal, rtdb_history::lineage::Birth::Forked(birth)).map_err(ForkRefused::Birth)?;
    if !step::import_opened(birth.import_cut().is_some(), || facts.imported(opening).map(|root| root.is_some()))
        .map_err(ForkRefused::Facts)? {
        return Err(ForkRefused::Birth(Invalid::Seal));
    }
    Ok(birth)
}

/// `birth` is the segment's database's, alone in the first batch of the segment. A created database continues nothing.
fn begins_segment(genesis: &SegmentGenesis, seal: &BatchSeal, birth: rtdb_history::lineage::Birth) -> Result<(), Invalid> {
    let decision = step::birth_check(
        step::first_batch(seal.last.0, genesis.base.0, seal.previous_last.0, genesis.predecessor_end().0),
        crate::frame_header::commitment::birth_matches_database(&birth.database().0, &genesis.log_ref.log.0.to_be_bytes()),
        step::predecessor_allowed(
            matches!(birth, rtdb_history::lineage::Birth::Created { .. }),
            matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty { .. }),
        ),
    );
    birth_result(decision)
}

fn birth_result(decision: step::BirthCheck) -> Result<(), Invalid> {
    match decision {
        step::BirthCheck::Valid => Ok(()),
        step::BirthCheck::Seal => Err(Invalid::Seal),
        step::BirthCheck::Identity => Err(Invalid::Identity),
    }
}

/// A frame under its segment writer's Exact seal (R79 §3.2 "Sources of seals"), with its segment's genesis inlined.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedFrame {
    pub genesis: SegmentGenesis,
    pub seal: BatchSeal,
    pub opening: FrameOpening,
    pub payload: bytes::Bytes,
    pub path: BatchOpening,
}

struct FrameVerifier<'a> {
    frame: &'a SealedFrame,
    trust: &'a dyn EvidenceVerifier,
}

impl ProofVerifier for FrameVerifier<'_> {
    fn verify(&self, proof: Option<CommitEnvelope<'_>>) -> Result<VerifiedCommit, Invalid> {
        let frame = self.frame;
        let header = &frame.opening.header;
        let at = frame.position()?;
        let version = header.coordinates().and_then(|line| line.version(HomeLsn(at.0))).map_err(|_| Invalid::Malformed)?;
        let evidence = match proof {
            None => crate::writer_evidence::by_writer(&frame.seal, at),
            Some(envelope) => {
                let proof = crate::commit_proof::CommitProof::from_wire(envelope.kind, bytes::Bytes::copy_from_slice(envelope.bytes))
                    .ok_or(Invalid::Malformed)?;
                proof.verify(&frame.genesis, &frame.seal, self.trust)?
            }
        };
        Ok(VerifiedCommit {
            cut: rtdb_storage_encoding::coord::Cut::new(frame.genesis.log_ref.log.0.to_be_bytes(), version.0),
            header_digest: header.digest(),
            evidence,
        })
    }
}

/// What a verified [`SealedFrame`] establishes.
///
/// Its segment is `header.segment()`, which authentication has already matched to the genesis the evidence carries.
/// It holds no genesis digest: no reader verdict depends on one, and a registrar that binds one segment derives the digest
/// from the installed genesis bytes itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenedFrame {
    /// `L`: the frame's log position in its database.
    pub at: u64,
    /// `u`: the frame's version.
    pub version: u64,
    pub header: FrameHeader,
    /// The database the genesis names.
    pub database: [u8; 16],
}

impl OpenedFrame {
    pub(crate) fn from_authenticated(at: HomeLsn, header: FrameHeader, database: [u8; 16]) -> Result<Self, Invalid> {
        let version = header.coordinates().and_then(|coordinates| coordinates.version(at)).map_err(|_| Invalid::Malformed)?.0;
        Ok(Self { at: at.0, version, header, database })
    }
}

/// A segment of one database whose genesis names a writer key the cell's authority certified.
///
/// Only [`Self::decode`] makes one, so a caller that keeps it need not check the writer again: the certificate is judged at
/// the time the genesis was issued, which never changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CertifiedSegment(SegmentGenesis);

impl CertifiedSegment {
    /// The segment `id` that `genesis` digests to, under a writer `trust` certified.
    pub fn decode(id: &[u8], genesis: &[u8], trust: &dyn EvidenceVerifier) -> Result<Self, Invalid> {
        if !crate::frame_header::commitment::certified_segment_fits(genesis.len(), MAX_GENESIS_BYTES) {
            return Err(Invalid::Malformed);
        }
        let genesis = SegmentGenesis::decode(genesis).ok_or(Invalid::Malformed)?;
        if !step::wire_segment(genesis.id().0, id.try_into().ok().map(u128::from_be_bytes)) { return Err(Invalid::Malformed); }
        verify_writer(&genesis, trust)?;
        Ok(Self(genesis))
    }

    pub fn id(&self) -> [u8; 16] { self.0.id().0.to_be_bytes() }

    pub fn cell(&self) -> &str { self.0.log_ref.cluster.as_str() }

    pub fn database(&self) -> [u8; 16] { self.0.log_ref.log.0.to_be_bytes() }

    /// The identity of the writer that signs this segment.
    pub fn writer(&self) -> [u8; 32] { self.0.writer }

    /// The last position before the segment's first.
    pub fn opened_after(&self) -> u64 { self.0.predecessor_end().0 }

    fn require_hosted(&self) -> Result<(), Invalid> {
        if is_local_cell(&self.0.log_ref.cluster) { Err(Invalid::Downgrade) } else { Ok(()) }
    }

    /// Versions that the end of the batch `seal` signs and the commit signed with it have reached at least. A seal names log
    /// positions, and in a hosted log a version is never below its position. [`Self::signed_versions`] gives the versions
    /// themselves. The log of an embedded database has versions below their positions, so its seal gives no floor.
    pub fn signed_version_floor(&self, seal: &[u8]) -> Result<(Version, Version), Invalid> {
        self.require_hosted()?;
        let seal = BatchSeal::decode(seal).ok_or(Invalid::Malformed)?;
        crate::writer_evidence::VerifiedSeal::verify(&self.0, &seal).map_err(|_| Invalid::Seal)?;
        let lowest = FrameCoordinates::default();
        let version = |at| lowest.version(at).map_err(|_| Invalid::Malformed);
        Ok((version(HomeLsn(seal.last.0))?, version(HomeLsn(seal.commit.0))?))
    }

    /// The versions of the end of the batch `seal` signs and of the commit signed with it. The other arguments
    /// open one frame of that batch. A hosted log keeps one distance between its positions and its versions, so the frame's
    /// header states it for both. The log of an embedded database keeps none, and its segments are refused.
    pub fn signed_versions<S: AsRef<[u8]>>(
        &self, seal: &[u8], payload: &[u8], batch_index: u64, tags: &[S],
    ) -> Result<(Version, Version), Invalid> {
        self.require_hosted()?;
        let seal = BatchSeal::decode(seal).ok_or(Invalid::Malformed)?;
        let (opening, payload, path) = decode_opening(payload, batch_index, tags, false)?;
        let opened = SealedFrame { genesis: self.0.clone(), seal, opening, payload, path }.verified_opening()?;
        let header = &opened.opening().header;
        if header.requires_extension() { return Err(Invalid::FrameExtensionUnsupported); }
        let line = header.coordinates().and_then(|coordinates| coordinates.require_aligned()).map_err(|_| Invalid::Malformed)?;
        let version = |at| line.version(at).map_err(|_| Invalid::Malformed);
        Ok((version(HomeLsn(seal.last.0))?, version(HomeLsn(seal.commit.0))?))
    }
}

/// The frame opening, appended payload and batch path that wire fields carry. Decoding verifies nothing.
fn decode_opening<S: AsRef<[u8]>>(
    payload: &[u8], batch_index: u64, tags: &[S], birth_only: bool,
) -> Result<(FrameOpening, bytes::Bytes, BatchOpening), Invalid> {
    let payload = bytes::Bytes::copy_from_slice(payload);
    let parsed = crate::stored_frame::AppendedPayload::decode(&payload).map_err(|_| Invalid::Malformed)?;
    if !parsed.stored.opening.header.admits_opening(birth_only) {
        return Err(Invalid::Malformed);
    }
    Ok((parsed.stored.opening, payload, BatchOpening::decode(batch_index, tags)?))
}

/// Refuses a segment that another replication policy than that of `trust` wrote. Whoever goes on to call it invalid asks this
/// first, and asks it of the newest segment of a chain alone.
fn same_policy(genesis: &SegmentGenesis, trust: &dyn EvidenceVerifier) -> Result<(), Invalid> {
    logkeeper_contract::Cause::refuse_other(trust.now().replication(), &genesis.members).map_err(|_| Invalid::OtherReplication)
}

/// `trust` certified the genesis's writer key, and the segment has the replication those anchors require.
fn verify_writer(genesis: &SegmentGenesis, trust: &dyn EvidenceVerifier) -> Result<(), Invalid> {
    same_policy(genesis, trust)?;
    let shaped = genesis.well_formed_with_replication(trust.now().replication());
    if !crate::writer_evidence::certifies(shaped, || genesis.verify_kept_writer_binding(trust)) {
        return Err(Invalid::Writer);
    }
    Ok(())
}

impl WriterSegment {
    /// Authenticate a historical segment in the caller's cell and database.
    /// The writer binding names the issuing pool. A later move changes where
    /// to ask for a frame, but cannot change that signed binding. The caller
    /// still checks the requested cut and any independently held birth or feed.
    pub fn decode_history(
        cell: &str, database: [u8; 16], segment: [u8; 16], bytes: &[u8], trust: &dyn EvidenceVerifier,
    ) -> Result<Self, Invalid> {
        let writer = Self::decode(database, segment, bytes)?;
        let named = &writer.genesis().log_ref;
        admit_segment(
            cell.as_bytes(), &database, named.cluster.as_str().as_bytes(), &named.log.0.to_be_bytes(),
            Invalid::Identity, || verify_writer(writer.genesis(), trust),
        )?;
        Ok(writer)
    }

    /// Opens a receipt from a verified writer batch. Unlike a single-log
    /// read certificate, the receipt can name the segment's birth.
    ///
    /// The segment brings its own key: [`Self::decode_history`] says whether the cell certified it.
    pub fn open_frame(
        &self, batch: &VerifiedBatch, payload: &[u8],
        index: u64, tags: &[[u8; 32]],
    ) -> Result<OpenedFrame, Invalid> {
        let seal = batch.signed_seal();
        let payload_bytes = bytes::Bytes::copy_from_slice(payload);
        let verified = open_receipt(
            self.genesis().id().0, u128::from_be_bytes(batch.segment()), payload, index, tags, Invalid::Seal, Invalid::Malformed,
            |bytes, index| {
                let parsed = crate::stored_frame::AppendedPayload::decode(&bytes::Bytes::copy_from_slice(bytes)).ok()?;
                let canonical = step::hosted_opening(parsed.stored.opening.header.matches_cell(false), || {
                    parsed.encode().map_or_else(|_| None, |encoded| Some(encoded.to_vec()))
                })?;
                let at = parsed.stored.opening.batch_position(self.genesis(), seal, index).map(|p| p.0);
                Some((parsed.stored.opening, canonical, at))
            },
            |opening, at, index, tags| {
                let path = BatchOpening { index, tags: tags.to_vec() };
                VerifiedOpening::verify(Lsn(at), opening, &payload_bytes, self.genesis(), seal, &path, self.replication())
            },
        )?;
        OpenedFrame::from_authenticated(verified.at(), verified.into_opening().header, batch.database())
    }
}

impl SealedFrame {
    /// Builds a sealed frame from an already-decoded genesis, seal, appended payload and batch opening.
    pub fn from_payload(
        genesis: SegmentGenesis, seal: BatchSeal, payload: bytes::Bytes, path: BatchOpening,
    ) -> Result<Self, Invalid> {
        let parsed = crate::stored_frame::AppendedPayload::decode(&payload).map_err(|_| Invalid::Malformed)?;
        Ok(Self { genesis, seal, opening: parsed.stored.opening, payload, path })
    }

    /// The frame of the wire evidence's fields: the segment id, the inlined genesis and Exact seal, the appended payload
    /// and the frame's path in the batch. The birth record is a frame of its own version too, and [`Self::open`]
    /// checks its place.
    pub fn decode<S: AsRef<[u8]>>(
        segment_id: &[u8], genesis: &[u8], seal: &[u8], payload: &[u8], batch_index: u64, tags: &[S],
    ) -> Result<Self, Invalid> {
        Self::decode_with(segment_id, genesis, seal, payload, batch_index, tags, false)
    }

    /// The singleton birth opens with a genesis header.
    pub fn decode_birth<S: AsRef<[u8]>>(
        segment_id: &[u8], genesis: &[u8], seal: &[u8], payload: &[u8], batch_index: u64, tags: &[S],
    ) -> Result<Self, Invalid> {
        Self::decode_with(segment_id, genesis, seal, payload, batch_index, tags, true)
    }

    fn decode_with<S: AsRef<[u8]>>(
        segment_id: &[u8], genesis: &[u8], seal: &[u8], payload: &[u8], batch_index: u64, tags: &[S],
        birth_only: bool,
    ) -> Result<Self, Invalid> {
        let segment = SegmentId(u128::from_be_bytes(segment_id.try_into().map_err(|_| Invalid::Malformed)?));
        if !crate::frame_header::commitment::certified_segment_fits(genesis.len(), MAX_GENESIS_BYTES) {
            return Err(Invalid::Malformed);
        }
        let genesis = SegmentGenesis::decode(genesis).ok_or(Invalid::Malformed)?;
        if !step::same_segment(genesis.id().0, segment.0) {
            return Err(Invalid::Malformed);
        }
        let seal = BatchSeal::decode(seal).ok_or(Invalid::Malformed)?;
        let (opening, payload, path) = decode_opening(payload, batch_index, tags, birth_only)?;
        Ok(Self { genesis, seal, opening, payload, path })
    }

    /// Opens a database's singleton forked birth, as [`opened_fork`] judges it.
    pub fn forked_birth(&self, facts: &dyn crate::frame_facts::FrameFacts) -> rtdb_value::error::Result<rtdb_history::lineage::ForkedBirth> {
        if !self.opening.header.is_genesis() {
            return Err(Invalid::Seal.anomaly());
        }
        let verified = self.verified_opening().map_err(Invalid::anomaly)?;
        opened_fork(&self.genesis, &self.seal, &verified, facts).map_err(|refused| match refused {
            ForkRefused::Facts(error) => error,
            ForkRefused::Birth(invalid) => invalid.anomaly(),
        })
    }

    /// Authenticates the frame at its physical position under the Exact seal.
    pub fn authenticate(&self) -> Result<Lsn, Invalid> {
        let at = self.position()?;
        let replication = crate::writer_evidence::segment_replication(&self.genesis)?;
        authenticate_frame(&self.genesis, &self.seal, &self.opening, &self.payload, &self.path, at, replication)?;
        Ok(at)
    }

    /// Scope additional proof checks to this frame after authenticating the opening and admitting its writer.
    pub fn commit_verifier<'a>(&'a self, trust: &'a dyn EvidenceVerifier) -> impl ProofVerifier + 'a {
        FrameVerifier { frame: self, trust }
    }

    /// The strongest evidence for this frame's commit. The caller has authenticated the frame and its writer.
    pub fn committed(
        &self, proof: &crate::commit_proof::CommitProof, trust: &dyn EvidenceVerifier,
    ) -> Result<crate::writer_evidence::CommitEvidence, Invalid> {
        proof.verify(&self.genesis, &self.seal, trust)
    }

    pub fn verified_opening(&self) -> Result<crate::frame_facts::VerifiedOpening, Invalid> {
        let replication = crate::writer_evidence::segment_replication(&self.genesis)?;
        crate::frame_facts::VerifiedOpening::verify(self.position()?, self.opening.clone(), &self.payload, &self.genesis, &self.seal, &self.path,
            replication)
    }

    /// Checks that `trust` certified the writer whose key signs this segment, at the time its genesis was issued.
    /// The seal alone proves only that the frame agrees with the key its own genesis carries.
    pub fn verify_writer(&self, trust: &dyn EvidenceVerifier) -> Result<(), Invalid> {
        verify_writer(&self.genesis, trust)?;
        self.verify_idle_clock(trust)
    }

    /// A signed idle beacon must derive its claimed lower bound from its own kept keeper rounds.
    /// The lower bound is independent of the recorded timestamp of the data.
    fn verify_idle_clock(&self, trust: &dyn EvidenceVerifier) -> Result<(), Invalid> {
        let header = &self.opening.header;
        if header.idle_witness().is_some() {
            header.checked_idle_witness(&self.genesis.header(), self.position()?, trust).ok_or(Invalid::Judge)?;
        }
        Ok(())
    }

    /// Opens a database's singleton birth: the first frame of its first segment, alone in its batch.
    ///
    /// The genesis brings its own key: [`Self::verify_writer`] says whether the cell certified it.
    pub fn birth(&self, facts: &dyn crate::frame_facts::FrameFacts) -> rtdb_value::error::Result<rtdb_history::lineage::Birth> {
        if !self.opening.header.is_genesis() { return Err(Invalid::Seal.anomaly()); }
        let verified = self.verified_opening().map_err(Invalid::anomaly)?;
        let birth = facts.birth(&verified)?.ok_or_else(|| Invalid::Malformed.anomaly())?;
        self.require_birth_place(birth).map_err(Invalid::anomaly)?;
        Ok(birth)
    }

    fn require_birth_place(&self, birth: rtdb_history::lineage::Birth) -> Result<(), Invalid> {
        begins_segment(&self.genesis, &self.seal, birth)
    }

    /// The digest of the root that the database was born on, if the frame's segment is the first of its log.
    pub fn genesis_root(&self) -> Option<[u8; 32]> {
        match &self.genesis.predecessor {
            logkeeper_contract::Predecessor::Empty { opaque_root_digest } => Some(*opaque_root_digest),
            _ => None,
        }
    }

    fn position(&self) -> Result<Lsn, Invalid> {
        self.opening.batch_position(&self.genesis, &self.seal, self.path.index).ok_or(Invalid::Seal)
    }

    /// Verifies the seal under the genesis and the frame's inclusion at its position, and opens what it names.
    ///
    /// A birth record opens at its own version only. The cut that the database was born at lies below it and is opened by
    /// [`Self::birth`].
    ///
    /// The genesis brings its own key: [`Self::verify_writer`] says whether the cell certified it.
    pub fn open(&self) -> Result<OpenedFrame, Invalid> {
        let at = self.authenticate()?;
        let header = self.opening.header.clone();
        if !header.matches_cell(is_local_cell(&self.genesis.log_ref.cluster)) { return Err(Invalid::Identity); }
        match &header {
            FrameHeader::Continuing(_) | FrameHeader::Local(_) => {}
            FrameHeader::Extension { .. } => return Err(Invalid::FrameExtensionUnsupported),
            FrameHeader::Genesis { birth, .. } => self.require_birth_place(*birth)?,
        }
        OpenedFrame::from_authenticated(HomeLsn(at.0), header, self.genesis.log_ref.log.0.to_be_bytes())
    }
}

/// What a reply selects: its tables by oid and its cell windows (`[0, 2^64)` for a whole-table read).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Selection {
    pub tables: Vec<u32>,
    pub windows: Vec<CellRange>,
}

/// The signed time of an aligned owner page or an earlier frame of its log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SingleLogTimeWitness {
    Judge,
    OwnerFrame(Box<SealedFrame>),
}

/// The kind of reply the evidence answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadKind {
    Head,
    Pinned,
    /// A named-position read carrying an Exact frame at the selected version.
    Exact,
    /// A database-wide inventory of the owners of the complete cell space.
    Coverage,
    /// A strict scan page whose start must equal the end of the preceding page, or the requested start.
    ScanPage { covered_from: u64 },
    /// A feed page `(after, v]`.
    Feed { after: u64 },
    /// A page on the aligned version line.
    OwnerPage { after: u64, owner: u32, witness: Option<SingleLogTimeWitness> },
}

/// The physical position of the latest authenticated restore on this stream.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientState {
    pub incarnation_lsn: HomeLsn,
}

/// Checks that this page continues at `covered_from` and lies wholly inside the requested window.
pub fn scan_page_selection(selection: &Selection, window: CellRange, covered_from: u64) -> Result<Selection, Invalid> {
    if !page_step::page_continues(selection.tables.len(), &selection.windows, window, covered_from) {
        return Err(Invalid::ScanWindow);
    }
    Ok(Selection { tables: selection.tables.clone(), windows: vec![window] })
}


/// The scope of one physical scan. The pool authenticates the binding of the
/// original query to this cut and selection. Its cursor changes on every page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanRequest {
    pub cut: rtdb_storage_encoding::coord::Cut,
    pub time_micros: Option<i64>,
    pub query: [u8; 32],
    pub selection: Selection,
}

/// A passive, in-memory hold on the next cell of an admitted scan. Only the
/// verifier issues one. A transport cursor alone cannot reconstruct the hold.
#[derive(Clone, PartialEq, Eq)]
pub struct ScanContinuation {
    request: ScanRequest,
    incarnation: HomeLsn,
    token: Vec<u8>,
    start: u64,
}

/// Prints the scan and the cell it goes on at, and leaves the token out.
impl std::fmt::Debug for ScanContinuation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanContinuation")
            .field("request", &self.request)
            .field("incarnation", &self.incarnation)
            .field("start", &self.start)
            .finish_non_exhaustive()
    }
}

impl ScanRequest {
    /// Open a Home frame under its genesis and advance the exact preceding
    /// window. The adapter authenticates that genesis and the request before
    /// calling this method. A failure leaves the prior hold untouched.
    pub fn admit_page(
        self, state: &ClientState, frame: &SealedFrame, window: CellRange,
        previous: Option<&ScanContinuation>, after: Option<&[u8]>, next: Option<&[u8]>,
    ) -> Result<(Verified, Option<ScanContinuation>), Invalid> {
        let requested = single_window(&self.selection, Invalid::ScanWindow)?;
        let bound = previous.zip(after).map(|(held, token)| {
            page_step::hold_stands(held.request == self, held.incarnation.0, state.incarnation_lsn.0, held.token.as_slice() == token)
        });
        let start = page_step::held_start(requested.start, previous.map(|held| held.start), after.is_some(), bound)
            .ok_or(Invalid::ScanWindow)?;
        let selected = scan_page_selection(&self.selection, window, start)?;
        let verified = verify_single_log_owner_cut(
            frame, self.cut.database_id(), self.cut.position(), &selected,
            &ReadKind::ScanPage { covered_from: start }, &mut state.clone(), None,
        )?;
        match (page_step::page_turn(window.end, requested.end, after, next), next) {
            (Turn::Last, _) => Ok((verified, None)),
            (Turn::Next(start), Some(token)) => Ok((verified, Some(ScanContinuation {
                request: self, incarnation: state.incarnation_lsn, token: token.to_vec(), start,
            }))),
            (Turn::Refused, _) | (Turn::Next(_), None) => Err(Invalid::ScanWindow),
        }
    }
}

/// What a verified Home cut establishes for a requested cell window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verified {
    pub version: u64,
    pub window: CellRange,
    pub owner_page: Option<VerifiedOwnerPage>,
}

/// The scope owner and time lower bound authenticated for this page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedOwnerPage {
    pub owner: u32,
    pub epoch: u64,
    pub time: Option<Timestamp>,
}



#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CutEvidence {
    /// A single-log database's anchor frame at `v` under its Exact seal.
    SingleLog { frame: Box<SealedFrame> },
    /// The native coordinate of an embedded read. The issuing engine also
    /// checks its local cut token. This evidence has no replicated frame.
    Embedded { cut: rtdb_storage_encoding::coord::TimedCut },
}

/// What [`judge`] established.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Certified(Verified),
    /// Home's frame at `v`, at log position `at`.
    SingleLog { at: u64 },
    /// Coordinate agreement only. Local admission also requires the retained
    /// stamp and the key of the issuing embedded database.
    Embedded { cut: rtdb_storage_encoding::coord::TimedCut },
}

fn evidence_routes(kind: &ReadKind) -> (Route, bool) {
    step::read_routes(matches!(kind, ReadKind::OwnerPage { .. }), matches!(kind, ReadKind::ScanPage { .. }))
}

/// Judges a reply's cut evidence for database `database` at `v`. The one entry every path takes.
pub fn judge(
    evidence: &CutEvidence, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
    keepers: Option<&dyn EvidenceVerifier>,
) -> Result<Verdict, Invalid> {
    let (route, embedded) = evidence_routes(kind);
    match evidence {
        CutEvidence::SingleLog { frame } => match route {
            Route::Owner => verify_single_log_owner_cut(frame, database, v, selection, kind, state, keepers)
                .map(Verdict::Certified),
            Route::Frame => single_log(frame, database, v).map(|at| Verdict::SingleLog { at }),
            Route::Downgrade => Err(Invalid::Downgrade),
        },
        CutEvidence::Embedded { cut } => judge_embedded(cut, embedded, database, v),
    }
}

fn judge_embedded(cut: &rtdb_storage_encoding::coord::TimedCut, allowed: bool, database: [u8; 16], v: u64) -> Result<Verdict, Invalid> {
    match page_step::embedded_cut(allowed, cut.basis.database_id() == database, cut.basis.position(), v) {
        EmbeddedCut::Stands => Ok(Verdict::Embedded { cut: *cut }),
        EmbeddedCut::Unsigned => Err(Invalid::Downgrade),
        EmbeddedCut::OtherDatabase => Err(Invalid::Identity),
        EmbeddedCut::OtherVersion => Err(Invalid::Judge),
    }
}

/// CR5: single-log evidence is home's frame of `database` at `v`, and never a placed one. A stationary decision of an embedded
/// database stands at `v` and does not show that `v` was committed, so it is refused.
pub fn single_log(frame: &SealedFrame, database: [u8; 16], v: u64) -> Result<u64, Invalid> {
    open_single_log(frame, database, v).map(|opened| opened.at)
}

fn open_single_log(frame: &SealedFrame, database: [u8; 16], v: u64) -> Result<OpenedFrame, Invalid> {
    let opened = frame.open()?;
    if !page_step::shows_version(opened.database == database, opened.version, v, opened.header.witnesses_version()) {
        return Err(Invalid::SingleLog);
    }
    Ok(opened)
}

/// What a reply without exactly one window fails.
fn without_window(kind: &ReadKind) -> Invalid {
    if matches!(kind, ReadKind::ScanPage { .. }) { Invalid::ScanWindow } else { Invalid::Owners }
}

fn require_cells(window: &CellRange) -> Result<(), Invalid> {
    if page_step::holds_a_cell(window.start, window.end_wide()) { Ok(()) } else { Err(Invalid::Owners) }
}

fn single_window(selection: &Selection, refusal: Invalid) -> Result<&CellRange, Invalid> {
    let [window] = selection.windows.as_slice() else { return Err(refusal) };
    Ok(window)
}

fn require_owner(after: u64, through: u64, owner: u32, tables: usize, window: CellRange) -> Result<(), Invalid> {
    match page_step::owner_request(after, through, owner, HOME_OWNER, tables, window) {
        None => Err(Invalid::Feed),
        Some(false) => Err(Invalid::Owners),
        Some(true) => Ok(()),
    }
}

/// Admits an owner page or a pass's opening cut on the single-log version line.
pub fn verify_single_log_owner_cut(
    frame: &SealedFrame, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
    keepers: Option<&dyn EvidenceVerifier>,
) -> Result<Verified, Invalid> {
    let opened = open_single_log(frame, database, v)?;
    let window = single_window(selection, without_window(kind))?;
    let owner_page = match kind {
        ReadKind::OwnerPage { after, owner, witness } => {
            require_owner(*after, v, *owner, selection.tables.len(), *window)?;
            let time = verify_single_log_time_witness(frame, &opened, state.incarnation_lsn, database, v, witness.as_ref(), keepers)?;
            Some(VerifiedOwnerPage { owner: *owner, epoch: 0, time })
        }
        ReadKind::ScanPage { covered_from } => scan_page_selection(selection, *window, *covered_from).map(|_| None)?,
        ReadKind::Pinned | ReadKind::Coverage => require_cells(window).map(|()| None)?,
        ReadKind::Head | ReadKind::Exact | ReadKind::Feed { .. } => return Err(Invalid::Downgrade),
    };
    Ok(Verified { version: v, window: *window, owner_page })
}

fn verify_single_log_time_witness(
    frame: &SealedFrame, judge: &OpenedFrame, incarnation: HomeLsn, database: [u8; 16], through: u64,
    witness: Option<&SingleLogTimeWitness>, keepers: Option<&dyn EvidenceVerifier>,
) -> Result<Option<Timestamp>, Invalid> {
    let time = judge.header.system_time().map_err(|_| Invalid::FrameExtensionUnsupported)?;
    if !step::time_admitted(time.is_some(), matches!(witness, Some(SingleLogTimeWitness::Judge))) {
        return Err(Invalid::Judge);
    }
    match witness {
        Some(SingleLogTimeWitness::Judge) => witnessed_time(frame, judge, time, keepers),
        None => Ok(None),
        Some(SingleLogTimeWitness::OwnerFrame(owner)) => owner_time(owner, database, through, judge.at, incarnation, keepers),
    }
}

fn owner_time(
    owner: &SealedFrame, database: [u8; 16], through: u64, judge: u64, incarnation: HomeLsn,
    keepers: Option<&dyn EvidenceVerifier>,
) -> Result<Option<Timestamp>, Invalid> {
    let opened = owner.open()?;
    if !crate::frame_header::commitment::owner_frame_witness_valid(
        opened.version, through, judge, opened.at, incarnation.0,
    ) {
        return Err(Invalid::Feed);
    }
    let timed = open_single_log(owner, database, opened.version)?;
    let time = timed.header.system_time().map_err(|_| Invalid::FrameExtensionUnsupported)?;
    witnessed_time(owner, &timed, time, keepers)
}

fn witnessed_time(
    sealed: &SealedFrame, opened: &OpenedFrame, time: Option<Timestamp>, keepers: Option<&dyn EvidenceVerifier>,
) -> Result<Option<Timestamp>, Invalid> {
    if time.is_some() { return Ok(time); }
    let keepers = keepers.ok_or(Invalid::Judge)?;
    same_policy(&sealed.genesis, keepers)?;
    opened.header.checked_idle_witness(&sealed.genesis.header(), Lsn(opened.at), keepers).map(Some).ok_or(Invalid::Judge)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    #[test]
    fn birth_refusals_preserve_check_order() {
        use super::{Invalid, birth_result, step};
        assert_eq!(birth_result(step::birth_check(false, false, false)), Err(Invalid::Seal));
        assert_eq!(birth_result(step::birth_check(true, false, false)), Err(Invalid::Identity));
        assert_eq!(birth_result(step::birth_check(true, true, false)), Err(Invalid::Seal));
        assert_eq!(birth_result(step::birth_check(true, true, true)), Ok(()));
    }

    #[test]
    fn only_a_judge_can_witness_an_already_timed_frame() {
        assert!(!super::step::time_admitted(true, false));
        assert!(super::step::time_admitted(true, true));
        assert!(super::step::time_admitted(false, false));
    }

    use logkeeper_contract::{
        BatchSeal, Caller, Checkpoint, CheckpointEvidence, ClusterId, ED25519, EvidenceVerifier, FenceCertificate,
        GroupId, IdentitySignature, IdentitySigner, IdentityVerifier, KeeperId, LOG_FORMAT, LogId, LogRef, Lsn,
        Member, NodeId, OwnerGroup, PositionState, Predecessor, Replication, ScopeId, SegmentGenesis, SegmentHeader,
        SegmentId, SignKind, SignedPosition, Signer, Stamps, ZERO_NONCE, Zone, batch_digest, verify_signature,
    };
    use rtdb_domain::cell::CellRange;
    use rtdb_domain::lapse::ClockBounds;
    use rtdb_storage_encoding::coord::{HOME_OWNER, Lsn as HomeLsn, Version};
    use rtdb_value::timestamp::Timestamp;

    use crate::writer_evidence::BatchOpening;
    use super::{
        CertifiedSegment, ClientState, CutEvidence, Invalid, ReadKind, SealedFrame, Selection, SingleLogTimeWitness,
        Verdict, judge, single_log, verify_single_log_owner_cut,
    };
    use crate::frame_header::{ContinuingHeader, ContinuingTime, DecisionKind, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment, IdleRound, LOCAL_CELL, LocalHeader, LocalPlace};

    struct TestKeeper {
        id: KeeperId,
        zone: Zone,
        signer: Signer,
    }

    struct TestKeeperSigner<'a> {
        id: KeeperId,
        signer: &'a Signer,
    }

    impl IdentitySigner for TestKeeperSigner<'_> {
        fn node(&self) -> NodeId {
            NodeId(self.id.0)
        }

        fn sign(&self, kind: SignKind, bytes: &[u8]) -> std::io::Result<IdentitySignature> {
            IdentitySignature::new(
                logkeeper_contract::SignerCredential::RawPublicKey(self.signer.public_key()),
                ED25519,
                self.signer.sign(kind, bytes).to_vec(),
            )
        }
    }

    struct TestVerifier {
        keepers: Vec<TestKeeper>,
    }

    impl TestVerifier {
        fn standard() -> Self {
            Self {
                keepers: vec![
                    TestKeeper {
                        id: KeeperId(1),
                        zone: Zone::new("az1").unwrap(),
                        signer: Signer::from_seed(&[1u8; 32]),
                    },
                    TestKeeper {
                        id: KeeperId(2),
                        zone: Zone::new("az2").unwrap(),
                        signer: Signer::from_seed(&[2u8; 32]),
                    },
                    TestKeeper {
                        id: KeeperId(3),
                        zone: Zone::new("az3").unwrap(),
                        signer: Signer::from_seed(&[3u8; 32]),
                    },
                ],
            }
        }

        fn members(&self) -> Vec<Member> {
            self.keepers[..3]
                .iter()
                .map(|keeper| Member { keeper: keeper.id, zone: keeper.zone.clone(), store: logkeeper_contract::StoreIncarnation::volatile(keeper.id) })
                .collect()
        }

        fn sign_position(
            &self,
            keeper_index: usize,
            segment: SegmentId,
            state: PositionState,
            accepted: Lsn,
            chain: [u8; 32],
            at_us: i64,
            clock_bounds: ClockBounds,
            nonce: [u8; 32],
        ) -> SignedPosition {
            let keeper = &self.keepers[keeper_index];
            SignedPosition::sign(
                &TestKeeperSigner { id: keeper.id, signer: &keeper.signer },
                logkeeper_contract::StoreIncarnation::volatile(keeper.id),
                segment,
                state,
                accepted,
                chain,
                at_us,
                crate::frame_header::keeper_bounds(clock_bounds),
                nonce,
            )
            .expect("valid Ed25519 SignedPosition")
        }
    }

    impl IdentityVerifier for TestVerifier {
        fn replication(&self) -> Replication {
            Replication::Standard
        }

        fn verify_identity(
            &self,
            keeper: KeeperId,
            _at_ms: u64,
            kind: SignKind,
            bytes: &[u8],
            signature: &IdentitySignature,
        ) -> Option<Zone> {
            let entry = self.keepers.iter().find(|entry| entry.id == keeper)?;
            if signature.scheme != ED25519 {
                return None;
            }
            let sig = <&[u8; 64]>::try_from(signature.signature()).ok()?;
            verify_signature(&entry.signer.public_key(), kind, bytes, sig)
                .then(|| entry.zone.clone())
        }

        fn verify_keeper_node(
            &self,
            _keeper: KeeperId,
            _cluster: &ClusterId,
            _at_ms: u64,
            _kind: SignKind,
            _bytes: &[u8],
            _signature: &IdentitySignature,
        ) -> bool {
            false
        }

        fn verify_caller(
            &self,
            _at_ms: u64,
            _kind: SignKind,
            _bytes: &[u8],
            _signature: &IdentitySignature,
        ) -> Option<Caller> {
            None
        }

        fn snapshot(&self) -> Option<std::sync::Arc<dyn IdentityVerifier>> { None }
    }

    impl EvidenceVerifier for TestVerifier {
        fn now(&self) -> &dyn IdentityVerifier { self }

        fn unchanging(&self) -> Option<std::sync::Arc<dyn EvidenceVerifier>> { None }

        fn kept_identity(&self, id: KeeperId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Zone> {
            self.verify_identity(id, at_ms, kind, bytes, signature)
        }

        fn kept_keeper_node(
            &self, id: KeeperId, cluster: &ClusterId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
        ) -> bool {
            self.verify_keeper_node(id, cluster, at_ms, kind, bytes, signature)
        }

        fn kept_caller(&self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Caller> {
            self.verify_caller(at_ms, kind, bytes, signature)
        }
    }

    fn log_ref(db_u128: u128) -> LogRef {
        LogRef {
            cluster: ClusterId::new("cell").unwrap(),
            owner: GroupId::new(ScopeId::new("dom").unwrap(), OwnerGroup::new("pool").unwrap()),
            log: LogId(db_u128),
        }
    }

    fn test_genesis(
        db_u128: u128,
        base: Lsn,
        last_allowed: Lsn,
        nonce: u128,
        segment_signer: &Signer,
        members: Vec<Member>,
    ) -> SegmentGenesis {
        let log_ref = log_ref(db_u128);
        let root = [0x11; 32];
        let predecessor = if base == Lsn(1) {
            Predecessor::Empty { opaque_root_digest: root }
        } else {
            let parked = test_genesis(db_u128, Lsn(1), last_allowed, nonce, segment_signer, members.clone());
            Predecessor::Checkpoint(Box::new(Checkpoint {
                log_ref: log_ref.clone(),
                through: Lsn(base.0 - 1),
                chain: [0x22; 32],
                opaque_root_digest: root,
                evidence: CheckpointEvidence::Sealed {
                    genesis: parked.header(), fence_certificate: FenceCertificate { replies: Vec::new() }, tip: None,
                },
            }))
        };
        let writer_binding = IdentitySignature::new(
            logkeeper_contract::SignerCredential::RawPublicKey(segment_signer.public_key()),
            ED25519,
            vec![0u8; 64],
        )
        .unwrap();
        SegmentGenesis {
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            log_ref,
            writer: [0x33; 32],
            writer_node: NodeId(42),
            writer_binding,
            segment_key: segment_signer.public_key(),
            base,
            predecessor,
            members,
            nonce,
            last_allowed,
        }
    }

    fn seal_frame(
        genesis: &SegmentGenesis,
        segment_signer: &Signer,
        at: Lsn,
        header: FrameHeader,
    ) -> SealedFrame {
        let opening = FrameOpening { header, record_leaf: [0x44; 32] };
        let version = opening.header.coordinates().and_then(|c| c.version(HomeLsn(at.0))).map_or(at.0, |v| v.0);
        let payload = crate::stored_frame::AppendedPayload {
            database: genesis.log_ref.log.0.to_be_bytes(),
            at: at.0,
            version,
            epoch: 1,
            stored: crate::stored_frame::StoredFrame { opening: opening.clone(), ciphertext: bytes::Bytes::new() },
        }.encode().expect("encodable frame opening");
        let tag = crate::stored_frame::opaque_tag(&payload);
        let root = batch_digest(at, std::iter::once(tag)).expect("1-leaf opaque root");
        let seal = BatchSeal::sign_batch(
            segment_signer,
            genesis.id(),
            at,
            Lsn(at.0 - 1),
            if at == genesis.base { logkeeper_contract::chain_base(genesis.id()) } else { [0x55; 32] },
            [0x66; 32],
            root,
            at,
        );
        SealedFrame {
            genesis: genesis.clone(),
            seal,
            opening,
            payload,
            path: BatchOpening::alone(tag),
        }
    }

    fn idle_header_with_floor(
        segment: SegmentId,
        lo: Timestamp,
        floor: ClockBounds,
        rounds: Vec<IdleRound>,
        tail: BTreeMap<SegmentId, SegmentHeader>,
    ) -> FrameHeader {
        FrameHeader::Continuing(ContinuingHeader {
            segment,
            idle_rounds: rounds,
            time: ContinuingTime::Idle(lo),
            coordinates: FrameCoordinates::aligned(0),
            digest: [0x77; 32],
            commitment: HeaderCommitment::idle(floor, tail),
        })
    }

    fn idle_header(
        segment: SegmentId,
        lo: Timestamp,
        rounds: Vec<IdleRound>,
        tail: BTreeMap<SegmentId, SegmentHeader>,
    ) -> FrameHeader {
        idle_header_with_floor(segment, lo, ClockBounds::EXACT, rounds, tail)
    }

    fn untimed_header(segment: SegmentId) -> FrameHeader {
        FrameHeader::Continuing(ContinuingHeader {
            segment,
            idle_rounds: Vec::new(),
            time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::aligned(0),
            digest: [0x88; 32],
            commitment: None,
        })
    }

    #[test]
    fn a_printed_scan_continuation_tells_its_start_and_not_its_token() {
        let held = super::ScanContinuation {
            request: super::ScanRequest {
                cut: rtdb_storage_encoding::coord::Cut::new([1; 16], 42), time_micros: None, query: [0; 32],
                selection: default_selection(),
            },
            incarnation: HomeLsn(0), token: vec![201, 202, 203], start: 77,
        };
        let printed = format!("{held:?}");
        assert!(printed.contains("start: 77"), "{printed}");
        assert!(!printed.contains("token") && !printed.contains("201, 202, 203"), "{printed}");
    }

    fn default_selection() -> Selection {
        Selection { tables: vec![1], windows: vec![CellRange::ALL] }
    }

    fn wide_bounds() -> ClockBounds {
        ClockBounds { max_behind_us: 10_000_000, max_ahead_us: 10_000_000, max_rate_ppm: 500 }
    }

    fn fresh_round(
        verifier: &TestVerifier,
        segment: SegmentId,
        through: Lsn,
        accepted: Lsn,
        nonce: [u8; 32],
        readings: [(i64, ClockBounds); 3],
    ) -> IdleRound {
        let stamps = (0..3)
            .map(|idx| {
                let (at_us, bounds) = readings[idx];
                verifier.sign_position(
                    idx,
                    segment,
                    PositionState::Open,
                    accepted,
                    [0xaa; 32],
                    at_us,
                    bounds,
                    nonce,
                )
            })
            .collect();
        IdleRound { through, stamps: Stamps { segment, nonce: Some(nonce), stamps } }
    }

    fn append_round(
        verifier: &TestVerifier,
        segment: SegmentId,
        through: Lsn,
        accepted: Lsn,
        readings: [(i64, ClockBounds); 3],
    ) -> IdleRound {
        let stamps = (0..3)
            .map(|idx| {
                let (at_us, bounds) = readings[idx];
                verifier.sign_position(
                    idx,
                    segment,
                    PositionState::Open,
                    accepted,
                    [0xbb; 32],
                    at_us,
                    bounds,
                    ZERO_NONCE,
                )
            })
            .collect();
        IdleRound { through, stamps: Stamps { segment, nonce: None, stamps } }
    }

    /// Independent offline certificate regression (F14-1):
    /// `verify_single_log_owner_cut` and `judge` verify idle-Beacon lower bounds purely from
    /// each keeper's signed `ClockBounds`, supporting default (1.5 s), wide (10 s), and mixed
    /// heterogeneous keeper bounds (`per-answer` lowers), and failing closed when keepers or
    /// bounds disagree.
    /// An append asks under no nonce. A round that spells it as the zero nonce has the same bytes, so its header is one
    /// that a reader never decodes.
    #[test]
    fn a_header_that_its_bytes_do_not_read_back_has_no_commitment() {
        let verifier = TestVerifier::standard();
        let signer = Signer::from_seed(&[11u8; 32]);
        let seg = test_genesis(7, Lsn(1), Lsn(1000), 1, &signer, verifier.members()).id();
        let readings = [(20_000_000, ClockBounds::DEFAULT); 3];
        let append = append_round(&verifier, seg, Lsn(3), Lsn(3), readings);
        let fresh = fresh_round(&verifier, seg, Lsn(5), Lsn(4), [0x91; 32], readings);
        let mut respelled = append.clone();
        respelled.stamps.nonce = Some(ZERO_NONCE);
        let header = |append| idle_header(seg, Timestamp(18_500_000), vec![append, fresh.clone()], BTreeMap::new());
        let (read, unread) = (header(append), header(respelled));
        assert_eq!(read.encode().unwrap(), unread.encode().unwrap());
        assert!(read.commitment(&[4; 32]).is_ok());
        assert_eq!(unread.commitment(&[4; 32]).unwrap_err().code, crate::errors::FRAME_HEADER);
    }

    #[test]
    fn single_log_owner_cut_verifies_idle_witness_across_differing_and_mixed_signed_policies() {
        let verifier = TestVerifier::standard();
        let db_u128 = 7u128;
        let database = db_u128.to_be_bytes();
        let seg_signer = Signer::from_seed(&[11u8; 32]);
        let genesis = test_genesis(db_u128, Lsn(1), Lsn(1000), 1, &seg_signer, verifier.members());
        let seg = genesis.id();
        let at = Lsn(5);
        let nonce = [0x91; 32];
        let selection = default_selection();
        let kind = ReadKind::OwnerPage {
            after: 0,
            owner: HOME_OWNER,
            witness: Some(SingleLogTimeWitness::Judge),
        };

        // Policy 1: uniform 1.5 s signed bounds (raw 20 s -> lo 18.5 s).
        let default_round = fresh_round(
            &verifier,
            seg,
            at,
            Lsn(4),
            nonce,
            [(20_000_000, ClockBounds::DEFAULT); 3],
        );
        let default_frame = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header(seg, Timestamp(18_500_000), vec![default_round], BTreeMap::new()),
        );
        let verified = verify_single_log_owner_cut(
            &default_frame,
            database,
            at.0,
            &selection,
            &kind,
            &mut ClientState::default(),
            Some(&verifier),
        )
        .expect("1.5 s signed idle witness must verify offline");
        assert_eq!(verified.owner_page.unwrap().time, Some(Timestamp(18_500_000)));
        assert!(matches!(
            judge(
                &CutEvidence::SingleLog { frame: Box::new(default_frame.clone()) },
                database,
                at.0,
                &selection,
                &kind,
                &mut ClientState::default(),
                Some(&verifier),
            ),
            Ok(Verdict::Certified(_))
        ));
        assert_eq!(
            verify_single_log_owner_cut(
                &default_frame,
                database,
                at.0,
                &selection,
                &kind,
                &mut ClientState::default(),
                None,
            ),
            Err(Invalid::Judge),
            "offline idle verification must fail closed without a keeper IdentityVerifier"
        );

        // Policy 2: uniform 10 s signed bounds (raw 20 s -> lo 10 s; old 1.5 s bound 18.5 s rejected).
        let wide_round = fresh_round(
            &verifier,
            seg,
            at,
            Lsn(4),
            nonce,
            [(20_000_000, wide_bounds()); 3],
        );
        let wide_frame = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header(seg, Timestamp(10_000_000), vec![wide_round.clone()], BTreeMap::new()),
        );
        let verified_wide = verify_single_log_owner_cut(
            &wide_frame,
            database,
            at.0,
            &selection,
            &kind,
            &mut ClientState::default(),
            Some(&verifier),
        )
        .expect("10 s signed idle witness must verify offline");
        assert_eq!(verified_wide.owner_page.unwrap().time, Some(Timestamp(10_000_000)));

        let stale_policy_frame = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header(seg, Timestamp(18_500_000), vec![wide_round], BTreeMap::new()),
        );
        assert_eq!(
            verify_single_log_owner_cut(
                &stale_policy_frame,
                database,
                at.0,
                &selection,
                &kind,
                &mut ClientState::default(),
                Some(&verifier),
            ),
            Err(Invalid::Judge),
            "10 s signed stamps must reject a 1.5 s-widened Idle timestamp"
        );

        // Policy 3: mixed keeper fleet (k1 signs 1.5 s at 21.5 s; k2, k3 sign 10 s at 30 s).
        // Per-answer lowers are [20 s, 20 s, 20 s] -> exact proven lo = 20 s.
        // Uniform union-all widening (applying 10 s to k1) would produce 11.5 s and must be rejected.
        let mixed_round = fresh_round(
            &verifier,
            seg,
            at,
            Lsn(4),
            nonce,
            [
                (21_500_000, ClockBounds::DEFAULT),
                (30_000_000, wide_bounds()),
                (30_000_000, wide_bounds()),
            ],
        );
        let mixed_ok = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header(seg, Timestamp(20_000_000), vec![mixed_round.clone()], BTreeMap::new()),
        );
        let verified_mixed = verify_single_log_owner_cut(
            &mixed_ok,
            database,
            at.0,
            &selection,
            &kind,
            &mut ClientState::default(),
            Some(&verifier),
        )
        .expect("mixed per-answer signed bounds must verify at exact per-answer median");
        assert_eq!(verified_mixed.owner_page.unwrap().time, Some(Timestamp(20_000_000)));

        let mixed_uniform_wrong = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header(seg, Timestamp(11_500_000), vec![mixed_round], BTreeMap::new()),
        );
        assert_eq!(
            verify_single_log_owner_cut(
                &mixed_uniform_wrong,
                database,
                at.0,
                &selection,
                &kind,
                &mut ClientState::default(),
                Some(&verifier),
            ),
            Err(Invalid::Judge)
        );

        // Policy 4 (Option b durable floor): configured 3 s floor over 1.5 s-signed stamps widens
        // conservatively to 17 s and verifies offline without deployment config; inverse 500 ms
        // floor over 10 s-signed stamps cannot shrink below 10 s.
        let floor_3s = ClockBounds { max_behind_us: 3_000_000, max_ahead_us: 3_000_000, max_rate_ppm: 500 };
        let floor_500ms = ClockBounds { max_behind_us: 500_000, max_ahead_us: 500_000, max_rate_ppm: 500 };
        let signed_1_5s_round = fresh_round(
            &verifier,
            seg,
            at,
            Lsn(4),
            nonce,
            [(20_000_000, ClockBounds::DEFAULT); 3],
        );
        let widened_by_floor = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header_with_floor(seg, Timestamp(17_000_000), floor_3s, vec![signed_1_5s_round.clone()], BTreeMap::new()),
        );
        assert_eq!(widened_by_floor.verify_idle_clock(&verifier), Ok(()));
        let verified_floor = verify_single_log_owner_cut(
            &widened_by_floor,
            database,
            at.0,
            &selection,
            &kind,
            &mut ClientState::default(),
            Some(&verifier),
        )
        .expect("3 s durable floor over 1.5 s signed stamps must verify offline at 17 s");
        assert_eq!(verified_floor.owner_page.unwrap().time, Some(Timestamp(17_000_000)));
        assert_eq!(widened_by_floor.opening.header.idle_floor(), Some(floor_3s));

        let unapplied_floor = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header_with_floor(seg, Timestamp(18_500_000), floor_3s, vec![signed_1_5s_round], BTreeMap::new()),
        );
        assert_eq!(unapplied_floor.verify_idle_clock(&verifier), Err(Invalid::Judge));
        assert_eq!(
            verify_single_log_owner_cut(
                &unapplied_floor,
                database,
                at.0,
                &selection,
                &kind,
                &mut ClientState::default(),
                Some(&verifier),
            ),
            Err(Invalid::Judge),
            "idle Beacon with 3 s durable floor must reject 1.5 s-only lower bound"
        );

        let signed_10s_round = fresh_round(
            &verifier,
            seg,
            at,
            Lsn(4),
            nonce,
            [(20_000_000, wide_bounds()); 3],
        );
        let inverse_floor_ok = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header_with_floor(seg, Timestamp(10_000_000), floor_500ms, vec![signed_10s_round.clone()], BTreeMap::new()),
        );
        let verified_inverse = verify_single_log_owner_cut(
            &inverse_floor_ok,
            database,
            at.0,
            &selection,
            &kind,
            &mut ClientState::default(),
            Some(&verifier),
        )
        .expect("tight 500 ms floor must never shrink below 10 s signed keeper bounds");
        assert_eq!(verified_inverse.owner_page.unwrap().time, Some(Timestamp(10_000_000)));

        let inverse_shrunk = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header_with_floor(seg, Timestamp(19_500_000), floor_500ms, vec![signed_10s_round], BTreeMap::new()),
        );
        assert_eq!(
            verify_single_log_owner_cut(
                &inverse_shrunk,
                database,
                at.0,
                &selection,
                &kind,
                &mut ClientState::default(),
                Some(&verifier),
            ),
            Err(Invalid::Judge),
            "tight durable floor must never allow shrinking below signed keeper bounds"
        );
    }

    /// Independent offline certificate regression (F14-1 / C05-4):
    /// Across segment rollover, a prior-segment append round in `idle_tail` may dominate the
    /// fresh round; foreign-database tails, out-of-order appends, missing tail headers, and
    /// stale or pre-incarnation `OwnerFrame` witnesses are all rejected.
    #[test]
    fn single_log_owner_cut_prior_segment_tail_dominates_and_rejects_stale_or_foreign_tails() {
        let verifier = TestVerifier::standard();
        let db_u128 = 19u128;
        let database = db_u128.to_be_bytes();
        let prev_signer = Signer::from_seed(&[21u8; 32]);
        let curr_signer = Signer::from_seed(&[22u8; 32]);
        let prev_genesis = test_genesis(db_u128, Lsn(1), Lsn(1000), 1, &prev_signer, verifier.members());
        let curr_genesis = test_genesis(db_u128, Lsn(11), Lsn(1010), 2, &curr_signer, verifier.members());
        let prev_id = prev_genesis.id();
        let curr_id = curr_genesis.id();
        let at = Lsn(15);
        let nonce = [0x92; 32];
        let selection = default_selection();
        let judge_kind = ReadKind::OwnerPage {
            after: 0,
            owner: HOME_OWNER,
            witness: Some(SingleLogTimeWitness::Judge),
        };

        // S_prev append signed under 1.5 s (raw 20 s -> lo 18.5 s) beats S_curr fresh round
        // signed under 10 s (raw 25 s -> lo 15 s).
        let prev_append = append_round(
            &verifier,
            prev_id,
            Lsn(8),
            Lsn(9),
            [(20_000_000, ClockBounds::DEFAULT); 3],
        );
        let curr_fresh = fresh_round(
            &verifier,
            curr_id,
            at,
            Lsn(14),
            nonce,
            [(25_000_000, wide_bounds()); 3],
        );
        let tail = BTreeMap::from([(prev_id, prev_genesis.header())]);
        let dominating_frame = seal_frame(
            &curr_genesis,
            &curr_signer,
            at,
            idle_header(curr_id, Timestamp(18_500_000), vec![prev_append.clone(), curr_fresh.clone()], tail.clone()),
        );
        let verified = verify_single_log_owner_cut(
            &dominating_frame,
            database,
            at.0,
            &selection,
            &judge_kind,
            &mut ClientState::default(),
            Some(&verifier),
        )
        .expect("prior-segment append in idle_tail must dominate lower fresh round");
        assert_eq!(verified.owner_page.unwrap().time, Some(Timestamp(18_500_000)));

        // Sealing only the fresh bound (15 s) while carrying the dominating 18.5 s append fails.
        let ignoring_append = seal_frame(
            &curr_genesis,
            &curr_signer,
            at,
            idle_header(curr_id, Timestamp(15_000_000), vec![prev_append.clone(), curr_fresh.clone()], tail.clone()),
        );
        assert_eq!(
            verify_single_log_owner_cut(
                &ignoring_append,
                database,
                at.0,
                &selection,
                &judge_kind,
                &mut ClientState::default(),
                Some(&verifier),
            ),
            Err(Invalid::Judge)
        );

        // Missing prior-segment header from idle_tail fails header encoding and checked_idle_witness.
        let missing_tail_header = idle_header(
            curr_id,
            Timestamp(18_500_000),
            vec![prev_append.clone(), curr_fresh.clone()],
            BTreeMap::new(),
        );
        assert!(missing_tail_header.encode().is_err());
        assert!(missing_tail_header.checked_idle_witness(&curr_genesis.header(), at, &verifier).is_none());

        // Foreign-database segment header in idle_tail encodes cleanly but must be rejected as Invalid::Judge.
        let foreign_genesis = test_genesis(999u128, Lsn(1), Lsn(1000), 3, &prev_signer, verifier.members());
        let foreign_id = foreign_genesis.id();
        let foreign_append = append_round(
            &verifier,
            foreign_id,
            Lsn(8),
            Lsn(9),
            [(20_000_000, ClockBounds::DEFAULT); 3],
        );
        let foreign_frame = seal_frame(
            &curr_genesis,
            &curr_signer,
            at,
            idle_header(
                curr_id,
                Timestamp(18_500_000),
                vec![foreign_append, curr_fresh.clone()],
                BTreeMap::from([(foreign_id, foreign_genesis.header())]),
            ),
        );
        assert_eq!(
            verify_single_log_owner_cut(
                &foreign_frame,
                database,
                at.0,
                &selection,
                &judge_kind,
                &mut ClientState::default(),
                Some(&verifier),
            ),
            Err(Invalid::Judge),
            "prior-segment tail from another database must be rejected"
        );

        // Out-of-order append rounds (through 9 followed by through 7) must be rejected.
        let earlier_append = append_round(
            &verifier,
            prev_id,
            Lsn(7),
            Lsn(7),
            [(19_000_000, ClockBounds::DEFAULT); 3],
        );
        let non_monotonic_frame = seal_frame(
            &curr_genesis,
            &curr_signer,
            at,
            idle_header(
                curr_id,
                Timestamp(18_500_000),
                vec![prev_append, earlier_append, curr_fresh],
                tail,
            ),
        );
        assert_eq!(
            verify_single_log_owner_cut(
                &non_monotonic_frame,
                database,
                at.0,
                &selection,
                &judge_kind,
                &mut ClientState::default(),
                Some(&verifier),
            ),
            Err(Invalid::Judge),
            "non-monotonic prior append rounds must be rejected"
        );

        // SingleLogTimeWitness::OwnerFrame: earlier idle Beacon at Lsn(12) certifies untimed judge
        // at Lsn(15), but fails when OwnerFrame version >= through or precedes client incarnation.
        let owner_at = Lsn(12);
        let owner_fresh = fresh_round(
            &verifier,
            curr_id,
            owner_at,
            Lsn(11),
            [0x93; 32],
            [(20_000_000, ClockBounds::DEFAULT); 3],
        );
        let owner_idle_frame = seal_frame(
            &curr_genesis,
            &curr_signer,
            owner_at,
            idle_header(curr_id, Timestamp(18_500_000), vec![owner_fresh], BTreeMap::new()),
        );
        let untimed_judge = seal_frame(&curr_genesis, &curr_signer, at, untimed_header(curr_id));
        let owner_kind = ReadKind::OwnerPage {
            after: 0,
            owner: HOME_OWNER,
            witness: Some(SingleLogTimeWitness::OwnerFrame(Box::new(owner_idle_frame.clone()))),
        };
        let verified_owner = verify_single_log_owner_cut(
            &untimed_judge,
            database,
            at.0,
            &selection,
            &owner_kind,
            &mut ClientState::default(),
            Some(&verifier),
        )
        .expect("earlier idle OwnerFrame must certify untimed judge frame");
        assert_eq!(verified_owner.owner_page.unwrap().time, Some(Timestamp(18_500_000)));

        // OwnerFrame at same version as judge (`opened.version >= through`) is rejected as Invalid::Feed.
        let same_version_kind = ReadKind::OwnerPage {
            after: 0,
            owner: HOME_OWNER,
            witness: Some(SingleLogTimeWitness::OwnerFrame(Box::new(dominating_frame))),
        };
        assert_eq!(
            verify_single_log_owner_cut(
                &untimed_judge,
                database,
                at.0,
                &selection,
                &same_version_kind,
                &mut ClientState::default(),
                Some(&verifier),
            ),
            Err(Invalid::Feed)
        );

        // OwnerFrame from before client's latest authenticated restore incarnation is rejected.
        let mut post_restore = ClientState { incarnation_lsn: HomeLsn(14) };
        assert_eq!(
            verify_single_log_owner_cut(
                &untimed_judge,
                database,
                at.0,
                &selection,
                &owner_kind,
                &mut post_restore,
                Some(&verifier),
            ),
            Err(Invalid::Feed),
            "stale OwnerFrame preceding client incarnation_lsn must be rejected"
        );
    }

    /// Independent offline certificate negative controls:
    /// wrong signer, mismatched certified zone, duplicate keeper, wrong round/nonce/position,
    /// mutated signed `ClockBounds`, perturbed `ContinuingTime::Idle`, and wrong batch seal key.
    #[test]
    fn single_log_owner_cut_rejects_wrong_signer_zone_round_position_and_altered_evidence() {
        let mut verifier = TestVerifier::standard();
        let rogue_signer = Signer::from_seed(&[99u8; 32]);
        verifier.keepers.push(TestKeeper {
            id: KeeperId(99),
            zone: Zone::new("az4").unwrap(),
            signer: Signer::from_seed(&[99u8; 32]),
        });
        let db_u128 = 31u128;
        let database = db_u128.to_be_bytes();
        let seg_signer = Signer::from_seed(&[31u8; 32]);
        let genesis = test_genesis(db_u128, Lsn(1), Lsn(1000), 1, &seg_signer, verifier.members());
        let seg = genesis.id();
        let at = Lsn(5);
        let nonce = [0x94; 32];
        let selection = default_selection();
        let kind = ReadKind::OwnerPage {
            after: 0,
            owner: HOME_OWNER,
            witness: Some(SingleLogTimeWitness::Judge),
        };
        let check = |frame: &SealedFrame, v: &dyn EvidenceVerifier| {
            verify_single_log_owner_cut(
                frame,
                database,
                at.0,
                &selection,
                &kind,
                &mut ClientState::default(),
                Some(v),
            )
        };

        // 1. Wrong signer: non-member KeeperId(99) replaces member 1.
        let wrong_signer_round = IdleRound {
            through: at,
            stamps: Stamps {
                segment: seg,
                nonce: Some(nonce),
                stamps: vec![
                    verifier.sign_position(0, seg, PositionState::Open, Lsn(4), [0xaa; 32], 20_000_000, ClockBounds::DEFAULT, nonce),
                    verifier.sign_position(3, seg, PositionState::Open, Lsn(4), [0xaa; 32], 20_000_000, ClockBounds::DEFAULT, nonce),
                ],
            },
        };
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(18_500_000), vec![wrong_signer_round], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "non-member signer must be rejected");

        // 2. Mismatched certified zone: verifier reports az-wrong for KeeperId(1) vs genesis az1.
        let mut wrong_zone_verifier = TestVerifier::standard();
        wrong_zone_verifier.keepers[0].zone = Zone::new("az-wrong").unwrap();
        let good_round = fresh_round(&verifier, seg, at, Lsn(4), nonce, [(20_000_000, ClockBounds::DEFAULT); 3]);
        let good_frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(18_500_000), vec![good_round.clone()], BTreeMap::new()));
        assert_eq!(check(&good_frame, &wrong_zone_verifier), Err(Invalid::Judge), "certified zone mismatch must be rejected");

        // 3. Duplicate keeper (same keeper twice -> only 1 distinct member).
        let dup_stamp = verifier.sign_position(0, seg, PositionState::Open, Lsn(4), [0xaa; 32], 20_000_000, ClockBounds::DEFAULT, nonce);
        let dup_round = IdleRound {
            through: at,
            stamps: Stamps { segment: seg, nonce: Some(nonce), stamps: vec![dup_stamp.clone(), dup_stamp] },
        };
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(18_500_000), vec![dup_round], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "duplicate keeper stamps must be rejected");

        // 4. Wrong fresh round through != at, and fresh accepted >= at.
        let bad_through = fresh_round(&verifier, seg, Lsn(4), Lsn(3), nonce, [(20_000_000, ClockBounds::DEFAULT); 3]);
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(18_500_000), vec![bad_through], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "fresh round with through != at must be rejected");

        let bad_accepted = fresh_round(&verifier, seg, at, at, nonce, [(20_000_000, ClockBounds::DEFAULT); 3]);
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(18_500_000), vec![bad_accepted], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "fresh round with accepted >= at must be rejected");

        // 5. Wrong append round state (Fenced), position (accepted < through, accepted >= at, through >= at),
        //    and conflicting chains at the same accepted position.
        let fenced_append = IdleRound {
            through: Lsn(3),
            stamps: Stamps {
                segment: seg,
                nonce: None,
                stamps: (0..3)
                    .map(|idx| verifier.sign_position(idx, seg, PositionState::Fenced, Lsn(3), [0xbb; 32], 21_000_000, ClockBounds::DEFAULT, ZERO_NONCE))
                    .collect(),
            },
        };
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(19_500_000), vec![fenced_append, good_round.clone()], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "Fenced append stamp must be rejected");

        let under_accepted_append = append_round(&verifier, seg, Lsn(4), Lsn(3), [(21_000_000, ClockBounds::DEFAULT); 3]);
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(19_500_000), vec![under_accepted_append, good_round.clone()], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "append with accepted < through must be rejected");

        let at_accepted_append = append_round(&verifier, seg, Lsn(4), at, [(21_000_000, ClockBounds::DEFAULT); 3]);
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(19_500_000), vec![at_accepted_append, good_round.clone()], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "append with accepted >= at must be rejected");

        let at_through_append = append_round(&verifier, seg, at, at, [(21_000_000, ClockBounds::DEFAULT); 3]);
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(19_500_000), vec![at_through_append, good_round.clone()], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "append with through >= at must be rejected");

        let split_chain_append = IdleRound {
            through: Lsn(3),
            stamps: Stamps {
                segment: seg,
                nonce: None,
                stamps: vec![
                    verifier.sign_position(0, seg, PositionState::Open, Lsn(3), [0xc1; 32], 21_000_000, ClockBounds::DEFAULT, ZERO_NONCE),
                    verifier.sign_position(1, seg, PositionState::Open, Lsn(3), [0xc2; 32], 21_000_000, ClockBounds::DEFAULT, ZERO_NONCE),
                    verifier.sign_position(2, seg, PositionState::Open, Lsn(3), [0xc2; 32], 21_000_000, ClockBounds::DEFAULT, ZERO_NONCE),
                ],
            },
        };
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(19_500_000), vec![split_chain_append, good_round.clone()], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "conflicting chains at same accepted LSN must be rejected");

        // 6. Wrong nonces (ZERO_NONCE on fresh round; non-zero nonce on append round) fail both
        //    header encoding and checked_idle_witness.
        let zero_nonce_fresh = fresh_round(&verifier, seg, at, Lsn(4), ZERO_NONCE, [(20_000_000, ClockBounds::DEFAULT); 3]);
        let zero_nonce_header = idle_header(seg, Timestamp(18_500_000), vec![zero_nonce_fresh], BTreeMap::new());
        assert!(zero_nonce_header.encode().is_err());
        assert!(zero_nonce_header.checked_idle_witness(&genesis.header(), at, &verifier).is_none());

        let non_zero_append = fresh_round(&verifier, seg, Lsn(3), Lsn(3), [0x95; 32], [(20_000_000, ClockBounds::DEFAULT); 3]);
        let non_zero_append_header = idle_header(seg, Timestamp(18_500_000), vec![non_zero_append, good_round.clone()], BTreeMap::new());
        assert!(non_zero_append_header.encode().is_err());
        assert!(non_zero_append_header.checked_idle_witness(&genesis.header(), at, &verifier).is_none());

        // 7. Altered evidence: mutating stamp.clock_bounds after signing breaks Ed25519 signature
        //    even when ContinuingTime::Idle is adjusted to match the forged tighter bounds.
        let mut tampered_bounds_round = fresh_round(&verifier, seg, at, Lsn(4), nonce, [(20_000_000, wide_bounds()); 3]);
        for stamp in &mut tampered_bounds_round.stamps.stamps {
            stamp.clock_bounds = crate::frame_header::keeper_bounds(ClockBounds::DEFAULT);
        }
        let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, Timestamp(18_500_000), vec![tampered_bounds_round], BTreeMap::new()));
        assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "forged post-signature ClockBounds must fail Ed25519 verification");

        // 8. Perturbed ContinuingTime::Idle (+1 us or -1 us) is rejected (strict equality never relaxed).
        for perturbed in [Timestamp(18_500_001), Timestamp(18_499_999)] {
            let frame = seal_frame(&genesis, &seg_signer, at, idle_header(seg, perturbed, vec![good_round.clone()], BTreeMap::new()));
            assert_eq!(check(&frame, &verifier), Err(Invalid::Judge), "perturbed Idle timestamp {perturbed:?} must be rejected");
        }

        // 9. Wrong segment batch seal signer fails seal authentication.
        let rogue_sealed = seal_frame(&genesis, &rogue_signer, at, idle_header(seg, Timestamp(18_500_000), vec![good_round.clone()], BTreeMap::new()));
        assert_eq!(check(&rogue_sealed, &verifier), Err(Invalid::Seal), "forged segment batch seal must fail authentication");

        // 10. Post-seal mutation of the durable widening floor breaks the batch seal commitment.
        let floor_3s = ClockBounds { max_behind_us: 3_000_000, max_ahead_us: 3_000_000, max_rate_ppm: 500 };
        let mut mutated_floor = seal_frame(
            &genesis,
            &seg_signer,
            at,
            idle_header_with_floor(seg, Timestamp(17_000_000), floor_3s, vec![good_round], BTreeMap::new()),
        );
        if let FrameHeader::Continuing(header) = &mut mutated_floor.opening.header {
            header.commitment = HeaderCommitment::idle(ClockBounds::EXACT, BTreeMap::new());
        }
        assert_eq!(
            check(&mutated_floor, &verifier),
            Err(Invalid::Seal),
            "mutating durable widening floor after sealing must break BatchSeal commitment"
        );
    }
    #[test]
    fn writer_receipts_open_the_birth_and_agree_with_continuing_certificates() {
        use {rtdb_history::lineage::Birth, crate::writer_evidence::WriterSegment};
        use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
        let signer = Signer::from_seed(&[34u8; 32]);
        let genesis = test_genesis(31, Lsn(1), Lsn(1000), 3, &signer, TestVerifier::standard().members());
        let database = 31u128.to_be_bytes();
        let segment = genesis.id();
        let writer = WriterSegment::decode(database, segment.0.to_be_bytes(), &genesis.bytes()).unwrap();
        let birth = FrameHeader::Genesis {
            segment,
            birth: Birth::Created { database: DatabaseId(database), writer_epoch: WriterEpoch(1), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) },
            coordinates: FrameCoordinates::default(),
            digest: [0x88; 32],
        };
        let mut next = untimed_header(segment);
        if let FrameHeader::Continuing(header) = &mut next { header.coordinates = FrameCoordinates::aligned(17); }
        let mut previous = writer.genesis_chain();
        for (at, header, version) in [(Lsn(1), birth, 1), (Lsn(2), next, 19)] {
            let opening = FrameOpening { header, record_leaf: [0x44; 32] };
            let payload = crate::stored_frame::AppendedPayload {
                database, at: at.0, version, epoch: 1,
                stored: crate::stored_frame::StoredFrame { opening: opening.clone(), ciphertext: bytes::Bytes::new() },
            }.encode().unwrap();
            let tag = crate::stored_frame::opaque_tag(&payload);
            let root = batch_digest(at, std::iter::once(tag)).unwrap();
            let seal = BatchSeal::sign_batch(&signer, segment, at, Lsn(at.0 - 1), previous, [at.0 as u8; 32], root, at);
            previous = seal.chain;
            let path = BatchOpening::alone(tag);
            let frame = SealedFrame { genesis: genesis.clone(), seal, opening, payload, path };
            let mut bytes = Vec::new();
            frame.seal.put(&mut bytes);
            let batch = writer.verify_exact(at.0, &bytes).unwrap();
            let opened = writer.open_frame(&batch, &frame.payload, 0, &frame.path.tags).unwrap();
            assert_eq!((opened.database, opened.at, opened.version), (database, at.0, version));
            assert_eq!(opened.header, frame.opening.header);
            use crate::historical_cut::{Frame, ReceiptAt};
            let receipt = Frame { segment: &writer, batch: &batch, payload: &frame.payload, index: 0, tags: &frame.path.tags };
            assert_eq!(receipt.receipt(ReceiptAt::Version(version)).unwrap(), opened);
            assert_eq!(receipt.receipt(ReceiptAt::Position(at.0)).unwrap(), opened);
            assert!(receipt.receipt(ReceiptAt::Version(version - 1)).is_err());
            assert!(receipt.receipt(ReceiptAt::IssuedRestore(at.0)).is_err());
            assert_eq!(frame.open(), Ok(opened), "both verifiers open the birth record at its own version");
            assert_eq!(single_log(&frame, database, version), Ok(at.0));
            assert_eq!(single_log(&frame, database, version - 1), Err(Invalid::SingleLog));
            assert_eq!(writer.open_frame(&batch, &frame.payload, 1, &[]), Err(Invalid::Seal));
            assert_eq!(writer.open_frame(&batch, &frame.payload, 0, &[[0; 32]; 65]), Err(Invalid::Seal));
            assert_eq!(writer.open_frame(&batch, &[], 0, &[]), Err(Invalid::Malformed));
        }
    }

    #[test]
    fn scan_selection_requires_one_table_and_one_nonempty_contained_page() {
        let requested = CellRange { start: 5, end: Some(12) };
        let selection = Selection { tables: vec![7], windows: vec![requested] };
        let page = CellRange { start: 9, end: Some(12) };
        let select = |selection: &Selection, window| super::scan_page_selection(selection, window, 9);
        assert_eq!(select(&selection, page), Ok(Selection { tables: vec![7], windows: vec![page] }));
        for end in [Some(8), Some(9), Some(13), None] {
            assert_eq!(select(&selection, CellRange { start: 9, end }), Err(Invalid::ScanWindow));
        }
        for other in [
            Selection { tables: vec![], ..selection.clone() },
            Selection { tables: vec![7, 8], ..selection.clone() },
            Selection { windows: vec![], ..selection.clone() },
            Selection { windows: vec![requested, requested], ..selection.clone() },
        ] {
            assert_eq!(select(&other, page), Err(Invalid::ScanWindow));
        }
        let top = CellRange { start: u64::MAX, end: None };
        assert_eq!(super::scan_page_selection(&default_selection(), top, u64::MAX).unwrap().windows, vec![top]);
    }

    #[test]
    fn a_home_page_requires_one_table_and_at_least_one_cell() {
        let last = CellRange { start: u64::MAX, end: None };
        assert!(super::page_step::home_page(HOME_OWNER, HOME_OWNER, 1, last));
        assert!(!super::page_step::home_page(HOME_OWNER + 1, HOME_OWNER, 1, last));
        assert!(!super::page_step::home_page(HOME_OWNER, HOME_OWNER, 2, last));
        assert!(!super::page_step::home_page(HOME_OWNER, HOME_OWNER, 1, CellRange { start: 5, end: Some(5) }));
    }

    #[test]
    fn only_the_held_scan_can_advance_at_the_exact_next_cell() {
        let verifier = TestVerifier::standard();
        let signer = Signer::from_seed(&[31; 32]);
        let genesis = test_genesis(31, Lsn(6), Lsn(1000), 3, &signer, verifier.members());
        let frame = seal_frame(&genesis, &signer, Lsn(13), untimed_header(genesis.id()));
        let request = super::ScanRequest {
            cut: rtdb_storage_encoding::coord::Cut::new(31u128.to_be_bytes(), 13),
            time_micros: None, query: [1; 32], selection: default_selection(),
        };
        let state = ClientState::default();
        let first = CellRange { start: 0, end: Some(12) };
        let last = CellRange { start: 12, end: None };
        let (_, held) = request.clone().admit_page(&state, &frame, first, None, None, Some(b"a")).unwrap();
        let held = held.as_ref();
        assert!(held.is_some());
        let middle = CellRange { start: 12, end: Some(13) };
        let advance = |token: &[u8]| request.clone().admit_page(&state, &frame, middle, held, Some(b"a"), Some(token));
        assert_eq!(advance(b""), Err(Invalid::ScanWindow));
        assert_eq!(advance(b"a"), Err(Invalid::ScanWindow));
        assert_eq!(advance(b"b").unwrap().1.unwrap().start, 13);
        assert_eq!(request.clone().admit_page(&state, &frame, first, None, None, None), Err(Invalid::ScanWindow));
        assert_eq!(request.clone().admit_page(&state, &frame, last, None, Some(b"a"), None), Err(Invalid::ScanWindow));
        let resume = |request: super::ScanRequest, state: &ClientState, window, token: &[u8]| {
            request.admit_page(state, &frame, window, held, Some(token), None)
        };
        assert_eq!(resume(request.clone(), &state, last, b"b"), Err(Invalid::ScanWindow));
        assert_eq!(resume(request.clone(), &state, CellRange { start: 13, end: None }, b"a"), Err(Invalid::ScanWindow));
        assert_eq!(resume(request.clone(), &ClientState { incarnation_lsn: HomeLsn(1) }, last, b"a"), Err(Invalid::ScanWindow));
        for other in [
            super::ScanRequest { query: [2; 32], ..request.clone() },
            super::ScanRequest { time_micros: Some(1), ..request.clone() },
            super::ScanRequest { selection: Selection { tables: vec![2], windows: vec![CellRange::ALL] }, ..request.clone() },
        ] {
            assert_eq!(resume(other, &state, last, b"a"), Err(Invalid::ScanWindow));
        }
        let (verified, next) = resume(request, &state, last, b"a").unwrap();
        assert_eq!(verified.window, last);
        assert!(next.is_none());
    }

    #[test]
    fn single_log_opening_agrees_across_a_replacement_segment_and_refuses_a_substituted_genesis() {
        let verifier = TestVerifier::standard();
        let db_u128 = 31u128;
        let database = db_u128.to_be_bytes();
        let at = Lsn(13);
        let third_signer = Signer::from_seed(&[31u8; 32]);
        let replacement_signer = Signer::from_seed(&[32u8; 32]);
        let third = test_genesis(db_u128, Lsn(6), Lsn(1000), 3, &third_signer, verifier.members());
        let replacement = test_genesis(db_u128, Lsn(6), Lsn(1000), 4, &replacement_signer, verifier.members());
        assert_ne!(third.id(), replacement.id());
        assert_ne!(third.bytes(), replacement.bytes());

        let original = seal_frame(&third, &third_signer, at, untimed_header(third.id()));
        let replaced = seal_frame(&replacement, &replacement_signer, at, untimed_header(replacement.id()));
        let from_original = original.open().expect("the third tenure's frame at 13 opens");
        let from_replacement = replaced.open().expect("the replacement's frame at 13 opens");
        assert_eq!(from_original.header.segment(), third.id());
        assert_eq!(from_replacement.header.segment(), replacement.id());
        assert_eq!(
            (from_original.at, from_original.version, from_original.database),
            (from_replacement.at, from_replacement.version, from_replacement.database),
        );
        assert_eq!(single_log(&original, database, at.0), Ok(at.0));
        assert_eq!(single_log(&replaced, database, at.0), Ok(at.0));

        let substituted = SealedFrame { genesis: replacement.clone(), ..original.clone() };
        assert_eq!(substituted.open(), Err(Invalid::Seal));
        assert_eq!(single_log(&substituted, database, at.0), Err(Invalid::Seal));
        let renamed = seal_frame(&third, &third_signer, at, untimed_header(replacement.id()));
        assert_eq!(renamed.open(), Err(Invalid::Seal));

        let foreign_signer = Signer::from_seed(&[33u8; 32]);
        let foreign = test_genesis(db_u128 + 1, Lsn(6), Lsn(1000), 3, &foreign_signer, verifier.members());
        let foreign_frame = seal_frame(&foreign, &foreign_signer, at, untimed_header(foreign.id()));
        assert_eq!(foreign_frame.open().map(|opened| opened.database), Ok((db_u128 + 1).to_be_bytes()));
        assert_eq!(single_log(&foreign_frame, database, at.0), Err(Invalid::SingleLog));
        assert_eq!(single_log(&original, database, at.0 + 1), Err(Invalid::SingleLog));
    }

    fn local_genesis(db_u128: u128, signer: &Signer) -> SegmentGenesis {
        let verifier = TestVerifier::standard();
        let mut members = verifier.members();
        members.truncate(1);
        let mut genesis = test_genesis(db_u128, Lsn(1), Lsn(1000), 1, signer, members);
        genesis.log_ref.cluster = ClusterId::new(LOCAL_CELL).unwrap();
        genesis
    }

    fn local_header(segment: SegmentId, at: Lsn, version: u64, ordinal: u32, place: LocalPlace) -> FrameHeader {
        FrameHeader::Local(LocalHeader::new(segment, HomeLsn(at.0), Version(version), ordinal, place, [0x88; 32]).unwrap())
    }

    #[test]
    fn a_stationary_decision_is_no_evidence_of_the_version_it_stands_at() {
        let database = 7u128.to_be_bytes();
        let signer = Signer::from_seed(&[11u8; 32]);
        let genesis = local_genesis(7, &signer);
        let (at, version) = (Lsn(9), 4);
        let frame = |place, ordinal| seal_frame(&genesis, &signer, at, local_header(genesis.id(), at, version, ordinal, place));

        let submit = frame(LocalPlace::Decision(DecisionKind::Submit), 0);
        assert_eq!(single_log(&submit, database, version), Ok(at.0));
        assert_eq!(single_log(&submit, database, at.0), Err(Invalid::SingleLog));
        let opening = frame(LocalPlace::Opening, 5);
        assert_eq!(single_log(&opening, database, version), Ok(at.0));

        for kind in [
            DecisionKind::Register, DecisionKind::Answers, DecisionKind::Collection,
            DecisionKind::Witness, DecisionKind::Publication,
        ] {
            let stationary = frame(LocalPlace::Decision(kind), 1);
            assert_eq!(stationary.open().map(|opened| opened.version), Ok(version));
            assert_eq!(single_log(&stationary, database, version), Err(Invalid::SingleLog));
            let evidence = CutEvidence::SingleLog { frame: Box::new(stationary) };
            let judged = judge(
                &evidence, database, version, &default_selection(), &ReadKind::Exact, &mut ClientState::default(), None,
            );
            assert_eq!(judged, Err(Invalid::SingleLog));
        }

        let mut relabelled = frame(LocalPlace::Decision(DecisionKind::Register), 1);
        relabelled.opening.header = submit.opening.header.clone();
        assert_eq!(single_log(&relabelled, database, version), Err(Invalid::Seal));
    }

    #[test]
    fn a_header_of_one_kind_of_log_is_refused_in_a_segment_of_the_other() {
        let signer = Signer::from_seed(&[11u8; 32]);
        let (local, hosted) = (local_genesis(7, &signer), test_genesis(
            7, Lsn(1), Lsn(1000), 1, &signer, TestVerifier::standard().members(),
        ));
        let at = Lsn(3);
        let submit = |genesis: &SegmentGenesis| local_header(genesis.id(), at, 3, 0, LocalPlace::Decision(DecisionKind::Submit));
        assert_eq!(seal_frame(&hosted, &signer, at, submit(&hosted)).open(), Err(Invalid::Identity));
        assert_eq!(seal_frame(&local, &signer, at, untimed_header(local.id())).open(), Err(Invalid::Identity));
    }

    #[test]
    fn the_seal_of_an_embedded_segment_bounds_no_version() {
        let signer = Signer::from_seed(&[11u8; 32]);
        let genesis = local_genesis(7, &signer);
        assert!(matches!(
            crate::writer_evidence::WriterSegment::decode(
                genesis.log_ref.log.0.to_be_bytes(), genesis.id().0.to_be_bytes(), &genesis.bytes(),
            ),
            Err(Invalid::Downgrade),
        ));
        let at = Lsn(9);
        let header = local_header(genesis.id(), at, 9, 0, LocalPlace::Decision(DecisionKind::Submit));
        let frame = seal_frame(&genesis, &signer, at, header);
        let segment = CertifiedSegment(genesis);
        let seal = frame.seal.bytes();
        assert_eq!(segment.signed_version_floor(&seal), Err(Invalid::Downgrade));
        assert_eq!(
            segment.signed_versions::<[u8; 32]>(&seal, &frame.payload, 0, &[]),
            Err(Invalid::Downgrade),
        );
    }

    #[test]
    fn only_a_named_import_consults_the_interpreter_and_preserves_its_refusal() {
        assert_eq!(super::step::import_opened(false, || Err(Invalid::Judge)), Ok(true));
        assert_eq!(super::step::import_opened(true, || Err(Invalid::Judge)), Err(Invalid::Judge));
        assert_eq!(super::step::import_opened(true, || Ok::<_, Invalid>(false)), Ok(false));
    }

    #[test]
    fn forked_birth_enforces_singleton_placement_and_import_opening() {
        use rtdb_history::lineage::{Audience, AudienceSalt, Birth, BirthStatement, ForkOrigin, ForkPoint, ForkedBirth};
        use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut, WriterEpoch};

        let signer = Signer::from_seed(&[35u8; 32]);
        let members = TestVerifier::standard().members();
        let child_u128 = 41u128;
        let child = DatabaseId(child_u128.to_be_bytes());
        let lost = DatabaseId(42u128.to_be_bytes());
        let terms = BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]));
        let version = 7u64;
        let point = ForkPoint {
            cut: TimedCut { basis: Cut::new(lost.0, version), system_time: Timestamp(1_000) },
        };
        let branch = ForkedBirth::new(child, ForkOrigin::Branch { from: Cut::new(lost.0, version) }, terms).unwrap();
        let imported = ForkedBirth::imported(child, lost, point, [0x77; 32], terms).unwrap();
        let created = Birth::Created { database: child, writer_epoch: WriterEpoch(1), terms };
        let facts = &crate::frame_facts::AlignedFacts;

        let first = test_genesis(child_u128, Lsn(1), Lsn(1000), 1, &signer, members.clone());
        let second = test_genesis(child_u128, Lsn(2), Lsn(1000), 2, &signer, members.clone());
        let make = |genesis: &SegmentGenesis, birth: Birth, offset: i64| {
            let header = FrameHeader::Genesis {
                segment: genesis.id(),
                birth,
                coordinates: FrameCoordinates::aligned(offset),
                digest: [0x88; 32],
            };
            seal_frame(genesis, &signer, genesis.base, header)
        };

        assert_eq!(make(&first, Birth::Forked(branch), version as i64).forked_birth(facts).unwrap(), branch);
        assert_eq!(make(&first, Birth::Forked(imported), version as i64).forked_birth(facts).unwrap(), imported);

        let wrong_offset = make(&first, Birth::Forked(imported), 0);
        assert_eq!(wrong_offset.forked_birth(facts).unwrap_err().code, crate::errors::CERTIFICATE_INVALID);

        let wrong_position = make(&second, Birth::Forked(imported), version as i64);
        assert_eq!(wrong_position.forked_birth(facts).unwrap_err().code, crate::errors::CERTIFICATE_INVALID);

        let created_frame = make(&first, created, 0);
        assert_eq!(created_frame.forked_birth(facts).unwrap_err().code, crate::errors::CERTIFICATE_INVALID);

        let continuing = seal_frame(&first, &signer, Lsn(1), untimed_header(first.id()));
        assert!(super::decode_opening(&created_frame.payload, 0, &created_frame.path.tags, true).is_ok());
        assert!(super::decode_opening(&continuing.payload, 0, &continuing.path.tags, false).is_ok());
        assert!(matches!(super::decode_opening(&continuing.payload, 0, &continuing.path.tags, true), Err(Invalid::Malformed)));
        assert_eq!(continuing.forked_birth(facts).unwrap_err().code, crate::errors::CERTIFICATE_INVALID);

        let foreign = test_genesis(child_u128 + 10, Lsn(1), Lsn(1000), 3, &signer, members);
        let mismatched = make(&foreign, Birth::Forked(branch), version as i64);
        assert_eq!(mismatched.forked_birth(facts).unwrap_err().code, crate::errors::CERTIFICATE_INVALID);
    }
}
