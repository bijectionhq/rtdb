//! The base judge of a reply's cut evidence (R79 §5, CR5): what a client checks of single-log and embedded evidence, from
//! the reply alone, with no writer epoch and without asking any node, and the neutral shapes every verifier shares.
//!
//! **Where it lives.** RTDB's tests, Bijection (through `rtdb_adapter_api::evidence::certificate`) and the embedded
//! `MemoryDatabase` (`rtdb_embedded::memory`) all judge base evidence with [`judge`] here. The code sits in this Foundation
//! crate, beside the frame header and the Mark fold it opens, because the embedded database's crate (`rtdb-embedded`) may use
//! Foundation crates only: one code serves every path, and the embedded path names its absent frame
//! ([`CutEvidence::Embedded`]) rather than skipping a check.
//!
//! A placed database's certificate (R79 §3.3) is admitted only by the placed verifier (`rtdb_shard_proof`), reached through
//! the installed cut verifier; this module carries it opaque ([`crate::evidence::PlacedEvidence`]) and never opens it.
//!
//! Single-log evidence (CR5) is the anchor frame at `v` under its Exact seal, which must not carry `PLACED`: a placed
//! database's answer never reaches a client as single-log evidence.

use std::sync::Arc;

pub use logkeeper_contract::IdentityVerifier;

use logkeeper_contract::{BatchSeal, Lsn, PlainCommitmentPath, SegmentGenesis, SegmentId};
use rtdb_value::{cell::CellRange, coord::{Lsn as HomeLsn, Version}, error::Anomaly, timestamp::Timestamp};

use crate::frame_header::{ControlKind, FrameHeader, FrameOpening, FrameStream, xact_control_digest};
use crate::mark_fold::{
    MarkFold, OwnerRow, PlacementLeaf, SegmentEntry, TableLeaf, TenureRow, TrailKind, TrailLeaf, UndoneLeaf, segment_genesis_digest,
};
use crate::evidence::PlacedEvidence;
use crate::merkle::RangeProof;
use crate::writer_evidence::authenticate_frame;

/// The step a certificate or single-log evidence failed. Every one answers `rtdb.shard/certificate-invalid`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    /// A field does not decode.
    Malformed,
    /// A seal does not verify under its genesis, or the frame is not under it.
    Seal,
    /// Step 1: invalid home Mark, cut or fold, or a judge time below a sealed owner's committed time.
    Judge,
    /// Step 2: the judge's home epoch is below the client's floor.
    Tenure,
    /// Step 2: the judge's incarnation is not the client's.
    Incarnation,
    /// Step 2: `v` lies in an undone interval, or the undone intervals are not the fold's.
    Undone,
    /// Step 2: `v` is above a known declared loss's `c0` and the judge predates the declaration.
    Loss,
    /// Step 3: the trail entry in force at `v` is not proven.
    Membership,
    /// Step 3: a selected table is not classified under `E_v`.
    Tables,
    /// Step 3: the placement does not tile a window.
    Placement,
    /// Step 3: the owner rows are not exactly `{home}` ∪ the shards meeting a window, each proven.
    Owners,
    /// Step 4: an owner is neither sealed in `[min(last_grant, v), J.w]` nor fenced at or past that bound.
    Incomplete,
    /// Step 4: an owner's frame names another stream, epoch or database than the row in force at its version.
    Identity,
    /// Step 4: an owner's segment is not the one `J`'s index holds for its epoch at its log position.
    Segment,
    /// Step 4: no tenure admits the home epoch an owner's frame was granted under at its version.
    HomeEpoch,
    /// Step 5: a head read below the client's head watermark.
    Head,
    /// Step 5: a feed page crosses a trail leaf.
    Feed,
    /// A scan page skips, repeats or exceeds the requested cell window.
    ScanWindow,
    /// A reused certificate does not continue the verified page on the same trail leaf.
    Reuse,
    /// Step 5: an acknowledgement's commit frame is not among the verified owners at its version.
    Ack,
    /// Single-log evidence is not home's frame of `D` at `v`.
    SingleLog,
    /// Single-log evidence carries `PLACED`: a placed database's answer downgraded to single-log evidence.
    Downgrade,
}

impl Invalid {
    pub fn anomaly(self) -> Anomaly {
        Anomaly::from_code(crate::errors::CERTIFICATE_INVALID, format!("The cut evidence fails its check: {self:?}"))
    }
}

/// A frame under its segment writer's Exact seal (R79 §3.2 "Sources of seals"), with its segment's genesis inlined.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedFrame {
    pub genesis: SegmentGenesis,
    pub seal: BatchSeal,
    pub opening: FrameOpening,
    pub path: PlainCommitmentPath,
}

/// What a verified [`SealedFrame`] establishes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenedFrame {
    /// `L`: the frame's log position in its database.
    pub at: u64,
    /// `u`: the frame's version.
    pub version: u64,
    pub header: FrameHeader,
    /// The database the genesis names.
    pub database: [u8; 16],
    pub segment: [u8; 16],
    pub genesis_digest: [u8; 32],
}

impl SealedFrame {
    /// The frame of the wire evidence's fields: the segment id, the inlined genesis and Exact seal, the header, the record
    /// leaf and the frame's path in the batch.
    pub fn decode<S: AsRef<[u8]>>(
        segment_id: &[u8], genesis: &[u8], seal: &[u8], header: &[u8], record_leaf: &[u8], batch_index: u64, siblings: &[S],
    ) -> Result<Self, Invalid> {
        Self::decode_with(segment_id, genesis, seal, header, record_leaf, batch_index, siblings, FrameHeader::decode_continuing)
    }

    /// The singleton birth opens with the genesis header codec.
    pub fn decode_birth<S: AsRef<[u8]>>(
        segment_id: &[u8], genesis: &[u8], seal: &[u8], header: &[u8], record_leaf: &[u8], batch_index: u64, siblings: &[S],
    ) -> Result<Self, Invalid> {
        Self::decode_with(segment_id, genesis, seal, header, record_leaf, batch_index, siblings, FrameHeader::decode_genesis)
    }

    /// Opens the wire fields using the installed header decoder.
    pub fn decode_with<S: AsRef<[u8]>>(
        segment_id: &[u8], genesis: &[u8], seal: &[u8], header: &[u8], record_leaf: &[u8], batch_index: u64, siblings: &[S],
        decode: impl FnOnce(&[u8]) -> rtdb_value::error::Result<FrameHeader>,
    ) -> Result<Self, Invalid> {
        let segment = SegmentId(u128::from_be_bytes(segment_id.try_into().map_err(|_| Invalid::Malformed)?));
        let genesis = SegmentGenesis::decode(genesis).ok_or(Invalid::Malformed)?;
        if genesis.id() != segment {
            return Err(Invalid::Malformed);
        }
        let seal = BatchSeal::decode(seal).ok_or(Invalid::Malformed)?;
        let header = decode(header).map_err(|_| Invalid::Malformed)?;
        let record_leaf = record_leaf.try_into().map_err(|_| Invalid::Malformed)?;
        let siblings = siblings.iter().map(|sibling| sibling.as_ref().try_into().map_err(|_| Invalid::Malformed))
            .collect::<Result<Vec<[u8; 32]>, _>>()?;
        Ok(Self { genesis, seal, opening: FrameOpening { header, record_leaf }, path: PlainCommitmentPath { index: batch_index, siblings } })
    }

    pub fn forked_birth(&self) -> Result<crate::lineage::ForkedBirth, Invalid> {
        let birth = self.opening.header.birth().and_then(crate::lineage::Birth::forked).ok_or(Invalid::Malformed)?;
        let at = self.genesis.base;
        if self.seal.last != at || self.seal.previous_last != self.genesis.predecessor_end()
            || birth.child().0 != self.genesis.db.db.0.to_be_bytes()
            || !self.opening.matches_seal(&self.genesis, &self.seal, at, &self.path).map_err(|_| Invalid::Malformed)?
        {
            return Err(Invalid::Seal);
        }
        Ok(birth)
    }

    /// Authenticates the frame at its physical position under the Exact seal.
    pub fn authenticate(&self) -> Result<Lsn, Invalid> {
        let at = self.seal.previous_last.0.checked_add(1).and_then(|first| first.checked_add(self.path.index)).ok_or(Invalid::Seal)?;
        let at = Lsn(at);
        authenticate_frame(&self.genesis, &self.seal, &self.opening, &self.path, at)?;
        Ok(at)
    }

    /// Verifies the seal under the genesis and the frame's inclusion at its position, and opens what it names.
    pub fn open(&self) -> Result<OpenedFrame, Invalid> {
        let at = self.authenticate()?;
        let header = self.opening.header.clone();
        if !matches!(header, FrameHeader::Continuing(_)) {
            return Err(Invalid::Malformed);
        }
        let version = header.coordinates().version(at).map_err(|_| Invalid::Malformed)?.0;
        Ok(OpenedFrame {
            at: at.0, version, header,
            database: self.genesis.db.db.0.to_be_bytes(),
            segment: self.genesis.id().0.to_be_bytes(),
            genesis_digest: segment_genesis_digest(&self.genesis.bytes()),
        })
    }
}

// Lifecycle receipts preserve the exact certificate across replay. The seal,
// header and Mark fold all reuse their canonical codecs.
mod sealed_frame_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _, ser::Error as _};
    use super::{FrameOpening, PlainCommitmentPath, SegmentGenesis, BatchSeal, SealedFrame};

    #[derive(Serialize, Deserialize)]
    struct Frame {
        genesis: Vec<u8>,
        seal: Vec<u8>,
        opening: Vec<u8>,
        index: u64,
        siblings: Vec<[u8; 32]>,
    }

    pub(super) fn serialize<S: Serializer>(frame: &SealedFrame, encoder: S) -> Result<S::Ok, S::Error> {
        let mut seal = Vec::new();
        frame.seal.put(&mut seal);
        Frame {
            genesis: frame.genesis.bytes().to_vec(), seal,
            opening: frame.opening.encode().map_err(S::Error::custom)?,
            index: frame.path.index, siblings: frame.path.siblings.clone(),
        }.serialize(encoder)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(decoder: D) -> Result<SealedFrame, D::Error> {
        let frame = Frame::deserialize(decoder)?;
        if frame.siblings.len() > u64::BITS as usize {
            return Err(D::Error::custom("Too many frame proof siblings"));
        }
        Ok(SealedFrame {
            genesis: SegmentGenesis::decode(&frame.genesis).ok_or_else(|| D::Error::custom("Malformed segment genesis"))?,
            seal: BatchSeal::decode(&frame.seal).ok_or_else(|| D::Error::custom("Malformed batch seal"))?,
            opening: FrameOpening::decode(&frame.opening).map_err(D::Error::custom)?,
            path: PlainCommitmentPath { index: frame.index, siblings: frame.siblings },
        })
    }

    pub(super) fn deserialize_boxed<'de, D: Deserializer<'de>>(decoder: D) -> Result<Box<SealedFrame>, D::Error> {
        deserialize(decoder).map(Box::new)
    }
}

mod mark_fold_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
    use super::MarkFold;

    pub(super) fn serialize<S: Serializer>(fold: &MarkFold, encoder: S) -> Result<S::Ok, S::Error> {
        fold.encode().serialize(encoder)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(decoder: D) -> Result<MarkFold, D::Error> {
        MarkFold::decode(&Vec::<u8>::deserialize(decoder)?).ok_or_else(|| D::Error::custom("Malformed Mark fold"))
    }
}

/// The judge: home's Mark frame and the fold its control commitment names.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HomeProof {
    #[serde(with = "sealed_frame_serde")]
    pub frame: SealedFrame,
    #[serde(with = "mark_fold_serde")]
    pub fold: MarkFold,
}

impl HomeProof {
    /// Authenticates the keyless Mark opening and the database that published it.
    pub fn authenticates(&self, database: [u8; 16]) -> Result<(), Invalid> {
        self.authenticated_header(database).map(|_| ())
    }

    /// The authenticated Mark header, whose committed time the placed verifier reads.
    pub fn authenticated_header(&self, database: [u8; 16]) -> Result<FrameHeader, Invalid> {
        let judge = self.frame.open()?;
        let fold = &self.fold;
        let marks_fold = judge.header.control().is_some_and(|control| control.kind == ControlKind::Mark && control.digest == fold.digest());
        if judge.database != database || !matches!(judge.header.coordinates().stream, FrameStream::Control | FrameStream::Home)
            || !judge.header.placed() || !marks_fold || fold.w > judge.version
            // R87 X.36.1: only a Control Mark certifies below its position, and such a Mark carries no line time.
            || (fold.w < judge.version
                && (judge.header.coordinates().stream != FrameStream::Control || judge.header.system_time().is_some()))
        {
            return Err(Invalid::Judge);
        }
        Ok(judge.header)
    }
}

/// The trail entry in force at a version: the entry, then the next one unless the entry is the last (adjacency).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TrailProof {
    pub leaves: Vec<TrailLeaf>,
    pub proof: RangeProof,
}

/// One selected table's class under `E_v.tables`: the table itself (placed), the two leaves around it, or the edge leaf
/// past it (at home). An empty tree carries no leaf and no proof.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TableClass {
    pub oid: u32,
    pub run: Vec<TableLeaf>,
    pub proof: Option<RangeProof>,
}

/// A contiguous run of `E_v`'s canonical placement tiling covering every window of the selection.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PlacementProof {
    pub leaves: Vec<PlacementLeaf>,
    pub proof: RangeProof,
}

/// An owner row and its inclusion in a tree of rows.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProvenRow {
    pub row: OwnerRow,
    pub proof: RangeProof,
}

/// The row in force at a frame's version below its owner's current epoch: the trail entry `E_u` under `J`, and the row
/// under `E_u.owners`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RowAtU {
    pub trail: TrailProof,
    pub row: ProvenRow,
}

/// `J`'s segment index entry for `(shard, epoch)` at a log position, and the entry after it unless it is the last.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SegmentProof {
    pub entries: Vec<SegmentEntry>,
    pub proof: RangeProof,
}

/// A tenure row under `J.tenures`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TenureProof {
    pub row: TenureRow,
    pub proof: RangeProof,
}

/// An owner's sealed frame and, for a non-home owner, the proofs its identity is judged by. Home carries none.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SealedOwner {
    #[serde(with = "sealed_frame_serde")]
    pub frame: SealedFrame,
    pub row_at_u: Option<RowAtU>,
    pub segment: Option<SegmentProof>,
    pub tenure: Option<TenureProof>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum OwnerEvidence {
    /// The owner is fenced at or past what it owes (`J`'s row says so).
    Fenced,
    Sealed(Box<SealedOwner>),
}

/// One owner of the selection at `v`: its row under `E_v` (membership), its row under `J` (what it owes and how far it is
/// fenced), and its evidence.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OwnerProof {
    pub at_v: ProvenRow,
    pub at_j: ProvenRow,
    pub evidence: OwnerEvidence,
}


/// What a reply selects: its tables by oid and its cell windows (`[0, 2^64)` for a whole-table read).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Selection {
    pub tables: Vec<u32>,
    pub windows: Vec<CellRange>,
}

/// The tenant-free opening of a coordinator's committed Xact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XactOpening {
    pub version: u64,
    pub coordinator: u32,
    pub participants: Vec<u32>,
}

impl XactOpening {
    pub fn valid(&self) -> bool {
        self.version > 0 && self.participants.binary_search(&self.coordinator).is_ok()
            && self.participants.windows(2).all(|pair| pair[0] < pair[1])
    }

    pub fn opens(&self, frame: &OpenedFrame, version: u64) -> bool {
        self.valid() && self.version == version && version.checked_add(1) == Some(frame.version)
            && frame.shard() == self.coordinator && frame.header.placed()
            && frame.header.control().is_some_and(|control| control.kind == ControlKind::Xact
                && control.digest == xact_control_digest(Version(version), self.coordinator, &self.participants))
    }
}

impl OpenedFrame {
    pub fn shard(&self) -> u32 {
        match self.header.coordinates().stream {
            FrameStream::Home | FrameStream::Control => 0,
            FrameStream::Shard { shard, .. } => shard.get(),
        }
    }
}


/// What an acknowledgement commits through.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AckCommit {
    /// One owner's commit frame, at `v`.
    Single { shard: u32 },
    /// A cross-owner commit: the coordinator's `Xact` frame at `v + 1`, whose control opening names `v`, the coordinator and
    /// the participants.
    Cross { coordinator: u32, participants: Vec<u32> },
}

/// Evidence for the time lower bound of a certified owner page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TimeWitness {
    Judge,
    OwnerFrame(Box<SealedOwner>),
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
    /// A dedicated one-version feed page at a roster change.
    FeedBoundary { after: u64 },
    /// A feed page `(after, v]`.
    Feed { after: u64 },
    /// A page on the aligned version line.
    OwnerPage { after: u64, owner: u32, witness: Option<SingleLogTimeWitness> },
    /// A page of a single owner, across no boundary that changes its selected cells.
    PlacedOwnerPage { after: u64, owner: u32, witness: Option<TimeWitness> },
    Ack(AckCommit),
}

/// A declared owner loss the client knows: its bound `c0` and the version of its declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KnownLoss {
    pub c0: u64,
    pub declared_at: u64,
}

/// What a client keeps between replies. Watermarks rise only after successful verification.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientState {
    pub home_epoch_floor: u64,
    /// The incarnation: the home log position of the newest `Restored` marker, 0 at birth.
    pub incarnation_lsn: HomeLsn,
    pub head_watermark: u64,
    pub known_loss: Option<KnownLoss>,
    /// The `w` of the newest verified judge (R79 §3.5): acknowledgements above it are provisional.
    pub w_cache: u64,
    pub placed_from: Option<u64>,
    /// Greatest version admitted as single-log evidence.
    pub single_log_high: u64,
    /// The last verified page certificate of this cursor, discarded at a boundary.
    pub page_certificate: Option<Arc<CachedPage>>,
}

/// The read sequence an adjacent page continues.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PageSequence {
    Scan(CellRange),
    Feed,
    OwnerFeed(u32),
}

/// The verified opening an adjacent page can cite by digest. Its certificate is carried opaque: only the installed placed
/// verifier (`rtdb_shard_proof`) constructs a cached page and opens what it carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CachedPage {
    pub digest: [u8; 32],
    pub database: [u8; 16],
    pub sequence: PageSequence,
    pub certificate: PlacedEvidence,
}

impl ClientState {
    pub fn require_single_log(&self, v: u64) -> Result<(), Invalid> {
        if self.placed_from.is_some_and(|p| v >= p) {
            return Err(Invalid::Downgrade);
        }
        Ok(())
    }
}

/// Checks that this page continues at `covered_from` and lies wholly inside the requested window.
pub fn scan_page_selection(selection: &Selection, window: CellRange, covered_from: u64) -> Result<Selection, Invalid> {
    let [requested] = selection.windows.as_slice() else { return Err(Invalid::ScanWindow) };
    if selection.tables.len() != 1 || window.start != covered_from || u128::from(window.start) >= window.end_wide()
        || !requested.covers(&window)
    {
        return Err(Invalid::ScanWindow);
    }
    Ok(Selection { tables: selection.tables.clone(), windows: vec![window] })
}


/// What a verified certificate establishes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verified {
    pub database: [u8; 16],
    pub version: u64,
    pub placed_from: u64,
    pub incarnation_lsn: HomeLsn,
    pub undone: Vec<UndoneLeaf>,
    /// The exclusive cursor authenticated for a feed reply.
    pub feed_after: Option<u64>,
    pub boundary: Option<VerifiedBoundary>,
    pub rows: Vec<OwnerIdentity>,
    pub w: u64,
    pub home_epoch: u64,
    /// The committed time opened by the judge's sealed header, when present.
    pub judge_time: Option<Timestamp>,
    /// The owners of the selection at `v`, home first.
    pub owners: Vec<u32>,
    /// The proved placement clipped to the selected cell windows.
    pub owner_windows: Vec<PlacementLeaf>,
    /// Whole authenticated placement leaves meeting the selection.
    pub owner_leaves: Vec<PlacementLeaf>,
    pub owner_page: Option<VerifiedOwnerPage>,
}

/// The selected trail leaf authenticated by a dedicated boundary page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerifiedBoundary {
    pub version: u64,
    pub kind: TrailKind,
    pub first_placement: bool,
}

/// An owner's identity at the certified cut, under the trail leaf in force there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnerIdentity {
    pub shard: u32,
    pub database: [u8; 16],
    pub epoch: u64,
    pub epoch_from: u64,
    pub fenced_through: u64,
}

/// The scope owner and time lower bound authenticated for this page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedOwnerPage {
    pub owner: u32,
    pub epoch: u64,
    pub time: Option<Timestamp>,
}


/// The opening a durable lifecycle receipt certifies its cut `C` with, chosen by the topology AT `C` (SHARD decision 11.1):
/// Home's own frame at `C` while Home was the sole stream there, the R79 certificate from the first Place on.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CutOpening {
    /// `C` precedes the first Place: Home's frame at `C` under its Exact seal, judged as single-log evidence.
    SingleLog(
        #[serde(serialize_with = "sealed_frame_serde::serialize", deserialize_with = "sealed_frame_serde::deserialize_boxed")]
        Box<SealedFrame>,
    ),
    /// `C` is at or after the first Place: the full placed certificate, carried opaque (`rtdb_shard_proof::Certificate::evidence`).
    CriticalPlaced(#[serde(with = "crate::evidence::cut_certificate")] PlacedEvidence),
}

/// The base evidence a reply carries of its cut. A placed certificate is judged only by the installed cut verifier
/// (`rtdb_shard_proof`), never here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CutEvidence {
    /// A single-log database's anchor frame at `v` under its Exact seal.
    SingleLog { frame: Box<SealedFrame> },
    /// The embedded database: one stream and no log, so no frame by construction (N = 1).
    Embedded,
}

/// What [`judge`] established.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Certified(Verified),
    /// Home's frame at `v`, at log position `at`.
    SingleLog { at: u64 },
    Embedded,
}

/// Judges a reply's cut evidence for database `database` at `v`. The one entry every path takes.
pub fn judge(
    evidence: &CutEvidence, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
    keepers: Option<&dyn IdentityVerifier>,
) -> Result<Verdict, Invalid> {
    match evidence {
        CutEvidence::SingleLog { frame } => {
            state.require_single_log(v)?;
            if matches!(kind, ReadKind::OwnerPage { .. } | ReadKind::PlacedOwnerPage { .. }) {
                return verify_single_log_owner_cut(frame, database, v, selection, kind, state, keepers)
                    .map(Verdict::Certified);
            }
            if matches!(kind, ReadKind::FeedBoundary { .. } | ReadKind::ScanPage { .. }) {
                return Err(Invalid::Downgrade);
            }
            let at = single_log(frame, database, v)?;
            state.single_log_high = state.single_log_high.max(v);
            state.page_certificate = None;
            Ok(Verdict::SingleLog { at })
        }
        CutEvidence::Embedded if matches!(kind, ReadKind::OwnerPage { .. } | ReadKind::PlacedOwnerPage { .. } | ReadKind::FeedBoundary { .. } | ReadKind::ScanPage { .. }) =>
            Err(Invalid::Downgrade),
        CutEvidence::Embedded => Ok(Verdict::Embedded),
    }
}

/// CR5: single-log evidence is home's frame of `database` at `v`, and never a placed one.
pub fn single_log(frame: &SealedFrame, database: [u8; 16], v: u64) -> Result<u64, Invalid> {
    open_single_log(frame, database, v).map(|opened| opened.at)
}

fn open_single_log(frame: &SealedFrame, database: [u8; 16], v: u64) -> Result<OpenedFrame, Invalid> {
    let opened = frame.open()?;
    let coordinates = opened.header.coordinates();
    if opened.database != database || opened.version != v || coordinates.stream != FrameStream::Home || coordinates.ordinal != 0 {
        return Err(Invalid::SingleLog);
    }
    if opened.header.placed() {
        return Err(Invalid::Downgrade);
    }
    Ok(opened)
}

/// The implicit placement authenticated by a Home frame on the single-log version line.
pub const SINGLE_LOG_TILE: PlacementLeaf = PlacementLeaf { start: 0, end: None, shard: 0 };

/// Admits an owner page or a pass's opening cut on the single-log version line.
pub fn verify_single_log_owner_cut(
    frame: &SealedFrame, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
    keepers: Option<&dyn IdentityVerifier>,
) -> Result<Verified, Invalid> {
    state.require_single_log(v)?;
    let opened = open_single_log(frame, database, v)?;
    if state.known_loss.is_some() {
        return Err(Invalid::Downgrade);
    }
    let line_time = opened.header.system_time();
    let (feed_after, owner_page) = match kind {
        ReadKind::OwnerPage { after, owner, witness } => {
            if *after > v { return Err(Invalid::Feed); }
            if *owner != SINGLE_LOG_TILE.shard || selection.tables.len() != 1
                || !matches!(selection.windows.as_slice(), [window] if window.end_wide() > u128::from(window.start))
            {
                return Err(Invalid::Owners);
            }
            let time = verify_single_log_time_witness(frame, &opened, state.incarnation_lsn, database, v, witness.as_ref(), keepers)?;
            (Some(*after), Some(VerifiedOwnerPage { owner: *owner, epoch: 0, time }))
        }
        ReadKind::ScanPage { covered_from } => {
            let [window] = selection.windows.as_slice() else { return Err(Invalid::ScanWindow) };
            scan_page_selection(selection, *window, *covered_from)?;
            (None, None)
        }
        ReadKind::Pinned | ReadKind::Coverage => (None, None),
        _ => return Err(Invalid::Downgrade),
    };
    let owner_windows = match kind {
        ReadKind::OwnerPage { .. } | ReadKind::ScanPage { .. } =>
            selection.windows.iter().map(|window|
            PlacementLeaf { start: window.start, end: window.end, shard: SINGLE_LOG_TILE.shard }).collect(),
        ReadKind::Pinned | ReadKind::Coverage => match selection.windows.as_slice() {
            [window] if window.end_wide() > u128::from(window.start) =>
                vec![PlacementLeaf { start: window.start, end: window.end, shard: SINGLE_LOG_TILE.shard }],
            _ => return Err(Invalid::Placement),
        },
        _ => return Err(Invalid::Downgrade),
    };
    state.single_log_high = state.single_log_high.max(v);
    state.page_certificate = None;
    Ok(Verified {
        database, version: v, placed_from: 0, incarnation_lsn: state.incarnation_lsn, undone: Vec::new(), feed_after, boundary: None,
        rows: vec![OwnerIdentity { shard: SINGLE_LOG_TILE.shard, database, epoch: 0, epoch_from: 0, fenced_through: 0 }],
        w: v, home_epoch: 0, judge_time: line_time, owners: vec![SINGLE_LOG_TILE.shard],
        owner_windows, owner_leaves: vec![SINGLE_LOG_TILE], owner_page,
    })
}


fn verify_single_log_time_witness(
    frame: &SealedFrame, judge: &OpenedFrame, incarnation: HomeLsn, database: [u8; 16], through: u64,
    witness: Option<&SingleLogTimeWitness>, keepers: Option<&dyn IdentityVerifier>,
) -> Result<Option<Timestamp>, Invalid> {
    let checked_idle = |sealed: &SealedFrame, opened: &OpenedFrame| {
        let keepers = keepers.ok_or(Invalid::Judge)?;
        opened.header.checked_idle_witness(&sealed.genesis.header(), Lsn(opened.at), keepers).map(Some).ok_or(Invalid::Judge)
    };
    match (judge.header.system_time(), witness) {
        (Some(time), Some(SingleLogTimeWitness::Judge)) => Ok(Some(time)),
        (None, Some(SingleLogTimeWitness::Judge)) => checked_idle(frame, judge),
        (None, None) => Ok(None),
        (None, Some(SingleLogTimeWitness::OwnerFrame(owner))) => {
            let opened = owner.open()?;
            if opened.version >= through || (judge.at >= incarnation.0 && opened.at < incarnation.0) {
                return Err(Invalid::Feed);
            }
            let timed = open_single_log(owner, database, opened.version)?;
            match timed.header.system_time() {
                Some(time) => Ok(Some(time)),
                None => checked_idle(owner, &timed),
            }
        }
        _ => Err(Invalid::Judge),
    }
}

