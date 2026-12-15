//! The base judge of a reply's cut evidence (R79 §5, CR5): what a client checks of single-log and embedded evidence, from
//! the reply alone, with no writer epoch and without asking any node.
//!
//! **Where it lives.** RTDB's tests, Bijection (through `rtdb_adapter_api::evidence::certificate`) and the embedded
//! `MemoryDatabase` (`rtdb_typed_memory::memory`) all judge base evidence with [`judge`] here. The code sits in this Foundation
//! crate, beside the frame header it opens, because the embedded database's crate (`rtdb-typed-memory`) may use
//! Foundation crates only: one code serves every path, and the embedded path names its absent frame
//! ([`CutEvidence::Embedded`]) rather than skipping a check.
//!

//!
//! Single-log evidence (CR5) is the anchor frame at `v` under its Exact seal, which must not carry `PLACED`: a placed
//! database's answer never reaches a client as single-log evidence.


pub use logkeeper_contract::IdentityVerifier;

use logkeeper_contract::{BatchSeal, Lsn, PlainCommitmentPath, SegmentGenesis, SegmentId};
use rtdb_value::{coord::{HOME_OWNER, Lsn as HomeLsn}, error::Anomaly, timestamp::Timestamp};
use rtdb_domain::{cell::CellRange};

use crate::frame_header::{FrameHeader, FrameOpening};
use crate::writer_evidence::{authenticate_frame, segment_genesis_digest};

/// The step a certificate or single-log evidence failed. The extension refusal identifies a frame that needs its installed interpreter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    FrameExtensionUnsupported,
    /// A field does not decode.
    Malformed,
    /// A seal does not verify under its genesis, or the frame is not under it.
    Seal,
    /// Step 1: invalid home Mark, cut or fold, or a judge time below a sealed owner's committed time.
    Judge,
    /// A signed birth names another database.
    Identity,
    /// The signed loss evidence does not name the expected lineage.
    Loss,
    /// A Home owner page names an invalid owner, table or cell window.
    Owners,
    /// The feed cursor or time witness is outside the authenticated prefix.
    Feed,
    /// A scan page skips, repeats or exceeds the requested cell window.
    ScanWindow,
    /// An acknowledgement does not open its committed frame.
    Ack,
    /// Single-log evidence is not home's frame of `D` at `v`.
    SingleLog,
    /// The reply lacks the evidence required for this read.
    Downgrade,
}

impl Invalid {
    pub fn anomaly(self) -> Anomaly {
        if self == Self::FrameExtensionUnsupported { return crate::frame_header::extension_unsupported(); }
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

    fn decode_with<S: AsRef<[u8]>>(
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

    pub fn forked_birth(&self, facts: &dyn crate::frame_facts::FrameFacts) -> rtdb_value::error::Result<crate::lineage::ForkedBirth> {
        let at = self.genesis.base;
        if self.seal.last != at || self.seal.previous_last != self.genesis.predecessor_end() || self.path.index != 0 {
            return Err(Invalid::Seal.anomaly());
        }
        let verified = self.verified_opening().map_err(Invalid::anomaly)?;
        let birth = facts.birth(&verified)?.and_then(crate::lineage::Birth::forked).ok_or_else(|| Invalid::Malformed.anomaly())?;
        if birth.child().0 != self.genesis.db.db.0.to_be_bytes() { return Err(Invalid::Identity.anomaly()); }
        Ok(birth)
    }

    /// Authenticates the frame at its physical position under the Exact seal.
    pub fn authenticate(&self) -> Result<Lsn, Invalid> {
        let at = self.position()?;
        let replication = crate::writer_evidence::segment_replication(&self.genesis)?;
        authenticate_frame(&self.genesis, &self.seal, &self.opening, &self.path, at, replication)?;
        Ok(at)
    }

    pub fn verified_opening(&self) -> Result<crate::frame_facts::VerifiedOpening, Invalid> {
        let replication = crate::writer_evidence::segment_replication(&self.genesis)?;
        crate::frame_facts::VerifiedOpening::verify(self.position()?, self.opening.clone(), &self.genesis, &self.seal, &self.path,
            replication)
    }

    fn position(&self) -> Result<Lsn, Invalid> {
        self.seal.previous_last.0.checked_add(1).and_then(|first| first.checked_add(self.path.index)).map(Lsn).ok_or(Invalid::Seal)
    }

    /// Verifies the seal under the genesis and the frame's inclusion at its position, and opens what it names.
    pub fn open(&self) -> Result<OpenedFrame, Invalid> {
        let at = self.authenticate()?;
        let header = self.opening.header.clone();
        match &header {
            FrameHeader::Continuing(_) => {}
            FrameHeader::Extension { .. } => return Err(Invalid::FrameExtensionUnsupported),
            FrameHeader::Genesis { .. } => return Err(Invalid::Malformed),
        }
        let version = header.coordinates().and_then(|coordinates| coordinates.version(at)).map_err(|_| Invalid::Malformed)?.0;
        Ok(OpenedFrame {
            at: at.0, version, header,
            database: self.genesis.db.db.0.to_be_bytes(),
            segment: self.genesis.id().0.to_be_bytes(),
            genesis_digest: segment_genesis_digest(&self.genesis.bytes()),
        })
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
    let [requested] = selection.windows.as_slice() else { return Err(Invalid::ScanWindow) };
    if selection.tables.len() != 1 || window.start != covered_from || u128::from(window.start) >= window.end_wide()
        || !requested.covers(&window)
    {
        return Err(Invalid::ScanWindow);
    }
    Ok(Selection { tables: selection.tables.clone(), windows: vec![window] })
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
            if matches!(kind, ReadKind::OwnerPage { .. }) {
                return verify_single_log_owner_cut(frame, database, v, selection, kind, state, keepers)
                    .map(Verdict::Certified);
            }
            if matches!(kind, ReadKind::ScanPage { .. }) {
                return Err(Invalid::Downgrade);
            }
            let at = single_log(frame, database, v)?;
            Ok(Verdict::SingleLog { at })
        }
        CutEvidence::Embedded if matches!(kind, ReadKind::OwnerPage { .. } | ReadKind::ScanPage { .. }) =>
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
    if opened.database != database || opened.version != v {
        return Err(Invalid::SingleLog);
    }
    Ok(opened)
}

/// Admits an owner page or a pass's opening cut on the single-log version line.
pub fn verify_single_log_owner_cut(
    frame: &SealedFrame, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
    keepers: Option<&dyn IdentityVerifier>,
) -> Result<Verified, Invalid> {
    let opened = open_single_log(frame, database, v)?;
    let [window] = selection.windows.as_slice() else {
        return Err(if matches!(kind, ReadKind::ScanPage { .. }) { Invalid::ScanWindow } else { Invalid::Owners });
    };
    let owner_page = match kind {
        ReadKind::OwnerPage { after, owner, witness } => {
            if *after > v { return Err(Invalid::Feed); }
            if *owner != HOME_OWNER || selection.tables.len() != 1 || window.end_wide() <= u128::from(window.start) {
                return Err(Invalid::Owners);
            }
            let time = verify_single_log_time_witness(frame, &opened, state.incarnation_lsn, database, v, witness.as_ref(), keepers)?;
            Some(VerifiedOwnerPage { owner: *owner, epoch: 0, time })
        }
        ReadKind::ScanPage { covered_from } => {
            scan_page_selection(selection, *window, *covered_from)?;
            None
        }
        ReadKind::Pinned | ReadKind::Coverage if window.end_wide() > u128::from(window.start) => None,
        ReadKind::Pinned | ReadKind::Coverage => return Err(Invalid::Owners),
        _ => return Err(Invalid::Downgrade),
    };
    Ok(Verified { version: v, window: *window, owner_page })
}


fn verify_single_log_time_witness(
    frame: &SealedFrame, judge: &OpenedFrame, incarnation: HomeLsn, database: [u8; 16], through: u64,
    witness: Option<&SingleLogTimeWitness>, keepers: Option<&dyn IdentityVerifier>,
) -> Result<Option<Timestamp>, Invalid> {
    let checked_idle = |sealed: &SealedFrame, opened: &OpenedFrame| {
        let keepers = keepers.ok_or(Invalid::Judge)?;
        opened.header.checked_idle_witness(&sealed.genesis.header(), Lsn(opened.at), keepers).map(Some).ok_or(Invalid::Judge)
    };
    match (judge.header.system_time().map_err(|_| Invalid::FrameExtensionUnsupported)?, witness) {
        (Some(time), Some(SingleLogTimeWitness::Judge)) => Ok(Some(time)),
        (None, Some(SingleLogTimeWitness::Judge)) => checked_idle(frame, judge),
        (None, None) => Ok(None),
        (None, Some(SingleLogTimeWitness::OwnerFrame(owner))) => {
            let opened = owner.open()?;
            if opened.version >= through || (judge.at >= incarnation.0 && opened.at < incarnation.0) {
                return Err(Invalid::Feed);
            }
            let timed = open_single_log(owner, database, opened.version)?;
            match timed.header.system_time().map_err(|_| Invalid::FrameExtensionUnsupported)? {
                Some(time) => Ok(Some(time)),
                None => checked_idle(owner, &timed),
            }
        }
        _ => Err(Invalid::Judge),
    }
}

