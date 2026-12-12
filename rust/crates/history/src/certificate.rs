//! The one verifier of a reply's cut evidence (R79 §3.3, §3.5, §5): what a client checks, from the reply alone, with no
//! writer epoch and without asking any node.
//!
//! **Where it lives.** RTDB's tests, Bijection (through `rtdb_adapter_api::evidence::certificate`, which decodes the wire
//! messages into these types) and the embedded `MemoryDatabase` (`rtdb_embedded::memory`) all judge evidence with
//! [`judge`] and [`verify`] here. The code sits in this Foundation crate, beside the frame header and the Mark fold it
//! opens, because the embedded database's crate (`rtdb-embedded`) may use Foundation crates only: one code serves every path, and the
//! embedded path names its absent frame ([`CutEvidence::Embedded`]) rather than skipping a check.
//!
//! **What it checks** (R79 §3.3, step by step; any failure is [`Invalid`], answered as `rtdb.shard/certificate-invalid`):
//! 1. The judge `J`: a home Mark frame of `D` under its Exact seal, `CONTROL/Mark` over the fold's digest, its version the
//!    fold's `w`, and `v ≤ w`.
//! 2. Tenure and incarnation: `J`'s home epoch at or above the client's floor, its incarnation the client's, `v` in no
//!    undone interval, and a known declared loss respected.
//! 3. Membership (CR1): the trail entry `E_v` in force at `v`, each selected table classified under `E_v`, the placement
//!    range proof tiling every cell window, and the owners exactly `{home}` ∪ the shards that meet a window.
//! 3′. Tenancy: open the spans and adjoining vacant cells under `E_v`, clip to the selection, and identify their owners
//!    and whether they were seated in this incarnation.
//! 4. Completeness (CR2, by lemma L-V5) and identity (CR3): each owner sealed at `u` with `min(last_grant, v) ≤ u ≤ J.w`,
//!    or fenced at or past that bound; a non-home owner's epoch and database judged by the row in force at `u`, its
//!    segment at its log position under `J`'s segment index, and its home epoch by the tenure table at `u` (CR4). Home is
//!    judged against no epoch and no segment index.
//!    A committed judge time covers every opened owner's committed time (R87 §2.13.1).
//! 5. By kind: a head read at or above the client's head watermark; a feed page crossing no trail leaf affecting its selection; an
//!    acknowledgement's commit frame among the verified owners (an `Xact` control opening for a cross-owner commit).
//! 6. Only then are the client's monotone floor, watermark and known loss raised.
//!
//! Single-log evidence (CR5) is the anchor frame at `v` under its Exact seal, which must not carry `PLACED`: a placed
//! database's answer never reaches a client as single-log evidence.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

pub use logkeeper_contract::IdentityVerifier;

use logkeeper_contract::{BatchSeal, Lsn, PlainCommitmentPath, SegmentGenesis, SegmentId};
use rtdb_value::{cell::CellRange, coord::{Lsn as HomeLsn, Version}, error::Anomaly, place::{FamilyId, FamilyKey}, timestamp::Timestamp};

use crate::frame_header::{ControlKind, FrameHeader, FrameOpening, FrameStream, xact_control_digest};
use crate::mark_fold::{
    FoldLeaf, MarkFold, OwnerRow, PlacementLeaf, SegmentEntry, TableLeaf, TenancyLeaf, TenureRow, TrailKind, TrailLeaf, UndoneLeaf, segment_genesis_digest,
    tree_of,
};
use crate::evidence::{EvidenceTag, PlacedEvidence};
use crate::merkle::{RangeProof, TreeRoot};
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
    /// Step 3′: tenancy is not proven over the selection.
    Tenancy,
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

    fn authenticated_header(&self, database: [u8; 16]) -> Result<FrameHeader, Invalid> {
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

/// A contiguous run of the disjoint tenancy spans under `E_v`, including neighbours needed to prove vacancy.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TenancyProof {
    pub leaves: Vec<TenancyLeaf>,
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

/// The certificate of a cut on a placed database (R79 §3.3), as the wire's `CutCertificate` decodes.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Certificate {
    pub version: u64,
    pub judge: HomeProof,
    pub at_version: TrailProof,
    pub tables: Vec<TableClass>,
    /// `None` exactly where no selected table is placed under `E_v`.
    pub placement: Option<PlacementProof>,
    /// One per owner, by shard, home first.
    pub owners: Vec<OwnerProof>,
    /// Every retained undone interval, which the verifier hashes to the fold's `undone` root.
    pub undone: Vec<UndoneLeaf>,
    #[serde(default)]
    pub tenancy: Option<TenancyProof>,
}

impl Certificate {
    /// The one constructor of the opaque carrier of a certificate: its JSON encoding, the bytes every persisted slot already
    /// holds. Moves to the placed-evidence leaf with the verifier.
    pub fn evidence(&self) -> Result<PlacedEvidence, Invalid> {
        Ok(PlacedEvidence::framed(EvidenceTag::CUT_CERTIFICATE, serde_json::to_vec(self).map_err(|_| Invalid::Malformed)?))
    }

    /// The one opener of a carried certificate, used only where a placed field is inspected. A carrier that is not a
    /// certificate, or does not decode as one, is [`Invalid::Malformed`] (SHARD decision 1: refused at admission).
    pub fn open(evidence: &PlacedEvidence) -> Result<Self, Invalid> {
        if evidence.tag() != EvidenceTag::CUT_CERTIFICATE { return Err(Invalid::Malformed); }
        serde_json::from_slice(evidence.bytes()).map_err(|_| Invalid::Malformed)
    }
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

/// The roster shipped only on an evidenced, zero-query head refresh.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AckRoster {
    pub owners: Vec<OwnerRow>,
    pub segments: Vec<SegmentEntry>,
    pub tenures: Vec<TenureRow>,
    pub trail: TrailProof,
    pub historical: Vec<Vec<OwnerRow>>,
}

#[derive(Clone, Debug)]
pub struct VerifiedAckRoster {
    database: [u8; 16],
    fold: MarkFold,
    roster: AckRoster,
    undone: Vec<UndoneLeaf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckVerdict {
    Verified,
    Provisional,
    /// An authenticated owner row or segment range excludes the acknowledged frame.
    Contradiction(Invalid),
}

impl AckRoster {
    /// The opaque carrier of a roster, constructed only beside its verifier.
    pub fn evidence(&self) -> Result<PlacedEvidence, Invalid> {
        Ok(PlacedEvidence::framed(EvidenceTag::ACK_ROSTER, serde_json::to_vec(self).map_err(|_| Invalid::Malformed)?))
    }

    pub fn open(evidence: &PlacedEvidence) -> Result<Self, Invalid> {
        if evidence.tag() != EvidenceTag::ACK_ROSTER { return Err(Invalid::Malformed); }
        serde_json::from_slice(evidence.bytes()).map_err(|_| Invalid::Malformed)
    }

    pub fn verify(
        self, certificate: &Certificate, database: [u8; 16], v: u64, state: &mut ClientState,
    ) -> Result<VerifiedAckRoster, Invalid> {
        let fold = &certificate.judge.fold;
        let trail_hashes: Vec<_> = self.trail.leaves.iter().map(FoldLeaf::leaf).collect();
        if self.trail.leaves.len() != self.historical.len()
            || self.trail.proof.first.checked_add(trail_hashes.len() as u64) != Some(fold.trail.size())
            || !self.trail.proof.verifies(&trail_hashes, &fold.trail.tree_root())
            || self.trail.leaves.windows(2).any(|pair| pair[0].version >= pair[1].version)
            || self.trail.leaves.iter().zip(&self.historical).any(|(step, rows)| tree_of(rows) != step.owners)
            || tree_of(&self.owners) != fold.owners || tree_of(&self.segments) != fold.segments
            || tree_of(&self.tenures) != fold.tenures
        {
            return Err(Invalid::Ack);
        }
        verify(certificate, database, v, &Selection::default(), &ReadKind::Head, state)?;
        Ok(VerifiedAckRoster { database, fold: fold.clone(), roster: self, undone: certificate.undone.clone() })
    }
}

/// Checks a placed Exact acknowledgement's actual frame under a verified roster. Lack of coverage is provisional.
pub fn verify_placed_ack(
    database: [u8; 16], v: u64, frame: &OpenedFrame, cache: Option<&VerifiedAckRoster>, state: &mut ClientState,
) -> Result<AckVerdict, Invalid> {
    let Some(cache) = cache.filter(|cache| cache.database == database && cache.fold.w >= frame.version
        && cache.fold.w >= state.w_cache && cache.fold.home_epoch >= state.home_epoch_floor
        && cache.fold.incarnation.marker_position() == state.incarnation_lsn)
    else { return Ok(AckVerdict::Provisional) };
    if !frame.header.placed() || v < cache.fold.placed_from {
        return Err(Invalid::Downgrade);
    }
    if cache.undone.iter().any(|interval| interval.holds(v)) { return Err(Invalid::Undone); }
    if state.known_loss.is_some_and(|loss| v > loss.c0 && cache.fold.w < loss.declared_at) {
        return Err(Invalid::Loss);
    }
    match frame.header.coordinates().stream {
        FrameStream::Control => return Err(Invalid::Ack),
        FrameStream::Home => {
            if frame.database != database { return Err(Invalid::Identity); }
        }
        FrameStream::Shard { shard, epoch, home_epoch } => {
            let shard = shard.get();
            let current = cache.roster.owners.iter().find(|row| row.shard == shard);
            let row = match current {
                Some(row) if frame.version >= row.epoch_from => Some(row),
                _ => cache.roster.trail.leaves.iter().zip(&cache.roster.historical).rev()
                    .find(|(step, _)| step.version <= frame.version)
                    .and_then(|(_, rows)| rows.iter().find(|row| row.shard == shard)),
            };
            let Some(row) = row else { return Ok(AckVerdict::Provisional) };
            if (row.epoch, row.database) != (epoch, frame.database) {
                return Ok(AckVerdict::Contradiction(Invalid::Identity));
            }
            let segments = &cache.roster.segments;
            let index = segments.partition_point(|entry| entry.key() <= (shard, epoch, frame.at));
            let Some(entry) = index.checked_sub(1).map(|index| &segments[index])
                .filter(|entry| (entry.shard, entry.epoch) == (shard, epoch))
            else { return Ok(AckVerdict::Provisional) };
            if entry.segment != frame.segment || entry.genesis_digest != frame.genesis_digest {
                return Ok(AckVerdict::Contradiction(Invalid::Segment));
            }
            if !cache.roster.tenures.iter().any(|row| row.admits(home_epoch, frame.version)) {
                return Err(Invalid::HomeEpoch);
            }
        }
    }
    state.head_watermark = state.head_watermark.max(v);
    Ok(AckVerdict::Verified)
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
    /// A tenancy read. The selection names the table and the cell windows whose seats are requested.
    Tenancy { family: FamilyId },
    /// A dedicated one-version feed page at a roster change.
    FeedBoundary { after: u64 },
    /// A one-version notification at an intersecting edit of the selected tenancy.
    TenancyBoundary { after: u64 },
    /// A feed page `(after, v]`.
    Feed { after: u64 },
    /// A page on the aligned version line.
    OwnerPage { after: u64, owner: u32, witness: Option<SingleLogTimeWitness>, tenancy: Option<OwnerTenancy> },
    /// A page of a single owner, across no boundary that changes its selected cells.
    PlacedOwnerPage { after: u64, owner: u32, witness: Option<TimeWitness>, tenancy: Option<OwnerTenancy> },
    Ack(AckCommit),
}

impl ReadKind {
    pub fn tenancy_family(&self) -> Option<FamilyId> {
        match self {
            Self::Tenancy { family } => Some(*family),
            Self::OwnerPage { tenancy, .. } | Self::PlacedOwnerPage { tenancy, .. } => tenancy.map(|seat| seat.family),
            _ => None,
        }
    }
}

/// The seat an owner page's clipped cell window must prove.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnerTenancy {
    pub family: FamilyId,
    pub participant: [u8; 32],
    pub tenure: u64,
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
    pub page_certificate: Option<Arc<CachedPageCertificate>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PageSequence {
    Scan(CellRange),
    Feed,
    OwnerFeed(u32),
}

/// The verified material that an adjacent page can cite by digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CachedPageCertificate {
    digest: [u8; 32],
    database: [u8; 16],
    sequence: PageSequence,
    certificate: Certificate,
}

impl ClientState {
    pub fn require_single_log(&self, v: u64) -> Result<(), Invalid> {
        if self.placed_from.is_some_and(|p| v >= p) {
            return Err(Invalid::Downgrade);
        }
        Ok(())
    }

    pub fn reuse_page(
        &self, digest: [u8; 32], database: [u8; 16], version: u64, kind: &ReadKind,
    ) -> Result<&Certificate, Invalid> {
        let cached = self.page_certificate.as_deref().ok_or(Invalid::Reuse)?;
        let prior = &cached.certificate;
        let adjacent = match (&cached.sequence, kind) {
            (PageSequence::Scan(window), ReadKind::ScanPage { covered_from }) =>
                version == prior.version && window.end == Some(*covered_from),
            (PageSequence::Feed, ReadKind::Feed { after }) => *after == prior.version && *after <= version,
            (PageSequence::OwnerFeed(ship), ReadKind::PlacedOwnerPage { after, owner, .. }) =>
                ship == owner && *after == prior.version && *after < version,
            _ => false,
        };
        if cached.digest != digest || cached.database != database || !adjacent || !prior.same_page_leaf(version) {
            return Err(Invalid::Reuse);
        }
        Ok(prior)
    }
}

impl Certificate {
    /// Whether this opening proves the same indexed trail leaf at both cuts.
    pub fn same_page_leaf(&self, version: u64) -> bool {
        if version > self.judge.fold.w {
            return false;
        }
        let run = &self.at_version;
        let at = run.leaves.partition_point(|entry| entry.version <= self.version);
        if at == 0 || at != run.leaves.partition_point(|entry| entry.version <= version) {
            return false;
        }
        run.leaves.get(at).is_some() || run.proof.end(run.leaves.len()) == Some(self.judge.fold.trail.size())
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

/// Verifies a page, then makes its authenticated opening available to the following page.
pub fn verify_and_remember_page(
    certificate: Certificate, digest: [u8; 32], database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind,
    state: &mut ClientState,
) -> Result<Verified, Invalid> {
    let verified = verify(&certificate, database, v, selection, kind, state)?;
    let sequence = match kind {
        ReadKind::ScanPage { .. } => Some(PageSequence::Scan(selection.windows[0])),
        ReadKind::Feed { .. } => Some(PageSequence::Feed),
        ReadKind::PlacedOwnerPage { owner, .. } => Some(PageSequence::OwnerFeed(*owner)),
        _ => None,
    };
    state.page_certificate = sequence.map(|sequence| Arc::new(CachedPageCertificate { digest, database, sequence, certificate }));
    Ok(verified)
}

/// The cells of one verified span which the selection covers at an owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenancyOwner {
    pub shard: u32,
    pub epoch: u64,
    pub cells: Vec<CellRange>,
}

/// The membership, incarnation and owner information authenticated for a span at the cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedTenancy {
    pub span: TenancyLeaf,
    pub seated: bool,
    pub owners: Vec<TenancyOwner>,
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
    pub tenancy: Vec<VerifiedTenancy>,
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

/// A full-coverage certificate naming a database version independently of every owner log position.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CertifiedVersionCut {
    basis: rtdb_value::coord::Cut,
    certificate: Box<Certificate>,
}

impl CertifiedVersionCut {
    /// Checks the proof in its stated incarnation. An operation must still authenticate the Mark against
    /// the parent's log and check the cut in the parent's current incarnation before acting on it.
    pub fn admit(basis: rtdb_value::coord::Cut, certificate: Certificate) -> Result<Self, Invalid> {
        let selection = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
        let mut state = ClientState { incarnation_lsn: certificate.judge.fold.incarnation.marker_position(), ..Default::default() };
        verify(&certificate, basis.database_id(), basis.version().0, &selection, &ReadKind::Coverage, &mut state)?;
        Ok(Self { basis, certificate: Box::new(certificate) })
    }

    pub fn basis(&self) -> rtdb_value::coord::Cut { self.basis }

    pub fn certificate(&self) -> &Certificate { &self.certificate }

    pub fn incarnation_lsn(&self) -> HomeLsn {
        self.certificate.judge.fold.incarnation.marker_position()
    }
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
    /// `C` is at or after the first Place: the full placed certificate, carried opaque ([`Certificate::evidence`]).
    CriticalPlaced(#[serde(with = "crate::evidence::cut_certificate")] PlacedEvidence),
}

/// The evidence a reply carries of its cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CutEvidence {
    /// A placed database's certificate.
    Certified(Box<Certificate>),
    /// A single-log database's anchor frame at `v` under its Exact seal.
    SingleLog { frame: Box<SealedFrame>, tenancy: Option<TenancyProof> },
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
        CutEvidence::Certified(certificate) => verify(certificate, database, v, selection, kind, state).map(Verdict::Certified),
        CutEvidence::SingleLog { frame, tenancy } => {
            state.require_single_log(v)?;
            if matches!(kind, ReadKind::Tenancy { .. } | ReadKind::OwnerPage { .. } | ReadKind::PlacedOwnerPage { .. }) {
                return verify_single_log_owner_cut(frame, tenancy.as_ref(), database, v, selection, kind, state, keepers)
                    .map(Verdict::Certified);
            }
            if matches!(kind, ReadKind::FeedBoundary { .. } | ReadKind::TenancyBoundary { .. } | ReadKind::ScanPage { .. }) {
                return Err(Invalid::Downgrade);
            }
            if tenancy.is_some() {
                return Err(Invalid::Tenancy);
            }
            let at = single_log(frame, database, v)?;
            state.single_log_high = state.single_log_high.max(v);
            state.page_certificate = None;
            Ok(Verdict::SingleLog { at })
        }
        CutEvidence::Embedded if matches!(kind, ReadKind::OwnerPage { .. } | ReadKind::PlacedOwnerPage { .. } | ReadKind::FeedBoundary { .. }
            | ReadKind::TenancyBoundary { .. } | ReadKind::ScanPage { .. } | ReadKind::Tenancy { .. }) =>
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

/// Admits the single-log instance of a tenancy read, an owner page or a pass's opening cut.
pub fn verify_single_log_owner_cut(
    frame: &SealedFrame, proof: Option<&TenancyProof>, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
    keepers: Option<&dyn IdentityVerifier>,
) -> Result<Verified, Invalid> {
    state.require_single_log(v)?;
    let opened = open_single_log(frame, database, v)?;
    if state.known_loss.is_some() {
        return Err(Invalid::Downgrade);
    }
    let tenancy = if let Some(family) = kind.tenancy_family() {
        let commitment = opened.header.tenancy();
        let marker = commitment.map_or(0, |commitment| commitment.incarnation_marker.0);
        if selection.tables.len() != 1 || marker > v {
            return Err(Invalid::Tenancy);
        }
        tenancy_at(
            proof, commitment.map(|commitment| commitment.tree), &[SINGLE_LOG_TILE], &BTreeMap::from([(0, 0)]),
            &selection.windows, family, v, database, marker,
        ).ok_or(Invalid::Tenancy)?
    } else if proof.is_some() {
        return Err(Invalid::Tenancy);
    } else {
        Vec::new()
    };
    let line_time = opened.header.system_time();
    let (feed_after, owner_page) = match kind {
        ReadKind::OwnerPage { after, owner, witness, tenancy: expected } => {
            if *after > v { return Err(Invalid::Feed); }
            if *owner != SINGLE_LOG_TILE.shard || selection.tables.len() != 1
                || !matches!(selection.windows.as_slice(), [window] if window.end_wide() > u128::from(window.start))
            {
                return Err(Invalid::Owners);
            }
            if let Some(expected) = *expected {
                let [window] = selection.windows.as_slice() else { return Err(Invalid::Placement) };
                if !tenancy_covers_owner(&tenancy, expected, window, *owner, 0) {
                    return Err(Invalid::Tenancy);
                }
            }
            let time = verify_single_log_time_witness(frame, &opened, state.incarnation_lsn, database, v, witness.as_ref(), keepers)?;
            (Some(*after), Some(VerifiedOwnerPage { owner: *owner, epoch: 0, time }))
        }
        ReadKind::ScanPage { covered_from } => {
            let [window] = selection.windows.as_slice() else { return Err(Invalid::ScanWindow) };
            scan_page_selection(selection, *window, *covered_from)?;
            (None, None)
        }
        ReadKind::Pinned | ReadKind::Coverage | ReadKind::Tenancy { .. } => (None, None),
        _ => return Err(Invalid::Downgrade),
    };
    let owner_windows = match kind {
        ReadKind::OwnerPage { .. } | ReadKind::ScanPage { .. } | ReadKind::Tenancy { .. } =>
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
        owner_windows, owner_leaves: vec![SINGLE_LOG_TILE], owner_page, tenancy,
    })
}

/// Verifies `certificate` for a reply at `v` on `database` (R79 §3.3), raising `state` only on success.
pub fn verify(
    certificate: &Certificate, database: [u8; 16], v: u64, selection: &Selection, kind: &ReadKind, state: &mut ClientState,
) -> Result<Verified, Invalid> {
    // 1. The judge.
    let fold = &certificate.judge.fold;
    let judge_time = certificate.judge.authenticated_header(database)?.system_time();
    if certificate.version != v || v > fold.w {
        return Err(Invalid::Judge);
    }

    // 2. Tenure, incarnation, undone intervals and a known loss.
    if state.single_log_high >= fold.placed_from {
        return Err(Invalid::Downgrade);
    }
    if state.placed_from.is_some_and(|first| first != fold.placed_from) {
        return Err(Invalid::Membership);
    }
    if fold.home_epoch < state.home_epoch_floor {
        return Err(Invalid::Tenure);
    }
    if fold.incarnation.marker_position() != state.incarnation_lsn {
        return Err(Invalid::Incarnation);
    }
    if tree_of(&certificate.undone) != fold.undone || certificate.undone.iter().any(|interval| interval.holds(v)) {
        return Err(Invalid::Undone);
    }
    if state.known_loss.is_some_and(|loss| v > loss.c0 && fold.w < loss.declared_at) {
        return Err(Invalid::Loss);
    }

    // 3. Membership.
    let trail = fold.trail.tree_root();
    if v < fold.placed_from {
        return Err(Invalid::Membership);
    }
    let e_v = match kind {
        ReadKind::Feed { after } | ReadKind::PlacedOwnerPage { after, .. } =>
            feed_entry(&certificate.at_version, &trail, v, *after, &selection.windows)?,
        _ => in_force(&certificate.at_version, &trail, v).ok_or(Invalid::Membership)?,
    };
    match kind {
        ReadKind::Feed { after } | ReadKind::PlacedOwnerPage { after, .. } | ReadKind::TenancyBoundary { after }
            if *after < fold.placed_from => return Err(Invalid::Feed),
        ReadKind::FeedBoundary { after } if *after < fold.placed_from
            && (v != fold.placed_from || e_v.kind != TrailKind::Place) => return Err(Invalid::Feed),
        _ => {}
    }
    let selected = selection.tables.iter().copied().collect::<BTreeSet<_>>();
    if certificate.tables.len() != selected.len() {
        return Err(Invalid::Tables);
    }
    let covers_all = matches!(kind, ReadKind::Coverage);
    if covers_all && (!selection.tables.is_empty() || selection.windows != [CellRange::ALL]) {
        return Err(Invalid::Placement);
    }
    let mut placed_any = covers_all;
    for oid in &selected {
        let class = certificate.tables.iter().find(|class| class.oid == *oid).ok_or(Invalid::Tables)?;
        placed_any |= classify(class, &e_v.tables).ok_or(Invalid::Tables)?;
    }
    let (mut owners, mut owner_windows) = match (&certificate.placement, placed_any) {
        (None, false) => (BTreeSet::new(), Vec::new()),
        (Some(placement), true) => tile(placement, &e_v.placement, &selection.windows).ok_or(Invalid::Placement)?,
        _ => return Err(Invalid::Placement),
    };
    if let ReadKind::ScanPage { covered_from } = kind {
        let [window] = selection.windows.as_slice() else { return Err(Invalid::ScanWindow) };
        if selected.len() != 1 || window.start != *covered_from || u128::from(window.start) >= window.end_wide() {
            return Err(Invalid::ScanWindow);
        }
        if !placed_any {
            owner_windows.push(PlacementLeaf { start: window.start, end: window.end, shard: SINGLE_LOG_TILE.shard });
        }
    }
    if let ReadKind::PlacedOwnerPage { owner, .. } = kind
        && (selected.len() != 1 || selection.windows.len() != 1 || owners.len() != 1 || !owners.contains(owner))
    {
        return Err(Invalid::Owners);
    }
    owners.insert(0);
    let shards = certificate.owners.iter().map(|owner| owner.at_v.row.shard).collect::<Vec<_>>();
    if shards != owners.iter().copied().collect::<Vec<_>>() {
        return Err(Invalid::Owners);
    }
    // Home's identity is its genesis naming `D` (step 4's carve-out), not its row's database field, which the placement
    // fold does not know.
    for owner in &certificate.owners {
        let shard = owner.at_v.row.shard;
        if owner.at_j.row.shard != shard || !proves(&owner.at_v, &e_v.owners) || !proves(&owner.at_j, &fold.owners) {
            return Err(Invalid::Owners);
        }
    }

    // 3′. Tenancy, using the placement and epochs just authenticated under E_v.
    let tenancy = if let Some(family) = kind.tenancy_family() {
        let placement = certificate.placement.as_ref().ok_or(Invalid::Tenancy)?;
        let rows = certificate.owners.iter().map(|owner| (owner.at_v.row.shard, owner.at_v.row.epoch)).collect();
        tenancy_at(
            certificate.tenancy.as_ref(), e_v.tenancy, &placement.leaves, &rows, &selection.windows,
            family, v, database, fold.incarnation.marker_version,
        ).ok_or(Invalid::Tenancy)?
    } else if certificate.tenancy.is_some() {
        return Err(Invalid::Tenancy);
    } else {
        Vec::new()
    };

    // 4. Completeness (L-V5) and identity.
    let mut frames = BTreeMap::new();
    for owner in &certificate.owners {
        let row = owner.at_j.row;
        let owed = row.last_grant.min(v);
        match &owner.evidence {
            OwnerEvidence::Fenced => {
                // R87 X.36, X.36.1: the judge's rows answer only through its certified cut, so a fence the fold reached above
                // `w` (where a holder's terminal may still be owed) proves nothing.
                if row.fenced_through < owed || row.fenced_through > fold.w {
                    return Err(Invalid::Incomplete);
                }
            }
            OwnerEvidence::Sealed(sealed) => {
                let frame = sealed.frame.open()?;
                if frame.version < owed || frame.version > fold.w {
                    return Err(Invalid::Incomplete);
                }
                if judge_time.zip(frame.header.system_time()).is_some_and(|(judge, owner)| judge < owner) {
                    return Err(Invalid::Judge);
                }
                if row.shard == 0 {
                    home_frame(&frame, sealed, database)?;
                } else {
                    owner_frame(&frame, sealed, &row, fold, &trail)?;
                }
                frames.insert(row.shard, frame);
            }
        }
    }

    // 5. By kind.
    let mut owner_page = None;
    match kind {
        ReadKind::OwnerPage { .. } => return Err(Invalid::Downgrade),
        ReadKind::Head if v < state.head_watermark => return Err(Invalid::Head),
        ReadKind::FeedBoundary { after } if after.checked_add(1) != Some(v) || e_v.version != v => return Err(Invalid::Feed),
        ReadKind::FeedBoundary { after } if v == fold.placed_from && certificate.undone.iter().any(|interval| interval.holds(*after)) =>
            return Err(Invalid::Undone),
        ReadKind::FeedBoundary { .. } if !affects_selection(&e_v, &selection.windows) => return Err(Invalid::Feed),
        ReadKind::TenancyBoundary { after } if after.checked_add(1) != Some(v) || e_v.version != v
            || !matches!(e_v.kind, TrailKind::Tenancy { .. }) || !affects_selection(&e_v, &selection.windows) => return Err(Invalid::Tenancy),
        ReadKind::PlacedOwnerPage { after, owner, witness, tenancy: expected } => {
            if *after > v {
                return Err(Invalid::Feed);
            }
            let proof = certificate.owners.iter().find(|proof| proof.at_v.row.shard == *owner).ok_or(Invalid::Owners)?;
            if let Some(expected) = expected {
                let [window] = selection.windows.as_slice() else { return Err(Invalid::Placement) };
                if !tenancy_covers_owner(&tenancy, *expected, window, *owner, proof.at_v.row.epoch) {
                    return Err(Invalid::Tenancy);
                }
            }
            let time = verify_placed_time_witness(certificate, proof, frames.get(owner), judge_time, database, v, witness.as_ref())?;
            owner_page = Some(VerifiedOwnerPage { owner: *owner, epoch: proof.at_v.row.epoch, time });
        }
        ReadKind::Exact if !frames.values().any(|frame| frame.version == v) => return Err(Invalid::Incomplete),
        ReadKind::Ack(AckCommit::Single { shard }) if frames.get(shard).is_none_or(|frame| frame.version != v) => return Err(Invalid::Ack),
        ReadKind::Ack(AckCommit::Cross { coordinator, participants }) => {
            let opening = XactOpening { version: v, coordinator: *coordinator, participants: participants.clone() };
            if !frames.get(coordinator).is_some_and(|frame| opening.opens(frame, v)) {
                return Err(Invalid::Ack);
            }
        }
        ReadKind::Head | ReadKind::Pinned | ReadKind::Exact | ReadKind::Coverage | ReadKind::Tenancy { .. } | ReadKind::ScanPage { .. } | ReadKind::Feed { .. } | ReadKind::FeedBoundary { .. } | ReadKind::TenancyBoundary { .. }
            | ReadKind::Ack(AckCommit::Single { .. }) => {}
    }

    // 6. Only now raise what the client keeps.
    state.home_epoch_floor = state.home_epoch_floor.max(fold.home_epoch);
    if matches!(kind, ReadKind::Head | ReadKind::Ack(_)) {
        state.head_watermark = state.head_watermark.max(v);
    }
    if let Some(restoring) = fold.restoring
        && state.known_loss.is_none_or(|known| restoring.c0 < known.c0)
    {
        state.known_loss = Some(KnownLoss { c0: restoring.c0, declared_at: restoring.declared_at });
    }
    state.w_cache = state.w_cache.max(fold.w);
    state.placed_from = Some(fold.placed_from);
    let (feed_after, boundary) = match kind {
        ReadKind::FeedBoundary { after } | ReadKind::TenancyBoundary { after } =>
            (Some(*after), Some(VerifiedBoundary {
                version: e_v.version,
                kind: e_v.kind,
                first_placement: e_v.version == fold.placed_from && e_v.kind == TrailKind::Place,
            })),
        ReadKind::Feed { after } | ReadKind::PlacedOwnerPage { after, .. } => (Some(*after), None),
        _ => (None, None),
    };
    let rows = certificate.owners.iter().map(|proof| {
        let row = proof.at_v.row;
        OwnerIdentity {
            shard: row.shard,
            database: if row.shard == 0 { database } else { row.database },
            epoch: row.epoch,
            epoch_from: row.epoch_from,
            fenced_through: row.fenced_through,
        }
    }).collect();
    let owner_leaves = certificate.placement.iter().flat_map(|proof| &proof.leaves).copied().filter(|leaf| {
        let cells = CellRange { start: leaf.start, end: leaf.end };
        selection.windows.iter().any(|window| cells.overlaps(window))
    }).collect();
    Ok(Verified {
        database, version: v, placed_from: fold.placed_from, incarnation_lsn: fold.incarnation.marker_position(),
        undone: certificate.undone.clone(), feed_after, boundary, rows,
        w: fold.w, home_epoch: fold.home_epoch, judge_time, owners: owners.into_iter().collect(), owner_windows, owner_leaves, owner_page, tenancy,
    })
}

fn tenancy_covers_owner(
    spans: &[VerifiedTenancy], expected: OwnerTenancy, window: &CellRange, owner: u32, epoch: u64,
) -> bool {
    let [seat] = spans else { return false; };
    matches!(seat.owners.as_slice(), [owned] if owned.shard == owner && owned.epoch == epoch && owned.cells == [*window])
        && seat.seated && seat.span.family == expected.family
        && seat.span.tenure == expected.tenure && seat.span.participant == expected.participant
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

fn verify_placed_time_witness(
    certificate: &Certificate, proof: &OwnerProof, complete: Option<&OpenedFrame>, judge_time: Option<Timestamp>,
    database: [u8; 16], through: u64, witness: Option<&TimeWitness>,
) -> Result<Option<Timestamp>, Invalid> {
    let fold = &certificate.judge.fold;
    let row = &proof.at_j.row;
    match witness {
        None => Ok(None),
        Some(TimeWitness::Judge) => {
            if through != fold.w || !complete.is_some_and(|frame| frame.version >= row.last_grant) {
                return Err(Invalid::Judge);
            }
            judge_time.map(Some).ok_or(Invalid::Judge)
        }
        Some(TimeWitness::OwnerFrame(sealed)) => {
            let frame = sealed.frame.open()?;
            if frame.version > through {
                return Err(Invalid::Feed);
            }
            if certificate.undone.iter().any(|interval| interval.holds(frame.version)) {
                return Err(Invalid::Undone);
            }
            if frame.version <= fold.incarnation.marker_version {
                return Err(Invalid::Incarnation);
            }
            if row.shard == 0 {
                home_frame(&frame, sealed, database)?;
            } else {
                owner_frame(&frame, sealed, row, fold, &fold.trail.tree_root())?;
            }
            let time = frame.header.system_time().ok_or(Invalid::Judge)?;
            if judge_time.is_some_and(|judge| judge < time) {
                return Err(Invalid::Judge);
            }
            Ok(Some(time))
        }
    }
}

/// Step 5′ opens a consecutive trail run spanning the page, including its predecessor and successor when they exist.
fn feed_entry(proof: &TrailProof, trail: &TreeRoot, v: u64, after: u64, windows: &[CellRange]) -> Result<TrailLeaf, Invalid> {
    let hashes: Vec<_> = proof.leaves.iter().map(FoldLeaf::leaf).collect();
    if after > v || !proof.proof.verifies(&hashes, trail)
        || proof.leaves.windows(2).any(|pair| pair[0].version >= pair[1].version)
    {
        return Err(Invalid::Membership);
    }
    let first = proof.leaves.first().ok_or(Invalid::Membership)?;
    let through = proof.leaves.partition_point(|entry| entry.version <= v);
    let at = through.checked_sub(1).ok_or(Invalid::Membership)?;
    if proof.leaves[..through].iter().any(|entry| entry.version > after && affects_selection(entry, windows)) {
        return Err(Invalid::Feed);
    }
    if (first.version > after && proof.proof.first != 0)
        || (through == proof.leaves.len() && proof.proof.end(through) != Some(trail.size))
    {
        return Err(Invalid::Membership);
    }
    Ok(proof.leaves[at])
}

pub fn affects_selection(entry: &TrailLeaf, windows: &[CellRange]) -> bool {
    match entry.kind {
        TrailKind::Tenancy { changed } => windows.iter().any(|window| changed.overlaps(window)),
        _ => true,
    }
}

/// A tenancy selection lies within one physical prefix. Its hull bounds the consecutive proof run.
pub fn tenancy_window(windows: &[CellRange], family: FamilyId) -> Option<(FamilyKey, CellRange)> {
    if windows.iter().any(|window| u128::from(window.start) >= window.end_wide()) { return None; }
    let start = windows.iter().map(|window| window.start).min()?;
    let end = windows.iter().map(CellRange::end_wide).max()?;
    if u128::from(start >> 32) != (end.checked_sub(1)? >> 32) { return None; }
    let key = FamilyKey { prefix: ((start >> 32) as u32).to_be_bytes(), family };
    Some((key, CellRange { start, end: u64::try_from(end).ok() }))
}

/// Step 3′ authenticates a family-major run, including the neighbours that establish vacancy at either edge.
fn tenancy_at(
    proof: Option<&TenancyProof>, root: Option<TreeRoot>, placement: &[PlacementLeaf], epochs: &BTreeMap<u32, u64>,
    windows: &[CellRange], family: FamilyId, at: u64, database: [u8; 16], marker: u64,
) -> Option<Vec<VerifiedTenancy>> {
    let (key, hull) = tenancy_window(windows, family)?;
    let root = root.unwrap_or_else(TreeRoot::empty);
    if root == TreeRoot::empty() {
        return proof.is_none().then(Vec::new);
    }
    let proof = proof?;
    let hashes: Vec<_> = proof.leaves.iter().map(FoldLeaf::leaf).collect();
    if !proof.proof.verifies(&hashes, &root)
        || proof.leaves.windows(2).any(|pair| {
            let [left, right] = [pair[0], pair[1]];
            let (left_key, right_key) = (left.family_key(), right.family_key());
            (left_key, left.cells.start) >= (right_key, right.cells.start)
                || (left_key == right_key && left.cells.end_wide() > u128::from(right.cells.start))
        })
        || proof.leaves.iter().any(|span| {
            let prefix_end = (u128::from(span.cells.start >> 32) + 1) << 32;
            span.tenure == 0 || span.tenure > at
                || span.cells.end_wide() <= u128::from(span.cells.start) || span.cells.end_wide() > prefix_end
        })
    {
        return None;
    }
    let first = proof.leaves.first()?;
    let last = proof.leaves.last()?;
    if (proof.proof.first != 0 && (first.family_key(), first.cells.start) > (key, hull.start))
        || (proof.proof.end(proof.leaves.len()) != Some(root.size)
            && (last.family_key(), u128::from(last.cells.start)) < (key, hull.end_wide()))
    {
        return None;
    }

    let mut verified = Vec::new();
    for span in proof.leaves.iter().filter(|span| span.family_key() == key) {
        let mut owners = BTreeMap::<u32, Vec<CellRange>>::new();
        for window in windows {
            let Some(clipped) = span.cells.intersect(window) else { continue };
            let mut tiled = Vec::new();
            for leaf in placement {
                if let Some(part) = (CellRange { start: leaf.start, end: leaf.end }).intersect(&clipped) {
                    tiled.push(part);
                    owners.entry(leaf.shard).or_default().push(part);
                }
            }
            CellRange::tiles(&tiled, &clipped).ok()?;
        }
        if !owners.is_empty() {
            let owners = owners.into_iter().map(|(shard, cells)| Some(TenancyOwner {
                shard, epoch: *epochs.get(&shard)?, cells: CellRange::coalesce(cells),
            })).collect::<Option<_>>()?;
            let seated = span.seated_database == database && span.seated_marker == marker;
            verified.push(VerifiedTenancy { span: *span, seated, owners });
        }
    }
    Some(verified)
}

/// Home's carve-out (R79 §12.2): its genesis names `D` and the frame is no Mark, on home's own stream. Home is judged
/// against no epoch and no segment index.
fn home_frame(frame: &OpenedFrame, sealed: &SealedOwner, database: [u8; 16]) -> Result<(), Invalid> {
    let is_mark = frame.header.control().is_some_and(|control| control.kind == ControlKind::Mark);
    if frame.database != database || frame.header.coordinates().stream != FrameStream::Home || is_mark
        || sealed.row_at_u.is_some() || sealed.segment.is_some() || sealed.tenure.is_some()
    {
        return Err(Invalid::Identity);
    }
    Ok(())
}

/// A non-home owner's identity (CR3, CR4): the row in force at `u`, its segment at `L` under `J`, its tenure at `u`.
fn owner_frame(frame: &OpenedFrame, sealed: &SealedOwner, current: &OwnerRow, fold: &MarkFold, trail: &TreeRoot) -> Result<(), Invalid> {
    let FrameStream::Shard { shard, epoch, home_epoch } = frame.header.coordinates().stream else { return Err(Invalid::Identity) };
    if shard.get() != current.shard {
        return Err(Invalid::Identity);
    }
    let retired = current.database == [0; 16];
    if retired && frame.version > current.fenced_through {
        return Err(Invalid::Identity);
    }
    let row = if !retired && frame.version >= current.epoch_from {
        *current
    } else {
        let at_u = sealed.row_at_u.as_ref().ok_or(Invalid::Identity)?;
        let e_u = in_force(&at_u.trail, trail, frame.version).ok_or(Invalid::Identity)?;
        if at_u.row.row.shard != current.shard || !proves(&at_u.row, &e_u.owners) {
            return Err(Invalid::Identity);
        }
        at_u.row.row
    };
    if row.epoch != epoch || row.database != frame.database {
        return Err(Invalid::Identity);
    }
    let segment = sealed.segment.as_ref().ok_or(Invalid::Segment)?;
    if !holds_segment(segment, &fold.segments, current.shard, epoch, frame) {
        return Err(Invalid::Segment);
    }
    let tenure = sealed.tenure.as_ref().ok_or(Invalid::HomeEpoch)?;
    if !tenure.proof.verifies(&[tenure.row.leaf()], &fold.tenures) || !tenure.row.admits(home_epoch, frame.version) {
        return Err(Invalid::HomeEpoch);
    }
    Ok(())
}

/// S1: the index entry for `(shard, epoch)` with the greatest base at or below `L` names the frame's segment and genesis.
fn holds_segment(proof: &SegmentProof, tree: &TreeRoot, shard: u32, epoch: u64, frame: &OpenedFrame) -> bool {
    let leaves = proof.entries.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
    let Some(entry) = proof.entries.first() else { return false };
    let next_ok = match proof.entries.get(1) {
        None => proof.entries.len() == 1 && proof.proof.first.checked_add(1) == Some(tree.size),
        Some(next) => proof.entries.len() == 2 && next.key() > entry.key()
            && ((next.shard, next.epoch) != (shard, epoch) || frame.at < next.base_lsn),
    };
    proof.proof.verifies(&leaves, tree) && next_ok
        && (entry.shard, entry.epoch) == (shard, epoch) && entry.base_lsn <= frame.at
        && entry.segment == frame.segment && entry.genesis_digest == frame.genesis_digest
}

/// The trail entry in force at `at`: proven under `trail`, at or below `at`, and either the last or followed by one above.
fn in_force(proof: &TrailProof, trail: &TreeRoot, at: u64) -> Option<TrailLeaf> {
    let leaves = proof.leaves.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
    let entry = *proof.leaves.first()?;
    let adjacent = match proof.leaves.get(1) {
        None => proof.leaves.len() == 1 && proof.proof.first.checked_add(1) == Some(trail.size),
        Some(next) => proof.leaves.len() == 2 && next.version > at && next.version > entry.version,
    };
    (proof.proof.verifies(&leaves, trail) && adjacent && entry.version <= at).then_some(entry)
}

/// Whether a table is placed under `tables`: `Some(true)` for its own leaf, `Some(false)` for the adjacent leaves around
/// it or the edge leaf past it, `None` for anything else.
fn classify(class: &TableClass, tables: &TreeRoot) -> Option<bool> {
    let oid = class.oid;
    let Some(proof) = &class.proof else {
        return (tables.size == 0 && class.run.is_empty()).then_some(false);
    };
    let leaves = class.run.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
    if !proof.verifies(&leaves, tables) {
        return None;
    }
    let last = proof.first.checked_add(1) == Some(tables.size);
    match class.run.as_slice() {
        [leaf] if leaf.oid == oid => Some(true),
        [below, above] if below.oid < oid && oid < above.oid => Some(false),
        [leaf] if proof.first == 0 && oid < leaf.oid => Some(false),
        [leaf] if last && leaf.oid < oid => Some(false),
        _ => None,
    }
}

/// The shards that meet a window, once the run is proven, contiguous, and tiles every window (CR1). `None` otherwise.
fn tile(
    proof: &PlacementProof, placement: &TreeRoot, windows: &[CellRange],
) -> Option<(BTreeSet<u32>, Vec<PlacementLeaf>)> {
    let leaves = proof.leaves.iter().map(FoldLeaf::leaf).collect::<Vec<_>>();
    if windows.is_empty() || windows.iter().any(|window| window.end_wide() <= u128::from(window.start))
        || !proof.proof.verifies(&leaves, placement)
        || proof.leaves.windows(2).any(|pair| pair[0].end_wide() != u128::from(pair[1].start))
    {
        return None;
    }
    let mut shards = BTreeSet::new();
    let mut clipped: Vec<PlacementLeaf> = Vec::new();
    for window in CellRange::coalesce(windows.to_vec()) {
        let mut parts = Vec::new();
        for leaf in &proof.leaves {
            if let Some(part) = (CellRange { start: leaf.start, end: leaf.end }).intersect(&window) {
                parts.push(part);
                shards.insert(leaf.shard);
                if let Some(last) = clipped.last_mut()
                    && last.shard == leaf.shard && last.end == Some(part.start)
                {
                    last.end = part.end;
                } else {
                    clipped.push(PlacementLeaf { start: part.start, end: part.end, shard: leaf.shard });
                }
            }
        }
        CellRange::tiles(&parts, &window).ok()?;
    }
    Some((shards, clipped))
}

fn proves(row: &ProvenRow, tree: &TreeRoot) -> bool {
    row.proof.verifies(&[row.row.leaf()], tree)
}

#[cfg(test)]
mod tests;
