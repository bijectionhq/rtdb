//! The component proofs of a placed cut certificate (R79 §3.3) and the placed owner page's time witness. Only this crate
//! constructs, encodes, opens and judges them; base code carries a witness as [`PlacedEvidence`] and never opens it.
//!
//! The serde shapes are the certificate's persisted JSON, byte for byte as history encoded them before the move.

use rtdb_history::certificate::{Invalid, SealedFrame};
use rtdb_history::evidence::{EvidenceTag, PlacedEvidence};
use rtdb_history::mark_fold::{OwnerRow, PlacementLeaf, TableLeaf, TenureRow, TrailLeaf};
use crate::SegmentEntry;
use rtdb_history::merkle::RangeProof;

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
    #[serde(with = "rtdb_history::certificate::sealed_frame_serde")]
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

/// Evidence for the time lower bound of a placed owner page.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TimeWitness {
    Judge,
    OwnerFrame(Box<SealedOwner>),
}

impl TimeWitness {
    /// The one constructor of the opaque carrier a base request ([`rtdb_history::certificate::ReadKind::PlacedOwnerPage`])
    /// or archive proof holds.
    pub fn evidence(&self) -> Result<PlacedEvidence, Invalid> {
        Ok(PlacedEvidence::framed(EvidenceTag::TIME_WITNESS, serde_json::to_vec(self).map_err(|_| Invalid::Malformed)?))
    }

    /// The one opener of a carried witness; anything else is [`Invalid::Malformed`], refused before the page is admitted.
    pub fn open(evidence: &PlacedEvidence) -> Result<Self, Invalid> {
        if evidence.tag() != EvidenceTag::TIME_WITNESS { return Err(Invalid::Malformed); }
        serde_json::from_slice(evidence.bytes()).map_err(|_| Invalid::Malformed)
    }
}
