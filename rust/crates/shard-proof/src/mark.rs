//! The placed Mark (R79 §3.3 step 1): Home's Mark frame and the fold its control commitment names. It is the judge of every
//! placed certificate and the first-Mark evidence a database retains beside its head.
//!
//! The log stores and compares the retained Mark's bytes only; every consumer re-admits it here ([`admit_mark`]): one
//! authority for what a Mark proves.

use rtdb_history::certificate::{Invalid, SealedFrame};
use rtdb_history::evidence::{EvidenceTag, PlacedEvidence};
use rtdb_history::frame_header::{ControlKind, FrameHeader, FrameStream};
use rtdb_history::mark_fold::MarkFold;

mod mark_fold_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
    use rtdb_history::mark_fold::MarkFold;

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
    #[serde(with = "rtdb_history::certificate::sealed_frame_serde")]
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

impl HomeProof {
    /// The one constructor of the carrier the log retains: the Mark's JSON, the bytes the head slot has always held.
    pub fn evidence(&self) -> Result<PlacedEvidence, Invalid> {
        Ok(PlacedEvidence::framed(EvidenceTag::PLACEMENT_MARK, serde_json::to_vec(self).map_err(|_| Invalid::Malformed)?))
    }

    /// The one opener of a carried Mark; anything else is [`Invalid::Malformed`].
    pub fn open(evidence: &PlacedEvidence) -> Result<Self, Invalid> {
        if evidence.tag() != EvidenceTag::PLACEMENT_MARK { return Err(Invalid::Malformed); }
        serde_json::from_slice(evidence.bytes()).map_err(|_| Invalid::Malformed)
    }
}

/// A first placement Mark admitted for its database: its keyless opening is authenticated as `database`'s placed Mark, and
/// its fold names a placement (`placed_from > 0`) that it covers (`placed_from <= w`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmittedMark {
    proof: HomeProof,
}

impl AdmittedMark {
    /// Admits a Mark the database's own writer folded, before it is retained.
    pub fn admit(proof: HomeProof, database: [u8; 16]) -> Result<Self, Invalid> {
        proof.authenticates(database)?;
        if proof.fold.placed_from == 0 || proof.fold.w < proof.fold.placed_from {
            return Err(Invalid::Membership);
        }
        Ok(Self { proof })
    }

    /// The first placed version this Mark authenticates.
    pub fn placed_from(&self) -> u64 { self.proof.fold.placed_from }

    pub fn fold(&self) -> &MarkFold { &self.proof.fold }

    pub fn proof(&self) -> &HomeProof { &self.proof }

    /// The carrier the log retains and compares, byte for byte.
    pub fn evidence(&self) -> Result<PlacedEvidence, Invalid> { self.proof.evidence() }
}

/// Re-admits a retained first placement Mark for `database`. The one authority every consumer of the log's Mark bytes uses.
pub fn admit_mark(evidence: &PlacedEvidence, database: [u8; 16]) -> Result<AdmittedMark, Invalid> {
    AdmittedMark::admit(HomeProof::open(evidence)?, database)
}
