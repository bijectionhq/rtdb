//! Admission of a historical cut from a head or a restore reply.
//! A head supplies retention authority. A writer authenticates a frame, not
//! its status as a floor. A regional verifier supplies the independent birth.

use crate::{
    certificate::{Invalid, OpenedFrame},
    frame_header::{FrameCoordinates, FrameStream},
    lineage::{Birth, ForkOrigin},
    writer_evidence::{VerifiedBatch, WriterSegment, genesis_chain},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cut {
    pub database: [u8; 16],
    pub version: u64,
    pub time_micros: Option<i64>,
}

#[derive(Clone, Copy)]
pub struct Scope<'a> {
    pub database: [u8; 16],
    pub cell: &'a str,
    pub pool: &'a str,
}

/// A leaf in an authenticated writer batch, opened here against the requested database.
pub struct Frame<'a> {
    pub segment: &'a WriterSegment,
    pub batch: &'a VerifiedBatch,
    pub header: &'a [u8],
    pub record_leaf: [u8; 32],
    pub index: u64,
    pub siblings: &'a [[u8; 32]],
}

impl Frame<'_> {
    fn open(&self, scope: Scope<'_>) -> Result<OpenedFrame, Invalid> {
        if self.segment.cell() != scope.cell || self.batch.database() != scope.database {
            return Err(Invalid::Identity);
        }
        let opened = self.segment.open_frame(self.batch, self.header, self.record_leaf, self.index, self.siblings)?;
        if self.batch.previous_end().checked_add(1).and_then(|start| start.checked_add(self.index)) != Some(opened.at)
            || opened.at > self.batch.end()
        {
            return Err(Invalid::Seal);
        }
        Ok(opened)
    }
}

pub enum Floor<'a> {
    Unopened,
    Genesis { segment: [u8; 16], chain: [u8; 32] },
    Record(Frame<'a>),
    Inherited(Frame<'a>),
}

pub enum Restore<'a> {
    Genesis,
    Record { frame: Frame<'a>, digest: [u8; 32] },
    Branch(Frame<'a>),
    /// Supplied by the independent regional certificate verifier.
    DeclaredLoss { scope: Scope<'a>, cut: Cut, birth_position: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Genesis,
    Record { at: u64, digest: [u8; 32] },
    Branch,
    Loss,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdmittedCut {
    cut: Cut,
    origin: Origin,
}

impl AdmittedCut {
    pub fn cut(&self) -> Cut { self.cut }
    pub fn origin(&self) -> Origin { self.origin }

    fn bind(scope: Scope<'_>, cut: Cut, origin: Origin) -> Result<Self, Invalid> {
        if scope.database != cut.database || scope.database == [0; 16] || scope.cell.is_empty() || scope.pool.is_empty() {
            return Err(Invalid::Identity);
        }
        if (cut.version == 0 && cut.time_micros.is_some()) || (origin == Origin::Genesis && cut.version != 0) {
            return Err(Invalid::Malformed);
        }
        Ok(Self { cut, origin })
    }

    pub fn floor(scope: Scope<'_>, cut: Cut, proof: Floor<'_>) -> Result<Self, Invalid> {
        let origin = match proof {
            Floor::Unopened => Origin::Genesis,
            Floor::Genesis { segment, chain } => {
                if segment == [0; 16] || chain != genesis_chain(segment) { return Err(Invalid::Seal); }
                Origin::Genesis
            }
            Floor::Record(frame) => record(scope, cut, frame)?,
            Floor::Inherited(frame) => inherited(scope, cut, frame)?,
        };
        Self::bind(scope, cut, origin)
    }

    pub fn restore(scope: Scope<'_>, cut: Cut, through: u64, proof: Restore<'_>) -> Result<Self, Invalid> {
        let origin = match proof {
            Restore::Genesis => Origin::Genesis,
            Restore::Record { frame, digest } => {
                let origin = record(scope, cut, frame)?;
                if !matches!(origin, Origin::Record { at, digest: signed } if at <= through && signed == digest && digest != [0; 32]) {
                    return Err(Invalid::Seal);
                }
                origin
            }
            Restore::Branch(frame) => {
                if frame.segment.before_first_batch() > through || inherited(scope, cut, frame)? != Origin::Branch {
                    return Err(Invalid::Identity);
                }
                Origin::Branch
            }
            Restore::DeclaredLoss { scope: birth, cut: start, birth_position } => {
                if birth.database != scope.database || birth.cell != scope.cell || birth.pool != scope.pool
                    || start != cut || cut.version == 0 || birth_position == 0 || birth_position > through
                {
                    return Err(Invalid::Loss);
                }
                Origin::Loss
            }
        };
        Self::bind(scope, cut, origin)
    }
}

fn record(scope: Scope<'_>, cut: Cut, proof: Frame<'_>) -> Result<Origin, Invalid> {
    let frame = proof.open(scope)?;
    let address = frame.header.coordinates().map_err(|_| Invalid::Malformed)?;
    let time = frame.header.system_time().map_err(|_| Invalid::Malformed)?;
    // Idle and control frames carry no committed reading. Their time is the authenticated head's assertion.
    if frame.version == 0 || frame.version != cut.version || address.stream != FrameStream::Home || address.ordinal != 0
        || time.is_some_and(|stamp| Some(stamp.0) != cut.time_micros)
    {
        return Err(Invalid::Identity);
    }
    Ok(Origin::Record { at: frame.at, digest: frame.header.digest() })
}

fn inherited(scope: Scope<'_>, cut: Cut, proof: Frame<'_>) -> Result<Origin, Invalid> {
    if !proof.segment.starts_with(proof.batch) || proof.batch.end() != proof.segment.first_position() {
        return Err(Invalid::Seal);
    }
    let frame = proof.open(scope)?;
    let Some(Birth::Forked(birth)) = frame.header.birth() else { return Err(Invalid::Identity) };
    let address = frame.header.coordinates().map_err(|_| Invalid::Malformed)?;
    if birth.imported_root().is_some() {
        if !proof.segment.is_create() || birth.open_import(frame.at, address).is_none() { return Err(Invalid::Identity); }
    } else if address != FrameCoordinates::default() {
        return Err(Invalid::Identity);
    }
    let point = birth.point().ok_or(Invalid::Identity)?.cut;
    let (parent, origin) = match birth.origin() {
        ForkOrigin::Branch { .. } => (point.basis.database_id(), Origin::Branch),
        ForkOrigin::SucceedsLoss { lost, .. } => (lost.0, Origin::Loss),
    };
    if birth.child().0 != cut.database || parent == [0; 16] || parent == cut.database
        || point.basis.database_id() == cut.database || point.basis.position() != cut.version
        || (point.system_time.0 != i64::MIN).then_some(point.system_time.0) != cut.time_micros
    {
        return Err(Invalid::Identity);
    }
    Ok(origin)
}

#[cfg(test)]
mod tests {
    use super::{AdmittedCut, Cut, Floor, Origin, Restore, Scope, genesis_chain};

    #[test]
    fn genesis_needs_an_empty_cut_and_the_segments_own_chain() {
        let scope = Scope { database: [1; 16], cell: "cell", pool: "pool" };
        let empty = Cut { database: scope.database, version: 0, time_micros: None };
        let genesis = |segment| Floor::Genesis { segment, chain: genesis_chain([9; 16]) };
        assert_eq!(AdmittedCut::floor(scope, empty, genesis([9; 16])).unwrap().origin(), Origin::Genesis);
        assert!(AdmittedCut::floor(scope, empty, genesis([8; 16])).is_err());
        assert!(AdmittedCut::floor(scope, Cut { database: [2; 16], ..empty }, Floor::Unopened).is_err());
        assert!(AdmittedCut::restore(scope, Cut { version: 1, ..empty }, 9, Restore::Genesis).is_err());
        assert!(AdmittedCut::restore(scope, Cut { time_micros: Some(1), ..empty }, 9, Restore::Genesis).is_err());
    }

    #[test]
    fn declared_loss_compares_physical_birth_to_source_and_version_to_surviving_cut() {
        let scope = Scope { database: [1; 16], cell: "cell", pool: "pool" };
        let cut = Cut { database: scope.database, version: 90, time_micros: Some(12) };
        let birth = || Restore::DeclaredLoss { scope, cut, birth_position: 3 };
        assert_eq!(AdmittedCut::restore(scope, cut, 3, birth()).unwrap().origin(), Origin::Loss);
        assert!(AdmittedCut::restore(scope, cut, 2, birth()).is_err());
        assert!(AdmittedCut::restore(Scope { pool: "other", ..scope }, cut, 3, birth()).is_err());
        assert!(AdmittedCut::restore(scope, Cut { time_micros: None, ..cut }, 3, birth()).is_err());
    }
}
