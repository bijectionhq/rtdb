//! Admission of a historical cut from a head or a restore reply.
//! A head supplies retention authority. A writer authenticates a frame, not
//! its status as a floor. A regional verifier supplies the independent birth.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod historical_cut_step;
use historical_cut_step as step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod historical_cut_w35_step;
use historical_cut_w35_step as receipt_step;

use {crate::{certificate::{Invalid, OpenedFrame}, frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameStream, HeaderCommitment}, writer_evidence::{VerifiedBatch, WriterSegment, genesis_chain}}, rtdb_history::lineage::{Birth, ForkOrigin, ForkedBirth}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cut {
    pub database: [u8; 16],
    pub version: u64,
    pub time_micros: Option<i64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Scope<'a> {
    pub database: [u8; 16],
    pub cell: &'a str,
    pub pool: &'a str,
}

/// A leaf in an authenticated writer batch, opened here against the requested database.
pub struct Frame<'a> {
    pub segment: &'a WriterSegment,
    pub batch: &'a VerifiedBatch,
    pub payload: &'a [u8],
    pub index: u64,
    pub tags: &'a [[u8; 32]],
}

/// A logical version can differ from its physical slot after an import.
/// Only a newly issued restore must open the successor's first singleton.
/// An archived marker may have been resealed in a different batch.
pub enum ReceiptAt {
    Version(u64),
    Position(u64),
    IssuedRestore(u64),
}

impl Frame<'_> {
    fn open(&self, scope: Scope<'_>) -> Result<OpenedFrame, Invalid> {
        if !step::frame_in_scope(self.segment.cell() == scope.cell, self.batch.database() == scope.database) {
            return Err(Invalid::Identity);
        }
        self.placed()
    }

    fn placed(&self) -> Result<OpenedFrame, Invalid> {
        let opened = self.segment.open_frame(self.batch, self.payload, self.index, self.tags)?;
        if !step::stands_in_batch(self.batch.previous_end(), self.index, opened.at, self.batch.end()) {
            return Err(Invalid::Seal);
        }
        Ok(opened)
    }

    /// The caller admits the writer and its scope. Here the authenticated
    /// path, logical coordinates and kind of control record must agree.
    pub fn receipt(&self, requested: ReceiptAt) -> Result<OpenedFrame, Invalid> {
        let frame = self.placed()?;
        let alone = receipt_step::stands_alone(
            step::is_birth_batch(self.segment.starts_with(self.batch), self.batch.end(), self.segment.first_position()),
            self.index,
        );
        let address = frame.header.coordinates().map_err(|_| Invalid::Malformed)?;
        let restore = self.marks_restore(&frame, address, alone)?;
        let matches = match requested {
            ReceiptAt::Version(version) => receipt_step::version_is_asked(version, frame.version),
            ReceiptAt::Position(at) => receipt_step::position_is_asked(at, frame.at),
            ReceiptAt::IssuedRestore(at) => receipt_step::restore_is_asked(restore, alone, at, frame.at),
        };
        if !matches { return Err(Invalid::Seal); }
        Ok(frame)
    }

    /// Whether the frame is a restore marker. A frame that no receipt may stand on is refused.
    fn marks_restore(&self, frame: &OpenedFrame, address: FrameCoordinates, alone: bool) -> Result<bool, Invalid> {
        match &frame.header {
            FrameHeader::Genesis { birth, .. } => self.admit_birth(frame, birth, address, alone).map(|()| false),
            FrameHeader::Continuing(next) => continuing_restore(next, address),
            FrameHeader::Local(_) => Err(Invalid::Downgrade),
            FrameHeader::Extension { .. } => Err(Invalid::Malformed),
        }
    }

    /// A birth stands alone, at the coordinates that its kind takes.
    fn admit_birth(&self, frame: &OpenedFrame, birth: &Birth, address: FrameCoordinates, alone: bool) -> Result<(), Invalid> {
        if !receipt_step::genesis_is_bound(alone, birth.database().0 == frame.database, frame.database == [0; 16]) {
            return Err(Invalid::Identity);
        }
        let created = self.segment.opens_log();
        let placed = match birth {
            Birth::Created { writer_epoch, .. } =>
                receipt_step::created_is_placed(created, writer_epoch.0, address == FrameCoordinates::default()),
            Birth::Forked(_) => fork_leaves_parent(&recorded_fork(frame, created)?, frame.database),
        };
        if placed { Ok(()) } else { Err(Invalid::Identity) }
    }
}

/// Whether a fork of `database` comes from another one.
fn fork_leaves_parent(fork: &ForkedBirth, database: [u8; 16]) -> bool {
    let parent = match fork.origin() {
        ForkOrigin::Branch { from } => from.database_id(),
        ForkOrigin::SucceedsLoss { lost, .. } => lost.0,
    };
    let source_is_own = fork.point().map(|point| point.cut.basis.database_id() == database);
    receipt_step::leaves_parent(parent == [0; 16], parent == database, source_is_own)
}

/// Whether a continuing frame commits to a restore. A marker of another form is refused.
fn continuing_restore(next: &ContinuingHeader, address: FrameCoordinates) -> Result<bool, Invalid> {
    let restore = matches!(next.commitment, Some(HeaderCommitment::Restore(_)));
    let untimed = matches!(next.time, ContinuingTime::Untimed);
    if !receipt_step::marker_is_formed(restore, untimed, address.stream == FrameStream::Home) { return Err(Invalid::Malformed); }
    Ok(restore)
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
        if !step::scope_binds(scope.database == cut.database, scope.database == [0; 16], scope.cell.is_empty(), scope.pool.is_empty()) {
            return Err(Invalid::Identity);
        }
        if !step::cut_is_formed(cut.version, cut.time_micros.is_some(), origin == Origin::Genesis) {
            return Err(Invalid::Malformed);
        }
        Ok(Self { cut, origin })
    }

    pub fn floor(scope: Scope<'_>, cut: Cut, proof: Floor<'_>) -> Result<Self, Invalid> {
        let origin = match proof {
            Floor::Unopened => Origin::Genesis,
            Floor::Genesis { segment, chain } => {
                if !step::genesis_stands(segment == [0; 16], chain == genesis_chain(segment)) { return Err(Invalid::Seal); }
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
            Restore::Record { frame, digest } => restored_record(scope, cut, through, frame, digest)?,
            Restore::Branch(frame) => restored_branch(scope, cut, through, frame)?,
            Restore::DeclaredLoss { scope: birth, cut: start, birth_position } => {
                if !step::loss_restores(birth == scope, start == cut, cut.version, birth_position, through) { return Err(Invalid::Loss); }
                Origin::Loss
            }
        };
        Self::bind(scope, cut, origin)
    }
}

/// The record that a restore names by its digest, no later than what is restored.
fn restored_record(scope: Scope<'_>, cut: Cut, through: u64, frame: Frame<'_>, digest: [u8; 32]) -> Result<Origin, Invalid> {
    let read = committed(scope, cut, frame)?;
    let signed = read.header.digest();
    if !step::record_restores(read.at, through, signed == digest, digest == [0; 32]) { return Err(Invalid::Seal); }
    Ok(Origin::Record { at: read.at, digest: signed })
}

/// The birth of a branch, in a segment that does not begin past what is restored.
fn restored_branch(scope: Scope<'_>, cut: Cut, through: u64, frame: Frame<'_>) -> Result<Origin, Invalid> {
    if step::begins_past(frame.segment.before_first_batch(), through) { return Err(Invalid::Identity); }
    match inherited(scope, cut, frame)? {
        Origin::Branch => Ok(Origin::Branch),
        Origin::Genesis | Origin::Record { .. } | Origin::Loss => Err(Invalid::Identity),
    }
}

fn record(scope: Scope<'_>, cut: Cut, proof: Frame<'_>) -> Result<Origin, Invalid> {
    let read = committed(scope, cut, proof)?;
    Ok(Origin::Record { at: read.at, digest: read.header.digest() })
}

/// The frame that committed the cut.
fn committed(scope: Scope<'_>, cut: Cut, proof: Frame<'_>) -> Result<OpenedFrame, Invalid> {
    let frame = proof.open(scope)?;
    let address = frame.header.coordinates().map_err(|_| Invalid::Malformed)?;
    let time = frame.header.system_time().map_err(|_| Invalid::Malformed)?;
    // Idle and control frames carry no committed reading. Their time is the authenticated head's assertion.
    let first_home = address.stream == FrameStream::Home && address.ordinal == 0;
    if !step::reads_cut(frame.version, cut.version, first_home, time.map(|stamp| stamp.0), cut.time_micros) {
        return Err(Invalid::Identity);
    }
    Ok(frame)
}

/// The fork that a frame records, at the coordinates that this kind of birth takes.
fn recorded_fork(frame: &OpenedFrame, created: bool) -> Result<ForkedBirth, Invalid> {
    let Some(Birth::Forked(birth)) = frame.header.birth() else { return Err(Invalid::Identity) };
    let address = frame.header.coordinates().map_err(|_| Invalid::Malformed)?;
    if !step::birth_is_placed(birth.imported_root().is_some(), created, birth.open_import(frame.at, address.place()).is_some(),
        birth.opens_line(frame.at, address.place()))
    {
        return Err(Invalid::Identity);
    }
    Ok(birth)
}

fn fork_parent(origin: ForkOrigin, basis: [u8; 16]) -> ([u8; 16], Origin) {
    match origin {
        ForkOrigin::Branch { .. } => (basis, Origin::Branch),
        ForkOrigin::SucceedsLoss { lost, .. } => (lost.0, Origin::Loss),
    }
}

fn inherited(scope: Scope<'_>, cut: Cut, proof: Frame<'_>) -> Result<Origin, Invalid> {
    if !step::is_birth_batch(proof.segment.starts_with(proof.batch), proof.batch.end(), proof.segment.first_position()) {
        return Err(Invalid::Seal);
    }
    let birth = recorded_fork(&proof.open(scope)?, proof.segment.opens_log())?;
    let point = birth.point().ok_or(Invalid::Identity)?.cut;
    let (parent, origin) = fork_parent(birth.origin(), point.basis.database_id());
    let leads_here = step::names_other_parent(birth.child().0 == cut.database, parent == [0; 16], parent == cut.database,
        point.basis.database_id() == cut.database);
    step::inherits_point(leads_here, point.basis.position(), cut.version, point.system_time.0, cut.time_micros)
        .then_some(origin).ok_or(Invalid::Identity)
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
