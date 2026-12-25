//! Where the evidence of one committed record is looked for, without the reads.
//!
//! The evidence is the record's frame under its original seal. It lies in the archive, in this writer's memory or in the
//! segment that holds the position. A read that failed ends the search with its error: only an answer that names nothing
//! moves it on. The archive is asked again last, because a drop can publish the pack while its segment is read.
//! `verification/verus/evidence_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

/// The record that is looked for, and what this reader knows of the log.
#[derive(Clone, Copy)]
pub struct Wanted {
    /// The position of the record.
    pub at: u64,
    /// The last position that this reader applied.
    pub head: u64,
    /// Records below it can have left their segments.
    pub floor: u64,
    /// The last position that this database's log took over from the one it was born of. It has no record at or below it.
    pub inherited: u64,
    /// The reader has a seat, which knows the segments.
    pub seated: bool,
    /// The reader keeps its recent frames.
    pub memory: bool,
}

pub enum Ask {
    /// Read the archive's frame.
    Archive,
    /// Read the frame from this writer's memory, if a seal there covers its commit.
    Memory,
    /// Find the segment that holds the position, and say whether it is one of this database.
    Segment,
    /// Read the frame from that segment.
    Read,
}

pub enum Told<F, E> {
    /// `fits` says that the frame is sealed in the segment that was found, or that none was.
    Frame { frame: F, fits: bool },
    /// Whoever was asked answered, and has no such frame.
    Nothing,
    /// The answer to [`Ask::Segment`] of a reader that asked the log.
    Holds(bool),
    /// The other answer to it: this reader has no log to ask, so nobody looked at a segment.
    Unlooked,
    /// Nobody answered, the answer can't be trusted, or it says that the record is lost.
    Failed(E),
}

pub enum Found<F> {
    Frame(F),
    /// The record is committed, and neither the archive nor its segment has a seal over it yet.
    Pending,
    /// The record is committed and the archive has no seal over it yet. This reader could not look at its segment.
    NotArchived,
}

pub enum Refusal<E> {
    Failed(E),
    /// This reader has not applied the position.
    NotApplied,
    /// The position lies in the history that this database took over, so no record of its own log stands there.
    NotOwn,
    /// The archive's frame is sealed in another segment than the one that holds the position.
    Foreign,
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Early,
    Remembering,
    Locating,
    Reading,
    /// `looked` says that a segment was asked before.
    Late { looked: bool },
}

/// The search for one record's evidence, waiting for one answer.
pub struct EvidenceRun {
    wanted: Wanted,
    stage: Stage,
}

type End<F, E> = Result<Found<F>, Refusal<E>>;
type Step<F, E> = Next<(Ask, Wanted), EvidenceRun, End<F, E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the log and the archive. They have no definition, so whatever is proved holds for every history.

/// `frame` is the record that the log committed at `at`, under its original seal.
pub uninterp spec fn shows<F>(frame: F, at: u64) -> bool;
/// The archive answered that it has no frame at `at`.
pub uninterp spec fn archive_lacks(at: u64) -> bool;
/// No segment of this database holds `at`, or the one that does answered that it has no sealed frame there.
pub uninterp spec fn segment_lacks(at: u64) -> bool;
/// This reader has no log in which it could look for the segment of `at`.
pub uninterp spec fn unlooked(at: u64) -> bool;

/// The archive answers before the log is looked at: the record can have left its segment, or no seat knows the segments.
pub open spec fn archive_first(wanted: Wanted) -> bool { wanted.at < wanted.floor || !wanted.seated }

pub open spec fn answered<F, E>(wanted: Wanted, ask: Ask, told: Told<F, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Archive, Told::Frame { frame, fits }) => fits ==> shows(frame, wanted.at),
        (Ask::Archive, Told::Nothing) => archive_lacks(wanted.at),
        (Ask::Memory, Told::Frame { frame, fits }) => fits ==> shows(frame, wanted.at),
        (Ask::Memory, Told::Nothing) => true,
        (Ask::Segment, Told::Holds(holds)) => !holds ==> segment_lacks(wanted.at),
        (Ask::Segment, Told::Unlooked) => unlooked(wanted.at),
        (Ask::Read, Told::Frame { frame, fits }) => fits ==> shows(frame, wanted.at),
        (Ask::Read, Told::Nothing) => segment_lacks(wanted.at),
        _ => false,
    }
}

impl EvidenceRun {
    pub closed spec fn wants(self) -> Wanted { self.wanted }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        let wanted = self.wanted;
        let applied = wanted.at <= wanted.head && (archive_first(wanted) ==> archive_lacks(wanted.at));
        match (self.stage, ask) {
            (Stage::Early, Ask::Archive) => archive_first(wanted),
            (Stage::Remembering, Ask::Memory) => applied && wanted.memory,
            (Stage::Locating, Ask::Segment) => applied,
            (Stage::Reading, Ask::Read) => applied,
            (Stage::Late { looked }, Ask::Archive) =>
                applied && if looked { segment_lacks(wanted.at) } else { unlooked(wanted.at) },
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage {
            Stage::Early => 4,
            Stage::Remembering => 3,
            Stage::Locating => 2,
            Stage::Reading => 1,
            Stage::Late { .. } => 0,
        }
    }
}

/// What the search says of the record is true. None of its words stands for "I could not read it", and a reader that looked at
/// no segment says so.
pub open spec fn true_of<F, E>(wanted: Wanted, end: End<F, E>) -> bool {
    match end {
        Ok(Found::Frame(frame)) => shows(frame, wanted.at),
        Ok(Found::Pending) => wanted.inherited < wanted.at <= wanted.head && archive_lacks(wanted.at) && segment_lacks(wanted.at),
        Ok(Found::NotArchived) => wanted.inherited < wanted.at <= wanted.head && archive_lacks(wanted.at) && unlooked(wanted.at),
        Err(Refusal::NotApplied) => wanted.at > wanted.head && (archive_first(wanted) ==> archive_lacks(wanted.at)),
        Err(Refusal::NotOwn) => wanted.at <= wanted.inherited && archive_lacks(wanted.at) && (segment_lacks(wanted.at) || unlooked(wanted.at)),
        Err(Refusal::Foreign) | Err(Refusal::Failed(_)) => true,
        Err(Refusal::Stray) => false,
    }
}

/// An answer is judged for the position that is wanted, so the request carries it.
impl<F, E> Law<(Ask, Wanted), Told<F, E>, End<F, E>> for EvidenceRun {
    type Goal = Wanted;

    open spec fn goal(&self) -> Wanted { self.wants() }

    open spec fn awaits(&self, request: (Ask, Wanted)) -> bool { self.asks(request.0) && request.1 == self.wants() }

    open spec fn answers(request: (Ask, Wanted), answer: Told<F, E>) -> bool { answered(request.1, request.0, answer) }

    open spec fn meets(wanted: Wanted, end: End<F, E>) -> bool { true_of(wanted, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<(Ask, Wanted), Told<F, E>, End<F, E>, EvidenceRun>(out, wanted),
))]
pub fn begin<F, E>(wanted: Wanted) -> Step<F, E> {
    if wanted.at < wanted.floor || !wanted.seated {
        Next::Ask((Ask::Archive, wanted), EvidenceRun { wanted, stage: Stage::Early })
    } else {
        beyond_the_archive(wanted)
    }
}

/// The search once the archive was asked, or need not be asked yet.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        (archive_first(wanted) ==> archive_lacks(wanted.at)) ==> leads::<(Ask, Wanted), Told<F, E>, End<F, E>, EvidenceRun>(out, wanted),
        out matches Next::Ask(_, run) ==> run.rest() <= 3,
))]
fn beyond_the_archive<F, E>(wanted: Wanted) -> Step<F, E> {
    if wanted.at > wanted.head {
        Next::Done(Err(Refusal::NotApplied))
    } else if wanted.memory {
        Next::Ask((Ask::Memory, wanted), EvidenceRun { wanted, stage: Stage::Remembering })
    } else {
        Next::Ask((Ask::Segment, wanted), EvidenceRun { wanted, stage: Stage::Locating })
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<F, E> Plan<(Ask, Wanted), Told<F, E>, End<F, E>> for EvidenceRun {
    fn step(self, answer: Told<F, E>) -> Step<F, E> {
        let wanted = self.wanted;
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Early | Stage::Remembering | Stage::Reading | Stage::Late { .. }, Told::Frame { frame, fits }) =>
                Next::Done(if fits { Ok(Found::Frame(frame)) } else { Err(Refusal::Foreign) }),
            (Stage::Early, Told::Nothing) => beyond_the_archive(wanted),
            (Stage::Remembering, Told::Nothing) =>
                Next::Ask((Ask::Segment, wanted), EvidenceRun { wanted, stage: Stage::Locating }),
            (Stage::Locating, Told::Holds(true)) => Next::Ask((Ask::Read, wanted), EvidenceRun { wanted, stage: Stage::Reading }),
            (Stage::Locating, Told::Holds(false)) | (Stage::Reading, Told::Nothing) =>
                Next::Ask((Ask::Archive, wanted), EvidenceRun { wanted, stage: Stage::Late { looked: true } }),
            (Stage::Locating, Told::Unlooked) =>
                Next::Ask((Ask::Archive, wanted), EvidenceRun { wanted, stage: Stage::Late { looked: false } }),
            (Stage::Late { looked }, Told::Nothing) => Next::Done(if wanted.at <= wanted.inherited {
                Err(Refusal::NotOwn)
            } else if looked {
                Ok(Found::Pending)
            } else {
                Ok(Found::NotArchived)
            }),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
