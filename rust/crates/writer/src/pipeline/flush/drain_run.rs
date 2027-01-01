//! The order in which a writer writes its whole head down, before a park or after its history floor rose.
//!
//! Every row goes into files first, then a root through the head is published, and only then may the log segments below it go.
//! A park judges the head after its last flush, so the root that it names holds all of the head, and it ends only once no erase
//! job of that root is left without an owner. After a raised floor the collection is due before a segment goes, so a run that is
//! dropped in between leaves nothing that nobody collects. A run that is dropped breaks no promise otherwise: what it published is
//! in the log, and the next flush or park goes on from there. `verification/verus/drain_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
use super::root_basis::{ParkCheck, ParkedHead, park_check};
#[cfg(verus_keep_ghost)]
use {super::root_basis::flushed, rtdb_effects::plan::contract::leads, vstd::prelude::*};

/// What the head is written down for.
#[derive(Clone, Copy)]
pub enum Why {
    Park,
    /// A restore can no longer reach what lies below the history floor, and a root has to say so.
    Floor,
}

/// How many flushes a run asks for after the first. A writer that admits nothing needs two, one for an open cut and one for the
/// rows after it. Rows that are still left are refused by the judgement of a park, and by the root itself.
pub const FLUSHES: usize = 16;

pub enum Ask {
    /// Flush whatever waits.
    Flush,
    /// Does a root stand already?
    Look,
    /// Publish the first root.
    Found,
    /// Publish a root of the catalog, if the newest one lacks something of it.
    Catch,
    /// Read what the head holds now.
    Judge,
    /// Publish a root through the head.
    Publish,
    /// Read the root that was published at `at`.
    Confirm { at: u64 },
    /// Make a collection due.
    Arm { at: u64 },
    /// Let the log segments below the root at `at` go.
    Drop { at: u64 },
    Collect { at: u64 },
}

/// `R` is the root that a park names.
pub enum Told<R, E> {
    /// The answer to [`Ask::Found`], [`Ask::Catch`], [`Ask::Arm`], [`Ask::Drop`] and [`Ask::Collect`].
    Done,
    /// Whether a root was published. `false` says that nothing waited.
    Flushed(bool),
    Rooted(bool),
    Judged(ParkedHead),
    Published(u64),
    /// `root` is missing when the newest root is another one. `withheld` says that an erase job of it neither ran nor is armed.
    Confirmed { root: Option<R>, withheld: bool },
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// What `left` names of the head lies in no file. `spent` says that the run may ask for no further flush.
    Unflushed { left: ParkedHead, spent: bool },
    NoRoot,
    /// The files moved past the newest root.
    Moved,
    /// The newest root is not the one that was just published.
    Unapplied,
    /// Nobody would run the erase jobs that the files of the root owe.
    Withheld,
    /// An answer belongs to another step.
    Stray,
}

enum Stage<R> {
    Flushing,
    Looking,
    Rooting { first: bool },
    Judging,
    Publishing,
    Confirming { at: u64 },
    Arming { at: u64 },
    Dropping { at: u64, root: Option<R> },
    Collecting { at: u64 },
}

/// One head on its way into files, waiting for one answer. `spare` more flushes may be asked for.
pub struct DrainRun<R> {
    why: Why,
    spare: usize,
    stage: Stage<R>,
}

/// Where the root was published, and for a park the root itself.
type End<R, E> = Result<(u64, Option<R>), Refusal<E>>;
type Step<R, E> = Next<Ask, DrainRun<R>, End<R, E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the writer and its log. They have no definition, so whatever is proved holds for every history.

/// The head stood so, read after the last flush of the run.
pub uninterp spec fn stood(head: ParkedHead) -> bool;
/// The log holds a root through the head at `at`, and it names a file for every row.
pub uninterp spec fn published(at: u64) -> bool;
/// `root` is the newest root, and the one at `at`.
pub uninterp spec fn names<R>(at: u64, root: R) -> bool;
/// An erase job of the root at `at` neither ran nor is armed.
pub uninterp spec fn unowned(at: u64) -> bool;
/// A collection is due that finds what the root at `at` retired.
pub uninterp spec fn armed(at: u64) -> bool;
/// The segments below the root at `at` are dropped, or stay for a reason that is written down.
pub uninterp spec fn dropped(at: u64) -> bool;

/// All of the head lies in files, and its newest root names them.
pub open spec fn whole(head: ParkedHead) -> bool {
    flushed(head) && (head.root matches Some(root) && root.complete && root.current)
}

pub open spec fn may_park() -> bool { exists|head: ParkedHead| #[trigger] stood(head) && whole(head) }

/// What stands before a segment below the root at `at` goes.
pub open spec fn settled<R>(why: Why, at: u64, root: Option<R>) -> bool {
    published(at) && match why {
        Why::Park => may_park() && !unowned(at) && (root matches Some(root) && names(at, root)),
        Why::Floor => armed(at),
    }
}

pub open spec fn answered<R, E>(ask: Ask, told: Told<R, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Flush, Told::Flushed(_)) => true,
        (Ask::Look, Told::Rooted(_)) => true,
        (Ask::Found, Told::Done) => true,
        (Ask::Catch, Told::Done) => true,
        (Ask::Judge, Told::Judged(head)) => stood(head),
        (Ask::Publish, Told::Published(at)) => published(at),
        (Ask::Confirm { at }, Told::Confirmed { root, withheld }) =>
            withheld == unowned(at) && (root matches Some(root) ==> names(at, root)),
        (Ask::Arm { at }, Told::Done) => armed(at),
        (Ask::Drop { at }, Told::Done) => dropped(at),
        (Ask::Collect { .. }, Told::Done) => true,
        _ => false,
    }
}

impl<R> DrainRun<R> {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Flushing, Ask::Flush) => true,
            (Stage::Looking, Ask::Look) => self.why is Park,
            (Stage::Rooting { first }, Ask::Found) => self.why is Park && first,
            (Stage::Rooting { first }, Ask::Catch) => self.why is Park && !first,
            (Stage::Judging, Ask::Judge) => self.why is Park,
            (Stage::Publishing, Ask::Publish) => self.why is Park ==> may_park(),
            (Stage::Confirming { at }, Ask::Confirm { at: place }) => place == at && self.why is Park && may_park() && published(at),
            (Stage::Arming { at }, Ask::Arm { at: place }) => place == at && self.why is Floor && published(at),
            (Stage::Dropping { at, root }, Ask::Drop { at: place }) => place == at && settled(self.why, at, root),
            (Stage::Collecting { at }, Ask::Collect { at: place }) =>
                place == at && self.why is Floor && settled::<R>(self.why, at, None) && dropped(at),
            _ => false,
        }
    }

    pub closed spec fn aim(self) -> Why { self.why }

    pub closed spec fn rest(self) -> (nat, nat) {
        (self.spare as nat, match self.stage {
            Stage::Flushing => 8,
            Stage::Looking => 7,
            Stage::Rooting { .. } => 6,
            Stage::Judging => 5,
            Stage::Publishing => 4,
            Stage::Confirming { .. } => 3,
            Stage::Arming { .. } => 3,
            Stage::Dropping { .. } => 2,
            Stage::Collecting { .. } => 1,
        })
    }
}

impl<R, E> Law<Ask, Told<R, E>, End<R, E>> for DrainRun<R> {
    type Goal = Why;

    open spec fn goal(&self) -> Why { self.aim() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<R, E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: Why, end: End<R, E>) -> bool {
        match end {
            Ok((at, root)) => settled(goal, at, root) && dropped(at),
            Err(Refusal::Unflushed { left, .. }) => stood(left) && !flushed(left),
            Err(refusal) => !(refusal is Stray),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// No segment goes before a root that holds the whole head is in the log. A park has judged the head by then, and the erase jobs
/// of the root have an owner.
pub proof fn a_segment_goes_only_below_a_published_root<R>(run: DrainRun<R>, at: u64)
    requires run.asks(Ask::Drop { at }),
    ensures
        published(at),
        run.aim() is Park ==> may_park() && !unowned(at),
        run.aim() is Floor ==> armed(at),
{
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<R, E>, End<R, E>, DrainRun<R>>(out, why),
))]
pub fn begin<R, E>(why: Why) -> Step<R, E> { Next::Ask(Ask::Flush, DrainRun { why, spare: FLUSHES, stage: Stage::Flushing }) }

#[cfg(not(verus_keep_ghost))]
impl<R, E> Law<Ask, Told<R, E>, End<R, E>> for DrainRun<R> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, E> Plan<Ask, Told<R, E>, End<R, E>> for DrainRun<R> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask, DrainRun<R>, End<R, E>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<R, E>) -> Step<R, E> {
        let DrainRun { why, spare, stage } = self;
        match (stage, answer) {
            (Stage::Flushing, Told::Flushed(more)) => if more && spare > 0 {
                Next::Ask(Ask::Flush, DrainRun { why, spare: spare - 1, stage: Stage::Flushing })
            } else {
                match why {
                    Why::Park => Next::Ask(Ask::Look, DrainRun { why, spare, stage: Stage::Looking }),
                    Why::Floor => Next::Ask(Ask::Publish, DrainRun { why, spare, stage: Stage::Publishing }),
                }
            },
            (Stage::Looking, Told::Rooted(true)) => Next::Ask(Ask::Catch, DrainRun { why, spare, stage: Stage::Rooting { first: false } }),
            (Stage::Looking, Told::Rooted(false)) => Next::Ask(Ask::Found, DrainRun { why, spare, stage: Stage::Rooting { first: true } }),
            (Stage::Rooting { .. }, Told::Done) => Next::Ask(Ask::Judge, DrainRun { why, spare, stage: Stage::Judging }),
            (Stage::Judging, Told::Judged(head)) => match park_check(head) {
                ParkCheck::Stands => Next::Ask(Ask::Publish, DrainRun { why, spare, stage: Stage::Publishing }),
                ParkCheck::Unflushed => Next::Done(Err(Refusal::Unflushed { left: head, spent: spare == 0 })),
                ParkCheck::NoRoot => Next::Done(Err(Refusal::NoRoot)),
                ParkCheck::Moved => Next::Done(Err(Refusal::Moved)),
            },
            (Stage::Publishing, Told::Published(at)) => match why {
                Why::Park => Next::Ask(Ask::Confirm { at }, DrainRun { why, spare, stage: Stage::Confirming { at } }),
                Why::Floor => Next::Ask(Ask::Arm { at }, DrainRun { why, spare, stage: Stage::Arming { at } }),
            },
            (Stage::Confirming { .. }, Told::Confirmed { root: None, .. }) => Next::Done(Err(Refusal::Unapplied)),
            (Stage::Confirming { .. }, Told::Confirmed { root: Some(_), withheld: true }) => Next::Done(Err(Refusal::Withheld)),
            (Stage::Confirming { at }, Told::Confirmed { root: Some(root), withheld: false }) =>
                Next::Ask(Ask::Drop { at }, DrainRun { why, spare, stage: Stage::Dropping { at, root: Some(root) } }),
            (Stage::Arming { at }, Told::Done) =>
                Next::Ask(Ask::Drop { at }, DrainRun { why, spare, stage: Stage::Dropping { at, root: None } }),
            (Stage::Dropping { at, root }, Told::Done) => match why {
                Why::Park => Next::Done(Ok((at, root))),
                Why::Floor => Next::Ask(Ask::Collect { at }, DrainRun { why, spare, stage: Stage::Collecting { at } }),
            },
            (Stage::Collecting { at }, Told::Done) => Next::Done(Ok((at, None))),
            (_, Told::Failed(error)) => Next::Done(Err(Refusal::Failed(error))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}

/// The steps that write the head down.
pub(super) enum DrainWrite {
    Flush,
    Found,
    Catch,
    Publish,
}

/// The steps that only read.
pub(super) enum DrainRead {
    Look,
    Judge,
    Confirm { at: u64 },
}

/// The steps that let go of what the root covers.
pub(super) enum DrainRelease {
    Arm,
    Drop,
    Collect,
}

pub(super) enum DrainWork {
    Write(DrainWrite),
    Read(DrainRead),
    Release(DrainRelease),
}

/// Who carries a step of the run out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match ask {
        Ask::Flush => DrainWork::Write(DrainWrite::Flush),
        Ask::Found => DrainWork::Write(DrainWrite::Found),
        Ask::Catch => DrainWork::Write(DrainWrite::Catch),
        Ask::Publish => DrainWork::Write(DrainWrite::Publish),
        Ask::Look => DrainWork::Read(DrainRead::Look),
        Ask::Judge => DrainWork::Read(DrainRead::Judge),
        Ask::Confirm { at } => DrainWork::Read(DrainRead::Confirm { at }),
        Ask::Arm { .. } => DrainWork::Release(DrainRelease::Arm),
        Ask::Drop { .. } => DrainWork::Release(DrainRelease::Drop),
        Ask::Collect { .. } => DrainWork::Release(DrainRelease::Collect),
    },
))]
pub(super) fn drain_work(ask: Ask) -> DrainWork {
    use DrainWork as Work;

    match ask {
        Ask::Flush => Work::Write(DrainWrite::Flush),
        Ask::Found => Work::Write(DrainWrite::Found),
        Ask::Catch => Work::Write(DrainWrite::Catch),
        Ask::Publish => Work::Write(DrainWrite::Publish),
        Ask::Look => Work::Read(DrainRead::Look),
        Ask::Judge => Work::Read(DrainRead::Judge),
        Ask::Confirm { at } => Work::Read(DrainRead::Confirm { at }),
        Ask::Arm { .. } => Work::Release(DrainRelease::Arm),
        Ask::Drop { .. } => Work::Release(DrainRelease::Drop),
        Ask::Collect { .. } => Work::Release(DrainRelease::Collect),
    }
}

#[cfg(test)]
mod tests {
    use super::{*, super::root_basis::NewestImage};

    /// The names of what a run asked for, with a head that flushes `flushes` times, and how it ended.
    fn run(why: Why, mut flushes: usize, rooted: bool, head: ParkedHead, withheld: bool) -> (String, End<u8, ()>) {
        let mut asked = String::new();
        let mut next = begin(why);
        loop {
            let (ask, plan) = match next {
                Next::Done(end) => return (asked, end),
                Next::Ask(ask, plan) => (ask, plan),
            };
            let (name, told) = match ask {
                Ask::Flush => {
                    let more = flushes > 0;
                    flushes = flushes.saturating_sub(1);
                    ('f', Told::Flushed(more))
                }
                Ask::Look => ('l', Told::Rooted(rooted)),
                Ask::Found => ('1', Told::Done),
                Ask::Catch => ('c', Told::Done),
                Ask::Judge => ('j', Told::Judged(head)),
                Ask::Publish => ('p', Told::Published(9)),
                Ask::Confirm { .. } => ('?', Told::Confirmed { root: Some(7), withheld }),
                Ask::Arm { .. } => ('a', Told::Done),
                Ask::Drop { .. } => ('d', Told::Done),
                Ask::Collect { .. } => ('g', Told::Done),
            };
            asked.push(name);
            next = plan.step(told);
        }
    }

    #[test]
    fn a_head_is_written_down_before_its_log_goes() {
        let whole = ParkedHead {
            rows_wait: false, times_wait: false, cutting: false, root: Some(NewestImage { complete: true, current: true }),
        };
        let (asked, end) = run(Why::Park, 2, true, whole, false);
        assert!(asked == "ffflcjp?d" && matches!(end, Ok((9, Some(7)))));
        assert_eq!(run(Why::Park, 0, false, whole, false).0, "fl1jp?d");
        let (asked, end) = run(Why::Floor, 1, true, whole, false);
        assert!(asked == "ffpadg" && matches!(end, Ok((9, None))));

        let (asked, end) = run(Why::Park, 0, true, whole, true);
        assert!(asked == "flcjp?" && matches!(end, Err(Refusal::Withheld)), "the segments stay");
        let (asked, end) = run(Why::Park, usize::MAX, true, ParkedHead { rows_wait: true, ..whole }, false);
        assert!(asked.ends_with("flcj") && asked.len() == FLUSHES + 4);
        assert!(matches!(end, Err(Refusal::Unflushed { left: ParkedHead { rows_wait: true, .. }, spent: true })));
        let (_, end) = run(Why::Park, 0, true, ParkedHead { cutting: true, ..whole }, false);
        assert!(matches!(end, Err(Refusal::Unflushed { left: ParkedHead { cutting: true, .. }, spent: false })));
    }
}
