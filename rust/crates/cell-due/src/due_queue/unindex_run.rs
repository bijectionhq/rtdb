//! One attempt to take a due item off its subject's index, without its I/O.
//!
//! The subject's index decides whether an item is owed, and its invitation is how a runner finds it. An item that is indexed
//! without an invitation is not fired until it is armed again, and an erase or an expiry waits that long. So the invitation goes
//! only after the index let the item go. Disposal turns this round. Its own work item brings it back, and it then finds the item
//! by the index. It never takes that work item with it (the law `a_disposal_keeps_its_own_work` of `due_kind`).
//! `verification/verus/unindex_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act. `H` is the index as it was read, without the item, and `W` the item.
pub enum Act<H, W> {
    Read,
    /// Take the invitation back while the index still holds the item. For disposal alone.
    Uninvite(H),
    /// Store the index without the item, over the write that was read.
    Store(H),
    /// Take the invitation back.
    Clean(W),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, W, F> {
    /// The index does not hold the item.
    Gone,
    /// The item is another one than the caller judged, or was armed since.
    Rearmed,
    Entry(H),
    Uninvited(H),
    Stored(W),
    /// Somebody else changed the index after it was read.
    Moved,
    Cleaned(W),
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

/// What the caller hears of the item.
pub enum Cleared<W> {
    Gone,
    Rearmed,
    /// This attempt took the item off the index, and its invitation is gone too.
    Removed(W),
}

pub enum Unfinished<F> {
    /// Somebody else changed the index after it was read.
    Moved,
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

pub enum Stage {
    Reading,
    Uninviting,
    /// `clean` if the invitation is gone.
    Storing { clean: bool },
    Cleaning,
}

/// An attempt that waits for the answer to one act.
pub struct UnindexRun {
    /// The database goes, and its disposal comes back for whatever is left of this item.
    pub disposing: bool,
    pub stage: Stage,
}

pub type End<W, F> = Result<Cleared<W>, Unfinished<F>>;
pub type Turn<H, W, F> = Next<Act<H, W>, UnindexRun, End<W, F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the item at hand. They have no definition, so whatever is proved holds for every history.

/// The index does not hold the item.
pub uninterp spec fn absent() -> bool;
/// The index holds the item as somebody armed it after the caller's judgement.
pub uninterp spec fn rearmed() -> bool;
/// `index` is the index without the item, over a reading in which it stood as the caller judged it.
pub uninterp spec fn judged<H>(index: H) -> bool;
/// The invitation of the item is gone.
pub uninterp spec fn uninvited() -> bool;
/// This attempt took `item` off the index.
pub uninterp spec fn unindexed<W>(item: W) -> bool;

pub open spec fn answered<H, W, F>(act: Act<H, W>, told: Told<H, W, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Read, Told::Gone) => absent(),
        (Act::Read, Told::Rearmed) => rearmed(),
        (Act::Read, Told::Entry(index)) => judged(index),
        (Act::Uninvite(before), Told::Uninvited(index)) => index == before && uninvited(),
        (Act::Store(index), Told::Stored(item)) => judged(index) ==> unindexed(item),
        (Act::Store(_), Told::Moved) => true,
        (Act::Clean(before), Told::Cleaned(item)) => item == before && uninvited(),
        _ => false,
    }
}

pub open spec fn asked<H, W, F>(act: Act<H, W>, disposing: bool, stage: Stage) -> Turn<H, W, F> {
    Next::Ask(act, UnindexRun { disposing, stage })
}

pub open spec fn ended<H, W, F>(end: End<W, F>) -> Turn<H, W, F> { Next::Done(end) }

impl UnindexRun {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H, W>(self, act: Act<H, W>) -> bool {
        match (self.stage, act) {
            (Stage::Reading, Act::Read) => true,
            (Stage::Uninviting, Act::Uninvite(index)) => self.disposing && judged(index),
            (Stage::Storing { clean }, Act::Store(index)) => judged(index) && (clean ==> uninvited()),
            (Stage::Cleaning, Act::Clean(item)) => unindexed(item),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reading => 3,
            Stage::Uninviting => 2,
            Stage::Storing { .. } => 1,
            Stage::Cleaning => 0,
        })
    }
}

impl<H, W, F> Law<Act<H, W>, Told<H, W, F>, End<W, F>> for UnindexRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H, W>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H, W>, answer: Told<H, W, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<W, F>) -> bool {
        match end {
            Ok(Cleared::Gone) => absent(),
            Ok(Cleared::Rearmed) => rearmed(),
            Ok(Cleared::Removed(item)) => unindexed(item) && uninvited(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<H, W>, Told<H, W, F>, End<W, F>, UnindexRun>(out, ()),
        out == asked::<H, W, F>(Act::Read, disposing, Stage::Reading),
))]
pub fn begin<H, W, F>(disposing: bool) -> Turn<H, W, F> {
    Next::Ask(Act::Read, UnindexRun { disposing, stage: Stage::Reading })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl UnindexRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<H, W>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H, W>, Told<H, W, F>, End<W, F>, UnindexRun>(out, ()),
            out matches Next::Ask(_, run) ==> run.disposing == self.disposing && fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reading, Told::Gone) => out == ended::<H, W, F>(Ok(Cleared::Gone)),
                (Stage::Reading, Told::Rearmed) => out == ended::<H, W, F>(Ok(Cleared::Rearmed)),
                (Stage::Reading, Told::Entry(index)) => if self.disposing {
                    out == asked::<H, W, F>(Act::Uninvite(index), true, Stage::Uninviting)
                } else {
                    out == asked::<H, W, F>(Act::Store(index), false, Stage::Storing { clean: false })
                },
                (Stage::Uninviting, Told::Uninvited(index)) =>
                    out == asked::<H, W, F>(Act::Store(index), self.disposing, Stage::Storing { clean: true }),
                (Stage::Storing { clean }, Told::Stored(item)) => if clean {
                    out == ended::<H, W, F>(Ok(Cleared::Removed(item)))
                } else {
                    out == asked::<H, W, F>(Act::Clean(item), self.disposing, Stage::Cleaning)
                },
                (Stage::Storing { .. }, Told::Moved) => out == ended::<H, W, F>(Err(Unfinished::Moved)),
                (Stage::Cleaning, Told::Cleaned(item)) => out == ended::<H, W, F>(Ok(Cleared::Removed(item))),
                (_, Told::Failed(why)) => out == ended::<H, W, F>(Err(Unfinished::Failed(why))),
                _ => out == ended::<H, W, F>(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<H, W, F>(self, told: Told<H, W, F>) -> Turn<H, W, F> {
        let disposing = self.disposing;
        match (self.stage, told) {
            (Stage::Reading, Told::Gone) => Next::Done(Ok(Cleared::Gone)),
            (Stage::Reading, Told::Rearmed) => Next::Done(Ok(Cleared::Rearmed)),
            (Stage::Reading, Told::Entry(index)) => if disposing {
                Next::Ask(Act::Uninvite(index), UnindexRun { disposing, stage: Stage::Uninviting })
            } else {
                Next::Ask(Act::Store(index), UnindexRun { disposing, stage: Stage::Storing { clean: false } })
            },
            (Stage::Uninviting, Told::Uninvited(index)) =>
                Next::Ask(Act::Store(index), UnindexRun { disposing, stage: Stage::Storing { clean: true } }),
            (Stage::Storing { clean: true }, Told::Stored(item)) => Next::Done(Ok(Cleared::Removed(item))),
            (Stage::Storing { clean: false }, Told::Stored(item)) =>
                Next::Ask(Act::Clean(item), UnindexRun { disposing, stage: Stage::Cleaning }),
            (Stage::Storing { .. }, Told::Moved) => Next::Done(Err(Unfinished::Moved)),
            (Stage::Cleaning, Told::Cleaned(item)) => Next::Done(Ok(Cleared::Removed(item))),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, W, F> Plan<Act<H, W>, Told<H, W, F>, End<W, F>> for UnindexRun {
    fn step(self, answer: Told<H, W, F>) -> Turn<H, W, F> {
        self.on(answer)
    }
}
