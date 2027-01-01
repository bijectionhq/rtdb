//! One attempt to finish the link or the unlink that a parent's manifest names, without its I/O.
//!
//! The manifest decides: every attempt ends by one compare-and-swap over the manifest that it read first, and says how the
//! edit ended only after that swap. An entry that counts a child goes only after the child is spent for good, since the
//! parent's files are kept for the children that its index names. `verification/verus/child_edit_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

use super::membership::Finish;

/// One act of an attempt. `H` is the manifest as it was read.
pub enum Act<H> {
    /// Read the manifest of the parent.
    Read,
    /// Read whether the child may still join the parent by this link.
    Joins,
    /// Write the child into the parent's index.
    Enter,
    /// Read again whether the child may join, now that its entry is written.
    JoinsStill,
    /// Spend the child, unless something is linked to it.
    Spend,
    /// Read whether the parent's index names the child.
    Listed,
    /// Take the child out of the parent's index.
    Unlist,
    /// End the edit in the manifest, over the manifest that was read.
    Store(H, Finish),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, F> {
    /// The manifest names the edit.
    Pending(H),
    /// The manifest names another edit or none.
    Elsewhere,
    Joins(bool),
    Entered,
    /// Whether the child is spent. A refusal stays on the child for every helper of this unlink.
    Spent(bool),
    Listed(bool),
    Unlisted,
    /// Whether the swap went through.
    Stored(bool),
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

/// How a pending edit left the parent's manifest.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finished {
    Applied,
    /// The child no longer allowed it, so the manifest counts what it counted before.
    Withdrawn,
    /// Another helper finished it.
    Elsewhere,
}

pub enum Unfinished<F> {
    /// Somebody else changed the manifest after it was read. The next attempt reads it again.
    Moved,
    /// The answer belongs to another act.
    Unsettled,
    /// The act failed, and the edit may stand as it was or be finished. A repeat reads the manifest and finds out.
    Failed(F),
}

pub enum Stage<H> {
    Reading,
    /// The child is asked before its entry is written.
    Joining(H),
    Entering(H),
    /// The child is asked again. Another helper may have finished the link, and the child may have ended since.
    Rejoining(H),
    Spending(H),
    Listing(H),
    /// The child is spent, and its entries go before the edit ends.
    Unlisting(H, Finish),
    Storing(Finish),
}

/// An attempt that waits for the answer to one act. `link` is whether the edit is a link.
pub struct ChildEditRun<H> {
    pub link: bool,
    pub stage: Stage<H>,
}

pub type End<F> = Result<Finished, Unfinished<F>>;
pub type Turn<H, F> = Next<Act<H>, ChildEditRun<H>, End<F>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the parent and the child at hand. They have no definition, so whatever is proved holds for every history.

/// `read` is the parent's manifest at one moment, and it named the edit.
pub uninterp spec fn pending<H>(read: H) -> bool;
/// The parent's index names the child, or named it until an unlink that came later.
pub uninterp spec fn entered() -> bool;
/// The child could still join the parent after `entered` held.
pub uninterp spec fn joined_after_entry() -> bool;
/// The child never joins the parent again: it is spent, or it was born otherwise.
pub uninterp spec fn gone() -> bool;
/// Something was linked to the child, and the child keeps that answer for every helper of this unlink.
pub uninterp spec fn held() -> bool;
/// After the refusal, the index of the parent named the child, or did not.
pub uninterp spec fn listed(yes: bool) -> bool;
/// The parent's index does not name the child, and the child was gone before.
pub uninterp spec fn unlisted() -> bool;
/// One swap over a manifest that named the edit ended it in this way.
pub uninterp spec fn stored(how: Finish) -> bool;
/// The manifest does not name the edit any more, by the hand of another helper.
pub uninterp spec fn elsewhere() -> bool;

/// What has to be known before the edit may end in this way.
pub open spec fn allowed(how: Finish) -> bool {
    match how {
        Finish::Link => entered() && joined_after_entry(),
        Finish::Withdraw | Finish::Leave => gone() && unlisted(),
        Finish::Keep => held() && listed(true),
        Finish::Uncount => held() && listed(false),
    }
}

/// The ways in which a link ends, and those of an unlink.
pub open spec fn fits(link: bool, how: Finish) -> bool { link == (how is Link || how is Withdraw) }

/// The child is linked as asked, or is off the parent as asked.
pub open spec fn applies(how: Finish) -> bool { how is Link || how is Leave }

pub open spec fn answered<H, F>(act: Act<H>, told: Told<H, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Read, Told::Pending(read)) => pending(read),
        (Act::Read, Told::Elsewhere) => elsewhere(),
        (Act::Joins, Told::Joins(yes)) => !yes ==> gone(),
        (Act::JoinsStill, Told::Joins(yes)) => if yes { joined_after_entry() } else { gone() },
        (Act::Enter, Told::Entered) => entered(),
        (Act::Spend, Told::Spent(yes)) => if yes { gone() } else { held() },
        (Act::Listed, Told::Listed(yes)) => held() ==> listed(yes),
        (Act::Unlist, Told::Unlisted) => gone() ==> unlisted(),
        (Act::Store(_, how), Told::Stored(yes)) => yes ==> stored(how),
        _ => false,
    }
}

pub open spec fn asked<H, F>(act: Act<H>, link: bool, stage: Stage<H>) -> Turn<H, F> {
    Next::Ask(act, ChildEditRun { link, stage })
}

pub open spec fn storing<H, F>(read: H, link: bool, how: Finish) -> Turn<H, F> {
    asked(Act::Store(read, how), link, Stage::Storing(how))
}

impl<H> ChildEditRun<H> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act<H>) -> bool {
        match (self.stage, act) {
            (Stage::Reading, Act::Read) => true,
            (Stage::Joining(read), Act::Joins) => self.link && pending(read),
            (Stage::Entering(read), Act::Enter) => self.link && pending(read),
            (Stage::Rejoining(read), Act::JoinsStill) => self.link && pending(read) && entered(),
            (Stage::Spending(read), Act::Spend) => !self.link && pending(read),
            (Stage::Listing(read), Act::Listed) => !self.link && pending(read) && held(),
            (Stage::Unlisting(read, how), Act::Unlist) =>
                pending(read) && gone() && fits(self.link, how) && (how is Withdraw || how is Leave),
            (Stage::Storing(how), Act::Store(read, stores)) =>
                stores == how && pending(read) && fits(self.link, how) && allowed(how),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reading => 5,
            Stage::Joining(_) => 4,
            Stage::Entering(_) => 3,
            Stage::Rejoining(_) => 2,
            Stage::Spending(_) => 2,
            Stage::Listing(_) => 1,
            Stage::Unlisting(_, _) => 1,
            Stage::Storing(_) => 0,
        })
    }
}

impl<H, F> Law<Act<H>, Told<H, F>, End<F>> for ChildEditRun<H> {
    /// Whether the edit is a link.
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.link }

    open spec fn awaits(&self, request: Act<H>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H>, answer: Told<H, F>) -> bool { answered(request, answer) }

    /// The caller hears how the edit ended only once the manifest says so.
    open spec fn meets(goal: bool, end: End<F>) -> bool {
        match end {
            Ok(Finished::Applied) => exists|how: Finish| #[trigger] stored(how) && fits(goal, how) && applies(how),
            Ok(Finished::Withdrawn) => exists|how: Finish| #[trigger] stored(how) && fits(goal, how) && !applies(how),
            Ok(Finished::Elsewhere) => elsewhere(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Act<H>, Told<H, F>, End<F>, ChildEditRun<H>>(out, link),
        out == asked::<H, F>(Act::Read, link, Stage::Reading),
))]
pub fn begin<H, F>(link: bool) -> Turn<H, F> {
    Next::Ask(Act::Read, ChildEditRun { link, stage: Stage::Reading })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<H> ChildEditRun<H> {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act<H>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H>, Told<H, F>, End<F>, ChildEditRun<H>>(out, self.link),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Reading, Told::Pending(read)) => if self.link {
                    out == asked::<H, F>(Act::Joins, true, Stage::Joining(read))
                } else {
                    out == asked::<H, F>(Act::Spend, false, Stage::Spending(read))
                },
                (Stage::Reading, Told::Elsewhere) => out == Next::<Act<H>, ChildEditRun<H>, End<F>>::Done(Ok(Finished::Elsewhere)),
                (Stage::Joining(read), Told::Joins(true)) => out == asked::<H, F>(Act::Enter, self.link, Stage::Entering(read)),
                (Stage::Entering(read), Told::Entered) => out == asked::<H, F>(Act::JoinsStill, self.link, Stage::Rejoining(read)),
                (Stage::Rejoining(read), Told::Joins(true)) => out == storing::<H, F>(read, self.link, Finish::Link),
                (Stage::Joining(read) | Stage::Rejoining(read), Told::Joins(false)) =>
                    out == asked::<H, F>(Act::Unlist, self.link, Stage::Unlisting(read, Finish::Withdraw)),
                (Stage::Spending(read), Told::Spent(true)) =>
                    out == asked::<H, F>(Act::Unlist, self.link, Stage::Unlisting(read, Finish::Leave)),
                (Stage::Spending(read), Told::Spent(false)) => out == asked::<H, F>(Act::Listed, self.link, Stage::Listing(read)),
                (Stage::Listing(read), Told::Listed(yes)) =>
                    out == storing::<H, F>(read, self.link, if yes { Finish::Keep } else { Finish::Uncount }),
                (Stage::Unlisting(read, how), Told::Unlisted) => out == storing::<H, F>(read, self.link, how),
                (Stage::Storing(how), Told::Stored(true)) => out == Next::<Act<H>, ChildEditRun<H>, End<F>>::Done(
                    Ok(if applies(how) { Finished::Applied } else { Finished::Withdrawn })),
                (Stage::Storing(_), Told::Stored(false)) =>
                    out == Next::<Act<H>, ChildEditRun<H>, End<F>>::Done(Err(Unfinished::Moved)),
                (_, Told::Failed(why)) => out == Next::<Act<H>, ChildEditRun<H>, End<F>>::Done(Err(Unfinished::Failed(why))),
                _ => out == Next::<Act<H>, ChildEditRun<H>, End<F>>::Done(Err(Unfinished::Unsettled)),
            },
    ))]
    pub fn on<F>(self, told: Told<H, F>) -> Turn<H, F> {
        let link = self.link;
        let (act, stage) = match (self.stage, told) {
            (Stage::Reading, Told::Pending(read)) =>
                if link { (Act::Joins, Stage::Joining(read)) } else { (Act::Spend, Stage::Spending(read)) },
            (Stage::Reading, Told::Elsewhere) => return Next::Done(Ok(Finished::Elsewhere)),
            (Stage::Joining(read), Told::Joins(true)) => (Act::Enter, Stage::Entering(read)),
            (Stage::Entering(read), Told::Entered) => (Act::JoinsStill, Stage::Rejoining(read)),
            (Stage::Rejoining(read), Told::Joins(true)) => (Act::Store(read, Finish::Link), Stage::Storing(Finish::Link)),
            (Stage::Joining(read), Told::Joins(false)) => (Act::Unlist, Stage::Unlisting(read, Finish::Withdraw)),
            (Stage::Rejoining(read), Told::Joins(false)) => (Act::Unlist, Stage::Unlisting(read, Finish::Withdraw)),
            (Stage::Spending(read), Told::Spent(true)) => (Act::Unlist, Stage::Unlisting(read, Finish::Leave)),
            (Stage::Spending(read), Told::Spent(false)) => (Act::Listed, Stage::Listing(read)),
            // The entry says whether the child was linked: no other edit of it can be in progress.
            (Stage::Listing(read), Told::Listed(true)) => (Act::Store(read, Finish::Keep), Stage::Storing(Finish::Keep)),
            (Stage::Listing(read), Told::Listed(false)) => (Act::Store(read, Finish::Uncount), Stage::Storing(Finish::Uncount)),
            (Stage::Unlisting(read, how), Told::Unlisted) => (Act::Store(read, how), Stage::Storing(how)),
            (Stage::Storing(how), Told::Stored(true)) => return Next::Done(Ok(match how {
                Finish::Link | Finish::Leave => Finished::Applied,
                Finish::Withdraw | Finish::Keep | Finish::Uncount => Finished::Withdrawn,
            })),
            (Stage::Storing(_), Told::Stored(false)) => return Next::Done(Err(Unfinished::Moved)),
            (_, Told::Failed(why)) => return Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => return Next::Done(Err(Unfinished::Unsettled)),
        };
        Next::Ask(act, ChildEditRun { link, stage })
    }
}

#[cfg(not(verus_keep_ghost))]
impl<H, F> Law<Act<H>, Told<H, F>, End<F>> for ChildEditRun<H> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<H, F> Plan<Act<H>, Told<H, F>, End<F>> for ChildEditRun<H> {
    fn step(self, answer: Told<H, F>) -> Turn<H, F> {
        self.on(answer)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 <==> finished is Applied,
        out.1 <==> finished is Withdrawn,
))]
pub(crate) fn finish_flags(finished: Finished) -> (bool, bool) {
    match finished {
        Finished::Applied => (true, false),
        Finished::Withdrawn => (false, true),
        Finished::Elsewhere => (false, false),
    }
}
