//! One send of the drop of a live log segment, without its I/O.
//!
//! The segment's row in the drop journal decides. The key goes only after that row names this sender, the lease row was open
//! after that, and the keepers' debt is stored: a key that went before the debt leaves bytes at a keeper that nobody asks for
//! again. The caller hears "dropped" only once the row says so. `verification/verus/send_drop_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
use super::retirement::{SegmentExtent, SegmentRetirementState, SegmentRetirementState::*};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act. `R` is the receipt for the roster and `G` proves that the key is gone from both regions.
pub enum Act<G, R> {
    /// Name this sender in the segment's row.
    Admit,
    /// Read whether the database still sends drops at all.
    Open,
    /// Store what the keepers owe.
    Owe,
    /// Destroy the key under the exact receipt for its keeper roster.
    Drop(R),
    /// Settle the row by the proof that the key is gone.
    Settle(G),
    /// Read whether an earlier send destroyed the key, and settle the row if so.
    Reconcile,
    /// Take this sender off the row. It is the only one of its generation.
    Withdraw(u128),
}

/// Why a drop was refused for certain. `F` is any other refusal.
pub enum Refused<F> {
    /// Something still needs the segment.
    Needed,
    NotFound,
    Other(F),
}

/// What came of an act. `F` says why one failed.
pub enum Told<G, F, R> {
    /// The row admits no live drop.
    Barred,
    /// The row settled before.
    Settled,
    /// The row names this sender. `only` is its generation when no other sender can have sent.
    Admitted { only: Option<u128> },
    Open(bool),
    Owed(R),
    Gone(G),
    Refused(Refused<F>),
    Reconciled { settled: bool },
    Withdrawn,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

/// What the caller hears.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Sent {
    /// The key is gone, and the row says so.
    Dropped,
    /// The segment stays for now.
    StillNeeded,
    /// Nothing shows yet whether the key is gone.
    Pending,
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
    /// An unsuccessful follow says nothing about the initial drop refusal.
    RefusedAndFailed { refusal: F, follow: F },
}

pub enum Stage<F> {
    Admitting,
    Opening(Option<u128>),
    Owing(Option<u128>),
    Dropping(Option<u128>),
    Settling,
    /// The drop was refused, and an earlier send can still have destroyed the key.
    Reconciling(Option<u128>, Refused<F>),
    Withdrawing,
}

/// A send that waits for the answer to one act.
pub struct SendDropRun<F> {
    pub stage: Stage<F>,
}

pub type End<F> = Result<Sent, Unfinished<F>>;
pub type Turn<G, F, R> = Next<Act<G, R>, SendDropRun<F>, End<F>>;

/// Only an absent regional acknowledgement permits withdrawal after Needed.
/// A failed settlement leaves the drop in doubt and must surface its error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match settlement {
    None => out == Ok(Told::<G, F, R>::Reconciled { settled: false }),
    Some(Ok(())) => out == Ok(Told::<G, F, R>::Reconciled { settled: true }),
    Some(Err(error)) => out == Err(error),
}))]
pub fn settlement_step<G, F, R>(settlement: Option<Result<(), F>>) -> Result<Told<G, F, R>, F> {
    match settlement {
        None => Ok(Told::Reconciled { settled: false }),
        Some(Ok(())) => Ok(Told::Reconciled { settled: true }),
        Some(Err(error)) => Err(error),
    }
}

/// Only a first sender can withdraw, and only its own generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match state {
        Some(SegmentRetirementState::First(generation)) => out == Told::Admitted { only: Some(generation) },
        Some(SegmentRetirementState::Shared) => out == Told::Admitted { only: None },
        Some(SegmentRetirementState::Settled(_)) => out == Told::Settled,
        _ => out == Told::Barred,
    },
))]
pub fn admission<D, G, F, R>(state: Option<SegmentRetirementState<D>>) -> Told<G, F, R> {
    match state {
        Some(First(generation)) => Told::Admitted { only: Some(generation) },
        Some(Shared) => Told::Admitted { only: None },
        Some(Settled(_)) => Told::Settled,
        None | Some(Pending) | Some(Withdrawn(_)) | Some(Terminal) => Told::Barred,
    }
}

/// Keep an empty genesis available until the key is reconciled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (extent.end < extent.base)))]
pub fn keep_genesis(extent: SegmentExtent) -> bool {
    extent.base > extent.end
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the segment at hand. They have no definition, so whatever is proved holds for every history.

/// The segment's row admits this sender.
pub uninterp spec fn admitted() -> bool;
/// The row admits only this sender, of this generation.
pub uninterp spec fn alone(generation: u128) -> bool;
/// The lease row was open after `admitted` held.
pub uninterp spec fn sends_open() -> bool;
/// Every keeper's debt for the segment is stored.
pub uninterp spec fn owed<R>(receipt: R) -> bool;
/// `gone` proves that the key is gone from both regions.
pub uninterp spec fn proves<G>(gone: G) -> bool;
/// The segment's row is settled.
pub uninterp spec fn settled() -> bool;
/// Nothing was sent, since the row or the lease row bars it.
pub uninterp spec fn barred() -> bool;
/// The drop of this sender was refused: it did nothing and never will.
pub uninterp spec fn refused() -> bool;
/// After the refusal nothing showed that the key is gone.
pub uninterp spec fn unseen() -> bool;

pub open spec fn known(only: Option<u128>) -> bool { only matches Some(generation) ==> alone(generation) }

pub open spec fn answered<G, F, R>(act: Act<G, R>, told: Told<G, F, R>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Admit, Told::Barred) => barred(),
        (Act::Admit, Told::Settled) => settled(),
        (Act::Admit, Told::Admitted { only }) => admitted() && known(only),
        (Act::Open, Told::Open(yes)) => if yes { sends_open() } else { barred() },
        (Act::Owe, Told::Owed(receipt)) => owed(receipt),
        (Act::Drop(_), Told::Gone(gone)) => proves(gone),
        (Act::Drop(_), Told::Refused(_)) => refused(),
        (Act::Settle(gone), Told::Reconciled { settled: yes }) => yes && (proves(gone) ==> settled()),
        (Act::Reconcile, Told::Reconciled { settled: yes }) => if yes { settled() } else { unseen() },
        (Act::Withdraw(_), Told::Withdrawn) => true,
        _ => false,
    }
}

pub open spec fn asked<G, F, R>(act: Act<G, R>, stage: Stage<F>) -> Turn<G, F, R> { Next::Ask(act, SendDropRun { stage }) }

pub open spec fn ended<G, F, R>(sent: Sent) -> Turn<G, F, R> { Next::Done(Ok(sent)) }

impl<F> SendDropRun<F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<G, R>(self, act: Act<G, R>) -> bool {
        match (self.stage, act) {
            (Stage::Admitting, Act::Admit) => true,
            (Stage::Opening(only), Act::Open) => admitted() && known(only),
            (Stage::Owing(only), Act::Owe) => admitted() && known(only) && sends_open(),
            (Stage::Dropping(only), Act::Drop(receipt)) => admitted() && known(only) && sends_open() && owed(receipt),
            (Stage::Settling, Act::Settle(gone)) => proves(gone),
            (Stage::Reconciling(only, _), Act::Reconcile) => known(only) && refused(),
            (Stage::Withdrawing, Act::Withdraw(generation)) => alone(generation) && refused() && unseen(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Admitting => 5,
            Stage::Opening(_) => 4,
            Stage::Owing(_) => 3,
            Stage::Dropping(_) => 2,
            Stage::Reconciling(_, _) => 1,
            Stage::Settling => 0,
            Stage::Withdrawing => 0,
        })
    }
}

impl<G, F, R> Law<Act<G, R>, Told<G, F, R>, End<F>> for SendDropRun<F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<G, R>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<G, R>, answer: Told<G, F, R>) -> bool { answered(request, answer) }

    /// The writer forgets a segment that it hears to be dropped.
    open spec fn meets(goal: (), end: End<F>) -> bool {
        match end {
            Ok(Sent::Dropped) => settled(),
            Ok(Sent::StillNeeded) => barred() || (refused() && unseen()),
            Ok(Sent::Pending) => refused() && unseen(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Act<G, R>, Told<G, F, R>, End<F>, SendDropRun<F>>(out, ()),
        out == asked::<G, F, R>(Act::Admit, Stage::Admitting),
))]
pub fn begin<G, F, R>() -> Turn<G, F, R> {
    Next::Ask(Act::Admit, SendDropRun { stage: Stage::Admitting })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<F> SendDropRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act<G, R>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<G, R>, Told<G, F, R>, End<F>, SendDropRun<F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Admitting, Told::Barred) => out == ended::<G, F, R>(Sent::StillNeeded),
                (Stage::Admitting, Told::Settled) => out == ended::<G, F, R>(Sent::Dropped),
                (Stage::Admitting, Told::Admitted { only }) => out == asked::<G, F, R>(Act::Open, Stage::Opening(only)),
                (Stage::Opening(only), Told::Open(yes)) =>
                    if yes { out == asked::<G, F, R>(Act::Owe, Stage::Owing(only)) } else { out == ended::<G, F, R>(Sent::StillNeeded) },
                (Stage::Owing(only), Told::Owed(receipt)) => out == asked::<G, F, R>(Act::Drop(receipt), Stage::Dropping(only)),
                (Stage::Dropping(_), Told::Gone(gone)) => out == asked::<G, F, R>(Act::Settle(gone), Stage::Settling),
                (Stage::Dropping(only), Told::Refused(why)) =>
                    out == asked::<G, F, R>(Act::Reconcile, Stage::Reconciling(only, why)),
                (Stage::Settling | Stage::Reconciling(_, _), Told::Reconciled { settled: true }) =>
                    out == ended::<G, F, R>(Sent::Dropped),
                (Stage::Reconciling(only, why), Told::Reconciled { settled: false }) => match (why, only) {
                    (Refused::Needed, Some(generation)) =>
                        out == asked::<G, F, R>(Act::Withdraw(generation), Stage::Withdrawing),
                    (Refused::Needed, None) => out == ended::<G, F, R>(Sent::StillNeeded),
                    (Refused::NotFound, _) => out == ended::<G, F, R>(Sent::Pending),
                    (Refused::Other(why), _) =>
                        out == Next::<Act<G, R>, SendDropRun<F>, End<F>>::Done(Err(Unfinished::Failed(why))),
                },
                (Stage::Withdrawing, Told::Withdrawn) => out == ended::<G, F, R>(Sent::StillNeeded),
                (Stage::Reconciling(_, Refused::Other(refusal)), Told::Failed(follow)) =>
                    out == Next::<Act<G, R>, SendDropRun<F>, End<F>>::Done(Err(Unfinished::RefusedAndFailed { refusal, follow })),
                (_, Told::Failed(why)) => out == Next::<Act<G, R>, SendDropRun<F>, End<F>>::Done(Err(Unfinished::Failed(why))),
                _ => out == Next::<Act<G, R>, SendDropRun<F>, End<F>>::Done(Err(Unfinished::Mismatch)),
            },
    ))]
    pub fn on<G, R>(self, told: Told<G, F, R>) -> Turn<G, F, R> {
        match (self.stage, told) {
            (Stage::Admitting, Told::Barred) => Next::Done(Ok(Sent::StillNeeded)),
            (Stage::Admitting, Told::Settled) => Next::Done(Ok(Sent::Dropped)),
            (Stage::Admitting, Told::Admitted { only }) => Next::Ask(Act::Open, SendDropRun { stage: Stage::Opening(only) }),
            (Stage::Opening(only), Told::Open(true)) => Next::Ask(Act::Owe, SendDropRun { stage: Stage::Owing(only) }),
            (Stage::Opening(_), Told::Open(false)) => Next::Done(Ok(Sent::StillNeeded)),
            (Stage::Owing(only), Told::Owed(receipt)) => Next::Ask(Act::Drop(receipt), SendDropRun { stage: Stage::Dropping(only) }),
            (Stage::Dropping(_), Told::Gone(gone)) => Next::Ask(Act::Settle(gone), SendDropRun { stage: Stage::Settling }),
            // A refusal bars this delete. It can't undo what an earlier one did.
            (Stage::Dropping(only), Told::Refused(why)) =>
                Next::Ask(Act::Reconcile, SendDropRun { stage: Stage::Reconciling(only, why) }),
            (Stage::Settling, Told::Reconciled { settled: true }) => Next::Done(Ok(Sent::Dropped)),
            (Stage::Reconciling(_, _), Told::Reconciled { settled: true }) => Next::Done(Ok(Sent::Dropped)),
            (Stage::Reconciling(only, why), Told::Reconciled { settled: false }) => match (why, only) {
                (Refused::Needed, Some(generation)) =>
                    Next::Ask(Act::Withdraw(generation), SendDropRun { stage: Stage::Withdrawing }),
                (Refused::Needed, None) => Next::Done(Ok(Sent::StillNeeded)),
                (Refused::NotFound, _) => Next::Done(Ok(Sent::Pending)),
                (Refused::Other(why), _) => Next::Done(Err(Unfinished::Failed(why))),
            },
            (Stage::Withdrawing, Told::Withdrawn) => Next::Done(Ok(Sent::StillNeeded)),
            (Stage::Reconciling(_, Refused::Other(refusal)), Told::Failed(follow)) =>
                Next::Done(Err(Unfinished::RefusedAndFailed { refusal, follow })),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<G, F, R> Plan<Act<G, R>, Told<G, F, R>, End<F>> for SendDropRun<F> {
    fn step(self, answer: Told<G, F, R>) -> Turn<G, F, R> {
        self.on(answer)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Told, settlement_step};

    #[test]
    fn failed_settlement_is_neither_a_missing_acknowledgement_nor_a_completed_drop() {
        let step = settlement_step::<(), u8, ()>;
        assert!(matches!(step(None), Ok(Told::Reconciled { settled: false })));
        assert!(matches!(step(Some(Ok(()))), Ok(Told::Reconciled { settled: true })));
        assert!(matches!(step(Some(Err(7))), Err(7)));
    }
}
