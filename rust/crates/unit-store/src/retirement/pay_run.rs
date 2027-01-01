//! The order in which a closed name is paid for: its object is destroyed, and only then does the register say so.
//!
//! The copy in the recovery bucket goes first, because a restore puts the object back from it. The provider erases the object
//! next. Its register is settled only after a read from the provider has shown that nothing lies under the name. An object that
//! is held, a refusal and a lost answer all leave the register closed, so a later pass pays again. A name that is settled
//! already is only looked at, and erased again where something lies there: a send that outlived the close can store its bytes
//! at any time. A run that is dropped leaves the register closed. `verification/verus/unit_retirement` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
use super::admission::{Payment, RecoveryTarget};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

pub enum Ask<'a, T> {
    /// Destroy the copy in this recovery bucket.
    Copy(&'a str),
    /// Destroy the object at the provider.
    Erase,
    /// Read from the provider whether something lies under a settled name.
    Look,
    /// Read the same after this run's erase.
    Prove,
    /// Replace the register that has this tag by a settled one.
    Settle(&'a T),
}

pub enum Told<E> {
    /// The act was carried out.
    Done,
    /// The provider answered that it has no such object.
    Missing,
    Present,
    /// The register has another tag.
    Changed,
    /// The step failed, the object is held, or nothing says what became of the step.
    Failed(E),
}

pub enum Refusal<E> {
    /// The name has no register.
    Unrecorded,
    /// Nobody closed the name.
    NotClosed,
    /// The register names a bucket that can't hold a copy of this object.
    NoCopy,
    /// An object lies under the name after the erase.
    Remains,
    /// Another payer changed the register.
    Changed,
    Failed(E),
    /// An answer belongs to another request.
    Stray,
}

pub type End<E> = Result<(), Refusal<E>>;
pub type Turn<'a, T, E> = Next<Ask<'a, T>, PayRun<'a, T>, End<E>>;

pub enum Stage {
    Looking,
    Copying,
    Erasing,
    Proving,
    Settling,
}

/// The payment for one name, waiting for one answer.
pub struct PayRun<'a, T> {
    pub stage: Stage,
    pub payment: &'a Payment<T>,
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the name at hand. They have no definition, so whatever is proved holds for every history.

/// The bucket has no copy of the object, and a registered transfer can't store one any more.
pub uninterp spec fn copy_gone(bucket: Seq<char>) -> bool;
/// The provider carried out an erase of the object for this run.
pub uninterp spec fn erased() -> bool;
/// The provider had no object under the settled name.
pub uninterp spec fn missing() -> bool;
/// The provider had no object under the name after the erase.
pub uninterp spec fn absent() -> bool;
/// The register that had this tag is settled.
pub uninterp spec fn settled<T>(tag: T) -> bool;

/// No recovery bucket can give the object back.
pub open spec fn no_copy(target: RecoveryTarget) -> bool {
    match target {
        RecoveryTarget::Local => true,
        RecoveryTarget::Bucket(name) => copy_gone(name@),
    }
}

/// Whatever the register names as holding a copy is empty.
pub open spec fn copies_gone<T>(payment: Payment<T>) -> bool {
    match payment {
        Payment::Erase(target, _) => no_copy(target),
        _ => true,
    }
}

pub open spec fn answered<T, E>(ask: Ask<'_, T>, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Copy(bucket), Told::Done) => copy_gone(bucket@),
        (Ask::Erase, Told::Done) => erased(),
        (Ask::Look, Told::Missing) => missing(),
        (Ask::Prove, Told::Missing) => absent(),
        (Ask::Look | Ask::Prove, Told::Present) => true,
        (Ask::Settle(tag), Told::Done) => settled(*tag),
        (Ask::Settle(_), Told::Changed) => true,
        _ => false,
    }
}

/// What it takes to tell a caller that the name was paid for.
pub open spec fn paid<T>(payment: Payment<T>) -> bool {
    match payment {
        Payment::Skip => true,
        Payment::Verify => missing() || (erased() && absent()),
        Payment::Erase(target, tag) => no_copy(target) && erased() && absent() && settled(tag),
        Payment::Missing | Payment::Held => false,
    }
}

impl<'a, T> PayRun<'a, T> {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub open spec fn asks(self, ask: Ask<'a, T>) -> bool {
        match (self.stage, ask) {
            (Stage::Looking, Ask::Look) => self.payment is Verify,
            (Stage::Copying, Ask::Copy(bucket)) => match *self.payment {
                Payment::Erase(RecoveryTarget::Bucket(name), _) => name@ == bucket@,
                _ => false,
            },
            (Stage::Erasing, Ask::Erase) => (self.payment is Verify || self.payment is Erase) && copies_gone(*self.payment),
            (Stage::Proving, Ask::Prove) =>
                (self.payment is Verify || self.payment is Erase) && copies_gone(*self.payment) && erased(),
            (Stage::Settling, Ask::Settle(tag)) => match *self.payment {
                Payment::Erase(target, token) => token == *tag && no_copy(target) && erased() && absent(),
                _ => false,
            },
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Looking | Stage::Copying => 4,
            Stage::Erasing => 3,
            Stage::Proving => 2,
            Stage::Settling => 1,
        })
    }
}

impl<'a, T, E> Law<Ask<'a, T>, Told<E>, End<E>> for PayRun<'a, T> {
    type Goal = Payment<T>;

    open spec fn goal(&self) -> Payment<T> { *self.payment }

    open spec fn awaits(&self, request: Ask<'a, T>) -> bool { self.asks(request) }

    open spec fn answers(request: Ask<'a, T>, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: Payment<T>, end: End<E>) -> bool { end is Ok ==> paid(goal) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// The first act of `payment`. `ships` says whether objects of this family are copied to a recovery bucket.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Ask<'a, T>, Told<E>, End<E>, PayRun<'a, T>>(out, *payment),
        match *payment {
            Payment::Missing => out matches Next::Done(Err(Refusal::Unrecorded)),
            Payment::Held => out matches Next::Done(Err(Refusal::NotClosed)),
            Payment::Skip => out matches Next::Done(Ok(_)),
            Payment::Verify => out matches Next::Ask(Ask::Look, _),
            Payment::Erase(RecoveryTarget::Local, _) => out matches Next::Ask(Ask::Erase, _),
            Payment::Erase(RecoveryTarget::Bucket(name), _) => if ships && name@.len() > 0 {
                out matches Next::Ask(Ask::Copy(_), _)
            } else {
                out matches Next::Done(Err(Refusal::NoCopy))
            },
        },
))]
pub fn begin<'a, T, E>(payment: &'a Payment<T>, ships: bool) -> Turn<'a, T, E> {
    match payment {
        Payment::Missing => Next::Done(Err(Refusal::Unrecorded)),
        Payment::Held => Next::Done(Err(Refusal::NotClosed)),
        Payment::Skip => Next::Done(Ok(())),
        Payment::Verify => Next::Ask(Ask::Look, PayRun { stage: Stage::Looking, payment }),
        Payment::Erase(RecoveryTarget::Local, _) => Next::Ask(Ask::Erase, PayRun { stage: Stage::Erasing, payment }),
        Payment::Erase(RecoveryTarget::Bucket(name), _) => {
            let bucket = name.as_str();
            if !ships || bucket.is_empty() { return Next::Done(Err(Refusal::NoCopy)); }
            Next::Ask(Ask::Copy(bucket), PayRun { stage: Stage::Copying, payment })
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<'a, T, E> Law<Ask<'a, T>, Told<E>, End<E>> for PayRun<'a, T> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a, T, E> Plan<Ask<'a, T>, Told<E>, End<E>> for PayRun<'a, T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.stage is Proving && answer is Present ==> (out matches Next::Done(Err(reason)) && reason is Remains),
            self.stage is Settling && answer is Changed ==> out matches Next::Done(Err(Refusal::Changed)),
    ))]
    fn step(self, answer: Told<E>) -> Turn<'a, T, E> {
        let payment = self.payment;
        match (self.stage, answer) {
            (Stage::Looking, Told::Missing) => Next::Done(Ok(())),
            // Also where the look failed: an erase of nothing does no harm, and a read decides after it.
            (Stage::Looking, Told::Present | Told::Failed(_)) | (Stage::Copying, Told::Done) =>
                Next::Ask(Ask::Erase, PayRun { stage: Stage::Erasing, payment }),
            (Stage::Erasing, Told::Done) => Next::Ask(Ask::Prove, PayRun { stage: Stage::Proving, payment }),
            (Stage::Proving, Told::Missing) => match payment {
                Payment::Erase(_, tag) => Next::Ask(Ask::Settle(tag), PayRun { stage: Stage::Settling, payment }),
                _ => Next::Done(Ok(())),
            },
            (Stage::Proving, Told::Present) => Next::Done(Err(Refusal::Remains)),
            (Stage::Settling, Told::Done) => Next::Done(Ok(())),
            (Stage::Settling, Told::Changed) => Next::Done(Err(Refusal::Changed)),
            (_, Told::Failed(error)) => Next::Done(Err(Refusal::Failed(error))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}

pub enum StorageFault { Unrecorded, NoCopy, Changed }
pub enum Outstanding { NotClosed, Remains, Stray }

/// Which failures have a storage diagnosis, which leave an obligation, and which pass through unchanged.
pub enum Report<E> {
    Storage(StorageFault),
    Held(Outstanding),
    Failed(E),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures refusal is Unrecorded ==> out == Report::Storage(StorageFault::Unrecorded),
        refusal is NoCopy ==> out == Report::Storage(StorageFault::NoCopy),
        refusal is Changed ==> out == Report::Storage(StorageFault::Changed),
        refusal is NotClosed ==> out == Report::Held(Outstanding::NotClosed),
        refusal is Remains ==> out == Report::Held(Outstanding::Remains),
        refusal is Stray ==> out == Report::Held(Outstanding::Stray),
        refusal matches Refusal::Failed(e) ==> out == Report::Failed(e),
))]
pub(crate) fn report<E>(refusal: Refusal<E>) -> Report<E> {
    match refusal {
        Refusal::Unrecorded => Report::Storage(StorageFault::Unrecorded),
        Refusal::NoCopy => Report::Storage(StorageFault::NoCopy),
        Refusal::Changed => Report::Storage(StorageFault::Changed),
        Refusal::NotClosed => Report::Held(Outstanding::NotClosed),
        Refusal::Remains => Report::Held(Outstanding::Remains),
        Refusal::Stray => Report::Held(Outstanding::Stray),
        Refusal::Failed(error) => Report::Failed(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if conflict { Told::Changed } else { Told::Done },
))]
pub(crate) fn settlement<E>(conflict: bool) -> Told<E> {
    if conflict { Told::Changed } else { Told::Done }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if missing { Told::Missing } else { Told::Present },
))]
pub(crate) fn observation<E>(missing: bool) -> Told<E> {
    if missing { Told::Missing } else { Told::Present }
}
