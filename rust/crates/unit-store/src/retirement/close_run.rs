//! When a name is closed for good, without the compare-and-swap that closes it.
//!
//! A close rests on evidence that nothing names the object, all of it read after the register was sampled. A protection that
//! was taken in between leaves the name open, and a later pass reads again. The swap goes over the sampled register alone, so
//! an admission or a send that came since keeps the name open too. A swap that failed or has no answer is told as a failure,
//! never as a closed name. `verification/verus/unit_retirement` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
use rtdb_unit_contract::unit_name::KeyFamily;
use super::{admission::{Admission, Closing, LateSend}, gate::late_send};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, super::{codec::Record, gate::unread}, vstd::prelude::*};

/// What a caller's evidence permits.
#[derive(Clone, Copy)]
pub enum Evidence {
    /// It is about another object or another store.
    Foreign,
    /// Something was read before the sample, or the database isn't shown to have ended.
    Early,
    /// The name may close. A send without an answer can still do so much.
    Enough(LateSend),
}

/// Replace the register that has `tag` by `bytes`.
pub struct Compare<T> {
    pub tag: T,
    pub bytes: Vec<u8>,
}

pub enum Told<E> {
    Replaced,
    /// The register has another tag.
    Changed,
    /// The swap failed, or nothing says what became of it.
    Failed(E),
}

pub enum Refusal<E> {
    Foreign,
    /// The sampled register has no closed form.
    Unencoded,
    Failed(E),
}

/// Whether the name is closed.
pub type End<E> = Result<bool, Refusal<E>>;
pub type Turn<T, E> = Next<Compare<T>, CloseRun, End<E>>;

/// A close that waits for its swap.
pub struct CloseRun;

#[cfg(verus_keep_ghost)]
verus! {

/// The register of the name is closed or settled. No edit leads back from there.
pub uninterp spec fn closed() -> bool;

pub open spec fn sendless(state: Admission) -> bool {
    match state {
        Admission::Open { sends, .. } => sends == 0,
        _ => false,
    }
}

impl<T, E> Law<Compare<T>, Told<E>, End<E>> for CloseRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Compare<T>) -> bool { true }

    open spec fn answers(request: Compare<T>, answer: Told<E>) -> bool { answer is Replaced ==> closed() }

    open spec fn meets(goal: (), end: End<E>) -> bool {
        match end {
            Ok(shut) => shut ==> closed(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { (0, 0) }
}

}

/// Judges what the caller read. `names` says that the evidence is about this object in this store, and `follows` that every
/// reading began after the sample. `ended` is `None` where the caller doesn't claim that the database has ended, and otherwise
/// says whether the evidence shows it. Nothing reads what a late send stores in an ended database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Foreign) == !names,
        (out is Enough) == (names && follows && ended != Some(false)),
        out matches Evidence::Enough(late) ==> (late is Unreadable) == (ended == Some(true) || unread(family)),
))]
pub fn judged(names: bool, follows: bool, ended: Option<bool>, family: KeyFamily) -> Evidence {
    if !names { return Evidence::Foreign; }
    if !follows { return Evidence::Early; }
    match ended {
        Some(false) => Evidence::Early,
        Some(true) => Evidence::Enough(LateSend::Unreadable),
        None => Evidence::Enough(late_send(family)),
    }
}

/// The swap that closes the sampled register, or the end where none is due.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires state.valid(),
    ensures
        (state is Open || closed()) ==> leads::<Compare<T>, Told<E>, End<E>, CloseRun>(out, ()),
        evidence is Foreign ==> (out matches Next::Done(Err(Refusal::Foreign))),
        evidence is Early ==> (out matches Next::Done(Ok(shut)) && !shut),
        out matches Next::Ask(swap, _) ==> {
            &&& swap.tag == tag
            &&& evidence is Enough
            &&& ((evidence matches Evidence::Enough(late) && late is Unreadable) || sendless(state))
            &&& (state matches Admission::Open { target, .. } && swap.bytes@ == Record::Closed(target.raw()).wire())
        },
))]
pub fn begin<T, E>(evidence: Evidence, state: Admission, tag: T) -> Turn<T, E> {
    let late = match evidence {
        Evidence::Foreign => return Next::Done(Err(Refusal::Foreign)),
        Evidence::Early => return Next::Done(Ok(false)),
        Evidence::Enough(late) => late,
    };
    match state.closing(tag, late) {
        Some(Closing::AlreadyClosed) => Next::Done(Ok(true)),
        Some(Closing::Pending) => Next::Done(Ok(false)),
        Some(Closing::Compare(tag, bytes)) => Next::Ask(Compare { tag, bytes }, CloseRun),
        None => Next::Done(Err(Refusal::Unencoded)),
    }
}

#[cfg(not(verus_keep_ghost))]
impl<T, E> Law<Compare<T>, Told<E>, End<E>> for CloseRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, E> Plan<Compare<T>, Told<E>, End<E>> for CloseRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            answer is Changed ==> out == Next::<Compare<T>, CloseRun, End<E>>::Done(Ok(false)),
            answer is Replaced ==> out == Next::<Compare<T>, CloseRun, End<E>>::Done(Ok(true)),
            answer matches Told::Failed(e) ==> out == Next::<Compare<T>, CloseRun, End<E>>::Done(Err(Refusal::Failed(e))),
    ))]
    fn step(self, answer: Told<E>) -> Turn<T, E> {
        Next::Done(match answer {
            Told::Replaced => Ok(true),
            Told::Changed => Ok(false),
            Told::Failed(error) => Err(Refusal::Failed(error)),
        })
    }
}
