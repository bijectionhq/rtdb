//! How the uploads of an erase attempt that no root will name are destroyed, without its I/O.
//!
//! An upload holds rows that later erases still have to count. Its claim says so, and it goes last: after the names are closed,
//! after no key opens the upload, and after readers of that key are counted in the leases of the issuer. A claim that goes
//! sooner leaves a copy of an erased person's rows that no receipt waits for. `verification/verus/upload_discard_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// What becomes of an upload when a swap stops partway.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum Fate {
    /// Nobody knows whether a keyring names it, so its claim stays.
    Kept,
    /// A keyring names it and holds it from now on.
    Held,
    /// No keyring names it.
    Discarded,
}

/// `landed`: a swap that landed leads to the upload. `ambiguous`: so does one of unknown outcome.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        ambiguous ==> out is Kept,
        landed && !ambiguous ==> out is Held,
        !landed && !ambiguous ==> out is Discarded,
))]
pub fn fate(landed: bool, ambiguous: bool) -> Fate {
    if ambiguous {
        Fate::Kept
    } else if landed {
        Fate::Held
    } else {
        Fate::Discarded
    }
}

/// One act. `K` is a keyring, `C` a claim and `O` an upload.
pub enum Act<K, C, O> {
    /// Close the names of the uploads, and see that nothing else needs them.
    Reserve,
    /// Record that a reader can still hold a key of the issuer.
    Lease,
    /// Retire a keyring that holds discarded uploads alone, in both regions.
    Retire(K),
    /// Puncture the key of one upload in a keyring that stays.
    Puncture(C),
    /// Record it once more, now that the last key is gone.
    LeaseAgain,
    /// Delete the uploads, and then release their claims.
    Remove(Vec<O>),
}

/// What came of an act. `F` says why one failed.
pub enum Told<O, F> {
    Reserved,
    Leased,
    /// The keyring is retired in both regions. These uploads were sealed under it.
    Retired(Vec<O>),
    /// No key opens the upload in either region.
    Punctured(O),
    /// The upload is not stored, but it still can be, under a keyring that stays. Its claim stays too.
    Missing,
    Removed,
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Mismatch,
    Failed(F),
}

pub enum Stage {
    Reserving,
    Leasing,
    Retiring,
    Puncturing,
    LeasingAgain,
    Removing,
}

/// A discard that waits for the answer to one act.
pub struct DiscardRun<K, C, O> {
    pub stage: Stage,
    /// The keyrings that are left to retire, the last one first.
    pub rings: Vec<K>,
    /// The claims whose uploads are left to puncture, the last one first.
    pub shared: Vec<C>,
    /// The uploads that no key opens.
    pub closed: Vec<O>,
    /// This discard took a key.
    pub took_key: bool,
}

pub type End<F> = Result<(), Unfinished<F>>;
pub type Turn<K, C, O, F> = Next<Act<K, C, O>, DiscardRun<K, C, O>, End<F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the attempt at hand. They have no definition, so whatever is proved holds for every history.

/// The names of all discarded uploads are closed, and nothing else needs one.
pub uninterp spec fn reserved() -> bool;
/// The leases of the issuer say that a reader can hold a key that goes after this.
pub uninterp spec fn leased() -> bool;
/// The leases of the issuer cover every reader of the last key that went.
pub uninterp spec fn leased_after() -> bool;
/// No key opens `upload` in either region, now or later.
pub uninterp spec fn unopened<O>(upload: O) -> bool;
/// The uploads are deleted and their claims released.
pub uninterp spec fn removed() -> bool;

pub open spec fn all_unopened<O>(uploads: Seq<O>) -> bool { forall|i: int| 0 <= i < uploads.len() ==> unopened(#[trigger] uploads[i]) }

pub open spec fn answered<K, C, O, F>(act: Act<K, C, O>, told: Told<O, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Reserve, Told::Reserved) => reserved(),
        (Act::Lease, Told::Leased) => leased(),
        (Act::Retire(_), Told::Retired(uploads)) => all_unopened(uploads@),
        (Act::Puncture(_), Told::Punctured(upload)) => unopened(upload),
        (Act::Puncture(_), Told::Missing) => true,
        (Act::LeaseAgain, Told::Leased) => leased_after(),
        (Act::Remove(_), Told::Removed) => removed(),
        _ => false,
    }
}

impl<K, C, O> DiscardRun<K, C, O> {
    /// What is known whatever the run waits for.
    pub open spec fn sound(self) -> bool { all_unopened(self.closed@) }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act<K, C, O>) -> bool {
        self.sound() && match (self.stage, act) {
            (Stage::Reserving, Act::Reserve) => !self.took_key,
            (Stage::Leasing, Act::Lease) => reserved() && !self.took_key,
            (Stage::Retiring, Act::Retire(_)) => reserved() && leased(),
            (Stage::Puncturing, Act::Puncture(_)) => reserved() && leased(),
            (Stage::LeasingAgain, Act::LeaseAgain) => reserved() && self.rings@.len() == 0 && self.shared@.len() == 0,
            (Stage::Removing, Act::Remove(uploads)) => reserved() && all_unopened(uploads@) && (self.took_key ==> leased_after())
                && self.rings@.len() == 0 && self.shared@.len() == 0,
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        ((self.rings@.len() + self.shared@.len()) as nat, match self.stage {
            Stage::Reserving => 5,
            Stage::Leasing => 4,
            Stage::Retiring => 3,
            Stage::Puncturing => 2,
            Stage::LeasingAgain => 1,
            Stage::Removing => 0,
        })
    }
}

impl<K, C, O, F> Law<Act<K, C, O>, Told<O, F>, End<F>> for DiscardRun<K, C, O> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<K, C, O>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<K, C, O>, answer: Told<O, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<F>) -> bool { end is Ok ==> removed() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// `unsealed` are the uploads that no keyring seals.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        all_unopened(unsealed@) ==> leads::<Act<K, C, O>, Told<O, F>, End<F>, DiscardRun<K, C, O>>(out, ()),
        out matches Next::Ask(act, run) && act is Reserve && run.rings == rings && run.shared == shared && run.closed == unsealed,
))]
pub fn begin<K, C, O, F>(rings: Vec<K>, shared: Vec<C>, unsealed: Vec<O>) -> Turn<K, C, O, F> {
    Next::Ask(Act::Reserve, DiscardRun { stage: Stage::Reserving, rings, shared, closed: unsealed, took_key: false })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<K, C, O> DiscardRun<K, C, O> {
    /// The next key to take. After the last one the uploads go.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            self.sound() && reserved() && leased() ==> leads::<Act<K, C, O>, Told<O, F>, End<F>, DiscardRun<K, C, O>>(out, ()),
            out matches Next::Ask(act, run) && run.took_key == self.took_key
                && (self.rings@.len() + self.shared@.len() > 0 ==> run.rest().0 < self.rest().0)
                && (self.rings@.len() + self.shared@.len() == 0 ==> run.rest().0 == 0 && run.rest().1 <= 1),
    ))]
    fn next_key<F>(self) -> Turn<K, C, O, F> {
        let DiscardRun { stage: _, mut rings, mut shared, closed, took_key } = self;
        if let Some(ring) = rings.pop() {
            return Next::Ask(Act::Retire(ring), DiscardRun { stage: Stage::Retiring, rings, shared, closed, took_key });
        }
        if let Some(claim) = shared.pop() {
            return Next::Ask(Act::Puncture(claim), DiscardRun { stage: Stage::Puncturing, rings, shared, closed, took_key });
        }
        if took_key {
            return Next::Ask(Act::LeaseAgain, DiscardRun { stage: Stage::LeasingAgain, rings, shared, closed, took_key });
        }
        Next::Ask(Act::Remove(closed), DiscardRun { stage: Stage::Removing, rings, shared, closed: Vec::new(), took_key })
    }

    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<K, C, O>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<K, C, O>, Told<O, F>, End<F>, DiscardRun<K, C, O>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()) && (self.took_key ==> run.took_key),
            // Each answer that a key went is remembered, so the leases are written again after the last one.
            (self.stage is Retiring && told is Retired) || (self.stage is Puncturing && told is Punctured) ==>
                (out matches Next::Ask(_, run) && run.took_key),
            told matches Told::Failed(why) ==> out == Next::<Act<K, C, O>, DiscardRun<K, C, O>, End<F>>::Done(Err(Unfinished::Failed(why))),
    ))]
    pub fn on<F>(self, told: Told<O, F>) -> Turn<K, C, O, F> {
        let DiscardRun { stage, rings, shared, mut closed, took_key } = self;
        match (stage, told) {
            // Nothing that is sealed goes, so nobody can hold a key of it.
            (Stage::Reserving, Told::Reserved) => if rings.len() == 0 && shared.len() == 0 {
                Next::Ask(Act::Remove(closed), DiscardRun { stage: Stage::Removing, rings, shared, closed: Vec::new(), took_key })
            } else {
                Next::Ask(Act::Lease, DiscardRun { stage: Stage::Leasing, rings, shared, closed, took_key })
            },
            (Stage::Leasing, Told::Leased) => DiscardRun { stage: Stage::Leasing, rings, shared, closed, took_key }.next_key(),
            (Stage::Retiring, Told::Retired(uploads)) => {
                let mut uploads = uploads;
                closed.append(&mut uploads);
                DiscardRun { stage: Stage::Retiring, rings, shared, closed, took_key: true }.next_key()
            }
            (Stage::Puncturing, Told::Punctured(upload)) => {
                closed.push(upload);
                DiscardRun { stage: Stage::Puncturing, rings, shared, closed, took_key: true }.next_key()
            }
            (Stage::Puncturing, Told::Missing) =>
                DiscardRun { stage: Stage::Puncturing, rings, shared, closed, took_key }.next_key(),
            (Stage::LeasingAgain, Told::Leased) =>
                Next::Ask(Act::Remove(closed), DiscardRun { stage: Stage::Removing, rings, shared, closed: Vec::new(), took_key }),
            (Stage::Removing, Told::Removed) => Next::Done(Ok(())),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (_, _) => Next::Done(Err(Unfinished::Mismatch)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<K, C, O, F> Plan<Act<K, C, O>, Told<O, F>, End<F>> for DiscardRun<K, C, O> {
    fn step(self, answer: Told<O, F>) -> Turn<K, C, O, F> {
        self.on(answer)
    }
}
