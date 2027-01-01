//! When a generation of a database's series is minted, and when the whole series is destroyed, without the calls.
//!
//! The generations are numbered from 1 without a gap, so a walk over the numbers meets every one, and the first absent
//! number ends it. Generation 1 ends the series: its tombstone comes before the walk, and a mint succeeds only while
//! generation 1 is live after the new key was made (Lean `RTDB.Erase.Keys.no_returned_generation_outlives_its_series`).
//! `verification/verus/series_runs` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

use crate::key_state::RegionalKey;

#[derive(Clone, Copy)]
pub enum Ask {
    /// Where does this generation stand in the two regions?
    Look(u64),
    /// Make this generation in both regions.
    Make(u64),
    /// Where does generation 1 stand, now that the new one is made?
    Still,
    /// Destroy this generation in both regions.
    End(u64),
}

/// Only a destruction call carries the retirement capability.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Call<R> {
    Read(u64),
    Create(u64),
    Destroy(u64, R),
    Stray,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: series_runs = RTDB.Erase.Keys.permitsChange
pub open spec fn permits_change(ending: bool, retiring: bool) -> bool {
    ending == retiring
}

// lean-link: series_runs = RTDB.Erase.Keys.ownsSeries
pub open spec fn owns_series(service: bool, series: bool) -> bool {
    service && series
}
}

/// A post-mint probe always checks the first slot, even when the new generation is the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ask matches Ask::Look(g) ==> out == Call::Read(g),
    ask is Still ==> out == Call::Read(1),
    out is Create <==> ask is Make && permits_change(false, retirement is Some),
    out is Destroy <==> ask is End && permits_change(true, retirement is Some),
    out matches Call::Create(g) ==> ask == Ask::Make(g),
    out matches Call::Destroy(g, grant) ==> ask == Ask::End(g) && retirement == Some(grant),
    out is Stray <==> (ask is Make && retirement is Some) || (ask is End && retirement is None),
))]
pub fn dispatch<R>(ask: Ask, retirement: Option<R>) -> Call<R> {
    match (ask, retirement) {
        (Ask::Look(generation), _) => Call::Read(generation),
        (Ask::Still, _) => Call::Read(1),
        (Ask::Make(generation), None) => Call::Create(generation),
        (Ask::End(generation), Some(grant)) => Call::Destroy(generation, grant),
        (Ask::Make(_), Some(_)) | (Ask::End(_), None) => Call::Stray,
    }
}

pub enum Told<E> {
    Stands(RegionalKey),
    Done,
    Failed(E),
}

#[cfg(verus_keep_ghost)]
verus! {

// The facts about a series. They have no definition, so whatever is proved holds for every history.

/// The generation was read and stood so.
pub uninterp spec fn stood(generation: u64, state: RegionalKey) -> bool;
/// Both regions held the generation.
pub uninterp spec fn made(generation: u64) -> bool;
/// Generation 1 was live after the new generation was made.
pub uninterp spec fn open_after() -> bool;
/// Both regions hold the tombstone of the generation.
pub uninterp spec fn ended(generation: u64) -> bool;
/// The destruction of the generation was tried.
pub uninterp spec fn tried(generation: u64) -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (Ask::End(generation), Told::Failed(_)) => tried(generation),
        (_, Told::Failed(_)) => true,
        (Ask::Look(generation), Told::Stands(state)) =>
            stood(generation, state) && (state is Destroyed ==> ended(generation)),
        (Ask::Make(generation), Told::Done) => made(generation),
        (Ask::Still, Told::Stands(state)) => state is Live <==> open_after(),
        (Ask::End(generation), Told::Done) => ended(generation),
        _ => false,
    }
}

}

pub enum MintRefusal<E> {
    Failed(E),
    /// The generation before it does not exist, or there is no such number.
    Gap,
    /// The series is destroyed.
    Destroyed,
    /// An answer belongs to another step.
    Stray,
}

#[derive(Clone, Copy)]
enum Minting {
    Before,
    Make,
    Still,
}

/// The mint of `generation`, waiting for the answer of one step.
pub struct MintRun {
    generation: u64,
    at: Minting,
}

type MintEnd<E> = Result<(), MintRefusal<E>>;
type MintStep<E> = Next<Ask, MintRun, MintEnd<E>>;

#[cfg(verus_keep_ghost)]
verus! {

impl MintRun {
    pub closed spec fn number(self) -> u64 { self.generation }

    pub closed spec fn asks(self, ask: Ask) -> bool {
        &&& self.generation > 0
        &&& self.generation > 1 && !(self.at is Before) ==> stood((self.generation - 1) as u64, RegionalKey::Live)
        &&& match self.at {
            Minting::Before => self.generation > 1 && ask == Ask::Look((self.generation - 1) as u64),
            Minting::Make => ask == Ask::Make(self.generation),
            Minting::Still => self.generation > 1 && ask is Still && made(self.generation),
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.at { Minting::Before => 2, Minting::Make => 1, Minting::Still => 0 }
    }
}

/// A mint succeeds with the key in both regions, no gap before it, and a series that was open after the key was made.
pub open spec fn minted<E>(generation: u64, end: MintEnd<E>) -> bool {
    match end {
        Ok(()) => {
            &&& generation > 0 && made(generation)
            &&& generation > 1 ==> stood((generation - 1) as u64, RegionalKey::Live) && open_after()
        }
        Err(MintRefusal::Gap) => generation == 0 || stood((generation - 1) as u64, RegionalKey::Absent),
        Err(MintRefusal::Destroyed) => generation > 1 && (!open_after()
            || stood((generation - 1) as u64, RegionalKey::Destroying)
            || stood((generation - 1) as u64, RegionalKey::Destroyed)),
        Err(MintRefusal::Stray) => false,
        Err(MintRefusal::Failed(_)) => true,
    }
}

impl<E> Law<Ask, Told<E>, MintEnd<E>> for MintRun {
    type Goal = u64;

    open spec fn goal(&self) -> u64 { self.number() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(generation: u64, end: MintEnd<E>) -> bool { minted(generation, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// The first generation has nothing before it. Its slot refuses its own creation once the series is destroyed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, MintEnd<E>, MintRun>(out, generation),
))]
pub fn mint<E>(generation: u64) -> MintStep<E> {
    if generation == 0 { return Next::Done(Err(MintRefusal::Gap)); }
    if generation == 1 { return Next::Ask(Ask::Make(1), MintRun { generation, at: Minting::Make }); }
    Next::Ask(Ask::Look(generation - 1), MintRun { generation, at: Minting::Before })
}

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, MintEnd<E>> for MintRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, MintEnd<E>> for MintRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(why) ==> out == Next::<Ask, MintRun, MintEnd<E>>::Done(Err(MintRefusal::Failed(why))),
    ))]
    fn step(self, answer: Told<E>) -> MintStep<E> {
        let MintRun { generation, at } = self;
        match (at, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(MintRefusal::Failed(why))),
            (Minting::Before, Told::Stands(RegionalKey::Live)) =>
                Next::Ask(Ask::Make(generation), MintRun { generation, at: Minting::Make }),
            (Minting::Before, Told::Stands(RegionalKey::Absent)) => Next::Done(Err(MintRefusal::Gap)),
            // Only the end of the series destroys a generation.
            (Minting::Before, Told::Stands(RegionalKey::Destroying | RegionalKey::Destroyed)) =>
                Next::Done(Err(MintRefusal::Destroyed)),
            (Minting::Make, Told::Done) => {
                if generation == 1 { return Next::Done(Ok(())); }
                Next::Ask(Ask::Still, MintRun { generation, at: Minting::Still })
            }
            (Minting::Still, Told::Stands(RegionalKey::Live)) => Next::Done(Ok(())),
            (Minting::Still, Told::Stands(_)) => Next::Done(Err(MintRefusal::Destroyed)),
            _ => Next::Done(Err(MintRefusal::Stray)),
        }
    }
}

pub enum EndRefusal<E> {
    Failed(E),
    /// The grant condemns another series, or the capability belongs to another key service.
    Grant,
    /// Every number is taken.
    Overflow,
    /// An answer belongs to another step.
    Stray,
}

#[derive(Clone, Copy)]
enum Ending {
    /// Generation 1 is read, so that its tombstone comes before the walk.
    First,
    FirstEnd,
    /// The walk reads a generation.
    Walk,
    WalkEnd,
}

/// The destruction of a series. Every generation below `at` is destroyed.
pub struct SeriesEndRun {
    at: u64,
    step: Ending,
}

type SeriesEnd<E> = Result<u64, EndRefusal<E>>;
type SeriesStep<E> = Next<Ask, SeriesEndRun, SeriesEnd<E>>;

#[cfg(verus_keep_ghost)]
verus! {

/// Every generation from 1 to before `at` is destroyed.
pub open spec fn ended_below(at: u64) -> bool { forall|generation: u64| 1 <= generation < at ==> #[trigger] ended(generation) }

impl SeriesEndRun {
    pub closed spec fn asks(self, ask: Ask) -> bool {
        &&& self.at >= 1 && ended_below(self.at)
        &&& match self.step {
            Ending::First => self.at == 1 && ask == Ask::Look(1),
            Ending::FirstEnd => self.at == 1 && ask == Ask::End(1),
            Ending::Walk => ended(1) && ask == Ask::Look(self.at),
            Ending::WalkEnd => ended(1) && ask == Ask::End(self.at),
        }
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        ((u64::MAX - self.at) as nat,
            match self.step { Ending::First => 3, Ending::FirstEnd => 2, Ending::Walk => 1, Ending::WalkEnd => 0 })
    }

    pub closed spec fn failed_step<E>(self, why: E) -> SeriesStep<E> {
        if self.step is First {
            Next::Ask(Ask::End(self.at), SeriesEndRun { at: self.at, step: Ending::FirstEnd })
        } else {
            Next::<Ask, SeriesEndRun, SeriesEnd<E>>::Done(Err(EndRefusal::Failed(why)))
        }
    }
}

/// The series is destroyed when generation 1 is, and every other up to the first that was absent. It fails only after the
/// destruction of generation 1 was tried, so a slot that cannot be read does not keep the series open for good.
pub open spec fn series_ended<E>(granted: bool, end: SeriesEnd<E>) -> bool {
    match end {
        Ok(first_absent) => granted && ended(1) && ended_below(first_absent) && stood(first_absent, RegionalKey::Absent),
        Err(EndRefusal::Grant) => !granted,
        Err(EndRefusal::Failed(_)) => tried(1) || ended(1),
        Err(EndRefusal::Stray) => false,
        Err(_) => true,
    }
}

impl<E> Law<Ask, Told<E>, SeriesEnd<E>> for SeriesEndRun {
    type Goal = bool;

    open spec fn goal(&self) -> bool { true }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(granted: bool, end: SeriesEnd<E>) -> bool { series_ended(granted, end) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

} // verus!

/// `own_service` says that the capability to destroy belongs to the service that holds the series, and `own_series` that the
/// grant condemns this very series.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Ask, Told<E>, SeriesEnd<E>, SeriesEndRun>(out, own_service && own_series),
        out is Ask <==> owns_series(own_service, own_series),
        out matches Next::Ask(request, _) ==> request == Ask::Look(1),
        out matches Next::Done(end) ==> end == Err(EndRefusal::Grant),
))]
pub fn end_series<E>(own_service: bool, own_series: bool) -> SeriesStep<E> {
    if !own_service || !own_series { return Next::Done(Err(EndRefusal::Grant)); }
    Next::Ask(Ask::Look(1), SeriesEndRun { at: 1, step: Ending::First })
}

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, SeriesEnd<E>> for SeriesEndRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, SeriesEnd<E>> for SeriesEndRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(why) ==> out == self.failed_step(why),
    ))]
    fn step(self, answer: Told<E>) -> SeriesStep<E> {
        let SeriesEndRun { at, step } = self;
        match (step, answer) {
            // What a damaged slot held does not matter, because the tombstone replaces it. Where nobody answers, the
            // destruction fails too.
            (Ending::First, Told::Failed(_)) => return Next::Ask(Ask::End(at), SeriesEndRun { at, step: Ending::FirstEnd }),
            (_, Told::Failed(why)) => return Next::Done(Err(EndRefusal::Failed(why))),
            (Ending::First, Told::Stands(RegionalKey::Destroyed)) | (Ending::FirstEnd, Told::Done) =>
                return Next::Ask(Ask::Look(at), SeriesEndRun { at, step: Ending::Walk }),
            // Also where it was never minted: a writer that still opens the database then mints nothing.
            (Ending::First, Told::Stands(_)) => return Next::Ask(Ask::End(at), SeriesEndRun { at, step: Ending::FirstEnd }),
            (Ending::Walk, Told::Stands(RegionalKey::Absent)) => return Next::Done(Ok(at)),
            (Ending::Walk, Told::Stands(RegionalKey::Live | RegionalKey::Destroying)) =>
                return Next::Ask(Ask::End(at), SeriesEndRun { at, step: Ending::WalkEnd }),
            (Ending::Walk, Told::Stands(RegionalKey::Destroyed)) | (Ending::WalkEnd, Told::Done) => {}
            _ => return Next::Done(Err(EndRefusal::Stray)),
        }
        if at == u64::MAX { return Next::Done(Err(EndRefusal::Overflow)); }
        Next::Ask(Ask::Look(at + 1), SeriesEndRun { at: at + 1, step: Ending::Walk })
    }
}

/// A failed port call is an answer to the current plan, including during retirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        call matches Ok(reply) ==> out == reply,
        call matches Err(error) ==> out == Told::Failed(error),
))]
pub(super) fn answered_call<E>(call: Result<Told<E>, E>) -> Told<E> {
    match call {
        Ok(reply) => reply,
        Err(error) => Told::Failed(error),
    }
}
