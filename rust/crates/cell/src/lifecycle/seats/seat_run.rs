//! The acts of one seat, without their I/O.
//!
//! A seat keeps the writer that this node holds while the record names it. Otherwise it reads the database, judges it, reads
//! what a writer opens from, and only then takes the log. The writer that opens is seated once the record gave it the seat, and
//! is closed otherwise.
//! `verification/verus/seat_run` mounts this file. `tenure` says which writer a seat may replace and which epoch it may open.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// One act of a seat. `H` is a database as it was read, `P` the permission to replace its writer, `L` that database with what a
/// writer opens from, `V` the log that this seat took and `S` the writer that opened on it.
pub enum Act<H, P, L, V, S> {
    /// Read whether this node holds a writer that the record names.
    Hold,
    /// Give the seat of a writer up that the database left.
    Release,
    Read,
    /// Read what a writer opens from, and change nothing.
    Look(H),
    /// Take the log, which fences its writer.
    Take { look: L, over: P },
    /// Open on the log. A fault that the replay met is owed from then on, until it is recorded.
    Open(V),
    /// Record the writer, and seat it once the record names it.
    Seat(S),
    Close(S),
}

/// What was read of a database besides its value.
pub struct Found<P, F> {
    pub version: u64,
    pub ended: bool,
    /// An entry of its erase ledger is lost, or cannot be read under a mark at no position, so that no writer opens over it.
    pub lost: Option<F>,
    pub over: Result<P, F>,
}

/// What came of an act. `A` is the answer of a seat, `R` the report of a fault, and `F` says why an act failed.
pub enum Told<H, P, L, V, S, A, R, F> {
    Vacant,
    /// The record names the writer that is held.
    Named(A),
    /// The database left the writer that is held.
    Left,
    Released,
    Read(H, Found<P, F>),
    Looked(L),
    Taken(V),
    /// The log was taken at this epoch, which opens no tenure of this standing.
    Outside(u64),
    Opened(S),
    /// The log below the writer is at fault. The writer withdrew.
    Faulted(R),
    Seated(A),
    Refused(S, F),
    Closed,
    Failed(F),
}

pub enum End<A, R> {
    /// This node holds the writer.
    Seated(A),
    Faulted(R),
}

pub enum Unfinished<F> {
    /// The database is at this version and not at the one that the seat was decided on.
    Moved(u64),
    Ended,
    Outside(u64),
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

pub enum Stage<P, F> {
    Holding,
    Releasing,
    Reading,
    Looking(P),
    Taking,
    Opening,
    Seating,
    Closing(F),
}

pub struct SeatRun<P, F> {
    /// The version that the seat was decided on.
    pub expected: u64,
    pub stage: Stage<P, F>,
}

pub type Turn<H, P, L, V, S, A, R, F> = Next<Act<H, P, L, V, S>, SeatRun<P, F>, Result<End<A, R>, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, cell_model))]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// `answer` names a writer that this node holds and the record names.
pub uninterp spec fn answers_for<A>(answer: A) -> bool;
/// This node holds no writer.
pub uninterp spec fn vacant() -> bool;
pub uninterp spec fn version_of<H>(read: H) -> u64;
pub uninterp spec fn over_with<H>(read: H) -> bool;
/// The erase ledger of the database is known to keep every writer from opening: an entry is lost, or cannot be read under a
/// mark at no position.
pub uninterp spec fn lost_entry<H>(read: H) -> bool;
/// `over` permits to replace the writer that `read` names.
pub uninterp spec fn covers<P, H>(over: P, read: H) -> bool;
/// What a writer opens from was read for `read`.
pub uninterp spec fn looked<L, H>(look: L, read: H) -> bool;
/// This seat took the log.
pub uninterp spec fn taken<V>(log: V) -> bool;
/// `writer` is open and not seated.
pub uninterp spec fn open<S>(writer: S) -> bool;
/// `report` is owed until it is recorded.
pub uninterp spec fn owed<R>(report: R) -> bool;

pub open spec fn reads<H, P, F>(read: H, found: Found<P, F>) -> bool {
    &&& found.version == version_of(read)
    &&& !found.ended ==> !over_with(read)
    &&& found.lost is None ==> !lost_entry(read)
    &&& found.over matches Ok(over) ==> covers(over, read)
}

/// A database was looked up under `over` and judged at `expected`.
pub open spec fn judged_look<P, H, L>(expected: u64, look: L, over: P) -> bool {
    exists|read: H| #[trigger] looked(look, read) && judged(expected, over, read)
}

/// Everything that a takeover needs to know of the database.
pub open spec fn judged<P, H>(expected: u64, over: P, read: H) -> bool {
    &&& version_of(read) == expected
    &&& !over_with(read) && !lost_entry(read)
    &&& covers(over, read)
}

pub open spec fn answered<H, P, L, V, S, A, R, F>(act: Act<H, P, L, V, S>, told: Told<H, P, L, V, S, A, R, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Hold, Told::Vacant) => vacant(),
        (Act::Hold, Told::Named(answer)) => answers_for(answer),
        (Act::Hold, Told::Left) => true,
        (Act::Release, Told::Released) => vacant(),
        (Act::Read, Told::Read(read, found)) => reads(read, found),
        (Act::Look(read), Told::Looked(look)) => looked(look, read),
        (Act::Take { .. }, Told::Taken(log)) => taken(log),
        (Act::Take { .. }, Told::Outside(_)) => true,
        (Act::Open(_), Told::Opened(writer)) => open(writer),
        (Act::Open(_), Told::Faulted(report)) => owed(report),
        (Act::Seat(_), Told::Seated(answer)) => answers_for(answer),
        (Act::Seat(_), Told::Refused(writer, _)) => open(writer),
        (Act::Close(_), Told::Closed) => true,
        _ => false,
    }
}

pub open spec fn ends<H, P, L, V, S, A, R, F>(end: Result<End<A, R>, Unfinished<F>>) -> Turn<H, P, L, V, S, A, R, F> {
    Next::Done(end)
}

pub open spec fn goes<H, P, L, V, S, A, R, F>(
    expected: u64, act: Act<H, P, L, V, S>, stage: Stage<P, F>,
) -> Turn<H, P, L, V, S, A, R, F> {
    Next::Ask(act, SeatRun { expected, stage })
}

/// Where a seat goes from the database that it read.
pub open spec fn judges<H, P, L, V, S, A, R, F>(expected: u64, read: H, found: Found<P, F>) -> Turn<H, P, L, V, S, A, R, F> {
    if found.version != expected {
        ends(Err(Unfinished::Moved(found.version)))
    } else if found.ended {
        ends(Err(Unfinished::Ended))
    } else {
        match (found.lost, found.over) {
            (Some(why), _) => ends(Err(Unfinished::Failed(why))),
            (None, Err(why)) => ends(Err(Unfinished::Failed(why))),
            (None, Ok(over)) => goes(expected, Act::Look(read), Stage::Looking(over)),
        }
    }
}

impl<P, F> SeatRun<P, F> {
    pub open spec fn follows<H, L, V, S, A, R>(self, told: Told<H, P, L, V, S, A, R, F>) -> Turn<H, P, L, V, S, A, R, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Holding, Told::Vacant) => goes(self.expected, Act::Read, Stage::Reading),
            (Stage::Holding, Told::Named(answer)) => ends(Ok(End::Seated(answer))),
            (Stage::Holding, Told::Left) => goes(self.expected, Act::Release, Stage::Releasing),
            (Stage::Releasing, Told::Released) => goes(self.expected, Act::Read, Stage::Reading),
            (Stage::Reading, Told::Read(read, found)) => judges(self.expected, read, found),
            (Stage::Looking(over), Told::Looked(look)) => goes(self.expected, Act::Take { look, over }, Stage::Taking),
            (Stage::Taking, Told::Taken(log)) => goes(self.expected, Act::Open(log), Stage::Opening),
            (Stage::Taking, Told::Outside(epoch)) => ends(Err(Unfinished::Outside(epoch))),
            (Stage::Opening, Told::Opened(writer)) => goes(self.expected, Act::Seat(writer), Stage::Seating),
            (Stage::Opening, Told::Faulted(report)) => ends(Ok(End::Faulted(report))),
            (Stage::Seating, Told::Seated(answer)) => ends(Ok(End::Seated(answer))),
            (Stage::Seating, Told::Refused(writer, why)) => goes(self.expected, Act::Close(writer), Stage::Closing(why)),
            (Stage::Closing(why), Told::Closed) => ends(Err(Unfinished::Failed(why))),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H, L, V, S>(self, act: Act<H, P, L, V, S>) -> bool {
        match (self.stage, act) {
            (Stage::Holding, Act::Hold) | (Stage::Releasing, Act::Release) => true,
            (Stage::Reading, Act::Read) => vacant(),
            (Stage::Looking(over), Act::Look(read)) => vacant() && judged(self.expected, over, read),
            (Stage::Taking, Act::Take { look, over }) => vacant() && judged_look::<P, H, L>(self.expected, look, over),
            (Stage::Opening, Act::Open(log)) => vacant() && taken(log),
            (Stage::Seating, Act::Seat(writer)) => vacant() && open(writer),
            (Stage::Closing(_), Act::Close(writer)) => open(writer),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Holding => 8,
            Stage::Releasing => 7,
            Stage::Reading => 6,
            Stage::Looking(_) => 5,
            Stage::Taking => 4,
            Stage::Opening => 3,
            Stage::Seating => 2,
            Stage::Closing(_) => 1,
        })
    }
}

impl<H, P, L, V, S, A, R, F> Law<Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>>
    for SeatRun<P, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H, P, L, V, S>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H, P, L, V, S>, answer: Told<H, P, L, V, S, A, R, F>) -> bool { answered(request, answer) }

    /// A caller hears of a writer only where this node holds it, and of a fault only once it is owed.
    open spec fn meets(goal: (), end: Result<End<A, R>, Unfinished<F>>) -> bool {
        match end {
            Ok(End::Seated(answer)) => answers_for(answer),
            Ok(End::Faulted(report)) => owed(report),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins a seat over the database as it was at `expected`.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>, SeatRun<P, F>>(out, ()),
        out == goes::<H, P, L, V, S, A, R, F>(expected, Act::Hold, Stage::Holding),
))]
pub fn begin<H, P, L, V, S, A, R, F>(expected: u64) -> Turn<H, P, L, V, S, A, R, F> {
    Next::Ask(Act::Hold, SeatRun { expected, stage: Stage::Holding })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out => ensures out == goes::<H, P, L, V, S, A, R, F>(expected, act, stage)))]
fn go<H, P, L, V, S, A, R, F>(expected: u64, act: Act<H, P, L, V, S>, stage: Stage<P, F>) -> Turn<H, P, L, V, S, A, R, F> {
    Next::Ask(act, SeatRun { expected, stage })
}

/// Judges the database that was read. The first thing that stands against a seat is told, in this order.
#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out => ensures out == judges::<H, P, L, V, S, A, R, F>(expected, read, found)))]
fn judge<H, P, L, V, S, A, R, F>(expected: u64, read: H, found: Found<P, F>) -> Turn<H, P, L, V, S, A, R, F> {
    // Every change of the record has a version of its own, so a quarantine that its old writer recorded shows here.
    if found.version != expected { return Next::Done(Err(Unfinished::Moved(found.version))); }
    if found.ended { return Next::Done(Err(Unfinished::Ended)); }
    match (found.lost, found.over) {
        // No writer opens over a lost entry, so a takeover here would leave a parked log open with no writer to park it again.
        (Some(why), _) => Next::Done(Err(Unfinished::Failed(why))),
        (None, Err(why)) => Next::Done(Err(Unfinished::Failed(why))),
        // The takeover stops the writer or unparks the log, so what it opens from is read first. A refusal leaves the log as it
        // is, for a later try, another node or another build.
        (None, Ok(over)) => go(expected, Act::Look(read), Stage::Looking(over)),
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<P, F> SeatRun<P, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act<H, P, L, V, S>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<
                    Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>, SeatRun<P, F>,
                >(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<H, L, V, S, A, R>(self, told: Told<H, P, L, V, S, A, R, F>) -> Turn<H, P, L, V, S, A, R, F> {
        let SeatRun { expected, stage } = self;
        match (stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Holding, Told::Vacant) => go(expected, Act::Read, Stage::Reading),
            (Stage::Holding, Told::Named(answer)) => Next::Done(Ok(End::Seated(answer))),
            // The writer withdrew on its own, or the database left its tenure: parked, taken by another node, or won again by
            // this one. The seat goes on from what it reads.
            (Stage::Holding, Told::Left) => go(expected, Act::Release, Stage::Releasing),
            (Stage::Releasing, Told::Released) => go(expected, Act::Read, Stage::Reading),
            (Stage::Reading, Told::Read(read, found)) => judge(expected, read, found),
            (Stage::Looking(over), Told::Looked(look)) => {
                #[cfg(all(verus_keep_ghost, cell_model))]
                proof_decl! { let ghost g_over = over; let ghost g_look = look; }
                let out = go(expected, Act::Take { look, over }, Stage::Taking);
                #[cfg(all(verus_keep_ghost, cell_model))]
                proof! {
                    assert(self.stage == Stage::<P, F>::Looking(g_over) && self.expected == expected);
                    assert(told == Told::<H, P, L, V, S, A, R, F>::Looked(g_look));
                    assert forall|act: Act<H, P, L, V, S>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                        implies leads::<
                            Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>, SeatRun<P, F>,
                        >(out, ()) by {
                        if let Act::Look(read) = act {
                            assert(vacant() && looked(g_look, read) && judged(expected, g_over, read));
                            assert(judged_look::<P, H, L>(expected, g_look, g_over));
                        }
                    }
                }
                out
            }
            (Stage::Taking, Told::Taken(log)) => go(expected, Act::Open(log), Stage::Opening),
            (Stage::Taking, Told::Outside(epoch)) => Next::Done(Err(Unfinished::Outside(epoch))),
            (Stage::Opening, Told::Opened(writer)) => go(expected, Act::Seat(writer), Stage::Seating),
            (Stage::Opening, Told::Faulted(report)) => Next::Done(Ok(End::Faulted(report))),
            (Stage::Seating, Told::Seated(answer)) => Next::Done(Ok(End::Seated(answer))),
            (Stage::Seating, Told::Refused(writer, why)) => go(expected, Act::Close(writer), Stage::Closing(why)),
            (Stage::Closing(why), Told::Closed) => Next::Done(Err(Unfinished::Failed(why))),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<H, P, L, V, S, A, R, F> Law<Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>>
    for SeatRun<P, F> {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, End, Law, SeatRun, Told, Unfinished};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<H, P, L, V, S, A, R, F> Law<Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>>
            for SeatRun<P, F>
        {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act<H, P, L, V, S>) -> bool { false }
            open spec fn answers(_request: Act<H, P, L, V, S>, _answer: Told<H, P, L, V, S, A, R, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: Result<End<A, R>, Unfinished<F>>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<H, P, L, V, S, A, R, F> Plan<Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>>
    for SeatRun<P, F> {
    fn step(self, answer: Told<H, P, L, V, S, A, R, F>) -> Turn<H, P, L, V, S, A, R, F> {
        self.on(answer)
    }
}
