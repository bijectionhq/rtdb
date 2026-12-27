//! The acts of one seat, without their I/O.
//!
//! A seat keeps the writer that this node holds while the head names it. Otherwise it reads the head, judges it, reads what a
//! writer opens from, and only then sends one seal over that head. The writer that opens is seated once the head was found to
//! name it, and is closed otherwise.
//! `verification/verus/seat_run` mounts this file. `tenure` says which writer a seal may replace and which epoch it may open.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of a seat. `H` is a head as it was read, `P` the permission to seal over it, `L` that head with what a writer opens
/// from, `V` a head that this seat won and `S` the writer that opened on it.
pub enum Act<H, P, L, V, S> {
    /// Read whether this node holds a writer that the head names.
    Hold,
    /// Give the seat of a writer up that the head left.
    Release,
    Read,
    /// Read what a writer opens from, and change nothing.
    Look(H),
    Seal { look: L, over: P },
    Open(V),
    /// Take the equivocation that the replay met. It is owed from then on, until it is recorded.
    Heed(S),
    /// Read the head again, and seat the writer if the head finds it.
    Confirm(S),
    Close(S),
}

/// What was read of a head besides its value.
pub struct Found<P, F> {
    pub version: u64,
    /// The standing is the one that the grant was judged from.
    pub standing: bool,
    pub ended: bool,
    /// An entry of its erase ledger is lost, or cannot be read under a mark at no position, so that no writer opens over the head.
    pub lost: Option<F>,
    pub over: Result<P, F>,
    /// The root that only this head may hold could not be kept.
    pub unkept: Option<F>,
}

/// What came of an act. `A` is the answer of a seat, `R` the report of an equivocation, and `F` says why an act failed.
pub enum Told<H, P, L, V, S, A, R, F> {
    Vacant,
    /// The head names the writer that is held. `same`: it is of the kind and has the grant that is asked for.
    Named { same: bool, version: u64, epoch: u64, answer: A },
    /// The head left the writer that is held.
    Left,
    Released,
    Head(H, Found<P, F>),
    Looked(L),
    Won(V),
    /// The Resume was sealed before, at `version`.
    Replayed { version: u64, answer: A },
    /// The seal landed at this epoch, which opens no tenure of this standing.
    Outside(u64),
    Opened(S),
    Clean(S),
    Equivocated(S, R),
    /// The writer withdrew before it was seated.
    Strayed(S),
    Refused(S, F),
    Seated(A),
    Closed,
    Failed(F),
}

pub enum End<A, R> {
    /// This node holds the writer.
    Sealed(A),
    Equivocated(R),
}

pub enum Unfinished<F> {
    /// A Resume waits for another writer of this node.
    Busy,
    /// The standing is another than the one that the seat was decided on.
    Restood,
    /// The head is at this version and not at the one that the seat was decided on.
    Moved(u64),
    Ended,
    /// The recorded Resume has another epoch than its selection.
    OtherResume,
    Outside(u64),
    NotHeld,
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

/// Why a writer that opened is closed.
pub enum Why<R, F> {
    Equivocated(R),
    Strayed,
    Refused(F),
}

pub enum Stage<P, R, F> {
    Holding,
    Releasing,
    Reading,
    Looking(P),
    Sealing,
    Opening,
    Heeding,
    Confirming,
    Closing(Why<R, F>),
}

/// What the seat was decided on: the version of the head, the lowest epoch that may serve, and whether it completes a Resume.
#[derive(Clone, Copy)]
pub struct Order {
    pub expected: u64,
    pub floor: u64,
    pub resuming: bool,
}

pub struct SeatRun<P, R, F> {
    pub order: Order,
    pub stage: Stage<P, R, F>,
}

pub type Turn<H, P, L, V, S, A, R, F> = Next<Act<H, P, L, V, S>, SeatRun<P, R, F>, Result<End<A, R>, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// `answer` names a writer that this node holds and the head names, or the seal that a Resume recorded.
pub uninterp spec fn answers_for<A>(answer: A) -> bool;
/// This node holds no writer.
pub uninterp spec fn vacant() -> bool;
pub uninterp spec fn version_of<H>(head: H) -> u64;
/// The head has the standing that the grant was judged from.
pub uninterp spec fn stands<H>(head: H) -> bool;
pub uninterp spec fn over_with<H>(head: H) -> bool;
/// The erase ledger of the head is known to keep every writer from opening: an entry is lost, or cannot be read under a mark at
/// no position.
pub uninterp spec fn lost_entry<H>(head: H) -> bool;
/// The root of the head lies in the store, or the head holds none that has to.
pub uninterp spec fn root_kept<H>(head: H) -> bool;
/// `over` permits a seal over the writer that `head` names.
pub uninterp spec fn covers<P, H>(over: P, head: H) -> bool;
/// What a writer opens from was read below `head`.
pub uninterp spec fn looked<L, H>(look: L, head: H) -> bool;
/// A seal of this seat landed.
pub uninterp spec fn won<V>(won: V) -> bool;
/// `writer` is open and not seated.
pub uninterp spec fn open<S>(writer: S) -> bool;
/// The replay of `writer` met no equivocation.
pub uninterp spec fn clean<S>(writer: S) -> bool;
/// `report` is owed until it is recorded.
pub uninterp spec fn owed<R>(report: R) -> bool;

pub open spec fn reads<H, P, F>(head: H, found: Found<P, F>) -> bool {
    &&& found.version == version_of(head)
    &&& found.standing ==> stands(head)
    &&& !found.ended ==> !over_with(head)
    &&& found.lost is None ==> !lost_entry(head)
    &&& found.over matches Ok(over) ==> covers(over, head)
    &&& found.unkept is None ==> root_kept(head)
}

/// A head was looked up under `over` and judged for `order`.
pub open spec fn sealed_head<P, H, L>(order: Order, look: L, over: P) -> bool {
    exists|head: H| #[trigger] looked(look, head) && judged(order, over, head)
}

/// Everything that a seal needs to know of the head that it replaces.
pub open spec fn judged<P, H>(order: Order, over: P, head: H) -> bool {
    &&& version_of(head) == order.expected
    &&& stands(head) && !over_with(head) && !lost_entry(head) && root_kept(head)
    &&& covers(over, head)
}

pub open spec fn answered<H, P, L, V, S, A, R, F>(act: Act<H, P, L, V, S>, told: Told<H, P, L, V, S, A, R, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Hold, Told::Vacant) => vacant(),
        (Act::Hold, Told::Named { answer, .. }) => answers_for(answer),
        (Act::Hold, Told::Left) => true,
        (Act::Release, Told::Released) => vacant(),
        (Act::Read, Told::Head(head, found)) => reads(head, found),
        (Act::Look(head), Told::Looked(look)) => looked(look, head),
        (Act::Seal { .. }, Told::Won(head)) => won(head),
        (Act::Seal { .. }, Told::Replayed { answer, .. }) => answers_for(answer),
        (Act::Seal { .. }, Told::Outside(_)) => true,
        (Act::Open(_), Told::Opened(writer)) => open(writer),
        (Act::Heed(_), Told::Clean(writer)) => open(writer) && clean(writer),
        (Act::Heed(_), Told::Equivocated(writer, report)) => open(writer) && owed(report),
        (Act::Heed(_), Told::Refused(writer, _)) => open(writer),
        (Act::Confirm(_), Told::Seated(answer)) => answers_for(answer),
        (Act::Confirm(_), Told::Strayed(writer) | Told::Refused(writer, _)) => open(writer),
        (Act::Close(_), Told::Closed) => true,
        _ => false,
    }
}

pub open spec fn ends<H, P, L, V, S, A, R, F>(
    end: Result<End<A, R>, Unfinished<F>>,
) -> Turn<H, P, L, V, S, A, R, F> {
    Next::Done(end)
}

pub open spec fn goes<H, P, L, V, S, A, R, F>(
    order: Order, act: Act<H, P, L, V, S>, stage: Stage<P, R, F>,
) -> Turn<H, P, L, V, S, A, R, F> {
    Next::Ask(act, SeatRun { order, stage })
}

/// Whether the writer that is held answers `order`. A Resume wants exactly the writer that it selected.
pub open spec fn serves(order: Order, same: bool, version: u64, epoch: u64) -> bool {
    !order.resuming || (same && version == order.expected && order.floor <= epoch)
}

/// Where a seat goes from the head that it read.
pub open spec fn judges<H, P, L, V, S, A, R, F>(order: Order, head: H, found: Found<P, F>) -> Turn<H, P, L, V, S, A, R, F> {
    if !found.standing {
        ends(Err(Unfinished::Restood))
    } else if found.version != order.expected {
        ends(Err(Unfinished::Moved(found.version)))
    } else if found.ended {
        ends(Err(Unfinished::Ended))
    } else {
        match (found.lost, found.over, found.unkept) {
            (Some(why), _, _) => ends(Err(Unfinished::Failed(why))),
            (None, Err(why), _) => ends(Err(Unfinished::Failed(why))),
            (None, Ok(_), Some(why)) => ends(Err(Unfinished::Failed(why))),
            (None, Ok(over), None) => goes(order, Act::Look(head), Stage::Looking(over)),
        }
    }
}

impl<P, R, F> SeatRun<P, R, F> {
    pub open spec fn follows<H, L, V, S, A>(self, told: Told<H, P, L, V, S, A, R, F>) -> Turn<H, P, L, V, S, A, R, F> {
        match (self.stage, told) {
            (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Holding, Told::Vacant) => goes(self.order, Act::Read, Stage::Reading),
            (Stage::Holding, Told::Named { same, version, epoch, answer }) => ends(
                if serves(self.order, same, version, epoch) { Ok(End::Sealed(answer)) } else { Err(Unfinished::Busy) }),
            (Stage::Holding, Told::Left) => goes(self.order, Act::Release, Stage::Releasing),
            (Stage::Releasing, Told::Released) => goes(self.order, Act::Read, Stage::Reading),
            (Stage::Reading, Told::Head(head, found)) => judges(self.order, head, found),
            (Stage::Looking(over), Told::Looked(look)) => goes(self.order, Act::Seal { look, over }, Stage::Sealing),
            (Stage::Sealing, Told::Won(head)) => goes(self.order, Act::Open(head), Stage::Opening),
            (Stage::Sealing, Told::Replayed { version, answer }) => ends(
                if version == self.order.floor { Ok(End::Sealed(answer)) } else { Err(Unfinished::OtherResume) }),
            (Stage::Sealing, Told::Outside(epoch)) => ends(Err(Unfinished::Outside(epoch))),
            (Stage::Opening, Told::Opened(writer)) => goes(self.order, Act::Heed(writer), Stage::Heeding),
            (Stage::Heeding, Told::Clean(writer)) => goes(self.order, Act::Confirm(writer), Stage::Confirming),
            (Stage::Heeding, Told::Equivocated(writer, report)) =>
                goes(self.order, Act::Close(writer), Stage::Closing(Why::Equivocated(report))),
            (Stage::Heeding, Told::Refused(writer, why)) => goes(self.order, Act::Close(writer), Stage::Closing(Why::Refused(why))),
            (Stage::Confirming, Told::Seated(answer)) => ends(Ok(End::Sealed(answer))),
            (Stage::Confirming, Told::Strayed(writer)) => goes(self.order, Act::Close(writer), Stage::Closing(Why::Strayed)),
            (Stage::Confirming, Told::Refused(writer, why)) =>
                goes(self.order, Act::Close(writer), Stage::Closing(Why::Refused(why))),
            (Stage::Closing(why), Told::Closed) => ends(match why {
                Why::Equivocated(report) => Ok(End::Equivocated(report)),
                Why::Strayed => Err(Unfinished::NotHeld),
                Why::Refused(why) => Err(Unfinished::Failed(why)),
            }),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H, L, V, S>(self, act: Act<H, P, L, V, S>) -> bool {
        match (self.stage, act) {
            (Stage::Holding, Act::Hold) | (Stage::Releasing, Act::Release) => true,
            (Stage::Reading, Act::Read) => vacant(),
            (Stage::Looking(over), Act::Look(head)) => vacant() && judged(self.order, over, head),
            (Stage::Sealing, Act::Seal { look, over }) =>
                vacant() && sealed_head::<P, H, L>(self.order, look, over),
            (Stage::Opening, Act::Open(head)) => vacant() && won(head),
            (Stage::Heeding, Act::Heed(writer)) => vacant() && open(writer),
            (Stage::Confirming, Act::Confirm(writer)) => vacant() && open(writer) && clean(writer),
            (Stage::Closing(why), Act::Close(writer)) => open(writer) && (why matches Why::Equivocated(report) ==> owed(report)),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Holding => 9,
            Stage::Releasing => 8,
            Stage::Reading => 7,
            Stage::Looking(_) => 6,
            Stage::Sealing => 5,
            Stage::Opening => 4,
            Stage::Heeding => 3,
            Stage::Confirming => 2,
            Stage::Closing(_) => 1,
        })
    }
}

impl<H, P, L, V, S, A, R, F> Law<Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>>
    for SeatRun<P, R, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H, P, L, V, S>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H, P, L, V, S>, answer: Told<H, P, L, V, S, A, R, F>) -> bool { answered(request, answer) }

    /// A caller hears of a writer only where this node holds it, and of an equivocation only once it is owed.
    open spec fn meets(goal: (), end: Result<End<A, R>, Unfinished<F>>) -> bool {
        match end {
            Ok(End::Sealed(answer)) => answers_for(answer),
            Ok(End::Equivocated(report)) => owed(report),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins a seat over the head that `order` was decided on.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>, SeatRun<P, R, F>>(out, ()),
        out == goes::<H, P, L, V, S, A, R, F>(order, Act::Hold, Stage::Holding),
))]
pub fn begin<H, P, L, V, S, A, R, F>(order: Order) -> Turn<H, P, L, V, S, A, R, F> {
    Next::Ask(Act::Hold, SeatRun { order, stage: Stage::Holding })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == goes::<H, P, L, V, S, A, R, F>(order, act, stage)))]
fn go<H, P, L, V, S, A, R, F>(order: Order, act: Act<H, P, L, V, S>, stage: Stage<P, R, F>) -> Turn<H, P, L, V, S, A, R, F> {
    Next::Ask(act, SeatRun { order, stage })
}

/// Judges the head that was read. The first thing that stands against a seat is told, in this order.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == judges::<H, P, L, V, S, A, R, F>(order, head, found)))]
fn judge<H, P, L, V, S, A, R, F>(order: Order, head: H, found: Found<P, F>) -> Turn<H, P, L, V, S, A, R, F> {
    // The grant was judged from this standing. Another one, such as a quarantine its old writer recorded, is a fact nobody
    // judged for this seat.
    if !found.standing { return Next::Done(Err(Unfinished::Restood)); }
    if found.version != order.expected { return Next::Done(Err(Unfinished::Moved(found.version))); }
    if found.ended { return Next::Done(Err(Unfinished::Ended)); }
    match (found.lost, found.over, found.unkept) {
        // No writer opens over a lost entry, so a seal here would leave a parked head Open with no writer to park it again.
        (Some(why), _, _) => Next::Done(Err(Unfinished::Failed(why))),
        (None, Err(why), _) => Next::Done(Err(Unfinished::Failed(why))),
        // The seal replaces the parked head, which can be the only place that holds its root.
        (None, Ok(_), Some(why)) => Next::Done(Err(Unfinished::Failed(why))),
        // The seal takes the head away, so what it opens is read first. A refusal leaves the head as it is, for a later try,
        // another node or another build.
        (None, Ok(over), None) => go(order, Act::Look(head), Stage::Looking(over)),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<P, R, F> SeatRun<P, R, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<H, P, L, V, S>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<
                    Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>, SeatRun<P, R, F>,
                >(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<H, L, V, S, A>(self, told: Told<H, P, L, V, S, A, R, F>) -> Turn<H, P, L, V, S, A, R, F> {
        let SeatRun { order, stage } = self;
        match (stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Holding, Told::Vacant) => go(order, Act::Read, Stage::Reading),
            (Stage::Holding, Told::Named { same, version, epoch, answer }) =>
                if !order.resuming || (same && version == order.expected && order.floor <= epoch) {
                    Next::Done(Ok(End::Sealed(answer)))
                } else {
                    Next::Done(Err(Unfinished::Busy))
                },
            // Storage withdrew it on its own (an adapter handoff whose successor never sealed), or the head left its tenure
            // (parked, taken by another node, or won again by this one): the seat seals onward from the head.
            (Stage::Holding, Told::Left) => go(order, Act::Release, Stage::Releasing),
            (Stage::Releasing, Told::Released) => go(order, Act::Read, Stage::Reading),
            (Stage::Reading, Told::Head(head, found)) => judge(order, head, found),
            (Stage::Looking(over), Told::Looked(look)) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost g_over = over; let ghost g_look = look; }
                let out = go(order, Act::Seal { look, over }, Stage::Sealing);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(self.stage == Stage::Looking(g_over) && self.order == order);
                    assert(told == Told::Looked(g_look));
                    assert forall|act: Act<H, P, L, V, S>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                        implies leads::<
                            Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>, SeatRun<P, R, F>,
                        >(out, ()) by {
                        if let Act::Look(head) = act {
                            assert(vacant() && looked(g_look, head) && judged(order, g_over, head));
                            assert(sealed_head::<P, H, L>(order, g_look, g_over));
                        }
                    }
                }
                out
            }
            (Stage::Sealing, Told::Won(head)) => go(order, Act::Open(head), Stage::Opening),
            (Stage::Sealing, Told::Replayed { version, answer }) => if version == order.floor {
                Next::Done(Ok(End::Sealed(answer)))
            } else {
                Next::Done(Err(Unfinished::OtherResume))
            },
            (Stage::Sealing, Told::Outside(epoch)) => Next::Done(Err(Unfinished::Outside(epoch))),
            (Stage::Opening, Told::Opened(writer)) => go(order, Act::Heed(writer), Stage::Heeding),
            (Stage::Heeding, Told::Clean(writer)) => go(order, Act::Confirm(writer), Stage::Confirming),
            (Stage::Heeding, Told::Equivocated(writer, report)) =>
                go(order, Act::Close(writer), Stage::Closing(Why::Equivocated(report))),
            (Stage::Heeding, Told::Refused(writer, why)) => go(order, Act::Close(writer), Stage::Closing(Why::Refused(why))),
            (Stage::Confirming, Told::Seated(answer)) => Next::Done(Ok(End::Sealed(answer))),
            (Stage::Confirming, Told::Strayed(writer)) => go(order, Act::Close(writer), Stage::Closing(Why::Strayed)),
            (Stage::Confirming, Told::Refused(writer, why)) =>
                go(order, Act::Close(writer), Stage::Closing(Why::Refused(why))),
            (Stage::Closing(why), Told::Closed) => match why {
                Why::Equivocated(report) => Next::Done(Ok(End::Equivocated(report))),
                Why::Strayed => Next::Done(Err(Unfinished::NotHeld)),
                Why::Refused(why) => Next::Done(Err(Unfinished::Failed(why))),
            },
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, P, L, V, S, A, R, F> Plan<Act<H, P, L, V, S>, Told<H, P, L, V, S, A, R, F>, Result<End<A, R>, Unfinished<F>>>
    for SeatRun<P, R, F> {
    fn step(self, answer: Told<H, P, L, V, S, A, R, F>) -> Turn<H, P, L, V, S, A, R, F> {
        self.on(answer)
    }
}
