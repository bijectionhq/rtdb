//! What a seat writes and what it leaves on this node, over every sequence of answers that it can hear.
//!
//! Which writer a seal may replace and which epoch it may open is in `seat_ownership`. How one seal is settled whose outcome is
//! unknown is Logkeeper's.

use crate::{contract::Next, seat_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), (), (), (), ()>;
pub type Answer = Told<(), (), (), (), (), (), (), ()>;
pub type Run = SeatRun<(), (), ()>;
pub type Asked = Turn<(), (), (), (), (), (), (), ()>;

/// What a seat has heard.
pub ghost struct Heard {
    /// This node holds no writer.
    pub vacant: bool,
    /// The head that was read is the one that the seat was decided on, and nothing stands against a seal over it.
    pub judged: bool,
    /// What a writer opens from below that head was read.
    pub looked: bool,
    /// A fresh writer is open that no seat has.
    pub open: bool,
    /// The replay of that writer met no equivocation.
    pub clean: bool,
    /// The head names a writer that this node holds.
    pub here: bool,
}

pub open spec fn nothing() -> Heard {
    Heard { vacant: false, judged: false, looked: false, open: false, clean: false, here: false }
}

pub open spec fn good(order: Order, found: Found<(), ()>) -> bool {
    &&& found.version == order.expected && found.standing && !found.ended
    &&& found.lost is None && found.over is Ok && found.unkept is None
}

pub open spec fn hears(order: Order, heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Vacant | Told::Released => Heard { vacant: true, ..heard },
        Told::Named { .. } => Heard { here: true, ..heard },
        Told::Head(_, found) => Heard { judged: good(order, found), looked: false, ..heard },
        Told::Looked(_) => Heard { looked: true, ..heard },
        // The seal took the head away.
        Told::Won(_) => Heard { judged: false, looked: false, ..heard },
        Told::Replayed { .. } => Heard { here: true, ..heard },
        Told::Opened(_) => Heard { open: true, clean: false, ..heard },
        Told::Clean(_) => Heard { clean: true, ..heard },
        Told::Seated(_) => Heard { open: false, vacant: false, here: true, ..heard },
        Told::Closed => Heard { open: false, ..heard },
        _ => heard,
    }
}

/// What a seat may ask for.
pub open spec fn may_ask(act: Request, heard: Heard) -> bool {
    match act {
        Act::Seal { .. } => heard.vacant && heard.judged && heard.looked && !heard.open,
        Act::Open(_) => heard.vacant && !heard.open,
        Act::Confirm(_) => heard.vacant && heard.open && heard.clean,
        _ => true,
    }
}

/// The stage says what was heard, and which act it waits for.
pub open spec fn sound(run: Run, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Holding, Act::Hold) | (Stage::Releasing, Act::Release) => !heard.open,
        (Stage::Reading, Act::Read) => heard.vacant && !heard.open,
        (Stage::Looking(_), Act::Look(_)) => heard.vacant && heard.judged && !heard.open,
        (Stage::Sealing, Act::Seal { .. }) => heard.vacant && heard.judged && heard.looked && !heard.open,
        (Stage::Opening, Act::Open(_)) => heard.vacant && !heard.open,
        (Stage::Heeding, Act::Heed(_)) => heard.vacant && heard.open,
        (Stage::Confirming, Act::Confirm(_)) => heard.vacant && heard.open && heard.clean,
        (Stage::Closing(_), Act::Close(_)) => heard.open,
        _ => false,
    }
}

/// A seat that ends well leaves no writer open beside the seat, and names one only where this node holds it.
pub open spec fn may_end(end: Result<End<(), ()>, Unfinished<()>>, heard: Heard) -> bool {
    match end {
        Ok(End::Sealed(_)) => heard.here && !heard.open,
        Ok(End::Equivocated(_)) => !heard.open,
        Err(_) => true,
    }
}

/// Whether the next act is a seal.
pub open spec fn seals(turn: Asked) -> nat {
    match turn { Next::Ask(Act::Seal { .. }, _) => 1, _ => 0 }
}

/// Whether the seal is still to come.
pub open spec fn before_the_seal(turn: Asked) -> bool {
    match turn { Next::Ask(Act::Hold | Act::Release | Act::Read | Act::Look(_), _) => true, _ => false }
}

/// **A seat seals once, over the head that it judged.** Whatever it hears and in whatever order, it asks for a seal only when
/// this node holds no writer, nothing stands against the head that it read, and what a writer opens from was read below that
/// head. It never asks for a second one. It seats a writer only after its replay met no equivocation. A seat that ends well
/// leaves no writer open beside the seat, and says that this node writes only where it holds the writer.
pub fn a_seat_seals_once_over_the_head_that_it_judged(
    answers: Vec<Answer>, order: Order,
) -> (out: (Option<Request>, Ghost<Heard>, Ghost<nat>))
    ensures
        out.0 matches Some(act) ==> may_ask(act, out.1@),
        out.2@ <= 1,
{
    let mut answers = answers;
    let ghost mut heard = nothing();
    let ghost mut sealed: nat = 0;
    let mut turn: Asked = begin(order);
    loop
        invariant
            sealed <= 1,
            before_the_seal(turn) ==> sealed == 0,
            match turn {
                Next::Ask(act, run) => run.order == order && sound(run, act, heard) && may_ask(act, heard),
                Next::Done(end) => may_end(end, heard),
            },
        decreases answers@.len(),
    {
        match turn {
            Next::Ask(act, run) => match answers.pop() {
                None => return (Some(act), Ghost(heard), Ghost(sealed)),
                Some(told) => {
                    proof { heard = hears(order, heard, told); }
                    turn = run.on(told);
                    proof { sealed = (sealed + seals(turn)) as nat; }
                }
            },
            Next::Done(_) => return (None, Ghost(heard), Ghost(sealed)),
        }
    }
}

/// **A Resume takes no other writer.** Where this node holds one that the Resume didn't select, the seat is busy.
fn a_resume_takes_no_other_writer<H, P, L, V, S, A, R, F>(
    order: Order, same: bool, version: u64, epoch: u64, answer: A,
) -> (out: Turn<H, P, L, V, S, A, R, F>)
    requires order.resuming, !same || version != order.expected || epoch < order.floor,
    ensures out == ends::<H, P, L, V, S, A, R, F>(Err(Unfinished::Busy)),
{
    let run: SeatRun<P, R, F> = SeatRun { order, stage: Stage::Holding };
    run.on(Told::Named { same, version, epoch, answer })
}

/// **A recorded Resume answers only for its own epoch.**
fn a_replayed_resume_has_its_epoch<H, P, L, V, S, A, R, F>(
    order: Order, version: u64, answer: A,
) -> (out: Turn<H, P, L, V, S, A, R, F>)
    requires version != order.floor,
    ensures out == ends::<H, P, L, V, S, A, R, F>(Err(Unfinished::OtherResume)),
{
    let run: SeatRun<P, R, F> = SeatRun { order, stage: Stage::Sealing };
    run.on(Told::Replayed { version, answer })
}

/// **A writer that is not seated is closed.** It is closed after an equivocation, after it withdrew and after the head did not
/// find it, and then the caller hears which one it was.
fn an_unseated_writer_is_closed<H, P, L, V, S, A, R, F>(
    order: Order, writer: S, why: F,
) -> (out: Turn<H, P, L, V, S, A, R, F>)
    ensures out == goes::<H, P, L, V, S, A, R, F>(order, Act::Close(writer), Stage::Closing(Why::Refused(why))),
{
    let run: SeatRun<P, R, F> = SeatRun { order, stage: Stage::Confirming };
    run.on(Told::Refused(writer, why))
}

fn a_closed_writer_is_told<H, P, L, V, S, A, R, F>(order: Order, why: Why<R, F>) -> (out: Turn<H, P, L, V, S, A, R, F>)
    ensures out == ends::<H, P, L, V, S, A, R, F>(match why {
        Why::Equivocated(report) => Ok(End::Equivocated(report)),
        Why::Strayed => Err(Unfinished::NotHeld),
        Why::Refused(why) => Err(Unfinished::Failed(why)),
    }),
{
    let run: SeatRun<P, R, F> = SeatRun { order, stage: Stage::Closing(why) };
    run.on(Told::Closed)
}

}
