//! Every run of one Resume over one head, whoever starts it and whatever is lost on the way.

use crate::{contract::Next, resume_run::*};
use vstd::prelude::*;

verus! {

/// A head from the selection of a Resume on.
ghost struct Head {
    version: int,
    writer_epoch: int,
    /// How many seats and how many completions of this Resume the head took.
    seats: nat,
    completions: nat,
}

/// One write that reaches the head. A lost write is not in the history, and a late or doubled one stands where it arrives.
ghost enum Reaches<R, F> {
    /// The act that `run` asked for.
    Ours(ResumeRun<F>, Act<R>),
    /// A write that seats nobody: a quarantine, a mark, or the Suspend that takes the selection back.
    Another,
    /// The seat of another act. The selection admits none.
    AnotherSeat,
}

/// Every run of the Resume asks as `asks` says, in this process or in another one.
spec fn sent<R, F>(goal: Goal, write: Reaches<R, F>) -> bool {
    match write {
        Reaches::Ours(run, act) => run.asks(act) && run.order.goal() == goal,
        _ => true,
    }
}

/// The head takes a write only over the version it names, and a completion also only over the writer it names.
spec fn taken<R, F>(goal: Goal, head: Head, write: Reaches<R, F>) -> Head {
    let next = head.version + 1;
    match write {
        Reaches::Ours(_, Act::Select { over }) => if head.version == over { Head { version: next, ..head } } else { head },
        Reaches::Ours(_, Act::Seat { over, .. }) => if head.version == over {
            Head { version: next, writer_epoch: next, seats: (head.seats + 1) as nat, completions: head.completions }
        } else {
            head
        },
        Reaches::Ours(_, Act::Complete { over, epoch, .. }) => if head.version == over && head.writer_epoch == epoch {
            Head { version: next, completions: (head.completions + 1) as nat, ..head }
        } else {
            head
        },
        Reaches::Ours(..) => head,
        Reaches::Another => Head { version: next, ..head },
        Reaches::AnotherSeat => if head.version == goal.selected_at { head } else { Head { version: next, writer_epoch: next, ..head } },
    }
}

spec fn history<R, F>(goal: Goal, head: Head, writes: Seq<Reaches<R, F>>) -> Head
    decreases writes.len(),
{
    if writes.len() == 0 { head } else { taken(goal, history(goal, head, writes.drop_last()), writes.last()) }
}

spec fn one_successor(goal: Goal, head: Head) -> bool {
    &&& head.version >= goal.selected_at
    &&& head.completions <= head.seats <= 1
    &&& head.version == goal.selected_at ==> head.seats == 0 && head.writer_epoch < goal.epoch
    &&& head.seats == 0 ==> head.writer_epoch != goal.epoch
    &&& head.completions == 1 ==> head.version > goal.epoch
}

/// **At most one seat is told that it serves.** Any number of callers send the acts of one selected Resume, twice, late, after
/// a crash or beside the acts of others. The head takes at most one seat and one completion, and no completion without a seat.
proof fn a_resume_seats_one_successor_whoever_sends_it<R, F>(goal: Goal, head: Head, writes: Seq<Reaches<R, F>>)
    requires
        goal.epoch == goal.selected_at + 1,
        one_successor(goal, head),
        forall|i: int| 0 <= i < writes.len() ==> sent(goal, #[trigger] writes[i]),
    ensures one_successor(goal, history(goal, head, writes)),
    decreases writes.len(),
{
    if writes.len() > 0 {
        let before = writes.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies sent(goal, #[trigger] before[i]) by {
            assert(before[i] == writes[i]);
        }
        a_resume_seats_one_successor_whoever_sends_it(goal, head, before);
        assert(sent(goal, writes[writes.len() - 1]));
    }
}

/// **A repeat after a crash gives the same end.** The caller before was lost after its selection or after its seat. The next one
/// begins at the head that stands, and its caller gets the completion over the one successor.
fn a_repeat_ends_in_the_same_successor<R, F, C>(cut_version: u64, seated_before: bool, looks: bool, record: C) -> (out: Option<C>)
    requires cut_version < u64::MAX - 2,
    ensures out == Some(record),
{
    let epoch = cut_version + 2;
    let ghost order = Order { selected_at: (cut_version + 1) as u64, epoch, looks };
    let found = if seated_before {
        Found::Selected { version: epoch, writer_epoch: epoch }
    } else {
        Found::Selected { version: cut_version + 1, writer_epoch: cut_version }
    };
    let first: Turn<R, F, C> = begin(cut_version, epoch, found, looks);
    let run = match first {
        Next::Ask(_, run) => run,
        Next::Done(_) => return None,
    };
    let told: Told<R, F, C> = if seated_before {
        Told::Placed { hot: true }
    } else {
        Told::Landed { version: epoch, writer_epoch: epoch }
    };
    assert(seat_shown(run, told));
    let second: Turn<R, F, C> = run.on(told);
    assert(second == completion::<R, F, C>(order));
    let run = match second {
        Next::Ask(_, run) => run,
        Next::Done(_) => return None,
    };
    let last: Turn<R, F, C> = run.on(Told::Completed { version: epoch + 1, writer_epoch: epoch, record });
    match last {
        Next::Done(Ok(record)) => Some(record),
        _ => None,
    }
}

/// **A repeat after the completion gives the same end.** The caller read the selection before another one completed the order.
/// Its seat is refused at the head, and the head shows it the completion.
fn a_repeat_beside_a_completion_is_told_of_it<R, F, C>(cut_version: u64, unknown: bool, refused: F, record: C) -> (out: Option<C>)
    requires cut_version < u64::MAX - 2,
    ensures out == Some(record),
{
    let epoch = cut_version + 2;
    let ghost order = Order { selected_at: (cut_version + 1) as u64, epoch, looks: true };
    let first: Turn<R, F, C> = begin(
        cut_version, epoch, Found::Selected { version: cut_version + 1, writer_epoch: cut_version }, true);
    let run = match first {
        Next::Ask(_, run) => run,
        Next::Done(_) => return None,
    };
    let second: Turn<R, F, C> = run.on(if unknown { Told::Failed(refused) } else { Told::NotDone(refused) });
    assert(second == failed::<R, F, C>(order, if unknown { Unfinished::Failed(refused) } else { Unfinished::NotDone(refused) }));
    let run = match second {
        Next::Ask(_, run) => run,
        Next::Done(_) => return None,
    };
    let last: Turn<R, F, C> = run.on(Told::Seen(Some(record)));
    match last {
        Next::Done(Ok(record)) => Some(record),
        _ => None,
    }
}

/// **An unknown answer is never taken as "not done".** After a failed act the run sends no write and tells no success. It ends
/// with the failure, or it reads the head once.
fn a_failed_act_is_followed_by_no_write<R, F, C>(run: ResumeRun<F>, why: F) -> (out: Turn<R, F, C>)
    ensures match out {
        Next::Ask(act, _) => act is Look,
        Next::Done(end) => end is Err,
    },
{
    run.on(Told::Failed(why))
}

}
