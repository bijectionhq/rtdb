//! Every run of one Resume over one standing, whoever starts it and whatever is lost on the way.

use crate::{contract::Next, resume_run::*};
use vstd::prelude::*;

verus! {

/// A standing from the selection of a Resume on.
ghost struct Record {
    version: int,
    /// The Resume is selected and has no writer.
    pending: bool,
    /// How many seats of this Resume the standing took. Each one completes it in the same write.
    seats: nat,
}

/// One write that reaches the standing. A lost write is not in the history, and a late or doubled one stands where it arrives.
ghost enum Reaches<R, F> {
    /// The act that `run` asked for.
    Ours(ResumeRun<F>, Act<R>),
    /// A write that seats nobody. One that quarantines the database or takes the selection back `ends` the Resume.
    Another { ends: bool },
    /// The seat of another act. A pending Resume admits none.
    AnotherSeat,
}

/// Every run of the Resume asks as `asks` says, in this process or in another one. A run selects only over the suspension,
/// which stood before the selection at `begun`.
spec fn sent<R, F>(begun: int, write: Reaches<R, F>) -> bool {
    match write {
        Reaches::Ours(run, act) => run.asks(act) && (act matches Act::Select { over } ==> over < begun),
        _ => true,
    }
}

/// The standing takes a write only over the version that it names, and a seat of this Resume only while the Resume is pending.
spec fn taken<R, F>(record: Record, write: Reaches<R, F>) -> Record {
    let next = record.version + 1;
    match write {
        Reaches::Ours(_, Act::Select { over }) => if record.version == over { Record { version: next, pending: true, ..record } } else { record },
        Reaches::Ours(_, Act::Seat { over }) => if record.version == over && record.pending {
            Record { version: next, pending: false, seats: record.seats + 1 }
        } else {
            record
        },
        Reaches::Ours(..) => record,
        Reaches::Another { ends } => Record { version: next, pending: record.pending && !ends, ..record },
        Reaches::AnotherSeat => if record.pending { record } else { Record { version: next, ..record } },
    }
}

#[verifier::opaque]
spec fn history<R, F>(record: Record, writes: Seq<Reaches<R, F>>) -> Record
    decreases writes.len(),
{
    if writes.len() == 0 { record } else { taken(history(record, writes.drop_last()), writes.last()) }
}

spec fn one_successor(begun: int, record: Record) -> bool {
    &&& record.version >= begun
    &&& record.seats <= 1
    &&& record.pending ==> record.seats == 0
}

/// **At most one seat is told that it serves.** Any number of callers send the acts of one selected Resume, twice, late, after
/// a crash or beside the acts of others. The standing takes at most one seat of it, and that write completes it.
proof fn a_resume_seats_one_successor_whoever_sends_it<R, F>(begun: int, record: Record, writes: Seq<Reaches<R, F>>)
    requires
        one_successor(begun, record),
        forall|i: int| 0 <= i < writes.len() ==> sent(begun, #[trigger] writes[i]),
    ensures one_successor(begun, history(record, writes)),
    decreases writes.len(),
{
    reveal(history);
    if writes.len() > 0 {
        let before = writes.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies sent(begun, #[trigger] before[i]) by {
            assert(before[i] == writes[i]);
        }
        a_resume_seats_one_successor_whoever_sends_it(begun, record, before);
        assert(sent(begun, writes[writes.len() - 1]));
    }
}

/// **A repeat after a crash gives the same end.** The caller before was lost after its selection. The next one finds the
/// selection at any version, because other writes can leave it pending, and seats the one successor at whatever epoch the log
/// gives.
fn a_repeat_ends_in_the_one_successor<R, F, C>(found_at: u64, looks: bool, seated: Seating, record: C) -> (out: Option<C>)
    ensures out == Some(record),
{
    let first: Turn<R, F, C> = begin(Found::Selected { version: found_at }, looks);
    let run = match first {
        Next::Ask(_, run) => run,
        Next::Done(_) => return None,
    };
    let last: Turn<R, F, C> = run.on(Told::Completed { seated, shown: seated, record });
    match last {
        Next::Done(Ok(record)) => Some(record),
        _ => None,
    }
}

/// **A repeat after the completion gives the same end.** The caller read the selection before another one completed the order.
/// Its seat is refused, and the standing shows it the completion.
fn a_repeat_beside_a_completion_is_told_of_it<R, F, C>(found_at: u64, unknown: bool, refused: F, record: C) -> (out: Option<C>)
    ensures out == Some(record),
{
    let first: Turn<R, F, C> = begin(Found::Selected { version: found_at }, true);
    let run = match first {
        Next::Ask(_, run) => run,
        Next::Done(_) => return None,
    };
    let second: Turn<R, F, C> = run.on(if unknown { Told::Failed(refused) } else { Told::NotDone(refused) });
    assert(second == failed::<R, F, C>(true, if unknown { Unfinished::Failed(refused) } else { Unfinished::NotDone(refused) }));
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
/// with the failure, or it reads the standing once.
fn a_failed_act_is_followed_by_no_write<R, F, C>(run: ResumeRun<F>, why: F) -> (out: Turn<R, F, C>)
    ensures match out {
        Next::Ask(act, _) => act is Look,
        Next::Done(end) => end is Err,
    },
{
    run.on(Told::Failed(why))
}

}
