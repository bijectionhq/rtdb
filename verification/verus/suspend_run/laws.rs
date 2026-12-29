//! Every Suspend of one order over one head, whoever sends its writes and however late they arrive.

use crate::{contract::Next, suspend_run::*};
use vstd::prelude::*;

verus! {

/// A head and the order whose suspension it stands under.
ghost struct Head {
    version: int,
    under: Option<int>,
}

/// One write that reaches the head. A lost write is not in the history, and a late or doubled one stands where it arrives.
ghost enum Reaches {
    /// The act that a run of `order` asked for.
    Ours { order: int, act: Act },
    /// A write of another act. It leaves this suspension, or none.
    Another { under: Option<int> },
}

/// The head takes a park only over the version it names.
spec fn taken(head: Head, write: Reaches) -> Head {
    let next = head.version + 1;
    match write {
        Reaches::Ours { order, act: Act::Park { over } } =>
            if head.version == over { Head { version: next, under: Some(order) } } else { head },
        Reaches::Ours { .. } => head,
        Reaches::Another { under } => Head { version: next, under },
    }
}

#[verifier::opaque]
spec fn history(head: Head, writes: Seq<Reaches>) -> Head
    decreases writes.len(),
{
    if writes.len() == 0 { head } else { taken(history(head, writes.drop_last()), writes.last()) }
}

/// A head that still has its version was not written at all.
proof fn a_version_holds_one_standing(head: Head, writes: Seq<Reaches>)
    ensures
        history(head, writes).version >= head.version,
        history(head, writes).version == head.version ==> history(head, writes) == head,
    decreases writes.len(),
{
    reveal(history);
    if writes.len() > 0 {
        a_version_holds_one_standing(head, writes.drop_last());
    }
}

/// **A late park freezes only the head that was read.** `read` is the head that the run read last. Whatever reaches the head
/// before the park does, a Resume and the writes of its writer included, the park changes nothing but that head.
proof fn a_late_park_freezes_only_the_head_that_was_read(read: Head, writes: Seq<Reaches>, order: int)
    requires 0 <= read.version <= u64::MAX,
    ensures ({
        let before = history(read, writes);
        let after = taken(before, Reaches::Ours { order, act: Act::Park { over: read.version as u64 } });
        after != before ==> before == read
    }),
{
    a_version_holds_one_standing(read, writes);
}

/// **A repeat after a crash gives the same end.** The caller before was lost after it seated the first writer, or before. The
/// next one parks the head that stands and is told its fence. If the park had landed, its caller reads the suspension before
/// it starts a run.
fn a_repeat_is_told_the_fence<C, F>(at: u64, version: u64, fence: C) -> (out: Option<C>)
    ensures out == Some(fence),
{
    let first: Turn<C, F> = begin(at);
    let run = match first {
        Next::Ask(_, run) => run,
        Next::Done(_) => return None,
    };
    let second: Turn<C, F> = run.on(Told::Signed { version });
    let run = match second {
        Next::Ask(Act::Park { over }, run) => if over == version { run } else { return None },
        _ => return None,
    };
    let third: Turn<C, F> = run.on(Told::Parked);
    let run = match third {
        Next::Ask(Act::Read, run) => run,
        _ => return None,
    };
    let last: Turn<C, F> = run.on(Told::Seen(Some(fence)));
    match last {
        Next::Done(Ok(told)) => Some(told),
        _ => None,
    }
}

/// **An unknown answer is never taken as "done", and its writer is given up.** The park or the read behind it has no answer.
/// The caller hears that failure, after the writer that this act seated is let go.
fn a_failure_lets_the_writer_go_and_is_told<C, F>(reading: bool, why: F, kept: Told<C, F>) -> (out: Turn<C, F>)
    ensures out == Next::<Act, SuspendRun<F>, Result<C, Unfinished<F>>>::Done(Err(Unfinished::Failed(why))),
{
    let stage = if reading { Stage::Reading { seated: true } } else { Stage::Parking { seated: true } };
    let run = SuspendRun { stage };
    let next: Turn<C, F> = run.on(Told::Failed(why));
    match next {
        Next::Ask(Act::GiveUp, run) => run.on(kept),
        other => other,
    }
}

/// **No act without its evidence.** A writer that this act didn't seat is not parked by it.
fn a_writer_of_another_act_is_left_alone<C, F>(why: F) -> (out: Turn<C, F>)
    ensures out == Next::<Act, SuspendRun<F>, Result<C, Unfinished<F>>>::Done(Err(Unfinished::Failed(why))),
{
    let run = SuspendRun { stage: Stage::Parking { seated: false } };
    run.on(Told::Failed(why))
}

}
