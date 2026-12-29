//! Every clearance of one incident over one head, whoever sends its writes and however late they arrive.

use crate::{clear_run::*, contract::Next};
use vstd::prelude::*;

verus! {

/// A head and the incident that marks it.
ghost struct Head {
    version: int,
    mark: Option<int>,
}

/// One write that reaches the head. A lost write is not in the history, and a late or doubled one stands where it arrives.
ghost enum Reaches {
    /// The act that a run of some clearance asked for.
    Ours(Act),
    /// A write of another act. It leaves this mark.
    Another { mark: Option<int> },
}

/// The head takes a write only over the version it names.
spec fn taken(head: Head, write: Reaches) -> Head {
    let next = head.version + 1;
    match write {
        Reaches::Ours(Act::Verify { over, .. }) =>
            if head.version == over { Head { version: next, ..head } } else { head },
        Reaches::Ours(Act::Clear { over, .. }) => if head.version == over { Head { version: next, mark: None } } else { head },
        Reaches::Ours(_) => head,
        Reaches::Another { mark } => Head { version: next, mark },
    }
}

#[verifier::opaque]
spec fn history(head: Head, writes: Seq<Reaches>) -> Head
    decreases writes.len(),
{
    if writes.len() == 0 { head } else { taken(history(head, writes.drop_last()), writes.last()) }
}

/// A head that still has its version was not written at all.
proof fn a_version_holds_one_mark(head: Head, writes: Seq<Reaches>)
    ensures
        history(head, writes).version >= head.version,
        history(head, writes).version == head.version ==> history(head, writes) == head,
    decreases writes.len(),
{
    reveal(history);
    if writes.len() > 0 {
        a_version_holds_one_mark(head, writes.drop_last());
    }
}

/// **A late clearance takes no other incident's mark.** `read` is the head that the run read last, with the incident that it
/// clears. Whatever reaches the head before the clearance does, the clearance changes only the head that was read.
proof fn a_late_clearance_takes_no_other_mark(read: Head, writes: Seq<Reaches>, through: u64)
    requires 0 <= read.version <= u64::MAX,
    ensures ({
        let before = history(read, writes);
        let after = taken(before, Reaches::Ours(Act::Clear { over: read.version as u64, through }));
        after != before ==> before.mark == read.mark
    }),
{
    a_version_holds_one_mark(read, writes);
}

/// **A repeat after a crash gives the same end.** The caller before was lost before or after it recorded the bound. The next one
/// begins at the head that stands, writes the bound only where it is missing, and ends as cleared.
fn a_repeat_ends_as_cleared<F>(at: u64, through: u64, verified_before: bool, suspended: bool) -> (out: bool)
    requires at < u64::MAX,
    ensures out,
{
    let first: Turn<F> = begin(at);
    let run = match first {
        Next::Ask(_, run) => run,
        Next::Done(_) => return false,
    };
    let second: Turn<F> = run.on(Told::Bounded { through, recorded: verified_before });
    let run = if verified_before {
        match second {
            Next::Ask(Act::Clear { .. }, run) => run,
            _ => return false,
        }
    } else {
        let run = match second {
            Next::Ask(Act::Verify { .. }, run) => run,
            _ => return false,
        };
        let third: Turn<F> = run.on(Told::Verified { version: at + 1 });
        match third {
            Next::Ask(Act::Clear { .. }, run) => run,
            _ => return false,
        }
    };
    let cleared: Turn<F> = run.on(Told::Cleared { suspended });
    let last: Turn<F> = match cleared {
        Next::Ask(_, run) => run.on(Told::Woken),
        done => done,
    };
    match last {
        Next::Done(Ok(())) => true,
        _ => false,
    }
}

/// **An unknown answer is never taken as "not done", nor as done.** After a failed act the run asks for nothing and tells no
/// success.
fn a_failed_act_ends_the_run<F>(run: ClearRun, why: F) -> (out: Turn<F>)
    ensures stops(out),
{
    run.on(Told::Failed(why))
}

/// **No act without its evidence.** The clearance goes over the very revision that states the verified bound, so a head that
/// changed after it keeps its mark ([`a_late_clearance_takes_no_other_mark`]).
fn a_clearance_goes_over_the_verified_revision<F>(at: u64, through: u64, version: u64) -> (out: Turn<F>)
    ensures out == next::<F>(Act::Clear { over: version, through }, Stage::Clearing),
{
    let first: Turn<F> = begin(at);
    let second: Turn<F> = match first {
        Next::Ask(_, run) => run.on(Told::Bounded { through, recorded: false }),
        other => other,
    };
    match second {
        Next::Ask(_, run) => run.on(Told::Verified { version }),
        other => other,
    }
}

}
