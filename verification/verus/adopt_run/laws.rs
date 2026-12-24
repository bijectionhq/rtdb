//! Every run of one adoption over one head, whoever starts it and whatever is lost on the way.

use crate::{adopt_run::*, contract::Next, lifecycle::succession::{Landing, MoveStep}};
use vstd::prelude::*;

verus! {

/// Whose write stands right after the cut.
ghost enum After {
    ThisMove,
    Another,
}

/// A head from the cut of a Move on.
ghost struct Head {
    version: int,
    after: Option<After>,
}

/// One write that reaches the head. A lost write is not in the history, and a late or doubled one stands where it arrives.
ghost enum Reaches<H> {
    /// The act that `run` asked for.
    Ours(AdoptRun, Act<H>),
    /// A write that does not adopt this Move.
    Another,
}

/// Every run of the adoption asks as `asks` says, in this process or in another one.
spec fn sent<H>(cut: u64, write: Reaches<H>) -> bool {
    match write {
        Reaches::Ours(run, act) => run.asks(act) && run.cut == cut,
        Reaches::Another => true,
    }
}

spec fn written(cut: u64, head: Head, whose: After) -> Head {
    Head { version: head.version + 1, after: if head.version == cut { Some(whose) } else { head.after } }
}

/// The head takes a seal only over the version it names.
spec fn taken<H>(cut: u64, head: Head, write: Reaches<H>) -> Head {
    match write {
        Reaches::Ours(_, Act::Adopt { cut: over }) => if head.version == over {
            written(cut, head, After::ThisMove)
        } else {
            head
        },
        Reaches::Ours(..) => head,
        Reaches::Another => written(cut, head, After::Another),
    }
}

spec fn history<H>(cut: u64, head: Head, writes: Seq<Reaches<H>>) -> Head
    decreases writes.len(),
{
    if writes.len() == 0 { head } else { taken(cut, history(cut, head, writes.drop_last()), writes.last()) }
}

/// Exactly one write stands right after the cut, once the head has left it.
spec fn one_successor(cut: u64, head: Head) -> bool {
    head.version >= cut && (head.after is None <==> head.version == cut)
}

/// **At most one pool gets the database, and a lost Move stays lost.** What stands right after the cut stands for good,
/// whoever sends the seal of the Move again, late, after a crash or beside other writes. So a Move that adopted the head once
/// keeps it, and a Move that was passed over never lands.
proof fn what_follows_the_cut_stands_for_good<H>(cut: u64, head: Head, writes: Seq<Reaches<H>>)
    requires
        one_successor(cut, head),
        forall|i: int| 0 <= i < writes.len() ==> sent(cut, #[trigger] writes[i]),
    ensures
        one_successor(cut, history(cut, head, writes)),
        head.after is Some ==> history(cut, head, writes).after == head.after,
    decreases writes.len(),
{
    if writes.len() > 0 {
        let before = writes.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies sent(cut, #[trigger] before[i]) by {
            assert(before[i] == writes[i]);
        }
        what_follows_the_cut_stands_for_good(cut, head, before);
        assert(sent(cut, writes[writes.len() - 1]));
    }
}

/// **A repeat after a crash gives the same end.** The caller before was lost after its seal landed. The next one reads the
/// adopted head at its start or after a seal that the head refused, and hands over that head with its dues armed.
fn a_repeat_hands_over_the_adopted_head<H, F>(cut: u64, read_before: bool, source: H, adopted: H) -> (out: Option<H>)
    ensures out == Some(adopted),
{
    let turn: Turn<H, F> = if read_before {
        begin(cut, MoveStep::Adopted, adopted)
    } else {
        let first: Turn<H, F> = begin(cut, MoveStep::Fenced, source);
        let run = match first {
            Next::Ask(_, run) => run,
            Next::Done(_) => return None,
        };
        let second: Turn<H, F> = run.on(Told::Proved);
        let run = match second {
            Next::Ask(_, run) => run,
            Next::Done(_) => return None,
        };
        let third: Turn<H, F> = run.on(Told::Sent { committed: false });
        let run = match third {
            Next::Ask(_, run) => run,
            Next::Done(_) => return None,
        };
        let landing = Landing::Seal { selected: true, exact: false };
        assert(shows_this(landing));
        run.on(Told::Seen { landing, head: adopted })
    };
    assert(turn == arming::<H, F>(cut, adopted));
    let (head, run) = match turn {
        Next::Ask(Act::Arm(head), run) => (head, run),
        _ => return None,
    };
    let end: Turn<H, F> = run.on(Told::Armed(head));
    match end {
        Next::Done(Ok(head)) => Some(head),
        _ => None,
    }
}

/// **An unknown answer is never taken as "not done".** After a seal without an answer the head is read, and a head that decides
/// nothing never ends the Move as lost.
fn a_seal_without_an_answer_is_read_for<H, F>(cut: u64, head: H) -> (out: Turn<H, F>)
    ensures !(out matches Next::Done(Err(Unfinished::Lost))) && !(out matches Next::Done(Ok(_))),
{
    let run = AdoptRun { cut, stage: Stage::Sending };
    let asked: Turn<H, F> = run.on(Told::Sent { committed: false });
    match asked {
        Next::Ask(Act::Look { .. }, run) => run.on(Told::Seen { landing: Landing::Unclear, head }),
        other => other,
    }
}

}
