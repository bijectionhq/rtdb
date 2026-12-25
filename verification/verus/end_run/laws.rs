//! Every send of one End envelope, however late it arrives, and every other seal of the same head.

use crate::{contract::Next, end_run::*};
use vstd::prelude::*;

verus! {

/// The head, and the envelope that the End selects.
ghost struct Head {
    version: int,
    selects: Option<int>,
}

/// One write that reaches the head. A lost send is not in the history, and a late or doubled one stands where it arrives.
ghost enum Reaches {
    /// An End seal of any act, over the version that it names.
    End { over: int, envelope: int },
    /// Another write of the head, such as a takeover. An ended head takes none.
    Another,
}

spec fn taken(head: Head, write: Reaches) -> Head {
    if head.selects is Some {
        head
    } else {
        match write {
            Reaches::End { over, envelope } =>
                if head.version == over { Head { version: over + 1, selects: Some(envelope) } } else { head },
            Reaches::Another => Head { version: head.version + 1, ..head },
        }
    }
}

spec fn history(head: Head, writes: Seq<Reaches>) -> Head
    decreases writes.len(),
{
    if writes.len() == 0 { head } else { taken(history(head, writes.drop_last()), writes.last()) }
}

/// Versions only grow, and an End stays.
proof fn a_head_never_goes_back(head: Head, writes: Seq<Reaches>)
    ensures
        history(head, writes).version >= head.version,
        head.selects is Some ==> history(head, writes) == head,
    decreases writes.len(),
{
    if writes.len() > 0 {
        a_head_never_goes_back(head, writes.drop_last());
    }
}

/// **A head that passed the envelope takes no late send of it.** It ended with another envelope, or it left the version without
/// an End. Whatever reaches it later, no send over that version changes it, so "another seal won" stays true.
proof fn a_passed_head_takes_no_late_send(passed: Head, writes: Seq<Reaches>, over: int, envelope: int)
    requires passed.version > over,
    ensures ({
        let later = history(passed, writes);
        &&& taken(later, Reaches::End { over, envelope }) == later
        &&& passed.selects is Some ==> later.selects == passed.selects
    }),
{
    a_head_never_goes_back(passed, writes);
}

/// **Sending again never ends the database twice.** Once one send of the envelope landed, each other one leaves the head as it
/// is, so a repeat reads the same End.
proof fn a_landed_envelope_stands_whatever_is_sent_again(before: Head, writes: Seq<Reaches>, envelope: int)
    requires before.selects is None,
    ensures ({
        let landed = taken(before, Reaches::End { over: before.version, envelope });
        let later = taken(history(landed, writes), Reaches::End { over: before.version, envelope });
        later.selects == Some(envelope) && later.version == before.version + 1
    }),
{
    a_head_never_goes_back(taken(before, Reaches::End { over: before.version, envelope }), writes);
}

/// **An unknown answer is never taken as "not done".** The first send got no answer, and the head is still where it was. The
/// second send is refused, because the first one landed in between. The End that stands selects this envelope, and it answers.
fn a_delayed_send_that_beats_the_next_one_is_told_as_sealed<H: Copy, R, W, F>(more: u64, sent: W, refused: W, old: H, says: Settlement, head: H)
    -> (out: Turn<H, R, W, F>)
    requires more > 0, says is Landed || says is Moved,
    ensures out == Next::<Act<H>, EndRun<W>, Result<H, Unfinished<H, R, W, F>>>::Done(Ok(head)),
{
    let mut turn: Turn<H, R, W, F> = begin(more);
    turn = match turn { Next::Ask(_, run) => run.on(Told::Unsettled(sent)), other => other };
    turn = match turn {
        Next::Ask(_, run) => run.on(Told::Seen { says: Settlement::Resend, ended_next: false, head: old }),
        other => other,
    };
    turn = match turn { Next::Ask(_, run) => run.on(Told::Unsettled(refused)), other => other };
    turn = match turn { Next::Ask(_, run) => run.on(Told::Seen { says, ended_next: true, head }), other => other };
    match turn { Next::Ask(_, run) => run.on(Told::Selected { same: true, head }), other => other }
}

/// **Sends that run out leave the outcome open.** The last send got no answer and the head did not move, so it can still land.
/// The caller hears what that send met, and no refusal.
fn the_last_send_without_an_answer_is_told_as_such<H, R, W, F>(sent: W, head: H, stale: bool) -> (out: Turn<H, R, W, F>)
    ensures out == fails::<H, R, W, F>(Unfinished::Unsettled(sent)),
{
    let run: EndRun<W> = EndRun { more: 0, stage: Stage::Sending };
    let asked: Turn<H, R, W, F> = run.on(Told::Unsettled(sent));
    match asked {
        Next::Ask(_, run) => run.on(Told::Seen {
            says: if stale { Settlement::Stale } else { Settlement::Resend }, ended_next: false, head,
        }),
        other => other,
    }
}

}
