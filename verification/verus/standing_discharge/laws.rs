use crate::standing::{self, stands, Archived, Claim, Shown};
use vstd::prelude::*;

verus! {

/// One pass of a job that claimed the member. `rewrote` is that it found an erased row in the files and removed it, and
/// `completed` that its work is recorded whole.
struct Pass {
    rewrote: bool,
    completed: bool,
}

spec fn told(passes: Seq<Pass>, rewrote: bool) -> bool {
    exists|i: int| 0 <= i < passes.len() && (#[trigger] passes[i]).completed && passes[i].rewrote == rewrote
}

/// `claim` is the strongest completed claim of the passes.
spec fn strongest(claim: Option<Claim>, passes: Seq<Pass>) -> bool {
    match claim {
        Some(Claim::Rewritten) => told(passes, true),
        Some(Claim::Clear) => told(passes, false) && !told(passes, true),
        None => !told(passes, false) && !told(passes, true),
    }
}

/// A job adds passes and completes them. It takes nothing back.
spec fn went_on(before: Seq<Pass>, now: Seq<Pass>) -> bool {
    &&& before.len() <= now.len()
    &&& forall|i: int| 0 <= i < before.len() ==> (#[trigger] now[i]).rewrote == before[i].rewrote
        && (before[i].completed ==> now[i].completed)
}

/// Coverage only advances, and a settled disposal keeps its end.
spec fn advanced(before: Shown, now: Shown) -> bool {
    &&& now.at == before.at
    &&& match (before.covered, now.covered) {
        (Some(was), Some(through)) => was <= through,
        (Some(_), None) => false,
        (None, _) => true,
    }
    &&& (before.disposed is Some ==> now.disposed == before.disposed)
}

proof fn what_was_told_stays(before: Seq<Pass>, now: Seq<Pass>, rewrote: bool)
    requires went_on(before, now), told(before, rewrote),
    ensures told(now, rewrote),
{
    let i = choose|i: int| 0 <= i < before.len() && (#[trigger] before[i]).completed && before[i].rewrote == rewrote;
    assert(now[i].completed && now[i].rewrote == rewrote);
}

/// Whatever the job does after a receipt was archived, the archived evidence stands, so the erase can retire.
fn no_later_pass_withdraws_a_discharge(
    archived: Archived, now: Shown, Ghost(before): Ghost<Shown>, Ghost(then): Ghost<Seq<Pass>>, Ghost(passes): Ghost<Seq<Pass>>,
) -> (out: bool)
    requires
        stands(archived, before),
        strongest(before.claim, then),
        strongest(now.claim, passes),
        advanced(before, now),
        went_on(then, passes),
    ensures out,
{
    proof {
        if told(then, true) { what_was_told_stays(then, passes, true); }
        if told(then, false) { what_was_told_stays(then, passes, false); }
    }
    standing::still_stands(archived, now)
}

/// A yes rests on evidence of the job that the receipt names. Coverage replaces neither a completed pass nor a disposal.
fn a_yes_rests_on_the_named_job(archived: Archived, now: Shown, Ghost(passes): Ghost<Seq<Pass>>) -> (out: bool)
    requires strongest(now.claim, passes),
    ensures out ==> now.covered is Some && match archived {
        Archived::Covered { through } => through <= now.covered->0,
        Archived::Disposed { at, end } => at == now.at && now.disposed == Some(end),
        Archived::Rewritten { at } => at == now.at && told(passes, true),
        Archived::Clear { at } => at == now.at && (told(passes, true) || told(passes, false)),
    },
{
    standing::still_stands(archived, now)
}

}
