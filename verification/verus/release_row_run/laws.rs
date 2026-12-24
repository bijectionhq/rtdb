//! Orders of events in which two passes write down what the keepers of one segment answered.

use crate::{contract::{Law, Next}, release::MemberBytes, release_row_run::*};
use vstd::prelude::*;

verus! {

/// **A row that somebody changed after it was read is not told as gone.** The next attempt reads it again.
fn a_lost_delete_clears_nothing<H, F>(row: H) -> (out: Turn<H, F>)
    ensures out == ended::<H, F>(Err(Unfinished::Moved)),
{
    let run = ReleaseRowRun { stage: Stage::Reading };
    let asked: Turn<H, F> = run.on(Told::Paid(row));
    match asked {
        Next::Ask(_, run) => run.on(Told::Written(false)),
        other => other,
    }
}

/// **Whoever hears that nobody owes any more hears it of a row that is gone.**
proof fn a_cleared_row_is_gone<H, F>()
    requires <ReleaseRowRun as Law<Act<H>, Told<H, F>, End<F>>>::meets((), Ok(true)),
    ensures cleared(),
{
}

/// **A keeper that was silent keeps its row**, whatever the others answered.
fn a_silent_keeper_keeps_the_row() {
    use crate::release::{MemberEvidence, RowNext, settle_row};
    let members = [MemberBytes::Owed, MemberBytes::Owed];
    let evidence = [MemberEvidence::Answered, MemberEvidence::Silent];
    let (next, row) = settle_row(members.as_slice(), evidence.as_slice());
    assert(members@[1] is Owed && evidence@[1] is Silent);
    assert(next@[1] is Owed);
    assert(!(row is Delete));
}

}
