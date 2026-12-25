//! An edit of a register whose creates nobody answers comes to an end, and says what it does not know.

use super::create_doubt::*;
use vstd::prelude::*;

verus! {

/// CREATE-DOUBT-1: an edit whose every create is unanswered, over a register that stays absent, sends `CREATES` of them and ends as
/// unknown. It never sends one more and never ends earlier.
fn an_edit_without_answers_ends() -> (sent: u32)
    ensures
        sent == CREATES,
{
    let mut doubt = CreateDoubt::none();
    let mut sent: u32 = 0;
    loop
        invariant
            sent == doubt.sends_open(), sent < CREATES,
        decreases CREATES - sent,
    {
        sent += 1;
        if let Next::Unknown = doubt.read(false, true) {
            return sent;
        }
    }
}

/// CREATE-DOUBT-2: while a create can still land, the edit knows it. A read that shows a register ends that, and nothing else does.
fn a_live_create_is_never_forgotten(before: CreateDoubt, present: bool, unanswered: bool)
    requires
        before.sends_open() > 0 || unanswered,
{
    let mut doubt = before;
    let next = doubt.read(present, unanswered);
    let open = doubt.is_open();
    assert(open == !present);
    assert(present ==> next is Decide);
}

}
