// What a run of sends lets the keyring loop answer (`rtdb_keys` `Keyrings::update`).
use crate::commit_step::{BaseStep, Unanswered, base_step, unanswered};
use vstd::prelude::*;

verus! {

/// Over any run of sends, each `true` when it had no answer, one unanswered send rules out every answer that says that
/// nothing was written, whatever base the loop reads last.
pub fn an_unanswered_send_is_never_refused(sends: &[bool], retiring: bool, closed: bool, spent: bool) {
    let mut in_doubt = false;
    let mut at = 0usize;
    while at < sends.len()
        invariant at <= sends@.len(), in_doubt == (exists |i: int| 0 <= i < at && #[trigger] sends@[i]),
        decreases sends@.len() - at,
    {
        let lost = sends[at];
        proof {
            assert forall |i: int| 0 <= i < at + 1 && #[trigger] sends@[i] implies in_doubt || lost by {}
            if lost { assert(sends@[at as int]); }
        }
        in_doubt = in_doubt || lost;
        at = at + 1;
    }
    let step = base_step(retiring, closed, spent, in_doubt);
    assert((exists |i: int| 0 <= i < sends@.len() && #[trigger] sends@[i])
        ==> !(step is Retiring) && !(step is Closed) && !(step is Exhausted));
}

/// The loop ends: with no attempt left, it never sends again.
pub fn a_spent_loop_sends_nothing(retiring: bool, closed: bool, in_doubt: bool) {
    let step = base_step(retiring, closed, true, in_doubt);
    assert(!(step is Send));
}

/// Nothing is ever sent over a retirement fence, or over a base that closed the generation of the swap.
pub fn a_fenced_base_takes_no_send(retiring: bool, closed: bool, spent: bool, in_doubt: bool)
    requires retiring || closed,
{
    let step = base_step(retiring, closed, spent, in_doubt);
    assert(!(step is Send));
}

/// A change that would write nothing is never confirmed by a read that a lagging region may answer.
pub fn an_unwritten_change_is_not_read_back() {
    let step = unanswered(false, false);
    assert(step is Unsettled);
}

}
