//! Two sessions that differ are told different things.

use crate::told::{Unknown, told};
use vstd::prelude::*;

verus! {

/// SESSION-TOLD-1. Two sessions that get the same user from `current_user` run for the same account, and a session without an
/// account gets none.
fn the_same_answer_is_the_same_account(first: Option<u64>, second: Option<u64>) -> (out: (Result<u64, Unknown>, Result<u64, Unknown>))
    ensures
        out.0 is Ok && out.0 == out.1 ==> first == second,
        first is None ==> out.0 is Err,
{
    (told(first), told(second))
}

}
