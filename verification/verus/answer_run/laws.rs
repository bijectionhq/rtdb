//! What a caller may do that hears of no such restore.

use crate::{contract::Law, answer_run::*};
use vstd::prelude::*;

verus! {

/// The head shows nothing of the order, so it may be given again.
proof fn an_unknown_order_left_nothing<E>()
    requires
        <AnswerRun as Law<Ask, Told<E>, Result<Shown, Refusal<E>>>>::meets((), Ok(Shown::Nothing)),
    ensures
        !stamped(), !rewound(),
{
}

}
