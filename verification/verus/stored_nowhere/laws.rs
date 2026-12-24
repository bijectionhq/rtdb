//! What a statement of the operator cannot do.

use crate::{contract::Law, nowhere::*};
use vstd::prelude::*;

verus! {

/// No segment is stored nowhere while a member gives another answer than its absence, whatever was stated about its store.
proof fn an_answer_outranks_a_statement<'a, M, T>(members: Seq<M>, destroyed: Vec<(M, T)>, i: int)
    requires
        <NowhereRead<'a, M, T> as Law<Ask<'a, M>, Told<M, T>, Result<Vec<(M, T)>, Refusal<M>>>>::meets(members, Ok(destroyed)),
        0 <= i < members.len(),
        !absent(members[i]),
    ensures !answers_else(members[i]),
{
    assert(excused(destroyed@, members[i]));
}

}
