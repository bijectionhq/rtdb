//! What a statement of the operator cannot do.

use crate::{contract::Law, nowhere::*};
use vstd::prelude::*;

verus! {

/// A member without a signed absence has a witness in the returned list for that exact member.
proof fn exact_statement<'a, M, T>(members: Seq<M>, destroyed: Vec<(M, T)>, i: int) -> (slot: int)
    requires
        <NowhereRead<'a, M, T> as Law<Ask<'a, M>, Told<M, T>, Result<Vec<(M, T)>, Refusal<M>>>>::meets(members, Ok(destroyed)),
        0 <= i < members.len(),
        !absent(members[i]),
    ensures
        0 <= slot < destroyed@.len(),
        destroyed@[slot].0 == members[i],
        stated(members[i], destroyed@[slot].1),
        !answers_else(members[i]),
{
    assert(excused(destroyed@, members[i]));
    let index = choose|k: int| 0 <= k < destroyed@.len() && (#[trigger] destroyed@[k]).0 == members[i];
    assert(stated(destroyed@[index].0, destroyed@[index].1));
    index
}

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
