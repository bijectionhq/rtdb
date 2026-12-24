//! What a finished publication says.

use crate::{contract::Law, owed_run::*};
use vstd::prelude::*;

verus! {

/// Every descendant that reads the mark from now on covers the erase, and nothing of its publication gates the family.
proof fn a_told_erase_is_marked_and_leaves_no_publication<F, E>(goal: Goal, mark: u64)
    requires <OwedRun<F> as Law<Ask<F>, Told<F, E>, Result<u64, Refusal<E>>>>::meets(goal, Ok(mark)),
    ensures goal.at <= mark, marked(mark), released(goal.at),
{
}

}
