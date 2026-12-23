// What a reader of the first whole change concludes (Lean `RTDB.Transaction.WholeChange`).

use crate::whole_change::{counted, counts, one_counts};
use vstd::prelude::*;

verus! {

/// A restore after the basis is a change of the table, whatever else is known of it.
pub proof fn a_restore_after_the_basis_counts<R>(restores: Seq<R>, marked: spec_fn(R) -> u64, at: int, since: u64)
    requires 0 <= at < restores.len(), since < marked(restores[at]),
    ensures one_counts(restores, marked, restores.len() as int, since),
{
    assert(counts(marked(restores[at]), since));
}

/// The definitions that the basis has seen are no change.
pub proof fn a_seen_definition_does_not_count(at: u64, since: u64)
    requires at <= since,
    ensures !counted(Some(at), since),
{
}

}
