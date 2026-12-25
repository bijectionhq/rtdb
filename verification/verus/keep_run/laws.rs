//! What "kept" means for a segment that takes no more records.

use crate::keep_run::*;
use vstd::prelude::*;

verus! {

/// A closed segment owes a pack for every missing record. So a run that ends well leaves each of its records in the archive.
proof fn a_closed_segment_is_whole<E>(base: u64, through: u64, end: Result<(), Refusal<E>>)
    requires
        end is Ok,
        true_of((base, through), end),
        forall|missing: Option<u64>| #[trigger] settled(missing) ==> (missing matches Some(first) ==> through < first),
    ensures
        forall|at: u64| base <= at <= through ==> #[trigger] named(at),
{
}

}
