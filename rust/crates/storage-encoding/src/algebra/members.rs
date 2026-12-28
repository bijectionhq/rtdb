//! What a sequence contains once it grew by one item, for the loops that build a list and state what it names.
//!
//! Only proofs use this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A longer sequence contains its last item, all that the shorter one did, and nothing else.
pub proof fn pushed<A>(held: Seq<A>, last: A)
    ensures
        held.push(last).contains(last),
        forall|x: A| #[trigger] held.contains(x) ==> held.push(last).contains(x),
        forall|x: A| #[trigger] held.push(last).contains(x) == (x == last || held.contains(x)),
{
    assert forall|x: A| #[trigger] held.push(last).contains(x) == (x == last || held.contains(x)) by {
        vstd::seq_lib::lemma_seq_contains_after_push(held, last, x);
    }
    assert(held.push(last).contains(last));
    assert forall|x: A| #[trigger] held.contains(x) implies held.push(last).contains(x) by {
        assert(held.push(last).contains(x) == (x == last || held.contains(x)));
    }
}

/// What a loop has read contains one item more after each step.
pub proof fn taken_grows<A>(ids: Seq<A>, read: int)
    requires 0 <= read < ids.len(),
    ensures forall|x: A| #[trigger] ids.take(read + 1).contains(x) == (x == ids[read] || ids.take(read).contains(x)),
{
    assert(ids.take(read + 1) =~= ids.take(read).push(ids[read]));
    pushed(ids.take(read), ids[read]);
}

}
