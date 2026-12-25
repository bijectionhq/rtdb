// The trust history of a cell and the entries of its founders.
use crate::founder_step::*;
use vstd::prelude::*;

verus! {

/// FOUNDER-ENTRY-1: a repeated rotation answers what it did, and never writes a second revision.
fn a_repeated_rotation_writes_nothing() {
    let out = rotating(Rotation::Replaced { same: true });
    assert(out is Answer);
}

/// FOUNDER-ENTRY-2: a rotation that lost to another one is told so, and never answered as its own.
fn a_lost_rotation_is_told() {
    let out = rotating(Rotation::Replaced { same: false });
    assert(out is Conflict);
}

/// FOUNDER-ENTRY-3: one revision of an entry never has two contents.
fn a_revision_has_one_content(revision: u64, same_pool: bool) {
    let back = went_back(revision, revision, false, same_pool);
    assert(back);
}

/// FOUNDER-ENTRY-4: a decision that saw another revision than the caller expected is never one that raised the bound.
fn a_raise_over_another_revision_is_refused(revision: u64, bound: bool, expected: u64, decided_at: u64)
    requires expected != decided_at,
{
    let agrees = decided(Raise::Accepted { revision, bound }, expected, decided_at);
    assert(!agrees);
}

}
