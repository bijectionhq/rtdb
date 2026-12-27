//! The fork chosen for a batch covers both sides and leaves room for a child.

use crate::series_catalog_w43_step::{branch, continues, descendant, directory, fork_at};
use vstd::prelude::*;

verus! {

proof fn split_above_prior(batch: u16, prior: u16, shared: u16, split: u16)
    requires
        batch <= 256, shared <= 256,
        split == fork_at(batch, prior, shared),
    ensures
        descendant(split, prior, true),
        descendant(split, batch, true),
        split <= shared,
        split == 256 <==> batch == 256 && prior >= 256 && shared == 256,
{
}

proof fn divergent_keys_make_a_branch(batch: u16, prior: u16, shared: u16, split: u16)
    requires
        shared < 256,
        split == fork_at(batch, prior, shared),
    ensures
        branch(split, true),
        !branch(split, false),
        descendant(split, 256, true),
        !descendant(256, split, true),
{
}

proof fn a_child_cannot_cover_its_parent(parent: u16, child: u16)
    requires branch(parent, true), child == parent + 1,
    ensures
        descendant(parent, child, true),
        !descendant(child, parent, true),
        child <= 256,
{
}

proof fn joined_directory_needs_a_nonempty_successor(count: u64, held: usize, next: usize, limit: usize)
    requires directory(count, next, limit), continues(true, held, next, limit),
    ensures
        count > 0, 0 < next <= limit, held > 0,
        !continues(false, held, next, limit),
        !continues(true, held, 0, limit),
{
}

}
