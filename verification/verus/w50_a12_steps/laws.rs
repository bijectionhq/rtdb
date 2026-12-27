use crate::audit_w50_step::read_sketch_spec;
use crate::erase_retirement_w50_step::{check_unit_survival_spec, reviews_named_departure_spec};
use crate::patch_w50_step::{exact_length_spec, resolve_leaf_spec};
use crate::root_objects_w50_step::{is_fenced_spec, replaces_birth_spec};
use crate::unrooted_uploads_w50_step::{asks_fence_spec, needs_tenure_spec};
use vstd::prelude::*;

verus! {

proof fn named_departure_preserves_the_closure_result(retiring: bool, named: bool, closed: bool)
    requires reviews_named_departure_spec(retiring, named),
    ensures check_unit_survival_spec(closed, retiring) == closed,
{
}

proof fn a_seated_writer_needs_tenure_even_without_a_wait(epoch: u64, registered: u64, waits: bool)
    requires epoch != 0, registered <= epoch,
    ensures needs_tenure_spec(asks_fence_spec(epoch, registered), waits),
{
}

proof fn an_open_head_never_supplies_a_witness_for_a_waiting_upload(recorded: u64, root: u64, asks: bool)
    ensures needs_tenure_spec(asks, true), !is_fenced_spec(true, recorded, root),
{
}

proof fn a_live_edge_survives_even_a_fenced_head(is_open: bool, recorded: u64, root: u64)
    requires is_fenced_spec(is_open, recorded, root),
    ensures !is_open, root >= recorded, !replaces_birth_spec(true, true),
{
}

proof fn an_audited_sketch_is_never_read_twice(allowed: bool, seen: bool)
    requires read_sketch_spec(allowed, seen),
    ensures allowed, !seen, !read_sketch_spec(allowed, true),
{
}

proof fn an_overlaid_patch_uses_the_published_target<K>(base: K, page: u32, target: (K, u32), observed: u64, published: u64)
    requires exact_length_spec(observed, published),
    ensures observed == published, resolve_leaf_spec(base, page, Some(target)) == target,
{
}

}
