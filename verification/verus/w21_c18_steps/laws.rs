//! Composition laws for admitted evidence, bounds and restore precedence.

use crate::{cut_step, literals_step, open_basis_step, open_step, register_access_step, seal_step};
use vstd::prelude::*;

verus! {

fn generation_at_a_retained_cut(asked: u64, position: u64, marker: u64, version: u64) -> (out: bool)
    ensures out <==> (position == asked && marker <= asked && version <= asked),
{
    cut_step::generation_cut(Some(asked), position, marker)
        && cut_step::generation_visible(Some(version), position)
}

proof fn a_frame_needs_a_seal(sealed: bool)
    ensures (cut_step::tip_shape(sealed, true) is Some) <==> sealed,
{
}

proof fn the_writer_and_reader_agree_on_seal_arity()
    ensures seal_step::seal_shape(seal_step::seal_width()),
{
}

proof fn an_extra_payload_only_increases_inventory(count: usize, small: usize, large: usize)
    requires small <= large,
    ensures literals_step::layout(count, small) <= literals_step::layout(count, large),
        literals_step::offsets(large) ==> literals_step::offsets(small),
{
}

proof fn confinement_is_symmetric(a: (u128, u128), b: (u128, u128))
    ensures open_step::overlap(a, b) == open_step::overlap(b, a),
{
}

proof fn touching_windows_keep_their_boundary(lo: u128, mid: u128, hi: u128)
    requires lo <= mid <= hi,
    ensures open_step::overlap((lo, mid), (mid, hi)) == Some((mid, mid)),
{
}

proof fn a_drained_head_never_prefetches(ended: bool, buffered: bool, pending: bool)
    requires open_step::drained(ended, pending),
    ensures !open_step::needs_lookahead(ended, buffered),
{
}

proof fn every_deletion_has_exactly_one_denial(replace: bool, delete: bool)
    ensures register_access_step::rules(true, replace, delete) matches Some(plan)
        && plan.foreign_deletes != plan.removal && plan.swap == !replace,
{
}

proof fn a_local_restore_defers_to_history(cap: u64, version: u64, marker: u64)
    requires cap < version < marker,
    ensures open_basis_step::inherited(open_basis_step::hidden(cap, marker, version), version) is None,
{
}

proof fn both_restore_endpoints_still_consult_the_ancestor(cap: u64, marker: u64)
    ensures
        open_basis_step::inherited(open_basis_step::hidden(cap, marker, cap), cap) == Some(cap),
        open_basis_step::inherited(open_basis_step::hidden(cap, marker, marker), marker) == Some(marker),
{
}

}
