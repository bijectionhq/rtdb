//! Composition laws for the leaves of a catalog and for the charge of a fused page.

use crate::{fuse_step, fuse_w34_step, publish_w34_step};
use vstd::prelude::*;

verus! {

/// A previous positive component keeps the request eligible but cannot give a zero-weight row a rank.
fn component_rank(seen: bool, bits: u64, position: usize) -> (out: (Option<bool>, Option<u32>))
    ensures
        out.0 == fuse_step::include_weight_spec(seen, bits),
        out.1 is Some <==> fuse_step::positive_weight(bits) && position < u32::MAX,
        out.1 matches Some(rank) ==> rank == position + 1,
{
    let admission = fuse_step::include_weight(seen, bits);
    let rank = if admission.is_some() && fuse_w34_step::ranks_rows(bits) {
        fuse_step::rank_of(position)
    } else {
        None
    };
    (admission, rank)
}

/// A file that changes its partition is one whose name was indexed, and once its lifetime is taken out, the name goes too.
proof fn a_file_that_moves_leaves_no_name_behind(same: Option<bool>, empty: bool)
    requires publish_w34_step::moves(same),
    ensures
        same is Some,
        !(publish_w34_step::edited(false, empty) is Named),
{
}

/// A leaf goes only with the last lifetime that it holds.
proof fn a_leaf_that_names_a_file_stays(named: bool, empty: bool)
    ensures publish_w34_step::edited(named, empty) is Emptied ==> !named && empty,
{
}

/// The charge of two reports does not depend on their order.
proof fn the_order_of_reports_is_no_matter(held: u64, one: u64, other: u64)
    ensures
        fuse_w34_step::charge_of(match fuse_w34_step::sum_of(held, Some(one)) {
            Some(bytes) => fuse_w34_step::sum_of(bytes, Some(other)),
            None => None,
        }) == fuse_w34_step::charge_of(match fuse_w34_step::sum_of(held, Some(other)) {
            Some(bytes) => fuse_w34_step::sum_of(bytes, Some(one)),
            None => None,
        }),
{
}

/// One more report never lowers the charge, also when its size cannot be told.
proof fn a_report_never_lowers_the_charge(held: u64, more: Option<u64>)
    ensures fuse_w34_step::charge_of(fuse_w34_step::sum_of(held, more)) >= held,
{
}

}
