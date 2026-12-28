//! Composition laws for the decisions of the family directory.

use crate::family_w30_step;
use vstd::prelude::*;

verus! {

/// A directory lists an indirect descendant only after its parent has retired.
fn an_indirect_listing_requires_an_orphan(orphaned: bool, descends: bool) {
    let direct = family_w30_step::listed(true, orphaned, descends);
    let indirect = family_w30_step::listed(false, orphaned, descends);
    assert(direct && indirect == (orphaned && descends));
}

/// The position of a cut settles whether it has a time, so two whole cuts at one position agree on it.
proof fn a_position_settles_whether_its_cut_is_timed(position: u64, one: bool, other: bool)
    requires
        family_w30_step::whole(position, one),
        family_w30_step::whole(position, other),
    ensures one == other,
{
}

/// Even an empty copy needs a recorded roster.
fn a_copy_names_one_roster(copied: usize, members: usize) {
    let missing = family_w30_step::copies_roster(copied, None);
    let present = family_w30_step::copies_roster(copied, Some(members));
    assert(!missing && present == (copied == members));
}

/// A parent that bore a retired birth is an ancestor that the directory can account for, after it retired as well.
fn a_parent_that_bore_is_a_known_ancestor(own: bool, same_root: bool, live: bool) {
    let bore = family_w30_step::bore(own, same_root);
    let known = family_w30_step::known_ancestor(live, same_root);
    assert(bore ==> !own && known);
}

}
