//! Composition laws for the decisions used by the six production callers.

use crate::{client_step, section_step, tree_step};
use vstd::prelude::*;

verus! {

/// Two events are in one order only, or they are the same event.
proof fn events_have_one_order(one: (i64, u64, u64), other: (i64, u64, u64))
    ensures
        !(section_step::before(one, other) && section_step::before(other, one)),
        !section_step::before(one, other) && !section_step::before(other, one) ==> one == other,
{
}

/// No output that a scan saw is before the one that it keeps first, however the scan is split.
proof fn a_split_scan_finds_the_same_first_output(
    a: ((i64, u64, u64), usize), b: ((i64, u64, u64), usize), c: ((i64, u64, u64), usize),
)
    ensures
        section_step::first_of(section_step::first_of(a, b), c) == section_step::first_of(a, section_step::first_of(b, c)),
        !section_step::before(a.0, section_step::first_of(a, b).0),
        !section_step::before(b.0, section_step::first_of(a, b).0),
{
}

/// The output that a scan keeps last is before no other one that it saw, however the scan is split.
proof fn a_split_scan_finds_the_same_last_output(
    a: ((i64, u64, u64), usize), b: ((i64, u64, u64), usize), c: ((i64, u64, u64), usize),
)
    ensures
        section_step::last_of(section_step::last_of(a, b), c) == section_step::last_of(a, section_step::last_of(b, c)),
        !section_step::before(section_step::last_of(a, b).0, a.0),
        !section_step::before(section_step::last_of(a, b).0, b.0),
{
}

/// The parents of all levels together are never more than the leaves.
proof fn a_tree_has_at_most_two_nodes_for_each_leaf(leaves: nat)
    ensures leaves <= tree_step::nodes_over(leaves) <= 2 * leaves,
    decreases leaves,
{
    reveal(tree_step::nodes_over);
    if leaves > 1 {
        a_tree_has_at_most_two_nodes_for_each_leaf(((leaves + 15) / 16) as nat);
    }
}

/// A tree whose nodes alone pass the largest amount is charged that amount, whatever is added after them.
proof fn a_tree_too_large_is_never_charged_less(nodes: usize, leaves: usize, node: usize, child: usize, scratch: usize)
    requires nodes * node >= usize::MAX,
    ensures tree_step::tree_room(nodes, leaves, node, child, scratch) == usize::MAX,
{
}

fn only_definite_cancellation_drops_the_hint(in_doubt: bool, lapsed: bool, hint: Option<u64>) {
    let end = client_step::ending(in_doubt, lapsed);
    let told = client_step::retry_hint(end, hint);
    assert(told == if in_doubt || lapsed { hint } else { None });
}

/// A timeout of zero gives a minted key the window of a statement without a timeout, and no window passes the cap.
proof fn a_timeout_of_zero_is_no_timeout(usual: u128, most: u128, timeout: u128)
    ensures
        client_step::window(Some(0), usual, most) == client_step::window(None, usual, most),
        client_step::window(Some(timeout), usual, most) <= most,
        0 < timeout <= most ==> client_step::window(Some(timeout), usual, most) == timeout,
{
}

}
