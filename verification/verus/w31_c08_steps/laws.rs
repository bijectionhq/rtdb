//! Composition laws for the chains of private installations.

use crate::installed_keepers_w31_step as attempt;
use vstd::prelude::*;

verus! {

/// The cursor that a link above the base leaves behind is one that a retry takes up again.
proof fn a_followed_link_can_be_resumed(expected: u64, version: u64, base: u64)
    requires attempt::linked(true, true, true, expected, version, base),
    ensures attempt::within((version - 1) as u64, base, version),
{
}

/// A cursor that moves on below the tip stays on the chain until it reaches the base.
proof fn a_cursor_stays_on_its_chain(at: u64, base: u64, tip: u64)
    requires attempt::within(at, base, tip), base < at,
    ensures attempt::within((at - 1) as u64, base, tip),
{
}

/// Two installations that both link at one version agree on whether the chain goes on, so no chain ends early.
proof fn a_chain_ends_in_one_place(one: bool, other: bool, version: u64, base: u64)
    requires
        attempt::linked(true, true, one, version, version, base),
        attempt::linked(true, true, other, version, version, base),
    ensures one == other,
{
}

}
