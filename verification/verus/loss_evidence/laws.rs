//! What a declared loss never gives up without evidence.

use crate::evidence::*;
use vstd::prelude::*;

verus! {

/// Where no image reaches the End, an accepted record accounts for every position between the history that survives and
/// the End.
fn no_position_is_given_up_without_an_account(reach: Reach, from: u64, silent: usize, absent: usize, members: usize, position: u64)
    requires
        reach.unrooted,
        reach.accounted ==> reach.survivor + 1 == from && silent + absent == members,
        reach.survivor < position <= reach.end,
{
    let accepted = holds(reach);
    assert(accepted ==> from <= position && silent + absent == members);
}

/// A successor never starts above the End, so it claims no record that the lost log did not hold.
fn no_successor_starts_above_the_end(reach: Reach)
    requires
        reach.survivor > reach.end,
{
    let accepted = holds(reach);
    assert(!accepted);
}

/// A loss without its evidence ends a chain, whatever it names.
fn an_unread_loss_extends_no_chain(succeeds_itself: bool, named_before: bool) {
    let extended = extends(None, succeeds_itself, named_before);
    assert(!extended);
}

}
