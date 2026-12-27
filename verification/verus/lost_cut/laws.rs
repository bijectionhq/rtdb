//! Nothing that is left of a lost log goes before the cut of its loss is recorded, and the cut never claims pins that it can not name.

use super::lost_cut_step::{awaits_cut, corroborates, names_every_pin, same_loss_name};
use vstd::prelude::*;

verus! {

fn an_opening_checks_the_version_beside_the_position(
    checked: (u128, u128, u64), stored: (u128, u128, u64), fenced: bool, no_later_ack: bool,
    version: u64, supplied: u64,
) {
    let same = same_loss_name(checked, stored);
    let read = corroborates(fenced, no_later_ack, version, None);
    let opened = corroborates(fenced, no_later_ack, version, Some(supplied));
    assert((same && opened) <==> (checked == stored && fenced == no_later_ack && version == supplied));
    assert(opened ==> read);
}

/// LOST-CUT-1: a lost database waits for its cut and for nothing else. No other ending waits.
fn only_a_loss_waits_and_only_for_its_cut(lost: bool) {
    let before = awaits_cut(lost, false);
    let after = awaits_cut(lost, true);
    assert(before == lost && !after);
}

/// LOST-CUT-2: a list of lost pins that was once incomplete stays so, whatever a later pass reads.
fn an_incomplete_list_stays_incomplete(readable: bool, named: usize, capacity: usize) {
    let complete = names_every_pin(false, readable, named, capacity);
    assert(!complete);
}

/// LOST-CUT-3: a record that could not be read, or one pin more than fits, is never passed off as a complete list.
fn a_list_is_complete_only_where_every_pin_was_read_and_fits(recorded: bool, readable: bool, named: usize, capacity: usize)
    requires !readable || named > capacity,
{
    let complete = names_every_pin(recorded, readable, named, capacity);
    assert(!complete);
}

}
