//! Composition laws for the decisions used by the six production callers.

use crate::{cut_rule_step, history_pin_slot_step, record_step, submit_step};
use vstd::prelude::*;

verus! {

/// Two bytes with the same digits are the same byte, so the name of a hold spells one digest.
proof fn two_bytes_never_share_their_digits(one: u8, other: u8, one_high: u8, one_low: u8, other_high: u8, other_low: u8)
    requires
        one_high < 16, one_low < 16, other_high < 16, other_low < 16,
        one == one_high * 16 + one_low, other == other_high * 16 + other_low,
        history_pin_slot_step::digit(one_high) == history_pin_slot_step::digit(other_high),
        history_pin_slot_step::digit(one_low) == history_pin_slot_step::digit(other_low),
    ensures one == other,
{
}

/// What one class holds never counts in another: a change of the read class leaves the other two as they were.
proof fn a_held_slot_counts_in_its_class_alone(number: i32, read: usize, more: usize, durable: usize, system: usize)
    ensures
        number != 1 ==> history_pin_slot_step::held_of(number, read, durable, system)
            == history_pin_slot_step::held_of(number, more, durable, system),
        history_pin_slot_step::held_of(1, read, durable, system) == read,
{
}

/// A key belongs to no family whose name goes on where that of its own family ends.
proof fn a_byte_past_the_tail_decides_the_family(key: Seq<u8>, cut: int, tail: Seq<u8>, longer: Seq<u8>)
    requires
        0 <= cut, cut_rule_step::continues(key, cut, tail),
        tail.len() < longer.len(), longer[tail.len() as int] != 47,
    ensures !cut_rule_step::continues(key, cut, longer),
{
    if cut_rule_step::continues(key, cut, longer) {
        assert(longer[tail.len() as int] == key[cut + 1 + tail.len()]);
    }
}

/// Where a text stands, each beginning of it stands too.
proof fn a_part_that_stands_has_its_own_prefixes(text: Seq<u8>, at: int, part: Seq<u8>, length: int)
    requires 0 <= at, 0 <= length <= part.len(), cut_rule_step::found(text, at, part),
    ensures cut_rule_step::found(text, at, part.take(length)),
{
    let first = part.take(length);
    assert forall|i: int| 0 <= i < first.len() implies #[trigger] first[i] == text[at + i] by {
        assert(first[i] == part[i]);
    }
}

/// The tip that an answer tells lies within its batch and within the commit that the seal shows.
proof fn a_tip_never_passes_its_commit(last: u64, commit: u64)
    ensures
        submit_step::least(last, commit) <= last,
        submit_step::least(last, commit) <= commit,
        submit_step::least(last, commit) == submit_step::least(commit, last),
{
}

/// A seal that shows less never tells a later tip.
proof fn a_smaller_batch_never_reaches_further(last: u64, commit: u64, later: u64, further: u64)
    requires last <= later, commit <= further,
    ensures submit_step::least(last, commit) <= submit_step::least(later, further),
{
}

/// The copies of a record count the same whichever of its erases comes first, also at the end of the count.
proof fn counted_copies_ignore_the_order(total: u64, one: u64, other: u64)
    ensures
        record_step::bounded_sum(record_step::bounded_sum(total, one) as u64, other)
            == record_step::bounded_sum(record_step::bounded_sum(total, other) as u64, one),
{
}

/// A step that the losses so far account for stays accounted for when another erase adds its own.
proof fn a_later_erase_never_takes_a_copy_back(finished: u64, total: u64, more: u64)
    requires finished <= total,
    ensures finished <= record_step::bounded_sum(total, more),
{
}

}
