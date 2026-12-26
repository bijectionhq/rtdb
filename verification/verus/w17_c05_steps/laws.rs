//! Composition laws for the decisions used by the six production callers.

use crate::{census_step, equality_step, lexer_step, message_step, reservation_step, resumable_step};
use vstd::prelude::*;

verus! {

/// The status projection inverts every emitted effect and has no alternative spelling.
fn refusal_effect_crosses(recorded: bool, uncertain: bool, tag: i32) {
    let written = message_step::effect_tag(recorded, uncertain);
    let read = message_step::status_effect(true, written);
    assert(read == Some(uncertain && !recorded));
    let missing = message_step::status_effect(false, written);
    assert(missing is None);
    if let Some(unsettled) = message_step::status_effect(true, tag) {
        let encoded = message_step::effect_tag(false, unsettled);
        assert(encoded == tag);
    }
}

/// Two splits of a duplicate run count the same rows as one split of both parts.
proof fn two_splits_count_as_one(emitted: usize, one: usize, other: usize)
    requires emitted + one + other <= usize::MAX,
    ensures
        resumable_step::emitted_after(resumable_step::emitted_after(emitted, one)->0, other)
            == resumable_step::emitted_after(emitted, (one + other) as usize),
{
}

/// The page behind a page starts where that one ended: its last group is the one found, and nothing is left out or repeated.
proof fn the_next_page_starts_where_the_last_ended(start: usize, size: usize, held: usize)
    requires start < held, size > 0,
    ensures ({
        let taken = resumable_step::least(size, (held - start) as usize);
        &&& taken > 0
        &&& resumable_step::start_of(Some((start + taken - 1) as usize), held) == Some((start + taken) as usize)
    }),
{
}

/// A book with more turns or more receipts never measures less, so what a root could not carry stays refused.
proof fn a_longer_book_never_measures_less(turns: u64, receipts: u64, more_turns: u64, more_receipts: u64)
    requires turns <= more_turns, receipts <= more_receipts,
    ensures reservation_step::snapshot_size(turns, receipts) <= reservation_step::snapshot_size(more_turns, more_receipts),
{
}

/// A run of digits ends at one place.
proof fn a_run_of_digits_has_one_end(bytes: Seq<u8>, from: int, one: int, other: int)
    requires lexer_step::digits_end(bytes, from, one), lexer_step::digits_end(bytes, from, other),
    ensures one == other,
{
    if one < other {
        assert(lexer_step::digit(bytes[one]));
    }
    if other < one {
        assert(lexer_step::digit(bytes[other]));
    }
}

/// A block comment ends within the text and never before it began, however deep it nests.
proof fn a_comment_ends_within_the_text(bytes: Seq<u8>, at: int, depth: int)
    requires 0 <= at <= bytes.len(),
    ensures lexer_step::closed_at(bytes, at, depth) matches Some(end) ==> at <= end <= bytes.len(),
    decreases bytes.len() - at,
{
    if depth > 0 && at < bytes.len() {
        if lexer_step::stands(bytes, at, 47, 42) {
            a_comment_ends_within_the_text(bytes, at + 2, depth + 1);
        } else if lexer_step::stands(bytes, at, 42, 47) {
            a_comment_ends_within_the_text(bytes, at + 2, depth - 1);
        } else {
            a_comment_ends_within_the_text(bytes, at + 1, depth);
        }
    }
}

/// The byte that ends a number or white space may begin a word, and no word begins with a digit or a blank.
proof fn a_word_begins_with_no_digit_and_no_blank(byte: u8)
    requires lexer_step::begins_word(byte),
    ensures !lexer_step::digit(byte), !lexer_step::space(byte), lexer_step::in_word(byte),
{
}

/// The count of a message does not depend on the order of its lists.
proof fn lists_count_in_any_order(entries: u64, one: usize, other: usize)
    ensures
        message_step::capped(message_step::capped(entries + one) + other)
            == message_step::capped(message_step::capped(entries + other) + one),
{
}

/// A counter is back where it was once a row that came is gone.
proof fn a_row_that_comes_and_goes_leaves_its_counter(held: i64, row: i64)
    requires census_step::is_count(census_step::moved(held, None, Some(row))),
    ensures census_step::moved(census_step::moved(held, None, Some(row)) as i64, Some(row), None) == held,
{
}

/// Shards merge their moments to one sum in any order.
proof fn moments_merge_in_any_order(one: u128, other: u128, third: u128)
    ensures
        census_step::wrapped(one, other) == census_step::wrapped(other, one),
        census_step::wrapped(census_step::wrapped(one, other) as u128, third)
            == census_step::wrapped(one, census_step::wrapped(other, third) as u128),
{
}

/// The entry walk exposes both members and reads the key or field name before the value.
fn pair_in_order<T: Copy>(first: T, second: T) -> (out: (usize, T, T))
    ensures out == (2usize, first, second),
{
    let count = equality_step::member_count(equality_step::Holds::Pair);
    let head = equality_step::pair_at(0, first, second);
    let tail = equality_step::pair_at(1, first, second);
    (count, head, tail)
}

/// A time that its zone skips never shares its hash with the instant that it resolves to.
proof fn a_skipped_time_has_a_hash_of_its_own(placed: u32)
    ensures placed ^ 0x5a1f_93d7u32 != placed,
{
    assert(placed ^ 0x5a1f_93d7u32 != placed) by (bit_vector);
}

/// The hash of one run of bytes goes on from the hash of its beginning.
proof fn a_hash_goes_on_from_its_beginning(state: u32, bytes: Seq<u8>, count: int)
    requires 0 < count <= bytes.len(),
    ensures
        equality_step::fnv_of(state, bytes, count)
            == equality_step::fnv(equality_step::fnv_of(state, bytes, count - 1), bytes[count - 1]),
{
}

}
