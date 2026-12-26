//! Composition laws for the decisions used by the production callers.

use crate::{decimal_arrow_step as decimal, peer_cache_step as peer, text_writes_step as text};
use vstd::prelude::*;

verus! {

/// An annotation is written exactly where the carrier cannot hold the value, and there it is read beside the carrier's 1.
proof fn an_annotation_is_read_where_it_is_written(value: int)
    ensures
        decimal::settled(decimal::in_precision(value), 1, true) <==> !decimal::in_precision(value),
        decimal::settled(decimal::in_scale(value), 1, true) <==> !decimal::in_scale(value),
{
}

/// No text is canonical both as zero and as another number, and neither is one with a zero before its digits.
proof fn a_canonical_text_has_one_reading(text: Seq<u8>)
    ensures
        decimal::bare_zero(text) ==> !decimal::leads(text),
        text.len() > 0 && text[0] == 48 ==> !decimal::leads(text),
{
}

/// A digit and the digits before it are the chunk again, and the digit is one in ASCII.
proof fn a_split_chunk_is_whole(chunk: int)
    requires chunk >= 0,
    ensures
        10 * decimal::other_digits(chunk) + (decimal::last_digit(chunk) - 48) == chunk,
        48 <= decimal::last_digit(chunk) <= 57,
        chunk > 0 ==> decimal::other_digits(chunk) < chunk,
{
}

/// A chunk that is not the first of its number never ends before its 18 digits, also when the rest of it is zero.
proof fn an_inner_chunk_keeps_its_zeros(chunk: int, written: int)
    requires written < 18,
    ensures !decimal::chunk_ended(chunk, false, written),
{
}

/// A one-digit leading chunk, including zero, changes exactly one byte before the existing suffix.
fn one_digit_before_a_suffix(digits: &mut [u8; 77], end: usize, value: u128)
    requires 1 <= end <= 77, value < 10,
    ensures final(digits)@ == old(digits)@.update(end - 1, (48 + value) as u8),
{
    let start = decimal::spell_chunk(digits, end, value, true);
    proof {
        reveal_with_fuel(decimal::remaining, 2);
        assert(decimal::complete(value as int, true, 1));
        assert(start == Some((end - 1) as usize));
        assert(digits@ =~= old(digits)@.update(end - 1, (48 + value) as u8));
    }
}

/// The cut of written updates is read again as it was.
proof fn a_written_cut_is_read(version: u64, clock: i64)
    ensures text::decoded_cut(text::encoded_cut(version, clock).0, text::encoded_cut(version, clock).1) == Some((version, clock)),
{
}

/// Updates of nothing have no bytes, and an empty map that has bytes is refused.
proof fn only_no_bytes_stand_for_no_updates(bytes: int, entries: int)
    ensures
        text::one_form(0, 0),
        bytes > 0 ==> !text::one_form(bytes, 0),
        bytes > 0 && entries > 0 ==> text::one_form(bytes, entries),
{
}

/// A range within a limit that a semaphore can count asks for at least one byte and at most the limit.
proof fn an_admitted_range_is_bounded(start: int, end: int, maximum: int)
    requires peer::ranged(start, end, maximum), maximum <= u32::MAX,
    ensures 0 < end - start <= maximum, end - start <= u32::MAX,
{
}

/// An object of unknown length never asks for more than the configuration or one range allows.
proof fn an_unknown_length_asks_for_the_limit(configured: usize, range: usize)
    ensures
        peer::asked(None, peer::lesser(configured, range)) <= configured,
        peer::asked(None, peer::lesser(configured, range)) <= range,
{
}

/// The bytes of an answer that is taken are reserved once: with the request, or when the answer is there.
proof fn a_taken_answer_is_reserved_once(received: usize, maximum: usize, length: Option<usize>)
    requires peer::taken(received, maximum, length),
    ensures
        length is Some ==> length == Some(received) && peer::unreserved(length, received) is None,
        length is None ==> peer::unreserved(length, received) == Some(received),
{
}

}
