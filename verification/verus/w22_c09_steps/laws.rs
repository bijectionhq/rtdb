//! Compositions of the shipped contracts at the boundaries of the six callers.

use vstd::prelude::*;

verus! {

/// Two spans in the order of the file leave a gap between them that covers neither.
proof fn a_gap_joins_two_spans(first_end: u64, start: u64)
    requires first_end <= start,
    ensures first_end + pages_step::between(first_end as int, start as int) == start,
{
}

/// A chunk that lies in the data covers neither the opening magic nor any byte of the footer.
proof fn a_chunk_keeps_off_the_footer(start: int, end: int, footer: int, at: int)
    requires pages_step::lies_in_data(start, end, footer), start <= at < end,
    ensures 4 <= at < footer,
{
}

/// A chunk with a dictionary starts at it, so its data never lie outside the chunk's front.
proof fn a_dictionary_opens_its_chunk(data: i64, dictionary: i64)
    requires pages_step::ordered(data, Some(dictionary)),
    ensures
        pages_step::first_byte(data, Some(dictionary)) == dictionary,
        pages_step::first_byte(data, Some(dictionary)) <= pages_step::first_byte(data, None),
{
}







}
