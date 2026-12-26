//! Compositions of the shipped contracts at the boundaries of the six callers.

use crate::{pages_step, pool_step, seal_step, selection_step, service_step};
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
fn windows_apart_stay_apart(ordered: bool, end: u128, start: u64, later: u64) {
    let first = pool_step::ordered_windows(ordered, end, start);
    let next = pool_step::ordered_windows(ordered, end, later);
    assert(first && start <= later ==> next);
    assert(end > u64::MAX ==> !first && !next);
}

fn a_certificate_answers_one_kind_of_read(exact: Option<bool>, certified: bool, count: usize) {
    let window = pool_step::scan_window(exact, certified, count);
    assert(window && certified ==> exact == Some(true) && count == 1);
    assert(window && !certified ==> exact is None);
}

fn a_seal_keeps_its_digest(digest: [u8; 32], expected: [u8; 32], finished: bool) {
    let fields = seal_step::seal_items();
    let accepted = seal_step::is_seal(fields);
    assert(accepted);
    match seal_step::finish_seal(finished, digest) {
        Some(carried) => {
            let bound = selection_step::attests(carried, expected);
            assert(finished && (bound <==> digest == expected));
        },
        None => assert(!finished),
    }
}

fn a_reused_oid_retains_its_name(oid: u32, same: bool, names: usize, ids: usize) {
    let allowed = selection_step::oid_stands(oid, Some(same));
    let complete = selection_step::one_oid_each(names, ids);
    assert((allowed && complete) <==> (oid > 0 && same && names == ids));
}

fn installation_cancellation_is_never_an_answer<T, E>() {
    let outcome = service_step::ending::<T, E>(None);
    assert(outcome is Lost);
}

}
