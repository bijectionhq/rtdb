//! The lengths and counts by which an Arrow file divides into pages and column chunks.
//!
//! `verification/verus/w22_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A magic of six bytes padded to eight, the end marker of the stream, and the footer length with the closing magic.
pub open spec fn least_file() -> int { 2int * 8 + 10 }

#[verifier::opaque]
pub open spec fn total(counts: Seq<usize>) -> nat
    decreases counts.len(),
{
    if counts.len() == 0 { 0 } else { total(counts.drop_last()) + counts.last() as nat }
}

pub proof fn one_count_more(counts: Seq<usize>, at: int)
    requires 0 <= at < counts.len(),
    ensures total(counts.take(at + 1)) == total(counts.take(at)) + counts[at],
{
    reveal(total);
    assert(counts.take(at + 1).drop_last() =~= counts.take(at));
    assert(counts.take(at + 1).last() == counts[at]);
}

pub proof fn a_part_is_no_more(counts: Seq<usize>, at: int)
    requires 0 <= at <= counts.len(),
    ensures total(counts.take(at)) <= total(counts),
    decreases counts.len() - at,
{
    if at < counts.len() {
        one_count_more(counts, at);
        a_part_is_no_more(counts, at + 1);
    } else {
        assert(counts.take(at) =~= counts);
    }
}

}

/// Whether a file is long enough for its two magics and its footer length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> least_file() <= length))]
pub(crate) fn holds_frame(length: u64) -> bool { length >= 2 * 8 + 10 }

/// Whether a page still needs a chunk. A page without bytes has one of no length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> chunks == 0))]
pub(crate) fn lacks_chunk(chunks: usize) -> bool { chunks == 0 }

/// Two counts of buffers together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(sum) => sum == one + other,
    None => one + other > usize::MAX,
}))]
pub(crate) fn summed(one: usize, other: usize) -> Option<usize> {
    if one > usize::MAX - other { None } else { Some(one + other) }
}

/// The buffers of all fields together.
#[allow(clippy::indexing_slicing, reason = "The loop reads below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(sum) => sum == total(counts@),
    None => total(counts@) > usize::MAX,
}))]
pub(crate) fn total_buffers(counts: &[usize]) -> Option<usize> {
    let mut held = 0usize;
    let mut next = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(total);
        assert(total(counts@.take(0)) == 0);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= counts@.len(), held == total(counts@.take(next as int)),
        decreases counts@.len() - next,
    ))]
    while next < counts.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            one_count_more(counts@, next as int);
            a_part_is_no_more(counts@, next as int + 1);
        }
        match summed(held, counts[next]) {
            Some(sum) => held = sum,
            None => return None,
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(counts@.take(next as int) =~= counts@); }
    Some(held)
}

/// Whether the buffers of a message divide by column: the fields own just the `buffers` that it lists, and a chunk can number
/// each of its columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owned == Some(buffers) && columns <= u16::MAX))]
pub(crate) fn divides_by_column(owned: Option<usize>, buffers: usize, columns: usize) -> bool {
    match owned {
        Some(owned) => owned == buffers && columns <= u16::MAX as usize,
        None => false,
    }
}

/// Whether a buffer has bytes, so that a column can begin there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length > 0))]
pub(crate) fn holds_bytes(length: i64) -> bool { length > 0 }

/// A prepared block names the first page at its exact byte offset, if its page number fits on the wire.
#[allow(clippy::indexing_slicing, reason = "The search stops at the length of the page table.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(page) ==> (
            page < starts@.len() && starts@[page as int] == offset
            && forall|i: int| 0 <= i < page ==> #[trigger] starts@[i] != offset
        ),
        out is None ==> forall|i: int| 0 <= i < starts@.len() && i <= u32::MAX ==> #[trigger] starts@[i] != offset,
))]
pub(crate) fn prepared_page(starts: &[u64], offset: u64) -> Option<u32> {
    let mut page = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            page <= starts@.len(),
            forall|i: int| 0 <= i < page ==> #[trigger] starts@[i] != offset,
        decreases starts@.len() - page,
    ))]
    while page < starts.len() && page <= u32::MAX as usize {
        if starts[page] == offset {
            return Some(page as u32);
        }
        page += 1;
    }
    None
}

/// The number by which a chunk names its column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(number) => number == column,
    None => column > u16::MAX,
}))]
pub(crate) fn column_number(column: usize) -> Option<u16> {
    if column <= u16::MAX as usize { Some(column as u16) } else { None }
}
