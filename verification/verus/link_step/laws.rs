//! Which packets of an archive page answer a read through a position.

use crate::{line::Lsn, seal_archive_step as step};
use vstd::prelude::*;

verus! {

/// Only the first packet of a page may start without a predecessor.
/// An exhausted position is different from the start of a page.
fn page_link(previous: u64, slot: u64, first: u64, last: u64, bound: u64) {
    let next = match Lsn(previous).next() {
        Some(at) => Some(at.0),
        None => None,
    };
    let initial = step::page_packet(None, slot, first, last, bound);
    let linked = step::page_packet(Some(next), slot, first, last, bound);
    assert(initial == (first == slot && last <= bound));
    assert(linked == (initial && previous + 1 == first));
}

/// Starting with the slot containing the requested position, the page never spends more than its allowance.
fn page_window(past_start: usize, past_end: usize, limit: usize)
    requires 0 < past_start <= past_end,
{
    let start = step::page_start(past_start);
    let end = step::page_end(start, past_end, limit);
    assert(start + 1 == past_start);
    assert(start <= end <= past_end && end <= start + limit);
    assert(end == past_end || end == start + limit);
}

/// The response stops at the first packet that reaches the requested position.
/// A page that ends earlier contributes every packet.
fn answer_prefix(ends: &[u64], through: u64) -> (count: usize)
    ensures
        count <= ends.len(),
        forall|i: int| 0 <= i < count - 1 ==> #[trigger] ends@[i] < through,
        count < ends.len() ==> count > 0 && ends@[count - 1] >= through,
{
    let mut i = 0usize;
    while i < ends.len()
        invariant
            i <= ends.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] ends@[j] < through,
        decreases ends.len() - i,
    {
        if step::page_complete(ends[i], through) { return i + 1; }
        i += 1;
    }
    i
}

}
