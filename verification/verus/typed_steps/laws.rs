use crate::page_cut::ascending;
use crate::resume::{Resume, cursor, resume};
use vstd::prelude::*;

verus! {

/// A subscription over retained changes may reopen at its page cursor.
/// The next exclusive seek reads precisely the changes left off the page.
fn the_next_seek_starts_after_the_whole_page(
    positions: &[u64], limit: usize, floor: u64, after: u64, head: u64,
)
    requires
        ascending(positions@), limit > 0,
        forall|i: int| 0 <= i < positions@.len() ==> after < (#[trigger] positions@[i]) <= head,
{
    let start = resume(true, after, floor, head);
    if let Resume::Reads = start {
        let (count, next) = cursor(positions, limit, head);
        if count < positions.len() {
            assert(after < positions@[count - 1] <= head);
            assert(after < next);
        }
        assert(after <= next <= head);
        let follow = resume(true, next, floor, head);
        assert(follow is Reads);
        assert forall|i: int| 0 <= i < positions@.len() implies
            (count <= i <==> next < (#[trigger] positions@[i])) by {
            assert(positions@[i] <= head);
        }
    }
}

}
