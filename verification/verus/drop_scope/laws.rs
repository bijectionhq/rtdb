// Which log segments a writer lets go (`rtdb_writer` `FlushWriter::drop_prepared_segments`).
use crate::drop_scope::{Boundary, drop_end, drop_through, needed_by_no_one};
use vstd::prelude::*;

verus! {

/// The writer's own tail loses only segments that nobody needs, and the log then begins right after a root that the
/// register keeps.
pub fn the_tail_drop_ends_at_a_protected_root(boundaries: &[Boundary], covered: u64, read: u64)
{
    let limit = drop_end(covered, read);
    let through = drop_through(boundaries, limit);
    assert(through matches Some(end) ==> needed_by_no_one(end, covered, read)
        && exists|i: int| 0 <= i < boundaries@.len() && (#[trigger] boundaries@[i]).end == end && boundaries@[i].protected);
}

}
