use crate::production::{chunk_end, contiguous, contiguous_starts_are_ordered, last_started_chunk, ChunkLength};
use vstd::prelude::*;

verus! {

pub(crate) open spec fn payload_size() -> ChunkLength<u32> {
    |count: u32| count as nat
}

pub(crate) fn in_range_row_has_one_owner(chunks: &[(u32, u32)], rows: u32, row: u32)
    -> (owner: Option<(usize, u32)>)
    requires contiguous(chunks@, rows, payload_size()), row < rows,
    ensures
        owner is Some,
        owner is Some ==> {
            let (index, offset) = owner->Some_0;
            &&& index < chunks@.len()
            &&& offset < chunks@[index as int].1
            &&& chunks@[index as int].0 as int + offset as int == row as int
            &&& forall |i: int| 0 <= i < chunks@.len() && i != index ==>
                row < (#[trigger] chunks@[i]).0 || chunk_end(chunks@[i], payload_size()) <= row
        },
{
    proof {
        contiguous_starts_are_ordered(chunks@, rows, payload_size());
    }
    let owner = last_started_chunk(chunks, row);
    proof {
        if let Some((index, offset)) = owner {
            let here = chunks@[index as int];
            if index + 1 < chunks@.len() {
                assert(chunk_end(here, payload_size()) == chunks@[index as int + 1].0 as int);
            } else {
                assert(here == chunks@.last());
            }
            assert(row < chunk_end(here, payload_size()));
            assert(offset < here.1);
            assert forall |i: int| 0 <= i < chunks@.len() && i != index implies
                row < (#[trigger] chunks@[i]).0 || chunk_end(chunks@[i], payload_size()) <= row by {
                if i < index {
                    assert(chunk_end(chunks@[i], payload_size()) == chunks@[i + 1].0 as int);
                    assert(chunks@[i + 1].0 <= row);
                }
            }
        } else {
            assert(row < chunks@[0].0);
        }
    }
    owner
}

}
