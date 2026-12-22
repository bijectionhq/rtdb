use crate::production::{chunk_end, contiguous, contiguous_starts_are_ordered, last_started_chunk, ChunkLength};
use vstd::prelude::*;

verus! {
type Iid = [u8; 16];
type IidChunk = (u32, Vec<Iid>);

pub(crate) open spec fn chunk_size() -> ChunkLength<Vec<Iid>> {
    |rows: Vec<Iid>| rows@.len()
}

// lean-link: live_iid_contents = RTDB.Repr.Layout.LiveRowAddress.addressesCell
pub(crate) open spec fn addresses_cell(start: nat, count: nat, row: nat, offset: int) -> bool {
    0 <= offset < count && start as int + offset == row as int
}

pub(crate) open spec fn owns(chunks: Seq<IidChunk>, row: u32, index: int, offset: int) -> bool {
    0 <= index < chunks.len() && addresses_cell(chunks[index].0 as nat, chunks[index].1@.len(), row as nat, offset)
}

pub(crate) open spec fn retained_iid(chunks: Seq<IidChunk>, row: u32) -> Iid {
    let (index, offset) = choose |index: int, offset: int| #[trigger] owns(chunks, row, index, offset);
    chunks[index].1@[offset]
}

pub(crate) fn locate_iid(chunks: &[IidChunk], rows: u32, row: u32)
    -> (at: (usize, u32, Iid))
    requires contiguous(chunks@, rows, chunk_size()), row < rows,
    ensures
        owns(chunks@, row, at.0 as int, at.1 as int),
        at.2 == chunks@[at.0 as int].1@[at.1 as int],
        at.2 == retained_iid(chunks@, row),
        forall |other: int, offset: int| #[trigger] owns(chunks@, row, other, offset) ==>
            other == at.0 as int && offset == at.1 as int,
{
    proof { contiguous_starts_are_ordered(chunks@, rows, chunk_size()); }
    let owner = last_started_chunk(chunks, row);
    if owner.is_none() {
        assert(chunks@.len() > 0);
        assert(chunks@[0].0 == 0);
        assert(false);
    }
    let (index, offset) = owner.unwrap();
    proof {
        let here = chunks@[index as int];
        if index + 1 < chunks@.len() {
            assert(chunk_end(here, chunk_size()) == chunks@[index as int + 1].0 as int);
        } else {
            assert(here == chunks@.last());
        }
        assert(row < chunk_end(here, chunk_size()));
        assert(owns(chunks@, row, index as int, offset as int));
        assert forall |other: int, cell: int| #[trigger] owns(chunks@, row, other, cell)
            implies other == index as int && cell == offset as int by {
            if other < index {
                assert(chunk_end(chunks@[other], chunk_size()) == chunks@[other + 1].0 as int);
                assert(chunks@[other + 1].0 <= row);
                assert(false);
            } else if other > index {
                assert(row < chunks@[other].0);
                assert(false);
            }
        }
        let (selected, cell) = choose |selected: int, cell: int|
            #[trigger] owns(chunks@, row, selected, cell);
        assert(selected == index as int && cell == offset as int);
    }
    (index, offset, chunks[index].1[offset as usize])
}
}
