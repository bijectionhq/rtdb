#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    broadcast use vstd::seq_lib::group_seq_properties;

    pub(crate) type ChunkLength<T> = spec_fn(T) -> nat;

    // lean-link: live_row_address = RTDB.Repr.Layout.LiveRowAddress.startsAreOrdered
    pub(crate) closed spec fn ordered_starts<T>(chunks: Seq<(u32, T)>) -> bool {
        forall |i: int, j: int| 0 <= i < j < chunks.len() ==>
            (#[trigger] chunks[i]).0 <= (#[trigger] chunks[j]).0
    }

    pub(crate) open spec fn chunk_end<T>(chunk: (u32, T), length: ChunkLength<T>) -> int {
        chunk.0 as int + length(chunk.1)
    }

    pub(crate) open spec fn contiguous<T>(
        chunks: Seq<(u32, T)>, rows: u32, length: ChunkLength<T>,
    ) -> bool {
        if chunks.len() == 0 {
            rows == 0
        } else {
            &&& chunks[0].0 == 0
            &&& (forall |index: int| 0 <= index < chunks.len() - 1 ==>
                chunk_end(#[trigger] chunks[index], length) == chunks[index + 1].0 as int)
            &&& chunk_end(chunks.last(), length) == rows as int
        }
    }

    proof fn starts_ordered_between<T>(
        chunks: Seq<(u32, T)>, rows: u32, length: ChunkLength<T>, left: int, right: int,
    )
        requires contiguous(chunks, rows, length), 0 <= left <= right < chunks.len(),
        ensures chunks[left].0 <= chunks[right].0,
        decreases right - left,
    {
        if left < right {
            starts_ordered_between(chunks, rows, length, left, right - 1);
            assert(chunk_end(chunks[right - 1], length) == chunks[right].0 as int);
        }
    }

    pub(crate) proof fn contiguous_starts_are_ordered<T>(
        chunks: Seq<(u32, T)>, rows: u32, length: ChunkLength<T>,
    )
        requires contiguous(chunks, rows, length),
        ensures ordered_starts(chunks),
    {
        assert forall |left: int, right: int| 0 <= left < right < chunks.len() implies
            (#[trigger] chunks[left]).0 <= (#[trigger] chunks[right]).0 by {
            starts_ordered_between(chunks, rows, length, left, right);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(address =>
    requires ordered_starts(chunks@),
    ensures match address {
        None => forall |i: int| 0 <= i < chunks@.len() ==> row < (#[trigger] chunks@[i]).0,
        Some((index, offset)) => {
            &&& index < chunks@.len()
            &&& chunks@[index as int].0 as int + offset as int == row as int
            &&& forall |i: int| 0 <= i <= index ==> (#[trigger] chunks@[i]).0 <= row
            &&& forall |i: int| index < i < chunks@.len() ==> row < (#[trigger] chunks@[i]).0
        },
    },
))]
pub(crate) fn last_started_chunk<T>(chunks: &[(u32, T)], row: u32) -> Option<(usize, u32)> {
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (chunk.0 <= row)))]
        |chunk: &(u32, T)| -> bool { chunk.0 <= row }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|chunk: (u32, T)| chunk.0 <= row) }
    let started = cut::partition_point(chunks, test);
    if started == 0 {
        return None;
    }
    let index = started - 1;
    Some((index, row - chunks[index].0))
}

#[cfg(test)]
mod tests {
    use super::last_started_chunk;

    #[test]
    fn search_selects_the_last_start_at_or_before_the_requested_row() {
        let upper = u32::MAX;
        let starts = [(1, ()), (1, ()), (3, ()), (3, ()), (upper - 1, ()), (upper, ())];
        for row in [0, 1, 2, 3, 4, upper - 2, upper - 1, upper] {
            for count in 0..=starts.len() {
                let chunks = &starts[..count];
                let expected = chunks.iter().enumerate().rev().find(|(_, (start, _))| *start <= row)
                    .map(|(index, (start, _))| (index, row - start));
                assert_eq!(last_started_chunk(chunks, row), expected);
            }
        }
    }
}
