//! Where the pages of an Arrow file and the columns of one of its record batches begin.
//!
//! The pieces stand one behind the other and hold every byte once, whatever the file says of its blocks and buffers.
//! `verification/verus/arrow_page_cut` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a piece holds, by its place in the list that the caller gave, and its length. `None` is what lies between.
pub(super) type Piece = (Option<usize>, u64);

#[cfg(verus_keep_ghost)]
verus! {

#[verifier::opaque]
pub(super) open spec fn total(pieces: Seq<Piece>) -> int
    decreases pieces.len(),
{
    if pieces.len() == 0 { 0 } else { total(pieces.drop_last()) + pieces.last().1 }
}

/// Where piece `at` begins.
pub(super) open spec fn start_of(pieces: Seq<Piece>, at: int) -> int { total(pieces.take(at)) }

pub(super) open spec fn holds(pieces: Seq<Piece>, name: usize) -> bool {
    exists|at: int| 0 <= at < pieces.len() && #[trigger] pieces[at].0 == Some(name)
}

pub(super) proof fn one_piece_more(pieces: Seq<Piece>, next: Piece)
    ensures
        total(pieces.push(next)) == total(pieces) + next.1,
        start_of(pieces.push(next), pieces.len() as int) == total(pieces),
        forall|at: int| 0 <= at < pieces.len() ==> #[trigger] start_of(pieces.push(next), at) == start_of(pieces, at),
        forall|name: usize| holds(pieces, name) ==> #[trigger] holds(pieces.push(next), name),
        next.0 matches Some(name) ==> holds(pieces.push(next), name),
{
    let all = pieces.push(next);
    assert(all.drop_last() =~= pieces);
    assert(total(all) == total(pieces) + next.1) by { reveal(total); }
    assert(all.take(pieces.len() as int) =~= pieces);
    assert forall|at: int| 0 <= at < pieces.len() implies #[trigger] start_of(all, at) == start_of(pieces, at) by {
        assert(all.take(at) =~= pieces.take(at));
    }
    assert forall|name: usize| holds(pieces, name) implies #[trigger] holds(all, name) by {
        let at = choose|at: int| 0 <= at < pieces.len() && #[trigger] pieces[at].0 == Some(name);
        assert(all[at].0 == Some(name));
    }
    assert(all[pieces.len() as int] == next);
}

/// A piece that holds a block begins where the block does and is as long.
pub(super) open spec fn block_piece(blocks: Seq<(u64, u64)>, pieces: Seq<Piece>, at: int) -> bool {
    pieces[at].0 matches Some(block) ==> block < blocks.len() && start_of(pieces, at) == blocks[block as int].0
        && pieces[at].1 == blocks[block as int].1 - blocks[block as int].0
}

/// The blocks lie one behind the other in a file of `length` bytes.
pub(super) open spec fn in_order(blocks: Seq<(u64, u64)>, length: u64) -> bool {
    &&& forall|i: int| 0 <= i < blocks.len() ==> (#[trigger] blocks[i]).0 <= blocks[i].1 <= length
    &&& forall|i: int, j: int| 0 <= i < j < blocks.len() ==> (#[trigger] blocks[i]).1 <= (#[trigger] blocks[j]).0
}

/// Each piece behind the first holds a column, and begins where its first buffer does.
pub(super) open spec fn column_piece(starts: Seq<Option<u64>>, metadata: u64, pieces: Seq<Piece>, at: int) -> bool {
    (pieces[at].0 matches Some(column) && column < starts.len()
        && (starts[column as int] matches Some(start) && start_of(pieces, at) == metadata + start))
}

/// The columns begin in their order, inside a body of `body` bytes.
pub(super) open spec fn rises(starts: Seq<Option<u64>>, body: u64) -> bool {
    &&& forall|i: int| 0 <= i < starts.len() ==> ((#[trigger] starts[i]) matches Some(start) ==> start <= body)
    &&& forall|i: int, j: int| 0 <= i < j < starts.len()
        ==> ((#[trigger] starts[i]) matches Some(a) ==> ((#[trigger] starts[j]) matches Some(b) ==> a <= b))
}

#[verifier::opaque]
pub(super) open spec fn sum(lengths: Seq<u32>) -> int
    decreases lengths.len(),
{
    if lengths.len() == 0 { 0 } else { sum(lengths.drop_last()) + lengths.last() }
}

}

/// Cuts a file at its blocks. `None` where they overlap or pass its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    in_order(blocks@, length) ==> out is Some,
    out matches Some(pieces) ==> {
        &&& total(pieces@) == length
        &&& forall|at: int| 0 <= at < pieces@.len() ==> #[trigger] block_piece(blocks@, pieces@, at)
        &&& forall|block: usize| block < blocks@.len() ==> #[trigger] holds(pieces@, block)
    },
))]
pub(super) fn cut_file(blocks: &[(u64, u64)], length: u64) -> Option<Vec<Piece>> {
    let mut pieces: Vec<Piece> = Vec::new();
    let mut end = 0u64;
    let mut block = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(total(pieces@) == 0) by { reveal(total); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            block <= blocks@.len(), end <= length, total(pieces@) == end,
            end == (if block == 0 { 0 } else { blocks@[block - 1].1 }),
            forall|at: int| 0 <= at < pieces@.len() ==> #[trigger] block_piece(blocks@, pieces@, at),
            forall|held: usize| held < block ==> #[trigger] holds(pieces@, held),
        decreases blocks@.len() - block,
    ))]
    while block < blocks.len() {
        let (from, to) = blocks[block];
        #[cfg(verus_keep_ghost)]
        proof! {
            if in_order(blocks@, length) {
                assert(blocks@[block as int].0 <= blocks@[block as int].1 <= length);
                if block > 0 { assert(blocks@[block - 1].1 <= blocks@[block as int].0); }
            }
        }
        if from < end || to < from || to > length { return None; }
        if from > end {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = pieces@; }
            pieces.push((None, from - end));
            #[cfg(verus_keep_ghost)]
            proof! {
                one_piece_more(before, (None, (from - end) as u64));
                assert forall|at: int| 0 <= at < pieces@.len() implies #[trigger] block_piece(blocks@, pieces@, at) by {
                    if at < before.len() { assert(block_piece(blocks@, before, at)); }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = pieces@; }
        pieces.push((Some(block), to - from));
        #[cfg(verus_keep_ghost)]
        proof! {
            one_piece_more(before, (Some(block), (to - from) as u64));
            assert forall|at: int| 0 <= at < pieces@.len() implies #[trigger] block_piece(blocks@, pieces@, at) by {
                if at < before.len() { assert(block_piece(blocks@, before, at)); }
            }
        }
        end = to;
        block += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = pieces@; }
    pieces.push((None, length - end));
    #[cfg(verus_keep_ghost)]
    proof! {
        one_piece_more(before, (None, (length - end) as u64));
        assert forall|at: int| 0 <= at < pieces@.len() implies #[trigger] block_piece(blocks@, pieces@, at) by {
            if at < before.len() { assert(block_piece(blocks@, before, at)); }
        }
    }
    Some(pieces)
}

/// Cuts a record batch at the first buffer of each column. `starts` holds these places in the body, and nothing for a
/// column without bytes. The first piece is the metadata and what stands in front of the first column. `None` where the
/// columns do not begin in their order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    rises(starts@, body) && metadata + body <= u64::MAX ==> out is Some,
    out matches Some(pieces) ==> {
        &&& total(pieces@) == metadata + body
        &&& pieces@.len() > 0 && pieces@[0].0 is None
        &&& forall|at: int| 1 <= at < pieces@.len() ==> #[trigger] column_piece(starts@, metadata, pieces@, at)
        &&& forall|column: usize| column < starts@.len() && starts@[column as int] is Some ==> #[trigger] holds(pieces@, column)
    },
))]
pub(super) fn cut_record(metadata: u64, body: u64, starts: &[Option<u64>]) -> Option<Vec<Piece>> {
    if body > u64::MAX - metadata { return None; }
    let mut pieces: Vec<Piece> = Vec::new();
    // The piece that is still open, where it begins in the page, and where the last column begins in the body.
    let mut open: Option<usize> = None;
    let mut opened = 0u64;
    let mut last = 0u64;
    let mut column = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(total(pieces@) == 0) by { reveal(total); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            column <= starts@.len(), metadata + body <= u64::MAX, last <= body, total(pieces@) == opened,
            open is None <==> pieces@.len() == 0,
            open is None ==> opened == 0 && last == 0,
            open matches Some(held) ==> held < column && starts@[held as int] == Some(last) && opened == metadata + last,
            pieces@.len() > 0 ==> pieces@[0].0 is None,
            forall|at: int| 1 <= at < pieces@.len() ==> #[trigger] column_piece(starts@, metadata, pieces@, at),
            forall|held: usize| held < column && starts@[held as int] is Some
                ==> open == Some(held) || #[trigger] holds(pieces@, held),
        decreases starts@.len() - column,
    ))]
    while column < starts.len() {
        if let Some(start) = starts[column] {
            #[cfg(verus_keep_ghost)]
            proof! {
                if rises(starts@, body) {
                    assert(starts@[column as int] == Some(start));
                    if let Some(held) = open { assert(starts@[held as int] == Some(last)); }
                }
            }
            if start < last || start > body { return None; }
            let begins = metadata + start;
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = pieces@; }
            pieces.push((open, begins - opened));
            #[cfg(verus_keep_ghost)]
            proof! {
                one_piece_more(before, (open, (begins - opened) as u64));
                assert forall|at: int| 1 <= at < pieces@.len() implies #[trigger] column_piece(starts@, metadata, pieces@, at) by {
                    if at < before.len() { assert(column_piece(starts@, metadata, before, at)); }
                }
            }
            open = Some(column);
            opened = begins;
            last = start;
        }
        column += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = pieces@; }
    pieces.push((open, metadata + body - opened));
    #[cfg(verus_keep_ghost)]
    proof! {
        one_piece_more(before, (open, (metadata + body - opened) as u64));
        assert forall|at: int| 1 <= at < pieces@.len() implies #[trigger] column_piece(starts@, metadata, pieces@, at) by {
            if at < before.len() { assert(column_piece(starts@, metadata, before, at)); }
        }
    }
    Some(pieces)
}

/// The lengths of the chunks of `length` bytes. A chunk states its length in 32 bits, so a long piece has several.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    sum(out@) == length,
    forall|i: int| 0 <= i < out@.len() ==> 0 < #[trigger] out@[i],
    forall|i: int| 0 <= i < out@.len() - 1 ==> #[trigger] out@[i] == u32::MAX,
))]
pub(super) fn chunk_lengths(length: u64) -> Vec<u32> {
    let mut lengths: Vec<u32> = Vec::new();
    let mut left = length;
    #[cfg(verus_keep_ghost)]
    proof! { assert(sum(lengths@) == 0) by { reveal(sum); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            sum(lengths@) + left == length,
            forall|i: int| 0 <= i < lengths@.len() ==> 0 < #[trigger] lengths@[i],
            forall|i: int| 0 <= i < lengths@.len() - 1 ==> #[trigger] lengths@[i] == u32::MAX,
            left > 0 && lengths@.len() > 0 ==> lengths@[lengths@.len() - 1] == u32::MAX,
        decreases left,
    ))]
    while left > 0 {
        let take = if left < u32::MAX as u64 { left as u32 } else { u32::MAX };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = lengths@; }
        lengths.push(take);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(lengths@.drop_last() =~= before);
            assert(sum(lengths@) == sum(before) + take) by { reveal(sum); }
        }
        left -= take as u64;
    }
    lengths
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_cut_at_its_blocks() {
        assert_eq!(cut_file(&[(8, 20), (20, 30), (40, 40)], 50),
            Some(vec![(None, 8), (Some(0), 12), (Some(1), 10), (None, 10), (Some(2), 0), (None, 10)]));
        assert_eq!((cut_file(&[(8, 20), (19, 30)], 50), cut_file(&[(8, 51)], 50), cut_file(&[(8, 7)], 50)), (None, None, None));
    }

    #[test]
    fn a_batch_is_cut_at_its_columns() {
        assert_eq!(cut_record(10, 50, &[None, Some(8), None, Some(24)]), Some(vec![(None, 18), (Some(1), 16), (Some(3), 26)]));
        assert_eq!((cut_record(10, 0, &[]), cut_record(10, 5, &[Some(6)])), (Some(vec![(None, 10)]), None));
        assert_eq!(cut_record(10, 50, &[Some(8), Some(7)]), None);
    }

    #[test]
    fn a_long_piece_has_several_chunks() {
        let most = u64::from(u32::MAX);
        assert_eq!((chunk_lengths(0), chunk_lengths(most), chunk_lengths(most + 1)), (vec![], vec![u32::MAX], vec![u32::MAX, 1]));
    }
}
