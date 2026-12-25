//! Which value a row takes where the branches of an expression were each evaluated for some of the rows. The Verus area is
//! `branch_pieces`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `pick` is a place at which a piece holds `row`, where the first piece has the number `first`.
pub open spec fn named(pieces: Seq<&[usize]>, pick: (usize, usize), first: int, row: int) -> bool {
    first <= pick.0 && pick.0 - first < pieces.len() && pick.1 < pieces[pick.0 - first]@.len()
        && pieces[pick.0 - first]@[pick.1 as int] == row
}

/// No piece before `piece` holds `row`, nor does `piece` before `offset`.
pub open spec fn unseen(pieces: Seq<&[usize]>, piece: int, offset: int, row: int) -> bool {
    forall|q: int, i: int| 0 <= q < pieces.len() && 0 <= i < pieces[q]@.len() && (q < piece || q == piece && i < offset)
        ==> #[trigger] pieces[q]@[i] != row
}

/// The piece `q` holds at `i` a row that the batch does not have.
pub open spec fn stray(pieces: Seq<&[usize]>, q: int, i: int, len: int) -> bool {
    0 <= q < pieces.len() && 0 <= i < pieces[q]@.len() && pieces[q]@[i] >= len
}

/// What is known of a pick once the pieces were read up to `offset` in `piece`: source 0 says that the row was not met.
pub open spec fn settled(pieces: Seq<&[usize]>, piece: int, offset: int, pick: (usize, usize), row: int) -> bool {
    if pick.0 == 0 { unseen(pieces, piece, offset, row) } else { named(pieces, pick, 1, row) }
}

}

/// For each of `len` rows the source and the offset of its value. `pieces` are the rows of each branch, in the order of its
/// values. With `spare`, source 0 is a null that a row of no piece takes, and the pieces follow it. Without, the pieces are the
/// sources, and a row of no piece is refused, since it would take the value of another row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(picks) ==> picks@.len() == len && forall|row: int| 0 <= row < len ==>
            named(pieces@, #[trigger] picks@[row], if spare { 1 } else { 0 }, row)
                || spare && picks@[row] == (0usize, 0usize) && unseen(pieces@, pieces@.len() as int, 0, row),
        out is None ==> (exists|q: int, i: int| #[trigger] stray(pieces@, q, i, len as int))
            || !spare && exists|row: int| 0 <= row < len && #[trigger] unseen(pieces@, pieces@.len() as int, 0, row),
))]
#[allow(clippy::indexing_slicing, reason = "Each index stands below a length that was read.")]
pub fn picks(len: usize, pieces: &[&[usize]], spare: bool) -> Option<Vec<(usize, usize)>> {
    let mut picks: Vec<(usize, usize)> = Vec::with_capacity(len);
    let mut row = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= len,
            picks@.len() == row,
            forall|k: int| 0 <= k < row ==> #[trigger] picks@[k] == (0usize, 0usize),
        decreases len - row,
    ))]
    while row < len {
        picks.push((0, 0));
        row += 1;
    }
    let mut piece = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            piece <= pieces@.len(),
            picks@.len() == len,
            forall|k: int| 0 <= k < len ==> settled(pieces@, piece as int, 0, #[trigger] picks@[k], k),
            forall|k: int| 0 <= k < len && (#[trigger] picks@[k]).0 == 0 ==> picks@[k].1 == 0,
        decreases pieces@.len() - piece,
    ))]
    while piece < pieces.len() {
        let rows = pieces[piece];
        let mut offset = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                piece < pieces@.len(), pieces@.len() <= usize::MAX,
                rows@ == pieces@[piece as int]@,
                offset <= rows@.len(),
                picks@.len() == len,
                forall|k: int| 0 <= k < len ==> settled(pieces@, piece as int, offset as int, #[trigger] picks@[k], k),
                forall|k: int| 0 <= k < len && (#[trigger] picks@[k]).0 == 0 ==> picks@[k].1 == 0,
            decreases rows@.len() - offset,
        ))]
        while offset < rows.len() {
            let row = rows[offset];
            if row >= len {
                #[cfg(verus_keep_ghost)]
                proof! { assert(stray(pieces@, piece as int, offset as int, len as int)); }
                return None;
            }
            picks[row] = (piece + 1, offset);
            offset += 1;
        }
        piece += 1;
    }
    if spare { return Some(picks); }
    let mut row = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= len,
            picks@.len() == len,
            forall|k: int| 0 <= k < row ==> named(pieces@, #[trigger] picks@[k], 0, k),
            forall|k: int| row <= k < len ==> settled(pieces@, pieces@.len() as int, 0, #[trigger] picks@[k], k),
            !spare,
        decreases len - row,
    ))]
    while row < len {
        let (source, offset) = picks[row];
        if source == 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(unseen(pieces@, pieces@.len() as int, 0, row as int)); }
            return None;
        }
        picks[row] = (source - 1, offset);
        row += 1;
    }
    Some(picks)
}

/// For each of `len` rows the value that was computed for it, or `None`. Value number `k` is that of the row `places[k]`.
/// Refused where a value has no row, a row no value, or a place lies past the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(rows) ==> rows@.len() == len && places@.len() == values@.len() && forall|row: int| 0 <= row < len ==>
            match #[trigger] rows@[row] {
                Some(value) => exists|k: int| 0 <= k < places@.len() && #[trigger] places@[k] == row && values@[k] == value,
                None => forall|k: int| 0 <= k < places@.len() ==> #[trigger] places@[k] != row,
            },
        out is None ==> places@.len() != values@.len()
            || exists|k: int| 0 <= k < places@.len() && #[trigger] places@[k] >= len,
))]
#[allow(clippy::indexing_slicing, reason = "Each index stands below a length that was read.")]
pub fn spread<V>(len: usize, places: &[usize], values: Vec<V>) -> Option<Vec<Option<V>>> {
    if places.len() != values.len() { return None; }
    let mut rows: Vec<Option<V>> = Vec::with_capacity(len);
    let mut row = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= len,
            rows@.len() == row,
            forall|k: int| 0 <= k < row ==> #[trigger] rows@[k] is None,
        decreases len - row,
    ))]
    while row < len {
        rows.push(None);
        row += 1;
    }
    let mut left = values;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            rows@.len() == len,
            left@.len() <= values@.len(),
            places@.len() == values@.len(),
            forall|k: int| 0 <= k < left@.len() ==> #[trigger] left@[k] == values@[k],
            forall|row: int| 0 <= row < len ==> match #[trigger] rows@[row] {
                Some(value) => exists|k: int| 0 <= k < places@.len() && #[trigger] places@[k] == row && values@[k] == value,
                None => forall|k: int| left@.len() <= k < places@.len() ==> #[trigger] places@[k] != row,
            },
        decreases left@.len(),
    ))]
    while left.len() > 0 {
        let k = left.len() - 1;
        let row = places[k];
        if row >= len { return None; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(left@[k as int] == values@[k as int]); }
        rows[row] = left.pop();
    }
    Some(rows)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.)
    #[test]
    fn each_row_takes_the_value_that_its_branch_gave_for_it() {
        assert_eq!(picks(4, &[&[1, 3], &[0, 2]], false), Some(vec![(1, 0), (0, 0), (1, 1), (0, 1)]));
        assert_eq!(picks(3, &[&[2]], true), Some(vec![(0, 0), (0, 0), (1, 0)]));
        assert_eq!(picks(0, &[], false), Some(vec![]));
    }

    /// (Unrun.)
    #[test]
    fn a_row_without_a_value_is_refused_and_not_given_another_rows() {
        assert_eq!(picks(3, &[&[0], &[2]], false), None);
        assert_eq!(picks(2, &[&[0, 0]], false), None);
        assert_eq!(picks(2, &[&[2]], true), None);
    }

    /// (Unrun.)
    #[test]
    fn a_value_goes_to_the_row_that_it_was_computed_for() {
        assert_eq!(spread(4, &[1, 3], vec!['a', 'b']), Some(vec![None, Some('a'), None, Some('b')]));
        assert_eq!(spread(2, &[0, 1], vec!['a']), None);
        assert_eq!(spread(2, &[2], vec!['a']), None);
    }
}
