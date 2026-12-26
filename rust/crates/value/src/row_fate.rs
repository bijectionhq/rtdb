//! What a work over a whole table does with one stored row.
//!
//! A cell that no reader decodes stays so, and every row beside it is sound. The work may not end without a word of the row, and
//! it may not go on as if the row were not there, were erased or held a default: a count would be short, and a search would miss
//! the row in silence. So the row is refused with its place, and whoever runs the work sets the file aside by that name or tells
//! an operator. A read that gave no answer says nothing of the cell.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the read of a row gave. `P` says where a cell lies that was not decoded, `E` why a read gave no answer.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowRead<P, E> {
    /// Every cell that the row shows was decoded.
    Whole,
    Unread(P),
    NoAnswer(E),
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowFate<P, E> {
    Taken,
    /// An erase or a cut hides the row, whatever its cells hold.
    Hidden,
    /// The work goes no further with the row, and tells this place.
    Refused(P),
    /// Nothing is known of the row, so the same read is made again.
    Again(E),
}

/// The fate of a row that the masks and the cut show or do not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        read matches RowRead::NoAnswer(why) ==> out == RowFate::<P, E>::Again(why),
        read matches RowRead::Unread(place) ==> (shown ==> out == RowFate::<P, E>::Refused(place)),
        out is Taken <==> read is Whole && shown,
        out is Hidden <==> !(read is NoAnswer) && !shown,
))]
pub fn row_fate<P, E>(read: RowRead<P, E>, shown: bool) -> RowFate<P, E> {
    match read {
        RowRead::NoAnswer(why) => RowFate::Again(why),
        RowRead::Unread(place) => if shown { RowFate::Refused(place) } else { RowFate::Hidden },
        RowRead::Whole => if shown { RowFate::Taken } else { RowFate::Hidden },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_shown_row_with_an_unread_cell_is_refused_by_its_place() {
        let fate = |read: RowRead<u8, u8>| [true, false].map(|shown| row_fate(match &read {
            RowRead::Whole => RowRead::Whole,
            RowRead::Unread(place) => RowRead::Unread(*place),
            RowRead::NoAnswer(why) => RowRead::NoAnswer(*why),
        }, shown));
        assert_eq!(fate(RowRead::Whole), [RowFate::Taken, RowFate::Hidden]);
        assert_eq!(fate(RowRead::Unread(7)), [RowFate::Refused(7), RowFate::Hidden]);
        assert_eq!(fate(RowRead::NoAnswer(9)), [RowFate::Again(9), RowFate::Again(9)]);
    }
}
