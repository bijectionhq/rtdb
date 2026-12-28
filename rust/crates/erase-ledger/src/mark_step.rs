//! The one transition of a masking mark.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::join;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::join::{higher_mark, mark_covers};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a raise to `to` leaves in a register that holds `erase`: `None` where the mark is closed below it. The mark is
/// closed by one conditional write after the database's checked End, so an erase it does not cover can never land.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) == (closed && !mark_covers(erase, to)),
        out matches Some(next) ==> {
            &&& next == higher_mark(erase, to)
            &&& mark_covers(next, erase)
            &&& mark_covers(next, to)
            &&& closed ==> next == erase
        },
))]
pub(crate) fn raised(erase: Option<u64>, closed: bool, to: Option<u64>) -> Option<Option<u64>> {
    if join::reaches(erase, to) { return Some(erase); }
    if closed { None } else { Some(to) }
}

#[cfg(test)]
mod tests {
    use super::raised;

    #[test]
    fn a_mark_never_falls_and_a_closed_one_never_moves() {
        let marks = [None, Some(0), Some(7), Some(u64::MAX)];
        for erase in marks {
            for to in marks {
                assert_eq!(raised(erase, false, to), Some(erase.max(to)));
                assert_eq!(raised(erase, true, to), (to <= erase).then_some(erase));
            }
        }
    }
}
