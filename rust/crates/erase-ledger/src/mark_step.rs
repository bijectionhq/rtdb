//! The one transition of a masking mark.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// Whether a mark at `mark` covers the erase at `erase`. Every mark covers no erase at all.
    pub(crate) open spec fn covers(mark: Option<u64>, erase: Option<u64>) -> bool {
        erase matches Some(erase) ==> (mark matches Some(mark) && erase <= mark)
    }
}

/// What a raise to `to` leaves in a register that holds `erase`: `None` where the mark is closed below it. The mark is
/// closed by one conditional write after the database's checked End, so an erase it does not cover can never land.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) == (closed && !covers(erase, to)),
        out matches Some(next) ==> {
            &&& covers(next, erase)
            &&& covers(next, to)
            &&& next == erase || next == to
            &&& closed ==> next == erase
        },
))]
pub(crate) fn raised(erase: Option<u64>, closed: bool, to: Option<u64>) -> Option<Option<u64>> {
    let covered = match (erase, to) {
        (_, None) => true,
        (Some(erase), Some(to)) => to <= erase,
        (None, Some(_)) => false,
    };
    if covered { return Some(erase); }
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
