//! Who may take which id of the database's one allocator.
//!
//! Tables, schemas and definitions share the allocator, and artefacts name them by their id alone. So an id has one holder,
//! and only a table changes its id, for a higher one. `verification/verus/registry_ids` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a registry does with an id that a holder is said to have.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Adoption {
    /// The holder has this id already.
    Same,
    /// The holder takes the id, and gives back the one it had.
    Take,
    Refuse,
}

/// Whether a holder with the id `mine` may have `id`. `by` is whether the holder of `id` is that same one, or `None` for an
/// id that nobody holds. Only a holder that `renews` changes its id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Same <==> by == Some(true) && mine == Some(id),
    out is Take <==> by is None && (mine is None || (renews && mine->0 < id)),
))]
pub(super) fn adoption(mine: Option<u32>, id: u32, by: Option<bool>, renews: bool) -> Adoption {
    match (by, mine) {
        (Some(true), Some(held)) => if held == id { Adoption::Same } else { Adoption::Refuse },
        (Some(_), _) => Adoption::Refuse,
        (None, None) => Adoption::Take,
        (None, Some(held)) => if renews && held < id { Adoption::Take } else { Adoption::Refuse },
    }
}

/// The id that the allocator gives next: the first from `first` on that is not below its `mark` and is above the `highest`
/// id held. `None` where no id is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some ==> first <= out->0 && mark <= out->0 && (highest is Some ==> highest->0 < out->0),
    out is Some ==> out->0 == first || out->0 == mark || (highest is Some && out->0 == highest->0 + 1),
    out is None <==> highest == Some(u32::MAX),
))]
pub(super) fn next_id(first: u32, mark: u32, highest: Option<u32>) -> Option<u32> {
    let mut next = if first < mark { mark } else { first };
    if let Some(held) = highest {
        if held == u32::MAX { return None; }
        if next <= held { next = held + 1; }
    }
    Some(next)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_id_goes_to_one_holder_and_only_a_renewal_changes_it() {
        assert_eq!(adoption(Some(7), 7, Some(true), true), Adoption::Same);
        assert_eq!(adoption(None, 7, None, false), Adoption::Take);
        assert_eq!(adoption(Some(7), 9, None, true), Adoption::Take);
        assert_eq!(adoption(Some(7), 9, None, false), Adoption::Refuse, "a schema or a definition keeps its id");
        assert_eq!(adoption(Some(9), 7, None, true), Adoption::Refuse, "no table goes back to an older id");
        for (mine, renews) in [(None, false), (Some(3), true)] {
            assert_eq!(adoption(mine, 7, Some(false), renews), Adoption::Refuse);
        }
        assert_eq!((next_id(5, 0, None), next_id(5, 9, Some(7)), next_id(5, 6, Some(7))), (Some(5), Some(9), Some(8)));
        assert_eq!(next_id(5, 0, Some(u32::MAX)), None);
    }
}
