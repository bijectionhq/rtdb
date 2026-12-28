//! The address of a row at the place of its key, and whether a stated address is that one.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{Place, placed::{addresses, at}};

#[cfg(verus_keep_ghost)]
verus! {
/// The address of a row whose address at `Home` is `home`. Any other place comes first in the address.
pub open spec fn address(place: Place, home: Seq<u8>) -> Seq<u8> {
    match place { Place::Home => home, Place::At(place) => place@ + home.subrange(0, 12) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == address(place, home@)))]
pub(super) fn of_row(place: Place, home: &[u8; 16]) -> [u8; 16] {
    match place { Place::Home => *home, Place::At(place) => at(place, home) }
}

/// Whether `stated` addresses a row of a table that is placed by another column. Where the caller knows the row's place, it
/// is that row's one address, and a row at `Home` has no stated one. Elsewhere only the row's own bytes are compared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match place {
        Some(Place::Home) => false,
        Some(known) => stated@ == address(known, home@),
        None => stated@.subrange(4, 16) == home@.subrange(0, 12),
    },
))]
pub(super) fn is_stated(place: Option<Place>, home: &[u8; 16], stated: &[u8; 16]) -> bool {
    match place {
        Some(Place::Home) => false,
        Some(Place::At(known)) => {
            let same = addresses(Some(known), home, stated);
            #[cfg(verus_keep_ghost)]
            proof! {
                if same { assert(stated@ =~= stated@.subrange(0, 4) + stated@.subrange(4, 16)); }
                if stated@ == address(Place::At(known), home@) {
                    assert(stated@.subrange(0, 4) =~= known@);
                    assert(stated@.subrange(4, 16) =~= home@.subrange(0, 12));
                }
            }
            same
        }
        None => addresses(None, home, stated),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_row_is_stated_by_the_address_of_its_place_alone() {
        let home: [u8; 16] = std::array::from_fn(|at| at as u8);
        let (here, there) = (Place::At([9; 4]), Place::At([8; 4]));
        assert_eq!(of_row(Place::Home, &home), home);
        assert!(is_stated(Some(here), &home, &of_row(here, &home)));
        assert!(!is_stated(Some(here), &home, &of_row(there, &home)));
        assert!(is_stated(None, &home, &of_row(there, &home)), "the place is not known");
        assert!(!is_stated(None, &[7; 16], &of_row(there, &home)));
        assert!(!is_stated(Some(Place::Home), &home, &home), "a row at Home has no stated address");
    }
}
