//! Admission of a database end request and the bounds of a paged restore chain.
//!
//! `verification/verus/w40_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a page of a restore chain says that it ends.
#[derive(Clone, Copy)]
pub(super) enum Told {
    /// The chain goes on at this marker.
    Marker(u64),
    Birth,
    /// The server keeps nothing older. `None` where it did not say up to where.
    Floor(Option<u64>),
}

/// What a reader does after a page.
#[derive(Clone, Copy)]
pub(super) enum Walked {
    On(u64),
    /// The walk is over, at the birth or at this floor.
    Ended(Option<u64>),
    Broken,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn after_page(from: u64, entries: usize, limit: usize, told: Told) -> Walked {
    if entries > limit { Walked::Broken } else {
        match told {
            Told::Marker(marker) => if marker < from { Walked::On(marker) } else { Walked::Broken },
            Told::Birth => Walked::Ended(None),
            Told::Floor(Some(position)) => Walked::Ended(Some(position)),
            Told::Floor(None) => Walked::Broken,
        }
    }
}

}

/// Where the walk goes from the page at `from`, which has `entries` of at most `limit`. A marker goes back, or it breaks the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == after_page(from, entries, limit, told),
    out matches Walked::On(marker) ==> marker < from,
))]
pub(super) fn walked(from: u64, entries: usize, limit: usize, told: Told) -> Walked {
    if entries > limit { return Walked::Broken; }
    match told {
        Told::Marker(marker) => if marker < from { Walked::On(marker) } else { Walked::Broken },
        Told::Birth => Walked::Ended(None),
        Told::Floor(floor) => match floor {
            Some(position) => Walked::Ended(Some(position)),
            None => Walked::Broken,
        },
    }
}

/// Whether a reply answers the one question that was asked, and no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> answers == 1))]
pub(super) fn is_single(answers: usize) -> bool {
    answers == 1
}

/// The pool answering an end challenge gets the account login only without a bearer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if bearer { None } else { login },
))]
pub(super) fn end_login<T>(bearer: bool, login: Option<T>) -> Option<T> {
    if bearer { None } else { login }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_bearer_prevents_the_login_from_replacing_it() {
        assert_eq!(super::end_login(true, Some(7)), None);
        assert_eq!(super::end_login(false, Some(7)), Some(7));
        assert_eq!(super::end_login::<u8>(false, None), None);
        assert_eq!(super::end_login::<u8>(true, None), None);
    }
}
