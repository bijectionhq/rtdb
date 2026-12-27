//! How the walk over the segments that ask for a collection goes on.
//!
//! The walk keeps a place in a listing of the store, and such a place can expire. It is tried once more, and then the walk
//! begins again. `verification/verus/due_pass` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Place {
    Start,
    After,
    /// As `After`, and the last listing from there failed.
    Retry,
}

/// What a listing from the place answered.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Listed {
    /// Another page follows.
    More,
    Ended,
    Failed,
}

/// The place that is stored, and `None` where the stored one stays. `After` stands for the place that the listing named, and
/// `Retry` for the one that it was read from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        listed is More ==> out == Some(Place::After),
        listed is Ended ==> out == (if place is Start { None } else { Some(Place::Start) }),
        listed is Failed && place is Start ==> out.is_none(),
        listed is Failed && place is After ==> out == Some(Place::Retry),
        listed is Failed && place is Retry ==> out == Some(Place::Start),
))]
pub(crate) fn place_after(place: Place, listed: Listed) -> Option<Place> {
    match listed {
        Listed::More => Some(Place::After),
        Listed::Ended => match place {
            Place::Start => None,
            _ => Some(Place::Start),
        },
        Listed::Failed => match place {
            Place::Start => None,
            Place::After => Some(Place::Retry),
            Place::Retry => Some(Place::Start),
        },
    }
}

#[test]
fn an_expired_place_is_tried_once_more_and_then_left() {
    let fails = |place| place_after(place, Listed::Failed);
    assert_eq!([Place::Start, Place::After, Place::Retry].map(fails), [None, Some(Place::Retry), Some(Place::Start)]);
    assert_eq!((place_after(Place::Start, Listed::Ended), place_after(Place::Retry, Listed::Ended)), (None, Some(Place::Start)));
}
