//! Where a held copy goes (`rtdb.data.v1.Hold`). A hold that says no place is no hold.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::needed::{present, Lack, Refused};

/// Where a copy under a hold goes: to one named place, or to the place of each erased version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Placement<'a> {
    At(&'a [u8]),
    Source,
}

/// Where the copies of a hold go, for the one who sends it and for the one who reads it. A hold that says no place is refused,
/// and an empty place is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(placement) ==> told == Some(placement),
    out is Err <==> (told is None || (told matches Some(Placement::At(place)) && place@.len() == 0)),
))]
pub fn placed(told: Option<Placement<'_>>) -> Result<Placement<'_>, Refused> {
    match present("hold.at", told)? {
        Placement::At(place) => {
            if place.is_empty() {
                return Err(Refused { field: "hold.place", lack: Lack::Missing });
            }
            Ok(Placement::At(place))
        }
        Placement::Source => Ok(Placement::Source),
    }
}
