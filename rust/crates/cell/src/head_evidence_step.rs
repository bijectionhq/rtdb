//! What the name of a routed database says of it, and what its disposal recorded.
//!
//! `verification/verus/w18_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the name of a routed database says of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum NameStanding {
    Serves,
    /// The route does not name the pool yet, and the caller asks again.
    Moving,
    Gone,
}

/// Whether disposal recorded a drop. `drop` is none where it recorded no end, and else says that the end is a drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> drop == Some(true)))]
pub(crate) fn is_recorded_drop(drop: Option<bool>) -> bool {
    match drop {
        Some(drop) => drop,
        None => false,
    }
}

/// `own` is none where the name serves no database, and else says that it serves this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Moving <==> moving,
        out is Serves <==> !moving && own == Some(true),
        out is Gone <==> !moving && own != Some(true),
))]
pub(crate) fn name_standing(moving: bool, own: Option<bool>) -> NameStanding {
    if moving {
        return NameStanding::Moving;
    }
    match own {
        Some(true) => NameStanding::Serves,
        Some(false) | None => NameStanding::Gone,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HeadRead {
    Retired(u64),
    Departure,
    Local,
}

/// A recorded end takes precedence over departure and keeps its exact log position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match end {
        Some(position) => out == HeadRead::Retired(position),
        None => out == if left { HeadRead::Departure } else { HeadRead::Local },
    },
))]
pub(super) fn head_read_step(end: Option<u64>, left: bool) -> HeadRead {
    match end {
        Some(position) => HeadRead::Retired(position),
        None if left => HeadRead::Departure,
        None => HeadRead::Local,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_terminal_position_survives_departure() {
        assert!(matches!(head_read_step(Some(9), true), HeadRead::Retired(9)));
        assert!(matches!(head_read_step(None, true), HeadRead::Departure));
        assert!(matches!(head_read_step(None, false), HeadRead::Local));
    }
}
