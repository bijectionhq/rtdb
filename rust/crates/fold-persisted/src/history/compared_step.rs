//! How a part of a head that differs from a replay is told.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Told {
    Nothing,
    /// Each hold on history by itself.
    Holds,
    /// The name of the family.
    Family,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn telling(cut: bool, same: bool, holds: bool) -> Told {
    if cut || same { Told::Nothing } else if holds { Told::Holds } else { Told::Family }
}
}

/// The section of the cut also holds digests of other sections, which are compared themselves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == telling(cut, same, holds)))]
pub(crate) fn told_as(cut: bool, same: bool, holds: bool) -> Told {
    if cut || same {
        Told::Nothing
    } else if holds {
        Told::Holds
    } else {
        Told::Family
    }
}

/// Whether two heads keep superseded versions for different times.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> own != other))]
pub(crate) fn window_moved(own: u64, other: u64) -> bool {
    own != other
}
