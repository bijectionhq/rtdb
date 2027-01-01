//! Which roots of a visited database keep an object, by whom the walk asks for. `verification/verus/fork_keeps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The roots of one database that count.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Counted {
    All,
    /// Only those that its open fork edges pin. They are read by its children and not by itself.
    ForkPins,
    Nothing,
}

/// `excluded`: the walk asks for a reader other than this database. `only_living`: it asks for one that is not disposed.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !excluded && !(only_living && disposed) ==> out is All,
    out is Nothing ==> only_living && disposed && !excluded,
    out is ForkPins ==> excluded,
))]
pub fn counted(excluded: bool, only_living: bool, disposed: bool) -> Counted {
    if excluded {
        Counted::ForkPins
    } else if only_living && disposed {
        Counted::Nothing
    } else {
        Counted::All
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match scope { Counted::All => Some(all), Counted::ForkPins => pins, Counted::Nothing => None },
))]
pub(crate) fn selected_roots<T>(scope: Counted, all: T, pins: Option<T>) -> Option<T> {
    match scope {
        Counted::All => Some(all),
        Counted::ForkPins => pins,
        Counted::Nothing => None,
    }
}
