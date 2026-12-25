//! Which roots of a visited database keep an object, by whom the walk asks for. `verification/verus/fork_keeps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The roots of one database that count.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
