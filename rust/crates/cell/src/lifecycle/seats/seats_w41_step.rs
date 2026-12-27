//! Which birth root names the lost database that a database continues.
//!
//! `verification/verus/w41_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the birth root of a parked database says of a loss. `T` names a database.
pub(super) enum Birth<T> {
    /// It was created empty, and names a predecessor that never flushed, if it continues one.
    Empty(Option<T>),
    /// It is a fork whose cut is the declared loss of `T`.
    LossFork(T),
    /// It is any other fork.
    Fork,
    /// It was imported, and names a predecessor in its own Cell, if it continues one. The source of a regional replacement was
    /// lost in another Cell and is none.
    Imported(Option<T>),
    /// It has a root of its own, so its birth is over.
    Grown,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn continued<T>(birth: Birth<T>) -> Option<T> {
    match birth {
        Birth::Empty(named) => named,
        Birth::LossFork(named) => Some(named),
        Birth::Imported(named) => named,
        Birth::Fork => None,
        Birth::Grown => None,
    }
}

}

/// The lost database that a database with this birth continues.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == continued(birth)))]
pub(super) fn predecessor<T>(birth: Birth<T>) -> Option<T> {
    match birth {
        Birth::Empty(lost) => lost,
        Birth::LossFork(lost) => Some(lost),
        Birth::Imported(lost) => lost,
        Birth::Fork => None,
        Birth::Grown => None,
    }
}
