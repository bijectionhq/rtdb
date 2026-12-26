//! What the open lines of an erase wait for, which relatives they name, and what a failed read of an ended issuer says.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whom the open lines of one erase wait for.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Open {
    pub issuer: bool,
    pub pass: bool,
    pub elsewhere: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn either(one: Open, other: Open) -> Open {
    Open {
        issuer: one.issuer || other.issuer,
        pass: one.pass || other.pass,
        elsewhere: one.elsewhere || other.elsewhere,
    }
}

pub open spec fn none_open() -> Open {
    Open { issuer: false, pass: false, elsewhere: false }
}

pub open spec fn other_than(issuer: u128, named: Option<u128>) -> Option<u128> {
    match named {
        Some(database) => if database == issuer { None } else { Some(database) },
        None => None,
    }
}

pub open spec fn read_or_absent<T, E>(read: Result<T, E>, absent: bool) -> Result<Option<T>, E> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(error) => if absent { Ok(None) } else { Err(error) },
    }
}
}

/// An erase without an open line waits for nobody.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == none_open(),
))]
pub(crate) fn nothing_open() -> Open {
    Open { issuer: false, pass: false, elsewhere: false }
}

/// One more line never ends what an earlier one waits for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == either(held, found),
))]
pub(crate) fn joined(held: Open, found: Open) -> Open {
    Open {
        issuer: held.issuer || found.issuer,
        pass: held.pass || found.pass,
        elsewhere: held.elsewhere || found.elsewhere,
    }
}

/// The database that a line names, where it is not the issuer itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == other_than(issuer, named),
))]
pub(crate) fn relative(issuer: u128, named: Option<u128>) -> Option<u128> {
    match named {
        Some(database) => if database != issuer { Some(database) } else { None },
        None => None,
    }
}

/// Only an error that says that nothing is there reads as absence. Any other one ends the pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == read_or_absent(read, absent),
))]
pub(crate) fn unless_absent<T, E>(read: Result<T, E>, absent: bool) -> Result<Option<T>, E> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(error) => if absent { Ok(None) } else { Err(error) },
    }
}

/// A lost log has an end only with the deadline of the last lease on its keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match deadline {
        Some(until) => out == Some((end, until)),
        None => out is None,
    },
))]
pub(crate) fn settled_end<T>(end: u64, deadline: Option<T>) -> Option<(u64, T)> {
    match deadline {
        Some(until) => Some((end, until)),
        None => None,
    }
}
