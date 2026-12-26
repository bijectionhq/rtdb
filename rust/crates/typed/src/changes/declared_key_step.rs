//! Declared key binding, cell projection, predecessor agreement and encoding failures.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Invalid {
    Undeclared,
    Cell,
    Encoding,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Violation {
    Invalid(Invalid),
    Changed,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn accepted<T>(value: T, fits: bool) -> Result<T, Invalid> {
    if !fits { Err(Invalid::Cell) } else { Ok(value) }
}

pub(crate) open spec fn comparison(equal: bool) -> Result<(), Violation> {
    if !equal { Err(Violation::Changed) } else { Ok(()) }
}

pub(crate) open spec fn evidence(prior: Result<bool, Invalid>) -> Result<(), Violation> {
    match prior {
        Ok(same) => comparison(same),
        Err(error) => Err(Violation::Invalid(error)),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match column { Some(found) => Ok(found), None => Err(Invalid::Undeclared) },
))]
pub(crate) fn declared<T>(column: Option<T>) -> Result<T, Invalid> {
    match column { Some(found) => Ok(found), None => Err(Invalid::Undeclared) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match column { Some(found) => Ok((table, found)), None => Err(Invalid::Undeclared) },
))]
pub(crate) fn binding<T, C>(table: T, column: Option<C>) -> Result<(T, C), Invalid> {
    match declared(column) {
        Ok(found) => Ok((table, found)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match cell { Some(value) => value, None => null },
))]
pub(crate) fn cell_or_null<T>(cell: Option<T>, null: T) -> T {
    match cell { Some(value) => value, None => null }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(value, fits),
))]
pub(crate) fn validated<T>(value: T, fits: bool) -> Result<T, Invalid> {
    if fits { Ok(value) } else { Err(Invalid::Cell) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == comparison(equal),
))]
pub(crate) fn unchanged(equal: bool) -> Result<(), Violation> {
    if equal { Ok(()) } else { Err(Violation::Changed) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == evidence(prior),
))]
pub(crate) fn predecessor(prior: Result<bool, Invalid>) -> Result<(), Violation> {
    match prior {
        Ok(same) => unchanged(same),
        Err(error) => Err(Violation::Invalid(error)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match bytes { Ok(data) => Ok(data), Err(_) => Err(Invalid::Encoding) },
))]
pub(crate) fn encoded<T, E>(bytes: Result<T, E>) -> Result<T, Invalid> {
    match bytes { Ok(data) => Ok(data), Err(_) => Err(Invalid::Encoding) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match why {
        Invalid::Undeclared => undeclared, Invalid::Cell => cell, Invalid::Encoding => encoding,
    },
))]
pub(crate) fn message<T>(why: Invalid, undeclared: T, cell: T, encoding: T) -> T {
    match why {
        Invalid::Undeclared => undeclared,
        Invalid::Cell => cell,
        Invalid::Encoding => encoding,
    }
}
