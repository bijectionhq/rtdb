//! Cardinality and field order for the sole request-level pool target header (`x-rtdb-pool-target-bin`).
//! Mounted by Verus area `wire_rules`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a request's pool target metadata did not carry exactly one value.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SoleHeaderFault {
    Missing,
    Duplicate,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PoolField { Absent, Named, WrongLength }

/// The pool name consumes the entire tail of a database target.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is WrongLength <==> width as int != remaining as int,
    out is Absent <==> (width == 0 && remaining == 0),
    out is Named <==> (width as int == remaining as int && remaining > 0),
))]
pub(crate) fn pool_field_step(width: u8, remaining: usize) -> PoolField {
    if width as usize != remaining { return PoolField::WrongLength; }
    if remaining == 0 { PoolField::Absent } else { PoolField::Named }
}

/// Only a sole selector reaches the decoder, unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Ok(value) => first == Some(value) && second is None,
        Err(SoleHeaderFault::Missing) => first is None,
        Err(SoleHeaderFault::Duplicate) => first is Some && second is Some,
    },
))]
pub fn check_sole_header<T>(first: Option<T>, second: Option<T>) -> Result<T, SoleHeaderFault> {
    match (first, second) {
        (None, _) => Err(SoleHeaderFault::Missing),
        (Some(_), Some(_)) => Err(SoleHeaderFault::Duplicate),
        (Some(value), None) => Ok(value),
    }
}

/// A relay has one destination and a separate pool whose authorization it presents.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Selector<T> {
    Direct(T),
    Through { destination: T, home: T },
}

/// The destination is always the first field, even when both names are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match selector {
        Selector::Direct(pool) => out == (pool, None),
        Selector::Through { destination, home } => out == (destination, Some(home)),
    },
))]
pub fn selector_fields<T>(selector: Selector<T>) -> (T, Option<T>) {
    match selector {
        Selector::Direct(pool) => (pool, None),
        Selector::Through { destination, home } => (destination, Some(home)),
    }
}

/// Only an omitted home means direct routing. A malformed home keeps its refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match authorized {
        None => out == Ok(Selector::Direct(pool)),
        Some(Ok(home)) => out == Ok(Selector::Through { destination: pool, home }),
        Some(Err(error)) => out == Err(error),
    },
))]
pub fn read_selector<T, E>(pool: T, authorized: Option<Result<T, E>>) -> Result<Selector<T>, E> {
    match authorized {
        None => Ok(Selector::Direct(pool)),
        Some(Ok(home)) => Ok(Selector::Through { destination: pool, home }),
        Some(Err(error)) => Err(error),
    }
}
