//! Owner counter wire fields, presence and refusal precedence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Problem {
    Invalid,
    TooLate,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded<A, B>(address: A, outcome: B) -> (Option<A>, Option<B>) {
    (Option::Some(address), Option::Some(outcome))
}

pub open spec fn field<T>(wire: Option<T>) -> Result<T, ()> {
    match wire { None => Err(()), Some(value) => Ok(value) }
}

pub(crate) open spec fn decision(valid: bool, bounded: bool) -> Result<(), Problem> {
    if !valid { Err(Problem::Invalid) } else if !bounded { Err(Problem::TooLate) } else { Ok(()) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == end, out.1 == close, out.2 == amount,
))]
pub(crate) fn add_fields(end: i64, close: i64, amount: u64) -> (i64, i64, u64) {
    (end, close, amount)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if valid { Ok(addition) } else { Err(()) },
))]
pub(crate) fn checked_addition<T>(valid: bool, addition: T) -> Result<T, ()> {
    if valid { Ok(addition) } else { Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == delay, out.1 == attempt,
))]
pub(crate) fn retry_fields(delay: u64, attempt: u32) -> (u64, u32) {
    (delay, attempt)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == revision, out.1 == Some(owner),
))]
pub(crate) fn header(revision: u64, owner: u32) -> (u64, Option<u32>) {
    (revision, Some(owner))
}

/// The current serving owner may differ from the address's owner. Only the explicit field names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Err) <==> owner is None,
    out matches Ok(pair) ==> pair.0 == revision && Some(pair.1) == owner,
))]
pub(crate) fn read_header(revision: u64, owner: Option<u32>) -> Result<(u64, u32), ()> {
    let serving = required(owner)?;
    Ok((revision, serving))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == encoded(address, outcome),
))]
pub(crate) fn envelope<A, B>(address: A, outcome: B) -> (Option<A>, Option<B>) {
    (Some(address), Some(outcome))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == field(wire),
))]
pub(crate) fn required<T>(wire: Option<T>) -> Result<T, ()> {
    match wire { Some(value) => Ok(value), None => Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decision(true, bounded),
))]
pub(crate) fn wait(bounded: bool) -> Result<(), Problem> {
    if bounded { Ok(()) } else { Err(Problem::TooLate) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decision(valid, bounded),
))]
pub(crate) fn settle(valid: bool, bounded: bool) -> Result<(), Problem> {
    if valid { wait(bounded) } else { Err(Problem::Invalid) }
}
