//! Stock for optional publication descriptor fields. Stage and all
//! retirement paths must count the same bytes, even at varint boundaries.

#![allow(unexpected_cfgs)]

use super::pages::reference_bytes;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
const LEASE_BYTES: u64 = 1 + 8;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn width(n: int) -> int
    decreases n,
{
    if n < 128 { 1 } else { 1 + width(n / 128) }
}

pub(super) open spec fn message(length: Option<u64>) -> int {
    match length {
        None => 0,
        Some(n) => 1 + width(n as int) + n,
    }
}

pub(super) open spec fn total(
    body: u64, protected: bool, prefix: Option<u64>, fold: Option<u64>, leased: bool,
) -> int {
    (if protected { 75 * super::pages::references(body) } else { 0int })
        + message(prefix) + message(fold) + (if leased { 9int } else { 0int })
}

} // verus!

/// A present embedded message has a one-byte field tag, at least one
/// length byte and a payload that can itself be empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == message(length), out <= 2 * u64::MAX + 2,
))]
fn message_bytes(length: Option<u64>) -> u128 {
    let Some(n) = length else { return 0; };
    let mut left = n;
    let mut charge = 2 + n as u128;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            charge + left <= 2 * (n as int) + 2,
            charge + width(left as int) == 2 + (n as int) + width(n as int),
        decreases left,
    ))]
    while left >= 128 {
        left /= 128;
        charge += 1;
    }
    charge
}

/// The two embedded messages use tags 6 and 7. A present lease uses
/// the tag for field 8 and an sfixed64 value, independent of its date.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> total(body, protected, prefix, fold, leased) <= u64::MAX,
        out matches Some(n) ==> n == total(body, protected, prefix, fold, leased),
))]
pub(super) fn charge(
    body: u64, protected: bool, prefix: Option<u64>, fold: Option<u64>, leased: bool,
) -> Option<u64> {
    let references = if protected { reference_bytes(body) } else { 0 };
    let lease = if leased { LEASE_BYTES } else { 0 };
    let charge = references as u128 + message_bytes(prefix) + message_bytes(fold) + lease as u128;
    if charge > u64::MAX as u128 { None } else { Some(charge as u64) }
}

/// Renewing a present lease only changes the value of its existing field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if leased { 0int } else { 9int },
))]
pub(super) fn renewal_growth(leased: bool) -> u64 {
    if leased { 0 } else { LEASE_BYTES }
}
