//! Within one key, a recorded time can hold multiple events. Reserve
//! bucket zero for unpositioned commits and keep every ordinal in it.

#![allow(unexpected_cfgs)]

use crate::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) type Key = (Timestamp, (u128, u64));

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn bucket(position: Option<(i64, u64)>) -> int {
    match position {
        None => 0,
        Some((tx, _)) => 1 + (tx as int - i64::MIN),
    }
}

pub(super) open spec fn ordinal(position: Option<(i64, u64)>, commit: u32) -> int {
    match position {
        None => commit as int,
        Some((_, n)) => n as int,
    }
}

} // verus!

/// The complete ordering key of one event. Transaction IDs are signed
/// and include the minimum and maximum representable values.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == system,
        out.1.0 == bucket(position),
        out.1.1 == ordinal(position, commit),
        out.1.0 <= 18446744073709551616int,
))]
pub(super) fn precedence(system: Timestamp, position: Option<(i64, u64)>, commit: u32) -> Key {
    let order = match position {
        None => (0, commit as u64),
        Some((transaction, ordinal)) => {
            let bucket = (transaction as i128 - i64::MIN as i128 + 1) as u128;
            (bucket, ordinal)
        }
    };
    (system, order)
}

/// Receipt positions and other version-only projections have no
/// transaction number for an unpositioned or negative source event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out > 0) <==> (transaction matches Some(t) && t > 0),
        transaction matches Some(t) ==> (t >= 0 ==> out == t),
))]
pub(super) fn transaction_version(transaction: Option<i64>) -> u64 {
    match transaction {
        Some(t) if t >= 0 => t as u64,
        _ => 0,
    }
}
