//! When a recorded turn stands, and what it holds of the lease time.
//!
//! `verification/verus/standing_turn` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the turn `sequence`, which lapses at `lapse`, stands at `now` under the incarnation that began at `incarnation`.
/// One that does not is over: its end is recorded, and no reopened book holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (sequence > incarnation && now.0 < lapse)))]
pub(super) fn stands(sequence: u64, lapse: i64, now: Timestamp, incarnation: u64) -> bool {
    sequence > incarnation && now.0 < lapse
}

/// The lease time a turn without a recorded end is charged: the lease it was granted, or what remains of it at `now` for a
/// record that does not name one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    granted matches Some(lease) ==> out == lease,
    granted is None ==> out == if now.0 < lapse { lapse - now.0 } else { 0 },
))]
pub(super) fn charge(granted: Option<u64>, lapse: i64, now: Timestamp) -> u64 {
    match granted {
        Some(lease) => lease,
        None => now.micros_until(Timestamp(lapse)),
    }
}
