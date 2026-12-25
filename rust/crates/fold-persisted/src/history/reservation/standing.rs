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

/// What the book answers to a redemption.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Redeemed {
    /// No one redeemed the conflict: a first grant may be recorded.
    Fresh,
    /// The caller redeemed it, and gets the grant of its receipt.
    Replay,
    /// Another caller redeemed it, or the caller did with another attempt.
    Refused,
}

/// What a redemption by `principal` meets. `receipt` is the principal of the receipt that the conflict has, where the receipt
/// names one. `another` says that the caller redeemed the same predecessor with another attempt. A grant goes to nobody but
/// the caller it was made for, and a caller gets one for each conflict.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Replay <==> receipt == Some(Some(principal)),
    out is Fresh <==> receipt is None && !another,
))]
pub(super) fn redeemed(receipt: Option<Option<[u8; 32]>>, principal: [u8; 32], another: bool) -> Redeemed {
    match receipt {
        None => if another { Redeemed::Refused } else { Redeemed::Fresh },
        Some(None) => Redeemed::Refused,
        Some(Some(holder)) => {
            let same = holder == principal;
            #[cfg(verus_keep_ghost)]
            proof! {
                if vstd::std_specs::cmp::PartialEqSpec::eq_spec(&holder, &principal) {
                    assert(holder@ =~= principal@);
                }
                if holder@ == principal@ {
                    assert(holder =~= principal);
                }
            }
            if same { Redeemed::Replay } else { Redeemed::Refused }
        }
    }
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
