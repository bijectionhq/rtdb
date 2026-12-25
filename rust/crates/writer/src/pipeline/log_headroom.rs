//! What an append may add to the retained log: a ceiling per class, and the stock it leaves.
//!
//! `verification/verus/log_headroom` mounts this file; the link area `log_headroom` proves `ceiling` equal to Lean
//! `RTDB.Writer.LogHeadroom.ceiling` and `stocked` to `RTDB.Writer.RecordCharge.admitWord`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The classes with a ceiling of their own, lowest first.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: log_headroom
pub enum Rung {
    Client,
    Control,
    Settlement,
    Flush,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The headroom kept between two rungs of a log of `total` bytes.
// lean-link: log_headroom = RTDB.Writer.LogHeadroom.reserve
pub open spec fn reserve(total: u64) -> nat {
    if (total as nat) / 16 < 4096 { (total as nat) / 16 } else { 4096 }
}

// lean-link: log_headroom = RTDB.Writer.LogHeadroom.ceiling
pub open spec fn ceiling(total: u64, rung: Rung) -> int {
    match rung {
        Rung::Client => total - (total as nat) / 4,
        Rung::Control => total - 3 * reserve(total),
        Rung::Settlement => total - 2 * reserve(total),
        Rung::Flush => total - reserve(total),
    }
}

/// The stock after a group of `bytes`, or `None` where the group waits.
// lean-link: log_headroom = RTDB.Writer.RecordCharge.admitWord
pub open spec fn stocked(quota: Option<u64>, held: u64, bytes: u64, rung: Rung) -> Option<int> {
    match quota {
        Some(total) => if (bytes == 0 || held + bytes <= ceiling(total, rung)) && held + bytes <= u64::MAX {
            Some(held + bytes)
        } else { None },
        None => if held + bytes <= u64::MAX { Some(held + bytes) } else { None },
    }
}

} // verus!

/// The most a log of `total` bytes may hold after an append on `rung`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ceiling(total, rung), out <= total))]
pub fn limit(total: u64, rung: Rung) -> u64 {
    let sixteenth = total / 16;
    let reserve = if sixteenth < 4096 { sixteenth } else { 4096 };
    match rung {
        Rung::Client => total - total / 4,
        Rung::Control => total - 3 * reserve,
        Rung::Settlement => total - 2 * reserve,
        Rung::Flush => total - reserve,
    }
}

/// The stock once a group of `bytes` joins the `held` ones, or `None` when it must wait for a flush.
/// Only the group's sealed records are charged: no extra headroom is reserved beyond the ceiling of its rung.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> stocked(quota, held, bytes, rung) is None,
        out matches Some(next) ==> stocked(quota, held, bytes, rung) == Some(next as int),
))]
pub fn stock(quota: Option<u64>, held: u64, bytes: u64, rung: Rung) -> Option<u64> {
    if let Some(total) = quota {
        let most = limit(total, rung);
        let room = if held < most { most - held } else { 0 };
        if bytes > room { return None; }
    }
    held.checked_add(bytes)
}
