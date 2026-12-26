//! Whether staged writes extend the root of a read on one line.
//!
//! `verification/verus/w28_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the transaction `last`, given by its number and time, is the one at `tip`, given by its position and time.
pub open spec fn is_tip(last: Option<(i64, i64)>, tip: (u64, i64)) -> bool {
    last matches Some(last) && last.0 as int == tip.0 as int && last.1 == tip.1
}

/// Whether the staged writes end at a tip that is not the root's.
pub open spec fn extends(last: Option<(i64, i64)>, tip: (u64, i64), root: u64) -> bool {
    is_tip(last, tip) && tip.0 != root
}

}

/// Whether two heads folded the same newest restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tip == root))]
pub(crate) fn same_restore(tip: Option<u64>, root: Option<u64>) -> bool {
    match (tip, root) {
        (Some(tip), Some(root)) => tip == root,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

/// Whether a transaction number is that of a position. No negative number is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> transaction as int == position as int))]
pub(crate) fn names_position(transaction: i64, position: u64) -> bool {
    transaction >= 0 && transaction as u64 == position
}

/// Whether the last staged write is the transaction at the tip.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_tip(last, tip)))]
pub(crate) fn ends_at(last: Option<(i64, i64)>, tip: (u64, i64)) -> bool {
    match last {
        Some((transaction, time)) => names_position(transaction, tip.0) && time == tip.1,
        None => false,
    }
}

/// Whether the staged writes end at the tip, and the tip has left the root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> extends(last, tip, root)))]
pub(crate) fn is_extension(last: Option<(i64, i64)>, tip: (u64, i64), root: u64) -> bool {
    ends_at(last, tip) && tip.0 != root
}
