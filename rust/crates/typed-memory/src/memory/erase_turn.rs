//! What an embedded member owes its ancestors' erases before it decides a write.
//!
//! An ancestor's erase masks this member's rows at once and gets a position on its history only once the member resolves
//! it. A write judged in between sees the erased row as gone and refunds nothing for it, and the resolution then finds the
//! row covered, so its bound stays charged for ever (`RTDB.Erase.SliceRefund`). So a member that owes an erase resolves
//! it first, after its own head and strictly before the write, or refuses the write.
//!
//! The Verus area `erase_turn` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EraseTurn {
    /// Every erase has its position: the write is decided now.
    Settled,
    /// The erases are resolved at this time, in microseconds, and the write is decided after it.
    At(i64),
    /// No time lies between what the member owes and the write. The write follows this time, or is refused.
    NoRoom(i64),
}

/// `owed` is the time of the latest ancestor erase that masks this member and has no position here yet, `head` the time
/// of its own newest commit and `write` the time of the write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Settled <==> owed is None,
        out matches EraseTurn::At(at) ==> owed->Some_0 <= at < write && (head matches Some(newest) ==> newest < at),
        out matches EraseTurn::NoRoom(at) ==> owed->Some_0 <= at && write <= at,
        out matches EraseTurn::At(at) ==> (at == owed->Some_0 || (head matches Some(h) && at as int == h as int + 1)),
        out matches EraseTurn::NoRoom(at) ==> (head matches Some(h) ==> h < at || (h == i64::MAX && at == h)),
        out matches EraseTurn::NoRoom(at) ==> (at == owed->Some_0 || (head matches Some(h) && (at as int == h as int + 1 || (h == i64::MAX && at == h)))),
))]
pub(super) fn erase_turn(owed: Option<i64>, head: Option<i64>, write: i64) -> EraseTurn {
    let Some(owed) = owed else { return EraseTurn::Settled };
    let at = match head {
        Some(newest) if owed <= newest => if newest == i64::MAX { i64::MAX } else { newest + 1 },
        _ => owed,
    };
    if at < write { EraseTurn::At(at) } else { EraseTurn::NoRoom(at) }
}
