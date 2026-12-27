//! What a watch session does with its next command.
//!
//! A client names each subscription by an id. The Verus area `watch_commands` proves that no id opens twice, so a late
//! event of an ended subscription never passes for one of a new subscription.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WatchAsk {
    Subscribe,
    Unsubscribe,
    /// The command field is missing.
    Nothing,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WatchVerdict {
    /// The command opens a subscription, and its id is the highest one now.
    Opens,
    /// The command ends the subscription of its id, or finds it ended.
    Ends,
    /// The command has more bytes than this limit.
    PastLimit(usize),
    Invalid,
}

/// `high` is the highest id that the session has opened, or zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is PastLimit == (bytes > limit),
        out matches WatchVerdict::PastLimit(bound) ==> bytes > bound,
        out is Opens == (!(out is PastLimit) && ask is Subscribe && id > high),
        out is Ends == (!(out is PastLimit) && ask is Unsubscribe && 0 < id <= high),
))]
pub(super) fn watch_command(ask: WatchAsk, id: u64, high: u64, bytes: usize, limit: usize) -> WatchVerdict {
    if bytes > limit {
        return WatchVerdict::PastLimit(limit);
    }
    match ask {
        WatchAsk::Subscribe => if id > high { WatchVerdict::Opens } else { WatchVerdict::Invalid },
        WatchAsk::Unsubscribe => if id != 0 && id <= high { WatchVerdict::Ends } else { WatchVerdict::Invalid },
        WatchAsk::Nothing => WatchVerdict::Invalid,
    }
}
