//! What a recovering writer tells its callers and an operator, and how it counts the time.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which trouble the caller of a refused write hears of.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Hears {
    Recovery,
    Space,
    /// The refusal as it was.
    Refusal,
}

/// What an operator is told to do.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Advice {
    /// The refusal may pass by itself.
    Wait,
    /// The log was written under another replication policy.
    OtherPolicy,
    KeepAndReport,
}

/// Nanoseconds as the clock of a watch counts them. It stops at its greatest value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    nanos <= u64::MAX ==> out as int == nanos as int,
    nanos > u64::MAX ==> out == u64::MAX,
))]
pub(crate) fn clock_nanos(nanos: u128) -> u64 {
    if nanos <= u64::MAX as u128 { nanos as u64 } else { u64::MAX }
}

/// How long a recovery has lasted at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if since < at { at - since } else { 0 },
))]
pub(crate) fn lasted(at: u64, since: u64) -> u64 { at.saturating_sub(since) }

/// The whole seconds of a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == nanos as int / 1_000_000_000,
))]
pub(crate) fn whole_seconds(nanos: u64) -> u64 { nanos / 1_000_000_000 }

/// The end at which the predecessor of a segment that starts at `base` was sealed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    base > 0 ==> out + 1 == base,
    base == 0 ==> out == 0,
))]
pub(crate) fn sealed_end(base: u64) -> u64 { if base == 0 { 0 } else { base - 1 } }

/// Whether the writer has not served since it began to fail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (serves is None),
))]
pub(crate) fn still_fails(serves: Option<u64>) -> bool {
    match serves {
        Some(_) => false,
        None => true,
    }
}

/// Whether an operator was told of a recovery that has not ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (serves is None && told is Some),
))]
pub(crate) fn operator_knows(serves: Option<u64>, told: Option<u64>) -> bool {
    match told {
        Some(_) => still_fails(serves),
        None => false,
    }
}

/// What the caller hears. A writer that cannot recover frees no space either, so that goes first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Recovery <==> recovery,
    out is Space <==> space && !recovery,
))]
pub(crate) fn hears(recovery: bool, space: bool) -> Hears {
    if recovery { Hears::Recovery } else if space { Hears::Space } else { Hears::Refusal }
}

/// What to do about a refusal of the writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Wait <==> may_pass,
    out is OtherPolicy <==> replication_differs && !may_pass,
))]
pub(crate) fn advised(may_pass: bool, replication_differs: bool) -> Advice {
    if may_pass { Advice::Wait } else if replication_differs { Advice::OtherPolicy } else { Advice::KeepAndReport }
}

/// Whether the writer acknowledged all of the prefix, and no later writer cut it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (acknowledged == head && epoch >= prefix_epoch),
))]
pub(crate) fn serves_at_prefix(acknowledged: u64, head: u64, epoch: u64, prefix_epoch: u64) -> bool {
    acknowledged == head && epoch >= prefix_epoch
}

/// Whether another writer took the segment. A segment that answers unfenced now outweighs an older sign of a fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!unfenced && fence_seen),
))]
pub(crate) fn is_fenced(unfenced: bool, fence_seen: bool) -> bool { !unfenced && fence_seen }
