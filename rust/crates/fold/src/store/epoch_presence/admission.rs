#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum PriorPresence {
    Keep,
    Drop,
    Refuse,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == PriorPresence::Keep) == (same_address && previous == incoming),
    (out == PriorPresence::Drop) == (same_address && previous < incoming && retired),
))]
pub(super) fn prior_presence(same_address: bool, previous: u64, incoming: u64, retired: bool) -> PriorPresence {
    if !same_address { return PriorPresence::Refuse; }
    if previous == incoming { PriorPresence::Keep }
    else if previous < incoming && retired { PriorPresence::Drop }
    else { PriorPresence::Refuse }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (purge && exact_settlement),
))]
pub(super) fn permits_owned_cleanup(purge: bool, exact_settlement: bool) -> bool {
    purge && exact_settlement
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!owned || metadata_only_backfill),
))]
pub(super) fn permits_unenrolled_rewrite(owned: bool, metadata_only_backfill: bool) -> bool {
    !owned || metadata_only_backfill
}
