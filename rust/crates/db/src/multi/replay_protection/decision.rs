//! Admission of a recovered published cut and retention of a live replay hold.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[expect(dead_code, reason = "verified by the hosted_replay_custody Verus area, which retires it with its mechanism (inventory.tsv)")]
pub(crate) struct RetainedCut {
    pub head: u64,
    pub floor: u64,
    pub checkpoint: Option<u64>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (admitted matches Some(cut)
        && cut.floor > 0 && cut.floor as int - 1 <= cut.head as int
        && (match cut.checkpoint {
            Some(at) => cut.floor <= at <= cut.head,
            None => cut.floor == 1,
        })
        && cut.head == observed.head && cut.floor == observed.floor && cut.checkpoint == observed.checkpoint),
))]
#[expect(dead_code, reason = "verified by the hosted_replay_custody Verus area, which retires it with its mechanism (inventory.tsv)")]
pub(crate) fn admits_publication(admitted: Option<RetainedCut>, observed: RetainedCut) -> bool {
    let Some(cut) = admitted else { return false; };
    if cut.floor == 0 || cut.floor - 1 > cut.head {
        return false;
    }
    let has_checkpoint = match cut.checkpoint {
        Some(at) => cut.floor <= at && at <= cut.head,
        None => cut.floor == 1,
    };
    if !has_checkpoint { return false; }
    cut.head == observed.head && cut.floor == observed.floor && cut.checkpoint == observed.checkpoint
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (from <= through && (until matches Some(deadline) ==> lower < deadline)),
))]
pub(crate) fn blocks_trim(from: u64, until: Option<i64>, through: u64, lower: i64) -> bool {
    from <= through && match until {
        Some(deadline) => lower < deadline,
        None => true,
    }
}
