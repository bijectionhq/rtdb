//! Evidence needed to keep a loss certificate across an independent witness read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: loss_view
pub(super) enum Recheck {
    Changed,
    Regressed,
    Stable,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: loss_view = RTDB.System.RegionLoss.recheck
pub(super) open spec fn recheck_spec(head: bool, manifest: bool, writer: bool, cell: bool, before: i64, now: i64) -> Recheck {
    if head && manifest && writer {
        if cell && before <= now { Recheck::Stable } else { Recheck::Regressed }
    } else { Recheck::Changed }
}

// lean-link: loss_view = RTDB.System.RegionLoss.mayRequest
pub(super) open spec fn may_request(now: i64, requested: i64) -> bool {
    now < requested
}

// lean-link: loss_view = RTDB.System.RegionLoss.coversRequest
pub(super) open spec fn covers_request(same_loss: bool, requested: i64, recorded: i64) -> bool {
    same_loss && requested <= recorded
}
}

/// Movement of the cut takes precedence over a regression in the observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == recheck_spec(head, manifest, writer, cell, before, now),
        out is Stable <==> head && manifest && writer && cell && before <= now,
        out is Changed <==> !head || !manifest || !writer,
))]
pub(super) fn recheck(head: bool, manifest: bool, writer: bool, cell: bool, before: i64, now: i64) -> Recheck {
    if !head || !manifest || !writer { return Recheck::Changed; }
    if !cell || now < before { return Recheck::Regressed; }
    Recheck::Stable
}

/// This checks the admission before sending the fence.
/// A later object read still needs its own fresh keeper round.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> may_request(now, requested),
))]
pub(super) fn grant_live(now: i64, requested: i64) -> bool {
    requested > now
}

/// A concurrent renewal for the same loss may have extended the grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covers_request(same_loss, requested, recorded),
))]
pub(super) fn receipt_covers(same_loss: bool, requested: i64, recorded: i64) -> bool {
    same_loss && recorded >= requested
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fence_needs_a_live_request_and_can_return_a_renewal_for_that_loss() {
        assert!(!grant_live(0, 0));
        assert!(!grant_live(i64::MAX, i64::MIN));
        assert!(grant_live(i64::MIN, i64::MAX));
        assert!(receipt_covers(true, i64::MAX, i64::MAX));
        assert!(receipt_covers(true, -1, 0));
        assert!(!receipt_covers(true, 0, -1));
        assert!(!receipt_covers(false, i64::MIN, i64::MAX));
    }
}
