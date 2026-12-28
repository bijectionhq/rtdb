//! Retirement boundaries, probe exclusions and release evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn retire_checkpoint_spec(owed: bool, through: u64, checkpoint: u64) -> bool {
    !(!owed && checkpoint <= through)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retire_checkpoint_spec(owed, through, checkpoint)))]
pub(super) fn retire_checkpoint(owed: bool, through: u64, checkpoint: u64) -> bool {
    owed || through < checkpoint
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn separate_batch_spec(named: usize, added: usize, limit: usize, shared: bool) -> bool {
    shared || named as int + added as int > limit as int
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == separate_batch_spec(named, added, limit, shared)))]
pub(super) fn separate_batch(named: usize, added: usize, limit: usize, shared: bool) -> bool {
    shared || named > limit || added > limit - named
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn claim_waits_spec(recorded: bool, leased: bool, changed: bool) -> bool {
    !(!recorded && !leased && !changed)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == claim_waits_spec(recorded, leased, changed)))]
pub(super) fn claim_waits(recorded: bool, leased: bool, changed: bool) -> bool {
    recorded || leased || changed
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn release_ring_spec(retired: bool, unopened: bool) -> bool {
    !(!retired && !unopened)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == release_ring_spec(retired, unopened)))]
pub(super) fn release_ring(retired: bool, unopened: bool) -> bool {
    retired || unopened
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn probe_upload_spec(expired: bool, disposed: bool, receipt: bool) -> bool {
    !(receipt && !expired && !disposed)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == probe_upload_spec(expired, disposed, receipt)))]
pub(super) fn probe_upload(expired: bool, disposed: bool, receipt: bool) -> bool {
    expired || disposed || !receipt
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn log_complete_spec(prepared: bool, gone: bool) -> bool {
    !(!prepared || !gone)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == log_complete_spec(prepared, gone)))]
pub(super) fn log_complete(prepared: bool, gone: bool) -> bool {
    prepared && gone
}

/// A catalog page can lose its key before its bytes are deleted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(!missing && !punctured)))]
// lean-link: erase_review = RTDB.Erase.Review.PageGone
pub(super) fn page_gone(missing: bool, punctured: bool) -> bool {
    missing || punctured
}

/// A blocked withdrawal warrants an alert only if an urgent erase has superseded objects waiting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(!late || !waiting || released)))]
// lean-link: erase_review = RTDB.Erase.Review.WarnCustody
pub(super) fn warn_custody(late: bool, waiting: bool, released: bool) -> bool {
    late && waiting && !released
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_puncture_counts_as_page_loss_before_deletion() {
        assert!(page_gone(false, true));
        assert!(page_gone(true, false));
        assert!(page_gone(true, true));
        assert!(!page_gone(false, false));
    }

    #[test]
    fn only_a_late_erase_waiting_for_custody_warns() {
        assert!(warn_custody(true, true, false));
        assert!(!warn_custody(false, true, false));
        assert!(!warn_custody(true, false, false));
        assert!(!warn_custody(true, true, true));
    }
}
