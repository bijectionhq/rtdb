//! Which writer a call about a publication is for.
//!
//! The Verus area `publication_writer` proves that a stage or an abandon that names a writer epoch reaches the writer of that
//! epoch and no other, and that no epoch stands between a Publish and its receipt.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The three calls about a publication.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Step {
    Stage,
    Publish,
    Abandon,
}

/// The epoch at which the writer is asked for. A Publish that was already decided is answered with its receipt, whichever
/// writer serves now, so its epoch is compared behind the receipt, when the writer orders it. The others have no receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        step is Publish ==> out is None,
        !(step is Publish) ==> out == named,
))]
pub(super) fn asks_at(step: Step, named: Option<u64>) -> Option<u64> {
    match step {
        Step::Publish => None,
        Step::Stage | Step::Abandon => named,
    }
}

/// Whether the writer that serves is the one that was asked for. It can change between the call and its answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (asked matches Some(epoch) ==> epoch == serving),
))]
pub(super) fn is_asked(asked: Option<u64>, serving: u64) -> bool {
    match asked {
        Some(epoch) => epoch == serving,
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_publish_asks_for_whichever_writer_serves() {
        for step in [Step::Stage, Step::Abandon] {
            assert!(!is_asked(asks_at(step, Some(4)), 5) && is_asked(asks_at(step, Some(5)), 5));
            assert!(is_asked(asks_at(step, None), 5));
        }
        assert!(is_asked(asks_at(Step::Publish, Some(4)), 5));
    }
}
