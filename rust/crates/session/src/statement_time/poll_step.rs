use super::settlement::{self, StepEnd};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Return the original future for settlement only after requesting cancellation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires completed is None ==> call_requires(cancel, (work,)),
    ensures match out {
        Ok(StepEnd::Finished(value)) => completed == Some(value),
        Ok(StepEnd::AfterCancellation(_)) => false,
        Err(future) => completed is None && future == pending && call_ensures(cancel, (work,), ()),
    },
))]
pub(super) fn after_cancel<T, F, W, C: FnOnce(W)>(
    completed: Option<T>, pending: F, work: W, cancel: C,
) -> Result<StepEnd<T>, F> {
    match settlement::cancel_pending(completed, work, cancel) {
        Some(end) => Ok(end),
        None => Err(pending),
    }
}
