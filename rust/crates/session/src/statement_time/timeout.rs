#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Elapsed time explains a cancellation only when the outcome of an earlier write is settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> cancelled && !prior_use_unknown,
))]
pub(super) fn report_timeout(prior_use_unknown: bool, cancelled: bool) -> bool {
    !prior_use_unknown && cancelled
}
