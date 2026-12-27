//! Consequences of combining the decisions used when opening persisted state.

use crate::{body_w50_step as body, durable_roots_w50_step as roots, fork_child_w50_step as fork};
use vstd::prelude::*;

verus! {

/// Even an uncapped fork must clear its parent's cut on a fresh attempt.
proof fn uncapped_fork_still_checks_parent(time: i64, version: u64, root_time: i64, root_version: u64)
    requires
        time <= root_time,
        version <= root_version,
        !fork::capped(time, version, root_time, root_version, false),
    ensures
        time == root_time,
        version == root_version,
        roots::needs_cut(false, true),
{
}

/// A valid-time ceiling survives settlement even when no further cut check is due.
proof fn settled_fork_keeps_valid_time(time: i64, version: u64)
    ensures
        !roots::needs_cut(true, true),
        fork::capped(time, version, time, version, true),
{
}

/// A buffer accepted against two manifests has one addressable size.
proof fn accepted_body_has_one_size(actual: u64, first: u64, second: u64, limit: u64)
    requires body::fits(first, limit), body::exact(actual, first), body::exact(actual, second),
    ensures first == second, body::fits(actual, limit), body::fits(second, limit),
{
}

}
