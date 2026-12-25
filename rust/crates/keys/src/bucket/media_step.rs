//! Whether two key buckets and their wrapping keys forget a destroyed key in two regions.
//!
//! A replaced object leaves no readable copy only in a bucket that never kept versions, sends no copy elsewhere and locks
//! nothing. Two copies survive the loss of a region only in two regions. `verification/verus/media_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The settings of one bucket. A suspended versioning may still hold old versions, so it counts as one that was enabled.
#[derive(Clone, Copy)]
pub struct Settings {
    pub never_versioned: bool,
    pub replicated: bool,
    pub locked: bool,
}

/// What is wrong with a pair of buckets.
#[derive(Clone, Copy)]
pub struct Drift {
    pub primary: bool,
    pub replica: bool,
    pub one_region: bool,
}

/// The settings of one region's wrapping key.
#[derive(Clone, Copy)]
pub struct WrappingKey {
    pub multi_region: bool,
    pub enabled: bool,
    pub symmetric: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A replaced object leaves no readable copy.
pub open spec fn forgets(bucket: Settings) -> bool { bucket.never_versioned && !bucket.replicated && !bucket.locked }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.primary <==> !forgets(primary),
        out.replica <==> !forgets(replica),
        out.one_region == one_region,
))]
pub fn drift(primary: Settings, replica: Settings, one_region: bool) -> Drift {
    Drift { primary: keeps(primary), replica: keeps(replica), one_region }
}

/// Whether a replaced object may leave a copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !forgets(bucket)))]
fn keeps(bucket: Settings) -> bool { !bucket.never_versioned || bucket.replicated || bucket.locked }

/// Whether the key wraps for both regions now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (key.multi_region && key.enabled && key.symmetric)))]
pub fn wraps(key: WrappingKey) -> bool { key.multi_region && key.enabled && key.symmetric }
