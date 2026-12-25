//! What a pair of buckets without a fault does.

use crate::media_step::{Settings, drift, forgets};
use vstd::prelude::*;

verus! {

/// Two buckets without a fault forget a replaced object in two regions.
fn a_pair_without_a_fault_forgets(primary: Settings, replica: Settings, one_region: bool)
{
    let found = drift(primary, replica, one_region);
    if !found.primary && !found.replica && !found.one_region {
        assert(forgets(primary) && forgets(replica) && !one_region);
    }
}

}
