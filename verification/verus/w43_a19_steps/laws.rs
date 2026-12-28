//! Consequences of the expiry ordering and spatial nullability rules.

use crate::query_w43_step::by_expiry;
use crate::scalar_id::ScalarId;
use crate::spatial_w43_step::measurement;
use vstd::prelude::*;

verus! {

proof fn expiry_key_domain(keys: usize, expires: bool, descending: bool)
    requires by_expiry(keys, expires, descending),
    ensures keys == 1, expires, !descending,
{
}

proof fn nullable_distance_domain(id: ScalarId)
    requires id is StDistance || id is SpatialDistance,
    ensures measurement(id),
{
}

}
