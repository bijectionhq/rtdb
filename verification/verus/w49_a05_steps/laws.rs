//! The first missing answer is unique, even when several probe components failed.

use crate::probe_w49_step::{Missing, reports};
use vstd::prelude::*;

verus! {

proof fn ready_exactly_when_all_answered(keepers: bool, heads: bool, keys: bool, missing: Option<Missing>)
    requires reports(keepers, heads, keys, missing),
    ensures missing.is_none() <==> keepers && heads && keys,
{
}

proof fn first_failure_is_unique(keepers: bool, heads: bool, keys: bool, a: Option<Missing>, b: Option<Missing>)
    requires reports(keepers, heads, keys, a), reports(keepers, heads, keys, b),
    ensures a == b,
{
}

}
