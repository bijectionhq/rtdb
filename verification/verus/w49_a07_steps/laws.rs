//! A pass can certify the roster only after a clean final page.
//! A secondary failure can confirm absence only when it leaves the primary decisive.

use crate::lineage_secrets_w49_step::{Failure, after_failure};
use vstd::prelude::*;

verus! {

proof fn only_transient_failures_leave_the_primary_decisive<E, T>(failure: Failure<E>, absent: T)
    requires after_failure(failure, absent) == Ok(absent),
    ensures failure == Failure::<E>::Busy || failure == Failure::<E>::Unavailable || failure == Failure::<E>::Unsettled,
{
}

}
