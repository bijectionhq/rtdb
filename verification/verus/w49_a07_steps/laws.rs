//! A pass can certify the roster only after a clean final page.
//! A secondary failure can confirm absence only when it leaves the primary decisive.

use crate::commit_reads_w49_step::{Progress, progress};
use crate::lineage_secrets_w49_step::{Failure, after_failure};
use vstd::prelude::*;

verus! {

proof fn only_transient_failures_leave_the_primary_decisive<E, T>(failure: Failure<E>, absent: T)
    requires after_failure(failure, absent) == Ok(absent),
    ensures failure == Failure::<E>::Busy || failure == Failure::<E>::Unavailable || failure == Failure::<E>::Unsettled,
{
}

proof fn complete_pass_needs_a_clean_end<T>(last: Option<T>, more: bool, missed: bool)
    ensures progress(last, more, missed) == Progress::<T>::End(true) <==> !more && !missed,
{
}

proof fn continuation_keeps_the_last_database<T>(last: Option<T>, more: bool, missed: bool, db: T)
    requires progress(last, more, missed) == Progress::Continue(db),
    ensures more, last == Some(db),
{
}

}
