//! Idle owner call faults, job admission and captured databases.

use crate::{capture_step, jobs_step};
use vstd::prelude::*;

verus! {

/// A writer that was admitted has an entry that was read, whatever the error of a failed read is.
proof fn a_failed_read_admits_no_writer<E>(read: Result<bool, E>)
    requires jobs_step::admits(read),
    ensures read is Ok, read->Ok_0,
{
}

/// What stands among the other databases under the default's own name is never read.
proof fn no_other_entry_shadows_the_default<T>(default: T, one: Option<T>, other: Option<T>)
    ensures
        capture_step::meant(true, default, one) == capture_step::meant(true, default, other),
        capture_step::meant(true, default, one) is Some,
{
}

}
