//! Composition of the production decisions across a writer turn and its observers.

use crate::{after_apply_step as apply, witness_registers_step as witness};
use vstd::prelude::*;

verus! {






proof fn only_a_failure_behind_the_write_needs_marking<T, E>(stands: bool, result: Result<T, E>)
    ensures
        (apply::partition(stands, result) is Err) <==> (stands && result is Err),
        apply::classified(if stands { apply::Write::Applied } else { apply::Write::Skipped }, result) is Ok
            <==> result is Ok,
{
}



proof fn a_register_never_reuses_a_version(current: u64, next: u64)
    requires witness::successor(Some(current)) == Some(next),
    ensures next > current, next > 0,
{
}

proof fn the_last_version_cannot_wrap()
    ensures witness::successor(Some(u64::MAX)) == None, witness::successor(None) == Some(1),
{
}

}
