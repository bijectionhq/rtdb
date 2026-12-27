//! A Drop that stopped halfway is finished, or known not to stand.
use crate::drop_due_step::{DropDue, drop_due};
use vstd::prelude::*;

verus! {

/// Whatever the wait is, the due of a judged Drop is never given up.
fn a_judged_drop_keeps_its_due(overdue: bool, quarantined: bool) {
    let due = drop_due(overdue, quarantined, true);
    assert(!(due is Refused));
}

}
