//! What the due of a Drop does with a head that no Drop has ended. Verus area `unfinished_drop`.
//!
//! A Drop reports its due before it is judged, so the due alone does not say that a Drop stands. The Drop marks the suspension
//! once it is judged. Without its due, a judged Drop that stopped would leave its database stopped, and nobody would hear of it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DropDue {
    /// The Drop can be under way.
    Wait,
    /// The Drop was judged and stopped. Only a repeat or an operator ends it.
    Left,
    /// The Drop was refused, or its suspension was lifted. The database owes no disposal.
    Refused,
}

/// `overdue`: no call works on a Drop for so long. `judged`: the mark of a judged Drop stands. No mark can stand on a
/// quarantined head, so there the due says nothing of it and goes on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // The due goes only where no judged Drop can stand.
    out is Refused ==> overdue && !quarantined && !judged,
    // An operator hears only of a Drop that was judged and that nobody works on.
    out is Left ==> overdue && judged,
    // A Drop that nobody works on is not waited for without a word.
    overdue && judged && !quarantined ==> out is Left,
    // A database that owes no disposal does not keep the due for ever.
    overdue && !judged && !quarantined ==> out is Refused,
))]
pub(super) fn drop_due(overdue: bool, quarantined: bool, judged: bool) -> DropDue {
    if !overdue || quarantined {
        DropDue::Wait
    } else if judged {
        DropDue::Left
    } else {
        DropDue::Refused
    }
}
