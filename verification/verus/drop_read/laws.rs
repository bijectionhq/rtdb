//! What a proven drop says about the register.

use crate::{contract::Law, drop_read::*};
use vstd::prelude::*;

verus! {

/// A database that a decision ended counts as dropped only when its register named the drop of that decision, and then with
/// the retention time on record.
proof fn a_decision_needs_its_own_drop<T>(goal: DropRead, dropped: Dropped<T>)
    requires
        needs_record(goal.head.shown),
        <DropRead as Law<TerminalDrop, Option<Recorded<T>>, Result<Dropped<T>, NotDropped>>>::meets(goal, Ok(dropped)),
    ensures
        goal.head.own,
        exists|record: Recorded<T>| #[trigger] on_record(goal.database, Some(record)) && record.this_head
            && record.retain_until == dropped.retain_until,
{
    let record = choose|record: Option<Recorded<T>>| #[trigger] on_record(goal.database, record)
        && told(goal.head, record, Ok(dropped));
    assert(on_record(goal.database, Some(record->0)));
}

}
