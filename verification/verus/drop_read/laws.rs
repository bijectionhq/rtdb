//! What a proven drop says about the register.

use crate::{contract::Law, drop_read::*};
use vstd::prelude::*;

verus! {

/// Without a register answer, both database names must agree and a memo must be empty.
/// The accepted terminal cut carries its original masking frontier and no retention hold.
fn plain_drop_preserves_the_cut(db: u128, last: Option<u128>, checkpoint: Option<u128>, memo: usize, cut: EndCut)
{
    let own = names_only(db, last, checkpoint);
    let shown = terminal(memo, cut);
    let end = judged::<u64>(HeadShown { own, shown }, None);
    assert(end is Ok <==> memo == 0 && (last matches Some(id) ==> id == db)
        && (checkpoint matches Some(id) ==> id == db));
    assert(end matches Ok(dropped) ==> dropped.cut == cut && dropped.retain_until is None);
}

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
