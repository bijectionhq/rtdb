//! A Drop that stopped halfway is finished, told, or known not to stand.
use crate::drop_due_step::{DropDue, drop_due};
use crate::member_step::{MemberWork, Seen, member_work};
use vstd::prelude::*;

verus! {

/// The answer of an ordered Drop was lost, and the member has ended. Without the order nobody hears that something else ended
/// it, and with the order the receipt of that Drop answers.
fn a_lost_answer_is_not_told_as_the_work_of_another() {
    let repeat = member_work(true, true, Seen::Ended);
    let bare = member_work(true, false, Seen::Ended);
    assert(repeat is Drop);
    assert(bare is AskOrder);
}

/// The first call over a living member only suspends it, whoever makes it.
fn a_living_member_is_not_dropped_without_an_order(ordered: bool) {
    let work = member_work(ordered, false, Seen::Born);
    assert(work is Freeze);
}

/// Whatever the wait is, the due of a judged Drop is never given up.
fn a_judged_drop_keeps_its_due(overdue: bool, quarantined: bool) {
    let due = drop_due(overdue, quarantined, true);
    assert(!(due is Refused));
}

}
