// What a caller may conclude from the audits of one erase. A failure hides each earlier proof until an audit passes in a
// pass that had read the failure before it began.
use crate::audits::{Audits, answers_each};
use vstd::prelude::*;

verus! {

/// A failure that nothing answers hides the mask, the time and the pass of every audit that passed before it.
pub fn a_failure_hides_every_earlier_proof(audits: Audits, mask: [u8; 32], failed: [u8; 16])
    requires !audits.has_answered(failed),
{
    let mut audits = audits;
    audits.record_failed(failed);
    assert(audits.has_failed(failed) && !audits.has_answered(failed));
    let reached = audits.still_reached();
    let passed = audits.passed();
    let under = audits.passed_under(&mask);
    let at = audits.passed_at();
    assert(reached && !passed && !under && at is None);
}

/// An audit that passes in a pass which began before the failure was recorded brings nothing back. `began` is what that
/// pass had read.
pub fn an_audit_from_before_a_failure_answers_nothing(
    audits: Audits, mask: [u8; 32], failed: [u8; 16], at: i64, began: &[[u8; 16]],
)
    requires !audits.has_answered(failed), !began@.contains(failed),
{
    let mut audits = audits;
    audits.record_failed(failed);
    audits.record_passed(at, Some(mask), began);
    assert(audits.has_failed(failed) && !audits.has_answered(failed));
    let under = audits.passed_under(&mask);
    let settled = audits.passed_at();
    assert(!under && settled is None);
}

/// An audit that passes after it read every failure counts, so a failure cannot hold an erase for ever. The date is then no earlier
/// than that audit: an older one, from before the failure, never dates the erase again.
pub fn an_audit_that_read_every_failure_counts(audits: Audits, mask: [u8; 32], at: i64, began: &[[u8; 16]])
    requires forall|pass: [u8; 16]| #[trigger] audits.has_failed(pass) ==> began@.contains(pass),
{
    let mut audits = audits;
    audits.record_passed(at, Some(mask), began);
    let under = audits.passed_under(&mask);
    let settled = audits.passed_at();
    assert(under && settled is Some && settled->0 >= at);
}

/// The records of an erase are read in the order of their digests. What stands does not depend on that order.
pub fn the_order_of_the_records_is_irrelevant(
    left: Audits, right: Audits, failed: [u8; 16], at: i64, mask: [u8; 32], began: &[[u8; 16]],
)
    requires
        forall|pass: [u8; 16]| #[trigger] left.has_failed(pass) == right.has_failed(pass),
        forall|pass: [u8; 16]| #[trigger] left.has_answered(pass) == right.has_answered(pass),
{
    let mut left = left;
    let mut right = right;
    left.record_failed(failed);
    left.record_passed(at, Some(mask), began);
    right.record_passed(at, Some(mask), began);
    right.record_failed(failed);
    proof {
        assert forall|pass: [u8; 16]| #[trigger] left.has_failed(pass) implies right.has_failed(pass) by {}
        assert forall|pass: [u8; 16]| #[trigger] right.has_failed(pass) implies left.has_failed(pass) by {}
        assert forall|pass: [u8; 16]| #[trigger] left.has_answered(pass) == right.has_answered(pass) by {}
        if left.reached() {
            let pass = choose|pass: [u8; 16]| #[trigger] left.has_failed(pass) && !left.has_answered(pass);
            assert(right.has_failed(pass) && !right.has_answered(pass));
        }
        if right.reached() {
            let pass = choose|pass: [u8; 16]| #[trigger] right.has_failed(pass) && !right.has_answered(pass);
            assert(left.has_failed(pass) && !left.has_answered(pass));
        }
    }
    let first = left.still_reached();
    let second = right.still_reached();
    assert(first == second);
}

/// While an audit is owed for a pass that wrote, no answer names it.
pub fn an_unaudited_writer_owes_an_audit(audits: &Audits, writers: &[[u8; 16]], Ghost(at): Ghost<int>)
    requires 0 <= at < writers@.len(), !audits.has_answered(writers@[at]),
{
    let owed = audits.owed_after(writers);
    assert(owed);
}

/// A walk proves later roots only under an audit that came after `owed`, the passes that wrote or failed. One that is
/// missing from its `answers` takes the walk back.
pub fn a_walk_from_before_a_failure_counts_no_more(owed: &[[u8; 16]], answers: &[[u8; 16]], Ghost(at): Ghost<int>)
    requires 0 <= at < owed@.len(), !answers@.contains(owed@[at]),
{
    let counts = answers_each(owed, answers);
    assert(!counts);
}

/// Two erases are settled together only where the audits of both count.
pub fn a_joint_time_needs_both_audits(left: Audits, right: &Audits, failed: [u8; 16])
    requires right.has_failed(failed), !right.has_answered(failed),
{
    let mut left = left;
    left.settle_with(right);
    let at = left.passed_at();
    assert(at is None);
}

}
