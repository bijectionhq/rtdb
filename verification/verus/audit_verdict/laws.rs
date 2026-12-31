use crate::verdict::{Budget, EraseAudit};
use vstd::prelude::*;

verus! {

/// An audit that had to leave an object unread does not pass, whatever it read before and spends after.
fn an_unread_object_fails_the_pass(budget: Budget, audit: EraseAudit, pages: usize)
    requires budget.remaining == 0,
{
    let mut budget = budget;
    let admitted = Budget::admit(&mut budget);
    assert(!admitted);
    budget.spend(pages);
    let _ = Budget::admit(&mut budget);
    let audit = budget.conclude(audit);
    let passed = audit.passed();
    assert(!passed);
}

/// A later successful admission cannot hide an unreadable row, even if the budget never ran out.
fn unreadable_units_block_a_pass(budget: Budget, audit: EraseAudit, pages: usize, later: usize) {
    let mut budget = budget;
    budget.leave_unread(pages);
    if Budget::admit(&mut budget) { budget.spend(later); }
    let audit = budget.conclude(audit);
    let passed = audit.passed();
    assert(!passed);
}

/// Finishing a pass can only narrow permission to publish its judgement.
fn finishing_preserves_findings_and_requires_complete_readings(budget: Budget, audit: EraseAudit) {
    let clear = audit.passed();
    let found = audit.failed();
    let report = budget.conclude(audit);
    let passed = report.passed();
    let failed = report.failed();
    assert(passed <==> (clear && !budget.unfinished));
    assert(failed == found);
}

/// An audit that found something never passes, and one that neither passed nor failed left work unread.
fn a_finding_is_never_a_pass(audit: &EraseAudit) {
    let (passed, failed) = (audit.passed(), audit.failed());
    assert(!(passed && failed));
    assert(!passed && !failed ==> audit.unfinished);
}

}
