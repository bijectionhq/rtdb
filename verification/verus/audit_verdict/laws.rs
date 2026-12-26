use crate::verdict::{Budget, EraseAudit};
use vstd::prelude::*;

verus! {

/// An audit that had to leave an object unread does not pass, whatever it read before and spends after.
fn an_unread_object_fails_the_pass(budget: Budget, audit: EraseAudit, pages: usize)
    requires budget.remaining == 0,
{
    let mut budget = budget;
    let admitted = budget.admit();
    assert(!admitted);
    budget.spend(pages);
    let _ = budget.admit();
    let mut audit = audit;
    audit.unfinished = budget.unfinished;
    let passed = audit.passed();
    assert(!passed);
}

/// A later successful admission cannot hide an unreadable row, even if the budget never ran out.
fn unreadable_units_block_a_pass(budget: Budget, audit: EraseAudit, pages: usize, later: usize) {
    let mut budget = budget;
    budget.leave_unread(pages);
    if budget.admit() { budget.spend(later); }
    let mut audit = audit;
    audit.unfinished = budget.unfinished;
    let passed = audit.passed();
    assert(!passed);
}

/// An audit that found something never passes, and one that neither passed nor failed left work unread.
fn a_finding_is_never_a_pass(audit: &EraseAudit) {
    let (passed, failed) = (audit.passed(), audit.failed());
    assert(!(passed && failed));
    assert(!passed && !failed ==> audit.unfinished);
}

}
