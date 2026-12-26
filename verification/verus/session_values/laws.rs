use crate::applied::head_covers;
use crate::carried::{Duration, Tick, TransactionStatus};
use crate::characteristics::TxnCharacteristics;
use crate::clock::SessionClock;
use crate::commit_result::CommitResult;
use crate::instant::Instant;
use crate::key::TransactionKey;
use crate::limit::Limit;
use crate::phase::TxnState;
use crate::stands::FailedBy;
use crate::stands::Stands;
use vstd::prelude::*;

verus! {

// LAW: a clock keeps the instant that it was fixed at, and one that was not fixed names none.
pub fn a_clock_keeps_its_instant(instant: Option<Instant>) {
    let clock = SessionClock::from_option(instant);
    let fixed = clock.is_fixed();
    let kept = clock.fixed();
    assert(kept == instant);
    assert(fixed == (instant is Some));
}

// LAW: a transaction that is declared read-only has no retry key.
pub fn a_read_only_transaction_has_no_key(declared: &TxnCharacteristics) {
    let reads = declared.is_read_only();
    let key = declared.key();
    assert(reads ==> key is None);
}

// LAW: what a client is told of its transaction, whether the transaction writes and how its basis stands are one phase.
pub fn a_client_hears_the_phase_that_stands(txn: &TxnState) {
    let open = txn.is_open();
    let status = txn.status();
    let stands = txn.stands();
    let reads = txn.is_read_only();
    let writes = txn.is_read_write();
    assert(open == !(status is Idle));
    assert((stands is Idle) == (status is Idle));
    assert((stands is Failed) == (status is Failed));
    assert((stands is Pinned) == (status is Reading));
    assert(writes == (status is Writing));
    assert(writes == (stands is Unopened || stands is Staged));
    assert(reads == (stands is Declared || stands is Pinned));
    assert(!(reads && writes));
}

// LAW: what one head covers, each later head covers too.
pub fn a_later_head_covers_what_an_earlier_one_did(head: TransactionKey, later: TransactionKey, requested: Instant)
    requires head.system_time.0 <= later.system_time.0,
{
    let covered = head_covers(Some(head), requested);
    let still_covered = head_covers(Some(later), requested);
    assert(covered ==> still_covered);
}

// LAW: a statement has not run out of its time when it starts, unless it was given none, and never comes back once it has.
pub fn a_statement_has_its_whole_time(limit: Option<Duration>, start: Tick, now: Tick, later: Tick)
    requires now.0 <= later.0, limit matches Some(limit) ==> limit.0 > 0,
{
    let limit = Limit::of(limit, start);
    let at_start = limit.lapsed(start);
    let lapsed = limit.lapsed(now);
    let still = limit.lapsed(later);
    assert(!at_start);
    assert(lapsed ==> still);
}

// LAW: a transaction tells what it failed by exactly while it has failed.
pub fn a_failure_has_a_reason(txn: &TxnState) {
    let by = txn.failed_by();
    let status = txn.status();
    assert(by is Some == status is Failed);
}

// LAW: a transaction that failed is open until it is rolled back, and one that was not open cannot fail.
pub fn a_failure_ends_no_transaction(txn: TxnState, by: FailedBy) {
    let mut txn = txn;
    let open = txn.is_open();
    txn.fail(by);
    let still_open = txn.is_open();
    let status = txn.status();
    assert(open == still_open);
    assert(open ==> status is Failed);
}

pub fn a_retained_refusal_requires_an_abort(result: &crate::outcome::TransactionResult) {
    let committed = result.committed();
    let refusal = result.retained_error();
    assert(committed ==> refusal is None);
    assert(refusal is Some ==> result is Aborted);
}

// LAW: a commit without a transaction committed nothing.
pub fn no_transaction_commits_nothing(result: &CommitResult) {
    let committed = result.committed();
    assert(result is NoTransaction ==> !committed);
}

}
