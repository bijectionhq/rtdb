use crate::carried::{Instant, TransactionStatus};
use crate::characteristics::TxnCharacteristics;
use crate::clock::SessionClock;
use crate::phase::TxnState;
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

}
