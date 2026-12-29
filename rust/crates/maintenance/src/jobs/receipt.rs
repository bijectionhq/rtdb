//! A file that needs rewriting now must not hide another file's future
//! deadline. Compute both obligations in one scan of the same catalog.

#![allow(unexpected_cfgs)]

use {rtdb_domain::retry_identity::{earlier_horizon, expired}, rtdb_value::timestamp::Timestamp};

#[cfg(verus_keep_ghost)]
use {rtdb_domain::retry_identity::{Deadlines, column, reached}, vstd::prelude::*};

/// Independent obligations visible in one published receipt catalog.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ReceiptWork {
    pub rewrite_pending: bool,
    pub next_witness: Option<Timestamp>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ReceiptWork {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out.rewrite_pending, out.next_witness is None,))]
    fn default() -> Self {
        Self { rewrite_pending: false, next_witness: None }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn obligations<T>(
    files: Seq<T>, deadlines: Deadlines<T>, count: int, floor: Option<Timestamp>, work: ReceiptWork,
) -> bool {
    &&& work.rewrite_pending == (exists|i: int| 0 <= i < count
        && reached(deadlines(#[trigger] files[i]), floor))
    &&& !reached(work.next_witness, floor)
    &&& (work.next_witness is Some ==> exists|i: int| 0 <= i < count
        && deadlines(#[trigger] files[i]) == work.next_witness)
    &&& forall|i: int| 0 <= i < count && !reached(deadlines(#[trigger] files[i]), floor)
        && deadlines(files[i]) is Some ==> (work.next_witness matches Some(h)
            && h.0 <= deadlines(files[i])->Some_0.0)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|item: &T| #[trigger] call_requires(read, (item,)),
    ensures forall|deadlines: Deadlines<T>| #[trigger] column(read, deadlines)
        ==> obligations(files@, deadlines, files@.len() as int, floor, out),
))]
pub(super) fn from_summaries<T, Read: Fn(&T) -> Option<Timestamp>>(
    files: &[T], floor: Option<Timestamp>, read: Read,
) -> ReceiptWork {
    let mut work = ReceiptWork::default();
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= files@.len(),
            forall|item: &T| #[trigger] call_requires(read, (item,)),
            forall|deadlines: Deadlines<T>| #[trigger] column(read, deadlines)
                ==> obligations(files@, deadlines, at as int, floor, work),
        decreases files@.len() - at,
    ))]
    while at < files.len() {
        let horizon = read(&files[at]);
        if expired(horizon, floor) {
            work.rewrite_pending = true;
        } else {
            work.next_witness = earlier_horizon(work.next_witness, horizon);
        }
        at += 1;
    }
    work
}
