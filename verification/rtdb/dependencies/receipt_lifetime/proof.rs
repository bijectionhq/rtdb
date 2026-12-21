#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_law;
extern crate self as rtdb_value;

// Mounted directly from Cargo and Lake's common Logkeeper commit by
// run_area.py --logkeeper-objects. No local model of the lease is used.
mod segment;
mod settlement;
mod acceptance;
mod head;
mod lease;
mod witnessed_time;
pub use witnessed_time::*;
pub use settlement::*;
pub use lease::*;
pub use segment::timer_precision;

#[path = "../../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../../rust/crates/value/src/lapse/deadline.rs"]
mod deadline;

#[path = "../../../../rust/crates/fold-persisted/src/history/witness.rs"]
mod witness;

#[path = "../../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;

#[path = "../../../../rust/crates/value/src/retry_identity/ledger.rs"]
mod ledger;

#[path = "../../../../rust/crates/reclaim/src/kernel_step.rs"]
mod kernel_step;

use timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// No shorter integral span is safe. Every later integral choice would
/// change the lapse observation at this very deadline.
fn tight_deadline(time: Timestamp, duration: (u64, u32), candidate: Timestamp) {
    if let Some(end) = deadline::arm(time, duration) {
        let now = deadline::expired_deadline(time, duration, Some(end));
        let later = deadline::lapsed(candidate, Some(end));
        assert(now == Some(end));
        assert(deadline::nanoseconds(duration) <= (end.0 as int - time.0) * 1_000);
        assert(candidate.0 < end.0 ==>
            (candidate.0 as int - time.0) * 1_000 < deadline::nanoseconds(duration));
        assert(candidate.0 > end.0 ==> !later);
    } else {
        assert((candidate.0 as int - time.0) * 1_000 < deadline::nanoseconds(duration));
    }
}

spec fn answers(time: Timestamp, duration: (u64, u32), floor: Option<Timestamp>) -> bool {
    deadline::due(time, duration, floor) is Some
}

/// Even if the caller asks only for the lapse bit, unequal finite
/// deadlines separate at the earlier one. All overflows are equivalent.
fn exact_clock_state(a: Timestamp, da: (u64, u32), b: Timestamp, db: (u64, u32)) {
    let x = deadline::arm(a, da);
    let y = deadline::arm(b, db);
    proof {
        if x == y {
            assert forall|w: Option<Timestamp>| #[trigger] answers(a, da, w) == answers(b, db, w) by {
                if let Some(lo) = w {}
            }
        } else {
            assert(answers(a, da, x) != answers(b, db, x) || answers(a, da, y) != answers(b, db, y));
        }
    }
}

/// A checkpoint can omit the obsolete log prefix, but not its strongest
/// widened time evidence. None is a missing floor, including at i64::MIN.
fn reopen_deadline(
    initial: Option<Timestamp>, next: Option<Timestamp>, ceiling: Timestamp, span: (u64, u32),
) {
    let mut folded = witness::HeadWitness(initial);
    if let Some(lo) = next { folded.witness(lo); }
    let recovered = witness::reopened(folded.persisted());
    let before = deadline::expired_deadline(ceiling, span, initial);
    let after = deadline::expired_deadline(ceiling, span, recovered.0);
    let added = deadline::expired_deadline(ceiling, span, next);
    assert(after == if before is Some { before } else { added });
    assert(after is Some ==> after == Some(Timestamp(deadline::fence(ceiling, span) as i64)));
}

/// The compactor, receipt reader and dropped-database hold use the same
/// cut as Logkeeper. A tombstone or a destroyed lineage also releases
/// the hold. Neither is evidence for expiration of a retry.
fn one_lapse(
    end: Timestamp, lower: Option<Timestamp>, upper: Timestamp, tombstone: bool, destroyed: bool,
) {
    let persisted = witness::HeadWitness(lower).persisted();
    let recovered = witness::reopened(persisted);
    let use_now = deadline::before(end, upper);
    let lease = deadline::lapsed(end, recovered.0);
    let retry = ledger::expired(Some(end), recovered.0);
    let hold = kernel_step::retention_hold_step(Some(end.0), tombstone, destroyed, persisted);
    let raw = witnessed_time::witness_passed(persisted, end.0);
    assert(lease == retry && retry == raw);
    assert(hold == if tombstone || destroyed || lease { None } else { Some(end.0) });
    assert(lease && use_now ==> (lower matches Some(lo) && upper.0 < lo.0));
}

}

fn main() {}
