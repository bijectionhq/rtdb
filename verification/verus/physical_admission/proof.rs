//! Finite admission revisions and the debt left by an unanswered create.
//! The provider must apply each replacement to exactly the sampled tag.
#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/unit-store/src/retirement/admission.rs"]
mod admission;
use admission::{Admission, Change, Closing, RecoveryTarget};
use vstd::prelude::*;

verus! {
spec fn sends(gate: Admission) -> nat {
    match gate { Admission::Open { sends, .. } => sends as nat, _ => 0 }
}

spec fn consumed(gate: Admission) -> nat {
    match gate { Admission::Open { revision, sends, .. } => revision as nat + sends as nat, _ => 0 }
}

spec fn target(gate: Admission) -> RecoveryTarget {
    match gate {
        Admission::Open { target, .. } | Admission::Closed { target } => target,
        _ => RecoveryTarget::Local,
    }
}

// Delivery of every answer consumes exactly the prepaid revisions.
// Each iteration assumes one new, definite response to a pending send.
fn drain(start: Admission) -> (out: Admission)
    requires start.valid(), start is Open,
    ensures
        out.valid(), out is Open, sends(out) == 0,
        consumed(out) == consumed(start), target(out) == target(start),
{
    let mut state = start;
    while state.pending()
        invariant
            state.valid(), state is Open, consumed(state) == consumed(start),
            target(state) == target(start),
        decreases sends(state),
    {
        let ghost prior = state;
        let next = state.changed(Change::Answer);
        assert(next.is_some());
        state = next.unwrap();
        assert(sends(state) + 1 == sends(prior));
    }
    state
}

// One more send fits exactly when there are two revisions in addition
// to the replies already owed. After the last answer the captured target
// is the only one forwarded to the conditional close.
fn capacity(state: Admission) {
    if !state.well_formed() { return; }
    let next = state.changed(Change::Send);
    assert(next.is_some() == (state is Open && consumed(state) + 2 <= u64::MAX));
    if let Some(sent) = next {
        assert(consumed(sent) == consumed(state) + 2);
        let cleared = drain(sent);
        assert(consumed(cleared) == consumed(state) + 2);
        let close = cleared.closing();
        assert(close == Closing::Compare(target(state)));
    }
}

// Any number of fully answered retries preserves the earlier debt. The
// outstanding count may include operations from a different process.
fn retries(initial: Admission, count: u64)
    requires
        initial.valid(), initial is Open, sends(initial) > 0,
        consumed(initial) + 2 * count <= u64::MAX,
{
    let mut state = initial;
    let mut i = 0u64;
    while i < count
        invariant
            i <= count, state.valid(), state is Open,
            sends(state) == sends(initial), sends(initial) > 0,
            consumed(state) == consumed(initial) + 2 * i,
            consumed(initial) + 2 * count <= u64::MAX,
            target(state) == target(initial),
        decreases count - i,
    {
        let sent = state.changed(Change::Send).unwrap();
        state = sent.changed(Change::Answer).unwrap();
        i += 1;
    }
    let stopped = state.closing();
    assert(stopped == Closing::Pending);
}

// The last revision cannot be taken by an intervening admission, a
// transfer or another send when a definite answer still needs it.
fn last_reply(change: Change<'_>) {
    let before = Admission::Open {
        revision: u64::MAX - 2, sends: 0, target: RecoveryTarget::Local,
    };
    let charged = before.changed(Change::Send).unwrap();
    let result = charged.changed(change);
    assert(result.is_some() == (change is Answer));
    if let Some(admitted) = result {
        assert(admitted == (Admission::Open {
            revision: u64::MAX, sends: 0, target: RecoveryTarget::Local,
        }));
        let close = admitted.closing();
        assert(close == Closing::Compare(RecoveryTarget::Local));
    }
}

fn selected_bucket(bucket: &str, second: &str, change: Change<'_>) {
    if bucket.is_empty() { return; }
    let first = Admission::initial().changed(Change::Ship(bucket)).unwrap();
    let retry = first.changed(Change::Ship(second));
    assert(retry.is_some() == (bucket@ == second@));
    if let Some(again) = retry {
        let attempt = again.closing();
        if let Closing::Compare(selected) = attempt {
            assert(selected matches RecoveryTarget::Bucket(name) && name@ == bucket@);
            let final_state = Admission::Closed { target: selected };
            let refused = final_state.changed(change);
            assert(refused.is_none());
        } else {
            assert(false);
        }
    }
    let refused = Admission::Settled.changed(change);
    assert(refused.is_none());
}
}

fn main() {}
