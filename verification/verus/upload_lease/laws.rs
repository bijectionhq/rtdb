//! Every upload of a running job has a claim that ends no earlier than the end the writer counts on.
//!
//! The model writes a claim once its put is confirmed. What the claims mean to a collector is a premise: one that finds
//! an end passed in keeper time lists the claims after that reading.

use vstd::prelude::*;

use super::lease_step::{Act, after};

verus! {

/// A job as its writer and its builder see it.
#[verifier::reject_recursive_types(T)]
pub struct Run<T> {
    pub begun: Seq<T>,
    /// The end that a new claim gets.
    pub end: u64,
    /// How many uploads were begun at the latest renewal.
    pub cut: int,
    /// The end that the writer counts on: the latest one that the builder confirmed.
    pub held: u64,
    pub claims: ISet<(T, u64)>,
}

pub enum Event<T> {
    /// An upload is entered and its claim is written.
    Upload(T),
    Renew(u64),
    /// The claims that the latest renewal owes are written, and the builder says so.
    Confirmed,
}

pub open spec fn start<T>(end: u64) -> Run<T> {
    Run { begun: Seq::empty(), end, cut: 0, held: end, claims: ISet::empty() }
}

pub open spec fn next<T>(run: Run<T>, event: Event<T>) -> Run<T> {
    match event {
        Event::Upload(object) => Run {
            begun: after(run.begun, run.end, Act::Begin(object)).0,
            claims: run.claims.insert((object, run.end)),
            ..run
        },
        Event::Renew(to) => Run {
            end: after(run.begun, run.end, Act::<T>::Renew(to)).1,
            cut: if after(run.begun, run.end, Act::<T>::Renew(to)).1 == run.end { run.cut } else { run.begun.len() as int },
            ..run
        },
        Event::Confirmed => Run {
            held: run.end,
            claims: run.claims.union(ISet::new(|claim: (T, u64)|
                claim.1 == run.end && exists|at: int| 0 <= at < run.cut && #[trigger] run.begun[at] == claim.0)),
            ..run
        },
    }
}

#[verifier::opaque]
pub open spec fn ran<T>(first: u64, events: Seq<Event<T>>) -> Run<T>
    decreases events.len()
{
    if events.len() == 0 { start(first) } else { next(ran(first, events.drop_last()), events.last()) }
}

/// Some claim on `object` ends at `least` or later.
pub open spec fn claimed<T>(claims: ISet<(T, u64)>, object: T, least: u64) -> bool {
    exists|end: u64| #[trigger] claims.contains((object, end)) && least <= end
}

pub open spec fn sound<T>(run: Run<T>) -> bool {
    &&& 0 <= run.cut <= run.begun.len()
    &&& run.held <= run.end
    &&& forall|at: int| 0 <= at < run.begun.len() ==> claimed(run.claims, #[trigger] run.begun[at], run.held)
    &&& forall|at: int| run.cut <= at < run.begun.len() ==> run.claims.contains((#[trigger] run.begun[at], run.end))
}

proof fn one_event<T>(run: Run<T>, event: Event<T>)
    requires sound(run)
    ensures sound(next(run, event))
{
    let out = next(run, event);
    match event {
        Event::Upload(object) => {
            assert forall|at: int| 0 <= at < out.begun.len() implies claimed(out.claims, #[trigger] out.begun[at], out.held) by {
                if at < run.begun.len() {
                    assert(out.begun[at] == run.begun[at]);
                    let end = choose|end: u64| #[trigger] run.claims.contains((run.begun[at], end)) && run.held <= end;
                    assert(out.claims.contains((out.begun[at], end)));
                } else {
                    assert(out.begun[at] == object);
                    assert(out.claims.contains((object, run.end)));
                }
            }
            assert forall|at: int| out.cut <= at < out.begun.len() implies out.claims.contains((#[trigger] out.begun[at], out.end)) by {
                if at < run.begun.len() { assert(out.begun[at] == run.begun[at]); } else { assert(out.begun[at] == object); }
            }
        }
        Event::Renew(_) => {}
        Event::Confirmed => {
            assert forall|at: int| 0 <= at < out.begun.len() implies claimed(out.claims, #[trigger] out.begun[at], out.held) by {
                assert(out.begun[at] == run.begun[at]);
                assert(out.claims.contains((out.begun[at], run.end)));
            }
        }
    }
}

/// Whatever the order of uploads, renewals and confirmations, each upload has a claim that ends no earlier than the end the
/// writer counts on. So one end judges a publication of all of them.
pub proof fn every_upload_has_a_claim_to_the_end_that_the_writer_counts_on<T>(first: u64, events: Seq<Event<T>>, at: int)
    requires 0 <= at < ran(first, events).begun.len()
    ensures claimed(ran(first, events).claims, ran(first, events).begun[at], ran(first, events).held)
{
    all_events(first, events);
}

proof fn all_events<T>(first: u64, events: Seq<Event<T>>)
    ensures sound(ran(first, events))
    decreases events.len()
{
    reveal(ran);
    if events.len() > 0 {
        all_events(first, events.drop_last());
        one_event(ran(first, events.drop_last()), events.last());
    }
}

}
