//! A move of the end needs no upload to be closed.
//!
//! An upload is told the end of its claim in the step that enters it, and stores its claim and then its content later. A
//! renewal can come in between. It finds the upload entered, so it writes a claim to the new end for it as well.
//!
//! The events are those of one attempt. That the content is stored only after a claim of the upload stands is a premise.

use vstd::prelude::*;

use super::lease_step::{Act, after};

verus! {

#[verifier::reject_recursive_types(T)]
pub struct Run<T> {
    pub begun: Seq<T>,
    /// The end that each upload was told when it was entered.
    pub told: Seq<u64>,
    /// The uploads whose own claim is written. Only these can have stored their content.
    pub claimed: Set<int>,
    pub end: u64,
    /// How many uploads were entered at the latest renewal.
    pub cut: int,
    /// The end that the attempt counts on.
    pub held: u64,
    pub claims: ISet<(T, u64)>,
}

pub enum Event<T> {
    Enter(T),
    /// The claim of the upload that was entered at this place is written.
    Claim(int),
    Renew(u64),
    /// The claims that the latest renewal owes are written.
    Confirmed,
}

pub open spec fn start<T>(end: u64) -> Run<T> {
    Run { begun: Seq::empty(), told: Seq::empty(), claimed: Set::empty(), end, cut: 0, held: end, claims: ISet::empty() }
}

pub open spec fn next<T>(run: Run<T>, event: Event<T>) -> Run<T> {
    match event {
        Event::Enter(object) => Run {
            begun: after(run.begun, run.end, Act::Begin(object)).0, told: run.told.push(run.end), ..run
        },
        Event::Claim(at) => if 0 <= at < run.begun.len() {
            Run { claimed: run.claimed.insert(at), claims: run.claims.insert((run.begun[at], run.told[at])), ..run }
        } else { run },
        Event::Renew(to) => {
            let end = after(run.begun, run.end, Act::<T>::Renew(to)).1;
            Run { end, cut: if end == run.end { run.cut } else { run.begun.len() as int }, ..run }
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
pub open spec fn covered<T>(claims: ISet<(T, u64)>, object: T, least: u64) -> bool {
    exists|end: u64| #[trigger] claims.contains((object, end)) && least <= end
}

/// The upload at `at`: its own claim reaches the end that counts, or another claim of it does.
pub open spec fn safe<T>(run: Run<T>, at: int) -> bool {
    &&& run.held <= run.told[at] || covered(run.claims, run.begun[at], run.held)
    &&& run.cut <= at ==> run.told[at] == run.end
    &&& run.claimed.contains(at) ==> run.claims.contains((run.begun[at], run.told[at]))
}

pub open spec fn sound<T>(run: Run<T>) -> bool {
    &&& run.told.len() == run.begun.len()
    &&& 0 <= run.cut <= run.begun.len()
    &&& run.held <= run.end
    &&& forall|at: int| 0 <= at < run.begun.len() ==> #[trigger] safe(run, at)
    &&& forall|at: int| #[trigger] run.claimed.contains(at) ==> 0 <= at < run.begun.len()
}

proof fn one_event<T>(run: Run<T>, event: Event<T>)
    requires sound(run)
    ensures sound(next(run, event))
{
    let out = next(run, event);
    assert forall|at: int| 0 <= at < out.begun.len() implies #[trigger] safe(out, at) by {
        if at < run.begun.len() {
            assert(safe(run, at));
            assert(out.begun[at] == run.begun[at] && out.told[at] == run.told[at]);
            if covered(run.claims, run.begun[at], run.held) {
                let end = choose|end: u64| #[trigger] run.claims.contains((run.begun[at], end)) && run.held <= end;
                assert(out.claims.contains((run.begun[at], end)));
            }
            if event is Confirmed && at < run.cut { assert(out.claims.contains((run.begun[at], run.end))); }
        }
    }
}

proof fn all_events<T>(first: u64, events: Seq<Event<T>>)
    ensures sound(ran(first, events))
    decreases events.len()
{
    reveal_with_fuel(ran, 1);
    if events.len() > 0 {
        all_events(first, events.drop_last());
        one_event(ran(first, events.drop_last()), events.last());
    }
}

/// Whatever comes between the entry of an upload and its claim, each upload that can have stored its content has a claim that
/// ends no earlier than the end that the attempt counts on.
pub proof fn an_upload_that_was_open_at_a_move_is_claimed_to_the_new_end<T>(first: u64, events: Seq<Event<T>>, at: int)
    requires ran(first, events).claimed.contains(at)
    ensures covered(ran(first, events).claims, ran(first, events).begun[at], ran(first, events).held)
{
    all_events(first, events);
    let run = ran(first, events);
    assert(safe(run, at));
}

}
