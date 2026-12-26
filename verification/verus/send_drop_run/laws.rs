//! Orders of events in which the drop of a live segment is sent, refused or taken back.

use crate::{contract::{Law, Next}, retirement::SegmentRetirementState, send_drop_run::*};
use vstd::prelude::*;

verus! {

/// The live gate checks the lease only for an authorized sender and carries its exact withdrawal right.
fn journal_authority_controls_the_opening<D, G, F, R>(state: Option<SegmentRetirementState<D>>) -> (out: Turn<G, F, R>)
    ensures match state {
        Some(SegmentRetirementState::First(generation)) =>
            out == asked::<G, F, R>(Act::Open, Stage::Opening(Some(generation))),
        Some(SegmentRetirementState::Shared) => out == asked::<G, F, R>(Act::Open, Stage::Opening(None)),
        Some(SegmentRetirementState::Settled(_)) => out == ended::<G, F, R>(Sent::Dropped),
        _ => out == ended::<G, F, R>(Sent::StillNeeded),
    },
{
    let run = SendDropRun { stage: Stage::Admitting };
    run.on(admission(state))
}

/// **A segment that a new owner of its records needs stays**, once the database sends no more drops.
fn a_barred_database_drops_no_key<G, F, R>(only: Option<u128>) -> (out: Turn<G, F, R>)
    ensures out == ended::<G, F, R>(Sent::StillNeeded),
{
    let run = SendDropRun { stage: Stage::Admitting };
    let asked: Turn<G, F, R> = run.on(Told::Admitted { only });
    match asked {
        Next::Ask(_, run) => run.on(Told::Open(false)),
        other => other,
    }
}

/// **A second sender is not taken off the row by the first one's refusal.** It can have the key destroyed already.
fn a_refusal_beside_another_sender_withdraws_nothing<G, F, R>() -> (out: Turn<G, F, R>)
    ensures out == ended::<G, F, R>(Sent::StillNeeded),
{
    let run = SendDropRun { stage: Stage::Dropping(None) };
    let asked: Turn<G, F, R> = run.on(Told::Refused(Refused::Needed));
    match asked {
        Next::Ask(_, run) => run.on(Told::Reconciled { settled: false }),
        other => other,
    }
}

/// **A refused drop of a key that an earlier send destroyed is told as dropped.**
fn a_refusal_after_an_earlier_drop_ends_dropped<G, F, R>(only: Option<u128>) -> (out: Turn<G, F, R>)
    ensures out == ended::<G, F, R>(Sent::Dropped),
{
    let run = SendDropRun { stage: Stage::Dropping(only) };
    let asked: Turn<G, F, R> = run.on(Told::Refused(Refused::Needed));
    match asked {
        Next::Ask(_, run) => run.on(Told::Reconciled { settled: true }),
        other => other,
    }
}

/// **No key goes before the debt of its keepers is stored**, for whoever waits for the drop.
proof fn a_key_goes_after_the_debt_is_stored<G, F, R>(run: SendDropRun<F>, receipt: R)
    requires <SendDropRun<F> as Law<Act<G, R>, Told<G, F, R>, End<F>>>::awaits(&run, Act::Drop(receipt)),
    ensures admitted(), sends_open(), owed(receipt),
{
}

}
