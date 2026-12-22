//! A fresh read holds every commit acknowledged before it was asked.

use super::confirm_step::{confirm, leased, Confirm, Round};
use super::joining::{join, Join};
use vstd::prelude::*;

verus! {

/// Every commit acknowledged before the read was invoked lies at or below the head (`RTDB.Read.Fresh.CoversAcks`).
/// `acknowledged` gives the position acknowledged at each instant.
pub open spec fn covers_acks(acknowledged: spec_fn(int, u64) -> bool, invoked: int, head: u64) -> bool {
    forall|at: int, position: u64| at < invoked && #[trigger] acknowledged(at, position) ==> position <= head
}

/// FRESH-CUT-1: a database that answers a round's head has applied every commit acknowledged before the read was
/// invoked, given that the round's head covers them (`RTDB.Read.Fresh.fresh_read_covers`).
fn an_answer_holds_every_earlier_commit(
    owns: Option<bool>, applied: Option<u64>, round: Round,
    acknowledged: Ghost<spec_fn(int, u64) -> bool>, invoked: Ghost<int>,
) -> (answers: bool)
    requires covers_acks(acknowledged@, invoked@, round.head()),
    ensures answers ==> (applied matches Some(at) && covers_acks(acknowledged@, invoked@, at)),
{
    match confirm(owns, applied, round) {
        Confirm::Answer => true,
        _ => false,
    }
}

/// FRESH-CUT-3: the round a read answers from was not sent before the read was invoked, given that neither the round that
/// waits nor the one opened now was. `Rounds::next` holds a round only until it is sent. `sent` gives the time a round was
/// sent, if it was. With it the round's head covers every earlier commit, which FRESH-CUT-1 takes.
fn the_round_of_a_read_is_sent_after_it(
    waiting: Option<u64>, in_flight: bool, opened: u64, sent: Ghost<spec_fn(u64) -> Option<int>>, invoked: Ghost<int>,
) -> (round: u64)
    requires
        waiting matches Some(open) ==> (sent@(open) matches Some(at) ==> invoked@ <= at),
        sent@(opened) matches Some(at) ==> invoked@ <= at,
    ensures sent@(round) matches Some(at) ==> invoked@ <= at,
{
    match (join(waiting.is_some(), in_flight), waiting) {
        (Join::Share, Some(open)) => open,
        _ => opened,
    }
}

/// FRESH-CUT-2: a writer that answers with no round has applied every commit acknowledged before the read was invoked,
/// given that a held lease means its applied head covers them (`RTDB.Read.HeadLease.held_lease_covers`).
fn a_leased_answer_holds_every_earlier_commit(
    held: bool, applied: u64, acknowledged: Ghost<spec_fn(int, u64) -> bool>, invoked: Ghost<int>,
) -> (head: Option<u64>)
    requires held ==> covers_acks(acknowledged@, invoked@, applied),
    ensures head matches Some(at) ==> covers_acks(acknowledged@, invoked@, at),
{
    leased(held, applied)
}

}
