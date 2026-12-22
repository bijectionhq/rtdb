//! A fresh read holds every commit acknowledged before it was asked.

use super::confirm_step::{confirm, leased, Confirm, Round};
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
