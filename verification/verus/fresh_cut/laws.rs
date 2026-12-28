//! A fresh read holds every commit acknowledged before it was asked.

use super::confirm_step::{confirm, confirm_reader, leased, Confirm, Round};
use super::joining::{join, Join};
use super::turns::Turns;
use crate::{database::DatabaseId, owned::HeadOwnedNow};
use vstd::prelude::*;

verus! {

/// A retained prefix cannot substitute for a ready reader, even if it is newer than the round.
fn hot_reads_need_ready(ready: Option<u64>, prefix: Option<u64>, target: u64, database: DatabaseId) {
    let answer = confirm_reader(ready, prefix, Round::Hot { target }, database);
    assert((answer is Answer) <==> (ready matches Some(at) && target <= at));
    assert((answer is CatchUp) <==> !(answer is Answer));
}

/// A parked database answers at the exact retained root, independently of its ready state.
fn cold_reads_need_the_same_root(ready: Option<u64>, prefix: Option<u64>, through: u64, database: DatabaseId) {
    let answer = confirm_reader(ready, prefix, Round::Cold { through }, database);
    assert((answer is Answer) <==> prefix == Some(through));
    assert((answer is Parked) <==> !(answer is Answer));
}

/// Crossing an await preserves the round position, never authority over another database.
fn a_reader_rechecks_the_round_after_settlement(
    ready: Option<u64>, prefix: Option<u64>, round: Round, database: DatabaseId, later: DatabaseId, applied: u64,
) {
    if let Confirm::Answer(read) = confirm_reader(ready, prefix, round, database) {
        let owner = read.database();
        let through = read.through();
        let held = read.held_by(later, applied);
        assert(owner == database && through == round.head());
        assert(held <==> database == later && through <= applied);
    }
}

/// A writer cannot borrow another segment's head, even with a covering prefix.
fn a_writer_needs_its_own_hot_head(owns: bool, applied: Option<u64>, round: Round, database: DatabaseId) {
    let answer = confirm(Some(owns), applied, round, database);
    assert((answer is Answer) <==> (owns && round is Hot && (applied matches Some(at) && round.head() <= at)));
}

/// Every commit acknowledged before the read was invoked lies at or below the head (`RTDB.Read.Fresh.CoversAcks`).
/// `acknowledged` gives the position acknowledged at each instant.
pub open spec fn covers_acks(acknowledged: spec_fn(int, u64) -> bool, invoked: int, head: u64) -> bool {
    forall|at: int, position: u64| at < invoked && #[trigger] acknowledged(at, position) ==> position <= head
}

/// FRESH-CUT-1: a database that answers a round's head has applied every commit acknowledged before the read was
/// invoked, given that the round's head covers them (`RTDB.Read.Fresh.fresh_read_covers`).
fn an_answer_holds_every_earlier_commit(
    owns: Option<bool>, applied: Option<u64>, round: Round, database: DatabaseId,
    acknowledged: Ghost<spec_fn(int, u64) -> bool>, invoked: Ghost<int>,
) -> (answers: bool)
    requires covers_acks(acknowledged@, invoked@, round.head()),
    ensures answers ==> (applied matches Some(at) && covers_acks(acknowledged@, invoked@, at)),
{
    match confirm(owns, applied, round, database) {
        Confirm::Answer(_) => true,
        _ => false,
    }
}

/// FRESH-CUT-4: a prefix that is found to hold a confirmed read, at any later instant, has applied every commit
/// acknowledged before the read was invoked. The awaits between the confirmation and the answer need no other argument.
fn a_prefix_that_holds_the_read_holds_every_earlier_commit(
    owns: Option<bool>, applied: Option<u64>, round: Round, database: DatabaseId, later: u64,
    acknowledged: Ghost<spec_fn(int, u64) -> bool>, invoked: Ghost<int>,
) -> (answers: bool)
    requires covers_acks(acknowledged@, invoked@, round.head()),
    ensures answers ==> covers_acks(acknowledged@, invoked@, later),
{
    match confirm(owns, applied, round, database) {
        Confirm::Answer(read) => read.held_by(database, later),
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

/// FRESH-CUT-5: a round that callers join while a refresh runs starts only once that refresh is over, goes to one of them,
/// and asks for all that they asked for.
fn a_promoted_round_serves_all_its_joiners(first: bool, second: bool) {
    let mut turns = Turns::<()>::idle();
    let lead = turns.enter(false, || (), |_open: &()| ());
    assert(lead is None);
    let one = turns.enter(first, || (), |_open: &()| ());
    let two = turns.enter(second, || (), |_open: &()| ());
    match (one, two) {
        (Some((one, _)), Some((two, _))) => {
            assert(one == two);
            let early = turns.promote(one);
            assert(early is None);
            turns.land();
            let promoted = turns.promote(two);
            assert(promoted matches Some(round) && round.extra == (first || second));
            let again = turns.promote(one);
            assert(again is None);
        }
        _ => { assert(false); }
    }
}

/// FRESH-CUT-2: a writer that answers with no round has applied every commit acknowledged before the read was invoked,
/// given that a held lease means its applied head covers them (`RTDB.Read.HeadLease.held_lease_covers`).
fn a_leased_answer_holds_every_earlier_commit(
    head: Option<HeadOwnedNow>, database: DatabaseId, applied: u64,
    acknowledged: Ghost<spec_fn(int, u64) -> bool>, invoked: Ghost<int>,
) -> (answered: Option<u64>)
    requires head is Some ==> covers_acks(acknowledged@, invoked@, applied),
    ensures answered matches Some(at) ==> covers_acks(acknowledged@, invoked@, at),
{
    match leased(head, database, applied) {
        Some(read) => Some(read.through()),
        None => None,
    }
}

}
