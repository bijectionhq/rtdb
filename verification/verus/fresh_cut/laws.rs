//! A fresh read holds every commit acknowledged before it was asked.

use super::confirm_step::{confirm, leased, Confirm};
use super::turns::Turns;
use crate::database::DatabaseId;
use crate::log_end::LedNow;
use vstd::prelude::*;

verus! {

/// A reader catches up if its ready prefix is absent or behind the end returned by the log.
fn a_reader_needs_a_covering_prefix(ready: Option<u64>, end: u64, database: DatabaseId) {
    let answer = confirm(None, ready, end, database);
    assert((answer is Answer) <==> (ready matches Some(at) && end <= at));
    assert((answer is CatchUp) <==> !(answer is Answer));
}

/// A lease authorizes only the database that the writer held, at its applied position.
fn a_lease_names_one_database(owner: DatabaseId, database: DatabaseId, applied: u64) {
    let answer = leased(Some(LedNow::shown(owner)), database, applied);
    assert((answer is Some) <==> owner == database);
    if let Some(read) = answer {
        let through = read.through();
        let held = read.held_by(owner, applied);
        assert(through == applied && held);
    }
}

/// Crossing an await preserves the confirmed end, never authority over another database.
fn a_reader_rechecks_the_round_after_settlement(
    ready: Option<u64>, end: u64, database: DatabaseId, later: DatabaseId, applied: u64,
) {
    if let Confirm::Answer(read) = confirm(None, ready, end, database) {
        let owner = read.database();
        let through = read.through();
        let held = read.held_by(later, applied);
        assert(owner == database && through == end);
        assert(held <==> database == later && through <= applied);
    }
}

/// A writer that lost the log withdraws even if it has applied the whole prefix.
fn a_writer_needs_its_own_log(owns: bool, applied: Option<u64>, end: u64, database: DatabaseId) {
    let answer = confirm(Some(owns), applied, end, database);
    assert((answer is Answer) <==> (owns && (applied matches Some(at) && end <= at)));
    assert((answer is Superseded) <==> !owns);
    assert((answer is Uncommitted) <==> (owns && !(answer is Answer)));
}

/// Every commit acknowledged before the read was invoked lies at or below the head (`RTDB.Read.Fresh.CoversAcks`).
/// `acknowledged` gives the position acknowledged at each instant.
pub open spec fn covers_acks(acknowledged: spec_fn(int, u64) -> bool, invoked: int, head: u64) -> bool {
    forall|at: int, position: u64| at < invoked && #[trigger] acknowledged(at, position) ==> position <= head
}

/// FRESH-CUT-1: a database that answers a round's head has applied every commit acknowledged before the read was
/// invoked, given that the round's head covers them (`RTDB.Read.Fresh.fresh_read_covers`).
fn an_answer_holds_every_earlier_commit(
    owns: Option<bool>, applied: Option<u64>, end: u64, database: DatabaseId,
    acknowledged: Ghost<spec_fn(int, u64) -> bool>, invoked: Ghost<int>,
) -> (answers: bool)
    requires covers_acks(acknowledged@, invoked@, end),
    ensures answers ==> (applied matches Some(at) && covers_acks(acknowledged@, invoked@, at)),
{
    match confirm(owns, applied, end, database) {
        Confirm::Answer(_) => true,
        _ => false,
    }
}

/// FRESH-CUT-4: a prefix that is found to hold a confirmed read, at any later instant, has applied every commit
/// acknowledged before the read was invoked. The awaits between the confirmation and the answer need no other argument.
fn a_prefix_that_holds_the_read_holds_every_earlier_commit(
    owns: Option<bool>, applied: Option<u64>, end: u64, database: DatabaseId, later: u64,
    acknowledged: Ghost<spec_fn(int, u64) -> bool>, invoked: Ghost<int>,
) -> (answers: bool)
    requires covers_acks(acknowledged@, invoked@, end),
    ensures answers ==> covers_acks(acknowledged@, invoked@, later),
{
    match confirm(owns, applied, end, database) {
        Confirm::Answer(read) => read.held_by(database, later),
        _ => false,
    }
}

/// FRESH-CUT-2: a prefix that holds a read confirmed with no round has applied every commit acknowledged before the read was
/// invoked, and the whole log that the writer opened over, acknowledged or not. The premises are those of
/// `RTDB.Read.HeadLease.held_lease_covers`: the writer applied what it opened over, and while its lease held, at `judged`,
/// each acknowledged position was one it opened over (`RTDB.Writer.Safety.acks_survive_takeover`) or one it applied. They
/// are asked only under the lease of this database.
fn a_leased_answer_holds_every_earlier_commit(
    led: Option<LedNow>, database: DatabaseId, applied: u64, later: u64, opened: Ghost<u64>,
    acknowledged: Ghost<spec_fn(int, u64) -> bool>, invoked: Ghost<int>, judged: Ghost<int>,
) -> (answers: bool)
    requires
        opened@ <= applied,
        invoked@ <= judged@,
        (led matches Some(held) && held.owner_of() == database) ==> forall|at: int, position: u64|
            at <= judged@ && #[trigger] acknowledged@(at, position) ==> position <= opened@ || position <= applied,
    ensures answers ==> covers_acks(acknowledged@, invoked@, later) && opened@ <= later,
{
    match leased(led, database, applied) {
        Some(read) => read.held_by(database, later),
        None => false,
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

}
