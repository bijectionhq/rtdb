//! Never more is reserved than there is, also after a release, an expiry and a replay.

use vstd::prelude::*;

use crate::{
    Refusal,
    book::{AfterConflict, Book, Reservation, RestoreFence, Ticket},
    hash::Digest,
    stock::{ChargingLimits, Limits, LiveCharge, leased},
    timestamp::Timestamp,
};

verus! {

proof fn the_first_turns_lease_the_same(left: Seq<LiveCharge>, right: Seq<LiveCharge>, n: int)
    requires 0 <= n <= left.len(), n <= right.len(), forall|i: int| 0 <= i < n ==> left[i] == right[i],
    ensures leased(left, n) == leased(right, n),
    decreases n,
{
    if n > 0 { the_first_turns_lease_the_same(left, right, n - 1); }
}

/// The turns that stand once a new one is granted are within the stock, all of them together.
fn a_granted_turn_fits_beside_the_others(limits: ChargingLimits, proposed: LiveCharge, live: &[LiveCharge]) -> (granted: bool)
    ensures granted ==> limits.stock.holds((live@.len() + 1) as int, leased(live@.push(proposed), (live@.len() + 1) as int)),
{
    match limits.require_stock(proposed, live) {
        Ok(()) => {
            proof {
                let all = live@.push(proposed);
                the_first_turns_lease_the_same(live@, all, live@.len() as int);
                assert(leased(all, all.len() as int) == leased(live@, live@.len() as int) + proposed.lease_micros);
            }
            true
        },
        Err(_) => false,
    }
}

/// A turn that its holder has used is over: the same ticket is never admitted a second time.
fn a_used_turn_is_not_admitted_again(
    book: &mut Book, database: [u8; 16], principal: Digest, ticket: &Ticket, now: Timestamp, later: Timestamp,
)
    requires old(book).sound(),
{
    if let Ok(own) = book.admit(database, principal, Some(ticket), now) {
        book.finish(own);
        let again = book.admit(database, principal, Some(ticket), later);
        assert(again is Err);
    }
}

/// A turn is over at its own instant, whether or not its end was recorded.
fn a_lapsed_turn_is_not_admitted(book: &mut Book, database: [u8; 16], principal: Digest, ticket: &Ticket, now: Timestamp)
    requires old(book).sound(), ticket.until().0 <= now.0,
{
    let admitted = book.admit(database, principal, Some(ticket), now);
    assert(admitted is Err);
}

/// A restore ends every turn from before it, whatever the book still held.
fn a_restored_book_admits_no_earlier_turn(
    book: &mut Book, fence: RestoreFence, database: [u8; 16], principal: Digest, ticket: &Ticket, now: Timestamp,
)
    requires
        old(book).sound(), ticket.of() == database, ticket.at() <= fence.through,
        old(book).fenced() matches Some(held) ==> held.marker <= fence.marker,
{
    let _ = book.fence(fence);
    let admitted = book.admit(database, principal, Some(ticket), now);
    assert(admitted matches Err(refusal) && refusal is Restored);
}

/// A book rebuilt from the record of a turn admits its ticket, and issues none of the sequences that were issued before.
fn a_replayed_turn_stands_and_its_sequence_is_not_issued_again(
    sequence: u64, turn: Reservation, database: [u8; 16], now: Timestamp,
    incarnation: u64, conflict: AfterConflict, deadline: Timestamp, limits: Limits,
)
    requires now.0 < turn.lapse.0,
{
    let mut book = Book::empty();
    let ticket = Ticket::new(database, sequence, turn.lapse);
    let principal = turn.principal;
    let held = book.restore(sequence, turn);
    assert(held);
    let admitted = book.admit(database, principal, Some(&ticket), now);
    assert(admitted is Ok);
    if let Ok(next) = book.reserve(database, incarnation, conflict, now, deadline, limits) {
        assert(next.ticket.at() > sequence);
    }
}

/// Of two turns that stand together the later yields to the earlier.
fn the_later_turn_yields_to_the_earlier(
    book: &mut Book, database: [u8; 16], incarnation: u64, first: AfterConflict, second: AfterConflict,
    now: Timestamp, deadline: Timestamp, limits: Limits,
)
    requires old(book).sound(),
{
    if let Ok(earlier) = book.reserve(database, incarnation, first, now, deadline, limits) {
        let ghost before = book.held();
        if let Ok(later) = book.reserve(database, incarnation, second, now, deadline, limits) {
            let own = later.ticket.sequence();
            proof {
                let at = earlier.ticket.at();
                assert(before.contains_key(at));
                assert(book.held().remove(own).contains_key(at));
                assert(book.held().contains_key(at));
            }
            let check = book.check(Some(own));
            assert(exists|i: int| 0 <= i < check.rivals@.len() && (#[trigger] check.rivals@[i]).sequence == earlier.ticket.at());
        }
    }
}

} // verus!
