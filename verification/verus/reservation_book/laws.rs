//! Never more is reserved than there is, also after a release, an expiry and a replay.

use vstd::prelude::*;

use crate::{book::{Book, Check, Reservation}, ticket::{AfterConflict, Refusal, RestoreFence, Ticket}, hash::Digest, timestamp::Timestamp};

verus! {

fn replay_starts_at_the_issued_floor_without_live_turns(floor: u64) {
    let mut book = Book::default();
    book.resume_above(floor);
    assert(book.sound());
    assert(book.issued() == floor);
    assert(book.held() == Map::<u64, Reservation>::empty());
    assert(book.fenced() is None);
    assert(book.succeeds() is None);

    let actual = book.check(None);
    let expected = Check::default();
    assert(actual.turn == expected.turn);
    assert(actual.lapse == expected.lapse);
    assert(actual.rivals@.len() == 0) by {
        if actual.rivals@.len() > 0 {
            assert(book.held().contains_key(actual.rivals@[0].sequence));
        }
    }
    assert(actual.rivals@.len() == expected.rivals@.len());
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

} // verus!
