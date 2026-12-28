#![allow(unexpected_cfgs)]

//! The rows a seat still owes its reader: those its segments may hold above the prefix a writer applied.
//!
//! A recorded receipt answers only when no such row could undo or redact it. The seat therefore counts every append from
//! before its frames leave until its reply is judged, and keeps the last position it knows stored. Verus area
//! `receipt_evidence` proves over every history of sends, replies, losses, rolls and resumptions that a seat that owes
//! nothing above a position has no row there. Link area `receipt_evidence` binds [`owes_none`] to Lean
//! `RTDB.System.Multi.SuccessionTokens.owesNone`.

use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a seat learned of one append it sent.
#[derive(Clone, Copy)]
pub(super) enum Reply {
    /// A verified acknowledgement of the append that ends here.
    Stored(u64),
    /// Definitely not stored.
    Refused,
    /// Unknown: the append may be stored now or later.
    Lost,
}

/// The rows of one seat above the prefix it was opened on.
pub(super) struct OwedRows {
    /// The database whose log the seat's segments hold.
    database: DatabaseId,
    /// No row of a settled append, and none below the seat's first segment, lies above this position.
    stored: u64,
    /// Appends sent whose reply is not judged.
    sending: u64,
    /// An append was lost, or this seat does not write its segment. Only a settled end clears it.
    unsettled: bool,
}

/// The word of a seat of `database` that no row it owes lies above `through`. Only [`OwedRows::lend`] forms it. It holds
/// until the seat sends again, so it is used for the request it was taken for and is not `Clone`.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct NoneOwedNow {
    database: DatabaseId,
    through: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl NoneOwedNow {
    pub closed spec fn owner(self) -> DatabaseId { self.database }
    pub closed spec fn above(self) -> u64 { self.through }
}

/// `(stored, sending, unsettled)`.
pub(super) type Owed = (u64, u64, bool);

impl OwedRows {
    pub(super) closed spec fn owner(self) -> DatabaseId { self.database }
    pub(super) closed spec fn owed(self) -> Owed { (self.stored, self.sending, self.unsettled) }
}

pub(super) open spec fn higher(a: u64, b: u64) -> u64 { if a < b { b } else { a } }

pub(super) open spec fn sent(owed: Owed) -> Owed {
    if owed.1 < u64::MAX { (owed.0, (owed.1 + 1) as u64, owed.2) } else { (owed.0, owed.1, true) }
}

pub(super) open spec fn replied(owed: Owed, reply: Reply) -> Owed {
    if owed.1 == 0 {
        (owed.0, 0, true)
    } else {
        match reply {
            Reply::Stored(last) => (higher(owed.0, last), (owed.1 - 1) as u64, owed.2),
            Reply::Refused => (owed.0, (owed.1 - 1) as u64, owed.2),
            Reply::Lost => (owed.0, (owed.1 - 1) as u64, true),
        }
    }
}

pub(super) open spec fn settled(owed: Owed, end: u64) -> Owed { (higher(owed.0, end), 0, false) }

}

/// Whether a seat with these counts has no row above `head`: Lean `SuccessionTokens.owesNone`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!unsettled && sending == 0 && stored <= head),
))]
// lean-link: receipt_evidence = RTDB.System.Multi.SuccessionTokens.owesNone
fn owes_none(stored: u64, sending: u64, unsettled: bool, head: u64) -> bool {
    !unsettled && sending == 0 && stored <= head
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OwedRows {
    /// A writer's seat of `database` whose first segment continues a predecessor that ends at `end`. A prefix that has not
    /// reached `end` misses rows this seat never sent.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.owner() == database, out.owed() == (end, 0u64, false)))]
    pub(super) fn opened(database: DatabaseId, end: u64) -> Self {
        Self { database, stored: end, sending: 0, unsettled: false }
    }

    /// A seat with no capability. Another writer may extend its segment, so it can never say what it does not owe.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.owner() == database, out.owed() == (0u64, 0u64, true)))]
    pub(super) fn foreign(database: DatabaseId) -> Self {
        Self { database, stored: 0, sending: 0, unsettled: true }
    }

    /// Counts an append before its frames leave.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).owner() == old(self).owner(), final(self).owed() == sent(old(self).owed()),
    ))]
    pub(super) fn send(&mut self) {
        match self.sending.checked_add(1) {
            Some(more) => self.sending = more,
            None => self.unsettled = true,
        }
    }

    /// Judges one counted append.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).owner() == old(self).owner(), final(self).owed() == replied(old(self).owed(), reply),
    ))]
    pub(super) fn reply(&mut self, reply: Reply) {
        if self.sending == 0 {
            self.unsettled = true;
            return;
        }
        self.sending -= 1;
        match reply {
            Reply::Stored(last) => {
                if self.stored < last { self.stored = last; }
            }
            Reply::Refused => {}
            Reply::Lost => self.unsettled = true,
        }
    }

    /// A roll or a resumption settled every append of the seat: the history it continues ends at `end`. The caller holds
    /// the capability exclusively, so no append is in flight.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).owner() == old(self).owner(), final(self).owed() == settled(old(self).owed(), end),
    ))]
    pub(super) fn settle(&mut self, end: u64) {
        if self.stored < end { self.stored = end; }
        self.sending = 0;
        self.unsettled = false;
    }

    /// Whether every row of this seat, and every row below its first segment, is at or below `head`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (!self.owed().2 && self.owed().1 == 0 && self.owed().0 <= head),
    ))]
    pub(super) fn none_above(&self, head: u64) -> bool {
        owes_none(self.stored, self.sending, self.unsettled, head)
    }

    /// The seat's word for `head`, if it owes no row above it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (!self.owed().2 && self.owed().1 == 0 && self.owed().0 <= head),
            out matches Some(word) ==> word.owner() == self.owner() && word.above() == head,
    ))]
    pub(super) fn lend(&self, head: u64) -> Option<NoneOwedNow> {
        if self.none_above(head) { Some(NoneOwedNow { database: self.database, through: head }) } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl NoneOwedNow {
    /// Whether the prefix of `database` applied through `applied` holds every row the seat owed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.owner() == database && self.above() <= applied)))]
    pub fn within(&self, database: DatabaseId, applied: u64) -> bool {
        self.database.same(database) && self.through <= applied
    }
}

#[test]
fn a_seat_owes_its_predecessor_every_append_in_flight_and_every_lost_one() {
    let mut owed = OwedRows::opened(DatabaseId([1; 16]), 7);
    assert!(!owed.none_above(6), "an unfinished replay misses the predecessor's rows");
    assert!(owed.none_above(7));

    owed.send();
    owed.send();
    owed.reply(Reply::Stored(8));
    assert!(!owed.none_above(9), "the second append is in flight");
    owed.reply(Reply::Refused);
    assert!(!owed.none_above(7));
    assert!(owed.none_above(8), "a refused append stored nothing");

    owed.send();
    owed.reply(Reply::Lost);
    assert!(!owed.none_above(u64::MAX));
    owed.settle(9);
    assert!(!owed.none_above(8), "the settled end is owed until it is applied");
    assert!(owed.none_above(9));
}

#[test]
fn a_seat_that_does_not_write_its_segment_always_owes() {
    assert!(!OwedRows::foreign(DatabaseId([1; 16])).none_above(u64::MAX));
}

#[test]
fn a_seats_word_covers_only_a_prefix_of_its_own_database() {
    let (own, other) = (DatabaseId([1; 16]), DatabaseId([2; 16]));
    let word = OwedRows::opened(own, 7).lend(7).unwrap();
    assert!(word.within(own, 7));
    assert!(!word.within(own, 6));
    assert!(!word.within(other, 7), "another database at the same position");
}
