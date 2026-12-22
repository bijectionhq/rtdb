//! Merge a complete physical interval with a sparse list of fresh receipts.
//! Check the entire list before releasing its first row. A hole consumes only
//! the physical slot, so a later row stays with its own waiter.

#![allow(unexpected_cfgs)]

use rtdb_history::frame_header::original_position;
use rtdb_value::{coord::Cut, retry_identity::RetryIdentity};
use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use {super::reply::{Fields, reads}, vstd::prelude::*};

#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(R))]
pub(crate) struct Slots<R, P: Fn(&R) -> (Cut, bool, &RetryIdentity)> {
    pending: VecDeque<R>,
    next: u64,
    end: u64,
    database: [u8; 16],
    offset: i64,
    project: P,
    #[cfg(verus_keep_ghost)]
    fields: Ghost<Fields<R>>,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn at<R>(row: R, fields: Fields<R>, offset: i64) -> int {
        fields(row).0.version.0 - offset
    }

    pub(crate) open spec fn ordered<R>(
        rows: Seq<R>, n: int, database: [u8; 16], offset: i64, fields: Fields<R>, first: int, end: int,
    ) -> bool {
        &&& 0 <= n <= rows.len()
        &&& forall|i: int| 0 <= i < n ==> {
            &&& !fields(#[trigger] rows[i]).1 && fields(rows[i]).0.database.0 == database
            &&& first <= at(rows[i], fields, offset) <= end
        }
        &&& forall|i: int, j: int| 0 <= i < j < n ==>
            at(#[trigger] rows[i], fields, offset) < at(#[trigger] rows[j], fields, offset)
    }

    pub(crate) open spec fn hit<R>(rows: Seq<R>, fields: Fields<R>, offset: i64, slot: int, i: int) -> bool {
        0 <= i < rows.len() && slot == at(rows[i], fields, offset)
    }

    pub(crate) open spec fn lookup<R>(rows: Seq<R>, fields: Fields<R>, offset: i64, slot: int) -> Option<R>
        decreases rows.len(),
    {
        if rows.len() == 0 || slot < at(rows[0], fields, offset) { None }
        else if slot == at(rows[0], fields, offset) { Some(rows[0]) }
        else { lookup(rows.drop_first(), fields, offset, slot) }
    }

    /// The cursor consumes a row precisely at its own position. In particular
    /// lookup never returns a later row for an absent slot.
    pub(crate) proof fn lookup_exact<R>(
        rows: Seq<R>, database: [u8; 16], offset: i64, fields: Fields<R>, first: int, end: int, slot: int,
    )
        requires ordered(rows, rows.len() as int, database, offset, fields, first, end),
        ensures
            lookup(rows, fields, offset, slot).is_some() ==
                (exists|i: int| #[trigger] hit(rows, fields, offset, slot, i)),
            forall|i: int| #[trigger] hit(rows, fields, offset, slot, i) ==>
                lookup(rows, fields, offset, slot) == Some(rows[i]),
        decreases rows.len(),
    {
        if rows.len() == 0 { return; }
        if slot <= at(rows[0], fields, offset) {
            assert forall|i: int| #[trigger] hit(rows, fields, offset, slot, i) implies i == 0 by {}
            if slot == at(rows[0], fields, offset) { assert(hit(rows, fields, offset, slot, 0)); }
        } else {
            let rest = rows.drop_first();
            lookup_exact(rest, database, offset, fields, first, end, slot);
            assert forall|i: int| #[trigger] hit(rows, fields, offset, slot, i) implies
                lookup(rows, fields, offset, slot) == Some(rows[i]) by {
                assert(hit(rest, fields, offset, slot, i - 1));
            }
            if lookup(rest, fields, offset, slot).is_some() {
                let i = choose|i: int| #[trigger] hit(rest, fields, offset, slot, i);
                assert(hit(rows, fields, offset, slot, i + 1));
            }
        }
    }

    pub(crate) open spec fn length(first: u64, end: u64) -> nat {
        if first <= end { (end - first + 1) as nat } else { 0 }
    }

    impl<R, P: Fn(&R) -> (Cut, bool, &RetryIdentity)> Slots<R, P> {
        pub(crate) closed spec fn valid(&self) -> bool {
            &&& reads(self.project, self.fields@)
            &&& ordered(self.pending@, self.pending@.len() as int, self.database, self.offset,
                self.fields@, self.next as int, self.end as int)
        }

        pub(crate) closed spec fn items(&self) -> Seq<(u64, Option<R>)> {
            Seq::new(length(self.next, self.end), |i: int| (
                (self.next + i) as u64,
                lookup(self.pending@, self.fields@, self.offset, self.next + i),
            ))
        }

        pub(crate) closed spec fn projection(&self) -> Fields<R> { self.fields@ }
    }

    pub(crate) open spec fn requested_row<R>(
        candidate: Option<R>, fields: Fields<R>, key: RetryIdentity,
    ) -> Option<R> {
        match candidate {
            Some(row) if fields(row).2.wire() == key.wire() => Some(row),
            _ => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires reads(project, fields@),
    ensures out == ordered(rows@, rows@.len() as int, database, offset, fields@, first as int, end as int),
))]
fn check<R, P: Fn(&R) -> (Cut, bool, &RetryIdentity)>(
    rows: &VecDeque<R>, first: u64, end: u64, database: [u8; 16], offset: i64, project: P,
    #[cfg(verus_keep_ghost)] fields: Ghost<Fields<R>>,
) -> bool {
    let mut previous = 0u64;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            reads(project, fields@),
            ordered(rows@, i as int, database, offset, fields@, first as int, end as int),
            i > 0 ==> previous == at(rows@[i - 1], fields@, offset),
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        let (basis, request_only, _key) = project(&rows[i]);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(project, (&rows@[i as int],), (basis, request_only, _key)));
            assert((fields@)(rows@[i as int]) == (basis, request_only, *_key));
        }
        let Some(slot) = original_position(database, offset, basis, request_only) else { return false; };
        if slot < first || slot > end || (i > 0 && previous >= slot) { return false; }
        previous = slot;
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires reads(project, fields@),
    ensures ({
        let valid = ordered(rows@, rows@.len() as int, database, offset, fields@, first as int, end as int);
        &&& out.valid() && out.projection() == fields@
        &&& out.items().len() == length(first, end)
        &&& forall|i: int| 0 <= i < out.items().len() ==> {
            &&& (#[trigger] out.items()[i]).0 == first + i
            &&& out.items()[i].1 == if valid { lookup(rows@, fields@, offset, first + i) } else { None }
        }
    }),
))]
pub(crate) fn slots<R, P: Fn(&R) -> (Cut, bool, &RetryIdentity) + Copy>(
    rows: VecDeque<R>, first: u64, end: u64, database: [u8; 16], offset: i64, project: P,
    #[cfg(verus_keep_ghost)] fields: Ghost<Fields<R>>,
) -> Slots<R, P> {
    let valid = check(&rows, first, end, database, offset, project, #[cfg(verus_keep_ghost)] fields);
    let pending = if valid { rows } else { VecDeque::new() };
    Slots { pending, next: first, end, database, offset, project, #[cfg(verus_keep_ghost)] fields }
}

impl<R, P: Fn(&R) -> (Cut, bool, &RetryIdentity)> Slots<R, P> {
    /// Settle one waiter. A wrong key consumes that position, exactly like
    /// a hole. Even an unexpected extra caller receives an explicit miss.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).valid(),
        ensures
            final(self).valid(),
            final(self).projection() == old(self).projection(),
            final(self).items() == if old(self).items().len() == 0 { old(self).items() }
                else { old(self).items().drop_first() },
            out == if old(self).items().len() == 0 { None }
                else { requested_row(old(self).items()[0].1, old(self).projection(), *requested) },
    ))]
    pub(crate) fn answer(&mut self, requested: &RetryIdentity) -> Option<R> {
        if self.next > self.end {
            return None;
        }
        let slot = self.next;
        let mut answer = None;
        if self.pending.len() > 0 {
            let (basis, request_only, key) = (self.project)(&self.pending[0]);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(call_ensures(self.project, (&self.pending@[0],), (basis, request_only, key)));
                assert((self.fields@)(self.pending@[0]) == (basis, request_only, *key));
            }
            if original_position(self.database, self.offset, basis, request_only) == Some(slot) {
                let matches = super::reply::same_key(key, requested);
                let row = self.pending.pop_front();
                if matches { answer = row; }
            }
        }
        if slot == self.end {
            self.next = 1;
            self.end = 0;
        } else {
            self.next += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(answer == requested_row(old(self).items()[0].1, self.fields@, *requested));
            assert forall|i: int| 0 <= i < self.items().len() implies
                #[trigger] self.items()[i] == old(self).items()[i + 1] by {
                if self.pending@.len() < old(self).pending@.len() {
                    assert(self.pending@ == old(self).pending@.drop_first());
                    assert(at(old(self).pending@[0], self.fields@, self.offset) == slot);
                    assert(lookup(old(self).pending@, self.fields@, self.offset, slot + i + 1)
                        == lookup(self.pending@, self.fields@, self.offset, slot + i + 1));
                }
            }
            assert(self.items() =~= old(self).items().drop_first());
        }
        answer
    }
}
