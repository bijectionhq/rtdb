//! Validate every fresh receipt before releasing any. Advance through the
//! signed logical interval, one slot per waiter, even across a gap.

#![allow(unexpected_cfgs)]

use rtdb_tx::transact::Receipt;
use rtdb_value::retry_identity::RetryIdentity;
use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct Slots {
    pending: VecDeque<Receipt>,
    next: i128,
    end: i128,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn increasing(rows: Seq<Receipt>, n: int, first: int, end: int) -> bool {
        &&& 0 <= n <= rows.len()
        &&& forall|i: int| 0 <= i < n ==> first <= (#[trigger] rows[i]).basis.version.0 <= end
        &&& forall|i: int, j: int| 0 <= i < j < n ==>
            (#[trigger] rows[i]).basis.version.0 < (#[trigger] rows[j]).basis.version.0
    }

    pub(crate) open spec fn ordered(
        rows: Seq<Receipt>, n: int, database: [u8; 16], first: int, end: int,
    ) -> bool {
        &&& increasing(rows, n, first, end)
        &&& forall|i: int| 0 <= i < n ==> {
            &&& !(#[trigger] rows[i]).request_local()
            &&& rows[i].basis.database.0 == database
        }
    }

    pub(crate) open spec fn hit(rows: Seq<Receipt>, slot: int, i: int) -> bool {
        0 <= i < rows.len() && slot == rows[i].basis.version.0
    }

    pub(crate) open spec fn lookup(rows: Seq<Receipt>, slot: int) -> Option<Receipt>
        decreases rows.len(),
    {
        if rows.len() == 0 || slot < rows[0].basis.version.0 { None }
        else if slot == rows[0].basis.version.0 { Some(rows[0]) }
        else { lookup(rows.drop_first(), slot) }
    }

    /// The cursor consumes a row precisely at its own position. In particular
    /// lookup never returns a later row for an absent slot.
    pub(crate) proof fn lookup_exact(
        rows: Seq<Receipt>, first: int, end: int, slot: int,
    )
        requires increasing(rows, rows.len() as int, first, end),
        ensures
            lookup(rows, slot).is_some() ==
                (exists|i: int| #[trigger] hit(rows, slot, i)),
            forall|i: int| #[trigger] hit(rows, slot, i) ==>
                lookup(rows, slot) == Some(rows[i]),
        decreases rows.len(),
    {
        if rows.len() == 0 { return; }
        if slot <= rows[0].basis.version.0 {
            assert forall|i: int| #[trigger] hit(rows, slot, i) implies i == 0 by {}
            if slot == rows[0].basis.version.0 { assert(hit(rows, slot, 0)); }
        } else {
            let rest = rows.drop_first();
            lookup_exact(rest, first, end, slot);
            assert forall|i: int| #[trigger] hit(rows, slot, i) implies
                lookup(rows, slot) == Some(rows[i]) by {
                assert(hit(rest, slot, i - 1));
            }
            if lookup(rest, slot).is_some() {
                let i = choose|i: int| #[trigger] hit(rest, slot, i);
                assert(hit(rows, slot, i + 1));
            }
        }
    }

    pub(crate) open spec fn length(first: int, end: int) -> nat {
        if first <= end { (end - first + 1) as nat } else { 0 }
    }

    impl Slots {
        pub(crate) closed spec fn valid(&self) -> bool {
            &&& self.end < i128::MAX
            &&& increasing(self.pending@, self.pending@.len() as int, self.next as int, self.end as int)
        }

        pub(crate) closed spec fn items(&self) -> Seq<Option<Receipt>> {
            Seq::new(length(self.next as int, self.end as int), |i: int| lookup(self.pending@, self.next + i))
        }
    }

    pub(crate) open spec fn requested_row(candidate: Option<Receipt>, key: RetryIdentity) -> Option<Receipt> {
        match candidate {
            Some(row) if row.key.wire() == key.wire() => Some(row),
            _ => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordered(rows@, rows@.len() as int, database, first as int, end as int),
))]
fn check(rows: &VecDeque<Receipt>, first: i128, end: i128, database: [u8; 16]) -> bool {
    let mut previous = 0i128;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ordered(rows@, i as int, database, first as int, end as int),
            i > 0 ==> previous == rows@[i - 1].basis.version.0,
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        let row = &rows[i];
        let version = row.basis.position();
        if !row.original_at(database, version) { return false; }
        let slot = version as i128;
        if slot < first || slot > end || (i > 0 && previous >= slot) { return false; }
        previous = slot;
        i += 1;
    }
    true
}

/// Translate both limits once. Endpoints outside the version domain
/// represent holes rather than invalidating a later representable slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let valid = ordered(rows@, rows@.len() as int, database, first + offset, end + offset);
        &&& out.valid()
        &&& out.items().len() == length(first as int, end as int)
        &&& forall|i: int| 0 <= i < out.items().len() ==>
            (#[trigger] out.items()[i]) == if valid { lookup(rows@, first + i + offset) } else { None }
    }),
))]
pub(crate) fn slots(
    rows: VecDeque<Receipt>, first: u64, end: u64, database: [u8; 16], offset: i64,
) -> Slots {
    let next = first as i128 + offset as i128;
    let end = end as i128 + offset as i128;
    let valid = check(&rows, next, end, database);
    let pending = if valid { rows } else { VecDeque::new() };
    Slots { pending, next, end }
}

impl Slots {
    /// A wrong key consumes that position, exactly like a hole. Even an
    /// unexpected extra caller receives an explicit miss.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).valid(),
        ensures
            final(self).valid(),
            final(self).items() == if old(self).items().len() == 0 { old(self).items() }
                else { old(self).items().drop_first() },
            out == if old(self).items().len() == 0 { None }
                else { requested_row(old(self).items()[0], *requested) },
    ))]
    pub(crate) fn answer(&mut self, requested: &RetryIdentity) -> Option<Receipt> {
        if self.next > self.end {
            return None;
        }
        let slot = self.next;
        let mut answer = None;
        if self.pending.len() > 0 && self.pending[0].basis.position() as i128 == slot {
            let matches = super::reply::same_key(&self.pending[0].key, requested);
            let row = self.pending.pop_front();
            if matches { answer = row; }
        }
        self.next += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(answer == requested_row(old(self).items()[0], *requested));
            assert forall|i: int| 0 <= i < self.items().len() implies
                #[trigger] self.items()[i] == old(self).items()[i + 1] by {
                if self.pending@.len() < old(self).pending@.len() {
                    assert(self.pending@ == old(self).pending@.drop_first());
                    assert(old(self).pending@[0].basis.version.0 == slot);
                    assert(lookup(old(self).pending@, slot + i + 1)
                        == lookup(self.pending@, slot + i + 1));
                }
            }
            assert(self.items() =~= old(self).items().drop_first());
        }
        answer
    }
}
