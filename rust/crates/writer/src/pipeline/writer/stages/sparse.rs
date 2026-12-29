//! Validate every fresh receipt before releasing any. Advance through the
//! signed logical interval, one slot per waiter, even across a gap.

#![allow(unexpected_cfgs)]

use rtdb_tx_contract::receipt::Receipt;
use rtdb_domain::retry_identity::RetryIdentity;
use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct Slots<R = rtdb_submit::submit::Refusal, G = rtdb_submit::submit::Guard> {
    pending: VecDeque<Receipt<R, G>>,
    /// Number of missing replies before the first pending receipt.
    gap: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn increasing<R, G>(rows: Seq<Receipt<R, G>>, n: int, first: int, end: int) -> bool {
        &&& 0 <= n <= rows.len()
        &&& forall|i: int| 0 <= i < n ==> first <= (#[trigger] rows[i]).basis.version.0 <= end
        &&& forall|i: int, j: int| 0 <= i < j < n ==>
            (#[trigger] rows[i]).basis.version.0 < (#[trigger] rows[j]).basis.version.0
    }

    pub(crate) open spec fn ordered<R, G>(
        rows: Seq<Receipt<R, G>>, n: int, database: [u8; 16], first: int, end: int,
    ) -> bool {
        &&& increasing(rows, n, first, end)
        &&& forall|i: int| 0 <= i < n ==> {
            &&& !(#[trigger] rows[i]).request_local()
            &&& rows[i].basis.database.0 == database
        }
    }

    pub(crate) open spec fn hit<R, G>(rows: Seq<Receipt<R, G>>, slot: int, i: int) -> bool {
        0 <= i < rows.len() && slot == rows[i].basis.version.0
    }

    #[verifier::opaque]
    pub(crate) open spec fn lookup<R, G>(rows: Seq<Receipt<R, G>>, slot: int) -> Option<Receipt<R, G>>
        decreases rows.len(),
    {
        if rows.len() == 0 || slot < rows[0].basis.version.0 { None }
        else if slot == rows[0].basis.version.0 { Some(rows[0]) }
        else { lookup(rows.drop_first(), slot) }
    }

    /// The cursor consumes a row precisely at its own position. In particular
    /// lookup never returns a later row for an absent slot.
    pub(crate) proof fn lookup_exact<R, G>(
        rows: Seq<Receipt<R, G>>, first: int, end: int, slot: int,
    )
        requires increasing(rows, rows.len() as int, first, end),
        ensures
            lookup(rows, slot).is_some() ==
                (exists|i: int| #[trigger] hit(rows, slot, i)),
            forall|i: int| #[trigger] hit(rows, slot, i) ==>
                lookup(rows, slot) == Some(rows[i]),
        decreases rows.len(),
    {
        reveal(lookup);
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

    impl<R, G> Slots<R, G> {
        pub(crate) closed spec fn state(&self) -> (Seq<Receipt<R, G>>, u64) {
            (self.pending@, self.gap)
        }

        pub(crate) open spec fn valid(&self) -> bool {
            let (rows, gap) = self.state();
            &&& rows.len() == 0 ==> gap == 0
            &&& increasing(rows, rows.len() as int, 0, u64::MAX as int)
        }

        pub(crate) open spec fn item(&self, index: int) -> Option<Receipt<R, G>> {
            let (rows, gap) = self.state();
            if rows.len() == 0 { None }
            else { lookup(rows, rows[0].basis.version.0 - gap + index) }
        }
    }

    pub(crate) open spec fn requested_row<R, G>(candidate: Option<Receipt<R, G>>, key: RetryIdentity) -> Option<Receipt<R, G>> {
        match candidate {
            Some(row) if row.key.wire() == key.wire() => Some(row),
            _ => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordered(rows@, rows@.len() as int, database, first as int, end as int),
))]
fn check<R, G>(rows: &VecDeque<Receipt<R, G>>, first: i128, end: i128, database: [u8; 16]) -> bool {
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
/// Once checked, the last slot is unobservable. Every request after
/// the last receipt receives the same miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let valid = ordered(rows@, rows@.len() as int, database, first + offset, end + offset);
        &&& out.valid()
        &&& out.state().0 == if valid { rows@ } else { Seq::empty() }
        &&& valid && rows@.len() > 0 ==> out.state().1 == rows@[0].basis.version.0 - (first + offset)
        &&& forall|i: int| 0 <= i ==> #[trigger] out.item(i) ==
            if valid && first + i <= end { lookup(rows@, first + i + offset) } else { None }
    }),
))]
pub(crate) fn slots<R, G>(
    rows: VecDeque<Receipt<R, G>>, first: u64, end: u64, database: [u8; 16], offset: i64,
) -> Slots<R, G> {
    let next = first as i128 + offset as i128;
    let limit = end as i128 + offset as i128;
    let valid = check(&rows, next, limit, database);
    let pending = if valid { rows } else { VecDeque::new() };
    let gap = if pending.len() == 0 { 0 } else {
        (pending[0].basis.position() as i128 - next) as u64
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        if rows@.len() == 0 {
            assert forall|slot: int| #[trigger] lookup(rows@, slot) == None by { reveal(lookup); }
        }
        assert forall|i: int| valid && first + i > end implies
            #[trigger] lookup(rows@, first + i + offset) == None by {
            lookup_exact(rows@, first + offset, end + offset, first + i + offset);
            assert forall|j: int| !#[trigger] hit(rows@, first + i + offset, j) by {}
        }
    }
    Slots { pending, gap }
}

impl<R, G> Slots<R, G> {
    /// A wrong key consumes that position, exactly like a hole. Even an
    /// unexpected extra caller receives an explicit miss.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).valid(),
        ensures
            final(self).valid(),
            forall|i: int| 0 <= i ==> #[trigger] final(self).item(i) == old(self).item(i + 1),
            out == requested_row(old(self).item(0), *requested),
    ))]
    pub(crate) fn answer(&mut self, requested: &RetryIdentity) -> Option<Receipt<R, G>> {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(lookup); }
        if self.gap > 0 {
            self.gap -= 1;
            return None;
        }
        let row = self.pending.pop_front()?;
        if self.pending.len() > 0 {
            self.gap = self.pending[0].basis.position() - row.basis.position() - 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.pending@ == old(self).pending@.drop_first());
            assert forall|i: int| 0 <= i implies #[trigger] self.item(i) == old(self).item(i + 1) by {
                assert(old(self).item(i + 1) == lookup(self.pending@, row.basis.version.0 + i + 1));
            }
        }
        if super::reply::same_key(&row.key, requested) { Some(row) } else { None }
    }
}
