//! When the front of a key range holds enough rows for its page, and which two entries of it add nothing.
//!
//! The front counts the row keys of which it kept an entry. It stops only as it leaves a row key, so that it holds what
//! counts up to there, and only with as many rows as the page asked for. The Verus area is `section_page_rows`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The row keys that a front has left behind.
#[derive(Clone, Copy)]
pub(super) struct PageRows {
    wanted: usize,
    /// The keys of which an entry was kept, and how many entries were kept for all of them.
    held: usize,
    settled: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// How many of the row keys kept an entry, where each number says how many it kept.
#[verifier::opaque]
pub(super) open spec fn rows(kept: Seq<nat>) -> int
    decreases kept.len(),
{
    if kept.len() == 0 { 0 } else { rows(kept.drop_last()) + if kept.last() > 0 { 1int } else { 0 } }
}

#[verifier::opaque]
pub(super) open spec fn entries(kept: Seq<nat>) -> int
    decreases kept.len(),
{
    if kept.len() == 0 { 0 } else { entries(kept.drop_last()) + kept.last() }
}

proof fn each_row_has_an_entry(kept: Seq<nat>)
    ensures 0 <= rows(kept) <= entries(kept),
    decreases kept.len(),
{
    reveal(rows);
    reveal(entries);
    if kept.len() > 0 { each_row_has_an_entry(kept.drop_last()); }
}

impl PageRows {
    /// A page that asks for no row gets one.
    pub(super) closed spec fn asks(self) -> int { if self.wanted == 0 { 1 } else { self.wanted as int } }

    /// The keys left behind kept these numbers of entries, and the page goes on.
    pub(super) closed spec fn left(self, kept: Seq<nat>) -> bool {
        self.held == rows(kept) && self.settled == entries(kept) && self.held < self.asks()
    }

    pub(super) proof fn is_short(self, kept: Seq<nat>)
        requires self.left(kept),
        ensures rows(kept) < self.asks(),
    {}
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageRows {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.left(Seq::empty()), out.asks() == if wanted == 0 { 1 } else { wanted as int },
    ))]
    pub(super) fn new(wanted: usize) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(rows); reveal(entries); }
        Self { wanted, held: 0, settled: 0 }
    }

    /// Leaves a row key when `kept` entries are kept in all. None says that the page has its rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|keys: Seq<nat>| #[trigger] self.left(keys) && entries(keys) <= kept ==> {
            let all = keys.push((kept - entries(keys)) as nat);
            match out {
                Some(next) => next.left(all) && next.asks() == self.asks(),
                None => rows(all) >= self.asks(),
            }
        },
    ))]
    pub(super) fn leaves(self, kept: usize) -> Option<Self> {
        let another = kept > self.settled;
        let wanted = if self.wanted == 0 { 1 } else { self.wanted };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|keys: Seq<nat>| #[trigger] self.left(keys) && entries(keys) <= kept implies {
                let all = keys.push((kept - entries(keys)) as nat);
                rows(all) == self.held + (if another { 1int } else { 0 }) && entries(all) == kept
            } by {
                reveal(rows);
                reveal(entries);
                let all = keys.push((kept - entries(keys)) as nat);
                assert(all.drop_last() =~= keys);
                each_row_has_an_entry(keys);
            }
        }
        if self.held >= wanted || another && self.held >= wanted - 1 { return None; }
        Some(Self { wanted: self.wanted, held: if another { self.held + 1 } else { self.held }, settled: kept })
    }
}

/// Whether an entry and the one kept before it add nothing together: one asserts what the other retracts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_version && (if last_asserts { 1int } else { -1 }) + (if next_asserts { 1int } else { -1 }) == 0),
))]
pub(super) fn cancels(same_version: bool, last_asserts: bool, next_asserts: bool) -> bool {
    same_version && last_asserts != next_asserts
}
