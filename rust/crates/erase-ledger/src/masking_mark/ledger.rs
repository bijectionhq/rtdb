//! What the masking mark and the listing of an erase ledger say together: which entry of the ledger one is, and which erase
//! the ledger lost.
//!
//! The entries are numbered from 1, the retired ones included. A mark counts them, so a ledger that lost one is refused.
//!
//! Verus area `ledger_marks`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::decision::{accounted, covers, natural, ranked, reaches};
use super::decision::{ProvedMark, ToldThrough, in_order, is_accounted, proved_mark};
#[cfg(verus_keep_ghost)]
use crate::retirement::{frontier_of, gone_of};
use crate::retirement::{self, Retirement};

/// `masking-mark/<domain>/<db>`: the newest position of a database's erase ledger, which a descendant reads
/// in place of listing it. Its writer advances it before acknowledging the erase at that position, so
/// a ledger listing that ends past the mark holds only what was never acknowledged.
/// Its writer opens it at no position before it writes its first entry, and writes the next one only once the mark reached
/// that. A ledger with entries therefore always has a mark, at some position where it has two, and a reader refuses one
/// that has not ([`super::decision::is_whole`]).
///
/// It also counts the entries that the ledger ever had through that position. A reader compares the count with the listing,
/// so it refuses a ledger that lost any one of them, and not only the newest.
///
/// Wire shape: `{"erase": <position> | null, "entries": <count>}`, position as the ledger names its entries, with
/// `"closed": true` once the database has ended. A closed mark stays for good: without it a publisher that comes back late could open a new one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub struct MaskingMark {
    /// The newest entry of the database's erase ledger.
    pub erase: Option<u64>,
    /// How many entries the ledger has had through `erase`, the retired ones included.
    pub entries: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for MaskingMark {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.erase is None, out.entries == 0,))]
    fn default() -> Self { Self { erase: None, entries: 0 } }
}

/// The entries of one erase ledger as a pass listed them, over the ones it retired.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug)]
pub(super) struct Listing {
    pub(super) positions: Vec<u64>,
    pub(super) retired: Option<Retirement>,
    /// The listed entries follow the retired ones and each other without a gap.
    pub(super) numbered: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// How many of the listed entries stand before `at`.
#[verifier::opaque]
pub open spec fn before(positions: Seq<u64>, at: u64) -> nat
    decreases positions.len(),
{
    if positions.len() == 0 { 0 } else {
        before(positions.drop_last(), at) + if positions.last() < at { 1nat } else { 0nat }
    }
}

/// Where the first `n` entries stand before `at` and no later one does, `n` stand before it.
pub proof fn before_a_cut(positions: Seq<u64>, at: u64, n: int)
    requires
        0 <= n <= positions.len(),
        forall|i: int| 0 <= i < n ==> (#[trigger] positions[i]) < at,
        forall|i: int| n <= i < positions.len() ==> at <= (#[trigger] positions[i]),
    ensures
        before(positions, at) == n,
    decreases positions.len(),
{
    reveal(before);
    if positions.len() > 0 {
        let last = positions.len() - 1;
        let rest = positions.drop_last();
        assert(positions.last() == positions[last]);
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] == positions[i] by {}
        if n == positions.len() {
            assert(positions[last] < at);
            before_a_cut(rest, at, n - 1);
        } else {
            assert(at <= positions[last]);
            before_a_cut(rest, at, n);
        }
    }
}

pub open spec fn at_most(count: int) -> int { if count <= u64::MAX { count } else { u64::MAX as int } }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl MaskingMark {
    /// Which entry of the ledger the one at `position` is, from 1, where it is the newest one or the next. `None` where the
    /// mark is past it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(number) => if self.erase == Some(position) { number == self.entries } else {
                !reaches(natural(self.erase), position as nat) && number == self.entries + 1
            },
            None => self.erase != Some(position) && (reaches(natural(self.erase), position as nat) || self.entries == u64::MAX),
        },
    ))]
    pub(crate) fn number_of(self, position: u64) -> Option<u64> {
        match self.erase {
            Some(erase) => {
                if erase > position { return None; }
                if erase == position { return Some(self.entries); }
            }
            None => {}
        }
        self.entries.checked_add(1)
    }

    /// The mark as it stands over a ledger that `retired` a prefix. Only marked entries are retired, so an older mark is
    /// taken at the frontier.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match retired {
            Some(record) => reaches(natural(out.erase), record.through as nat)
                && if reaches(natural(self.erase), record.through as nat) { out == self } else {
                    out.erase == Some(record.through) && out.entries == record.entries
                },
            None => out == self,
        },
    ))]
    pub(crate) fn over(self, retired: Option<Retirement>) -> Self {
        let Some(record) = retired else { return self };
        if let Some(erase) = self.erase {
            if erase >= record.through { return self; }
        }
        Self { erase: Some(record.through), entries: record.entries }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Listing {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (if self.positions@.len() == 0 { None } else { Some(self.positions@.last()) }),
    ))]
    pub(super) fn newest(&self) -> Option<u64> {
        let listed = self.positions.len();
        if listed == 0 { None } else { Some(self.positions[listed - 1]) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == frontier_of(self.retired)))]
    pub(super) fn frontier(&self) -> Option<u64> { retirement::through(self.retired) }

    /// Whether the ledger holds no entry and retired none, so that a reader takes its database for one that never erased.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.positions@.len() == 0 && self.retired is None)))]
    pub(super) fn reads_as_never_erased(&self) -> bool {
        match self.retired { Some(_) => false, None => self.positions.len() == 0 }
    }

    /// This listing with the `numbers` that its entries carry, in their order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.positions == self.positions && out.retired == self.retired,
            out.numbered == (numbers@.len() == self.positions@.len()
                && ranked(at_most(gone_of(self.retired) + 1) as nat, numbers@)),
    ))]
    pub(super) fn carrying(self, numbers: &[u64]) -> Self {
        let first = retirement::entries(self.retired).saturating_add(1);
        let numbered = numbers.len() == self.positions.len() && in_order(first, numbers);
        Self { positions: self.positions, retired: self.retired, numbered }
    }

    /// Which entry of its ledger the one at `position` is, listed or the next.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (if reaches(natural(frontier_of(self.retired)), position as nat) { gone_of(self.retired) as int } else {
            at_most(gone_of(self.retired) + before(self.positions@, position) + 1)
        }),
    ))]
    pub(super) fn number_of(&self, position: u64) -> u64 {
        let gone = retirement::entries(self.retired);
        if let Some(through) = retirement::through(self.retired) {
            if position <= through { return gone; }
        }
        let mut earlier: u64 = 0;
        let mut read: usize = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(before(self.positions@.take(0), position) == 0) by { reveal(before); } }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                read <= self.positions@.len(),
                earlier <= read,
                earlier == before(self.positions@.take(read as int), position),
            decreases self.positions@.len() - read,
        ))]
        while read < self.positions.len() {
            #[cfg(verus_keep_ghost)]
            proof! {
                let taken = self.positions@.take(read + 1);
                assert(taken.drop_last() =~= self.positions@.take(read as int));
                assert(taken.last() == self.positions@[read as int]);
                assert(before(taken, position) == before(self.positions@.take(read as int), position)
                    + (if self.positions@[read as int] < position { 1nat } else { 0nat })) by { reveal(before); }
            }
            if self.positions[read] < position { earlier += 1; }
            read += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.positions@.take(read as int) =~= self.positions@); }
        gone.saturating_add(earlier).saturating_add(1)
    }

    /// The newest erase of `remembered` that this ledger neither lists nor retired.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(lost) ==> remembered@.contains(lost) && !accounted(self.positions@, frontier_of(self.retired), lost),
            forall|i: int| 0 <= i < remembered@.len()
                && !accounted(self.positions@, frontier_of(self.retired), #[trigger] remembered@[i])
                ==> (out matches Some(lost) && remembered@[i] <= lost),
    ))]
    pub(super) fn unaccounted(&self, remembered: &[u64]) -> Option<u64> {
        let retired = retirement::through(self.retired);
        let mut newest: Option<u64> = None;
        let mut read: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                read <= remembered@.len(),
                retired == frontier_of(self.retired),
                newest matches Some(lost) ==> remembered@.contains(lost) && !accounted(self.positions@, retired, lost),
                forall|i: int| 0 <= i < read && !accounted(self.positions@, retired, #[trigger] remembered@[i])
                    ==> (newest matches Some(lost) && remembered@[i] <= lost),
            decreases remembered@.len() - read,
        ))]
        while read < remembered.len() {
            let at = remembered[read];
            if !is_accounted(self.positions.as_slice(), retired, at) {
                newest = match newest {
                    Some(lost) => if lost < at { Some(at) } else { Some(lost) },
                    None => Some(at),
                };
            }
            read += 1;
        }
        newest
    }

    /// Where the mark had come, as far as the log and this ledger show it ([`proved_mark`]). `None` also where the ledger
    /// lost an entry with it: the mark would count the ledger as whole. `remembered` has to name the newest erase that was told.
    /// The numbers then show every older one (`decision::a_numbered_ledger_lost_nothing_older`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Some(proved) ==> {
            &&& self.numbered
            &&& proved.owner() == told.owner()
            &&& covers(self.positions@, self.positions@.len() as int, told.cut(), natural(owed), proved.mark())
            &&& forall|i: int| 0 <= i < remembered@.len() ==> reaches(natural(proved.mark()), (#[trigger] remembered@[i]) as nat)
        },
    ))]
    pub(super) fn proved(&self, told: ToldThrough, owed: Option<u64>, remembered: &[u64]) -> Option<ProvedMark> {
        if !self.numbered { return None; }
        proved_mark(told, self.positions.as_slice(), retirement::through(self.retired), owed, remembered)
    }
}
