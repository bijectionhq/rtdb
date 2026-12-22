//! What a masking mark says of its database's erase ledger, over positions alone.
//!
//! An entry is written before its erase is acknowledged, and it counts once the mark reached it. So the mark may pass an
//! erase only when the ledger holds its entry, a reader takes the entries through the mark and no other, an erase is
//! reported only once the mark reached it, and a root is published only over erases that it reached. `verification/verus/erase_mark` mounts this file. Its law is
//! `RTDB.System.Compose.EraseMark`.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Evidence that the masking mark of a database reached every erase that its state folded, where that state is applied
/// through the position. Only [`told_through`] forms one, and a new root takes it: the state opened from the root owes no
/// notice for those erases, so nothing after it could finish one.
///
/// It stays true, because the mark only rises and later erases lie above the position, so it is `Copy`.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct ToldThrough {
    database: DatabaseId,
    through: u64,
}

/// Which of the listed entries count.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Counted {
    /// The first so many.
    First(usize),
    /// The ledger retired entries past the mark that was read.
    Retired,
    /// The entry at the mark is not listed.
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn natural(at: Option<u64>) -> Option<nat> {
    match at { Some(at) => Some(at as nat), None => None }
}

/// The mark is at or above the position.
pub open spec fn reaches(mark: Option<nat>, at: nat) -> bool {
    match mark { Some(mark) => at <= mark, None => false }
}

/// The mark may move over an erase whose predecessor in the log is `after`.
pub open spec fn passes(mark: Option<nat>, after: Option<nat>) -> bool {
    match after { Some(after) => reaches(mark, after), None => true }
}

/// The erase at `at` may be reported. `owed` is the newest erase that the log owes an entry.
pub open spec fn tells(mark: Option<nat>, owed: Option<nat>, at: nat) -> bool {
    reaches(mark, at) || match owed { Some(owed) => owed < at, None => true }
}

pub open spec fn names(at: Option<nat>, through: nat) -> bool {
    match at { Some(at) => at == through, None => false }
}

impl ToldThrough {
    pub closed spec fn cut(self) -> u64 { self.through }

    pub closed spec fn owner(self) -> DatabaseId { self.database }
}

/// The first `n` positions are the ones through the mark, up to the first that is above it.
pub open spec fn cuts(positions: Seq<u64>, through: u64, n: int) -> bool {
    &&& 0 <= n <= positions.len()
    &&& forall|i: int| 0 <= i < n ==> (#[trigger] positions[i]) <= through
    &&& n < positions.len() ==> positions[n] > through
}

pub open spec fn last(positions: Seq<u64>, n: int) -> Option<nat> {
    if 0 < n <= positions.len() { Some(positions[n - 1] as nat) } else { None }
}

pub open spec fn ascending(positions: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < positions.len() ==> (#[trigger] positions[i]) <= (#[trigger] positions[j])
}

/// Of an ascending listing the cut takes every entry through the mark and no other.
pub proof fn cut_is_exact(positions: Seq<u64>, through: u64, n: int)
    requires ascending(positions), cuts(positions, through, n),
    ensures forall|i: int| 0 <= i < positions.len() ==> ((#[trigger] positions[i]) <= through <==> i < n),
{
    assert forall|i: int| 0 <= i < positions.len() implies ((#[trigger] positions[i]) <= through <==> i < n) by {
        if n <= i { assert(positions[n] <= positions[i]); }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reaches(natural(mark), at as nat)))]
fn at_or_above(mark: Option<u64>, at: u64) -> bool {
    match mark { Some(mark) => at <= mark, None => false }
}

/// Whether a register that holds `mark` may move over the next erase of the log. `after` is the erase before that one, as
/// far back as the state that asks was replayed: a root is published only over erases the mark had reached. Where the
/// register then stands is `mark_step::raised`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == passes(natural(mark), natural(after))))]
pub fn may_pass(mark: Option<u64>, after: Option<u64>) -> bool {
    match after { Some(after) => at_or_above(mark, after), None => true }
}

/// Whether the erase at `at` may be reported as committed: the mark reached it, or it owes no entry. An erase at or below
/// the newest one that owes an entry is taken to owe one too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tells(natural(mark), natural(owed), at as nat)))]
pub fn may_tell(mark: Option<u64>, owed: Option<u64>, at: u64) -> bool {
    let owes = match owed { Some(owed) => at <= owed, None => false };
    at_or_above(mark, at) || !owes
}

/// Whether a root of `database` may be published at `through`. `owed` is the newest erase that the state folded, which is
/// applied through there. An erase at or below the image that the state was opened from is in no notice: the root of that
/// image asked the same. The newest erase is asked even where it lies above `through`: a mark that reached it had reached
/// each one before it ([`may_pass`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == passes(natural(mark), natural(owed)),
    out matches Some(told) ==> told.owner() == database && told.cut() == through,
))]
pub fn told_through(database: DatabaseId, mark: Option<u64>, owed: Option<u64>, through: u64) -> Option<ToldThrough> {
    if may_pass(mark, owed) { Some(ToldThrough { database, through }) } else { None }
}

impl ToldThrough {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut()))]
    pub fn through(self) -> u64 { self.through }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub fn database(self) -> DatabaseId { self.database }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures cuts(positions@, through, out as int)))]
fn through_mark(positions: &[u64], through: u64) -> usize {
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant n <= positions@.len(), forall|i: int| 0 <= i < n ==> (#[trigger] positions@[i]) <= through,
        decreases positions@.len() - n,
    ))]
    while n < positions.len() {
        if positions[n] > through { return n; }
        n += 1;
    }
    n
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == names(natural(at), through as nat)))]
fn is_at(at: Option<u64>, through: u64) -> bool {
    match at { Some(at) => at == through, None => false }
}

/// Which of the listed `positions`, ascending, count for a reader that holds the mark `through`. The entry at the mark is
/// among them, unless it is the last one retired: a listing without it is refused and not taken for a short ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    exists|n: int| #[trigger] cuts(positions@, through, n) && match out {
        Counted::First(first) => first == n
            && (names(last(positions@, n), through as nat) || names(natural(retired), through as nat)),
        Counted::Retired => retired matches Some(retired) && through < retired,
        Counted::Missing => !names(last(positions@, n), through as nat) && !names(natural(retired), through as nat),
    },
    ascending(positions@) ==> (out matches Counted::First(first) ==>
        forall|i: int| 0 <= i < positions@.len() ==> ((#[trigger] positions@[i]) <= through <==> i < first)),
))]
pub fn counted(positions: &[u64], through: u64, retired: Option<u64>) -> Counted {
    let n = through_mark(positions, through);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(cuts(positions@, through, n as int));
        if ascending(positions@) { cut_is_exact(positions@, through, n as int); }
    }
    let newest = if n == 0 { None } else { Some(positions[n - 1]) };
    if is_at(newest, through) || is_at(retired, through) { return Counted::First(n); }
    let past = match retired { Some(retired) => through < retired, None => false };
    if past { Counted::Retired } else { Counted::Missing }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mark_passes_no_erase_that_it_did_not_reach() {
        assert!(may_pass(None, None));
        assert!(may_pass(Some(5), Some(5)));
        assert!(!may_pass(Some(3), Some(5)));
        assert!(!may_pass(None, Some(5)));
    }

    #[test]
    fn an_erase_is_told_once_the_mark_reached_it_or_when_it_owes_nothing() {
        assert!(!may_tell(Some(3), Some(5), 5));
        assert!(!may_tell(None, Some(5), 4), "an older erase waits for the newest one that owes an entry");
        assert!(may_tell(Some(5), Some(5), 5));
        assert!(may_tell(None, None, 5));
        assert!(may_tell(Some(3), Some(3), 5));
    }

    /// The status rule would let the root pass: it lies above the erase that is owed.
    #[test]
    fn a_root_waits_for_the_mark_of_every_erase_that_its_state_folded() {
        let database = DatabaseId([1; 16]);
        assert!(may_tell(Some(3), Some(5), 9));
        assert_eq!(told_through(database, Some(3), Some(5), 9), None);
        assert_eq!(told_through(database, None, Some(5), 9), None);
        let told = told_through(database, Some(5), Some(5), 9).unwrap();
        assert_eq!((told.database(), told.through()), (database, 9));
        assert!(told_through(database, None, None, 9).is_some());
    }

    #[test]
    fn the_entries_through_the_mark_count_and_the_one_at_the_mark_is_listed() {
        assert_eq!(counted(&[3, 5, 7], 5, None), Counted::First(2));
        assert_eq!(counted(&[3, 7], 5, None), Counted::Missing);
        assert_eq!(counted(&[7], 5, Some(5)), Counted::First(0));
        assert_eq!(counted(&[7], 5, Some(6)), Counted::Retired);
        assert_eq!(counted(&[7], 5, Some(4)), Counted::Missing);
    }
}
