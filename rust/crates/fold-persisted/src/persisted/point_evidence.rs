//! What a read of one id learns of the rows on the pages it was routed to.
//!
//! The fingerprints of all rows of these pages say that an id has no row there, and a later read then leaves the file out.
//! That holds only if every row was counted, so evidence with a row missing, or with one too many, is never used. A
//! fingerprint that is there says nothing, for two ids can share one. The Verus area `point_evidence` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cache may keep at most a sixty-fourth of its pool and at most four MiB.
/// A failed insertion asks the caller to evict a route before retrying.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (held + charge <= pool / 64 && held + charge <= 4_194_304),
    out matches Some(total) ==> total == held + charge,
))]
pub(crate) fn after_insertion(pool: usize, held: usize, charge: usize) -> Option<usize> {
    let share = pool / 64;
    let limit = if share < 4_194_304 { share } else { 4_194_304 };
    if held > limit || charge > limit - held { None } else { Some(held + charge) }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Publication {
    AlreadyPresent,
    EvictOldest,
    Insert(usize),
}

/// Two readers can learn the same route before either publishes.
/// The later one never evicts a resident, even if its own reservation would exceed the share.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is AlreadyPresent <==> resident,
    out is EvictOldest <==> !resident && (held + charge > pool / 64 || held + charge > 4_194_304),
    out is Insert <==> !resident && held + charge <= pool / 64 && held + charge <= 4_194_304,
    out matches Publication::Insert(total) ==> total == held + charge,
))]
pub(crate) fn publication(resident: bool, pool: usize, held: usize, charge: usize) -> Publication {
    if resident { return Publication::AlreadyPresent; }
    match after_insertion(pool, held, charge) {
        Some(total) => Publication::Insert(total),
        None => Publication::EvictOldest,
    }
}

/// Remove the charge of a resident route from the total that includes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires charge <= held,
    ensures out + charge == held,
))]
pub(crate) fn released(held: usize, charge: usize) -> usize {
    held - charge
}

/// One u32 fingerprint per row plus both key copies, tree and queue slack and reservation bookkeeping.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (4 * rows + 1024 <= pool / 64 && 4 * rows + 1024 <= 4_194_304),
    out matches Some(bytes) ==> bytes == 4 * rows + 1024,
))]
pub(crate) fn learning_charge(pool: usize, rows: usize) -> Option<usize> {
    match rows.checked_mul(4) {
        Some(prints) => after_insertion(pool, 1024, prints),
        None => None,
    }
}

/// The fingerprints of the rows seen so far, of a number that is known before.
pub(crate) struct Gathered {
    prints: Vec<u32>,
    /// How many rows are not seen yet, or nothing once there was one too many.
    missing: Option<usize>,
}

/// The fingerprints of every row, in their order.
pub(crate) struct Complete {
    prints: Vec<u32>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ordered(prints: Seq<u32>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < prints.len() ==> #[trigger] prints[i] <= #[trigger] prints[j]
}

impl Gathered {
    /// `seen` are the fingerprints of the rows seen so far, of `rows` in all.
    pub closed spec fn gathers(self, rows: nat, seen: Seq<u32>) -> bool {
        self.missing matches Some(missing) ==> {
            &&& seen.len() + missing == rows
            &&& forall|k: int| 0 <= k < seen.len() ==> self.prints@.contains(#[trigger] seen[k])
        }
    }
}

impl Complete {
    pub closed spec fn well(self) -> bool { ordered(self.prints@) }

    pub closed spec fn has(self, print: u32) -> bool { self.prints@.contains(print) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if *left < *right { Ordering::Less } else if *left == *right { Ordering::Equal } else { Ordering::Greater })))]
fn rank(left: &u32, right: &u32) -> Ordering {
    if *left < *right { Ordering::Less } else if *left == *right { Ordering::Equal } else { Ordering::Greater }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
impl Gathered {
    /// Nothing of `rows` rows is seen yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.gathers(rows as nat, Seq::empty())))]
    pub(crate) fn of(rows: usize) -> Self { Self { prints: Vec::with_capacity(rows), missing: Some(rows) } }

    /// The row of one more fingerprint was seen.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        forall|rows: nat, seen: Seq<u32>| #[trigger] old(self).gathers(rows, seen) ==> final(self).gathers(rows, seen.push(print)),
    ))]
    pub(crate) fn add(&mut self, print: u32) {
        self.missing = match self.missing {
            Some(missing) => if missing > 0 { Some(missing - 1) } else { None },
            None => None,
        };
        if self.missing.is_some() { self.prints.push(print); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rows: nat, seen: Seq<u32>| #[trigger] old(self).gathers(rows, seen)
                implies self.gathers(rows, seen.push(print)) by {
                if self.missing is Some {
                    let (before, all) = (old(self).prints@, seen.push(print));
                    assert(self.prints@[before.len() as int] == print);
                    assert forall|k: int| 0 <= k < all.len() implies self.prints@.contains(#[trigger] all[k]) by {
                        if k < seen.len() {
                            assert(before.contains(seen[k]));
                            let at = choose|at: int| 0 <= at < before.len() && before[at] == seen[k];
                            assert(self.prints@[at] == all[k]);
                        }
                    }
                }
            }
        }
    }

    /// The evidence, if every row was seen.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(all) ==> all.well() && forall|rows: nat, seen: Seq<u32>| #[trigger] self.gathers(rows, seen)
            ==> seen.len() == rows && forall|k: int| 0 <= k < seen.len() ==> all.has(#[trigger] seen[k]),
    ))]
    pub(crate) fn complete(self) -> Option<Complete> {
        match self.missing {
            Some(missing) => if missing != 0 { return None; },
            None => return None,
        }
        let mut prints = self.prints;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost found = prints@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int, o1: Ordering, o2: Ordering|
                #![trigger call_ensures(rank, (&found[i], &found[j]), o1), call_ensures(rank, (&found[j], &found[i]), o2)]
                0 <= i < found.len() && 0 <= j < found.len()
                    && call_ensures(rank, (&found[i], &found[j]), o1) && call_ensures(rank, (&found[j], &found[i]), o2)
                implies o2 == match o1 {
                    Ordering::Less => Ordering::Greater, Ordering::Equal => Ordering::Equal, Ordering::Greater => Ordering::Less,
                } by {}
            assert forall|i: int, j: int, k: int, o1: Ordering, o2: Ordering, o3: Ordering|
                #![trigger call_ensures(rank, (&found[i], &found[j]), o1), call_ensures(rank, (&found[j], &found[k]), o2),
                    call_ensures(rank, (&found[i], &found[k]), o3)]
                0 <= i < found.len() && 0 <= j < found.len() && 0 <= k < found.len()
                    && call_ensures(rank, (&found[i], &found[j]), o1) && call_ensures(rank, (&found[j], &found[k]), o2)
                    && call_ensures(rank, (&found[i], &found[k]), o3) && o1 != Ordering::Greater && o2 != Ordering::Greater
                implies o3 != Ordering::Greater && (o1 == Ordering::Less || o2 == Ordering::Less ==> o3 == Ordering::Less) by {}
            assert(vstd::std_specs::slice::cmp_fn_total_on(rank, found));
        }
        prints.as_mut_slice().sort_unstable_by(rank);
        #[cfg(verus_keep_ghost)]
        proof! {
            found.to_multiset_ensures();
            prints@.to_multiset_ensures();
            assert forall|print: u32| found.contains(print) implies #[trigger] prints@.contains(print) by {
                assert(prints@.to_multiset().count(print) == found.to_multiset().count(print));
            }
        }
        // `lacks` relies on the order, so it is looked at and not taken from the sort.
        let mut at = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                1 <= at, at <= prints@.len() || at == 1,
                forall|i: int, j: int| 0 <= i <= j < at && j < prints@.len() ==> #[trigger] prints@[i] <= #[trigger] prints@[j],
            decreases prints@.len() - at,
        ))]
        while at < prints.len() {
            if prints[at] < prints[at - 1] { return None; }
            at += 1;
        }
        Some(Complete { prints })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
impl Complete {
    /// Evidence covers only its own closed branch interval and the pool that paid for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == (lower <= asked <= upper && same_pool && !self.has(print)),
    ))]
    pub(crate) fn excludes(
        &self, lower: u128, upper: u128, asked: u128, same_pool: bool, print: u32,
    ) -> bool {
        lower <= asked && asked <= upper && same_pool && self.lacks(print)
    }

    /// Whether no row has the fingerprint.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == !self.has(print)))]
    pub(crate) fn lacks(&self, print: u32) -> bool {
        let (mut low, mut high) = (0, self.prints.len());
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                low <= high <= self.prints@.len(), ordered(self.prints@),
                forall|i: int| 0 <= i < low ==> #[trigger] self.prints@[i] < print,
                forall|i: int| high <= i < self.prints@.len() ==> print <= #[trigger] self.prints@[i],
            decreases high - low,
        ))]
        while low < high {
            let middle = low + (high - low) / 2;
            if self.prints[middle] < print { low = middle + 1; } else { high = middle; }
        }
        low == self.prints.len() || self.prints[low] != print
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_fingerprints_of_all_rows_are_evidence() {
        let gathered = |rows, prints: &[u32]| {
            let mut gathered = Gathered::of(rows);
            for &print in prints { gathered.add(print); }
            gathered.complete()
        };
        assert!(gathered(3, &[5, 1]).is_none());
        assert!(gathered(1, &[5, 1]).is_none());
        assert!(gathered(1, &[5, 1, 2]).is_none());
        let all = gathered(4, &[5, 1, 5, 3]).unwrap();
        for print in 0..8 { assert_eq!(all.lacks(print), ![1, 3, 5].contains(&print), "{print}"); }
        assert!(gathered(0, &[]).unwrap().lacks(0));
    }
}
