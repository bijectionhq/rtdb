//! Which writes of a batch move a bound, where a move raises it, and which stored rows of a bound still count.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a write does at the key of a row, for a table without valid time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Touch {
    /// A put or a delete. `now` says that it covers the instant of the commit.
    Put { now: bool },
    Delete { now: bool },
    /// An erase. `carries` says that the row holds one of its units.
    Erase { carries: bool },
    /// No row.
    Nothing,
}

/// What a write makes of the row that a bound counts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Counted {
    AsBefore,
    /// The row of the put takes the place of the one before.
    Put,
    Gone,
}

/// The generation of the ledger that a group is charged in, and whether the batch begins it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Generation {
    pub(super) number: u64,
    pub(super) fresh: bool,
}

/// What a refusal by a bound does to the headroom that its ledger lends.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Lent {
    /// It lends none, so there is nothing to write.
    Nothing,
    /// Every block gives its headroom back.
    TakeBack,
}

#[cfg(verus_keep_ghost)]
verus! {
/// How far the first `n` changes move the quantity.
#[verifier::opaque]
pub(super) open spec fn level<T>(changes: Seq<(T, i128)>, n: int) -> int
    decreases n,
{
    if n <= 0 { 0 } else { level(changes, n - 1) + changes[n - 1].1 }
}

/// The range that begins at the change `i` and ends at the next one, with how much higher the quantity is there.
pub(super) open spec fn range<T>(changes: Seq<(T, i128)>, i: int) -> (T, Option<T>, i128) {
    (changes[i].0, if i + 1 < changes.len() { Some(changes[i + 1].0) } else { None }, level(changes, i + 1) as i128)
}

/// The ranges of the first `n` changes on which the quantity is higher than before, in order.
#[verifier::opaque]
pub(super) open spec fn raised<T>(changes: Seq<(T, i128)>, n: int) -> Seq<(T, Option<T>, i128)>
    decreases n,
{
    if n <= 0 {
        Seq::empty()
    } else {
        let earlier = raised(changes, n - 1);
        if level(changes, n) > 0 { earlier.push(range(changes, n - 1)) } else { earlier }
    }
}
}

/// The ranges on which `changes`, in the order of their instants, leave the quantity higher than it was. `None` where a level
/// passes its type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(found) => found@ == raised(changes@, changes@.len() as int),
    None => exists|n: int| 0 < n <= changes@.len() && !(i128::MIN <= #[trigger] level(changes@, n) <= i128::MAX),
}))]
pub(super) fn rises<T: Copy>(changes: &[(T, i128)]) -> Option<Vec<(T, Option<T>, i128)>> {
    let mut found: Vec<(T, Option<T>, i128)> = Vec::new();
    let mut height: i128 = 0;
    let mut next = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(level);
        reveal(raised);
        assert(level(changes@, 0) == 0);
        assert(found@ =~= raised(changes@, 0));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= changes@.len(),
            height == level(changes@, next as int),
            found@ == raised(changes@, next as int),
        decreases changes@.len() - next,
    ))]
    while next < changes.len() {
        let (from, change) = changes[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(level);
            reveal(raised);
            assert(level(changes@, next + 1) == level(changes@, next as int) + change);
        }
        height = match height.checked_add(change) { Some(sum) => sum, None => return None };
        next += 1;
        if height > 0 {
            let to = if next < changes.len() { Some(changes[next].0) } else { None };
            #[cfg(verus_keep_ghost)]
            proof! { assert((from, to, height) == range(changes@, next - 1)); }
            found.push((from, to, height));
        }
    }
    Some(found)
}

/// The two changes of a row over [`from`, `to`). An end that is open, or that no instant follows, takes nothing away. `None`
/// where the quantity has no opposite in its type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    None => quantity == i128::MIN,
    Some((start, end)) => {
        &&& start == (from, quantity)
        &&& end is None <==> to is None || to == Some(i64::MAX)
        &&& end matches Some((at, change)) ==> to == Some(at) && change == -quantity
    },
}))]
pub(super) fn ends(from: i64, to: Option<i64>, quantity: i128) -> Option<((i64, i128), Option<(i64, i128)>)> {
    if quantity == i128::MIN { return None; }
    let end = match to {
        Some(to) => if to < i64::MAX { Some((to, -quantity)) } else { None },
        None => None,
    };
    Some(((from, quantity), end))
}

/// The generation that a group is charged in. A bound that a stage is seeding has the generation of its seed. Otherwise a table
/// that the batch defines anew begins every bound at the batch's own position. `None` where the table stores no generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    seed matches Some(number) ==> out == Some(Generation { number, fresh: false }),
    seed is None && begun is Some ==> out == Some(Generation { number: begun->0, fresh: true }),
    seed is None && begun is None ==> out == (match stored { Some(number) => Some(Generation { number, fresh: false }), None => None }),
))]
pub(super) fn generation(seed: Option<u64>, begun: Option<u64>, stored: Option<u64>) -> Option<Generation> {
    match (seed, begun, stored) {
        (Some(number), _, _) => Some(Generation { number, fresh: false }),
        (None, Some(number), _) => Some(Generation { number, fresh: true }),
        (None, None, Some(number)) => Some(Generation { number, fresh: false }),
        (None, None, None) => None,
    }
}

/// What a refusal does to a stored account. An exact account lends nothing, and neither does one without blocks and credits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Nothing <==> exact || (!blocks && !credits)))]
pub(super) fn lent(exact: bool, blocks: bool, credits: bool) -> Lent {
    if exact || !(blocks || credits) { Lent::Nothing } else { Lent::TakeBack }
}

/// What a write makes of the row that a bound counts at the commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Put <==> touch == (Touch::Put { now: true }),
    out is Gone <==> touch == (Touch::Delete { now: true }) || touch == (Touch::Erase { carries: true }),
))]
pub(super) fn counted(touch: Touch) -> Counted {
    match touch {
        Touch::Put { now: true } => Counted::Put,
        Touch::Delete { now: true } | Touch::Erase { carries: true } => Counted::Gone,
        _ => Counted::AsBefore,
    }
}

/// Whether the stored block of an owner agrees with its parent: the parent knows it (`stores`), an exact parent lends no headroom,
/// and an owner has no credit while something is spent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (stores && (exact ==> headroom == 0) && (credit == 0 || spent == 0)),
))]
pub(super) fn agrees(stores: bool, exact: bool, headroom: u64, credit: u64, spent: u64) -> bool {
    stores && !(exact && headroom != 0) && (credit == 0 || spent == 0)
}

/// Whether a definition ends a seeded generation: it neither declares the bound at this generation nor keeps it staged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (declared != Some(generation) && !staged)))]
pub(super) fn is_abandoned(generation: u64, declared: Option<u64>, staged: bool) -> bool {
    !staged && match declared { Some(other) => other != generation, None => true }
}

/// Whether a page of a seeding counts. Any other decision after its read, or a seed that stands elsewhere, ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (head == basis && !whole && at_start)))]
pub(super) fn page_counts(head: u64, basis: u64, whole: bool, at_start: bool) -> bool {
    head == basis && !whole && at_start
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_change_raises_the_quantity_until_the_changes_after_it_take_it_back() {
        assert_eq!(rises(&[(1, 5), (4, -5), (6, -2), (8, 3)]), Some(vec![(1, Some(4), 5), (8, None, 1)]));
        assert_eq!(rises(&[(1, 0i128)]), Some(vec![]));
        assert_eq!(rises(&[(1, i128::MAX), (2, 1)]), None);
    }

    /// Unrun.
    #[test]
    fn a_row_moves_its_quantity_at_its_start_and_back_at_its_end() {
        assert_eq!(ends(3, Some(9), 4), Some(((3, 4), Some((9, -4)))));
        assert_eq!(ends(3, None, 4), ends(3, Some(i64::MAX), 4));
        assert_eq!(ends(3, None, i128::MIN), None);
    }

    /// Unrun.
    #[test]
    fn a_seed_names_the_generation_before_the_table_does() {
        assert_eq!(generation(Some(4), Some(9), Some(2)), Some(Generation { number: 4, fresh: false }));
        assert_eq!(generation(None, Some(9), Some(2)), Some(Generation { number: 9, fresh: true }));
        assert_eq!(generation(None, None, Some(2)), Some(Generation { number: 2, fresh: false }));
        assert_eq!(generation(None, None, None), None);
        assert_eq!((lent(true, true, true), lent(false, false, true)), (Lent::Nothing, Lent::TakeBack));
    }

    /// Unrun.
    #[test]
    fn only_a_write_at_the_commit_moves_the_counted_row() {
        let touches = [Touch::Put { now: true }, Touch::Put { now: false }, Touch::Delete { now: true }, Touch::Delete { now: false }];
        assert_eq!(touches.map(counted), [Counted::Put, Counted::AsBefore, Counted::Gone, Counted::AsBefore]);
        assert_eq!((counted(Touch::Erase { carries: true }), counted(Touch::Nothing)), (Counted::Gone, Counted::AsBefore));
        assert!(is_abandoned(3, Some(4), false) && !is_abandoned(3, Some(3), false) && !is_abandoned(3, None, true));
        assert!(agrees(true, true, 0, 2, 0) && !agrees(true, true, 1, 0, 0) && !agrees(true, false, 1, 2, 1));
        assert!(page_counts(7, 7, false, true) && !page_counts(8, 7, false, true));
    }
}
